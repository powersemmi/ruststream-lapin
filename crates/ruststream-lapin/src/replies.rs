//! The requester's channel: its reply consumer and the requests waiting on it.
//!
//! `RabbitMQ` routes a direct reply-to answer to the channel that published the request, and to
//! no channel opened later. The table of waiting requests therefore belongs to the channel: when
//! the reply consumer ends, the table closes and every request in it ends with the reason, and a
//! request that comes to a closed table goes to a channel of its own. The channel lasts as long
//! as a requester or a waiting request holds it.

use std::collections::HashMap;
use std::error::Error as StdError;
use std::mem;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use futures::StreamExt;
use futures::future::Either;
use lapin::options::BasicConsumeOptions;
use lapin::types::{FieldTable, ShortString};
use lapin::{Channel, Consumer};
use tokio::sync::oneshot;

use crate::broker::AmqpConnection;
use crate::channel::Holds;
use crate::error::AmqpError;
use crate::message::LapinMessage;
use crate::recovery::RecoveringConsumer;

/// The pseudo-queue `RabbitMQ` rewrites per-request for direct reply-to.
pub(crate) const REPLY_TO: &str = "amq.rabbitmq.reply-to";

/// The `correlation-id` of request number `number`.
pub(crate) fn correlation_id(number: u64) -> ShortString {
    ShortString::from(format!("rs-{number}"))
}

/// The number [`correlation_id`] wrote into `id`, and `None` for any other text.
fn request_number(id: &str) -> Option<u64> {
    let digits = id.strip_prefix("rs-")?;
    let canonical = digits.bytes().all(|byte| byte.is_ascii_digit())
        && (digits == "0" || !digits.starts_with('0'));
    canonical.then(|| digits.parse().ok()).flatten()
}

/// How one request ends.
pub(crate) type Answer = Result<LapinMessage, AmqpError>;

/// Why a reply channel takes no more requests.
#[derive(Debug, Clone)]
pub(crate) enum Ended {
    /// The broker was shut down.
    Shutdown,
    /// The reply consumer ended for a reason of the server's or the connection's.
    Lost(Arc<str>),
}

impl Ended {
    pub(crate) fn error(&self, target: &str) -> AmqpError {
        match self {
            Self::Shutdown => AmqpError::closed(target),
            Self::Lost(why) => AmqpError::Request(why.to_string().into()),
        }
    }
}

#[derive(Debug)]
enum Waiting {
    Open(HashMap<u64, oneshot::Sender<Answer>>),
    Closed(Ended),
}

/// One requester channel with the requests published on it that wait for a reply.
#[derive(Debug)]
pub(crate) struct ReplyChannel {
    channel: Channel,
    /// Entering and closing share this lock, so no request slips into a table that is closing.
    waiting: Mutex<Waiting>,
    /// Dropped with the last holder, which ends the reply task.
    _held: oneshot::Sender<()>,
}

impl Holds for Arc<ReplyChannel> {
    fn channel(&self) -> &Channel {
        &self.channel
    }
}

impl ReplyChannel {
    /// Opens a channel and starts its reply consumer.
    ///
    /// The consumer MUST be up before the first publish carrying the direct reply-to address;
    /// `RabbitMQ` rejects such a publish with `PRECONDITION_FAILED` otherwise.
    pub(crate) async fn open(
        conn: &Arc<AmqpConnection>,
        target: &str,
    ) -> Result<Arc<Self>, AmqpError> {
        let channel = conn
            .live_connection(target)?
            .create_channel()
            .await
            .map_err(AmqpError::request)?;
        let consumer = channel
            .basic_consume(
                ShortString::from(REPLY_TO),
                ShortString::default(),
                BasicConsumeOptions {
                    no_ack: true,
                    ..BasicConsumeOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(AmqpError::request)?;

        // Replies only need to wait through reconnects when recovery is enabled.
        let consumer = if conn.auto_recover() {
            Either::Right(RecoveringConsumer::new(
                Arc::clone(conn),
                channel.clone(),
                consumer,
            ))
        } else {
            Either::Left(consumer)
        };
        let (held, released) = oneshot::channel();
        let replies = Arc::new(Self {
            channel,
            waiting: Mutex::new(Waiting::Open(HashMap::new())),
            _held: held,
        });
        // The task survives reconnects and ends on a terminal channel failure or when nothing
        // holds the channel any more. It runs on the
        // runtime the broker connected on: the request that starts it may come from a handler on
        // a dedicated thread, whose runtime may stop while later requests still wait on it.
        conn.runtime().spawn(dispatch_replies(
            consumer,
            released,
            CloseOnExit {
                replies: Arc::downgrade(&replies),
                connection: Arc::downgrade(conn),
                cause: None,
            },
        ));
        Ok(replies)
    }

    pub(crate) fn channel(&self) -> &Channel {
        &self.channel
    }

    /// Enters request number `number`, unless the table is closed.
    pub(crate) fn wait(self: &Arc<Self>, number: u64) -> Result<PendingReply, Ended> {
        let (sender, receiver) = oneshot::channel();
        match &mut *self.lock() {
            Waiting::Open(requests) => {
                requests.insert(number, sender);
            }
            Waiting::Closed(ended) => return Err(ended.clone()),
        }
        Ok(PendingReply {
            replies: Arc::clone(self),
            number,
            receiver,
            answered: false,
        })
    }

    fn take(&self, number: u64) -> Option<oneshot::Sender<Answer>> {
        match &mut *self.lock() {
            Waiting::Open(requests) => requests.remove(&number),
            Waiting::Closed(_) => None,
        }
    }

    /// Ends every waiting request with `ended`, and refuses the ones that come later.
    fn close(&self, ended: &Ended) {
        let was = {
            let mut waiting = self.lock();
            if matches!(*waiting, Waiting::Closed(_)) {
                return;
            }
            mem::replace(&mut *waiting, Waiting::Closed(ended.clone()))
        };
        if let Waiting::Open(requests) = was {
            for sender in requests.into_values() {
                // A request that gave up meanwhile has dropped its receiver.
                drop(sender.send(Err(ended.error(REPLY_TO))));
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, Waiting> {
        self.waiting
            .lock()
            .expect("pending requests mutex poisoned")
    }

    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        match &*self.lock() {
            Waiting::Open(requests) => requests.len(),
            Waiting::Closed(_) => 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn close_for_test(&self) {
        self.close(&Ended::Lost("closed by the test".into()));
    }
}

/// A request's place in the table. Dropping it gives the reply up, however the request ended.
#[derive(Debug)]
pub(crate) struct PendingReply {
    /// Holds the channel open: the reply can only arrive there.
    replies: Arc<ReplyChannel>,
    number: u64,
    receiver: oneshot::Receiver<Answer>,
    /// The table let go of the entry before the answer was read.
    answered: bool,
}

impl PendingReply {
    /// Waits for the reply, or for the reason there will be none.
    ///
    /// # Cancel safety
    ///
    /// Cancel safe: the reply stays to be read by the next call.
    pub(crate) async fn answer(&mut self) -> Answer {
        let received = (&mut self.receiver).await;
        self.answered = true;
        received.unwrap_or_else(|_| {
            Err(AmqpError::Request(
                "the reply consumer stopped before a reply arrived".into(),
            ))
        })
    }
}

impl Drop for PendingReply {
    fn drop(&mut self) {
        // An answered request costs no second lock: whoever answered it removed the entry.
        if !self.answered {
            drop(self.replies.take(self.number));
        }
    }
}

/// Closes the table when the reply task ends, a task the runtime drops included.
struct CloseOnExit {
    replies: Weak<ReplyChannel>,
    connection: Weak<AmqpConnection>,
    cause: Option<String>,
}

impl Drop for CloseOnExit {
    fn drop(&mut self) {
        let Some(replies) = self.replies.upgrade() else {
            return;
        };
        let shut_down = self
            .connection
            .upgrade()
            .is_none_or(|conn| conn.is_closed());
        replies.close(&if shut_down {
            Ended::Shutdown
        } else {
            let cause = self.cause.as_deref().unwrap_or("its consumer ended");
            Ended::Lost(format!("the reply channel was lost: {cause}").into())
        });
    }
}

async fn dispatch_replies(
    mut consumer: Either<Consumer, RecoveringConsumer>,
    mut released: oneshot::Receiver<()>,
    mut exit: CloseOnExit,
) {
    loop {
        // Both ways of reading are cancel safe.
        let delivery = tokio::select! {
            biased;
            _ = &mut released => return,
            delivery = async {
                match &mut consumer {
                    Either::Left(consumer) => consumer
                        .next()
                        .await
                        .map(|item| item.map_err(AmqpError::consume)),
                    Either::Right(consumer) => consumer.next().await,
                }
            } => delivery,
        };
        let delivery = match delivery {
            Some(Ok(delivery)) => delivery,
            // The channel is failing; consuming further would spin.
            Some(Err(error)) => {
                // The client's own error carries what the server said.
                let said = error.source().map(ToString::to_string);
                exit.cause = Some(said.unwrap_or_else(|| error.to_string()));
                return;
            }
            None => return,
        };
        let Some(replies) = exit.replies.upgrade() else {
            return;
        };
        let correlation_id = delivery
            .properties
            .correlation_id()
            .as_ref()
            .map(ShortString::as_str);
        let Some(correlation_id) = correlation_id else {
            tracing::debug!("dropping direct reply-to delivery without a correlation-id");
            continue;
        };
        match request_number(correlation_id).and_then(|number| replies.take(number)) {
            // The receiver may have timed out concurrently; nothing to do then.
            Some(sender) => drop(sender.send(Ok(LapinMessage::from_delivery_no_ack(delivery)))),
            None => {
                tracing::debug!(
                    correlation_id,
                    "dropping direct reply-to delivery with no waiter"
                );
            }
        }
    }
}
