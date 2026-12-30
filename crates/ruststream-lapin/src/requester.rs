//! Request/reply over `RabbitMQ` direct reply-to (`amq.rabbitmq.reply-to`).

// Without the `testing` feature a connection link has one variant, so a `match` on it has a
// single arm; the matches stay so that the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use lapin::options::BasicPublishOptions;
use lapin::types::ShortString;
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::{
    FromFramework, Lend, OutgoingMessage, PairError, PublishMessageError, PublishOutcome,
    PublishPolicy, Publisher,
};
// Deprecated in the core, and still served.
#[allow(deprecated)]
use ruststream::RequestReply;
use tokio::time::timeout as timeout_future;

use crate::broker::{AmqpConnection, ConnectedLapinBroker, Link};
use crate::channel::ChannelCell;
use crate::convert;
use crate::error::AmqpError;
#[cfg(feature = "testing")]
use crate::in_process;
use crate::message::LapinMessage;
use crate::publish_policy::{LapinPublishPolicy, PublishOptions, publish_policy_bindings};
use crate::publish_step::LapinPublishOptions;
use crate::replies::{Ended, PendingReply, REPLY_TO, ReplyChannel};

/// The request/reply policy: pure declaration, constructible anywhere, pairing into
/// [`LapinRequester`].
///
/// Requests are published transient (delivery mode 1) by default: a request nobody is waiting
/// for after the timeout gains nothing from surviving a broker restart. Opt into persistence
/// with [`persistent(true)`](Self::persistent).
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use ruststream::OutgoingMessage;
/// use ruststream_lapin::prelude::*;
/// use serde::Deserialize;
///
/// #[derive(Deserialize)]
/// struct Order {
///     sku: String,
/// }
///
/// #[subscriber("orders")]
/// async fn place(order: &Order, Out(inventory): Out<impl RequestReply>) -> HandlerOutcome {
///     let ask = OutgoingMessage::new("inventory.check", order.sku.as_bytes());
///     match inventory.request(ask, Duration::from_secs(2)).await {
///         Ok(reply) if reply.payload() == b"in-stock" => HandlerOutcome::ack(),
///         Ok(_) => HandlerOutcome::drop(),
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
///
/// fn app() -> RustStream {
///     let broker = LapinBroker::new("amqp://localhost:5672");
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
///         b.include(place)
///             .out(DefaultSlot, LapinRequest::default().exchange("rpc"))
///     })
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct LapinRequest(PublishOptions);

impl Default for LapinRequest {
    fn default() -> Self {
        Self(PublishOptions {
            defaults: LapinPublishOptions {
                persistent: Some(false),
                ..LapinPublishOptions::default()
            },
            ..PublishOptions::default()
        })
    }
}

impl LapinRequest {
    /// What this policy hands the requester it pairs into.
    ///
    /// The requester takes the value by move at `bind`; this borrow is for the document, which
    /// reads it.
    #[cfg(feature = "asyncapi")]
    pub(crate) const fn publish_options(&self) -> &PublishOptions {
        &self.0
    }

    /// Publishes requests to `exchange` instead of the default exchange.
    pub fn exchange(mut self, exchange: impl Into<String>) -> Self {
        self.0.exchange = exchange.into();
        self
    }

    /// Whether requests are marked persistent (delivery mode 2). Defaults to `false`.
    ///
    /// One request departs from this with the publish builder's
    /// [`persistent`](crate::LapinPublishSteps::persistent) step.
    pub fn persistent(mut self, persistent: bool) -> Self {
        self.0.defaults.persistent = Some(persistent);
        self
    }

    /// The AMQP `priority` property requests carry. Unset by default.
    ///
    /// One request departs from this with the publish builder's
    /// [`priority`](crate::LapinPublishSteps::priority) step.
    pub fn priority(mut self, priority: u8) -> Self {
        self.0.defaults.priority = Some(priority);
        self
    }

    /// The AMQP per-message `expiration` (TTL) requests carry: the broker drops one once `ttl`
    /// has passed without it being consumed. Unset by default.
    ///
    /// Pair it with the per-request timeout: a request that expires on the broker fails with
    /// [`AmqpError::RequestTimeout`] at the caller, without a responder ever seeing it.
    ///
    /// One request departs from this with the publish builder's
    /// [`expiration`](crate::LapinPublishSteps::expiration) step.
    pub fn expiration(mut self, ttl: Duration) -> Self {
        self.0.defaults.expiration = Some(ttl);
        self
    }
}

impl PublishPolicy<ConnectedLapinBroker> for LapinRequest {
    type Live = LapinRequester;

    fn pair(
        self,
        connected: &ConnectedLapinBroker,
    ) -> impl Future<Output = Result<Self::Live, PairError>> {
        ready(Ok(self.bind(connected)))
    }

    publish_policy_bindings!();
}

impl LapinPublishPolicy for LapinRequest {
    fn bind(self, connected: &ConnectedLapinBroker) -> Self::Live {
        LapinRequester {
            link: connected.link().clone(),
            options: self.0,
            state: Arc::new(ChannelCell::new()),
            next_id: Arc::new(AtomicU64::new(0)),
        }
    }
}

/// The live request/reply client over `RabbitMQ` direct reply-to.
///
/// [`request`](RequestReply::request) publishes to the routing key named by
/// [`OutgoingMessage::name`] (on the default exchange unless the policy's
/// [`exchange`](LapinRequest::exchange) says otherwise) with `reply-to` set to the direct
/// reply-to pseudo-queue and a generated `correlation-id`; the responder replies by publishing
/// to the `reply-to` it received, echoing the `correlation-id`.
///
/// Direct reply-to is at-most-once: a reply lives in the state of the requester's channel on one
/// broker node. A request waiting on a channel that is lost ends at once: [`AmqpError::Closed`]
/// when the broker was shut down, otherwise [`AmqpError::Request`] with what the server said.
/// The next request opens another channel. A connection that recovers
/// ([`auto_recover`](crate::LapinBroker::auto_recover)) does not end a waiting request, and a
/// reply to it is lost with the old connection: the per-request timeout is the recovery there.
///
/// Obtained by pairing [`LapinRequest`] with a connected broker
/// ([`ConnectedLapinBroker::requester`](crate::ConnectedLapinBroker::requester)). Clones share
/// the reply channel, which closes once they and the waiting requests are gone. Like every live
/// handle it aliases the connection and reports [`AmqpError::Closed`] once the broker has shut
/// down.
#[derive(Debug, Clone)]
pub struct LapinRequester {
    link: Link,
    options: PublishOptions,
    state: Arc<ChannelCell<Arc<ReplyChannel>>>,
    next_id: Arc<AtomicU64>,
}

impl LapinRequester {
    /// Opens the requester channel and starts its reply consumer, and does it again once that
    /// channel is lost.
    ///
    /// Opening on first use rather than at pairing time keeps pairing a synchronous constructor
    /// call and leaves an unused requester without a channel.
    async fn state(
        &self,
        conn: &Arc<AmqpConnection>,
        target: &str,
    ) -> Result<Arc<ReplyChannel>, AmqpError> {
        self.state
            .get(async move || ReplyChannel::open(conn, target).await)
            .await
    }

    /// Enters a request into the table of a channel that is still taking them.
    async fn enter(
        &self,
        conn: &Arc<AmqpConnection>,
        target: &str,
        correlation_id: &str,
    ) -> Result<(Arc<ReplyChannel>, PendingReply), AmqpError> {
        let mut again = true;
        loop {
            let replies = self.state(conn, target).await?;
            match replies.wait(correlation_id) {
                Ok(pending) => return Ok((replies, pending)),
                Err(ended) => {
                    self.state.discard_if(|held| Arc::ptr_eq(held, &replies));
                    if matches!(ended, Ended::Shutdown) || !again {
                        return Err(ended.error(target));
                    }
                    again = false;
                }
            }
        }
    }
}

impl Publisher for LapinRequester {
    /// `basic_publish` takes the payload as `&[u8]` and copies it into the frame it sends, so
    /// this publisher reads the bytes and keeps nothing.
    type Payload = Lend;
    type Error = AmqpError;
    type Options = LapinPublishOptions;

    /// Publishes `msg` on the requester channel without expecting a reply.
    ///
    /// The AMQP basic properties are `options` resolved over the policy's defaults.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Closed`] once the broker has shut down and [`AmqpError::Publish`]
    /// when the channel rejects the frame.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: dropping the future may leave the message published or not.
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Lend> {
        // `basic_publish` only reads the frame, so a refused message goes back whole.
        self.write(&msg, options)
            .await
            .map_err(|error| PublishMessageError::with_message(error, msg))
    }
}

impl LapinRequester {
    async fn write(
        &self,
        msg: &OutgoingMessage<'_>,
        options: Option<&LapinPublishOptions>,
    ) -> Result<(), AmqpError> {
        let conn = match &self.link {
            Link::Amqp(conn) => conn,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                return bus.publish(
                    &self.options.exchange,
                    msg.name(),
                    msg.payload(),
                    msg.headers(),
                    &self.options.resolve(options),
                );
            }
        };
        conn.ensure_live(msg.name())?;
        let state = self.state(conn, msg.name()).await?;
        let properties =
            convert::properties_for_publish(msg.headers(), &self.options.resolve(options))?;
        #[cfg(feature = "testing")]
        conn.routes().published(&self.options.exchange, msg.name());
        let _confirm = state
            .channel()
            .basic_publish(
                convert::short(&self.options.exchange, "exchange name")?,
                convert::short(msg.name(), "routing key")?,
                BasicPublishOptions::default(),
                msg.payload(),
                properties,
            )
            .await
            .map_err(AmqpError::publish)?;
        Ok(())
    }
}

#[allow(deprecated)] // Deprecated in the core, and still served.
impl RequestReply for LapinRequester {
    type Reply = LapinMessage;

    /// Sends `msg` and awaits the correlated reply.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::RequestTimeout`] when no reply arrives within `timeout`,
    /// [`AmqpError::Closed`] once the broker has shut down, and [`AmqpError::Request`] /
    /// [`AmqpError::Publish`] on channel failures.
    ///
    /// # Cancel safety
    ///
    /// Cancel safe for the caller's state: dropping the future abandons the pending slot and a
    /// late reply is discarded. The request itself may still have been published.
    async fn request(
        &self,
        msg: OutgoingMessage<'_>,
        timeout: Duration,
    ) -> Result<Self::Reply, Self::Error> {
        let conn = match &self.link {
            Link::Amqp(conn) => conn,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                return in_process::request(bus, &self.options, msg, timeout).await;
            }
        };
        conn.ensure_live(msg.name())?;
        let correlation_id = format!("rs-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        // Dropping `pending`, on any path below, gives the reply up.
        let (replies, mut pending) = self.enter(conn, msg.name(), &correlation_id).await?;

        let properties =
            convert::properties_for_publish(msg.headers(), &self.options.resolve(None))?
                .with_reply_to(ShortString::from(REPLY_TO))
                .with_correlation_id(ShortString::from(correlation_id));
        let exchange = convert::short(&self.options.exchange, "exchange name")?;
        let routing_key = convert::short(msg.name(), "routing key")?;

        #[cfg(feature = "testing")]
        conn.routes().published(&self.options.exchange, msg.name());
        // The confirm is not awaited: the reply is the answer.
        let _confirm = replies
            .channel()
            .basic_publish(
                exchange,
                routing_key,
                BasicPublishOptions::default(),
                msg.payload(),
                properties,
            )
            .await
            .map_err(AmqpError::publish)?;

        timeout_future(timeout, pending.answer())
            .await
            .unwrap_or(Err(AmqpError::RequestTimeout(timeout)))
    }
}

#[cfg(test)]
#[allow(deprecated)] // The tests request through `RequestReply`.
mod tests {
    use std::env;
    use std::iter::repeat_with;
    use std::sync::Arc;
    use std::time::Duration;

    use futures::future::join_all;
    use lapin::options::QueueDeclareOptions;
    use lapin::types::FieldTable;
    use ruststream::{Broker, ConnectedBroker, OutgoingMessage, RequestReply};
    use tokio::time::timeout;

    use super::{LapinRequest, Link};
    use crate::broker::LapinBroker;
    use crate::error::AmqpError;

    const SILENT: &str = "ruststream-req.dropped";

    // A dropped request must not leave its slot in the table: nobody is left to reclaim it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_dropped_request_leaves_no_entry_behind() {
        let Ok(url) = env::var("AMQP_TEST_URL") else {
            assert!(
                env::var_os("RUSTSTREAM_REQUIRE_LIVE").is_none(),
                "AMQP_TEST_URL is unset"
            );
            return;
        };
        let connected = LapinBroker::new(url).connect().await.expect("connect");
        let requester = connected.requester(LapinRequest::default());
        // The channel and reply consumer are up first, so every request below is published
        // before it is dropped.
        let Link::Amqp(conn) = &requester.link else {
            unreachable!("a live connection")
        };
        requester.state(conn, "nobody").await.expect("channel");
        // A queue that exists and is never consumed: the server takes every request and nobody
        // answers it.
        let silent = conn
            .live_connection(SILENT)
            .expect("live")
            .create_channel()
            .await
            .expect("channel");
        silent
            .queue_declare(
                SILENT.into(),
                QueueDeclareOptions {
                    exclusive: true,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .expect("declare");

        let dropped = join_all(
            repeat_with(|| {
                timeout(
                    Duration::from_millis(500),
                    requester.request(
                        OutgoingMessage::new(SILENT, b"ask"),
                        Duration::from_secs(30),
                    ),
                )
            })
            .take(1000),
        )
        .await;

        assert!(
            dropped.iter().all(Result::is_err),
            "no request was answered"
        );
        let left = requester
            .state
            .live()
            .expect("the channel is open")
            .waiting();
        assert_eq!(left, 0, "entries left by 1000 dropped requests");
        connected.shutdown().await.expect("shutdown");
    }

    // A request must not wait in a table that is closed: the channel behind it takes no replies.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_that_finds_its_table_closed_takes_a_fresh_channel() {
        let Ok(url) = env::var("AMQP_TEST_URL") else {
            assert!(
                env::var_os("RUSTSTREAM_REQUIRE_LIVE").is_none(),
                "AMQP_TEST_URL is unset"
            );
            return;
        };
        let connected = LapinBroker::new(url).connect().await.expect("connect");
        let requester = connected.requester(LapinRequest::default());
        let Link::Amqp(conn) = &requester.link else {
            unreachable!("a live connection")
        };
        let stale = requester.state(conn, "nobody").await.expect("channel");
        // The channel itself still looks open: only its table says that no reply comes.
        stale.close_for_test();

        let asked = requester
            .request(
                OutgoingMessage::new("ruststream-req.nobody", b"ask"),
                Duration::from_millis(500),
            )
            .await;

        assert!(
            matches!(asked, Err(AmqpError::RequestTimeout(_))),
            "a fresh channel takes the request, got {asked:?}"
        );
        let fresh = requester.state.live().expect("the channel is open");
        assert!(
            !Arc::ptr_eq(&stale, &fresh),
            "the closed table stayed in use"
        );
        connected.shutdown().await.expect("shutdown");
    }
}
