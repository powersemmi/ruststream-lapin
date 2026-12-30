//! The live half of publishing: the publishers a policy pairs into.
//!
//! Each of them exists only from a [`ConnectedLapinBroker`], so it always has a connection; the
//! declaration half (what to publish and how) lives in [`crate::publish_policy`].

// Without the `testing` feature a connection link has one variant, so a `match` on it has a
// single arm; the matches stay so that the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::future::ready;
use std::mem::replace;
#[cfg(feature = "testing")]
use std::mem::take;
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use futures::FutureExt;
use lapin::options::{BasicPublishOptions, ConfirmSelectOptions};
use lapin::protocol::AMQPErrorKind;
use lapin::protocol::constants::REPLY_SUCCESS;
use lapin::{BasicProperties, Channel, ErrorKind};
use lapin::{Confirmation, PublisherConfirm};
use ruststream::{
    FromFramework, HeaderMap, Lend, OutgoingFor, OutgoingMessage, PublishMessageError,
    PublishOutcome, Publisher, Take, TransactionalPublisher,
};
use tokio::sync::Mutex as AsyncMutex;

use crate::broker::{AmqpConnection, ConnectedLapinBroker, Link, check_server_tx};
use crate::channel::ChannelCell;
use crate::convert;
use crate::error::AmqpError;
#[cfg(feature = "testing")]
use crate::in_process::Bus;
use crate::publish_policy::PublishOptions;
use crate::publish_step::LapinPublishOptions;

/// One buffered publish: everything the flush needs to rebuild the frame the caller asked for.
///
/// The per-message settings are kept as the call site left them, not resolved against the policy
/// yet: the flush builds the frame, and resolving twice would let a policy change between the
/// buffering and the commit go unnoticed.
#[derive(Debug, Clone)]
pub(crate) struct Buffered {
    pub(crate) routing_key: String,
    pub(crate) payload: Bytes,
    pub(crate) headers: HeaderMap,
    pub(crate) options: LapinPublishOptions,
}

impl Buffered {
    /// A message a lending publisher buffered: the framework reuses that buffer for the next
    /// message, so the bytes are copied out of it. The header map is the publish's own and is
    /// taken with the rest of the message.
    pub(crate) fn lent(msg: OutgoingMessage<'_>, options: Option<&LapinPublishOptions>) -> Self {
        let (routing_key, payload, headers) = msg.into_parts();
        Self {
            routing_key: routing_key.to_owned(),
            payload: Bytes::copy_from_slice(payload),
            headers,
            options: options.copied().unwrap_or_default(),
        }
    }

    /// A message a transaction was handed: the buffer is the transaction's to keep, so the
    /// payload and the header map are taken as the framework wrote them.
    pub(crate) fn taken(msg: OutgoingFor<'_, Take>, options: Option<&LapinPublishOptions>) -> Self {
        let (routing_key, payload, headers) = msg.into_parts();
        Self {
            routing_key: routing_key.to_owned(),
            payload: payload.freeze(),
            headers,
            options: options.copied().unwrap_or_default(),
        }
    }
}

pub(crate) async fn do_publish(
    conn: &AmqpConnection,
    channel: &Channel,
    exchange: &str,
    routing_key: &str,
    payload: &[u8],
    properties: BasicProperties,
) -> Result<PublisherConfirm, AmqpError> {
    #[cfg(feature = "testing")]
    conn.routes().published(exchange, routing_key);
    #[cfg(not(feature = "testing"))]
    let _ = conn;
    channel
        .basic_publish(
            convert::short(exchange, "exchange name")?,
            convert::short(routing_key, "routing key")?,
            BasicPublishOptions::default(),
            payload,
            properties,
        )
        .await
        .map_err(AmqpError::publish)
}

/// The live fire-and-forget publisher, on the connection's shared publish channel. Cheap to
/// clone.
///
/// Paired from [`LapinPublish`](crate::LapinPublish), so it always has a connection. It aliases
/// that connection, though, and may outlive it: after the broker shuts down every publish
/// reports [`AmqpError::Closed`] instead of silently succeeding against a dead connection.
///
/// The `content-type`, `correlation-id`, `reply-to` and `message-id` headers ride in the AMQP
/// properties of those names, which are strings. A value that is not UTF-8, holds a NUL byte or
/// is over 255 bytes fails the publish with [`AmqpError::InvalidOptions`] naming the header, on
/// this publisher as on every other of the crate. A transaction of a [`ConfirmsPublisher`] buffers
/// the message as it is, and its commit fails instead.
#[derive(Debug, Clone)]
pub struct LapinPublisher {
    link: Link,
    options: PublishOptions,
}

impl LapinPublisher {
    pub(crate) fn new(connected: &ConnectedLapinBroker, options: PublishOptions) -> Self {
        Self {
            link: connected.link().clone(),
            options,
        }
    }
}

impl Publisher for LapinPublisher {
    /// `basic_publish` takes the payload as `&[u8]` and copies it into the frame it sends, so
    /// this publisher reads the bytes and keeps nothing.
    type Payload = Lend;
    type Error = AmqpError;
    type Options = LapinPublishOptions;

    /// Publishes `msg` without waiting for a broker confirm.
    ///
    /// The AMQP basic properties are `options` resolved over the policy's defaults; a call that
    /// adjusted nothing publishes with the policy's own settings.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Closed`] once the broker has shut down and
    /// [`AmqpError::Publish`] when the channel rejects the frame.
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

impl LapinPublisher {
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
        let channel = conn.live_publish_channel(msg.name()).await?;
        let properties =
            convert::properties_for_publish(msg.headers(), &self.options.resolve(options))?;
        // Without confirm_select on the channel the returned confirm resolves to NotRequested;
        // dropping it does not lose anything.
        let _confirm = do_publish(
            conn,
            &channel,
            &self.options.exchange,
            msg.name(),
            msg.payload(),
            properties,
        )
        .await?;
        Ok(())
    }
}

/// The live publisher that awaits broker confirms for every message.
///
/// Outside a transaction each [`send`](Publisher::send) resolves only once the broker
/// confirmed the message. Confirms buffer client-side, so this publisher offers both transaction
/// kinds:
///
/// * owned ([`OwnedTransactions`](ruststream::OwnedTransactions), the natural fit): every
///   [`transaction`](ruststream::OwnedTransactions::transaction) call opens an independent
///   [`ConfirmsTransaction`](crate::ConfirmsTransaction) that owns its buffer, so any number can
///   be open on one handle and the handle keeps publishing directly meanwhile;
/// * borrowed ([`TransactionalPublisher`]): the handle carries one buffer between
///   [`begin_transaction`](TransactionalPublisher::begin_transaction) and
///   [`commit`](TransactionalPublisher::commit), so a second begin while one is open errors.
///
/// Either way `commit` publishes the buffer in order and awaits all confirms, and `abort`
/// discards it without touching the broker.
///
/// Clones share one confirm channel and one handle-level transaction buffer. Like every live
/// publisher it aliases the connection and may outlive it: after shutdown every operation
/// reports [`AmqpError::Closed`].
#[derive(Debug, Clone)]
pub struct ConfirmsPublisher {
    link: Link,
    options: PublishOptions,
    channel: Arc<ChannelCell<Channel>>,
    txn: Arc<Mutex<Option<Vec<Buffered>>>>,
}

impl ConfirmsPublisher {
    pub(crate) fn new(connected: &ConnectedLapinBroker, options: PublishOptions) -> Self {
        Self {
            link: connected.link().clone(),
            options,
            channel: Arc::new(ChannelCell::new()),
            txn: Arc::new(Mutex::new(None)),
        }
    }

    /// The confirm channel, opened on first use and opened again once the broker closes it.
    ///
    /// Why lazily and not at pairing time: pairing is a synchronous constructor call (see
    /// [`LapinPublishPolicy`]), and a publisher that never publishes should hold no channel. Why
    /// again: a rejected publish closes the channel, and a publisher that kept the dead one would
    /// never send anything through this handle again.
    async fn channel(&self, conn: &AmqpConnection, target: &str) -> Result<Channel, AmqpError> {
        self.channel
            .get(async move || {
                let channel = conn
                    .live_connection(target)?
                    .create_channel()
                    .await
                    .map_err(AmqpError::publish)?;
                channel
                    .confirm_select(ConfirmSelectOptions::default())
                    .await
                    .map_err(AmqpError::publish)?;
                Ok(channel)
            })
            .await
    }

    /// Publishes `buffered` in order on the confirm channel and awaits every confirm.
    ///
    /// The flush of the owned transaction kind ([`ConfirmsTransaction`]), whose contract loses
    /// the buffer on a failed commit - redelivery of the inputs is the recovery path - so it
    /// needs no bookkeeping about what was sent. The borrowed kind keeps its own flush: its
    /// buffer is shared with the handle, which is state this one does not have.
    pub(crate) async fn flush_owned(&self, buffered: &[Buffered]) -> Result<(), AmqpError> {
        // The whole buffer rides one channel; the first routing key names the flush in any
        // connection-level diagnostic.
        let Some(first) = buffered.first() else {
            return Ok(());
        };
        let conn = match &self.link {
            Link::Amqp(conn) => conn,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => return self.options.flush_in_process(bus, buffered),
        };
        conn.ensure_live(&first.routing_key)?;
        let channel = self.channel(conn, &first.routing_key).await?;

        let mut confirms = Vec::with_capacity(buffered.len());
        for entry in buffered {
            let properties = convert::properties_for_publish(
                &entry.headers,
                &self.options.resolve(Some(&entry.options)),
            )?;
            let confirm = do_publish(
                conn,
                &channel,
                &self.options.exchange,
                &entry.routing_key,
                &entry.payload,
                properties,
            )
            .await?;
            confirms.push((&entry.routing_key, confirm));
        }
        for (routing_key, confirm) in confirms {
            let confirmation = confirm.await.map_err(AmqpError::publish)?;
            confirmation_ok(&confirmation, routing_key)?;
        }
        Ok(())
    }

    async fn publish_confirmed(
        &self,
        routing_key: &str,
        payload: &[u8],
        headers: &HeaderMap,
        options: Option<&LapinPublishOptions>,
    ) -> Result<(), AmqpError> {
        let conn = match &self.link {
            Link::Amqp(conn) => conn,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                return bus.publish(
                    &self.options.exchange,
                    routing_key,
                    payload,
                    headers,
                    &self.options.resolve(options),
                );
            }
        };
        conn.ensure_live(routing_key)?;
        let channel = self.channel(conn, routing_key).await?;
        let properties = convert::properties_for_publish(headers, &self.options.resolve(options))?;
        let confirm = do_publish(
            conn,
            &channel,
            &self.options.exchange,
            routing_key,
            payload,
            properties,
        )
        .await?
        .await
        .map_err(AmqpError::publish)?;
        confirmation_ok(&confirm, routing_key)
    }
}

fn confirmation_ok(confirmation: &Confirmation, routing_key: &str) -> Result<(), AmqpError> {
    if confirmation.is_nack() {
        return Err(AmqpError::Publish(
            format!("the broker negatively confirmed the publish to {routing_key:?}").into(),
        ));
    }
    Ok(())
}

impl Publisher for ConfirmsPublisher {
    /// `basic_publish` takes the payload as `&[u8]` and copies it into the frame it sends, so
    /// this publisher reads the bytes and keeps nothing.
    type Payload = Lend;
    type Error = AmqpError;
    type Options = LapinPublishOptions;

    /// Publishes `msg`, awaiting the broker confirm (or buffering inside a transaction).
    ///
    /// The AMQP basic properties are `options` resolved over the policy's defaults. Inside a
    /// transaction they are buffered with the message and resolved at the commit.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Closed`] once the broker has shut down and [`AmqpError::Publish`]
    /// when the channel rejects the frame or the broker returns a negative confirm.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe outside a transaction: dropping the future may leave the message
    /// published but unconfirmed. Inside a transaction buffering is synchronous and dropping the
    /// future is harmless.
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Lend> {
        {
            let mut txn = self.txn.lock().expect("transaction buffer mutex poisoned");
            if let Some(buffer) = txn.as_mut() {
                buffer.push(Buffered::lent(msg, options));
                return Ok(());
            }
        }
        self.publish_confirmed(msg.name(), msg.payload(), msg.headers(), options)
            .await
            .map_err(|error| PublishMessageError::with_message(error, msg))
    }
}

impl TransactionalPublisher for ConfirmsPublisher {
    /// Opens the buffering transaction.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Transaction`] when a transaction is already open on this handle;
    /// the open transaction is left untouched.
    fn begin_transaction(&self) -> impl Future<Output = Result<(), Self::Error>> {
        let already_open = {
            let mut txn = self.txn.lock().expect("transaction buffer mutex poisoned");
            let open = txn.is_some();
            if !open {
                *txn = Some(Vec::new());
            }
            open
        };
        if already_open {
            return ready(Err(AmqpError::Transaction(
                "a transaction is already open on this confirms publisher; commit or abort it \
                 before beginning another"
                    .to_owned(),
            )));
        }
        ready(Ok(()))
    }

    /// Publishes the buffered messages in order and awaits every confirm.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Transaction`] when no transaction is open, and
    /// [`AmqpError::Publish`] when any message fails to publish or the broker returns a negative
    /// confirm. Messages already flushed stay published: publisher confirms give durability per
    /// message, not atomicity across them.
    async fn commit(&self) -> Result<(), Self::Error> {
        let buffered = {
            let mut txn = self.txn.lock().expect("transaction buffer mutex poisoned");
            txn.take()
        };
        let Some(buffered) = buffered else {
            return Err(AmqpError::Transaction(
                "commit with no open transaction on this confirms publisher".to_owned(),
            ));
        };
        if buffered.is_empty() {
            return Ok(());
        }

        let conn = match &self.link {
            Link::Amqp(conn) => conn,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => return self.options.flush_in_process(bus, &buffered),
        };
        let target = buffered[0].routing_key.as_str();
        conn.ensure_live(target)?;
        let channel = self.channel(conn, target).await?;
        let mut confirms = Vec::with_capacity(buffered.len());
        for entry in &buffered {
            let properties = convert::properties_for_publish(
                &entry.headers,
                &self.options.resolve(Some(&entry.options)),
            )?;
            let confirm = do_publish(
                conn,
                &channel,
                &self.options.exchange,
                &entry.routing_key,
                &entry.payload,
                properties,
            )
            .await?;
            confirms.push((&entry.routing_key, confirm));
        }
        for (routing_key, confirm) in confirms {
            let confirmation = confirm.await.map_err(AmqpError::publish)?;
            confirmation_ok(&confirmation, routing_key)?;
        }
        Ok(())
    }

    /// Discards the buffered messages without publishing anything.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Transaction`] when no transaction is open.
    fn abort(&self) -> impl Future<Output = Result<(), Self::Error>> {
        let discarded = self
            .txn
            .lock()
            .expect("transaction buffer mutex poisoned")
            .take();
        if discarded.is_none() {
            return ready(Err(AmqpError::Transaction(
                "abort with no open transaction on this confirms publisher".to_owned(),
            )));
        }
        ready(Ok(()))
    }
}

/// The live publisher backed by AMQP server transactions (`tx.select` / `tx.commit` /
/// `tx.rollback`).
///
/// Between [`begin_transaction`](TransactionalPublisher::begin_transaction) and
/// [`commit`](TransactionalPublisher::commit) messages accumulate on the broker inside the
/// channel transaction and are published at commit;
/// [`abort`](TransactionalPublisher::abort) rolls them back server-side. Outside a transaction
/// [`send`](Publisher::send) behaves like the fire-and-forget publisher.
///
/// `RabbitMQ` does not make a commit
/// [atomic](https://www.rabbitmq.com/docs/semantics), not even for one queue: a commit that fails
/// half way may have published a part of the transaction. `RabbitMQ` 4.3.6 and later also close
/// the channel of a transaction that holds more than `channel_tx_message_max` (10000 by default)
/// uncommitted publishes.
///
/// Only the borrowed transaction kind ([`TransactionalPublisher`]) applies here, unlike
/// [`ConfirmsPublisher`]: `tx.select` puts the channel itself into transactional mode, so the
/// transaction is channel state with exactly one instance, and there is no buffer for an owned
/// [`Transaction`](ruststream::Transaction) value to own.
///
/// Automatic recovery must remain disabled (the default); see
/// [`LapinBroker::auto_recover`](crate::LapinBroker::auto_recover). Operations return
/// [`AmqpError::InvalidOptions`] while automatic recovery is enabled.
///
/// Clones share the transactional channel and its open/closed state. Interleaving `publish`
/// and `begin_transaction`/`commit` from concurrent tasks is not supported: which side of the
/// transaction boundary a concurrent publish lands on would be a race either way. Like every
/// live publisher it aliases the connection and may outlive it: after shutdown every operation
/// reports [`AmqpError::Closed`].
#[derive(Debug, Clone)]
pub struct ServerTxPublisher {
    link: Link,
    options: PublishOptions,
    channel: Arc<ChannelCell<Channel>>,
    open: Arc<Mutex<bool>>,
    /// Held by a begin until its transaction is open, so no other begin replaces the channel of a
    /// transaction that opened while it waited for the server.
    beginning: Arc<AsyncMutex<()>>,
    auto_recover: bool,
    /// The in-process stand for the messages a server stages inside the channel transaction.
    #[cfg(feature = "testing")]
    staged: Arc<Mutex<Vec<Buffered>>>,
}

impl ServerTxPublisher {
    pub(crate) fn new(connected: &ConnectedLapinBroker, options: PublishOptions) -> Self {
        Self {
            link: connected.link().clone(),
            options,
            channel: Arc::new(ChannelCell::new()),
            open: Arc::new(Mutex::new(false)),
            beginning: Arc::new(AsyncMutex::new(())),
            auto_recover: connected.auto_recover(),
            #[cfg(feature = "testing")]
            staged: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// The channel the next transaction opens on, opened on first use and after a transaction
    /// that did not end cleanly; see [`ConfirmsPublisher::channel`] for why it is not opened at
    /// pairing time.
    async fn tx_channel(&self, conn: &AmqpConnection, target: &str) -> Result<Channel, AmqpError> {
        self.channel
            .get(async move || {
                let channel = conn
                    .live_connection(target)?
                    .create_channel()
                    .await
                    .map_err(AmqpError::publish)?;
                channel.tx_select().await.map_err(AmqpError::publish)?;
                Ok(channel)
            })
            .await
    }

    /// Whether a transaction is open, locked: what reads or changes it together with the channel
    /// or the staged messages holds the guard meanwhile.
    fn state(&self) -> MutexGuard<'_, bool> {
        self.open.lock().expect("transaction state mutex poisoned")
    }

    fn is_open(&self) -> bool {
        *self.state()
    }

    /// The channel of the open transaction, or `None` when none is open.
    ///
    /// A publish never opens a channel for a transaction: one that died is handed back as it is.
    /// The flag and the channel are read under one lock, so the channel belongs to the transaction
    /// found open. That holds until the lock is released: a commit or an abort that ends before the
    /// publish is sent puts the channel back, and the message then waits there for the next
    /// transaction. This is the interleaving the type's documentation does not support.
    fn staging_channel(&self) -> Result<Option<Channel>, AmqpError> {
        let open = self.state();
        let held = open.then(|| self.channel.held());
        drop(open);
        held.map(|channel| channel.ok_or_else(channel_gone))
            .transpose()
    }

    /// Ends the open transaction for every clone of the handle, whatever the call that ends it
    /// comes to, and hands over what it staged.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Transaction`] when none is open.
    fn end_transaction<Staged>(
        &self,
        operation: &str,
        hand_over: impl FnOnce() -> Staged,
    ) -> Result<Staged, AmqpError> {
        let mut open = self.state();
        let staged = replace(&mut *open, false).then(hand_over);
        drop(open);
        staged.ok_or_else(|| {
            AmqpError::Transaction(format!(
                "{operation} with no open transaction on this server-transactional publisher"
            ))
        })
    }
}

/// The channel of a transaction that is ending, out of the publisher until the server answers.
///
/// Dropped with the channel still in it (the call failed or was dropped half way), it closes the
/// channel, so the server discards what is staged there even while a publish on another task still
/// holds a clone.
struct Unfinished(Option<Arc<Channel>>);

impl Drop for Unfinished {
    fn drop(&mut self) {
        if let Some(channel) = self.0.take() {
            // One poll sends `channel.close`; a destructor cannot wait for the answer. A channel
            // that is closed already refuses, which leaves nothing to do.
            let _ = channel
                .close(REPLY_SUCCESS, "transaction abandoned".into())
                .now_or_never();
        }
    }
}

/// Whether a failed rollback left nothing to roll back: the server has closed the channel, and
/// dropped what was staged on it, while the connection lives.
fn discarded_by_server(error: &lapin::Error) -> bool {
    match error.kind() {
        ErrorKind::InvalidChannelState(..) => true,
        ErrorKind::ProtocolError(reply) => matches!(reply.kind(), AMQPErrorKind::Soft(_)),
        _ => false,
    }
}

fn channel_gone() -> AmqpError {
    AmqpError::Transaction(
        "the transactional channel is gone; the open transaction cannot be published into or \
         committed"
            .to_owned(),
    )
}

impl Publisher for ServerTxPublisher {
    /// `basic_publish` takes the payload as `&[u8]` and copies it into the frame it sends, so
    /// this publisher reads the bytes and keeps nothing.
    type Payload = Lend;
    type Error = AmqpError;
    type Options = LapinPublishOptions;

    /// Publishes `msg`: into the open server transaction, or plainly when none is open.
    ///
    /// The AMQP basic properties are `options` resolved over the policy's defaults, either way.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Closed`] once the broker has shut down and [`AmqpError::Publish`]
    /// when the channel rejects the frame.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: dropping the future may leave the message queued in the transaction or
    /// not.
    async fn send<'msg>(
        &self,
        msg: OutgoingMessage<'msg>,
        options: Option<&Self::Options>,
        _by: FromFramework,
    ) -> PublishOutcome<'msg, Self::Error, Lend> {
        if let Err(error) = check_server_tx(self.auto_recover) {
            return Err(PublishMessageError::with_message(error, msg));
        }
        let conn = match &self.link {
            Link::Amqp(conn) => conn,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                let resolved = self.options.resolve(options);
                // The state stays locked while the message is staged, so it cannot slip into a
                // later transaction.
                let open = self.state();
                if !*open {
                    drop(open);
                    return bus
                        .publish(
                            &self.options.exchange,
                            msg.name(),
                            msg.payload(),
                            msg.headers(),
                            &resolved,
                        )
                        .map_err(|error| PublishMessageError::with_message(error, msg));
                }
                // The frame is checked as the server checks it when it stages the message.
                if let Err(error) =
                    bus.check(&self.options.exchange, msg.name(), msg.headers(), &resolved)
                {
                    return Err(PublishMessageError::with_message(error, msg));
                }
                self.staged
                    .lock()
                    .expect("staged transaction mutex poisoned")
                    .push(Buffered::lent(msg, options));
                drop(open);
                return Ok(());
            }
        };
        // `basic_publish` only reads the frame, so a refused message goes back whole.
        self.send_live(conn, &msg, options)
            .await
            .map_err(|error| PublishMessageError::with_message(error, msg))
    }
}

impl ServerTxPublisher {
    async fn send_live(
        &self,
        conn: &AmqpConnection,
        msg: &OutgoingMessage<'_>,
        options: Option<&LapinPublishOptions>,
    ) -> Result<(), AmqpError> {
        let properties =
            convert::properties_for_publish(msg.headers(), &self.options.resolve(options))?;
        // The transaction is channel state, so an open one is published into the channel that
        // holds it; outside one the connection's shared channel carries the message.
        let channel = match self.staging_channel()? {
            Some(channel) => {
                conn.ensure_live(msg.name())?;
                channel
            }
            None => conn.live_publish_channel(msg.name()).await?,
        };
        let _confirm = do_publish(
            conn,
            &channel,
            &self.options.exchange,
            msg.name(),
            msg.payload(),
            properties,
        )
        .await?;
        Ok(())
    }
}

/// The transaction target named in diagnostics: server transactions are a property of the
/// channel, not of one routing key.
const TX_TARGET: &str = "the transactional channel";

impl TransactionalPublisher for ServerTxPublisher {
    /// Opens a server transaction (`tx.select` on first use).
    ///
    /// A transaction scope dropped without `commit` or `abort` leaves the transaction open: its
    /// messages stay staged and invisible, and the next begin is refused.
    /// [`abort`](TransactionalPublisher::abort) on the publisher, however late, rolls them back
    /// and frees it.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Transaction`] when a transaction is already open on this handle
    /// (the open transaction is left untouched), [`AmqpError::Closed`] once the broker has shut
    /// down, and [`AmqpError::Publish`] when the transactional channel cannot be set up.
    async fn begin_transaction(&self) -> Result<(), Self::Error> {
        check_server_tx(self.auto_recover)?;
        let _beginning = self.beginning.lock().await;
        if self.is_open() {
            return Err(AmqpError::Transaction(
                "a transaction is already open on this server-transactional publisher; commit or \
                 abort it before beginning another"
                    .to_owned(),
            ));
        }
        match &self.link {
            Link::Amqp(conn) => {
                conn.ensure_live(TX_TARGET)?;
                self.tx_channel(conn, TX_TARGET).await?;
            }
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => bus.ensure_live(TX_TARGET)?,
        }
        *self.state() = true;
        Ok(())
    }

    /// Commits the open server transaction.
    ///
    /// The transaction is over for the publisher and its clones once this call has started,
    /// whatever comes of it. After a failure the channel is closed, and the next
    /// [`begin_transaction`](TransactionalPublisher::begin_transaction) opens a fresh one.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Transaction`] when no transaction is open,
    /// [`AmqpError::Closed`] once the broker has shut down, and [`AmqpError::Publish`] when the
    /// commit fails. A commit that could not be sent published nothing. Once it was sent, a
    /// failure leaves the outcome unknown, and the error says so: all, a part or none of the
    /// messages may have been published. The service then has the input redelivered and expects
    /// duplicates.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: a dropped call ends the transaction and closes the channel, and the
    /// outcome is unknown in the same way.
    async fn commit(&self) -> Result<(), Self::Error> {
        check_server_tx(self.auto_recover)?;
        let conn = match &self.link {
            Link::Amqp(conn) => conn,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                let staged = self.end_transaction("commit", || {
                    take(
                        &mut *self
                            .staged
                            .lock()
                            .expect("staged transaction mutex poisoned"),
                    )
                })?;
                bus.ensure_live(TX_TARGET)?;
                // The server takes an oversized body into the transaction and refuses the commit,
                // which then publishes none of it.
                for entry in &staged {
                    Bus::check_size(&entry.routing_key, entry.payload.len())?;
                }
                // Nothing staged is visible before this; the publishes go out in order.
                return self.options.flush_in_process(bus, &staged);
            }
        };
        let mut ending = Unfinished(self.end_transaction("commit", || self.channel.take())?);
        let channel = ending.0.as_deref().ok_or_else(channel_gone)?;
        conn.ensure_live(TX_TARGET)?;
        channel.tx_commit().await.map_err(AmqpError::commit)?;
        if let Some(channel) = ending.0.take() {
            self.channel.restore(channel);
        }
        Ok(())
    }

    /// Rolls back the open server transaction.
    ///
    /// The transaction is over for the publisher and its clones once this call has started,
    /// whatever comes of it. A channel the server has closed took the staged messages with it, so
    /// the call succeeds. After a failure the channel is closed, and the next
    /// [`begin_transaction`](TransactionalPublisher::begin_transaction) opens a fresh one.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Transaction`] when no transaction is open,
    /// [`AmqpError::Closed`] once the broker has shut down or the connection is lost, and
    /// [`AmqpError::Publish`] when `tx.rollback` fails on a live connection.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe: a dropped call ends the transaction and closes the channel, so nothing
    /// staged is published.
    async fn abort(&self) -> Result<(), Self::Error> {
        check_server_tx(self.auto_recover)?;
        let conn = match &self.link {
            Link::Amqp(conn) => conn,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                self.end_transaction("abort", || {
                    self.staged
                        .lock()
                        .expect("staged transaction mutex poisoned")
                        .clear();
                })?;
                return bus.ensure_live(TX_TARGET);
            }
        };
        let mut ending = Unfinished(self.end_transaction("abort", || self.channel.take())?);
        let channel = ending.0.as_deref().ok_or_else(channel_gone)?;
        let connection = conn.live_connection(TX_TARGET)?;
        match channel.tx_rollback().await {
            Ok(()) => {
                if let Some(channel) = ending.0.take() {
                    self.channel.restore(channel);
                }
                Ok(())
            }
            Err(_) if !connection.status().connected() => Err(AmqpError::closed(TX_TARGET)),
            Err(error) if discarded_by_server(&error) => Ok(()),
            Err(error) => Err(AmqpError::publish(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::env;

    use ruststream::{
        Broker, BytesMut, OutgoingFor, OutgoingMessage, Take, TransactionalPublisher,
    };

    use super::{Buffered, Unfinished};
    use crate::{LapinBroker, LapinPublish};

    /// A publish on another task holds a clone of the channel, so dropping the publisher's handle
    /// alone would leave it open with its staged messages.
    #[tokio::test]
    async fn an_abandoned_transaction_channel_closes_while_a_clone_holds_it() {
        let Ok(url) = env::var("AMQP_TEST_URL") else {
            assert!(
                env::var_os("RUSTSTREAM_REQUIRE_LIVE").is_none(),
                "AMQP_TEST_URL is unset"
            );
            return;
        };
        let broker = LapinBroker::new(url).connect().await.expect("connect");
        let publisher = broker.publisher(LapinPublish::default().server_tx());
        publisher.begin_transaction().await.expect("begin");
        let held = publisher.channel.held().expect("the transaction's channel");

        drop(Unfinished(publisher.channel.take()));

        assert!(!held.status().connected(), "{:?}", held.status());
    }

    /// Content equality cannot tell a hand-over from a copy, so the buffer the framework wrote is
    /// identified by its address.
    #[test]
    fn a_buffered_message_keeps_the_buffer_the_framework_wrote() {
        let payload = BytesMut::from(&br#"{"id":1}"#[..]);
        let written = payload.as_ptr();
        let msg: OutgoingFor<'_, Take> = OutgoingMessage::produced("orders", payload);

        let buffered = Buffered::taken(msg, None);

        assert_eq!(
            buffered.payload.as_ptr(),
            written,
            "a transaction keeps the message until the commit, so it takes the buffer rather \
             than copying out of it"
        );
    }
}
