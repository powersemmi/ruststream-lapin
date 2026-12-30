//! Request/reply over `RabbitMQ` direct reply-to (`amq.rabbitmq.reply-to`).

// Without the `testing` feature a connection link has one variant, so a `match` on it has a
// single arm; the matches stay so that the in-process arm has its place when the feature is on.
#![cfg_attr(
    not(feature = "testing"),
    allow(clippy::infallible_destructuring_match)
)]

use std::fmt::{self, Debug, Formatter};
use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use lapin::options::BasicPublishOptions;
use lapin::types::ShortString;
#[cfg(feature = "asyncapi")]
use ruststream::asyncapi::Bindings;
use ruststream::{
    FromFramework, Lend, NoResponse, OutgoingMessage, PairError, PendingResponse,
    PublishMessageError, PublishOutcome, PublishPolicy, Publisher, Requester,
};
// Deprecated in the core, and still served.
#[allow(deprecated)]
use ruststream::RequestReply;
use tokio::time::{Instant, timeout as timeout_future, timeout_at};

use crate::broker::{AmqpConnection, ConnectedLapinBroker, Link};
use crate::channel::ChannelCell;
use crate::convert;
use crate::error::AmqpError;
#[cfg(feature = "testing")]
use crate::in_process::Inbox;
use crate::message::LapinMessage;
use crate::publish_policy::{LapinPublishPolicy, PublishOptions, publish_policy_bindings};
use crate::publish_step::LapinPublishOptions;
use crate::replies::{Ended, PendingReply, REPLY_TO, ReplyChannel, correlation_id};

/// How long a request waits when neither the policy nor the call says.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// The request/reply policy: pure declaration, constructible anywhere, pairing into
/// [`LapinRequester`].
///
/// Each request waits 10 seconds for its response unless [`timeout`](Self::timeout) says
/// otherwise.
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
/// use ruststream_lapin::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Order {
///     sku: String,
/// }
///
/// #[derive(Deserialize)]
/// struct Stock {
///     available: bool,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "inventory.check", response = Stock)]
/// struct CheckStock<'a> {
///     sku: &'a str,
/// }
///
/// #[subscriber("orders")]
/// async fn place(order: &Order, Out(inventory): Out<impl Requester>) -> HandlerOutcome {
///     let ask = CheckStock { sku: &order.sku };
///     match inventory.message(&ask).request().response().await {
///         Ok(stock) if stock.available => HandlerOutcome::ack(),
///         Ok(_) => HandlerOutcome::drop(),
///         Err(_) => HandlerOutcome::retry(),
///     }
/// }
///
/// fn app() -> RustStream {
///     let broker = LapinBroker::new("amqp://localhost:5672");
///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
///         let policy = LapinRequest::default()
///             .exchange("rpc")
///             .timeout(Duration::from_secs(2));
///         b.include(place).out(DefaultSlot, policy)
///     })
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct LapinRequest {
    options: PublishOptions,
    timeout: Duration,
    mandatory: bool,
}

impl Default for LapinRequest {
    fn default() -> Self {
        Self {
            options: PublishOptions {
                defaults: LapinPublishOptions {
                    persistent: Some(false),
                    ..LapinPublishOptions::default()
                },
                ..PublishOptions::default()
            },
            timeout: DEFAULT_TIMEOUT,
            mandatory: false,
        }
    }
}

impl LapinRequest {
    /// What this policy hands the requester it pairs into.
    ///
    /// The requester takes the value by move at `bind`; this borrow is for the document, which
    /// reads it.
    #[cfg(feature = "asyncapi")]
    pub(crate) const fn publish_options(&self) -> &PublishOptions {
        &self.options
    }

    /// Publishes requests to `exchange` instead of the default exchange.
    pub fn exchange(mut self, exchange: impl Into<String>) -> Self {
        self.options.exchange = exchange.into();
        self
    }

    /// How long each request waits for its response, counted from the sending. Defaults to 10
    /// seconds.
    ///
    /// One request departs from this with the publish builder's `timeout` step.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Ends a request as soon as the server says that no queue took it, with
    /// [`AmqpError::Unroutable`], instead of letting it wait out its time. Off by default.
    ///
    /// The requests carry the AMQP `mandatory` flag and the requester's channel is in confirm
    /// mode. A plain [`send`](ruststream::Publisher::send) through the same requester carries no
    /// flag. An `x-delayed-message` exchange returns a message it delivers later, so it does not
    /// go together with this setting.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::error::Error;
    /// use std::iter;
    /// use std::time::Duration;
    ///
    /// use ruststream::runtime::RETRY_COUNT_HEADER;
    /// use ruststream_lapin::AmqpError;
    /// use ruststream_lapin::prelude::*;
    /// use serde::{Deserialize, Serialize};
    ///
    /// #[derive(Deserialize)]
    /// struct Stock {
    ///     available: bool,
    /// }
    ///
    /// #[derive(Serialize, Outgoing)]
    /// #[outgoing(name = "inventory.check", response = Stock)]
    /// struct CheckStock<'a> {
    ///     sku: &'a str,
    /// }
    ///
    /// /// Whether the server returned the request. The broker's error is a link of the source
    /// /// chain, so the body names no requester type.
    /// fn unroutable(error: &(dyn Error + 'static)) -> bool {
    ///     iter::successors(Some(error), |&cause| cause.source()).any(|cause| {
    ///         matches!(cause.downcast_ref(), Some(AmqpError::Unroutable { .. }))
    ///     })
    /// }
    ///
    /// #[subscriber(RabbitQueue::new("orders").delay(Delay::dlx_ttl()))]
    /// async fn place(
    ///     sku: &String,
    ///     ctx: &mut Context<'_>,
    ///     Out(inventory): Out<impl Requester>,
    /// ) -> HandlerOutcome {
    ///     match inventory.message(&CheckStock { sku }).request().response().await {
    ///         Ok(stock) if stock.available => HandlerOutcome::ack(),
    ///         Ok(_) => HandlerOutcome::drop(),
    ///         // With no `inventory.check` queue the order is dead-lettered at once.
    ///         Err(error) if unroutable(&error) => {
    ///             tracing::error!(%error, "no inventory to ask");
    ///             HandlerOutcome::drop()
    ///         }
    ///         // Any other failure waits and is tried again, and after ten waits it is
    ///         // dead-lettered too.
    ///         Err(error) => {
    ///             tracing::warn!(%error, "the inventory did not answer");
    ///             let waits = ctx.headers().get_str(RETRY_COUNT_HEADER);
    ///             if waits.and_then(|count| count.parse().ok()).unwrap_or(0) >= 10 {
    ///                 return HandlerOutcome::drop();
    ///             }
    ///             HandlerOutcome::retry_after(Duration::from_secs(30))
    ///         }
    ///     }
    /// }
    ///
    /// // Declares `orders.dead`: RabbitMQ discards a message dead-lettered to a missing queue.
    /// #[subscriber("orders.dead")]
    /// async fn bury(sku: &String) -> HandlerOutcome {
    ///     tracing::error!(sku, "the order was never placed");
    ///     HandlerOutcome::ack()
    /// }
    ///
    /// fn app() -> RustStream {
    ///     let broker = LapinBroker::new("amqp://localhost:5672").declare_topology(true);
    ///     RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
    ///         b.include(place)
    ///             .out(DefaultSlot, LapinRequest::default().mandatory())
    ///             .dead_letter("orders.dead")
    ///             .include(bury)
    ///     })
    /// }
    /// ```
    pub fn mandatory(mut self) -> Self {
        self.mandatory = true;
        self
    }

    /// Whether requests are marked persistent (delivery mode 2). Defaults to `false`.
    ///
    /// One request departs from this with the publish builder's
    /// [`persistent`](crate::LapinPublishSteps::persistent) step.
    pub fn persistent(mut self, persistent: bool) -> Self {
        self.options.defaults.persistent = Some(persistent);
        self
    }

    /// The AMQP `priority` property requests carry. Unset by default.
    ///
    /// One request departs from this with the publish builder's
    /// [`priority`](crate::LapinPublishSteps::priority) step.
    pub fn priority(mut self, priority: u8) -> Self {
        self.options.defaults.priority = Some(priority);
        self
    }

    /// The AMQP per-message `expiration` (TTL) requests carry: the broker drops one once `ttl`
    /// has passed without it being consumed. Unset by default.
    ///
    /// Pair it with the per-request timeout: a request that expires on the broker reaches no
    /// responder, and its caller waits out the time of the request. The publish builder reports
    /// that as `RequestError::TimedOut`, [`request`](RequestReply::request) as
    /// [`AmqpError::RequestTimeout`].
    ///
    /// One request departs from this with the publish builder's
    /// [`expiration`](crate::LapinPublishSteps::expiration) step.
    pub fn expiration(mut self, ttl: Duration) -> Self {
        self.options.defaults.expiration = Some(ttl);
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
        let exchange = Arc::from(self.options.exchange.as_str());
        LapinRequester {
            link: connected.link().clone(),
            options: self.options,
            exchange,
            timeout: self.timeout,
            mandatory: self.mandatory,
            state: Arc::new(ChannelCell::new()),
            next_id: Arc::new(AtomicU64::new(0)),
        }
    }
}

/// Where the answer to a sent request arrives.
enum Awaited {
    Server(PendingReply),
    #[cfg(feature = "testing")]
    InProcess(Inbox),
}

impl Awaited {
    async fn answer(&mut self) -> Result<LapinMessage, AmqpError> {
        match self {
            Self::Server(pending) => pending.answer().await,
            #[cfg(feature = "testing")]
            Self::InProcess(inbox) => inbox.answer().await,
        }
    }
}

/// The live request/reply client over `RabbitMQ` direct reply-to.
///
/// A request, sent through the publish builder (`.message(&value).request()`) or with
/// [`request`](RequestReply::request), is published to the routing key named by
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
    /// The policy's exchange again, for a sent request to name without a copy.
    exchange: Arc<str>,
    timeout: Duration,
    mandatory: bool,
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
            .get(async move || ReplyChannel::open(conn, target, self.mandatory).await)
            .await
    }

    /// Enters a request into the table of a channel that is still taking them.
    async fn enter(
        &self,
        conn: &Arc<AmqpConnection>,
        target: &str,
        number: u64,
    ) -> Result<(Arc<ReplyChannel>, PendingReply), AmqpError> {
        let mut again = true;
        loop {
            let replies = self.state(conn, target).await?;
            match replies.wait(number) {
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

    /// Writes `msg` as a request. Dropping what comes back, or this future, gives the reply up.
    async fn send_as_request(
        &self,
        msg: &OutgoingMessage<'_>,
        settings: &LapinPublishOptions,
    ) -> Result<Awaited, AmqpError> {
        let conn = match &self.link {
            Link::Amqp(conn) => conn,
            #[cfg(feature = "testing")]
            Link::InProcess(bus) => {
                return Inbox::send(bus, &self.options.exchange, msg, settings, self.mandatory)
                    .map(Awaited::InProcess);
            }
        };
        conn.ensure_live(msg.name())?;
        let number = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (replies, pending) = self.enter(conn, msg.name(), number).await?;

        let properties = convert::properties_for_publish(msg.headers(), settings)?
            .with_reply_to(ShortString::from(REPLY_TO))
            .with_correlation_id(correlation_id(number));
        let exchange = convert::short(&self.options.exchange, "exchange name")?;
        let routing_key = convert::short(msg.name(), "routing key")?;

        #[cfg(feature = "testing")]
        conn.routes().published(&self.options.exchange, msg.name());
        // The confirm is not awaited here: the reply is the answer.
        let owed = replies.owed();
        let confirm = replies
            .channel()
            .basic_publish(
                exchange,
                routing_key,
                BasicPublishOptions {
                    mandatory: self.mandatory,
                    ..BasicPublishOptions::default()
                },
                msg.payload(),
                properties,
            )
            .await
            .map_err(AmqpError::publish)?;
        owed.confirm(confirm);
        Ok(Awaited::Server(pending))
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
        let exchange = convert::short(&self.options.exchange, "exchange name")?;
        let routing_key = convert::short(msg.name(), "routing key")?;
        let owed = state.owed();
        let confirm = state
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
        owed.confirm(confirm);
        Ok(())
    }
}

#[allow(deprecated)] // Deprecated in the core, and still served.
impl RequestReply for LapinRequester {
    type Reply = LapinMessage;

    /// Sends `msg` and awaits the correlated reply. A reply that does not come in time is logged
    /// as a warning of the target `ruststream_lapin`.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::RequestTimeout`] when no reply arrives within `timeout`,
    /// [`AmqpError::Unroutable`] when the policy is
    /// [`mandatory`](LapinRequest::mandatory) and no queue takes the request,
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
        // A request made this way has no call site to adjust its settings.
        let mut awaited = self
            .send_as_request(&msg, &self.options.resolve(None))
            .await?;
        timeout_future(timeout, awaited.answer())
            .await
            .unwrap_or_else(|_| {
                warn_out_of_time(NO_RESPONSE, &self.exchange, msg.name(), timeout);
                Err(AmqpError::RequestTimeout(timeout))
            })
    }
}

/// What the warning of a request out of time says once the request was sent.
const NO_RESPONSE: &str = "no response to the request came in time";
/// What it says when the time ran out first.
const NOT_SENT: &str = "the request was not sent in time";

/// Says which request ran out of time: the errors it ends with do not all carry that.
fn warn_out_of_time(what: &str, exchange: &str, routing_key: &str, waited: Duration) {
    tracing::warn!(
        target: "ruststream_lapin",
        exchange,
        routing_key,
        waited = ?waited,
        "{what}"
    );
}

/// The headers the requester fills for itself.
const OWN_HEADERS: [&str; 2] = ["correlation-id", "reply-to"];

impl Requester for LapinRequester {
    type Pending = LapinPendingResponse;

    /// Sends `msg` to the routing key it names and returns once it is written.
    ///
    /// The time of the request (`timeout`, or the policy's) starts here, so it covers opening the
    /// reply channel and any wait to publish. A request not sent by then is logged as a warning
    /// of the target `ruststream_lapin`.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::InvalidOptions`] when `msg` carries a `correlation-id` or `reply-to`
    /// header, which the requester sets itself; [`AmqpError::RequestTimeout`] when the time ran
    /// out before the request was sent; [`AmqpError::Closed`] once the broker has shut down; and
    /// [`AmqpError::Request`] / [`AmqpError::Publish`] on channel failures.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future gives the response up. The request itself may still have been
    /// published.
    async fn send_request(
        &self,
        msg: OutgoingMessage<'_>,
        options: Option<&Self::Options>,
        timeout: Option<Duration>,
        _by: FromFramework,
    ) -> Result<LapinPendingResponse, AmqpError> {
        if let Some(name) = OWN_HEADERS
            .into_iter()
            .find(|name| msg.headers().get(name).is_some())
        {
            return Err(AmqpError::InvalidOptions(format!(
                "a request sets `{name}` itself; send it without that header"
            )));
        }
        let timeout = timeout.unwrap_or(self.timeout);
        // A time too long for the clock is no limit.
        let until = Instant::now().checked_add(timeout);
        let settings = self.options.resolve(options);
        let sending = self.send_as_request(&msg, &settings);
        let awaited = match until {
            Some(until) => timeout_at(until, sending).await.unwrap_or_else(|_| {
                let waited = timeout + until.elapsed();
                warn_out_of_time(NOT_SENT, &self.exchange, msg.name(), waited);
                Err(AmqpError::RequestTimeout(timeout))
            })?,
            None => sending.await?,
        };
        Ok(LapinPendingResponse {
            awaited,
            exchange: Arc::clone(&self.exchange),
            routing_key: msg.name().into(),
            timeout,
            until,
        })
    }
}

/// A request that is sent and waits for its response, as
/// [`send_request`](Requester::send_request) of [`LapinRequester`] gives it back.
///
/// It owns what receives the response: one that arrives before [`wait`](PendingResponse::wait) is
/// called is kept, and dropping the value gives the response up.
///
/// # Examples
///
/// ```
/// use ruststream_lapin::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize)]
/// struct Stock {
///     available: bool,
/// }
///
/// #[derive(Serialize, Outgoing)]
/// #[outgoing(name = "inventory.check", response = Stock)]
/// struct CheckStock<'a> {
///     sku: &'a str,
/// }
///
/// /// Sends the question, records the order as waiting, then reads the answer.
/// async fn reserve<P: Requester>(inventory: &P, sku: &str) -> bool {
///     let Ok(sent) = inventory.message(&CheckStock { sku }).request().await else {
///         return false;
///     };
///     tracing::info!(sku, "waiting for the inventory");
///     sent.response().await.is_ok_and(|stock| stock.available)
/// }
/// ```
pub struct LapinPendingResponse {
    awaited: Awaited,
    exchange: Arc<str>,
    routing_key: Box<str>,
    timeout: Duration,
    until: Option<Instant>,
}

impl Debug for LapinPendingResponse {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LapinPendingResponse")
            .field("exchange", &self.exchange)
            .field("routing_key", &self.routing_key)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl PendingResponse for LapinPendingResponse {
    type Response = LapinMessage;
    type Error = AmqpError;

    /// Waits for the response until the time of the request runs out, which is logged as a
    /// warning of the target `ruststream_lapin`. A response that is already here is returned even
    /// past that time.
    async fn wait(mut self) -> Result<LapinMessage, NoResponse<AmqpError>> {
        let answer = self.awaited.answer();
        let answered = match self.until {
            Some(until) => {
                let Ok(answered) = timeout_at(until, answer).await else {
                    let waited = self.timeout + until.elapsed();
                    warn_out_of_time(NO_RESPONSE, &self.exchange, &self.routing_key, waited);
                    return Err(NoResponse::TimedOut);
                };
                answered
            }
            None => answer.await,
        };
        answered.map_err(NoResponse::Failed)
    }

    fn time_left(&self) -> Duration {
        self.until.map_or(Duration::MAX, |until| {
            until.saturating_duration_since(Instant::now())
        })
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
    use ruststream::{
        Broker, ConnectedBroker, FromFramework, OutgoingMessage, RequestReply, Requester,
    };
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sent_request_dropped_without_waiting_leaves_no_entry() {
        let Ok(url) = env::var("AMQP_TEST_URL") else {
            assert!(
                env::var_os("RUSTSTREAM_REQUIRE_LIVE").is_none(),
                "AMQP_TEST_URL is unset"
            );
            return;
        };
        let connected = LapinBroker::new(url).connect().await.expect("connect");
        let requester = connected.requester(LapinRequest::default());
        let sent = requester
            .send_request(
                OutgoingMessage::new("ruststream-req.nobody", b"ask"),
                None,
                None,
                FromFramework::__VALUE,
            )
            .await
            .expect("sent");
        let channel = requester.state.live().expect("the channel is open");
        assert_eq!(channel.waiting(), 1, "a sent request waits in the table");

        drop(sent);

        assert_eq!(channel.waiting(), 0, "a dropped request left its entry");
        connected.shutdown().await.expect("shutdown");
    }
}
