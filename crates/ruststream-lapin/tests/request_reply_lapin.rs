//! Request/reply on the in-process transport: the RPC pair a service ships, run in process with
//! the same policies it mounts on `RabbitMQ`.
//!
//! The in-process transport reproduces the convention: a private reply address per request, a
//! generated correlation id, a reply that does not correlate dropped rather than resolving the
//! call, and a timeout when nobody answers. Direct reply-to being channel state the broker
//! rewrites per request belongs to the server, and is covered against a live one by
//! `tests/request_reply_live_lapin.rs` and the request/reply conformance suite in
//! `tests/conformance_lapin.rs`.

#![cfg(feature = "testing")]

use std::convert::Infallible;
use std::error::Error;
use std::fmt::{Debug, Write};
use std::iter;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::{Instant, timeout};

use ruststream::codec::{Codec, JsonCodec};
use ruststream::runtime::{Outgoing, PublishLayer, PublishNext, PublishPipeline, RequestError};
use ruststream::testing::{InProcess, TestApp};
use ruststream::{
    ConnectedBroker, FromFramework, FromRef, NoResponse, OutgoingMessage, PendingResponse, Settle,
    Subscriber,
};
use ruststream_lapin::prelude::*;
use ruststream_lapin::{AmqpError, ConnectedLapinBroker, LapinMessage};
use serde::{Deserialize, Serialize};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::set_default;
use tracing::{Event, Level, Metadata};

/// The address the service's broker is built with; the in-process mode dials nothing.
const URI: &str = "amqp://localhost:5672";

const RPC_TIMEOUT: Duration = Duration::from_secs(1);
/// Short enough to keep the negative cases quick, long enough not to race a busy runner.
const MISS_TIMEOUT: Duration = Duration::from_millis(200);

#[derive(Debug, Deserialize, Outgoing, Serialize)]
struct Order {
    sku: String,
}

#[derive(Debug, Deserialize, Outgoing, Serialize)]
struct CheckStock {
    sku: String,
}

#[derive(Debug, Deserialize, Outgoing, Serialize)]
struct Stock {
    available: bool,
}

/// What the ordering handler concluded, so the test can read the RPC result out of the app.
#[derive(Clone, Default)]
struct Decisions(Arc<Mutex<Vec<String>>>);

#[derive(Clone, FromRef)]
struct RpcState {
    decisions: Decisions,
}

// The responder: an ordinary handler whose reply is redirected to the requester's private
// address by the crate's own transform.
#[subscriber("inventory.check", reply("inventory.unrouted"))]
async fn check_stock(ask: &CheckStock) -> Stock {
    Stock {
        available: ask.sku != "unobtainium",
    }
}

// The requester: a handler that calls the other service in the middle of its own message flow,
// bounded by the capability alone, so the same body mounts on a server.
#[subscriber("orders")]
async fn place_order(
    order: &Order,
    Out(inventory): Out<impl RequestReply>,
    State(decisions): State<Decisions>,
) -> HandlerOutcome {
    let payload = JsonCodec
        .encode(&CheckStock {
            sku: order.sku.clone(),
        })
        .expect("the request encodes");
    let decision = match inventory
        .request(
            OutgoingMessage::new("inventory.check", payload.as_ref()),
            RPC_TIMEOUT,
        )
        .await
    {
        Ok(reply) => {
            let stock: Stock = JsonCodec
                .decode(reply.payload())
                .expect("the reply decodes");
            if stock.available {
                "accepted".to_owned()
            } else {
                "rejected".to_owned()
            }
        }
        Err(err) => format!("unavailable: {err}"),
    };
    decisions
        .0
        .lock()
        .expect("decisions mutex poisoned")
        .push(decision);
    HandlerOutcome::ack()
}

/// Starts the RPC pair in one app and hands back the harness plus the decisions it records.
// why: the harness future is not `Send` in 0.8, and the tests drive it on their own task.
#[allow(clippy::future_not_send)]
async fn rpc_pair() -> (TestApp<RpcState>, Decisions) {
    let decisions = Decisions::default();
    let recorded = decisions.clone();
    let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
        .on_startup(async move |()| Ok::<_, Infallible>(RpcState { decisions }))
        .with_broker(LapinBroker::new(URI), |b| {
            b.include(place_order)
                .out(DefaultSlot, Request::default())
                .build()
                .include(check_stock)
                .out(Reply, Publish::default())
                .transform(DirectReplyTo)
        });
    (TestApp::start(app).await.expect("start"), recorded)
}

// The definition of done for the capability: a handler bounded `Out<impl RequestReply>` mounts in
// process through the production policy, and the call really resolves through a responder
// running in the same app.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_binding_request_reply_mounts_and_gets_its_answer() {
    let (tb, decisions) = rpc_pair().await;

    tb.broker::<LapinBroker>()
        .message(&Order {
            sku: "widget".to_owned(),
        })
        .to("orders")
        .publish()
        .await
        .expect("publish must drive the RPC round trip to quiescence");
    tb.broker::<LapinBroker>()
        .message(&Order {
            sku: "unobtainium".to_owned(),
        })
        .to("orders")
        .publish()
        .await
        .expect("publish must drive the RPC round trip to quiescence");

    assert_eq!(
        decisions
            .0
            .lock()
            .expect("decisions mutex poisoned")
            .clone(),
        vec!["accepted".to_owned(), "rejected".to_owned()],
        "each order is settled by the reply its own request received"
    );
    tb.broker::<LapinBroker>()
        .subscriber("orders")
        .assert_called(2)
        .settled(HandlerOutcome::ack());
    tb.broker::<LapinBroker>()
        .subscriber("inventory.check")
        .assert_called(2);

    tb.shutdown().await.expect("shutdown");
}

// The negative case a service codes against: nobody consumes the request queue, so the call
// fails on its own deadline instead of hanging.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_request_times_out() {
    let broker = LapinBroker::new(URI)
        .connect_in_process()
        .await
        .expect("connect");
    let requester = broker.requester(LapinRequest::default());

    let asked = requester
        .request(OutgoingMessage::new("inventory.check", b"{}"), MISS_TIMEOUT)
        .await;

    assert!(
        matches!(asked, Err(AmqpError::RequestTimeout(waited)) if waited == MISS_TIMEOUT),
        "an unanswered request must time out, got: {asked:?}"
    );
    broker.shutdown().await.expect("shutdown");
}

// With `mandatory`, a request no queue takes ends as the server ends it: with the exchange and
// the key it was published under, through both ways of asking. Sending still succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mandatory_request_that_reaches_no_subscription_ends_at_once() {
    let broker = LapinBroker::new(URI)
        .connect_in_process()
        .await
        .expect("connect");
    for exchange in ["", "rpc.topic"] {
        let requester = broker.requester(LapinRequest::default().exchange(exchange).mandatory());
        let nowhere = || OutgoingMessage::new("inventory.nowhere", b"{}");

        let asked = timeout(RPC_TIMEOUT, requester.request(nowhere(), RPC_TIMEOUT * 30))
            .await
            .expect("no waiting out the time");
        assert_unroutable(asked, exchange);

        let sent = requester
            .send_request(nowhere(), None, None, FromFramework::__VALUE)
            .await
            .expect("the request is sent");
        let waited = timeout(RPC_TIMEOUT, sent.wait())
            .await
            .expect("no waiting out the time");
        match waited {
            Err(NoResponse::Failed(error)) => assert_unroutable::<()>(Err(error), exchange),
            other => panic!("expected the refusal, got: {other:?}"),
        }

        // A publish that asks for no answer carries no flag.
        requester
            .publish(nowhere(), None)
            .await
            .expect("an unrouted publish is taken");
    }
    broker.shutdown().await.expect("shutdown");
}

fn assert_unroutable<T: Debug>(outcome: Result<T, AmqpError>, expected: &str) {
    let Err(error) = outcome else {
        panic!("expected the refusal, got: {outcome:?}")
    };
    let said = error.to_string();
    assert!(
        matches!(
            &error,
            AmqpError::Unroutable { exchange, routing_key }
                if exchange == expected && routing_key == "inventory.nowhere"
        ),
        "{error:?}"
    );
    let named = if expected.is_empty() {
        "the default exchange"
    } else {
        expected
    };
    assert!(
        said.contains(named) && said.contains("\"inventory.nowhere\""),
        "{said}"
    );
}

// An auto-delete queue goes with its last consumer, whether or not the service declared it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mandatory_request_to_an_auto_deleted_queue_is_unroutable() {
    for declares in [false, true] {
        let broker = LapinBroker::new(URI)
            .declare_topology(declares)
            .connect_in_process()
            .await
            .expect("connect");
        let responder = broker
            .subscribe(RabbitQueue::new("inventory.nowhere").auto_delete(true))
            .await
            .expect("subscribe");
        drop(responder);
        let requester = broker.requester(LapinRequest::default().mandatory());

        let asked = requester
            .request(
                OutgoingMessage::new("inventory.nowhere", b"{}"),
                MISS_TIMEOUT,
            )
            .await;
        assert_unroutable(asked, "");
        broker.shutdown().await.expect("shutdown");
    }
}

// A queue a subscription consumes takes the request, so `mandatory` changes nothing for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mandatory_request_that_is_routed_waits_for_its_reply() {
    let broker = LapinBroker::new(URI)
        .connect_in_process()
        .await
        .expect("connect");
    let mut responder = broker
        .subscribe(RabbitQueue::new("inventory.check"))
        .await
        .expect("subscribe");
    let mut asks = std::pin::pin!(responder.stream());
    let requester = broker.requester(LapinRequest::default().mandatory());

    let asked = requester.request(OutgoingMessage::new("inventory.check", b"{}"), MISS_TIMEOUT);
    let (outcome, ()) = tokio::join!(asked, async {
        let msg = futures::StreamExt::next(&mut asks)
            .await
            .expect("open")
            .expect("ok");
        msg.ack().await.expect("ack");
    });
    assert!(
        matches!(outcome, Err(AmqpError::RequestTimeout(_))),
        "a silent responder is a timeout: {outcome:?}"
    );
    broker.shutdown().await.expect("shutdown");
}

// Correlation is what makes a reply THIS request's answer: a message that lands on the reply
// address without the id the request carried is not one, and the request keeps waiting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reply_that_does_not_correlate_is_dropped() {
    let broker = LapinBroker::new(URI)
        .connect_in_process()
        .await
        .expect("connect");
    let mut responder = broker
        .subscribe(RabbitQueue::new("inventory.check"))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(LapinPublish::default());
    let requester = broker.requester(LapinRequest::default());

    let respond = async {
        let mut stream = std::pin::pin!(responder.stream());
        let ask = futures::StreamExt::next(&mut stream)
            .await
            .expect("a request arrives")
            .expect("delivery ok");
        let reply_to = ask
            .headers()
            .reply_to()
            .expect("a request carries its private reply address")
            .to_owned();
        let mut headers = HeaderMap::new();
        headers.insert("correlation-id", "someone-elses-question");
        publisher
            .publish(
                OutgoingMessage::new(&reply_to, b"{}").with_headers(headers),
                None,
            )
            .await
            .expect("reply publish");
        ack(ask).await;
    };
    let asked = requester.request(OutgoingMessage::new("inventory.check", b"{}"), MISS_TIMEOUT);

    let (asked, ()) = futures::join!(asked, respond);
    assert!(
        matches!(asked, Err(AmqpError::RequestTimeout(_))),
        "an uncorrelated reply must not resolve the request, got: {asked:?}"
    );
    broker.shutdown().await.expect("shutdown");
}

// Every request gets a reply address of its own, as `RabbitMQ` rewrites direct reply-to per
// request; a responder that kept an address from an earlier question must not reach this one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_request_carries_its_own_reply_address() {
    let broker = LapinBroker::new(URI)
        .connect_in_process()
        .await
        .expect("connect");
    let mut responder = broker
        .subscribe(RabbitQueue::new("inventory.check"))
        .await
        .expect("subscribe");
    let requester = broker.requester(LapinRequest::default());

    let observe = async {
        let mut stream = std::pin::pin!(responder.stream());
        let mut addresses = Vec::new();
        for _ in 0..2 {
            let ask = futures::StreamExt::next(&mut stream)
                .await
                .expect("a request arrives")
                .expect("delivery ok");
            addresses.push((
                ask.headers()
                    .reply_to()
                    .expect("a private reply address")
                    .to_owned(),
                ask.headers()
                    .correlation_id()
                    .expect("a correlation id")
                    .to_owned(),
            ));
            ack(ask).await;
        }
        addresses
    };
    let ask = async {
        // Both requests go unanswered on purpose: this is about what they carry, not about what
        // comes back.
        for _ in 0..2 {
            let _ = requester
                .request(OutgoingMessage::new("inventory.check", b"{}"), MISS_TIMEOUT)
                .await;
        }
    };

    let (addresses, ()) = futures::join!(observe, ask);
    assert_ne!(
        addresses[0], addresses[1],
        "two requests must not share a reply address or a correlation id"
    );
    assert!(
        addresses
            .iter()
            .all(|(address, _)| address.starts_with("amq.rabbitmq.reply-to.")),
        "the reply address must be the direct reply-to pseudo-queue the responder expects, got: \
         {addresses:?}"
    );
    broker.shutdown().await.expect("shutdown");
}

// A requester aliases the transport and may outlive it, exactly like a publisher paired before
// the shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requesting_after_shutdown_errors() {
    let broker = LapinBroker::new(URI)
        .connect_in_process()
        .await
        .expect("connect");
    let requester = broker.requester(LapinRequest::default());
    broker.shutdown().await.expect("shutdown");

    let asked = requester
        .request(OutgoingMessage::new("inventory.check", b"{}"), MISS_TIMEOUT)
        .await;

    assert!(
        matches!(asked, Err(AmqpError::Closed { .. })),
        "a request after shutdown must report the closed transport, got: {asked:?}"
    );
}

/// Settles a delivery the test is done with, on a connection that is still open.
async fn ack(msg: impl Settle) {
    msg.ack().await.expect("ack");
}

// The same as against a server: shutting the broker down ends a waiting request at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_waiting_for_its_reply_ends_when_the_broker_shuts_down() {
    let broker = LapinBroker::new(URI)
        .connect_in_process()
        .await
        .expect("connect");
    let mut silent = broker
        .subscribe(RabbitQueue::new("inventory.silent"))
        .await
        .expect("subscribe");
    let requester = broker.requester(LapinRequest::default());

    let waiting = requester.request(
        OutgoingMessage::new("inventory.silent", b"{}"),
        Duration::from_secs(30),
    );
    let shut_down = async {
        let mut stream = std::pin::pin!(silent.stream());
        let asked = futures::StreamExt::next(&mut stream)
            .await
            .expect("a request arrives")
            .expect("delivery ok");
        ack(asked).await;
        broker.shutdown().await.expect("shutdown");
    };
    let (outcome, ()) = futures::join!(waiting, shut_down);

    assert!(
        matches!(outcome, Err(AmqpError::Closed { .. })),
        "a shutdown under a waiting request must report the closed transport, got: {outcome:?}"
    );
}

#[derive(Debug, Serialize, Outgoing)]
#[outgoing(name = "inventory.asked", response = Stock)]
struct StockAsk {
    sku: String,
}

fn ask() -> StockAsk {
    StockAsk {
        sku: "widget".to_owned(),
    }
}

/// A broker in process with a subscription on the name of [`StockAsk`].
async fn silent_broker() -> (
    ConnectedLapinBroker,
    impl Subscriber<Message = LapinMessage>,
) {
    let broker = LapinBroker::new(URI)
        .connect_in_process()
        .await
        .expect("connect");
    let silent = broker
        .subscribe(RabbitQueue::new("inventory.asked"))
        .await
        .expect("subscribe");
    (broker, silent)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sent_request_ends_when_the_broker_shuts_down() {
    let (broker, _silent) = silent_broker().await;
    let requester = broker.requester(LapinRequest::default());
    let sent = requester.message(&ask()).request().await.expect("sent");

    broker.shutdown().await.expect("shutdown");
    let outcome = sent.response().await;

    assert!(
        matches!(outcome, Err(RequestError::Failed(AmqpError::Closed { .. }))),
        "a shutdown under a sent request reports the closed transport, got {outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn the_time_of_a_request_comes_from_the_policy_and_from_the_call() {
    let (broker, _silent) = silent_broker().await;
    let requester = broker.requester(LapinRequest::default().timeout(Duration::from_secs(3)));

    let started = Instant::now();
    let by_policy = requester.message(&ask()).request().response().await;
    assert!(
        matches!(by_policy, Err(RequestError::TimedOut)),
        "{by_policy:?}"
    );
    assert_eq!(started.elapsed(), Duration::from_secs(3));

    let started = Instant::now();
    let by_call = requester
        .message(&ask())
        .timeout(Duration::from_secs(20))
        .request()
        .response()
        .await;
    assert!(
        matches!(by_call, Err(RequestError::TimedOut)),
        "{by_call:?}"
    );
    assert_eq!(started.elapsed(), Duration::from_secs(20));

    let unsaid = broker.requester(LapinRequest::default());
    let started = Instant::now();
    let by_default = unsaid.message(&ask()).request().response().await;
    assert!(
        matches!(by_default, Err(RequestError::TimedOut)),
        "{by_default:?}"
    );
    assert_eq!(started.elapsed(), Duration::from_secs(10));
    broker.shutdown().await.expect("shutdown");
}

// The requester fills both headers for itself, so one that is already there would be lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_that_carries_a_reply_header_of_its_own_is_refused_before_it_is_sent() {
    let (broker, mut silent) = silent_broker().await;
    let requester = broker.requester(LapinRequest::default());

    for name in ["correlation-id", "reply-to"] {
        let mut headers = HeaderMap::new();
        headers.insert(name, "mine");
        let outcome = requester
            .message(&ask())
            .with_headers(headers)
            .request()
            .await
            .map(drop);
        assert!(
            matches!(
                &outcome,
                Err(RequestError::NotSent(error)) if error.to_string().contains(name)
            ),
            "{name}: {outcome:?}"
        );
    }

    let mut stream = std::pin::pin!(silent.stream());
    let nothing = timeout(MISS_TIMEOUT, futures::StreamExt::next(&mut stream)).await;
    assert!(nothing.is_err(), "a refused request reached the queue");
    broker.shutdown().await.expect("shutdown");
}

/// The warnings the crate logs on this thread, one line of fields each.
#[derive(Clone, Default)]
pub(crate) struct Warnings(Arc<Mutex<Vec<String>>>);

impl Warnings {
    /// Holds that one warning was logged, and that it says every one of `fields`.
    pub(crate) fn assert_one(&self, fields: &[&str]) {
        let lines = self.0.lock().expect("warnings").clone();
        assert_eq!(lines.len(), 1, "one warning: {lines:?}");
        for field in fields {
            assert!(lines[0].contains(field), "{field} in {}", lines[0]);
        }
    }
}

struct Fields<'a>(&'a mut String);

impl Visit for Fields<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        write!(self.0, "{}={value:?};", field.name()).expect("a String takes any text");
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "ruststream_lapin" && *metadata.level() == Level::WARN
    }

    fn event(&self, event: &Event<'_>) {
        let mut line = String::new();
        event.record(&mut Fields(&mut line));
        self.0.lock().expect("warnings").push(line);
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

// `TimedOut` has no room for a text, so the warning is where a service reads which request it was.
#[tokio::test(start_paused = true)]
async fn a_request_that_times_out_says_which_one_in_a_warning() {
    let (broker, _silent) = silent_broker().await;
    let requester = broker.requester(LapinRequest::default().timeout(Duration::from_secs(3)));
    let warnings = Warnings::default();
    let logging = set_default(warnings.clone());

    let outcome = requester.message(&ask()).request().response().await;
    drop(logging);

    assert!(
        matches!(outcome, Err(RequestError::TimedOut)),
        "{outcome:?}"
    );
    warnings.assert_one(&[
        "message=no response to the request came in time",
        r#"exchange="""#,
        r#"routing_key="inventory.asked""#,
        "waited=3s",
    ]);
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_request_over_request_reply_that_times_out_says_which_one_in_a_warning() {
    let (broker, _silent) = silent_broker().await;
    let requester = broker.requester(LapinRequest::default());
    let warnings = Warnings::default();
    let logging = set_default(warnings.clone());

    let outcome = requester
        .request(
            OutgoingMessage::new("inventory.asked", b"{}"),
            Duration::from_secs(3),
        )
        .await;
    drop(logging);

    assert!(
        matches!(outcome, Err(AmqpError::RequestTimeout(_))),
        "{outcome:?}"
    );
    warnings.assert_one(&[
        "message=no response to the request came in time",
        r#"exchange="""#,
        r#"routing_key="inventory.asked""#,
        "waited=3s",
    ]);
    broker.shutdown().await.expect("shutdown");
}

// A `reply-to` with nothing in it is no address: the reply goes where the mount site says.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_with_an_empty_reply_to_is_answered_at_the_mount_name() {
    let (tb, _decisions) = rpc_pair().await;
    let mut headers = HeaderMap::new();
    headers.insert("reply-to", "");

    tb.broker::<LapinBroker>()
        .message(&CheckStock {
            sku: "widget".to_owned(),
        })
        .with_headers(headers)
        .to("inventory.check")
        .publish()
        .await
        .expect("publish");

    tb.broker::<LapinBroker>()
        .published::<Stock>("inventory.unrouted")
        .assert_called_once();
    tb.shutdown().await.expect("shutdown");
}

/// Whether the server returned the request: the broker's error is a link of the source chain, so a
/// body finds it without naming the requester's error type.
fn unroutable(error: &(dyn Error + 'static)) -> bool {
    iter::successors(Some(error), |&cause| cause.source()).any(|cause| {
        matches!(
            cause.downcast_ref::<AmqpError>(),
            Some(AmqpError::Unroutable { .. })
        )
    })
}

/// An order that names the queue its stock is asked on.
#[derive(Debug, Deserialize, Outgoing, Serialize)]
struct Routed {
    queue: String,
    oversized: bool,
}

#[derive(Debug, Deserialize, Outgoing, Serialize)]
#[outgoing(response = Stock)]
struct RoutedAsk {
    sku: String,
}

const LATER: Duration = Duration::from_secs(30);

// An unroutable order goes to its dead letter at once; every other failure waits.
#[subscriber(RabbitQueue::new("routed").delay(Delay::dlx_ttl()))]
async fn route(order: &Routed, Out(inventory): Out<impl Requester>) -> HandlerOutcome {
    // Over the server's default `max_message_size`, so the publish is refused.
    let sku = if order.oversized {
        "x".repeat(17 << 20)
    } else {
        "widget".to_owned()
    };
    let asked = inventory
        .message(&RoutedAsk { sku })
        .to(order.queue.clone())
        .request()
        .response()
        .await;
    match asked {
        Ok(_) => HandlerOutcome::ack(),
        Err(err) if unroutable(&err) => HandlerOutcome::drop(),
        Err(_) => HandlerOutcome::retry_after(LATER),
    }
}

/// Stands for the foreign service that answers.
#[subscriber("inventory.answers", reply("inventory.unrouted"))]
async fn answer(ask: &CheckStock) -> Stock {
    Stock {
        available: !ask.sku.is_empty(),
    }
}

/// Takes the request and never answers it.
#[subscriber("inventory.silent")]
async fn stay_silent(ask: &CheckStock) -> HandlerOutcome {
    tracing::debug!(ask.sku, "no answer");
    HandlerOutcome::drop()
}

/// A layer on the slot's publish path, which carries the broker's error in one of its own.
#[derive(Clone)]
struct PassThrough;

impl PublishLayer for PassThrough {
    async fn on_publish<'a, N: PublishPipeline, P: Publisher>(
        &'a self,
        out: &'a mut Outgoing<'_>,
        next: PublishNext<'a, N, P>,
    ) -> Result<(), Box<dyn Error + Send + Sync>> {
        next.run(out).await
    }
}

/// What each order comes to: the queue asked, whether the ask is oversized, and the settlement.
fn orders_and_outcomes() -> [(&'static str, bool, HandlerOutcome); 4] {
    [
        ("inventory.answers", false, HandlerOutcome::ack()),
        ("inventory.absent", false, HandlerOutcome::drop()),
        (
            "inventory.silent",
            false,
            HandlerOutcome::retry_after(LATER),
        ),
        (
            "inventory.answers",
            true,
            HandlerOutcome::retry_after(LATER),
        ),
    ]
}

macro_rules! check_the_outcomes {
    ($app:expr) => {
        for (queue, oversized, outcome) in orders_and_outcomes() {
            let tb = TestApp::start($app).await.expect("start");
            tb.broker::<LapinBroker>()
                .message(&Routed {
                    queue: queue.to_owned(),
                    oversized,
                })
                .to("routed")
                .publish()
                .await
                .expect("publish");
            tb.broker::<LapinBroker>()
                .subscriber("routed")
                .assert_called_once()
                .settled(outcome);
            tb.shutdown().await.expect("shutdown");
        }
    };
}

macro_rules! routed_app {
    ($app:expr) => {
        $app.with_broker(LapinBroker::new(URI).declare_topology(true), |b| {
            b.include(route)
                .out(
                    DefaultSlot,
                    Request::default().timeout(MISS_TIMEOUT).mandatory(),
                )
                .include(answer)
                .out_reply(Publish::default())
                .transform(DirectReplyTo)
                .include(stay_silent)
        })
    };
}

#[tokio::test(start_paused = true)]
async fn a_handler_tells_an_unroutable_request_from_another_failure() {
    check_the_outcomes!(routed_app!(RustStream::new(AppInfo::new(
        "orders", "0.1.0"
    ))));
}

#[tokio::test(start_paused = true)]
async fn a_handler_tells_an_unroutable_request_apart_behind_a_publish_layer() {
    check_the_outcomes!(routed_app!(
        RustStream::new(AppInfo::new("orders", "0.1.0")).publish_layer(PassThrough)
    ));
}
