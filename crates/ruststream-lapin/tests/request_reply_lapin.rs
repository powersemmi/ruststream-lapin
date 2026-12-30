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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ruststream::codec::{Codec, JsonCodec};
use ruststream::testing::{InProcess, TestApp};
use ruststream::{ConnectedBroker, FromRef, OutgoingMessage, Settle, Subscriber};
use ruststream_lapin::AmqpError;
use ruststream_lapin::prelude::*;
use serde::{Deserialize, Serialize};

/// The address the service's broker is built with; the in-process mode dials nothing.
const URI: &str = "amqp://localhost:5672";

const RPC_TIMEOUT: Duration = Duration::from_secs(1);
/// Short enough to keep the negative cases quick, long enough not to race a busy runner.
const MISS_TIMEOUT: Duration = Duration::from_millis(200);

#[derive(Debug, Deserialize, Outgoing, Serialize)]
struct Order {
    sku: String,
}

#[derive(Debug, Deserialize, Serialize)]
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
