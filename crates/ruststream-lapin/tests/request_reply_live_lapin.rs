//! Request/reply against a real `RabbitMQ`: the mount-site wiring a service writes, over direct
//! reply-to.
//!
//! `tests/request_reply_lapin.rs` runs the same pair in process, where the transport reproduces
//! the convention. What only a server has is `amq.rabbitmq.reply-to`: a pseudo-queue the broker
//! rewrites per request and routes the answer back over the requester's own channel, with no
//! queue declared anywhere. So the responder here is an ordinary handler carrying the crate's
//! transform on its reply publisher, and the caller is a live requester.
//!
//! Every test is a no-op unless `AMQP_TEST_URL` points at a broker (see `just test-brokers`).

use std::convert::Infallible;
use std::error::Error;
use std::pin::pin;
use std::time::Duration;
use std::{iter, process, thread};

use futures::future::join_all;
use futures::{Stream, StreamExt, poll};
use lapin::message::Delivery;
use lapin::options::{
    BasicConsumeOptions, BasicPublishOptions, ExchangeDeclareOptions, ExchangeDeleteOptions,
    QueueBindOptions, QueueDeclareOptions, QueueDeleteOptions,
};
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, Consumer, ExchangeKind};
use ruststream::runtime::RequestError;
use ruststream::{
    ConnectedBroker, FromFramework, FromRef, NoResponse, OutgoingMessage, PendingResponse, Settle,
    Subscriber,
};
use ruststream_lapin::prelude::*;
use ruststream_lapin::{AmqpError, LapinMessage, LapinRequester};
use serde::{Deserialize, Serialize};
use tokio::runtime;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout as timeout_future;
use tracing::subscriber::set_default;

use crate::request_reply_lapin::Warnings;
use crate::{live, proxy};

const WAIT: Duration = Duration::from_secs(10);

/// The queue the responder consumes, and the name its replies fall back to. The attribute takes
/// a literal or a `&'static str` constant, so these are fixed names the test cleans up after
/// itself.
const ASK: &str = "ruststream-rpc.inventory.check";
const UNROUTED: &str = "ruststream-rpc.inventory.unrouted";
/// The queue of the responder the foreign-runtime case asks.
const ASK_FOREIGN: &str = "ruststream-rpc.inventory.check-foreign";

/// The broker address, or `None` to skip. Under `RUSTSTREAM_REQUIRE_LIVE` a missing address
/// fails the suite instead of skipping it.
fn amqp_url() -> Option<String> {
    live::url("AMQP_TEST_URL")
}

#[derive(Deserialize)]
struct CheckStock {
    sku: String,
}

/// An RPC reply goes wherever the request asked, so the type declares no destination of its own.
#[derive(Deserialize, Serialize, Outgoing)]
struct Stock {
    available: bool,
}

#[subscriber(RabbitQueue::new(ASK), reply(UNROUTED))]
async fn check(ask: &CheckStock) -> Stock {
    Stock {
        available: ask.sku != "unobtainium",
    }
}

#[subscriber(RabbitQueue::new(ASK_FOREIGN), reply(UNROUTED))]
async fn check_foreign(ask: &CheckStock) -> Stock {
    Stock {
        available: ask.sku != "unobtainium",
    }
}

async fn next<S>(stream: &mut S) -> LapinMessage
where
    S: Stream<Item = Result<LapinMessage, AmqpError>> + Unpin,
{
    timeout_future(WAIT, stream.next())
        .await
        .expect("delivery within timeout")
        .expect("stream has next")
        .expect("delivery ok")
}

/// Declares `queue` and goes away, so a request published before the responder is up waits there
/// instead of being dropped by the default exchange.
async fn declare_and_leave(url: &str, queue: &str) {
    let broker = LapinBroker::new(url.to_owned())
        .declare_topology(true)
        .connect()
        .await
        .expect("declare connect");
    let subscriber = broker
        .subscribe(RabbitQueue::new(queue))
        .await
        .expect("declare");
    drop(subscriber);
    broker.shutdown().await.expect("declare shutdown");
}

/// Removes the fixed queues, before a run and after it.
async fn delete_queues(url: &str, queues: &[&str]) {
    let cleanup = Connection::connect(url, ConnectionProperties::default())
        .await
        .expect("cleanup connect");
    let channel = cleanup.create_channel().await.expect("cleanup channel");
    for queue in queues {
        let _ = channel
            .queue_delete((*queue).into(), QueueDeleteOptions::default())
            .await;
    }
    cleanup
        .close(200, "OK".into())
        .await
        .expect("cleanup close");
}

// Both directions of the responder wiring on a server: a delivery that carries a reply address is
// answered there, and one that carries none falls through to the name the mount site declared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_responder_answers_the_requester_and_falls_back_to_the_mount_site_name() {
    let Some(url) = amqp_url() else { return };
    delete_queues(&url, &[ASK, UNROUTED]).await;
    declare_and_leave(&url, ASK).await;

    let client = LapinBroker::new(url.clone())
        .declare_topology(true)
        .connect()
        .await
        .expect("connect");
    let mut unrouted = client
        .subscribe(RabbitQueue::new(UNROUTED))
        .await
        .expect("subscribe the fallback queue");

    let app = RustStream::new(AppInfo::new("inventory", "0.1.0")).with_broker(
        LapinBroker::new(url.clone()).declare_topology(true),
        |b| {
            b.include(check)
                .out_reply(Publish::default())
                .transform(DirectReplyTo)
        },
    );
    let running = app.start().await.expect("start the responder");

    // The request carries the private reply address and a correlation id, and the transform sends
    // the answer to exactly that address. The timeout covers the responder's startup, because the
    // request waits in the queue until it is up.
    let requester = client.requester(Request::default());
    let reply = requester
        .request(
            OutgoingMessage::new(ASK, br#"{"sku":"widget"}"#),
            Duration::from_secs(15),
        )
        .await
        .expect("the responder must answer the address the request named");
    let stock: Stock = serde_json::from_slice(reply.payload()).expect("decode the reply");
    assert!(
        stock.available,
        "the reply must be this responder's answer to this request"
    );

    // A delivery with no reply address is not an RPC: the transform leaves the destination alone
    // and the reply goes where the mount site said.
    client
        .publisher(Publish::default())
        .publish(OutgoingMessage::new(ASK, br#"{"sku":"unobtainium"}"#), None)
        .await
        .expect("publish a request with no reply address");
    let mut fallback = Box::pin(unrouted.stream());
    let answered = next(&mut fallback).await;
    let stock: Stock =
        serde_json::from_slice(answered.payload()).expect("decode the fallback reply");
    assert!(
        !stock.available,
        "the fallback must carry this responder's answer, not a stale message"
    );
    answered.ack().await.expect("ack");

    timeout_future(WAIT, running.shutdown())
        .await
        .expect("the responder shuts down")
        .expect("shutdown succeeded");

    drop(fallback);
    drop(unrouted);
    client.shutdown().await.expect("shutdown");
    delete_queues(&url, &[ASK, UNROUTED]).await;
}

/// A handler on a dedicated thread may make a requester's first request from that thread's own
/// runtime, which may stop afterwards. The reply dispatcher that request started serves every
/// later request, so it runs on the runtime the broker connected on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_resolves_after_the_first_one_came_from_a_stopped_runtime() {
    let Some(url) = amqp_url() else { return };
    delete_queues(&url, &[ASK_FOREIGN]).await;
    declare_and_leave(&url, ASK_FOREIGN).await;

    let client = LapinBroker::new(url.clone())
        .declare_topology(true)
        .connect()
        .await
        .expect("connect");
    let app = RustStream::new(AppInfo::new("inventory", "0.1.0")).with_broker(
        LapinBroker::new(url.clone()).declare_topology(true),
        |b| {
            b.include(check_foreign)
                .out_reply(Publish::default())
                .transform(DirectReplyTo)
        },
    );
    let running = app.start().await.expect("start the responder");

    let requester = client.requester(Request::default());
    let first = requester.clone();
    on_foreign_runtime(async move || {
        first
            .request(
                OutgoingMessage::new(ASK_FOREIGN, br#"{"sku":"widget"}"#),
                Duration::from_secs(15),
            )
            .await
            .expect("the first request resolves on the runtime that made it")
    })
    .await;

    let reply = requester
        .request(
            OutgoingMessage::new(ASK_FOREIGN, br#"{"sku":"unobtainium"}"#),
            Duration::from_secs(5),
        )
        .await
        .expect("a request must resolve after the first one came from a runtime that stopped");
    let stock: Stock = serde_json::from_slice(reply.payload()).expect("decode the reply");
    assert!(!stock.available, "the reply must answer this request");

    timeout_future(WAIT, running.shutdown())
        .await
        .expect("the responder shuts down")
        .expect("shutdown succeeded");
    client.shutdown().await.expect("shutdown");
    delete_queues(&url, &[ASK_FOREIGN]).await;
}

/// Runs `work` on a single-threaded runtime of its own thread, stopped as soon as `work` returns,
/// the way a handler on a dedicated thread makes a request.
async fn on_foreign_runtime<Output: Send + 'static>(
    work: impl AsyncFnOnce() -> Output + Send + 'static,
) -> Output {
    let (done, finished) = oneshot::channel();
    thread::spawn(move || {
        let runtime = runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a current-thread runtime builds");
        let output = runtime.block_on(work());
        drop(runtime);
        let _ = done.send(output);
    });
    finished
        .await
        .expect("the foreign runtime's work completes")
}

/// Long enough that only an ending the crate causes can beat [`PROMPT`].
const PATIENT: Duration = Duration::from_secs(30);
const PROMPT: Duration = Duration::from_secs(5);

/// A queue that takes requests and answers none, read over a connection of its own, so a test
/// knows the server has a request before it acts on it.
struct Silent {
    connection: Connection,
    channel: Channel,
    requests: Consumer,
    name: String,
}

impl Silent {
    async fn open(url: &str, name: &str) -> Self {
        Self::open_as(url, format!("ruststream-rpc.{name}-{}", process::id())).await
    }

    async fn open_as(url: &str, name: String) -> Self {
        let connection = Connection::connect(url, ConnectionProperties::default())
            .await
            .expect("responder connect");
        let channel = connection
            .create_channel()
            .await
            .expect("responder channel");
        channel
            .queue_declare(
                name.as_str().into(),
                QueueDeclareOptions {
                    exclusive: true,
                    ..QueueDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .expect("declare");
        let requests = channel
            .basic_consume(
                name.as_str().into(),
                "".into(),
                BasicConsumeOptions {
                    no_ack: true,
                    ..BasicConsumeOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .expect("consume");
        Self {
            connection,
            channel,
            requests,
            name,
        }
    }

    async fn arrived(&mut self) -> Delivery {
        timeout_future(WAIT, self.requests.next())
            .await
            .expect("the request reaches the server")
            .expect("the consumer is open")
            .expect("delivery ok")
    }

    async fn close(self) {
        self.connection
            .close(200, "OK".into())
            .await
            .expect("responder close");
    }
}

/// A request that waits on a task of its own.
fn ask(requester: &LapinRequester, queue: &str) -> JoinHandle<Result<(), AmqpError>> {
    let requester = requester.clone();
    let queue = queue.to_owned();
    tokio::spawn(async move {
        requester
            .request(OutgoingMessage::new(&queue, b"ask"), PATIENT)
            .await
            .map(drop)
    })
}

async fn ended(waiting: JoinHandle<Result<(), AmqpError>>) -> AmqpError {
    timeout_future(PROMPT, waiting)
        .await
        .expect("the request must not wait out its time")
        .expect("request task")
        .expect_err("nobody answered")
}

// The reply channel belongs to the requester's clones and to the requests that wait on it. With
// the last of them it closes, and until then a waiting request gets its answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_reply_channel_closes_with_its_last_holder() {
    let Some(url) = amqp_url() else { return };
    for (auto_recover, mandatory) in [(false, false), (true, false), (false, true), (true, true)] {
        let proxy = proxy::Proxy::new(&url).await;
        let mut silent = Silent::open(&url, "last-holder").await;
        let connected = LapinBroker::new(proxy.url.clone())
            .auto_recover(auto_recover)
            .connect()
            .await
            .expect("connect");
        // The only holder moves into the request that waits.
        let requester = connected.requester(policy(mandatory));
        let queue = silent.name.clone();
        let waiting = tokio::spawn(async move {
            requester
                .request(OutgoingMessage::new(&queue, b"ask"), PATIENT)
                .await
        });
        let request = silent.arrived().await;
        assert_eq!(proxy.seen(proxy::CHANNEL_CLOSE), 0, "a request still waits");

        let reply_to = request.properties.reply_to().clone().expect("reply-to");
        let id = request.properties.correlation_id().clone().expect("id");
        silent
            .channel
            .basic_publish(
                "".into(),
                reply_to,
                BasicPublishOptions::default(),
                b"reply",
                BasicProperties::default().with_correlation_id(id),
            )
            .await
            .expect("reply");
        let reply = waiting
            .await
            .expect("request task")
            .expect("the channel stayed open for it");
        assert_eq!(reply.payload(), b"reply");

        proxy
            .wait_for(|| proxy.seen(proxy::CHANNEL_CLOSE) == 1)
            .await;
        connected.shutdown().await.expect("shutdown");
        silent.close().await;
    }
}

fn policy(mandatory: bool) -> LapinRequest {
    let policy = LapinRequest::default();
    if mandatory {
        policy.mandatory()
    } else {
        policy
    }
}

/// Whether `error` is the refusal of a request published to `exchange` under `key`.
fn refused(error: &AmqpError, exchange: &str, key: &str) -> bool {
    matches!(
        error,
        AmqpError::Unroutable { exchange: to, routing_key }
            if to == exchange && routing_key == key
    )
}

// A request no queue takes ends as soon as the server returns it, on the default exchange and on
// an exchange nothing is bound to. Without `mandatory` the same request waits out its time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unroutable_request_ends_when_the_server_returns_it() {
    let Some(url) = amqp_url() else { return };
    let connected = LapinBroker::new(url.clone())
        .connect()
        .await
        .expect("connect");
    let silent = Silent::open(&url, "unroutable").await;
    let exchange = format!("ruststream-rpc.unbound-{}", process::id());
    silent
        .channel
        .exchange_declare(
            exchange.as_str().into(),
            ExchangeKind::Topic,
            ExchangeDeclareOptions {
                auto_delete: true,
                ..ExchangeDeclareOptions::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("declare the exchange");
    let nowhere = format!("ruststream-rpc.nowhere-{}", process::id());
    for exchange in ["", exchange.as_str()] {
        let ask = || OutgoingMessage::new(&nowhere, b"ask");
        let requester = connected.requester(LapinRequest::default().exchange(exchange).mandatory());

        let error = timeout_future(PROMPT, requester.request(ask(), PATIENT))
            .await
            .expect("no waiting out the time")
            .expect_err("nothing takes it");
        assert!(refused(&error, exchange, &nowhere), "{error:?}");

        let sent = requester
            .send_request(ask(), None, Some(PATIENT), FromFramework::__VALUE)
            .await
            .expect("sent");
        match timeout_future(PROMPT, sent.wait())
            .await
            .expect("no waiting out the time")
        {
            Err(NoResponse::Failed(error)) => {
                assert!(refused(&error, exchange, &nowhere), "{error:?}");
            }
            other => panic!("expected the refusal, got: {other:?}"),
        }

        // A publish that asks for no answer carries no flag, and is not returned.
        requester.publish(ask(), None).await.expect("taken");
        let error = timeout_future(PROMPT, requester.request(ask(), PATIENT))
            .await
            .expect("no waiting out the time")
            .expect_err("nothing takes it");
        assert!(refused(&error, exchange, &nowhere), "{error:?}");

        let unasked = connected.requester(LapinRequest::default().exchange(exchange));
        let error = unasked
            .request(ask(), Duration::from_millis(300))
            .await
            .expect_err("nothing takes it");
        assert!(matches!(error, AmqpError::RequestTimeout(_)), "{error:?}");
    }
    connected.shutdown().await.expect("shutdown");
    silent.close().await;
}

// The server deletes an auto-delete queue with its last consumer, and returns what is sent to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mandatory_request_to_an_auto_deleted_queue_is_unroutable() {
    let Some(url) = amqp_url() else { return };
    let connected = LapinBroker::new(url)
        .declare_topology(true)
        .connect()
        .await
        .expect("connect");
    let queue = format!("ruststream-rpc.auto-deleted-{}", process::id());
    let responder = connected
        .subscribe(RabbitQueue::new(&queue).auto_delete(true))
        .await
        .expect("subscribe");
    drop(responder);
    let requester = connected.requester(LapinRequest::default().mandatory());

    // The consumer's channel closes in the background, and until then the queue takes requests.
    let error = timeout_future(WAIT, async {
        loop {
            let error = requester
                .request(
                    OutgoingMessage::new(&queue, b"ask"),
                    Duration::from_millis(200),
                )
                .await
                .expect_err("nobody answers");
            if !matches!(error, AmqpError::RequestTimeout(_)) {
                return error;
            }
        }
    })
    .await
    .expect("the queue goes with its consumer");
    assert!(refused(&error, "", &queue), "{error:?}");
    connected.shutdown().await.expect("shutdown");
}

/// A request to nowhere that the server refuses well before its time.
async fn refused_at_once(requester: &LapinRequester, nowhere: &str) {
    let error = timeout_future(
        PROMPT,
        requester.request(OutgoingMessage::new(nowhere, b"ask"), PATIENT),
    )
    .await
    .expect("the refusal is not held back")
    .expect_err("nothing takes it");
    assert!(refused(&error, "", nowhere), "{error:?}");
}

/// A request dropped after its frames are queued and before the publish resolves.
async fn cancelled_mid_publish(requester: &LapinRequester, queue: &str) {
    let mut request = pin!(requester.request(OutgoingMessage::new(queue, b"ask"), PATIENT));
    assert!(poll!(request.as_mut()).is_pending(), "cut mid-publish");
}

// Confirms that come late, with a publish cancelled and another made meanwhile, leave the later
// refusals to arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_confirms_do_not_hold_later_refusals() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let silent = Silent::open(&url, "late-confirms").await;
    let nowhere = format!("ruststream-rpc.late-nowhere-{}", process::id());
    let connected = LapinBroker::new(proxy.url.clone())
        .connect()
        .await
        .expect("connect");
    let requester = connected.requester(LapinRequest::default().mandatory());
    refused_at_once(&requester, &nowhere).await;

    proxy.hold_replies();
    cancelled_mid_publish(&requester, &silent.name).await;
    proxy
        .wait_for(|| proxy.seen(proxy::BASIC_PUBLISH) == 2)
        .await;
    let other = ask(&requester, &silent.name);
    proxy
        .wait_for(|| proxy.seen(proxy::BASIC_PUBLISH) == 3)
        .await;
    proxy.release_replies();

    refused_at_once(&requester, &nowhere).await;
    other.abort();
    connected.shutdown().await.expect("shutdown");
    silent.close().await;
}

/// A confirm is lost for good, and a request to nowhere is refused all the same.
async fn after_a_lost_confirm(name: &str, cancel_a_publish: bool) {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let silent = Silent::open(&url, name).await;
    let nowhere = format!("ruststream-rpc.{name}-nowhere-{}", process::id());
    let connected = LapinBroker::new(proxy.url.clone())
        .connect()
        .await
        .expect("connect");
    let requester = connected.requester(LapinRequest::default().mandatory());
    refused_at_once(&requester, &nowhere).await;

    proxy.lose_next_confirm();
    let unconfirmed = ask(&requester, &silent.name);
    proxy.wait_for(|| proxy.seen(proxy::BASIC_ACK) == 2).await;
    if cancel_a_publish {
        cancelled_mid_publish(&requester, &silent.name).await;
        proxy
            .wait_for(|| proxy.seen(proxy::BASIC_PUBLISH) == 3)
            .await;
    }

    refused_at_once(&requester, &nowhere).await;
    unconfirmed.abort();
    connected.shutdown().await.expect("shutdown");
    silent.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_confirm_does_not_hold_later_refusals() {
    after_a_lost_confirm("lost-confirm", false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_cancelled_after_a_lost_confirm_does_not_hold_later_refusals() {
    after_a_lost_confirm("lost-cancel", true).await;
}

// A request whose time runs out before it could be sent says which one it was, like one that was
// sent and not answered. The server's answers are held back, so the reply channel never opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_not_sent_in_time_says_which_one_in_a_warning() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let connected = LapinBroker::new(proxy.url.clone())
        .connect()
        .await
        .expect("connect");
    let requester = connected.requester(LapinRequest::default());
    let warnings = Warnings::default();

    proxy.hold_replies();
    let logging = set_default(warnings.clone());
    let outcome = requester
        .send_request(
            OutgoingMessage::new("rs.never-sent", b"ask"),
            None,
            Some(Duration::from_millis(300)),
            FromFramework::__VALUE,
        )
        .await;
    drop(logging);
    proxy.release_replies();

    assert!(
        matches!(outcome, Err(AmqpError::RequestTimeout(_))),
        "{outcome:?}"
    );
    warnings.assert_one(&[
        "message=the request was not sent in time",
        r#"exchange="""#,
        r#"routing_key="rs.never-sent""#,
        "waited=",
    ]);
    connected.shutdown().await.expect("shutdown");
}

// The server may acknowledge several publishes at once, and then a return arrives with the confirm
// of another request: each refusal still ends its own request, and no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_refusal_among_a_hundred_requests_ends_its_own_request() {
    let Some(url) = amqp_url() else { return };
    let connected = LapinBroker::new(url.clone())
        .connect()
        .await
        .expect("connect");
    let mut silent = Silent::open(&url, "hundred").await;
    let name = silent.name.clone();
    let requester = connected.requester(LapinRequest::default().mandatory());

    let asks = (0..100_u32).map(|number| {
        let key = if number % 10 == 0 {
            format!("{name}.nowhere-{number}")
        } else {
            name.clone()
        };
        let requester = requester.clone();
        async move {
            let body = format!("{number}");
            let answer = requester
                .request(OutgoingMessage::new(&key, body.as_bytes()), PATIENT)
                .await;
            (number, key, answer)
        }
    });
    let responding = async {
        for _ in 0..90 {
            let request = silent.arrived().await;
            let reply_to = request.properties.reply_to().clone().expect("reply-to");
            let id = request.properties.correlation_id().clone().expect("id");
            silent
                .channel
                .basic_publish(
                    "".into(),
                    reply_to,
                    BasicPublishOptions::default(),
                    &request.data,
                    BasicProperties::default().with_correlation_id(id),
                )
                .await
                .expect("reply");
        }
    };
    let (answers, ()) = timeout_future(PROMPT, async { tokio::join!(join_all(asks), responding) })
        .await
        .expect("no waiting out the time");

    for (number, key, answer) in answers {
        match answer {
            Ok(reply) => {
                assert_ne!(number % 10, 0, "request {number} got a reply");
                assert_eq!(reply.payload(), format!("{number}").as_bytes());
            }
            Err(error) => assert!(
                number % 10 == 0 && refused(&error, "", &key),
                "request {number}: {error:?}"
            ),
        }
    }
    connected.shutdown().await.expect("shutdown");
    silent.close().await;
}

// A request in flight must not outlive the broker, with and without recovery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_waiting_for_its_reply_ends_when_the_broker_shuts_down() {
    let Some(url) = amqp_url() else { return };
    for (auto_recover, mandatory) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut silent = Silent::open(&url, "shutdown").await;
        let connected = LapinBroker::new(url.clone())
            .auto_recover(auto_recover)
            .connect()
            .await
            .expect("connect");
        let requester = connected.requester(policy(mandatory));
        let waiting = ask(&requester, &silent.name);
        silent.arrived().await;
        connected.shutdown().await.expect("shutdown");

        let outcome = ended(waiting).await;
        assert!(
            matches!(outcome, AmqpError::Closed { .. }),
            "auto_recover {auto_recover}: {outcome:?}"
        );
        silent.close().await;
    }
}

// The server closes the requester's channel over one bad publish, and the replies owed to that
// channel are lost with it. Every request waiting on it ends with what the server said, and the
// next one is served on a channel of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_closed_channel_ends_every_request_waiting_on_it() {
    let Some(url) = amqp_url() else { return };
    for (auto_recover, mandatory) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut silent = Silent::open(&url, "closed-channel").await;
        let exchange = format!("ruststream-rpc.doomed-{}", process::id());
        silent
            .channel
            .exchange_declare(
                exchange.as_str().into(),
                ExchangeKind::Direct,
                ExchangeDeclareOptions::default(),
                FieldTable::default(),
            )
            .await
            .expect("declare the exchange");
        silent
            .channel
            .queue_bind(
                silent.name.as_str().into(),
                exchange.as_str().into(),
                silent.name.as_str().into(),
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await
            .expect("bind");
        let connected = LapinBroker::new(url.clone())
            .auto_recover(auto_recover)
            .connect()
            .await
            .expect("connect");
        let requester = connected.requester(policy(mandatory).exchange(&exchange));
        let waiting = [ask(&requester, &silent.name), ask(&requester, &silent.name)];
        silent.arrived().await;
        silent.arrived().await;

        silent
            .channel
            .exchange_delete(exchange.as_str().into(), ExchangeDeleteOptions::default())
            .await
            .expect("delete the exchange");
        requester
            .clone()
            .publish(OutgoingMessage::new(&silent.name, b"lost"), None)
            .await
            .expect("the frame leaves before the server answers it");

        let said = format!("NOT_FOUND - no exchange '{exchange}'");
        for waiting in waiting {
            let outcome = ended(waiting).await;
            assert!(
                matches!(outcome, AmqpError::Request(_)) && outcome.to_string().contains(&said),
                "auto_recover {auto_recover}: {outcome}"
            );
        }
        assert!(
            connected.is_connected(),
            "a channel exception leaves the connection up"
        );

        silent
            .channel
            .exchange_declare(
                exchange.as_str().into(),
                ExchangeKind::Direct,
                ExchangeDeclareOptions {
                    auto_delete: true,
                    ..ExchangeDeclareOptions::default()
                },
                FieldTable::default(),
            )
            .await
            .expect("declare the exchange again");
        silent
            .channel
            .queue_bind(
                silent.name.as_str().into(),
                exchange.as_str().into(),
                silent.name.as_str().into(),
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await
            .expect("bind again");
        let next = ask(&requester, &silent.name);
        silent.arrived().await;
        next.abort();

        connected.shutdown().await.expect("shutdown");
        silent.close().await;
    }
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "ruststream-rpc.sent", response = Stock)]
struct SentAsk {
    sku: String,
}

fn sent_ask() -> SentAsk {
    SentAsk {
        sku: "widget".to_owned(),
    }
}

#[derive(Serialize, Outgoing)]
#[outgoing(name = "ruststream-rpc.sent-refused", response = Stock)]
struct RefusedAsk {
    sku: String,
}

// A sent request ends with the broker, and the options of the call reach the server with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sent_request_carries_its_options_and_ends_when_the_broker_shuts_down() {
    let Some(url) = amqp_url() else { return };
    let mut silent = Silent::open_as(&url, "ruststream-rpc.sent".to_owned()).await;
    let connected = LapinBroker::new(url.clone())
        .connect()
        .await
        .expect("connect");
    let requester = connected.requester(Request::default());

    let sent = requester
        .message(&sent_ask())
        .priority(7)
        .request()
        .await
        .expect("sent");
    let request = silent.arrived().await;
    assert_eq!(*request.properties.priority(), Some(7));
    assert_eq!(*request.properties.delivery_mode(), Some(1));

    connected.shutdown().await.expect("shutdown");
    let outcome = timeout_future(PROMPT, sent.response())
        .await
        .expect("the request must not wait out its time");
    assert!(
        matches!(outcome, Err(RequestError::Failed(AmqpError::Closed { .. }))),
        "{:?}",
        outcome.err()
    );
    silent.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_with_a_reply_header_of_its_own_never_reaches_the_server() {
    let Some(url) = amqp_url() else { return };
    let mut silent = Silent::open_as(&url, "ruststream-rpc.sent-refused".to_owned()).await;
    let connected = LapinBroker::new(url.clone())
        .connect()
        .await
        .expect("connect");
    let requester = connected.requester(Request::default());

    for name in ["correlation-id", "reply-to"] {
        let mut headers = HeaderMap::new();
        headers.insert(name, "mine");
        let outcome = requester
            .message(&RefusedAsk {
                sku: "widget".to_owned(),
            })
            .with_headers(headers)
            .request()
            .await
            .map(drop);
        assert!(
            matches!(&outcome, Err(RequestError::NotSent(error)) if error.to_string().contains(name)),
            "{name}: {outcome:?}"
        );
    }
    let nothing = timeout_future(Duration::from_millis(500), silent.requests.next()).await;
    assert!(nothing.is_err(), "a refused request reached the queue");
    connected.shutdown().await.expect("shutdown");
    silent.close().await;
}

/// Whether the server returned the request: the broker's error is a link of the source chain.
fn unroutable(error: &(dyn Error + 'static)) -> bool {
    iter::successors(Some(error), |&cause| cause.source()).any(|cause| {
        matches!(
            cause.downcast_ref::<AmqpError>(),
            Some(AmqpError::Unroutable { .. })
        )
    })
}

#[derive(Debug, Deserialize, Outgoing, Serialize)]
#[outgoing(response = Stock)]
struct RoutedAsk {
    sku: String,
}

/// Where the handler reports what it made of a failed request.
#[derive(Clone)]
struct Verdicts {
    routing_key: String,
    said: mpsc::UnboundedSender<(bool, String)>,
}

#[derive(Clone, FromRef)]
struct VerdictState {
    verdicts: Verdicts,
}

#[subscriber(RabbitQueue::new(format!("rs.verdict.{}", process::id())))]
async fn judge(
    ask: &CheckStock,
    Out(inventory): Out<impl Requester>,
    State(verdicts): State<Verdicts>,
) -> HandlerOutcome {
    let asked = inventory
        .message(&RoutedAsk {
            sku: ask.sku.clone(),
        })
        .to(verdicts.routing_key.clone())
        .request()
        .response()
        .await;
    if let Err(error) = asked {
        let chain = iter::successors(Some::<&dyn Error>(&error), |&cause| cause.source())
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let said = (unroutable(&error), chain.join(" | "));
        let _ = verdicts.said.send(said);
    }
    HandlerOutcome::ack()
}

// In a handler: a request no queue takes is told from one whose channel the server closed, and
// only the first is unroutable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_tells_a_returned_request_from_a_closed_channel() {
    let Some(url) = amqp_url() else { return };
    let orders = format!("rs.verdict.{}", process::id());
    for (exchange, returned) in [("", true), ("rs.verdict.missing", false)] {
        let (said, mut verdicts) = mpsc::unbounded_channel();
        let routing_key = format!("{orders}.nowhere");
        let app = RustStream::new(AppInfo::new("orders", "0.1.0"))
            .on_startup(async move |()| {
                Ok::<_, Infallible>(VerdictState {
                    verdicts: Verdicts { routing_key, said },
                })
            })
            .with_broker(LapinBroker::new(url.clone()).declare_topology(true), |b| {
                b.include(judge).out(
                    DefaultSlot,
                    Request::default().exchange(exchange).mandatory(),
                )
            });
        let running = app.start().await.expect("start");
        let client = LapinBroker::new(url.clone())
            .connect()
            .await
            .expect("connect");
        client
            .publisher(Publish::default())
            .publish(OutgoingMessage::new(&orders, br#"{"sku":"widget"}"#), None)
            .await
            .expect("publish the order");

        let (is_unroutable, chain) = timeout_future(PROMPT, verdicts.recv())
            .await
            .expect("a verdict")
            .expect("open");
        assert_eq!(is_unroutable, returned, "{chain}");

        running.shutdown().await.expect("shutdown");
        client.shutdown().await.expect("shutdown");
        delete_queues(&url, &[&orders]).await;
    }
}
