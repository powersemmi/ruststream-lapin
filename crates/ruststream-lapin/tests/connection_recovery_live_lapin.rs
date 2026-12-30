//! Connection outages through a private proxy; never restarts the shared `RabbitMQ` server.

use std::iter::repeat_with;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::process::id;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::batches;
use futures::future::join_all;
use futures::{StreamExt, poll};
use lapin::options::{
    BasicConsumeOptions, BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions,
    QueueDeleteOptions,
};
use lapin::types::FieldTable;
use lapin::uri::AMQPUri;
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties};
use ruststream::{
    BatchSubscriber, Broker, ConnectedBroker, FromFramework, IncomingMessage, OutgoingMessage,
    PublishMessageError, Publisher, RequestReply, Requester, Settle, Subscriber,
};
use ruststream_lapin::{
    AmqpError, Delay, LapinBroker, LapinPublish, LapinRequest, RabbitExchange, RabbitQueue,
    RabbitQuorumQueue,
};
use tokio::net::TcpStream;
use tokio::task::yield_now;
use tokio::time::timeout as timeout_future;

use crate::{live, proxy};

const WAIT: Duration = Duration::from_secs(30);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_connection_retries_until_the_server_is_available() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new_offline(&url).await;
    let uri: AMQPUri = proxy.url.parse().expect("proxy URI");
    assert!(
        TcpStream::connect((uri.authority.host.as_str(), uri.authority.port))
            .await
            .is_err(),
        "startup outage must refuse TCP connections"
    );
    let connecting = LapinBroker::new(&proxy.url).auto_recover(true).connect();
    tokio::pin!(connecting);
    let early = timeout_future(Duration::from_millis(150), &mut connecting).await;
    assert!(
        early.is_err(),
        "connection finished while offline: {early:?}"
    );
    proxy.online();
    let broker = timeout_future(WAIT, connecting)
        .await
        .expect("startup retry timeout")
        .expect("connect after startup outage");
    assert!(broker.is_connected());
    broker.shutdown().await.expect("shutdown");
}

fn unique() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "ruststream.connection-recovery.{}.{}",
        id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

async fn message(
    subscriber: &mut ruststream_lapin::LapinSubscriber,
) -> ruststream_lapin::LapinMessage {
    timeout_future(WAIT, subscriber.stream().boxed().next())
        .await
        .expect("delivery timeout")
        .expect("stream stays open")
        .expect("delivery")
}

async fn wait_for_route(
    probe: &Channel,
    name: &str,
    subscriber: &mut ruststream_lapin::LapinSubscriber,
) {
    // Confirms alone accept unroutable messages. Wait for the binding, then its consumer.
    timeout_future(WAIT, async {
        loop {
            let confirmation = probe
                .basic_publish(
                    name.into(),
                    "key".into(),
                    BasicPublishOptions {
                        mandatory: true,
                        ..Default::default()
                    },
                    b"ready",
                    BasicProperties::default(),
                )
                .await
                .expect("probe publish")
                .await
                .expect("probe confirm");
            assert!(!confirmation.is_nack(), "probe was negatively confirmed");
            if confirmation.take_message().is_none() {
                break;
            }
            yield_now().await;
        }
        let ready = message(subscriber).await;
        assert_eq!(
            ready.payload(),
            b"ready",
            "the readiness probe must be delivered unchanged"
        );
        ready.ack().await.expect("ack readiness probe");
    })
    .await
    .expect("binding and consumer recovery");
}

async fn publish_when_ready(
    publisher: &impl Publisher<Payload = ruststream::Lend>,
    routing_key: &str,
    payload: &[u8],
) {
    timeout_future(WAIT, async {
        loop {
            if publisher
                .publish(OutgoingMessage::new(routing_key, payload), None)
                .await
                .is_ok()
            {
                break;
            }
            yield_now().await;
        }
    })
    .await
    .expect("publish after channel recovery");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn existing_handles_resume_after_repeated_outages() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = LapinBroker::new(&proxy.url)
        .auto_recover(true)
        .declare_topology(true)
        .prefetch(ruststream::nonzero!(2))
        .connect()
        .await
        .expect("connect");
    let name = unique();
    let mut subscriber = broker
        .subscribe(
            RabbitQueue::new(&name)
                .durable(false)
                .exclusive(true)
                .bind(RabbitExchange::direct(&name).durable(false), "key")
                .batch_wait(WAIT)
                .delay(Delay::dlx_ttl()),
        )
        .await
        .expect("subscribe");
    let publisher = broker.publisher(LapinPublish::default().exchange(&name).confirms());
    let plain = broker.publisher(LapinPublish::default());
    let operator = Connection::connect(&url, ConnectionProperties::default())
        .await
        .expect("operator");
    let probe = operator.create_channel().await.expect("probe channel");
    probe
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .expect("probe confirms");
    for round in 0..3 {
        if round > 0 {
            proxy.offline();
            proxy.wait_for(|| !broker.is_connected()).await;
            // Poll during the outage: the worker must neither end nor yield a transient error.
            assert!(
                timeout_future(
                    Duration::from_millis(150),
                    subscriber.stream().boxed().next()
                )
                .await
                .is_err()
            );
            assert!(
                publisher
                    .publish(OutgoingMessage::new("key", b"uncertain"), None)
                    .await
                    .is_err()
            );
            proxy.online();
            proxy.wait_for(|| broker.is_connected()).await;
        }
        wait_for_route(&probe, &name, &mut subscriber).await;
        publish_when_ready(&publisher, "key", b"confirmed").await;
        publish_when_ready(&plain, &name, b"plain").await;
        let mut batches = Box::pin(subscriber.batches(NonZeroUsize::new(2).expect("nonzero")));
        let batch = timeout_future(WAIT, batches::next_batch(batches.as_mut()))
            .await
            .expect("batch timeout")
            .expect("stream stays open")
            .expect("batch");
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].payload(), b"confirmed");
        assert_eq!(batch[1].payload(), b"plain");
        for msg in batch {
            msg.ack().await.expect("ack after recovery");
        }
        drop(batches);
        // The delay context still references the recovered subscriber channel.
        plain
            .publish(OutgoingMessage::new(&name, b"delayed"), None)
            .await
            .expect("publish delayed");
        let msg = message(&mut subscriber).await;
        msg.nack_after(Duration::from_millis(50))
            .await
            .expect("native delay");
        let msg = message(&mut subscriber).await;
        assert_eq!(msg.payload(), b"delayed");
        msg.ack().await.expect("ack delayed");
    }
    broker.shutdown().await.expect("shutdown");
    operator
        .close(200, "OK".into())
        .await
        .expect("close operator");
    assert!(matches!(
        plain
            .publish(OutgoingMessage::new(&name, b"closed"), None)
            .await
            .map_err(PublishMessageError::into_error),
        Err(AmqpError::Closed { .. })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpc_dispatcher_survives_and_request_deadlines_do_not_restart() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = LapinBroker::new(&proxy.url)
        .auto_recover(true)
        .connect()
        .await
        .expect("connect");
    let responder = Connection::connect(&url, ConnectionProperties::default())
        .await
        .expect("responder");
    let channel = responder.create_channel().await.expect("channel");
    let name = unique();
    channel
        .queue_declare(
            name.as_str().into(),
            QueueDeclareOptions {
                exclusive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("queue");
    let mut requests = channel
        .basic_consume(
            name.as_str().into(),
            "".into(),
            BasicConsumeOptions {
                no_ack: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("consume");
    let requester = broker.requester(LapinRequest::default());
    for round in 0..2 {
        let deadline = Duration::from_millis(if round == 0 { 400 } else { 1_000 });
        let ask = async {
            loop {
                let result = requester
                    .request(OutgoingMessage::new(&name, b"ask"), deadline)
                    .await;
                if round == 0 || result.is_ok() {
                    return result;
                }
                yield_now().await;
            }
        };
        let respond = async {
            let msg = timeout_future(WAIT, requests.next())
                .await
                .expect("request timeout")
                .expect("request")
                .expect("delivery");
            let reply_to = msg.properties.reply_to().clone().expect("reply-to");
            let id = msg
                .properties
                .correlation_id()
                .clone()
                .expect("correlation");
            if round == 0 {
                proxy.offline();
                proxy.wait_for(|| !broker.is_connected()).await;
                return;
            }
            channel
                .basic_publish(
                    "".into(),
                    reply_to,
                    BasicPublishOptions::default(),
                    b"reply",
                    BasicProperties::default().with_correlation_id(id),
                )
                .await
                .expect("reply publish");
        };
        if round == 0 {
            let (result, ()) = tokio::join!(ask, respond);
            assert!(matches!(result, Err(AmqpError::RequestTimeout(_))));
            proxy.online();
            proxy.wait_for(|| broker.is_connected()).await;
        } else {
            let (result, ()) = timeout_future(WAIT, async { tokio::join!(ask, respond) })
                .await
                .expect("RPC recovery probe");
            assert_eq!(
                result.expect("same requester after recovery").payload(),
                b"reply"
            );
        }
    }
    broker.shutdown().await.expect("shutdown");
    responder
        .close(200, "OK".into())
        .await
        .expect("close responder");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_during_recovery_ends_streams_and_disables_aliases() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = LapinBroker::new(&proxy.url)
        .auto_recover(true)
        .declare_topology(true)
        .connect()
        .await
        .expect("connect");
    let name = unique();
    let mut subscriber = broker
        .subscribe(RabbitQueue::new(&name).durable(false).exclusive(true))
        .await
        .expect("subscribe");
    let publisher = broker.publisher(LapinPublish::default());
    let (original, _) = proxy.connections();
    proxy.offline();
    proxy.wait_for(|| !broker.is_connected()).await;
    timeout_future(Duration::from_secs(1), broker.shutdown())
        .await
        .expect("shutdown must not wait for reconnect")
        .expect("shutdown");
    assert!(
        timeout_future(Duration::from_secs(1), subscriber.stream().boxed().next())
            .await
            .expect("stream must end")
            .is_none()
    );
    proxy.online();
    proxy
        .wait_for(|| {
            let (accepted, active) = proxy.connections();
            accepted > original && active == 0
        })
        .await;
    assert!(matches!(
        publisher
            .publish(OutgoingMessage::new(&name, b"closed"), None)
            .await
            .map_err(PublishMessageError::into_error),
        Err(AmqpError::Closed { .. })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_is_disabled_by_default() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = LapinBroker::new(&proxy.url)
        .declare_topology(true)
        .connect()
        .await
        .expect("connect");
    let mut subscriber = broker
        .subscribe(RabbitQueue::new(unique()).durable(false).exclusive(true))
        .await
        .expect("subscribe");
    proxy.offline();
    proxy.wait_for(|| !broker.is_connected()).await;
    let mut stream = Box::pin(subscriber.stream());
    let first = timeout_future(WAIT, stream.next())
        .await
        .expect("terminal stream");
    assert!(first.is_none_or(|item| item.is_err()));
    assert!(
        timeout_future(WAIT, stream.next())
            .await
            .expect("ended stream")
            .is_none()
    );
    drop(stream);
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn classic_and_quorum_consumers_keep_their_prefetch_after_recovery() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let operator = Connection::connect(&url, ConnectionProperties::default())
        .await
        .expect("operator");
    let channel = operator.create_channel().await.expect("operator channel");
    for quorum in [false, true] {
        let proxy = proxy::Proxy::new(&url).await;
        let broker = LapinBroker::new(&proxy.url)
            .auto_recover(true)
            .declare_topology(true)
            .prefetch(ruststream::nonzero!(7))
            .connect()
            .await
            .expect("connect");
        let queue = unique();
        let mut subscriber = if quorum {
            broker
                .subscribe(RabbitQuorumQueue::new(&queue).prefetch(ruststream::nonzero!(2)))
                .await
                .expect("quorum consumer")
        } else {
            broker
                .subscribe(RabbitQueue::new(&queue).prefetch(ruststream::nonzero!(2)))
                .await
                .expect("classic consumer")
        };
        proxy.offline();
        proxy.wait_for(|| !broker.is_connected()).await;
        proxy.online();
        proxy.wait_for(|| broker.is_connected()).await;
        for _ in 0..6 {
            channel
                .basic_publish(
                    "".into(),
                    queue.as_str().into(),
                    BasicPublishOptions::default(),
                    b"prefetch",
                    BasicProperties::default(),
                )
                .await
                .expect("publish");
        }
        for _ in 0..3 {
            let mut stream = subscriber.stream().boxed();
            let first = timeout_future(WAIT, stream.next())
                .await
                .expect("first timeout")
                .expect("open")
                .expect("first");
            let second = timeout_future(WAIT, stream.next())
                .await
                .expect("second timeout")
                .expect("open")
                .expect("second");
            assert!(
                timeout_future(Duration::from_millis(150), stream.next())
                    .await
                    .is_err(),
                "descriptor prefetch must cap unacknowledged deliveries at two after recovery"
            );
            first.ack().await.expect("ack first");
            second.ack().await.expect("ack second");
        }
        drop(subscriber);
        broker.shutdown().await.expect("shutdown");
        channel
            .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
            .await
            .expect("cleanup");
    }
    operator
        .close(200, "OK".into())
        .await
        .expect("operator close");
}

// A recovered channel numbers its deliveries from one again, so a delivery taken before the outage
// shares its tag with the message the server hands back after it. Settling the old delivery must
// fail and leave the message to the new one, which here returns it to the queue to see it come
// round once more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delivery_from_before_a_recovery_settles_nothing_after_it() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = LapinBroker::new(&proxy.url)
        .auto_recover(true)
        .declare_topology(true)
        .connect()
        .await
        .expect("connect");
    let queue = unique();
    // Not exclusive: an exclusive queue goes with the connection that declared it, and the
    // message has to outlive the connection it was first delivered on.
    let mut subscriber = broker
        .subscribe(RabbitQueue::new(&queue))
        .await
        .expect("subscribe");
    let operator = Connection::connect(&url, ConnectionProperties::default())
        .await
        .expect("operator");
    let channel = operator.create_channel().await.expect("operator channel");
    channel
        .basic_publish(
            "".into(),
            queue.as_str().into(),
            BasicPublishOptions::default(),
            b"held",
            BasicProperties::default(),
        )
        .await
        .expect("publish");
    let held = message(&mut subscriber).await;

    proxy.offline();
    proxy.wait_for(|| !broker.is_connected()).await;
    proxy.online();
    proxy.wait_for(|| broker.is_connected()).await;

    let returned = message(&mut subscriber).await;
    assert_eq!(returned.payload(), b"held");
    assert!(returned.redelivered());
    assert_eq!(
        returned.delivery_tag(),
        held.delivery_tag(),
        "the recovered channel hands the message back under the old delivery's tag"
    );
    assert!(
        held.ack().await.is_err(),
        "a settlement of a delivery from before the recovery must fail"
    );
    returned
        .nack(true)
        .await
        .expect("the new delivery still holds the message");
    let again = message(&mut subscriber).await;
    assert_eq!(
        again.payload(),
        b"held",
        "the old delivery's settlement must not have settled the message"
    );
    again.ack().await.expect("ack");

    drop(subscriber);
    broker.shutdown().await.expect("shutdown");
    channel
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await
        .expect("cleanup");
    operator
        .close(200, "OK".into())
        .await
        .expect("operator close");
}

// Without recovery a cut connection never comes back, so no reply can: the wait ends with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_connection_without_recovery_ends_a_waiting_request() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = LapinBroker::new(&proxy.url)
        .connect()
        .await
        .expect("connect");
    let responder = Connection::connect(&url, ConnectionProperties::default())
        .await
        .expect("responder");
    let channel = responder.create_channel().await.expect("channel");
    let name = unique();
    channel
        .queue_declare(
            name.as_str().into(),
            QueueDeclareOptions {
                exclusive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("queue");
    let mut requests = channel
        .basic_consume(
            name.as_str().into(),
            "".into(),
            BasicConsumeOptions {
                no_ack: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("consume");
    let requester = broker.requester(LapinRequest::default());
    let ask = requester.request(OutgoingMessage::new(&name, b"ask"), Duration::from_secs(30));
    let cut = async {
        timeout_future(WAIT, requests.next())
            .await
            .expect("request timeout")
            .expect("request")
            .expect("delivery");
        proxy.offline();
    };
    let (result, ()) = timeout_future(WAIT, async { tokio::join!(ask, cut) })
        .await
        .expect("the request must not wait out its time");
    assert!(
        matches!(result, Err(AmqpError::Request(_))),
        "a lost connection is a request error"
    );
    broker
        .shutdown()
        .await
        .expect("shutdown of a lost connection");
    responder
        .close(200, "OK".into())
        .await
        .expect("close responder");
}

/// Declares a queue of its own on `url` and answers every request that reaches it.
async fn responder(url: &str) -> (Connection, String) {
    let connection = Connection::connect(url, ConnectionProperties::default())
        .await
        .expect("responder");
    let channel = connection.create_channel().await.expect("channel");
    let name = unique();
    channel
        .queue_declare(
            name.as_str().into(),
            QueueDeclareOptions {
                exclusive: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("queue");
    let mut requests = channel
        .basic_consume(
            name.as_str().into(),
            "".into(),
            BasicConsumeOptions {
                no_ack: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await
        .expect("consume");
    tokio::spawn(async move {
        while let Some(Ok(msg)) = requests.next().await {
            let (Some(reply_to), Some(id)) = (
                msg.properties.reply_to().clone(),
                msg.properties.correlation_id().clone(),
            ) else {
                continue;
            };
            drop(
                channel
                    .basic_publish(
                        "".into(),
                        reply_to,
                        BasicPublishOptions::default(),
                        b"reply",
                        BasicProperties::default().with_correlation_id(id),
                    )
                    .await,
            );
        }
    });
    (connection, name)
}

// The channel a recovery restores is in confirm mode again, and the confirms the cut took with it
// are rejected: a refusal that comes after them still reaches its request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mandatory_requester_is_refused_and_answered_after_a_recovery() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = LapinBroker::new(&proxy.url)
        .auto_recover(true)
        .connect()
        .await
        .expect("connect");
    let (responding, name) = responder(&url).await;
    let requester = broker.requester(LapinRequest::default().mandatory());
    requester
        .request(OutgoingMessage::new(&name, b"ask"), WAIT)
        .await
        .expect("the reply channel is open");

    // Nothing the server says arrives, so no confirm of these requests ever does.
    proxy.hold_replies();
    let mut unconfirmed = Vec::new();
    for _ in 0..3 {
        unconfirmed.push(
            requester
                .send_request(
                    OutgoingMessage::new(&name, b"ask"),
                    None,
                    None,
                    FromFramework::__VALUE,
                )
                .await
                .expect("written"),
        );
    }
    proxy.offline();
    proxy.wait_for(|| !broker.is_connected()).await;
    proxy.release_replies();
    proxy.online();
    // The reply consumer is the one consumer behind the proxy. The restored channel takes a
    // request once it is up again.
    proxy
        .wait_for(|| proxy.seen(proxy::BASIC_CONSUME_OK) == 2)
        .await;

    let nowhere = unique();
    let refused = timeout_future(WAIT, async {
        loop {
            match requester
                .request(
                    OutgoingMessage::new(&nowhere, b"ask"),
                    Duration::from_secs(5),
                )
                .await
            {
                // The client finishes its recovery a moment after the server has answered.
                Err(AmqpError::Publish(_)) => yield_now().await,
                outcome => return outcome.map(drop),
            }
        }
    })
    .await
    .expect("the restored channel takes a request");
    assert!(
        matches!(refused, Err(AmqpError::Unroutable { .. })),
        "{refused:?}"
    );
    requester
        .request(OutgoingMessage::new(&name, b"ask"), Duration::from_secs(5))
        .await
        .expect("a routed request is answered");

    drop(unconfirmed);
    broker.shutdown().await.expect("shutdown");
    responding
        .close(200, "OK".into())
        .await
        .expect("close responder");
}

// The time of a request starts before its channel is opened: a server that does not answer the
// opening costs the request its time and no more, and nothing is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_that_cannot_be_sent_in_its_time_times_out() {
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = LapinBroker::new(&proxy.url)
        .connect()
        .await
        .expect("connect");
    let requester = broker.requester(LapinRequest::default().timeout(Duration::from_millis(500)));
    proxy.hold_replies();

    let outcome = timeout_future(
        WAIT,
        requester.send_request(
            OutgoingMessage::new("anything", b"{}"),
            None,
            None,
            FromFramework::__VALUE,
        ),
    )
    .await
    .expect("the time of the request covers the sending")
    .map(drop);

    assert!(
        matches!(outcome, Err(AmqpError::RequestTimeout(_))),
        "{outcome:?}"
    );
    proxy.release_replies();
    broker.shutdown().await.expect("shutdown");
}

// A cut takes the confirms still owed with it, and the client reports that to the next wait for
// confirms, which a publish cancelled after the recovery starts. The confirm of that publish may
// carry the refusal of another request, which must arrive all the same. Whether it does is up to
// the server's timing, so many channels try it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publish_cancelled_after_a_recovery_does_not_keep_the_refusal_of_another_request() {
    const CHANNELS: usize = 30;
    let Some(url) = live::url("AMQP_TEST_URL") else {
        return;
    };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = LapinBroker::new(&proxy.url)
        .auto_recover(true)
        .connect()
        .await
        .expect("connect");
    let (responding, name) = responder(&url).await;
    let ask = || OutgoingMessage::new(&name, b"ask");
    let requesters: Vec<_> = repeat_with(|| broker.requester(LapinRequest::default().mandatory()))
        .take(CHANNELS)
        .collect();
    for requester in &requesters {
        requester
            .request(ask(), WAIT)
            .await
            .expect("the reply channel is open");
    }

    proxy.hold_replies();
    let mut unconfirmed = Vec::new();
    for requester in &requesters {
        let sent = requester.send_request(ask(), None, None, FromFramework::__VALUE);
        unconfirmed.push(sent.await.expect("written"));
    }
    proxy.offline();
    proxy.wait_for(|| !broker.is_connected()).await;
    proxy.release_replies();
    proxy.online();
    proxy
        .wait_for(|| proxy.seen(proxy::BASIC_CONSUME_OK) == 2 * CHANNELS)
        .await;

    let nowhere = unique();
    for requester in &requesters {
        timeout_future(WAIT, async {
            while let Err(error) = requester.request(ask(), WAIT).await {
                // The client finishes its recovery a moment after the server has answered.
                assert!(matches!(error, AmqpError::Publish(_)), "{error:?}");
                yield_now().await;
            }
        })
        .await
        .expect("the restored channel takes a request");

        {
            let mut cancelled = pin!(requester.request(ask(), WAIT));
            assert!(poll!(cancelled.as_mut()).is_pending(), "cut mid-publish");
        }
        let refused = join_all(
            repeat_with(|| {
                requester.request(
                    OutgoingMessage::new(&nowhere, b"ask"),
                    Duration::from_secs(5),
                )
            })
            .take(30),
        )
        .await;
        for outcome in refused {
            assert!(
                matches!(outcome, Err(AmqpError::Unroutable { .. })),
                "{outcome:?}"
            );
        }
    }

    drop(unconfirmed);
    broker.shutdown().await.expect("shutdown");
    responding
        .close(200, "OK".into())
        .await
        .expect("close responder");
}
