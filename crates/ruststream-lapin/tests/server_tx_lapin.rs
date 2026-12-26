//! What a server-transactional publisher does when a transaction does not end cleanly.
//!
//! The live tests are a no-op unless `AMQP_TEST_URL` points at a broker. Those that lose a reply
//! reach it through a private proxy, which holds what the server sends.

use std::pin::pin;
use std::process::id;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::{FutureExt, Stream, StreamExt};
use lapin::options::QueueDeleteOptions;
use lapin::{Connection, ConnectionProperties};
#[cfg(feature = "testing")]
use ruststream::testing::InProcess;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Settle, Subscriber,
    TransactionalPublisher,
};
use ruststream_lapin::{
    AmqpError, ConnectedLapinBroker, LapinBroker, LapinMessage, LapinPublish, RabbitQueue,
    ServerTxPublisher,
};
use tokio::task::yield_now;
use tokio::time::timeout;

use crate::{live, proxy};

const WAIT: Duration = Duration::from_secs(5);
const SILENCE: Duration = Duration::from_millis(200);

fn amqp_url() -> Option<String> {
    live::url("AMQP_TEST_URL")
}

fn unique(base: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("ruststream-it.{base}.{}-{n}", id())
}

/// Gone with the connection that declared it.
fn transient_queue(name: &str) -> RabbitQueue {
    RabbitQueue::new(name).durable(false).exclusive(true)
}

/// Outlives the connection that declared it, for a test that cuts that connection.
fn kept_queue(name: &str) -> RabbitQueue {
    RabbitQueue::new(name).durable(true)
}

async fn connect(url: &str) -> ConnectedLapinBroker {
    LapinBroker::new(url)
        .declare_topology(true)
        .connect()
        .await
        .expect("connect")
}

async fn next<S>(stream: &mut S) -> LapinMessage
where
    S: Stream<Item = Result<LapinMessage, AmqpError>> + Unpin,
{
    timeout(WAIT, stream.next())
        .await
        .expect("delivery within timeout")
        .expect("stream has next")
        .expect("delivery ok")
}

async fn publish(publisher: &ServerTxPublisher, queue: &str, payload: &[u8]) {
    publisher
        .publish(OutgoingMessage::new(queue, payload), None)
        .await
        .expect("publish");
}

/// Stages `old`, then a body over the server's limit, at which the server closes the channel.
async fn stage_and_break(publisher: &ServerTxPublisher, queue: &str) {
    let big = vec![0u8; 16 * 1024 * 1024 + 1];
    publisher.begin_transaction().await.expect("begin");
    publish(publisher, queue, b"old").await;
    // The refusal is the server's answer, so this call may well return before it arrives.
    let _ = publisher
        .publish(OutgoingMessage::new(queue, &big), None)
        .await;
}

/// The next transaction of the same publisher, carrying `new`.
async fn commit_new(publisher: &ServerTxPublisher, queue: &str) {
    publisher.begin_transaction().await.expect("begin again");
    publish(publisher, queue, b"new").await;
    publisher
        .commit()
        .await
        .expect("commit the new transaction");
}

/// Exactly the `expected` payloads are in `queue`, in this order.
async fn expect_queue(broker: &ConnectedLapinBroker, queue: RabbitQueue, expected: &[&[u8]]) {
    let mut subscriber = broker.subscribe(queue).await.expect("subscribe");
    let mut stream = pin!(subscriber.stream());
    for payload in expected {
        let msg = next(&mut stream).await;
        assert_eq!(msg.payload(), *payload, "the queue holds another message");
        msg.ack().await.expect("ack");
    }
    let extra = timeout(SILENCE, stream.next()).await;
    assert!(extra.is_err(), "the queue holds more than expected");
}

/// The one behaviour both transports answer: a commit that fails ends the transaction, and the
/// next one publishes its own messages alone.
async fn only_the_next_transaction_is_published(broker: ConnectedLapinBroker) {
    let queue = unique("tx.failed-commit");
    // Declared before anything is published, so a message cannot miss it.
    drop(
        broker
            .subscribe(transient_queue(&queue))
            .await
            .expect("declare"),
    );
    let publisher = broker.publisher(LapinPublish::default().server_tx());

    stage_and_break(&publisher, &queue).await;
    let failed = publisher.commit().await;
    assert!(matches!(failed, Err(AmqpError::Publish(_))), "{failed:?}");

    commit_new(&publisher, &queue).await;
    expect_queue(&broker, transient_queue(&queue), &[b"new"]).await;

    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_commit_publishes_none_of_its_transaction() {
    let Some(url) = amqp_url() else { return };
    only_the_next_transaction_is_published(connect(&url).await).await;
}

#[cfg(feature = "testing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_commit_in_process_publishes_none_of_its_transaction() {
    let broker = LapinBroker::new("amqp://127.0.0.1:5672")
        .declare_topology(true)
        .connect_in_process()
        .await
        .expect("connect in process");
    only_the_next_transaction_is_published(broker).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_and_an_abort_keep_the_channel() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = connect(&proxy.url).await;
    let queue = unique("tx.reused");
    drop(
        broker
            .subscribe(transient_queue(&queue))
            .await
            .expect("declare"),
    );
    let publisher = broker.publisher(LapinPublish::default().server_tx());

    publisher.begin_transaction().await.expect("begin");
    let opened = proxy.seen(proxy::CHANNEL_OPEN);
    publisher.abort().await.expect("abort");
    commit_new(&publisher, &queue).await;
    publisher
        .begin_transaction()
        .await
        .expect("begin after commit");
    publisher.abort().await.expect("abort again");

    assert_eq!(
        proxy.seen(proxy::CHANNEL_OPEN),
        opened,
        "a channel was opened"
    );
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_commit_leaves_nothing_for_the_next_one() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = connect(&proxy.url).await;
    let queue = unique("tx.cancelled-commit");
    drop(broker.subscribe(kept_queue(&queue)).await.expect("declare"));
    let publisher = broker.publisher(LapinPublish::default().server_tx());

    publisher.begin_transaction().await.expect("begin");
    publish(&publisher, &queue, b"old").await;
    proxy.hold_replies();
    let mut commit = Box::pin(publisher.commit());
    assert!((&mut commit).now_or_never().is_none(), "the reply is held");
    // The server has committed, and its answer has not reached the client.
    proxy
        .wait_for(|| proxy.seen(proxy::TX_COMMIT_OK) == 1)
        .await;
    assert!((&mut commit).now_or_never().is_none(), "the reply is held");
    let opened = proxy.seen(proxy::CHANNEL_OPEN);
    drop(commit);
    proxy.release_replies();

    commit_new(&publisher, &queue).await;
    assert_eq!(
        proxy.seen(proxy::CHANNEL_OPEN),
        opened + 1,
        "one fresh channel"
    );
    // The cancelled commit had reached the server: `old` is there once, and not again.
    expect_queue(&broker, kept_queue(&queue), &[b"old", b"new"]).await;

    delete(&url, &queue).await;
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_abort_leaves_nothing_for_the_next_commit() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = connect(&proxy.url).await;
    let queue = unique("tx.cancelled-abort");
    drop(
        broker
            .subscribe(transient_queue(&queue))
            .await
            .expect("declare"),
    );
    let publisher = broker.publisher(LapinPublish::default().server_tx());

    publisher.begin_transaction().await.expect("begin");
    publish(&publisher, &queue, b"old").await;
    proxy.hold_replies();
    let mut abort = Box::pin(publisher.abort());
    assert!((&mut abort).now_or_never().is_none(), "the reply is held");
    proxy.wait_for(|| proxy.seen(proxy::TX_ROLLBACK) == 1).await;
    let opened = proxy.seen(proxy::CHANNEL_OPEN);
    drop(abort);
    proxy.release_replies();

    commit_new(&publisher, &queue).await;
    assert_eq!(
        proxy.seen(proxy::CHANNEL_OPEN),
        opened + 1,
        "one fresh channel"
    );
    expect_queue(&broker, transient_queue(&queue), &[b"new"]).await;

    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_whose_reply_is_lost_reports_an_unknown_outcome() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = connect(&proxy.url).await;
    let queue = unique("tx.lost-reply");
    drop(broker.subscribe(kept_queue(&queue)).await.expect("declare"));
    let publisher = broker.publisher(LapinPublish::default().server_tx());

    publisher.begin_transaction().await.expect("begin");
    publish(&publisher, &queue, b"old").await;
    proxy.hold_replies();
    let (failed, ()) = tokio::join!(publisher.commit(), async {
        proxy
            .wait_for(|| proxy.seen(proxy::TX_COMMIT_OK) == 1)
            .await;
        proxy.offline();
    });

    let message = failed.expect_err("the reply never arrived").to_string();
    assert!(
        message.contains("outcome of tx.commit is unknown"),
        "{message}"
    );

    let direct = connect(&url).await;
    // It was published all the same.
    expect_queue(&direct, kept_queue(&queue), &[b"old"]).await;
    delete(&url, &queue).await;
    direct.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_on_a_closed_channel_reports_a_definite_failure() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = connect(&proxy.url).await;
    let publisher = broker.publisher(LapinPublish::default().server_tx());
    let queue = unique("tx.closed-before");

    stage_and_break(&publisher, &queue).await;
    // The client answers the server's close before this publish sees the channel gone.
    closed(&publisher, &queue).await;
    let message = publisher
        .commit()
        .await
        .expect_err("the channel is closed")
        .to_string();

    assert!(!message.contains("unknown"), "{message}");
    assert_eq!(proxy.seen(proxy::TX_COMMIT), 0, "tx.commit was sent");
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_on_a_channel_the_server_closed_succeeds() {
    let Some(url) = amqp_url() else { return };
    let broker = connect(&url).await;
    let queue = unique("tx.closed-abort");
    drop(
        broker
            .subscribe(transient_queue(&queue))
            .await
            .expect("declare"),
    );
    let publisher = broker.publisher(LapinPublish::default().server_tx());

    stage_and_break(&publisher, &queue).await;
    closed(&publisher, &queue).await;
    publisher
        .abort()
        .await
        .expect("nothing is left to roll back");

    // The close may still be on its way when the rollback goes out.
    stage_and_break(&publisher, &queue).await;
    publisher.abort().await.expect("closed during the rollback");

    commit_new(&publisher, &queue).await;
    expect_queue(&broker, transient_queue(&queue), &[b"new"]).await;
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_whose_reply_is_lost_reports_the_connection_closed() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = connect(&proxy.url).await;
    let publisher = broker.publisher(LapinPublish::default().server_tx());

    publisher.begin_transaction().await.expect("begin");
    proxy.hold_replies();
    let (failed, ()) = tokio::join!(publisher.abort(), async {
        proxy
            .wait_for(|| proxy.seen(proxy::TX_ROLLBACK_OK) == 1)
            .await;
        proxy.offline();
    });

    assert!(
        matches!(failed, Err(AmqpError::Closed { .. })),
        "{failed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_after_the_connection_is_lost_reports_it_closed() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = connect(&proxy.url).await;
    let publisher = broker.publisher(LapinPublish::default().server_tx());

    publisher.begin_transaction().await.expect("begin");
    proxy.offline();
    proxy.wait_for(|| !broker.is_connected()).await;
    let failed = publisher.abort().await;

    assert!(
        matches!(failed, Err(AmqpError::Closed { .. })),
        "{failed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_begin_that_cannot_open_a_channel_leaves_the_publisher_usable() {
    let Some(url) = amqp_url() else { return };
    // Two channels: the connection's own, and one for transactions.
    let broker = connect(&format!("{url}?channel_max=2")).await;
    let publisher = broker.publisher(LapinPublish::default().server_tx());
    let other = broker.publisher(LapinPublish::default().server_tx());

    other.begin_transaction().await.expect("the last channel");

    let refused = publisher.begin_transaction().await;
    assert!(matches!(refused, Err(AmqpError::Publish(_))), "{refused:?}");
    let none_open = publisher.commit().await;
    assert!(
        matches!(none_open, Err(AmqpError::Transaction(_))),
        "{none_open:?}"
    );

    drop(other);
    begin_once_a_channel_is_free(&publisher).await;
    publisher.commit().await.expect("commit");
    broker.shutdown().await.expect("shutdown");
}

/// Both calls find no transaction and wait for the channel, and only one of them may open it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn of_two_concurrent_begins_one_is_refused() {
    let Some(url) = amqp_url() else { return };
    let broker = connect(&url).await;
    let publisher = broker.publisher(LapinPublish::default().server_tx());
    let clone = publisher.clone();

    let (first, second) = tokio::join!(publisher.begin_transaction(), clone.begin_transaction());

    assert!(first.is_ok() != second.is_ok(), "{first:?}, {second:?}");
    let refused = first.and(second);
    assert!(
        matches!(refused, Err(AmqpError::Transaction(_))),
        "{refused:?}"
    );
    publisher.commit().await.expect("the one transaction");
    broker.shutdown().await.expect("shutdown");
}

/// A begin that waits for a fresh channel while a commit puts the old one back must not take the
/// place of the channel another begin has meanwhile staged on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_begin_that_waits_for_a_channel_keeps_the_messages_of_another() {
    let Some(url) = amqp_url() else { return };
    let proxy = proxy::Proxy::new(&url).await;
    let broker = connect(&proxy.url).await;
    let queue = unique("tx.waiting-begin");
    drop(
        broker
            .subscribe(transient_queue(&queue))
            .await
            .expect("declare"),
    );
    let publisher = broker.publisher(LapinPublish::default().server_tx());
    let clone = publisher.clone();

    publisher.begin_transaction().await.expect("begin");
    proxy.hold_replies();
    let mut commit = Box::pin(publisher.commit());
    assert!((&mut commit).now_or_never().is_none(), "the reply is held");
    let mut waiting = Box::pin(clone.begin_transaction());
    assert!((&mut waiting).now_or_never().is_none(), "the reply is held");
    proxy.release_replies();
    commit.await.expect("commit");

    let (first, second) = tokio::join!(
        async {
            publisher.begin_transaction().await?;
            publish(&publisher, &queue, b"one").await;
            Ok::<_, AmqpError>(())
        },
        waiting
    );
    assert!(first.is_ok() != second.is_ok(), "{first:?}, {second:?}");
    if first.is_err() {
        publish(&publisher, &queue, b"one").await;
    }
    publish(&publisher, &queue, b"two").await;
    publisher.commit().await.expect("the one transaction");

    expect_queue(&broker, transient_queue(&queue), &[b"one", b"two"]).await;
    broker.shutdown().await.expect("shutdown");
}

/// A closed channel's number is free once the close handshake is over.
async fn begin_once_a_channel_is_free(publisher: &ServerTxPublisher) {
    timeout(WAIT, async {
        while publisher.begin_transaction().await.is_err() {
            yield_now().await;
        }
    })
    .await
    .expect("a channel within timeout");
}

/// Waits until the client has seen the server close the transaction's channel.
async fn closed(publisher: &ServerTxPublisher, queue: &str) {
    timeout(WAIT, async {
        while publisher
            .publish(OutgoingMessage::new(queue, b"probe".as_slice()), None)
            .await
            .is_ok()
        {
            yield_now().await;
        }
    })
    .await
    .expect("the channel closes within timeout");
}

/// Removes a queue that outlives its connection.
async fn delete(url: &str, queue: &str) {
    let connection = Connection::connect(url, ConnectionProperties::default())
        .await
        .expect("cleanup connect");
    let channel = connection.create_channel().await.expect("cleanup channel");
    channel
        .queue_delete(queue.into(), QueueDeleteOptions::default())
        .await
        .expect("delete");
}
