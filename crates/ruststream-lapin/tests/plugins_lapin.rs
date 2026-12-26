//! Integration tests for the plugin-gated features, against a `RabbitMQ` with the plugins
//! enabled.
//!
//! Each test is a no-op unless `AMQP_PLUGINS_TEST_URL` points at such a broker (see
//! `docker/rabbitmq-plugins.dockerfile` and the `plugins` compose profile):
//!
//! ```text
//! just plugins-up
//! AMQP_PLUGINS_TEST_URL=amqp://127.0.0.1:5673 cargo test -p ruststream-lapin \
//!   --features plugin-consistent-hash,plugin-dme --test plugins_lapin -- --test-threads=1
//! ```

#![cfg(any(feature = "plugin-consistent-hash", feature = "plugin-dme"))]

#[cfg(feature = "plugin-consistent-hash")]
use std::pin::pin;
use std::process::id;
use std::time::Duration;

use futures::StreamExt;
#[cfg(feature = "plugin-consistent-hash")]
use futures::stream::select;
use lapin::options::ExchangeDeleteOptions;
use ruststream::{
    Broker, ConnectedBroker, IncomingMessage, OutgoingMessage, Publisher, Settle, Subscriber,
};
#[cfg(feature = "plugin-consistent-hash")]
use ruststream_lapin::LapinSubscriber;
use ruststream_lapin::{LapinBroker, LapinPublish, RabbitQueue};
use tokio::time::timeout as timeout_future;

use crate::live;

#[cfg(feature = "plugin-consistent-hash")]
const WAIT: Duration = Duration::from_secs(5);
#[cfg(feature = "plugin-consistent-hash")]
const SILENCE: Duration = Duration::from_millis(200);

/// The plugin stand's address, or `None` to skip. Under `RUSTSTREAM_REQUIRE_LIVE` a missing
/// address fails the suite instead of skipping it.
fn plugins_url() -> Option<String> {
    live::url("AMQP_PLUGINS_TEST_URL")
}

fn unique(base: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("ruststream-plugin.{base}.{}-{n}", id())
}

/// Takes `total` deliveries off the two shards together, acking each, and returns how many each
/// shard got. Both are read at once, so neither is given up on while the other still receives.
#[cfg(feature = "plugin-consistent-hash")]
async fn drain(a: &mut LapinSubscriber, b: &mut LapinSubscriber, total: u32) -> [u32; 2] {
    let first = pin!(a.stream().map(|delivery| (0, delivery)));
    let second = pin!(b.stream().map(|delivery| (1, delivery)));
    let mut deliveries = select(first, second);
    let mut got = [0; 2];
    for _ in 0..total {
        let (shard, delivery) = timeout_future(WAIT, deliveries.next())
            .await
            .expect("delivery within timeout")
            .expect("the shards keep streaming");
        delivery.expect("delivery ok").ack().await.expect("ack");
        got[shard] += 1;
    }
    assert!(
        timeout_future(SILENCE, deliveries.next()).await.is_err(),
        "the shards delivered more than was published",
    );
    got
}

/// A consistent-hash exchange should split published messages across the queues bound to it, so
/// two equally weighted shards each receive part of the stream.
#[cfg(feature = "plugin-consistent-hash")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consistent_hash_exchange_distributes_across_shards() {
    use ruststream_lapin::RabbitExchange;

    let Some(url) = plugins_url() else { return };
    let broker = LapinBroker::new(url)
        .declare_topology(true)
        .connect()
        .await
        .expect("connect");

    let exchange = unique("hash");
    let shard_a = unique("shard-a");
    let shard_b = unique("shard-b");
    // Both shards bind to the hash exchange with weight 1; the binding key is the weight.
    let hash = || {
        RabbitExchange::consistent_hash(&exchange)
            .durable(false)
            .auto_delete(true)
    };
    let mut a = broker
        .subscribe(
            RabbitQueue::new(&shard_a)
                .durable(false)
                .exclusive(true)
                .bind(hash(), "1"),
        )
        .await
        .expect("subscribe shard a");
    let mut b = broker
        .subscribe(
            RabbitQueue::new(&shard_b)
                .durable(false)
                .exclusive(true)
                .bind(hash(), "1"),
        )
        .await
        .expect("subscribe shard b");

    // Publish many distinct routing keys so the hash spreads them across both shards.
    let publisher = broker.publisher(LapinPublish::default().exchange(&exchange));
    let total = 40u32;
    for i in 0..total {
        publisher
            .publish(
                OutgoingMessage::new(&format!("key-{i}"), &i.to_be_bytes()),
                None,
            )
            .await
            .expect("publish");
    }

    let [got_a, got_b] = drain(&mut a, &mut b, total).await;

    assert!(
        got_a > 0,
        "shard a received nothing: hash did not distribute"
    );
    assert!(
        got_b > 0,
        "shard b received nothing: hash did not distribute"
    );

    broker.shutdown().await.expect("shutdown");
}

/// What makes the fan-out usable as a partitioning: the hash is of the routing key, so one key
/// always lands on the same shard instead of spreading over both.
#[cfg(feature = "plugin-consistent-hash")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_consistent_hash_exchange_keeps_one_key_on_one_shard() {
    use ruststream_lapin::RabbitExchange;

    let Some(url) = plugins_url() else { return };
    let broker = LapinBroker::new(url)
        .declare_topology(true)
        .connect()
        .await
        .expect("connect");

    let exchange = unique("hash-key");
    let shard_a = unique("key-shard-a");
    let shard_b = unique("key-shard-b");
    let hash = || {
        RabbitExchange::consistent_hash(&exchange)
            .durable(false)
            .auto_delete(true)
    };
    let mut a = broker
        .subscribe(
            RabbitQueue::new(&shard_a)
                .durable(false)
                .exclusive(true)
                .bind(hash(), "1"),
        )
        .await
        .expect("subscribe shard a");
    let mut b = broker
        .subscribe(
            RabbitQueue::new(&shard_b)
                .durable(false)
                .exclusive(true)
                .bind(hash(), "1"),
        )
        .await
        .expect("subscribe shard b");

    let publisher = broker.publisher(LapinPublish::default().exchange(&exchange));
    let total = 12u32;
    for i in 0..total {
        publisher
            .publish(OutgoingMessage::new("tenant-a", &i.to_be_bytes()), None)
            .await
            .expect("publish");
    }

    let [got_a, got_b] = drain(&mut a, &mut b, total).await;

    assert!(
        got_a == total || got_b == total,
        "one routing key must stay on one shard, got {got_a} and {got_b}",
    );

    broker.shutdown().await.expect("shutdown");
}

/// The delayed-message-exchange backend should hold a `nack_after` redelivery for the delay, then
/// release it back to the origin queue.
#[cfg(feature = "plugin-dme")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_message_exchange_holds_then_redelivers() {
    use ruststream_lapin::Delay;

    let Some(url) = plugins_url() else { return };
    let broker = LapinBroker::new(url.clone())
        .declare_topology(true)
        .connect()
        .await
        .expect("connect");

    let queue = unique("dme");
    let def = RabbitQueue::new(&queue)
        .durable(false)
        .exclusive(true)
        .delay(Delay::plugin_dme());
    let mut subscriber = broker.subscribe(def).await.expect("subscribe");

    broker
        .publisher(LapinPublish::default())
        .publish(OutgoingMessage::new(&queue, b"later"), None)
        .await
        .expect("publish");

    let mut stream = Box::pin(subscriber.stream());
    let first = timeout_future(Duration::from_secs(5), stream.next())
        .await
        .expect("delivery")
        .expect("stream has next")
        .expect("ok");
    assert_eq!(first.payload(), b"later");
    // The plugin holds the redelivery for ~300ms, then releases it to the origin.
    first
        .nack_after(Duration::from_millis(300))
        .await
        .expect("nack_after");

    let early = timeout_future(Duration::from_millis(100), stream.next()).await;
    assert!(
        early.is_err(),
        "the delayed message must not return before its delay"
    );

    let second = timeout_future(Duration::from_secs(5), stream.next())
        .await
        .expect("redelivery")
        .expect("stream has next")
        .expect("ok");
    assert_eq!(second.payload(), b"later");
    second.ack().await.expect("ack");

    drop(stream);
    drop(subscriber);
    broker.shutdown().await.expect("shutdown");

    // The delayed exchange is durable, so remove it explicitly (the origin was transient).
    let cleanup = lapin::Connection::connect(&url, lapin::ConnectionProperties::default())
        .await
        .expect("cleanup connect");
    let channel = cleanup.create_channel().await.expect("cleanup channel");
    channel
        .exchange_delete(
            format!("{queue}.delay").as_str().into(),
            ExchangeDeleteOptions::default(),
        )
        .await
        .expect("cleanup exchange delete");
    cleanup
        .close(200, "OK".into())
        .await
        .expect("cleanup close");
}
