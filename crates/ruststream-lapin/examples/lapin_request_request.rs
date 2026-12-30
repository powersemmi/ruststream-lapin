//! A handler that calls another service through the broker and waits for its answer: the request
//! goes out over direct reply-to, and the correlated reply resolves the call.
//!
//! ```text
//! cargo test --example lapin_request_request --features testing
//! docker compose -f docker-compose.test.yml up -d rabbitmq
//! cargo run --example lapin_request_request --features testing,ruststream/logging -- run
//! ```

use std::time::Duration;

use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream_lapin::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
    sku: String,
}

// --8<-- [start:request]
#[derive(Debug, Deserialize, Serialize, Outgoing)]
struct Stock {
    available: bool,
}

/// What the inventory service is asked, and the `Stock` it answers with.
#[derive(Debug, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "inventory.check", response = Stock)]
struct CheckStock {
    sku: String,
}

/// How long an order waits before the inventory service is asked again.
const RETRY: Duration = Duration::from_secs(30);
/// How many times an order waits before it is dead-lettered.
const MAX_WAITS: u32 = 10;

/// Whether an order has waited as often as it may.
fn out_of_waits(headers: &HeaderMap) -> bool {
    let waits = headers.get_str(RETRY_COUNT_HEADER);
    waits.and_then(|count| count.parse().ok()).unwrap_or(0) >= MAX_WAITS
}

/// An order in stock is accepted and one out of stock is dropped. An order with no answer waits in
/// `orders.retry` and is asked about again; after ten waits it is dead-lettered.
#[subscriber(RabbitQueue::new("orders").delay(Delay::dlx_ttl()))]
async fn place_order(
    order: &Order,
    ctx: &mut Context<'_>,
    Out(inventory): Out<impl Requester>,
) -> HandlerOutcome {
    let ask = CheckStock {
        sku: order.sku.clone(),
    };
    match inventory.message(&ask).request().response().await {
        Ok(stock) if stock.available => HandlerOutcome::ack(),
        Ok(_) => HandlerOutcome::drop(),
        Err(err) => {
            tracing::warn!(order.id, %err, "no answer from the inventory");
            if out_of_waits(ctx.headers()) {
                return HandlerOutcome::drop();
            }
            HandlerOutcome::retry_after(RETRY)
        }
    }
}

/// The orders the service gave up on. This subscription also declares the queue: RabbitMQ discards
/// a message dead-lettered to a queue that does not exist.
#[subscriber("orders.dead")]
async fn bury(order: &Order) -> HandlerOutcome {
    tracing::error!(order.id, "order not placed");
    HandlerOutcome::ack()
}
// --8<-- [end:request]

/// The inventory service, mounted in the same app for the example.
#[subscriber(RabbitQueue::new("inventory.check"), reply("inventory.check.unrouted"))]
async fn check_stock(ask: &CheckStock) -> Stock {
    Stock {
        available: ask.sku != "unobtainium",
    }
}

// --8<-- [start:app]
#[ruststream::app]
fn app() -> impl App {
    let broker = LapinBroker::new("amqp://localhost:5672").declare_topology(true);
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
        b.include(place_order)
            .out(
                DefaultSlot,
                Request::default().timeout(Duration::from_secs(2)),
            )
            .dead_letter("orders.dead")
            .include(bury)
            .include(check_stock)
            .out_reply(Publish::default())
            .transform(ToRequester)
    })
}
// --8<-- [end:app]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_lapin::prelude::*;

    use super::{MAX_WAITS, Order, RETRY, app, bury, place_order};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_reply_decides_the_order() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let order = Order {
            id: 1,
            sku: "widget".into(),
        };
        tb.broker::<LapinBroker>().message(&order).publish().await?;

        tb.broker::<LapinBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.broker::<LapinBroker>()
            .subscriber("inventory.check")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_order_out_of_stock_is_dropped() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let order = Order {
            id: 2,
            sku: "unobtainium".into(),
        };
        tb.broker::<LapinBroker>().message(&order).publish().await?;

        tb.broker::<LapinBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.shutdown().await?;
        Ok(())
    }

    /// The orders service with no inventory service to answer it.
    fn orders_alone() -> RustStream {
        let broker = LapinBroker::new("amqp://localhost:5672").declare_topology(true);
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(broker, |b| {
            b.include(place_order)
                .out(DefaultSlot, Request::default())
                .dead_letter("orders.dead")
                .include(bury)
        })
    }

    #[tokio::test(start_paused = true)]
    async fn an_order_nobody_answers_is_asked_again_and_then_dead_lettered()
    -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(orders_alone()).await?;
        let order = Order {
            id: 3,
            sku: "widget".into(),
        };
        tb.broker::<LapinBroker>().message(&order).publish().await?;
        tb.broker::<LapinBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(RETRY));
        for _ in 0..MAX_WAITS {
            tb.advance(RETRY).await?;
        }

        tb.broker::<LapinBroker>()
            .subscriber("orders.dead")
            .assert_called_once();
        tb.shutdown().await?;
        Ok(())
    }
}
