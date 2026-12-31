//! The orders service of the Request and reply guide asks the inventory service for stock over
//! `RabbitMQ` direct reply-to before it accepts an order. Both sides are routers: each service
//! mounts its own, and this example runs both in one process.
//!
//! ```text
//! docker compose -f docker-compose.test.yml up -d rabbitmq
//! cargo run --example guide_rpc --features testing,ruststream/logging -- run
//! ```

use std::time::Duration;

use ruststream::runtime::RETRY_COUNT_HEADER;
use ruststream_lapin::prelude::*;
use serde::{Deserialize, Serialize};

// --8<-- [start:responder]
/// The stock of one SKU. An RPC reply goes where the request asked, so the type names no
/// destination.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Stock {
    sku: String,
    available: bool,
}

/// What the orders service asks, and the `Stock` it is answered with.
#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
#[outgoing(name = "inventory.check", response = Stock)]
struct CheckStock {
    sku: String,
    quantity: u32,
}

#[subscriber("inventory.check", reply("inventory.check.unanswered"))]
async fn check_stock(request: &CheckStock) -> Stock {
    tracing::info!(request.sku, request.quantity, "stock checked");
    Stock {
        sku: request.sku.clone(),
        available: request.quantity <= 10,
    }
}

/// The inventory service's routes: each reply goes to the requester's own address.
fn inventory() -> Router<LapinBroker, impl RouterDef<LapinBroker>> {
    Router::new()
        .include(check_stock)
        .out_reply(Publish::default())
        .transform(ToRequester)
        .build()
}
// --8<-- [end:responder]

// --8<-- [start:requester]
/// How long an order waits for the inventory service.
const RPC_TIMEOUT: Duration = Duration::from_secs(2);
/// How long an order waits before it asks again when the inventory service did not answer.
const RETRY: Duration = Duration::from_secs(30);
/// How many times an order waits before it is dead-lettered.
const MAX_WAITS: u32 = 10;

#[derive(Debug, PartialEq, Serialize, Deserialize, Outgoing)]
struct Order {
    id: u64,
    sku: String,
    quantity: u32,
}

/// Whether an order has waited as often as it may.
fn out_of_waits(headers: &HeaderMap) -> bool {
    let waits = headers.get_str(RETRY_COUNT_HEADER);
    waits.and_then(|count| count.parse().ok()).unwrap_or(0) >= MAX_WAITS
}

/// A delayed order waits in the broker's waiting queue, `orders.retry`.
#[subscriber(RabbitQueue::new("orders").delay(Delay::dlx_ttl()))]
async fn place_order(
    order: &Order,
    ctx: &mut Context<'_>,
    Out(inventory): Out<impl Requester>,
) -> HandlerOutcome {
    let ask = CheckStock {
        sku: order.sku.clone(),
        quantity: order.quantity,
    };
    match inventory.message(&ask).request().response().await {
        Ok(stock) if stock.available => {
            tracing::info!(order.id, "order accepted");
            HandlerOutcome::ack()
        }
        Ok(_) => {
            tracing::warn!(order.id, "order rejected, out of stock");
            HandlerOutcome::drop()
        }
        Err(err) => {
            if out_of_waits(ctx.headers()) {
                tracing::warn!(order.id, %err, "inventory unavailable, order given up");
                return HandlerOutcome::drop();
            }
            tracing::warn!(order.id, %err, "inventory unavailable, asking again later");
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

/// The orders service's routes: the requester is a policy, paired with the connection at startup.
fn orders() -> Router<LapinBroker, impl RouterDef<LapinBroker>> {
    Router::new()
        .include(place_order)
        .out(DefaultSlot, Request::default().timeout(RPC_TIMEOUT))
        .dead_letter("orders.dead")
        .include(bury)
}

#[ruststream::app]
fn app() -> impl App {
    let broker = LapinBroker::new("amqp://localhost:5672").declare_topology(true);
    // The example runs both services in one process; each service mounts its own router.
    RustStream::new(AppInfo::new("shop", "0.1.0")).with_broker(broker, |b| {
        b.include_router(orders()).include_router(inventory())
    })
}
// --8<-- [end:requester]

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_lapin::prelude::*;

    use super::{CheckStock, MAX_WAITS, Order, RETRY, Stock, app, orders};

    /// The orders service alone, as it is deployed: nobody answers on `inventory.check`.
    fn orders_alone() -> RustStream {
        RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
            LapinBroker::new("amqp://localhost:5672").declare_topology(true),
            |b| b.include_router(orders()),
        )
    }

    fn order(id: u64, quantity: u32) -> Order {
        Order {
            id,
            sku: "kettle".to_owned(),
            quantity,
        }
    }

    #[tokio::test]
    async fn an_order_in_stock_is_accepted() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<LapinBroker>()
            .message(&order(1, 2))
            .to("orders")
            .publish()
            .await?;

        tb.broker::<LapinBroker>()
            .subscriber("inventory.check")
            .assert_called_once();
        tb.broker::<LapinBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn an_order_out_of_stock_is_rejected() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;

        tb.broker::<LapinBroker>()
            .message(&order(2, 50))
            .to("orders")
            .publish()
            .await?;

        tb.broker::<LapinBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.shutdown().await?;
        Ok(())
    }

    // --8<-- [start:stand_in]
    #[tokio::test]
    async fn a_stand_in_answers_for_the_inventory_service() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::with(orders_alone(), |stand_ins| {
            stand_ins
                .broker::<LapinBroker>()
                .respond("inventory.check", |request: &CheckStock| Stock {
                    sku: request.sku.clone(),
                    available: request.quantity <= 5,
                });
        })
        .await?;
        let broker = tb.broker::<LapinBroker>();

        broker.message(&order(1, 2)).to("orders").publish().await?;
        broker
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::ack());

        broker.message(&order(2, 8)).to("orders").publish().await?;
        broker
            .subscriber("orders")
            .assert_called(2)
            .settled(HandlerOutcome::drop());
        tb.shutdown().await?;
        Ok(())
    }
    // --8<-- [end:stand_in]

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_order_asks_again_later() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(orders_alone()).await?;

        tb.broker::<LapinBroker>()
            .message(&order(3, 2))
            .to("orders")
            .publish()
            .await?;

        tb.broker::<LapinBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::retry_after(RETRY));
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn an_order_nobody_answers_is_dead_lettered() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(orders_alone()).await?;

        tb.broker::<LapinBroker>()
            .message(&order(4, 2))
            .to("orders")
            .publish()
            .await?;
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
