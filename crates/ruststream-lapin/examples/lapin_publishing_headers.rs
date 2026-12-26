//! Headers on an AMQP publish: the four identity headers ride their native properties, and every
//! other header lands in the message's header table.
//!
//! ```text
//! cargo test --example lapin_publishing_headers --features testing
//! cargo run --example lapin_publishing_headers -- run
//! ```

use std::error::Error;
use std::iter::successors;

use ruststream_lapin::AmqpError;
use ruststream_lapin::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "orders")]
struct Order {
    id: u64,
    reference: String,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing)]
#[outgoing(name = "invoices")]
struct Invoice {
    order_id: u64,
}

// --8<-- [start:headers]
/// The invoice carries the order's reference as its `message-id` property and the tenant in the
/// header table.
#[subscriber(RabbitQueue::new("orders"))]
async fn issue_invoice(order: &Order, Out(invoices): Out<impl Publisher>) -> HandlerOutcome {
    let mut headers = HeaderMap::new();
    headers.insert("message-id", order.reference.clone());
    headers.insert("tenant", "acme");
    let invoice = Invoice { order_id: order.id };
    match invoices
        .message(&invoice)
        .with_headers(headers)
        .publish()
        .await
    {
        Ok(()) => HandlerOutcome::ack(),
        // A reference longer than a short string is refused, and a retry will not shorten it.
        Err(err) if cannot_be_sent(&err) => {
            tracing::error!(order.id, %err, "invoice refused");
            HandlerOutcome::drop()
        }
        // Anything else may pass, so the order comes back.
        Err(err) => {
            tracing::warn!(order.id, %err, "invoice not sent");
            HandlerOutcome::retry()
        }
    }
}

/// Whether the publish failed because the message itself cannot be sent. The error of a slot's
/// publish keeps the AMQP one as its source, whatever the app runs on the publish path.
fn cannot_be_sent(err: &(dyn Error + 'static)) -> bool {
    successors(Some(err), |&err| err.source())
        .any(|err| matches!(err.downcast_ref(), Some(AmqpError::InvalidOptions(_))))
}

/// The billing side reads both where it reads every header.
#[subscriber(RabbitQueue::new("invoices"))]
async fn bill(invoice: &Invoice, ctx: &mut Context<'_>) -> HandlerOutcome {
    let reference = ctx.headers().get_str("message-id").unwrap_or_default();
    let tenant = ctx.headers().get_str("tenant").unwrap_or_default();
    tracing::info!(invoice.order_id, reference, tenant, "invoice billed");
    HandlerOutcome::ack()
}

#[ruststream::app]
fn app() -> impl App {
    RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
        LapinBroker::new("amqp://localhost:5672"),
        |b| {
            b.include(issue_invoice)
                .out(DefaultSlot, Publish::default())
                .include(bill)
        },
    )
}
// --8<-- [end:headers]

#[cfg(test)]
#[path = "../tests/refuse/mod.rs"]
mod refuse;

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::{Outcome, TestApp};
    use ruststream_lapin::prelude::*;

    use super::refuse::Refuse;
    use super::{Invoice, Order, app, bill, issue_invoice};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn both_headers_reach_the_consumer() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let order = Order {
            id: 7,
            reference: "ord-7".into(),
        };
        tb.broker::<LapinBroker>().message(&order).publish().await?;

        tb.broker::<LapinBroker>()
            .published::<Invoice>("invoices")
            .assert_called_once()
            .with(&Invoice { order_id: 7 })
            .with_header("message-id", "ord-7")
            .with_header("tenant", "acme");
        tb.broker::<LapinBroker>()
            .subscriber("invoices")
            .assert_called_once()
            .settled(HandlerOutcome::ack());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_property_longer_than_a_short_string_is_refused() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let order = Order {
            id: 8,
            reference: "r".repeat(300),
        };
        tb.broker::<LapinBroker>().message(&order).publish().await?;

        tb.broker::<LapinBroker>()
            .subscriber("orders")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.broker::<LapinBroker>()
            .subscriber("invoices")
            .assert_not_called();
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_invoice_that_did_not_leave_is_tried_again() -> Result<(), Box<dyn Error>> {
        let app = RustStream::new(AppInfo::new("billing", "0.1.0")).with_broker(
            LapinBroker::new("amqp://localhost:5672"),
            |b| {
                b.include(issue_invoice)
                    .out(DefaultSlot, Publish::default())
                    .codec(Refuse::publish_number(1))
                    .include(bill)
            },
        );
        let tb = TestApp::start(app).await?;
        let order = Order {
            id: 9,
            reference: "ord-9".into(),
        };
        tb.broker::<LapinBroker>().message(&order).publish().await?;
        tb.settle().await?;

        assert_eq!(
            tb.broker::<LapinBroker>().subscriber("orders").outcomes(),
            [Outcome::Nack, Outcome::Ack],
        );
        tb.broker::<LapinBroker>()
            .published::<Invoice>("invoices")
            .assert_called_once()
            .with(&Invoice { order_id: 9 });
        tb.shutdown().await?;
        Ok(())
    }
}
