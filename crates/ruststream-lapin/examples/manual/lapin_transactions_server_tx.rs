//! The service of `examples/lapin_transactions_server_tx.rs` written without `#[subscriber]`:
//! the body implements `Handle` over a slot whose publisher is transactional.
//!
//! ```text
//! cargo test --example manual_lapin_transactions_server_tx --features testing
//! cargo run --example manual_lapin_transactions_server_tx -- run
//! ```

use std::process::ExitCode;

use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use ruststream_lapin::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "transfers")]
struct Transfer {
    from: u64,
    to: u64,
    cents: i64,
}

#[derive(Debug, PartialEq, Deserialize, Serialize, Outgoing, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
#[outgoing(name = "ledger.entries")]
struct Entry {
    account: u64,
    cents: i64,
}

/// An account that takes no entries.
const FROZEN: u64 = 13;

// --8<-- [start:ledger]
/// The debit and the credit of a transfer are published in one server transaction. A frozen
/// account rolls it back, and the debit already sent is discarded on the broker.
struct Book;

impl<Egress> Handle<Transfer, (), Outs<(Egress,)>> for Book
where
    Egress: OutEntry<DefaultSlot, Wire: TransactionalPublisher>,
{
    async fn handle(
        &self,
        transfer: &Transfer,
        outs: &Outs<(Egress,)>,
        _ctx: &mut Context<'_>,
    ) -> Result<(), HandlerOutcome> {
        let scope = outs
            .get(DefaultSlot)
            .begin()
            .await
            .map_err(|_| HandlerOutcome::retry())?;
        let legs = [
            (transfer.from, -transfer.cents),
            (transfer.to, transfer.cents),
        ];
        for (account, cents) in legs {
            if account == FROZEN {
                tracing::warn!(account, "frozen account, transfer rolled back");
                scope.abort().await.map_err(|_| HandlerOutcome::retry())?;
                return Err(HandlerOutcome::drop());
            }
            if scope
                .message(&Entry { account, cents })
                .publish()
                .await
                .is_err()
            {
                // The transaction stays open on the publisher until it is settled.
                let _ = scope.abort().await;
                return Err(HandlerOutcome::retry());
            }
        }
        scope.commit().await.map_err(|_| HandlerOutcome::retry())
    }
}

fn app() -> impl App {
    RustStream::new(AppInfo::new("ledger", "0.1.0")).with_broker(
        LapinBroker::new("amqp://localhost:5672"),
        |b| {
            b.include(subscriber(RabbitQueue::new("transfers"), Book).build())
                .out(DefaultSlot, ServerTxPublish::default())
        },
    )
}
// --8<-- [end:ledger]

fn main() -> ExitCode {
    run_main(app)
}

#[cfg(test)]
#[path = "../../tests/refuse/mod.rs"]
mod refuse;

#[cfg(test)]
mod tests {
    use std::error::Error;

    use ruststream::testing::TestApp;
    use ruststream_lapin::prelude::*;

    use super::refuse::Refuse;
    use super::{Book, Entry, Transfer, app};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn both_legs_are_published_at_commit() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let transfer = Transfer {
            from: 1,
            to: 2,
            cents: 500,
        };
        tb.broker::<LapinBroker>()
            .message(&transfer)
            .publish()
            .await?;

        let entries = tb
            .broker::<LapinBroker>()
            .published::<Entry>("ledger.entries")
            .assert_called(2)
            .decoded();
        assert_eq!(
            entries,
            [
                Entry {
                    account: 1,
                    cents: -500
                },
                Entry {
                    account: 2,
                    cents: 500
                },
            ]
        );
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rolled_back_transfer_publishes_no_leg() -> Result<(), Box<dyn Error>> {
        let tb = TestApp::start(app()).await?;
        let transfer = Transfer {
            from: 1,
            to: 13,
            cents: 500,
        };
        tb.broker::<LapinBroker>()
            .message(&transfer)
            .publish()
            .await?;

        tb.broker::<LapinBroker>()
            .published::<Entry>("ledger.entries")
            .assert_not_called();
        tb.broker::<LapinBroker>()
            .subscriber("transfers")
            .assert_called_once()
            .settled(HandlerOutcome::drop());
        tb.shutdown().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_leg_rolls_back_and_the_redelivery_is_booked() -> Result<(), Box<dyn Error>> {
        let app = RustStream::new(AppInfo::new("ledger", "0.1.0")).with_broker(
            LapinBroker::new("amqp://localhost:5672"),
            |b| {
                b.include(subscriber(RabbitQueue::new("transfers"), Book).build())
                    .out(DefaultSlot, ServerTxPublish::default())
                    .codec(Refuse::publish_number(2))
            },
        );
        let tb = TestApp::start(app).await?;
        let transfer = Transfer {
            from: 1,
            to: 2,
            cents: 500,
        };
        tb.broker::<LapinBroker>()
            .message(&transfer)
            .publish()
            .await?;
        tb.settle().await?;

        tb.broker::<LapinBroker>()
            .subscriber("transfers")
            .assert_called(2)
            .settled(HandlerOutcome::ack());
        tb.broker::<LapinBroker>()
            .published::<Entry>("ledger.entries")
            .assert_called(2);
        tb.shutdown().await?;
        Ok(())
    }
}
