//! The service of `examples/lapin_broker_shutdown.rs` without the macros: the handler is a named
//! type and `main` is written by hand.
//!
//! ```text
//! cargo test --example manual_lapin_broker_shutdown --features testing
//! ```

use std::convert::Infallible;
use std::future::ready;
use std::process::ExitCode;
use std::time::Duration;
use tokio::time::interval;

use ruststream::runtime::PublishError;
use ruststream::runtime::cli::run_main;
use ruststream::schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use ruststream_lapin::AmqpError;
use ruststream_lapin::LapinPublisher;
use ruststream_lapin::prelude::*;

struct Place;

impl Handle<Order> for Place {
    fn handle(
        &self,
        order: &Order,
        _outs: &(),
        _ctx: &mut Context<'_>,
    ) -> impl Future<Output = Result<(), HandlerOutcome>> {
        tracing::info!(order.id, "order placed");
        ready(Ok(()))
    }
}

// --8<-- [start:app]
/// Announces the service every 30 seconds until a publish reports `AmqpError::Closed`, which is
/// what a publisher kept past shutdown answers. A beat that fails otherwise is skipped.
async fn heartbeat(publisher: LapinPublisher) {
    let mut ticks = interval(Duration::from_secs(30));
    loop {
        ticks.tick().await;
        let beat = Heartbeat {
            service: "orders".to_owned(),
        };
        match publisher.message(&beat).publish().await {
            Ok(()) => {}
            Err(PublishError::Publish {
                source: AmqpError::Closed { .. },
                ..
            }) => {
                tracing::info!("heartbeat stopped");
                return;
            }
            Err(err) => tracing::warn!(error = %err, "heartbeat not sent"),
        }
    }
}

fn app() -> impl App<State = ()> {
    RustStream::new(AppInfo::new("orders", "0.1.0")).with_broker(
        LapinBroker::new("amqp://localhost:5672"),
        |b| {
            // The task keeps its publisher past the service's shutdown.
            b.after_startup(Publish::default(), async move |publisher| {
                tokio::spawn(heartbeat(publisher));
                Ok::<_, Infallible>(())
            })
            .include(subscriber("orders", Place).build())
        },
    )
}
// --8<-- [end:app]

// What `#[ruststream::app]` writes: the command line on a multi-threaded Tokio runtime.
fn main() -> ExitCode {
    run_main(app)
}

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Order {
    id: u64,
}

// `#[outgoing(name = "orders")]` by hand: an order names the queue it is published to.
impl OutgoingDestination for Order {
    type Form = FixedName;
    const DESTINATION: &'static str = "orders";
}

impl MessageHeaders for Order {
    type Contract = NoHeaders;
}

#[derive(Debug, PartialEq, Deserialize, Serialize, JsonSchema)]
#[schemars(crate = "ruststream::schemars")]
struct Heartbeat {
    service: String,
}

// `#[outgoing(name = "heartbeats")]` by hand.
impl OutgoingDestination for Heartbeat {
    type Form = FixedName;
    const DESTINATION: &'static str = "heartbeats";
}

impl MessageHeaders for Heartbeat {
    type Contract = NoHeaders;
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::time::Duration;

    use ruststream::runtime::PublishError;
    use ruststream::testing::TestApp;
    use ruststream_lapin::AmqpError;
    use ruststream_lapin::prelude::*;
    use tokio::time::timeout;

    use super::{Heartbeat, app, heartbeat};

    #[tokio::test]
    async fn a_publisher_kept_past_shutdown_reports_closed() -> Result<(), Box<dyn Error>> {
        let mut kept = None;
        let tb = TestApp::with_state(app(), |brokers| {
            kept = Some(
                brokers
                    .broker::<LapinBroker>()
                    .publisher(Publish::default()),
            );
        })
        .await?;
        tb.shutdown().await?;

        let publisher = kept.ok_or("the state builder ran")?;
        let late = publisher
            .message(&Heartbeat {
                service: "orders".to_owned(),
            })
            .publish()
            .await;
        assert!(
            matches!(
                late,
                Err(PublishError::Publish {
                    source: AmqpError::Closed { .. },
                    ..
                })
            ),
            "{late:?}"
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_closed_connection_ends_the_heartbeat() -> Result<(), Box<dyn Error>> {
        let mut kept = None;
        let tb = TestApp::with_state(app(), |brokers| {
            // An exchange name is a short string, so the client refuses every beat sent to
            // this one.
            kept = Some(
                brokers
                    .broker::<LapinBroker>()
                    .publisher(Publish::default().exchange("x".repeat(256))),
            );
        })
        .await?;
        let beats = tokio::spawn(heartbeat(kept.ok_or("the state builder ran")?));

        // Three beats' worth of time, one tick at a time.
        for _ in 0..3 {
            tb.advance(Duration::from_secs(30)).await?;
        }
        assert!(!beats.is_finished(), "a failed beat ended the heartbeat");

        tb.shutdown().await?;
        timeout(Duration::from_secs(60), beats).await??;
        Ok(())
    }
}
