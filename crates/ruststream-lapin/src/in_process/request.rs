//! Request/reply on the in-process transport: the direct reply-to convention over a private reply
//! address per request.

use std::sync::Arc;

use ruststream::{HeaderMap, OutgoingMessage};
use tracing::debug;

use super::bus::{Bus, ConsumerId, DeliveryReceiver};
use super::deliveries::Settlement;
use crate::error::AmqpError;
use crate::message::LapinMessage;
use crate::publish_step::LapinPublishOptions;
use crate::replies::REPLY_TO;

/// The private reply address of one in-flight request.
///
/// `RabbitMQ` rewrites the direct reply-to pseudo-queue per request, so a responder sees an
/// address of its own for every question it is asked; the transport does the same, with a consumer
/// that lives exactly as long as the request waiting on it.
pub(crate) struct Inbox {
    bus: Arc<Bus>,
    id: ConsumerId,
    address: String,
    correlation_id: String,
    replies: DeliveryReceiver,
    /// How a `mandatory` request no subscription took ends.
    refused: Option<AmqpError>,
}

impl Inbox {
    fn open(bus: &Arc<Bus>) -> Self {
        let seq = bus.next_inbox();
        let address = format!("{REPLY_TO}.{seq}");
        let (id, replies) = bus.consume(address.clone());
        Self {
            bus: Arc::clone(bus),
            id,
            address,
            correlation_id: format!("rs-{seq}"),
            replies,
            refused: None,
        }
    }

    /// Balances the harness's count for a delivery this request does not hand back.
    fn discard(&self) {
        if let Some(coordinator) = self.bus.coordinator() {
            coordinator.consumed();
        }
    }
}

impl Drop for Inbox {
    fn drop(&mut self) {
        self.bus.cancel(self.id);
        // A reply that arrived while the request was giving up was counted in on its way here;
        // draining it keeps the harness's in-flight count balanced.
        while self.replies.try_recv().is_ok() {
            self.discard();
        }
    }
}

impl Inbox {
    /// Sends `msg` with a private reply address and a correlation id. The request is with its
    /// subscriber once this returns.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Closed`] once the connection has shut down, and what
    /// [`Bus::publish`] refuses.
    pub(crate) fn send(
        bus: &Arc<Bus>,
        exchange: &str,
        msg: &OutgoingMessage<'_>,
        settings: &LapinPublishOptions,
        mandatory: bool,
    ) -> Result<Self, AmqpError> {
        bus.ensure_live(msg.name())?;
        let mut inbox = Self::open(bus);
        let mut headers: HeaderMap = msg.headers().clone();
        headers.insert("reply-to", inbox.address.clone());
        headers.insert("correlation-id", inbox.correlation_id.clone());
        let routed = bus.route(exchange, msg.name(), msg.payload(), &headers, settings)?;
        if mandatory && !routed {
            inbox.refused = Some(AmqpError::Unroutable {
                exchange: exchange.to_owned(),
                routing_key: msg.name().to_owned(),
            });
        }
        Ok(inbox)
    }

    /// Waits for the reply that carries the request's correlation id back.
    ///
    /// # Errors
    ///
    /// Returns [`AmqpError::Closed`] when the connection shuts down under the request, and
    /// [`AmqpError::Unroutable`] for a `mandatory` request no subscription took.
    pub(crate) async fn answer(&mut self) -> Result<LapinMessage, AmqpError> {
        if let Some(refused) = self.refused.take() {
            return Err(refused);
        }
        let mut tag = 1;
        loop {
            let Some(delivery) = self.replies.recv().await else {
                // The transport dropped the consumer: the connection shut down under the request.
                return Err(AmqpError::closed(&self.address));
            };
            if delivery.headers.correlation_id() == Some(self.correlation_id.as_str()) {
                let settlement = Settlement::of_reply(&self.bus, self.address.clone());
                return Ok(LapinMessage::in_process(delivery, tag, settlement));
            }
            tag += 1;
            // The live requester multiplexes one reply consumer across its requests, and a
            // delivery that does not correlate is not this request's answer there either.
            debug!(
                target: "ruststream_lapin",
                address = self.address,
                "dropping a reply that does not correlate with the pending request"
            );
            self.discard();
        }
    }
}
