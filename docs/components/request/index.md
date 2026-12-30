---
title: LapinRequest
description: "LapinRequest, Request in the prelude, gives a handler a requester over direct reply-to that sends typed requests and reads the correlated response."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# LapinRequest

[`LapinRequest`](api:ruststream_lapin::LapinRequest), `Request` in the prelude, gives a handler a requester over RabbitMQ direct reply-to.

The handler bounds its slot `Out<impl Requester>` and sends a typed request with `.message(&value).request().response()`.
The request type names its routing key and its response in `#[outgoing(name = "..", response = ..)]`, and the codec encodes the one and decodes the other.
At startup the runtime pairs the policy into a [`LapinRequester`](api:ruststream_lapin::LapinRequester).
Each request goes out with `reply-to` set to the `amq.rabbitmq.reply-to` pseudo-queue and a generated `correlation-id`.
The reply that carries that id resolves the request, and a reply with an id nobody waits for is dropped.
One task per requester reads the replies, started by its first request on the runtime the broker connected on.

The policy takes [`exchange`](api:ruststream_lapin::LapinRequest::exchange), [`priority`](api:ruststream_lapin::LapinRequest::priority) and [`expiration`](api:ruststream_lapin::LapinRequest::expiration) like a publish policy.
Requests are transient by default, and [`persistent(true)`](api:ruststream_lapin::LapinRequest::persistent) makes them persistent.

## How a request ends

A request waits 10 seconds for its response unless the policy's [`timeout`](api:ruststream_lapin::LapinRequest::timeout) or the `.timeout(..)` step of the call says otherwise, and the time covers the sending.
A request that runs out of time after it is sent ends with [`RequestError::TimedOut`](api:ruststream::runtime::RequestError), and the log names its exchange and routing key.
One whose time runs out before it is sent ends with `RequestError::NotSent`, which carries [`AmqpError::RequestTimeout`](api:ruststream_lapin::AmqpError::RequestTimeout).

A request ends at once with [`AmqpError::Closed`](api:ruststream_lapin::AmqpError::Closed) when the broker is shut down.
It ends at once with [`AmqpError::Request`](api:ruststream_lapin::AmqpError::Request), which carries what the server said, when the server closes the reply channel.
With [automatic recovery](../broker/connection.md#automatic-recovery), a request that waits during a reconnect gets no answer and times out.

Direct reply-to is at-most-once: the reply state lives on the requester's channel on one node, and nothing is queued durably.
The responder is any service that answers at the received `reply-to` with the same `correlation-id`, as [a RustStream responder](./direct-reply-to.md) does.

## `mandatory`

[`mandatory()`](api:ruststream_lapin::LapinRequest::mandatory) ends a request that no queue took at once, with [`AmqpError::Unroutable`](api:ruststream_lapin::AmqpError::Unroutable), instead of letting it wait out its time.
It is off by default.
With it every request costs more: it carries the AMQP `mandatory` flag, and the requester's channel is in confirm mode.
An `x-delayed-message` exchange returns a message it delivers later, so it does not go together with this setting.
The broker's error is a link of the `source` chain of the request's error, so a handler tells an unroutable request from another failure, as the [example of `mandatory()`](api:ruststream_lapin::LapinRequest::mandatory) does.

In process, a queue the service does not declare or open counts as missing.
A test of a service with `mandatory()` puts a responder in the test's app in place of the foreign service.

## Example

An order asks the inventory service whether its item is in stock. An order in stock is accepted and one out of stock is dropped.
An unanswered order waits 30 seconds and asks again, ten times at most.
A dropped order goes to `orders.dead`.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/lapin_request_request.rs#request"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/lapin_request_request.rs#request"
```

</TabItem>
</Tabs>

The app mounts the requester's policy, with a two-second timeout, on the handler's slot. The inventory service runs in the same app here.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/lapin_request_request.rs#app"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/lapin_request_request.rs#app"
```

</TabItem>
</Tabs>
