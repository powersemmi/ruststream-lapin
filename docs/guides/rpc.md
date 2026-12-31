---
sidebar_position: 7
description: "Call another service over RabbitMQ and wait for its answer: a typed request over direct reply-to, a responder that replies to it, and a timeout."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Request and reply

This guide makes one service call another over RabbitMQ and wait for the answer.

The orders service asks the inventory service whether an item is in stock before it accepts an order.
The call goes over RabbitMQ's [direct reply-to](https://www.rabbitmq.com/docs/direct-reply-to): no reply queue to declare, and no table of pending calls to keep by hand.

## The responder

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/rpc.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/rpc.rs#responder"
```

</TabItem>
</Tabs>

The inventory service answers with an ordinary handler that returns its reply.
[`ToRequester`](../components/request/direct-reply-to.md) on the reply publisher sends each reply to the address the request named in its `reply-to` property, and copies the request's `correlation-id` onto it.
`Stock` names no destination, because each reply goes where its request asked.
The name in `reply("inventory.check.unanswered")` is where a request without a `reply-to` is answered, and what the service's AsyncAPI document reports.

The routes are a [`Router`](api:ruststream::runtime::Router), so the inventory service mounts them in its own app with the `include_router(inventory())` step of its mount chain.
The example runs both services in one process and mounts both routers.

## The requester

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust title="src/main.rs" reference="examples/guide/rpc.rs#requester"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust title="src/main.rs" reference="examples/manual/guide/rpc.rs#requester"
```

</TabItem>
</Tabs>

`place_order` bounds its slot `Out<impl Requester>`, and the mount site pairs it with the [`Request`](../components/request/index.md) policy, [`LapinRequest`](api:ruststream_lapin::LapinRequest), with `RPC_TIMEOUT` as the time of every request.
`CheckStock` names the routing key and the response in `#[outgoing(name = "inventory.check", response = Stock)]`, so the handler sends it with `.message(&ask).request().response()`.
The request goes to the default exchange with that routing key, so it reaches the queue of that name.
It carries `reply-to` set to RabbitMQ's `amq.rabbitmq.reply-to` and a fresh `correlation-id`, and the reply with the same id resolves it.

A request waits `RPC_TIMEOUT` for its response, and without that setting 10 seconds; the time covers the sending.
When nobody answers in time, `place_order` asks for the order again in 30 seconds with `retry_after`, instead of guessing the stock.
The order waits those seconds in the queue's waiting queue, `orders.retry`, which [`delay`](../components/settlement/delay.md) gives it.
After ten waits it is dead-lettered to `orders.dead`.
An item out of stock is a business answer, so the order is dropped, to `orders.dead` as well.
`bury` reads what the service gave up on.

The policy takes the settings of a publish: [`exchange`](api:ruststream_lapin::LapinRequest::exchange), `priority` and `expiration`.
A request is transient by default: nobody waits for it after the timeout, so it gains nothing from surviving a restart.
[`persistent(true)`](api:ruststream_lapin::LapinRequest::persistent) makes it persistent.

## Delivery guarantees

Direct reply-to is at-most-once.
The reply address lives in the requester's channel on one RabbitMQ node, and nothing is queued durably.
A request waiting when that channel closes ends at once with its error.
At shutdown the error says the connection is closed.
When the server closes the channel, the error carries the reason the server gave.
The request itself is an ordinary message in an ordinary queue: when the inventory service is down, it waits in `inventory.check` and may be answered after the caller has given up.
So the inventory call is safe to repeat: answering it twice changes nothing.

The requester reads its replies on a channel of its own, opened by its first request.

## Another stack on the other side

Both sides speak plain AMQP 0.9.1.
A responder written with another client consumes the request queue, publishes its reply to the default exchange with the routing key from `reply-to`, and copies the `correlation-id`.
A RustStream responder with `ToRequester` answers a requester written with another client the same way.

## Testing

An in-process RabbitMQ belongs to the app that connected it, so whatever answers a request in a test runs inside that app.
The example's app mounts both routers.
The first two tests start it and check that an order in stock is accepted and one out of stock is dropped.

The third test runs the orders service without the inventory service, with [a stand-in](testing.md#stand-ins) answering in its place.
The other two tests mount the orders router with nothing beside it, on a paused clock: nobody answers, the request times out, and the order asks again later.
The last one advances the clock through every wait and finds the order in `orders.dead`.
The in-process RabbitMQ gives every request its own reply address and correlates the reply, as the server does.
[Testing a RabbitMQ service](testing.md) covers the harness.
