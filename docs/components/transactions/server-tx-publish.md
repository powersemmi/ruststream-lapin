---
sidebar_position: 2
title: ServerTxPublish
description: "ServerTxPublish uses AMQP channel transactions: the server holds the publishes until the commit, paid for with a synchronous round trip."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# ServerTxPublish

[`ServerTxPublish`](api:ruststream_lapin::ServerTxPublish) is the publish policy backed by AMQP channel transactions: `tx.select`, `tx.commit` and `tx.rollback`.

[`LapinPublish::server_tx`](api:ruststream_lapin::LapinPublish::server_tx) reaches it with the same settings.
It pairs into a [`ServerTxPublisher`](api:ruststream_lapin::ServerTxPublisher) on a channel of its own.
Between `begin` and `commit` the messages wait on the broker inside the channel transaction, and the commit publishes them.
`abort` rolls them back on the server.
RabbitMQ does not make a commit [atomic](https://www.rabbitmq.com/docs/semantics): one that fails half way may have published a part of the messages.
RabbitMQ 4.3.6 and later refuse more than `channel_tx_message_max` uncommitted publishes in a transaction, 10000 by default, and close the channel.
Each commit is a synchronous round trip, which makes the policy slower than [`ConfirmsPublish`](./confirms-publish.md).
Outside a transaction a publish behaves like a [fire-and-forget](../publishing/index.md) one.

A commit or an abort ends the transaction whether it succeeds or fails, and the next `begin` works again.
When the reply to a commit is lost, the error says that the outcome is unknown: all, a part or none of the messages may have been published.
Have the input redelivered then, and expect duplicates.
A failed publish leaves the transaction open, so abort it before the handler returns.

The transaction is the channel's state, so the policy offers only the borrowed kind of the [transaction scope](./index.md).

Server transactions require `auto_recover(false)`, which is the default.
Lapin cannot restore a transaction's state after a disconnect, so pairing this policy with `auto_recover(true)` fails with `AmqpError::InvalidOptions` before it is used.
Direct publish, begin, commit and abort calls also reject that combination.
Use [publisher confirms](./confirms-publish.md) when enabling [connection recovery](../broker/connection.md#automatic-recovery).

## Example

The debit and the credit of a transfer are published in one server transaction. A frozen account rolls it back, and the debit already sent is discarded on the broker.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/lapin_transactions_server_tx.rs#ledger"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/lapin_transactions_server_tx.rs#ledger"
```

</TabItem>
</Tabs>
