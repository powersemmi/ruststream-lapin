---
sidebar_position: 1
title: Responders
description: "A responder is a reply handler whose ToRequester transform sends each reply to the address the request named and echoes its correlation id."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Responders

A responder is an ordinary handler with a reply, and the core's [`ToRequester`](api:ruststream::runtime::ToRequester) transform sends each reply to the address the request named.

It mounts on the reply position: `.out_reply(policy).transform(ToRequester)`.
The transform reads the request's `reply-to` and echoes its `correlation-id`.
It names the destination of every reply, so it mounts only over a reply type that declares none.
Over a type with its own `#[outgoing(name = "..")]` the mount does not compile.
The name in the mount site's `reply("..")` is the fallback: a request without `reply-to` is answered there, and the generated AsyncAPI document reports it.
A [`LapinRequest`](./index.md) requester and a requester on another stack both name the reply address this way.
The crate's [`DirectReplyTo`](api:ruststream_lapin::DirectReplyTo) does the same for a request that names an address.

## Example

The inventory service answers every stock check at the address the request named. A request without one is answered at `inventory.check.unrouted`.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/lapin_request_direct_reply_to.rs#responder"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/lapin_request_direct_reply_to.rs#responder"
```

</TabItem>
</Tabs>
