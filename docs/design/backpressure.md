# Backpressure across silos

A message to a full grain on another silo waits on the sender's silo, as it would for a full grain at home: in a queue of the calls grain (teatro-silo `cluster/calls/queues.rs`), which offers `ClusterConfig::offers` of them at a time. Two things are left: the ingress limits what it holds for its peers (item 36 of [backlog.md](../backlog.md)), and a sender may wait for less than the response timeout (item 159). What was decided and rejected is under "Calls and backpressure" in [decisions.md](../decisions.md).

## What bounds a silo's frames from its peers

**A limit must come back with this work, for every link alike.** The owner's rule is that a full ingress refuses, but a silo sets no limit today on the requests it holds between reading them and their receipt: `ClusterConfig::ingress_mailbox` counts them only until the ingress read them. One-way messages are limited by each sender's `ClusterConfig::in_flight` alone, and offers by each sender's `ClusterConfig::offers`. So the ingress has to count what it holds until the receipt, or until it left again if this silo sends it on, in a setting documented by what it costs: first attempts, among them calls whose grain is still activating, offers, outcomes that wait for room, and messages it sends on. At the limit:

- **A call is refused** at once with `Declined::Busy`, an offered one too.
- **A one-way message or an outcome waits unread**, its receipt withheld, as in the overflow of a full mailbox today, and is read once the silo holds fewer. Nothing is given back, so nothing has to be woken elsewhere. One-way messages that wait there keep their `in_flight` places or their turns, which bounds them; outcomes are bounded only by how many `call_into` calls name a grain of this silo as `reply_to`, whichever silo made them.
- **Replies and `Moved` notices** are neither counted nor held up: they must not wait behind requests, so they need a way into the ingress of their own.
- **The link keeps reading** while receipts are withheld, so no limit that stops it from reading may count a frame until its receipt: offers could use it up and keep replies from being read.

Calls that a silo keeps for others, because it sent them on to a full grain, are bounded by no setting of it either, only by what their callers' silos let out. They come from peers of the cluster, which are trusted, and only while those remember a grain where it no longer lives.

Offers of many full grains can use the limit up, and then idle grains of that silo are refused calls as well. That is meant: the silo is full then, and not only a grain of it. The offers of one full grain never do it, as long as the limit is above `ClusterConfig::offers` times the number of sending silos; the messages for it that wait at a silo that sent them on have no such bound, and fill that silo's ingress. Outcomes that wait for one full grain count too, and can use the limit up by themselves. The builder may count outcomes apart instead, so that they do not.

## A shorter wait for room

A sender must also be able to wait for room for less than the response timeout, so that a border can keep one outsider from making the others wait. The message's own deadline does not do it: `Message::TTL` belongs to the message type and also covers its time in the mailbox, and `Client::request`, which the router uses, takes no deadline. Proposed: a limit on the wait for room that a `Client` carries, for local grains too, and a setting in `RouterConfig`, beside `plug_timeout`, that uses it.

## Done when

These hold on tokio and on embassy, each as a conformance scenario unless another place is named. Those that stand in `queues.rs` of teatro-conformance and its `queues/sends.rs` are not repeated:

- a full ingress still refuses a call at once;
- requests from peers that a silo holds stay within the limit of its ingress, for each kind "What bounds a silo's frames from its peers" names, and at the limit calls are refused, one-way messages arrive later and replies still pass;
- a sender's shorter wait for room ends in `Refused` at that time.
