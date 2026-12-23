# Backpressure across silos

A message to a full grain on another silo waits on the sender's silo, as it would for a full grain at home. **For calls this is built**: they wait in a queue of the calls grain (teatro-silo `cluster/calls/queues.rs`), which offers `ClusterConfig::offers` of them at a time. Three things are left: one-way messages join that queue, the ingress limits what it holds for its peers, and a sender may wait for less than the response timeout. What was decided and rejected is under "Calls and backpressure" in [decisions.md](../decisions.md).

## One-way messages

They get the receipt "full" too (`Declined::Full`, `Fate::Full`), join the queue of their grain, and no longer wait unanswered at the grain's silo unless they were offered. Everything said of calls in the rustdoc of `Queues`, `ClusterConfig::offers` and `Header::leave` then holds for them. Outcomes keep today's way: a full grain's silo lets an outcome wait for room, withholds its receipt, and never answers it with "full".

What the build must keep:

- **A one-way message is always held by something a drain of the sender's silo waits for**: its `in_flight` place, the `Hold` of the ingress, or its turn as an offer. One given back frees its place, and an offer takes a turn instead of one. The ingress holds it before its place or turn is freed, and lets go of it only once it has a turn. A drain waits for offers already (`Sounding` in `cluster/calls.rs`), and `Client::settle` has to count a one-way message given back as full among those that returned, as it does for calls.
- **A queue holds up only senders of its grain**, as long as the ingress of the grain's silo is not full.
- **Nothing extra while mailboxes are unbounded** but the look into an empty map.
- **Every message can be told apart.** The queue knows a call that came back, and its turn, by the silo that made it and its id (`CallId`), and one-way messages have no id. They need an identity that a sender's silo gives them, as `Allow`, `Queues` and the frames the ingress keeps all go by it.

A queue has no limit of its own, for calls or for one-way messages. The rustdoc of `ClusterConfig::pending_calls` says why a silo's own calls need none. For one-way messages, a full queue would have to lose those whose senders already heard `Ok`. Only messages already on their way when the queue began, or sent on for other silos, can be given back, which for one-way messages is at most `ClusterConfig::in_flight` per peer, unless that is unbounded. Each ends at its deadline at the latest. Later messages stay with their senders, who have not heard `Ok` yet.

One given up is reported as `Loss::Refused`, or as `Loss::Lost` if its last attempt has an unknown fate. If it is a `call_into`, its continuation also gets an outcome, `Refused` or `NoReply` by the same rule as a call; `abandon` in `cluster/ingress/relay.rs` tells both today.

## What bounds a silo's frames from its peers

**A limit must come back with this work, for every link alike.** The owner's rule is that a full ingress refuses, but a silo sets no limit today on the requests it holds between reading them and their receipt: `ClusterConfig::ingress_mailbox` counts them only until the ingress read them. One-way messages are limited by each sender's `ClusterConfig::in_flight` alone, and offered calls by each sender's `ClusterConfig::offers`. So the ingress has to count what it holds until the receipt, or until it left again if this silo sends it on, in a setting documented by what it costs: first attempts, among them calls whose grain is still activating, offers, outcomes that wait for room, and messages it sends on. At the limit:

- **A call is refused** at once with `Declined::Busy`, an offered one too.
- **A one-way message or an outcome waits unread**, its receipt withheld, as in the overflow of a full mailbox today, and is read once the silo holds fewer. Nothing is given back, so nothing has to be woken elsewhere. One-way messages that wait there keep their `in_flight` places or their turns, which bounds them; outcomes are bounded only by how many `call_into` calls name a grain of this silo as `reply_to`, whichever silo made them.
- **Replies and `Moved` notices** are neither counted nor held up: they must not wait behind requests, so they need a way into the ingress of their own.
- **The link keeps reading** while receipts are withheld, so no limit that stops it from reading may count a frame until its receipt: offers could use it up and keep replies from being read.

Calls that a silo keeps for others, because it sent them on to a full grain, are bounded by no setting of it either, only by what their callers' silos let out. They come from peers of the cluster, which are trusted, and only while those remember a grain where it no longer lives.

Offers of many full grains can use the limit up, and then idle grains of that silo are refused calls as well. That is meant: the silo is full then, and not only a grain of it. The offers of one full grain never do it, as long as the limit is above `ClusterConfig::offers` times the number of sending silos; the messages for it that wait at a silo that sent them on have no such bound, and fill that silo's ingress. Outcomes that wait for one full grain count too, and can use the limit up by themselves. The builder may count outcomes apart instead, so that they do not.

## A shorter wait for room

A sender must also be able to wait for room for less than the response timeout, so that a border can keep one outsider from making the others wait. The message's own deadline does not do it: `Message::TTL` belongs to the message type and also covers its time in the mailbox, and `Client::request`, which the router uses, takes no deadline. Proposed: a limit on the wait for room that a `Client` carries, for local grains too, and a setting in `RouterConfig`, beside `plug_timeout`, that uses it.

## Done when

These hold on tokio and on embassy, each as a conformance scenario unless another place is named. Those for calls that stand in `queues.rs` of teatro-conformance are not repeated:

- one-way messages to an idle grain are not held up by a full one on the same peer, whose ingress is not full;
- one-way senders wait once the queue exists, and nothing given back is lost;
- waiting one-way messages follow a grain that moved, was drained or was fenced;
- a drain of the sender's silo waits for a one-way message given back and for one that is offered, and reports `Drained::cut_short` when its window passes first;
- an outcome to a full grain waits there and arrives;
- a `call_into` given up in the queue gives its continuation an outcome, and the silo hears of it;
- a full ingress still refuses a call at once;
- requests from peers that a silo holds stay within the limit of its ingress, for each kind "What bounds a silo's frames from its peers" names, and at the limit calls are refused, one-way messages arrive later and replies still pass;
- a sender's shorter wait for room ends in `Refused` at that time.
