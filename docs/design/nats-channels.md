# Channels over core NATS, and a work queue for pools

Items 188 and 189 of [backlog.md](../backlog.md), designed together because both decide how a message reaches a grain. Neither is built. This names symbols and gives files as they are today. Both rely on how pools are reached today: with each silo's `Sharing` in its advertisement, a lookup answers `Located::Among` with the silos that pool a key, and the sender's silo draws one for each message.

**Recommendation.** Two parts, to be judged apart:

1. **Do not build subjects per grain (188) now.** They save a directory lookup that a silo makes once per grain and `location_ttl`, and nothing else. In return they lose more messages when a silo hangs, cost a subscription per active grain and weaken what NATS permissions guarantee. The design is below, ready to build if measured lookups turn out to matter.
2. **A JetStream work queue is the only native that gives pools something new**: load that spreads by itself, and messages that outlive their silos. It may run a message twice, so a user must ask for it by name. Build it when someone needs it.

## What a message costs today

A request to a grain elsewhere goes to the silo that the activator remembers (`Slot::Elsewhere`), in one NATS request that the peer answers with a receipt. The directory is asked only when the silo remembers nothing, when `location_ttl` (30 s by default) passed, or when a message found the silo gone, full or silent.

|                                    | `NatsLink` with a remembered location                   | A subject per grain                            |
| ---------------------------------- | ------------------------------------------------------- | ---------------------------------------------- |
| Message to a known grain           | one round trip                                          | one round trip, as the receipt stays           |
| First message to an active grain   | a lookup, then the round trip                           | one round trip                                 |
| First message to an inactive grain | a lookup, then the round trip                           | a round trip that finds nobody, then the same  |
| After a move                       | "gone", or handed on, then a lookup                     | one round trip, once the new holder subscribed |
| Holder hangs                       | in doubt until the lease ends, then one more per sender | in doubt until NATS drops the connection       |
| Subscriptions                      | one per silo                                            | one per active grain                           |

So a hot grain gains nothing. A grain that many silos call rarely gains one lookup per call.

## 1. A subject per grain, if it is ever built

### Where it plugs in

`Route::channel` is the wrong place. It is for messages that are stored and then sent, one-way only, whereas this replaces a lookup, for calls as well. It belongs where the activator would ask the directory.

- **A capability**, `SubjectsApi<B, P>` in teatro-system: a pinned system grain with key `()`, as links are. `Listen` and `Cease` name an interface and an encoded key and are answered once they took effect. `Address` carries a frame with no peer named, and reports its `Fate` and the silo that answered, as a link settles a frame.
- **The user** hosts `NatsSubjects` of teatro-nats and writes `over subjects: OrderApi => orders` in `routes!`. `Route::subjects` is `None` by default. A silo that does not route the interface so finds and is found through the directory, so silos can be changed one after the other.
- **Sending.** An activator that remembers no location answers `Resolved::Subject`. If nobody listens the engine asks again with `fresh`, and goes on as it does today: lookup, claim, link. Of the reasons to go back to the directory, only "nobody listens" and "the frame was refused before it left" allow the message to be sent again.
- **Receiving.** The frame goes to `Client::receive` like one from a link. The activator still decides whether it may run, so **a subscription is only a hint and never a right**.
- **Subject:** `teatro.grain.{interface}.{key in hex}.{from}.{from-incarnation}`. The holder subscribes with `*` for the last two, in the queue group `holder`. The group is needed for single grains too: without it two silos subscribed at once would both get every message.

**The directory keeps everything it has**: leases, claims, advertisements, placement of a grain that is not active, and the way back when nobody listens. Nothing in NATS keeps two silos from subscribing. **`NatsLink` stays too**, as replies, outcomes and `Moved` go to a silo and not to a grain.

### Step by step

In doubt means: no receipt came, the message may have run, it is never sent again, and its sender hears `Loss::Lost`, or `NoReply` for a call. No step runs a message twice, because each is sent again only if it certainly did not run, and only the holder of the claim runs it.

| Step                                               | What happens to the subscription                                                                                         | Messages meanwhile                                                                                                                                                                                                                            |
| -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Claim**                                          | The directory grants the claim, then the silo subscribes and flushes. Never before the grant.                            | Nobody listens yet, so they go through the directory, which names the holder. None lost.                                                                                                                                                      |
| **Interest spreads** in a cluster of NATS servers  | Other servers learn of it a little later.                                                                                | Their senders hear that nobody listens, a false "gone". They go through the directory. None lost.                                                                                                                                             |
| **Move or idle end**                               | Unsubscribe, flush, read what the client still buffers, then save, then release.                                         | Those read are handed on as today. **One that another server had already sent on while the unsubscribe travelled finds no subscription and is dropped: in doubt.** `NatsLink` has no such gap, as its subscription lasts as long as the silo. |
| **Drain**                                          | The same for each grain. Pools and stateless grains unsubscribe when the silo starts to decline their messages.          | As for a move, once per grain.                                                                                                                                                                                                                |
| **Fence, NATS reachable**                          | Unsubscribe at once.                                                                                                     | Frames that still arrive get the `Fenced` receipt, and are sent again once the claims lapsed. None lost; a sender whose deadline passes first hears that the fence held it back.                                                              |
| **Fence, NATS out of reach, or a silo that hangs** | The server keeps the old subscription until it finds the connection dead. The new holder joins the same group meanwhile. | **About half the messages go to the dead silo: in doubt.** See below.                                                                                                                                                                         |
| **Crash that closes the socket**                   | Gone with the connection.                                                                                                | The directory names the dead silo until its lease ends, and senders try again until their deadline, as today.                                                                                                                                 |
| **Reconnect**                                      | The client subscribes again by itself.                                                                                   | Until then nobody listens, and the link finds nobody either, as today.                                                                                                                                                                        |

**The hang is the reason against.** By [default](https://docs.nats.io/reference/config/) the server pings every 2 minutes and allows 2 pings without an answer before it closes the connection, so a dead subscription can last for several minutes. Today a message in doubt makes its sender forget the silo and ask the directory, which names the new holder as soon as the lease ended. So the trouble ends with the lease, but for one more message of each sender that still remembers the silo. A subject cannot be forgotten, so the sender would have to go past it: after a message in doubt it uses the directory for that grain for `location_ttl`. Even then each sender risks another message per grain each time that passes, until the server notices. A shorter `ping_interval` helps, but it is a setting of the operator's server.

### Receipts, room, deadlines, size

- **Receipts** are those of `NatsLink`, with the name of the silo that answered.
- **Full.** The silo that answered becomes the remembered location, and the message waits its turn in the calls grain, as today. So a full grain is offered messages over the link.
- **Places.** `in_flight` counts per peer, and here the peer is unknown until it answers. All messages to the subjects of one interface count together as if for one peer. This is stricter than today, but needs no new queue. The receiving silo still limits all peers by `ingress_requests`.
- **Deadlines** as for the link: the request waits for the time to live, or the response timeout, plus `LinkConfig::timeout`. A turn to the directory uses the same deadline.
- **Large frames** are refused before they leave, as for the link, since [`max_payload`](https://docs.nats.io/reference/config/) holds for both.
- **Calls and one-way messages** go the same way. The reply of a call comes over the link, to the silo that made it.

### 100,000 active grains

NATS has no limit by default ([`max_subscriptions`](https://docs.nats.io/reference/config/)), but an operator may set one per account or server, and a client over it is [disconnected](https://docs.nats.io/reference/config/accounts/limits/max_subscriptions). That would cut off the whole silo, not one grain. So `NatsSubjects` needs a limit of its own; grains beyond it are found through the directory.

These are estimates, not measured:

- **In the silo about 0.6 GB.** async-nats gives each subscription a tokio channel, and tokio allocates the first block of 32 messages, some 6 KB, when it is made. One wildcard for all grains would avoid that, but would also draw messages for grains that live elsewhere.
- **In every NATS server of the cluster** an entry in memory for each, as servers tell each other of interest ([`RS+`](https://docs.nats.io/reference/protocols/route)).
- **At a reconnect** some 10 to 15 MB of subscriptions sent again, and until the last arrived its grain has no listener.
- **For each activation and each end** a round trip to NATS and a message between all servers.
- **Length:** a key of 256 bytes makes 512 characters of subject. That fits the 4 KB of a protocol line, but NATS [advises](https://docs.nats.io/concepts/subjects) fewer than 256.

### What permissions still guarantee

Today, with a NATS user per silo, none can send in another's name or read another's frames (`LinkConfig::name`).

- **The sender stays tied.** Its name is in the subject, so a silo may be allowed to publish only on `teatro.grain.*.*.{name}.*`. Receivers trust that name as they do now.
- **The receiver is not.** A silo that may host an interface must be allowed to subscribe to all its grains, as nobody knows beforehand which it will hold. So it can take messages for grains it never claimed and answer that they arrived. NATS cannot tie a subscription to a claim. A [permission for a queue group](https://docs.nats.io/learn/security/authorization) at least stops it from reading along unnoticed, and permissions can keep silos from interfaces they never host.

Silos of a cluster trust each other by [decision](../decisions.md), so this breaks no rule. It still gives up something that operators can have today.

## 2. A work queue on JetStream for pools

For one-way messages only. Calls go to the pool directly, as they do today.

- **How it plugs in.** A capability `QueueApi<B>` in teatro-system, a pinned system grain, and `queued jobs: ResizeApi => pool` in `routes!`. The persistent channel cannot serve: it hands a line to one grain in order and needs its `Settled`, which a pool does not keep.
- **Sending.** The message is encoded and published, and the sender hears `Ok` once the stream stored it. A publish without an answer is tried again with the same `Nats-Msg-Id`, which the stream [recognises for two minutes](https://docs.nats.io/learn/jetstream/publishing); after that it is `Lost`, as it may be stored. No pool needs to run at that time.
- **Running.** One stream with [work-queue retention](https://docs.nats.io/learn/jetstream/retention-policies) and one durable pull consumer per pool. Each silo asks for as many messages as it has idle members, so [a busy silo gets none](https://docs.nats.io/learn/jetstream/worker-pool). It confirms after the turn, and says "in progress" during a long one.
- **What runs twice.** A message whose silo died, was cut off, or whose confirmation was lost comes again after [30 seconds by default](https://docs.nats.io/learn/jetstream/delivery-and-acknowledgment). The rustdoc of the route says that a turn may repeat, and each repeat is traced. A pool must bear it, as nothing in the engine can filter it out.
- **What gives up.** A message that ends its silo each time must not go round for ever. The silo reads the count of deliveries, and past a limit the user sets it ends the message and reports `Loss::Lost`. One whose time to live ran out is ended and reported as expired.
- **Full.** The stream has a limit and refuses new messages (`DiscardNew`), so the sender is told. The default would delete the oldest in silence.
- **Drain, fence, crash.** A drain stops asking and finishes what runs; the rest stays in the stream for other silos. Pools have no claims, so a fence changes nothing for them.
- **Permissions** can keep the sender's name in the subject, as for grains. Whoever may ask the consumer gets any message of that pool.

NATS 2.15 allows 1000 consumers per stream by default, so this suits pools, not a queue per user.

## Decided

Both parts wait for a need, items 188 and 189 of the [backlog](../backlog.md). A pool may run a one-way message twice only if its user chose the work queue by name on the route. The reasons are in [decisions.md](../decisions.md).

## The work, in pieces

**Part 1, if the owner wants it.** A first, then B, C and D side by side.

| Piece | Content                                                                                                         | Files                                                                            |
| ----- | --------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| A     | `SubjectsApi` and `Route::subjects` with `over`                                                                 | teatro-system, new `subjects.rs`; teatro-silo `silo.rs`                          |
| B     | Listen after the claim, cease before the release; `Resolved::Subject` and the way back to the directory; places | teatro-silo `activator/`, `activation/`, `delivery/message.rs`, `cluster/calls/` |
| C     | `NatsSubjects`, sharing receipts and headers with the link                                                      | teatro-nats, new `subjects.rs`; `link.rs`, `listener.rs`                         |
| D     | Subjects in memory for the kit, and a scenario for each row of the step table                                   | teatro-conformance `kit/`, new `subjects.rs`                                     |

C must first show with two clustered servers what the table assumes and the NATS documentation does not state: that a message under way during an unsubscribe is dropped without a word, and how long the subscription of a hung client lasts.

**Part 2, if someone needs it.** `QueueApi` and its route first (teatro-system, teatro-silo `silo.rs`); then the sending side (teatro-silo `delivery/`), the pool that asks (`activation/pinned.rs`), the stream (teatro-nats, new `queue.rs`) and the scenarios side by side. It shares the handling of streams with `topic.rs` and `log.rs` of teatro-nats.
