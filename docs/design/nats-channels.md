# A work queue on JetStream for pools

Item 189 of [backlog.md](../backlog.md), not built. This names symbols and gives files as they are today.

A pool is reached directly today: each silo's `Sharing` is in its advertisement, a lookup answers `Located::Among` with the silos that pool a key, and the sender's silo draws one for each message. A work queue gives pools two things that this does not: load that spreads by itself, and messages that outlive their silos. In return it may run a message twice, so a user must ask for it by name.

## The design

For one-way messages only. Calls go to the pool directly, as they do today.

- **How it plugs in.** A capability `QueueApi<B>` in teatro-system, a pinned system grain, and `queued jobs: ResizeApi => pool` in `routes!`. The persistent channel cannot serve: it hands a line to one grain in order and needs its `Settled`, which a pool does not keep.
- **Sending.** The message is encoded and published, and the sender hears `Ok` once the stream stored it. A publish without an answer is tried again with the same `Nats-Msg-Id`, which the stream [recognises for two minutes](https://docs.nats.io/learn/jetstream/publishing); after that it is `Lost`, as it may be stored. No pool needs to run at that time.
- **Running.** One stream with [work-queue retention](https://docs.nats.io/learn/jetstream/retention-policies) and one durable pull consumer per pool. Each silo asks for as many messages as it has idle members, so [a busy silo gets none](https://docs.nats.io/learn/jetstream/worker-pool). It confirms after the turn, and says "in progress" during a long one.
- **What runs twice.** A message whose silo died, was cut off, or whose confirmation was lost comes again after [30 seconds by default](https://docs.nats.io/learn/jetstream/delivery-and-acknowledgment). The rustdoc of the route says that a turn may repeat, and each repeat is traced. A pool must bear it, as nothing in the engine can filter it out.
- **What gives up.** A message that ends its silo each time must not go round for ever. The silo reads the count of deliveries, and past a limit the user sets it ends the message and reports `Loss::Lost`. One whose time to live ran out is ended and reported as expired.
- **Full.** The stream has a limit and refuses new messages (`DiscardNew`), so the sender is told. The default would delete the oldest in silence.
- **Drain, fence, crash.** A drain stops asking and finishes what runs; the rest stays in the stream for other silos. Pools have no claims, so a fence changes nothing for them.
- **Permissions** can keep the sender's name in the subject, as those of `teatro_nats::grain_link` do. Whoever may ask the consumer gets any message of that pool.

NATS 2.15 allows 1000 consumers per stream by default, so this suits pools, not a queue per user.

## Decided

It waits for a need, as the [backlog](../backlog.md) says. A pool may run a one-way message twice only if its user chose the work queue by name on the route.

## The work, in pieces

`QueueApi` and its route first (teatro-system, teatro-silo `silo.rs`); then the sending side (teatro-silo `delivery/`), the pool that asks (`activation/pinned.rs`), the stream (teatro-nats, new `queue.rs`) and the scenarios side by side. It shares the handling of streams with `topic.rs` and `log.rs` of teatro-nats.
