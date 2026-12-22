# Replay after a crash

A silo whose user plugs in a persistent channel runs, once it starts again, every one-way message it accepted and did not confirm. **Nothing is built yet.** What was decided and rejected is under "Replay" in [decisions.md](../decisions.md).

The case it is for: large amounts of data that need no answer, in a homogeneous cluster whose silos all stop because the database of their grains failed. The operator mends it and starts the silos again, and they run what was pending. Where another silo takes grains over after a crash, nobody plugs a channel in, and nothing changes.

## How it works

1. The user routes an interface through a **persistent channel**: a pinned system grain, as stores and links are, which implements `LogApi`. A crate brings it, teatro-turso first. Its log belongs to one silo and outlives it.
2. A `send` to that interface encodes the message with the cluster's codec, as for another silo, and hands it to the channel, even for a grain at home. Once stored, it is an **entry** with a position, and the sender hears `Ok`.
3. The channel hands the entries of each grain to the engine in the order of their positions, as **attempts**. An attempt carries the oldest entry of one grain and those behind it that are waiting already, up to a number and a size that the user sets, wherever the grain lives. A grain has one attempt of a channel at a time.
4. The grain runs them one after the other, saves, and its silo answers **up to which position they are settled**. The channel forgets those, and starts the grain's next attempt. If the attempt did not get to its end, or no answer came in time, what is left is tried again after a growing pause, **one entry at a time until every entry the failed attempt carried is settled, expired or deleted**. So an entry that fails makes those before it run again once at most, and a batch too large for a link crosses in parts.
5. When the silo starts, its channel goes on with the entries it still holds, for each grain one at a time until as many are settled as an attempt may carry, since the silo may have died of one of them.

A refused save thus needs no restart: that grain's entries wait until the store takes saves again.

**Calls go past the channel**, `call_into` included, and so may be served before entries sent earlier. They are not replayed.

## Settling

An entry is settled when the grain's state was saved with the entry's position in it, and not before.

- **One save can settle many entries**, as a Kafka consumer commits one offset for many records. A turn that asks for `Persistence::Defer` or `Skip`, or that only reads, is saved with the rest of its attempt, and at its end at the latest. This holds whatever `Deferral` the host sets, whose bounds are for turns nobody would run again. What was not saved runs again from the saved state, so nothing deferred is lost. A turn that asks for a save or a clear, or fails, is saved at once, as today.
- The position goes into a `Settled` that the grain keeps in its own state: for each channel, the highest position it settled. Whatever store the silo has saves both together, so they cannot disagree. As entries come in order, every position up to that one is done, and an entry that comes again is recognised and does not run.
- The engine reaches `Settled` through a method of `Virtual` whose default is `None`. It takes it out before **every** write turn and puts it back after it, so a grain that resets itself keeps it, whatever message it handled.
- `Persistence::Clear` would delete it too. A grain that has one is saved as its `Default` with the `Settled` instead, so its row stays in the store.
- A handler that fails is not run again: its state was saved, so running it again would repeat it.
- An attempt ends early, with a save and an answer, when a fence or a drain ends the activation, or when it has run for longer than a setting allows, which should be well below the response timeout. One still queued by then is not handed on to the grain's next silo, but answered as it is: its channel tries again.
- A late answer still settles what it names. It must reach the channel directly, as the calls grain drops late replies.

**An entry whose time to live ran out does not run.** The channel hands out none, and the answer to an attempt names those that ran out on the way, so that none is forgotten unseen. Time in the channel counts, the time its silo was down included, so a channel needs a wall clock, or refuses messages with a time to live. The undelivered hooks hear `Loss::Refused` if the entry certainly never ran, and `Loss::Lost` if an attempt with it got no clear answer or may have been under way as the silo died.

## Entries that cannot run

Some entries fail however often they are tried: the grain's silo cannot decode them, one alone is too large for a frame to that silo, their grain has no `Settled`, or it turns out to be pinned or stateless, so that nothing is saved. Such an entry does not run, and the answer says why. It is **held**, with those behind it for the same grain: tried again at the longest pause, since the grain's silo may be upgraded meanwhile. The hooks hear of it once in the life of the silo with the channel, as a new `Loss::Held`. The operator deploys a version that can run it, or deletes it, for which the crate offers a call.

A silo that routes an interface through a channel and hosts a grain without `Settled` for it does not start.

An attempt that fails is not a loss, as the entries are still there, so the hooks hear nothing of it. A save that is refused does not tell whether the store is down or this entry is at fault, so its entry is not held but tried again, and an error names it in the trace each time.

## Room

Senders do not wait for room in the grain's mailbox, only for the channel to store. Two settings bound the entries: a `Capacity` per grain, so that a grain that is stuck does not use up the room of the others, and one for the whole channel. Many stuck grains can still fill the second.

A message beyond either comes back to its sender, and never runs. It also comes back if the channel does not answer in time, and may then still run, as with a link that does not answer.

An attempt that meets a full grain waits for room there as [backpressure.md](backpressure.md) says for calls. There is at most one per grain and channel.

## Panics

A grain that panics crashes its silo (item 103), so its entry is not settled and runs again, on the restarted silo or on the next one that hosts the grain. **A message that always panics therefore takes down each silo that runs it, until the operator deploys a mend or deletes the entry.** That is loud and loses nothing.

## Drains

The channel finishes between the end of the activations and the silo leaving the directory: the last turns may still send, and entries can only run elsewhere while the silo can look grains up. The drain waits for the entries stored by then, on the terms it has for pinned grains: as long as one settles within each response timeout, and within its window. What is left, or came later, is not lost: it runs when that silo starts again. `Drained` reports how many there are in a count of its own.

A silo that never starts again keeps its entries. Where that matters, the channel must be one that all silos share.

## What it costs

- With a channel: an encoding per message, a durable write to store it, which messages that wait together can share, a save per attempt at least, and one write to forget what it settled.
- Without one: a route's method that returns `None`, known at compile time; a check in the activation, as another silo may have a channel; and nothing on the wire, where attempts and their answers are new variants of `Kind`.

What the rustdoc must say:

- A turn that was not saved runs again, and sends its messages again. With `Defer` that can be a whole attempt, once: the entries of a failed attempt are then tried one at a time.
- **Restoring the grains' database from a backup loses what was settled since**, as the channel forgot it. Keeping settled entries for a while would mend that, and is not part of this plan.
- A log restored from a backup, or created anew, must get a new identity. Under the old one its positions would count as settled, and its entries would be dropped. So the identity is drawn when the log is created and kept in it, not derived from the silo's name.
- `Settled` grows by one position for each channel that ever sent to the grain.
- `#[local]` messages and those of `SiloOnly` interfaces have no encoding and are not replayed, nor are topic items and firings of timers, whose senders keep them themselves. `Client::deliver` and `deliver_mail`, which take a message already built, are left to the build, which must say what holds.
- A channel needs the codec of a cluster, so a `Standalone` silo cannot have one. A lone silo joins a cluster of one.

## Shared channels, such as Kafka

Left to who builds one; the plan only has to leave room for it. A consumer commits one position per partition, so it commits the last one before which everything is settled, and what it reads twice after a restart is recognised by `Settled`. A stuck grain does not stop the others, but holds the commit back. Each partition is a channel with an identity of its own, and one silo at a time reads it.

## Left to build, in order

Names not in the code are proposed. Wait for items 61 and 103, which change the same answers and turns.

1. **Settling**, in teatro-core, teatro-system and teatro-silo: `Settled`; the variants of `Kind` for an attempt and its answer; running one in `activation.rs` (`run_virtual`, `write_turn`); `inbound` and `decoded` in `cluster/ingress.rs`; the leftovers of an activation in `delivery.rs` (`hand_on`, `cross`).
2. **The channel**, in teatro-system and teatro-silo: `LogApi`; the way in, in `send` of `delivery.rs`; the way out, on `Client`, whose answer comes back to the channel as a message; the route and its line in `routes!`; the step of the drain; and the order per grain with its pauses, as a plain type that every channel can use. The scenarios run on a channel in memory that outlives its silo.
3. **teatro-turso**: a log in a file of its own, which should not be the database whose failure it is there to survive. Its positions are never used twice, not even after the newest entry was deleted. Measure messages per second against sending without a channel.

## Done when

Each holds as a conformance scenario on tokio and embassy, unless another place is named:

- messages accepted while the store refuses saves run once it takes them again, in order, without a restart;
- after the silo was dropped with entries pending, a new one on the same channel runs them, each once and in order (also in teatro-turso, over a file);
- deferred entries share a save, and after a crash before it all of them run again from the saved state;
- an entry that was saved, but whose answer was lost, does not run again, on its own silo and across a link, also when another message reset or cleared the grain in between, and when the turn was a read or skipped its save;
- an attempt slower than the response timeout runs each entry once;
- an entry whose save is always refused does not keep those before it from settling, and a batch too large for a link arrives in parts;
- a handler that fails runs once, and the grain's next entry follows;
- a call is served while entries of its grain are held, and is not replayed;
- an entry whose time ran out does not run, also when it ran out in the middle of an attempt, and the hooks hear the right loss;
- an entry that cannot be decoded holds up only its own grain, the hooks hear of it once, and the grain goes on once its silo can decode it, or the entry was deleted;
- entries fenced or drained out of a mailbox run once elsewhere;
- a drained silo's entries run on another silo before it leaves, and what is left is counted and runs at its next start;
- a grain whose line is full refuses more, the refused message never runs, and other grains still take theirs;
- a silo hosting a grain without `Settled` behind a channel does not start.
