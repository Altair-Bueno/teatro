# Replay after a crash

A silo whose user plugs in a persistent channel runs, once it starts again, every one-way message it accepted and did not confirm. **A silo can have what a channel would hand it run and settled, wherever the grain lives, but there is no channel yet.** What was decided and rejected is under "Replay" in [decisions.md](../decisions.md).

The case it is for: large amounts of data that need no answer, in a homogeneous cluster whose silos all stop because the database of their grains failed. The operator mends it and starts the silos again, and they run what was pending. Where another silo takes grains over after a crash, nobody plugs a channel in, and nothing changes.

**Each message takes effect once.** The position saved in the grain's `Settled` is what counts, as the offset a Kafka consumer commits is. What a crash or a refused save undid runs again from there, and the grain's state looks as if each message had arrived once.

## How it works

1. The user routes an interface through a **persistent channel**: a pinned system grain, as stores and links are. It keeps its messages in a log, a grain that implements `LogApi` of teatro-system; teatro-turso has one, `MessageLog`. The log belongs to one silo and outlives it.
2. A `send` to that interface encodes the message with the cluster's codec, as for another silo, and hands it to the channel, even for a grain at home. Once stored, it is an **entry** with a position, and the sender hears `Ok`.
3. The channel hands the entries of each grain to the engine in the order of their positions, as **attempts**. An attempt carries the oldest entry of one grain and those behind it that are waiting already, up to a number and a size that the user sets, wherever the grain lives. A grain has one attempt of a channel at a time.
4. The grain runs them one after the other, saves, and its silo answers **up to which position they are settled**. The channel forgets those, and starts the grain's next attempt. If the attempt did not get to its end, or no answer came in time, what is left is tried again after a growing pause, **one entry at a time until every entry the failed attempt carried is settled, expired or deleted**. So an entry that fails makes those before it run again once at most, and a batch too large for a link crosses in parts.
5. When the silo starts, its channel goes on with the entries it still holds, for each grain one at a time until as many are settled as an attempt may carry, since the silo may have died of one of them.

A refused save thus needs no restart: that grain's entries wait until the store takes saves again.

**Calls go past the channel**, `call_into` included, and so may be served before entries sent earlier. They are not replayed.

## Settling

`Client::attempt` hands an attempt to the silo where its grain lives, which runs it: see `Client::attempt_local` in teatro-silo, `Attempt` and `Progress` in teatro-system, `Virtual::settled` and `Settled` in teatro-core, and the scenarios in `replay.rs` of teatro-conformance. What a channel has to know besides:

- It waits for the answer of a grain on its own silo without a limit, so the channel sets its own, and tries again when it passed. For that of a grain elsewhere it waits for a response timeout. It hears nothing when the attempt never began, and does not learn why.
- An attempt for a grain that moved goes unanswered, and the next one asks the directory where the grain lives. So the first pause should be short.
- An answer that settles less than the attempt carried does not say whether the limit, a fence or a drain, a refused save, or an entry whose time ran out ended it. It says so only of an entry that can never run. It does tell how far entries ran without being settled, and none behind that ran in this attempt.
- A drain ends an attempt between two entries. The attempts still queued then run nothing, and are answered with what was settled before. One made on that silo later waits for the activation to end and then follows the grain to its next silo, and one from another silo goes unanswered: once the activation ended, or at once if none runs there any more.
- When no entry of an attempt can be decoded, the grain's silo answers without asking the grain, as a mailbox holds only decoded requests. So an entry that was settled, and that this silo can no longer decode when it comes again, is held instead of settled. It still takes effect once, and settles once the silo can decode it again.
- An answer that comes too late from another silo is dropped. The next attempt runs none of what is settled, and its answer names it.

**An entry whose time to live ran out does not run.** The channel hands out none, and an attempt ends before one that ran out on the way, so that what an answer settles never passes it: that answer may be lost, or come after the entry was forgotten. The channel finds it expired when it reads it next, by its own clock, tells of the loss and forgets it. If its clock is behind the one of the grain's silo, it hands the entry over again after the usual pause. Time in the channel counts, the time its silo was down included, so a channel needs a wall clock, or refuses messages with a time to live. `Silo::undelivered` hears `Loss::Refused` if the entry certainly never ran, and `Loss::Lost` if an attempt with it got no answer, or ran it without a save, or may have been under way as the silo died.

## Entries that cannot run

Some entries fail however often they are tried: the grain's silo cannot decode them, one alone is too large for a frame to that silo, their grain has no `Settled`, or it turns out to be pinned or stateless, so that nothing is saved. Such an entry does not run, and the answer says why. It is **held**, with those behind it for the same grain: tried again at the longest pause, since the grain's silo may be upgraded meanwhile. The silo hears of it once in the life of the silo with the channel, as a new `Loss::Held`. The operator deploys a version that can run it, or deletes it, for which the crate offers a call.

A silo that routes an interface through a channel and hosts a grain without `Settled` for it does not start.

An attempt that fails is not a loss, as the entries are still there, so the silo hears nothing of it. A save that is refused does not tell whether the store is down or this entry is at fault, so its entry is not held but tried again, and an error names it in the trace each time.

## Room

Senders do not wait for room in the grain's mailbox, only for the channel to store. Two settings bound the entries: a `Capacity` per grain, so that a grain that is stuck does not use up the room of the others, and one for the whole channel. Many stuck grains can still fill the second.

A message beyond either comes back to its sender, and never runs. It also comes back if the channel does not answer in time, and may then still run, as with a link that does not answer.

An attempt that meets a full grain waits for room on that grain's silo, for a response timeout at most, and takes no place in the queue that [backpressure.md](backpressure.md) describes for calls. There is at most one per grain and channel.

## Panics

A grain that panics ends the process of its silo (see `Boot::start`), so its entry is not settled and runs again, on the restarted silo or on the next one that hosts the grain. **A message that always panics therefore takes down each silo that runs it, until the operator deploys a mend or deletes the entry.** That is loud and loses nothing.

## Drains

The channel finishes between the end of the activations and the silo leaving the directory: the last turns may still send, and entries can only run elsewhere while the silo can look grains up. The drain waits for the entries stored by then, on the terms it has for pinned grains: as long as one settles within each response timeout, and within its window. What is left, or came later, is not lost: it runs when that silo starts again. `Drained` reports how many there are in a count of its own.

A silo that never starts again keeps its entries. Where that matters, the channel must be one that all silos share.

## What it costs

- With a channel: an encoding per message, a durable write to store it, which messages that wait together can share, a save per attempt at least, and one write to forget what it settled.
- Without one: a route's method that returns `None`, known at compile time; a check per envelope, as another silo may have a channel; and nothing on the wire, where an attempt is a call with a reserved message.

What the rustdoc must say:

- **What a turn did outside its grain before its save failed or its silo crashed is the exception: it is repeated**, a request to another service as well as the messages it sent. A receiver behind a persistent channel of its own does not recognise the repeat, which is stored as a new entry with a new position. One that must not count it twice needs an id of its own in the message. With `Defer` that can be a whole attempt, once: the entries of a failed attempt are then tried one at a time.
- **Restoring the grains' database from a backup loses what was settled since**, as the channel forgot it. Keeping settled entries for a while would mend that, and is not part of this plan.
- `#[local]` messages and those of `SiloOnly` interfaces have no encoding and are not replayed, nor are topic items and firings of timers, whose senders keep them themselves. `Client::deliver` and `deliver_mail`, which take a message already built, are left to the build, which must say what holds.
- A channel needs the codec of a cluster, so a `Standalone` silo cannot have one. A lone silo joins a cluster of one.

**Decided against for now: holding back an entry's one-way sends until its save.** It trades a repeat for a loss: a silo that crashes between the save and the sends has settled the entry, so nobody sends them again, and nobody hears of it. `send` could also no longer hand a message that was refused back to the turn, as `Undelivered`, and calls, which cannot be held back, would overtake earlier sends. Only an outbox saved with the state gives neither loss nor repeat, and it is not planned now.

## Shared channels, such as Kafka

Left to who builds one; the plan only has to leave room for it. A consumer commits one position per partition, so it commits the last one before which everything is settled, and what it reads twice after a restart is recognised by `Settled`. A stuck grain does not stop the others, but holds the commit back. Each partition is a channel with an identity of its own, and one silo at a time reads it.

## Left to build, in order

Names not in the code are proposed.

1. **The channel**, in teatro-system and teatro-silo: the way in, in `send` of `delivery.rs`; the way out, on `Client`, whose answer comes back to the channel as a message; the route and its line in `routes!`; the step of the drain; and the order per grain with its pauses, as a plain type that every channel can use. The scenarios run on a channel in memory that outlives its silo.
2. **teatro-turso**: measure messages per second against sending without a channel, which takes a channel over `MessageLog`.

## Done when

Each holds as a conformance scenario on tokio and embassy, unless another place is named:

- messages accepted while the store refuses saves run once it takes them again, in order, without a restart;
- after the silo was dropped with entries pending, a new one on the same channel runs them, each once and in order (also in teatro-turso, over a file);
- after a crash before the save that deferred entries share, all of them run again from the saved state, and take effect once;
- an entry that was saved, but whose answer was lost on a link, does not run again;
- an attempt slower than the response timeout runs each entry once;
- an entry whose save is always refused does not keep those before it from settling, and a batch too large for a link arrives in parts;
- a call is served while entries of its grain are held, and is not replayed;
- of an entry whose time ran out, also in the middle of an attempt, the silo hears the right loss;
- an entry that cannot be decoded holds up only its own grain, the silo hears of it once, and the grain goes on once its silo can decode it, or the entry was deleted;
- entries fenced or drained out of a mailbox run once elsewhere;
- a drained silo's entries run on another silo before it leaves, and what is left is counted and runs at its next start;
- a grain whose line is full refuses more, the refused message never runs, and other grains still take theirs;
- a silo hosting a grain without `Settled` behind a channel does not start.
