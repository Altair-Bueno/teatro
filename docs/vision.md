# Vision

teatro explores how far one actor model stretches: the same virtual grains, written once, from a cloud cluster to a microcontroller. It is a research and learning project. It has no deadline and no users to protect, so an interesting problem done well is worth more than a feature somebody might adopt, and breaking changes are free.

## Why it is flexible

Its worth lies in how many different systems it fits, across the whole continuum from cloud to things: a cluster behind a broker, one process on a laptop, a gateway with a poor connection, a chip whose second core runs a silo only while there is work for it. The designs we know are examples of that range, not its limits.

So a design:

- **Lets the user bring the parts.** Executor, channels, links, directory, store, log, codec and clock are replaceable, by one the user wrote as easily as by one of ours. What ships with teatro gets no access that others lack.
- **Uses what the platform is good at.** A part leans on the established features of what it runs on instead of rebuilding them: over NATS queue groups, request and reply, and streams; on a chip its interrupts and DMA. No part is held to what all platforms have in common, and none of it shows in the code of a grain, so parts can be mixed and exchanged without changing it.
- **Assumes no surroundings.** The engine does not count on a server, a network, several threads, the standard library, or a silo that lives as long as its process. A part that needs one of them says so, and only who uses that part pays for it.
- **Falls back where it can do so correctly.** A grain written for a large machine still runs on a small one, slower if need be, and the documentation says what that costs. What cannot be done correctly there does not compile, or is refused with a reason.
- **Makes the common case short.** Flexibility shows only to who uses it: a default needs no wiring, and replacing one part leaves the others alone.

A new capability is tried in thought against both ends, a cluster and a microcontroller, before it is built.

## What it promises

- **One primitive.** Everything is a grain that exchanges messages. A feature that needs another primitive is the wrong design.
- **Where a grain lives does not show.** Moves, drains and maintenance of silos do not affect grains or their callers, and remote grains feel local, across trust boundaries too.
- **Nothing is lost or repeated in silence.** At a drain no message is lost, and none fails within its deadline. At a fence that is best effort. At a crash a message takes effect at most once, unless its sender asked for it to be sent again. What a crash undid may run again from a channel that keeps messages, as if it had never run. Whoever sent a message can learn that it was not delivered.
- **The user chooses what no framework can guarantee for everyone**: stores, links, placement, identity. teatro says what each choice costs.

## What wins in a conflict

1. **Correct**: no silent loss, no silent repetition, one activation at a time.
2. **Simple**: fewer concepts and a smaller API, for the user first and then for the engine.
3. **Fast**: only after measuring, and never at the cost of the two above.

## What it is not

It does not store state, run a ledger, define its own cryptography or replace a protocol that already does the job. It integrates those behind a grain.

## When it is done

When [backlog.md](backlog.md) holds nothing but items marked **Waits**, which name the need that would start them. New work enters the backlog only as a fault, or as something a promise above still lacks.

## Who decides

Whoever does the work decides, breaking changes to the API, the wire format and stored data included, by asking in this order: what does this document promise, what does [decisions.md](decisions.md) say, what wins in a conflict, which option is easier to undo. The answer and its reason go to decisions.md in the commit that acts on it, where the owner can overrule it.

Only three things need the owner: a change to this document, a change to the rules in [HACKING.md](../HACKING.md), and anything that leaves the machine, such as pushing or publishing.
