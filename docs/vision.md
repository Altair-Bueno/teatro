# Vision

teatro explores how far one actor model stretches: the same virtual grains, written once, from a cloud cluster to a microcontroller. It is a research and learning project. It has no deadline and no users to protect, so an interesting problem done well is worth more than a feature somebody might adopt, and breaking changes are free.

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
