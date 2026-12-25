# A stopped silo gives its memory back

Backlog item 202. `Boot::start` takes the silo by value and counts it through handles ([handle.rs](../../crates/teatro-silo/src/handle.rs)): `SiloHandle`, strong, in what runs, and `Waiting`, weak, in what waits. `Running::stop` ends every task of the silo ([lifecycle.rs](../../crates/teatro-silo/src/lifecycle.rs), "Stopping a silo"). A `ManuallyDrop` in `Boot::start` still keeps each silo in memory for good. Why the binding brings the handles is in [decisions.md](../decisions.md).

## What stays allocated today

[silo_memory](../../crates/teatro-embassy/tests/silo_memory/main.rs) holds an upper bound: a standalone silo of a spawner, a pinned grain, a pool of two and a virtual grain with a `MemoryStores`, on embassy with the default channel sizes and a 64-bit host. With the features of teatro-embassy alone, each restart leaves 11,300 bytes:

| Bytes | What                                                                                                                                                                   |
| ----- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 7,504 | the queues of six mailboxes of 8 slots, 1,144 to 1,464 each: the two of the spawner (one is its lane), the pinned grain's, the pool's, the store's and the activator's |
| 1,008 | the two other queues of the activators                                                                                                                                 |
| 1,264 | the two queues of 16 slots of the binding's driver                                                                                                                     |
| 480   | the sender tokens and waiting lists of those ten channels                                                                                                              |
| 760   | `size_of` of the silo's struct                                                                                                                                         |
| 284   | the binding's sleepers and task group, and the pool's table of keys                                                                                                    |

With every feature of the workspace a restart leaves 16,180 bytes, which were not broken down. Not measured: a 32-bit target or a board, tokio, a cluster, reminders, topics and persistent channels.

## The rule to keep

Whatever can wait in a mailbox holds the silo weakly: queued spawner jobs, sinks and places. Otherwise a stop cut short by a silent grain leaves a cycle: the silo, its senders, a queue, an envelope, the silo. A job takes its strong handle when it first runs. One that can't is dropped, and its sender hears so over the reply channel.

Rejected: a weak `Client`, which costs an upgrade for each call and a new error; a slot that invalidates a `&'static`, which needs a lock or `unsafe`; a scoped borrow, as executors want `'static` tasks; freeing a leaked box, which is `unsafe`; and ending a silo's tasks as its `Running` is dropped, as a drop can't wait for them to end, and a `Running` dropped by mistake would kill a running silo. One dropped without `stop` therefore keeps its memory while its tasks run.

## Left to build

1. Read every place where `Waiting::hold` can give `None`, which none does while the line keeps each silo: who hears of what ends there, and whether anyone can wait for ever.
2. In `allowed`, `inbound` and `attempted` of [inbound.rs](../../crates/teatro-silo/src/cluster/ingress/inbound.rs), captured values drop after the local handle. One that needs the silo in its drop must go before the handle.
3. A silo whose `Running` is dropped before the first poll of its tasks, with no client or handle left, would vanish without having run, as a queued task holds it weakly. Prevent that, or say it at `Running`.
4. Remove the `ManuallyDrop` from `Boot::start`. Tests count the silo's drop after a clean stop, after one cut short with room still taken, with a client left, where the drop waits for the client, after a start that a full executor refused midway, companions included, and after 100 restarts, where the bound of `silo_memory` becomes zero.
5. `Upkeep::run` and the presence publisher of teatro-nats keep the silo until they are dropped, also after a drain. Say so, or end them.
6. The text of lifecycle.rs, `Boot::start` and `Running::stop`: when the memory comes back, which is once the last client, handle, `Awaiting`, `Fencer` and server outside is gone, and that what a store kept in memory goes with the silo.
