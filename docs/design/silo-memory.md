# A stopped silo gives its memory back

Backlog item 202. `Boot::start` is to take the silo by value, and the silo's memory is to come back once it is stopped and the last client and handle are dropped. Built: `Running::stop` ends every task of the silo ([lifecycle.rs](../../crates/teatro-silo/src/lifecycle.rs), "Stopping a silo"). The silo itself stays leaked, as the engine takes `&'static S`, in about 480 places of `teatro-silo` and 65 of other crates' sources.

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

## The plan

`Binding` gets associated types `Ref<T>` and `Weak<T>`, with share, weaken and upgrade: `Arc` in teatro-tokio, `Rc` in teatro-embassy. The engine names neither for the silo (the `Rc` of [driver.rs](../../crates/teatro-silo/src/driver.rs) counts tasks), so chips without compare-and-swap need nothing more. Every other binding needs the two types too, `TokioLocal` and the wrappers in tests included, as stable Rust has no default for them.

- **Strong:** running tasks, `Cx`, `Running`, `Client`.
- **Weak:** all that can wait in a mailbox: queued spawner jobs, sinks and places. Otherwise a stop cut short by a silent grain leaves a cycle: the silo, its senders, a queue, an envelope, the silo.
- A queued job takes its strong handle when it first runs. If it can't, it is dropped and its sender told over the reply channel. Today `Underway` in [spawner.rs](../../crates/teatro-silo/src/spawner.rs) tells on drop, and reads the silo's clock to do it.

Rejected: a weak `Client`, which costs an upgrade for each call and a new error; a slot that invalidates a `&'static`, which needs a lock or `unsafe`; a scoped borrow, as executors want `'static` tasks; freeing a leaked box, which is `unsafe`; and ending a silo's tasks as its `Running` is dropped, as a drop can't wait for them to end, and a `Running` dropped by mistake would kill a running silo. One dropped without `stop` therefore keeps its memory while its tasks run.

## Code outside a grain

`Running` and `Cx` each get a method that gives an owned, strong handle; `Running::handle` and `Cx::share_silo` are proposed names. What serves a silo from outside takes such a handle, where it takes `&'static S` today:

- `serve` and `serve_local` of `Listener` in teatro-tonic.
- `serve` and `serve_local` of `NatsListener` and of the topic `HandOut`, and `Upkeep::run`, in teatro-nats.
- The `front` of teatro-router-http, and `serve` and `serve_local` of teatro-router-tonic.
- `topic::given_up` and `hand_out` of teatro-silo.
- `Accompanied::silo` in [companion.rs](../../crates/teatro-silo/src/cluster/companion.rs), which hands the silo to the listeners of a silo that joins a cluster.

## Cost, and what users notice

**Cost.** One clone for each activation and task, a weak clone and an upgrade for each queued job or continued outcome, none for an awaited local call through a `Cx` or a reference already made. `Cx::new` runs for each turn, and a clone there would have every core write one counter for each message. So one `Cx` is kept for each activation, and cloned only for reads side by side. Its id, deadline and persistence are set for each turn, as a pinned grain that `pin_all` hosts serves every key. `mise run bench-save` before and `bench-compare` after, on several threads, must show no loss per message.

**What users notice.** `cx.silo()` lends the silo, so a handler can't keep a field of it while it sends through `cx`, and clones a handle where it must. `Client` is no longer `Copy`. A silo in a `static` cell goes, which costs nothing as the engine needs `alloc` anyway. What a store kept in memory is gone with the silo. Blocking work that outlasts the stop must hold nothing of it. The memory comes back only once what [serves the silo from outside](#code-outside-a-grain) has shut down too.

## Not settled

The plan does not cover these, which the code has:

- `Awaiting` and `Fencer` hold the silo too, and a user can keep both. Calls, awaited ones included, make an `Awaiting`, so it has to borrow the silo or hold no handle for such a call to cost no clone.
- A stateless grain has an activation for each request, so there one clone for each activation is one for each message.
- `Silo::undelivered` is public and takes `&'static self`.
- `Client::grain` copies the client into the reference. The reference is to borrow the client if the trial of step 2 shows that its traits allow it. Otherwise each reference made outside a grain costs a clone, which is accepted.

## Left to build, in order

It starts once the `Send` halves of item 201 are dropped (step 2 of the [order of work](silo-macro.md#order-of-work)), which edits the same jobs; the `Send` traits may be deleted before or after. Nothing else in `teatro-silo` runs beside steps 1 and 2. Each step compiles alone.

1. A type for the handle in fields and jobs, `Clone` but not `Copy`, that holds the `&'static S` for now and still gives it out where later steps need it, so that the compiler names every place that copied one; and readers that take `&S`. `Client` stops being `Copy` here.
2. A `Cx` for each activation, a lending `cx.silo()` and `Cx::share_silo`, which hands out the `&'static S` for now, with the router, NATS and tonic crates adapted, and every other caller of `cx.silo()`. Try one crate first, for about an hour, and stop if handlers get noticeably worse to write. The trial also tries a reference of `Client::grain` that borrows the client.
3. An alias for what waits in a queue, with an upgrade that always succeeds so far.
4. `Ref` and `Weak` on `Binding`, the types switched, `Running::handle` added, what [serves a silo from outside](#code-outside-a-grain) taking a handle, `start` by value and the `Box::leak`s gone. Tests count the silo's drop after a clean stop, after one cut short with room still taken, with a client left, where the drop waits for the client, and after 100 restarts, where the bound of `silo_memory` becomes zero.
5. The documents, the rustdoc of `Silo` and of teatro-embassy on leaking and `static` cells among them.
