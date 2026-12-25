# `silo!`, one handler trait, and silos that end

How a user puts a silo together, writes a grain and calls it, and how a silo leaves the process again. Backlog items 201 to 203, 205 and 217 (two cores) build what is left of it; each stays there until it is built.

The owner decided the six points marked **decided**. The rest was settled from [vision.md](../vision.md) and may be changed until it is built.

## What was decided

1. **Decided:** one `silo!` replaces the handwritten struct, `impl Silo` and `routes!`. A message to a grain that the silo does not host still does not compile. (203)
2. **Decided:** a silo is not leaked. It can be started, stopped and started again, and its memory comes back. (202)
3. **Decided:** one handler trait and one query trait, written as `async fn`, instead of a `Send` and a local one. (201)
4. **Decided:** a typed reference, the same outside a silo and inside a grain. (205)
5. **Decided:** much less setup. A lone silo with a persistent channel names a codec and no network, and joining a cluster is one call for each backend. (built)
6. **Decided:** a capability for blocking work, with a limit. On embassy it runs on the same thread, and its documentation says that this holds up everything there, lease renewals included. (built)

## How it looks

Hello-world:

```rust
silo! {
    struct Node on Tokio {
        hellos: stored HelloApi => Hello in MemoryStores,
    }
}

let node = Node { hellos: Stored::new(MemoryStores) }.start(Tokio::current()?)?;
let greeting = node.client().grain::<HelloApi>("Alice").greet().await?;
node.stop(DrainConfig::default()).await;
```

Stock reservations, with a persistent channel and no network:

```rust
silo! {
    struct Node on Tokio {
        codec: Postcard,
        stocks: stored StockApi => Stock in TursoStore through outbox,
        database: pinned DatabaseApi => Database,
        log: pinned LogApi => MessageLog,
        outbox: channel,
    }
}
```

Clustering:

```rust
silo! {
    struct Node on Tokio in NatsCluster<Postcard> {
        counters: stored CounterApi => Counter in NatsStore,
    }
}

let cluster = teatro_nats::join(client, &binding, Postcard, seed, NatsConfig::default()).await?;
let node = Node { cluster, counters: Stored::new(store) }.start(binding)?;
```

A grain names no executor and no `Send`:

```rust
impl<C: Caller<LogApi, Append>> Handle<Greet, C> for Hello {
    async fn handle(&mut self, _: Greet, cx: &mut C) -> Result<String, NoReply> {
        self.greeted += 1;
        cx.grain::<LogApi>(()).append(self.greeted).await?;
        Ok(format!("greeting {}", self.greeted))
    }
}
```

`greet()` waits for the reply. `request(Greet)` returns once the message is handed over, with the reply to come, and `post(Greet)` is one way; both hand the message back if nothing took it.

## Bringing your own parts

The macro knows kinds of hosting (virtual, stored, stateless, pinned, pool), never a backend. Every part is a type in a field, and one of ours has no access that another lacks:

```rust
silo! {
    struct Edge on MyExecutor {                       // the user's binding and channels
        cluster: MyPair,                              // the user's link, directory, codec
        counters: stored CounterApi => Counter in Flash, // the user's store
        logs: virtual LogApi => Log,                  // ours, as it was
    }
}
```

What the macro writes can be written by hand, and stays public and documented: also the task of each grain, one line of `MakesTask`. A silo that hosts pinned grains on a second executor says `on local` in their fields, and its `stop` ends the tasks on both.

Three limits:

- The macro names the interface beside the grain. It cannot take it from the grain: for two grains of another crate rustc reports conflicting implementations (E0119).
- A grain's future is only checked to be `Send` where a silo hosts it. The error points at the handler's line, but a crate of grains needs a silo in its tests to see it.
- Library code that is generic over the silo and starts `Send` tasks itself, as the links of tonic and NATS do, keeps its `SharedSilo` bounds.

## Stopping and starting again

The binding chooses the pointer to a silo: `Arc`, `Rc`, or one of the user's. Tasks hold it strongly. Clients and whatever lies in a mailbox hold it weakly, so a client of a stopped silo is refused. A task that still waits in the spawner's queue is both: it holds the silo weakly and takes the strong pointer when it first runs, or the queue would keep the silo alive.

`stop` drains, ends every task at its next await, and returns once none is left. It ends no task before the drain is over, and by default a drain has no limit: with a turn that never ends, only a `DrainConfig` with a `window` returns. Dropping the running silo without `stop` ends its tasks at once, without a drain. What its store kept in memory of the silo is gone, and what blocking work had begun runs on, holding nothing of the silo.

Rejected: a slot that invalidates a `&'static` (needs a lock or `unsafe`), a scoped borrow (executors want `'static` tasks), freeing a leaked box (`unsafe`).

## Two cores

A chip whose performance core runs a second silo only while the device is active:

```rust
silo! { struct Always on Embassy { cluster: Pair, lamps: virtual LampApi => Lamp, filters: remote FilterApi } }
silo! { struct Fast on Embassy { cluster: Pair, lamps: remote LampApi, filters: virtual FilterApi => Filter } }

// On the performance core, for as long as the chip runs:
loop {
    device.active().await;
    let (binding, tasks) = Embassy::new();
    spawner.spawn(drive_silo(tasks)?); // ends with the silo
    let fast = Fast { cluster: Pair::fast(&RINGS), .. }.start(binding)?;
    device.idle().await;
    fast.stop(DrainConfig::builder().window(Duration::from_secs(1)).build()).await;
    RINGS.left().await; // the link's task outlives the silo, and has taken its leave
    core.sleep();
}
```

`Lamp` is the grain that a silo on NATS hosts, unchanged.

The transport is the user's. Against `LinkApi` as it is:

|                        | Rings in shared memory                                                           | UART                                                                      |
| ---------------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `Transmit` when full   | takes the frame, which waits for a slot in a task; refuses while the peer is off | the same, with a window of unanswered frames                              |
| How a frame is settled | a second ring brings back the slot with the receipt                              | a receipt names the frame's sequence number; a lost one means `Unknown`   |
| Who reads, who wakes   | a task beside the silo, woken by the inter-core interrupt                        | a task beside the silo, woken by the DMA's idle interrupt                 |
| Framing                | none                                                                             | COBS and a checksum; a damaged frame is dropped and its receipt stays out |
| The frame              | the buffer moves, if both cores share an allocator and one firmware image        | bytes, encoded whole                                                      |

A link with few slots needs separate ones for requests, for outcomes and for replies. A request or an outcome for a full grain keeps its slot until the grain has room, and the reply that makes that room would wait behind it. In a trial with shared slots, one of 64 calls made at once was answered; with two of four kept for replies, all were. The page of `teatro::system::link` says so, and the conformance kit has such a link.

Keys and messages are encoded in both. Passing them as values between two cores of one image needs typed doors between silos, which [silo-groups.md](silo-groups.md) plans.

**Directory.** The smallest one is a fixed table: each interface belongs to one of the two silos, decided when the firmware is built. No claim crosses, and no lease can lapse, as no grain can live twice. Only the other silo's address changes, as it names the run: the link greets its peer at each start, the peer answers with its own run, and each tells its directory. While the other silo is off, its grains are nowhere. Grains that either silo may host need a table of claims on the core that is always on: a later step, once somebody wants it.

**When the performance silo ends and starts again.** A run has a number that no earlier one had, drawn like the [seed](../../crates/teatro-silo/src/seed.rs). Each entry in a ring, a frame or a receipt, names the run it is for and the number of its frame, which a sender never uses twice in a run. A side skips entries for another run, and receipts for frames it settled already, without touching their slots. So a late reply or receipt never counts for a later run.

- **It stops:** the link reads until the silo has ended, as the drain needs the replies. Then it reads no more, and gives the receipts it still owes: unknown where the silo ended without a word. Behind them it takes its leave, naming the last frame it read. The other side settles what is still open up to that frame as unknown. Later ones are fenced for no time: they certainly did not run, and wait for the next run within their own time.
- **It crashes or loses power:** whoever resets the core or cuts its power tells the link which run is gone. The link settles what is open to that run as unknown, and ignores the word if a later run has greeted. If nobody tells, the next greeting does the same, and the slots stay taken until then.
- **It starts again:** it greets once its silo has started, in a place of its own that a full ring cannot block. The other side settles what is open to earlier runs as unknown, reads what they had still put in the ring, moves out of their slots what still waits for a grain, and then answers. Only then are all slots free, and the new run sends.
- While the other silo is off, the link refuses, and calls fail within their timeout.

**What ships.** The fixed directory, and a link over a pair of rings that the user places, with a hook to wake the other core and a way to tell the link that it is gone. (217) Pins, DMA, interrupts and the UART link stay the user's.

## Replies in the platform's own answer

Built (210): see "The reply to a call may travel in the transport's own answer to it" in [decisions.md](../decisions.md), and the module `link` of teatro-system.

## Order of work

Each piece lands alone, and `sweep` stays whole after each.

1. The rest of `silo!` over today's engine, but for the kinds of step 2 (203).
2. The kinds of `silo!` for reminders and topics (203). Their parts take the task of a user's store from the silo, as `Stored` does.
3. [One handler trait](#what-is-left-of-one-handler-trait), up to dropping the `Send` halves (201).
4. The binding's pointer instead of `&'static`, in about 465 places of `teatro-silo` alone (202). The largest and least certain piece.
5. Delete the `Send` traits and give the local ones the plain names (201). It may also come before 4.

The two-core parts work on today's engine; a second silo that gives its memory back needs 202.

**For existing users**, handlers lose `+ Send` and `Local` names go; `Boot`, `routes!` and `Box::leak` give way to `silo!` and stay for silos written by hand; `&'static` silos become a running silo and its clients.

## What is left of one handler trait

In this order. Steps 1 to 3 land together, as the first two only add lines that step 3 needs.

1. **`tasks!`**, a macro beside `routes!`: `tasks!(Node { virtual Counter, stateless Hello, pinned Sum, pool Worker })` writes `MakesTask` for a silo of several threads written by hand. So these silos need not become `silo!` first. Written on `201-tasks`, not compiled.
2. **Every such silo lists its grains**, those of our other crates included, and leaves out those of teatro-silo. Written on `201-tasks`, not compiled. Silos that came to `sweep` since d37e5b64 are missing, and probably `pinned Cruncher` for `Node` in teatro-tokio's `two_executors.rs`.
3. **The switch**, in teatro-silo. The hosting traits (`PinsAll`, `Pins`, `Pools`, `HostsVirtual`, `HostsStateless`) and `Activates` ask `F: MakesOn<S, J>` for the public job `J`: `Local` makes any, `Shared` asks `S: MakesTask<J, Shared>`. The `Makes` impls of the engine's grains become `impl<S> MakesTask<PinnedJob<G, S>, Shared> for S`, which cannot overlap a user's, as `G` is a grain of the engine. `Dispatch` then goes from the engine, and the kind of a part that hosts through these functions is checked too.
   - A library function that hosts a grain of its crate on any silo cannot write such an impl, because of the orphan rule: `pin_sessions` of teatro-router, whose grain is private, and `OpenTopic::host` of teatro-nats. `shared` gets a `pin_all` that is also given the function making the task, `|job| Box::pin(job.run())`. There grain and bounds are known, so the library proves `Send` and its users list nothing.
   - `Membership` has the same problem: it pins the links and the directory of a cluster, grains of any crate, through `PinsAll`, and `silo!` knows only the type of the backend, not of these grains. How their tasks are made is to be settled before the switch.
   - Other test crates choose the plugs of `Edge` in teatro-router-fixtures. They pass the same function with the plug.
4. **Drop the `Send` halves**, crate by crate and side by side: one `LocalHandle` for each `duplicate!` over both, `LocalDispatch` alone, the `Local` context traits, and `async fn` where it reads better (212). Library code that spawns tasks itself, such as the links of teatro-tonic and teatro-nats, keeps its `SharedSilo` bounds. Grains on silos of several threads then get references and a test of one (205).
5. **Delete** `Handle`, `Query`, `Dispatch`, `Serve`, `Caller` and the rest of the `Send` family, **then rename** the `Local` traits to the plain names. It touches every crate, so nothing else may be unlanded.

For step 2 of the order of work, functions that host reminders and topics with the silo's tasks are written: `reminders_by` and `ScannerJob` in e934cd45 on `201-engine-reminders`, `topic_by` and `subscriber_by` in aa151302 on `201-engine-topics`. They land with the kinds that use them.

## What this rests on

- **Run in a miniature of the engine**, which has no spawner grain, on stable Rust: points 1 to 4 and 6 together, on tokio, on one thread, and on embassy. 200 silos started, used and stopped on each, some with a turn that never ends; the heap did not grow over the last 180.
- **Run in the real engine:** grains with only the local handler trait, stateless, virtual, stored, pinned and in pools, on a silo of many threads that `silo!` wrote, and a virtual and a pinned one on silos written by hand. So did a pinned grain that sends the outcome of a call on with `LocalCallInto`. The engine's own grains, among them those of reminders, topics and channels, have only that trait too. A user's store for reminders or topics that has only it was not tried on several threads.
- **Run in the real engine:** two silos on two threads as in the two-core case, over a pair of rings with four slots and the fixed directory. The second was started and drained three times, still leaked, and calls went both ways each time. It knew the other's run from a shared word instead of a greeting, and what is said above of its end was not run. Embassy's channels need room for as many calls as are made at once: with the default of 8, some of a first burst of 64 were refused.
- **Not run:** the UART, the examples above as written.

rustc can fail to prove a generic future `Send` ("implementation of `Send` is not general enough") when a type such as `Box<dyn FnOnce()>` is itself a type parameter there. Wrapping it in a struct cures it. The miniature met this; the engine has not so far.

Whether `silo!` lowers rustc's memory for a test binary (item 215) was not measured. The engine is still compiled for each silo type, so little should change either way.
