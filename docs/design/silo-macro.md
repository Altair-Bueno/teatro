# `silo!`, one handler trait, and silos that end

How a user puts a silo together, writes a grain and calls it, and how a silo leaves the process again. Backlog items 201 to 206 and 210 build it; each stays there until it is built.

The owner decided the six points marked **decided**. The rest was settled from [vision.md](../vision.md) and may be changed until it is built.

## What was decided

1. **Decided:** one `silo!` replaces the handwritten struct, `impl Silo` and `routes!`. A message to a grain that the silo does not host still does not compile. (203)
2. **Decided:** a silo is not leaked. It can be started, stopped and started again, and its memory comes back. (202)
3. **Decided:** one handler trait and one query trait, written as `async fn`, instead of a `Send` and a local one. (201)
4. **Decided:** a typed reference, the same outside a silo and inside a grain. (205)
5. **Decided:** much less setup. A lone silo with a persistent channel names a codec and no network, and joining a cluster is one call for each backend. (204)
6. **Decided:** a capability for blocking work, with a limit. On embassy it runs on the same thread, and its documentation says that this holds up everything there, lease renewals included. (206)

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
    struct Node on Tokio {
        cluster: Nats<Postcard>,
        counters: stored CounterApi => Counter in NatsStore,
    }
}

let nats = Nats::join(client, Postcard, NatsConfig::default()).await?;
let node = Node { counters: Stored::new(nats.store()), cluster: nats }.start(binding)?;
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

What the macro writes can be written by hand, and stays public and documented.

Three limits:

- The macro names the interface beside the grain. It cannot take it from the grain: for two grains of another crate rustc reports conflicting implementations (E0119).
- A grain's future is only checked to be `Send` where a silo hosts it. The error points at the handler's line, but a crate of grains needs a silo in its tests to see it.
- Library code that is generic over the silo and starts `Send` tasks itself, as the links of tonic and NATS do, keeps its `SharedSilo` bounds.

## Stopping and starting again

The binding chooses the pointer to a silo: `Arc`, `Rc`, or one of the user's. Tasks hold it strongly. Clients and whatever lies in a mailbox hold it weakly, so a client of a stopped silo is refused.

`stop` drains, ends every task at its next await, and returns once none is left. What its store kept in memory of the silo is gone, and what blocking work had begun runs on, holding nothing of the silo.

Rejected: a slot that invalidates a `&'static` (needs a lock or `unsafe`), a scoped borrow (executors want `'static` tasks), freeing a leaked box (`unsafe`).

## Two cores

A chip whose performance core runs a second silo only while the device is active:

```rust
silo! { struct Always on Embassy { cluster: Pair, lamps: virtual LampApi => Lamp, filters: remote FilterApi } }
silo! { struct Fast on Embassy { cluster: Pair, lamps: remote LampApi, filters: virtual FilterApi => Filter } }

// On the performance core, for as long as the chip runs:
loop {
    device.active().await;
    let fast = Fast { cluster: Pair::fast(&RINGS), .. }.start(binding)?;
    device.idle().await;
    fast.stop(DrainConfig::default()).await;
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

A link with few slots must keep some for replies alone. A request that was offered to a full grain keeps its slot until the grain has room, and the reply that makes that room would wait behind it. With shared slots, 63 of 64 calls made at once timed out; with two of four kept for replies, all were answered. `LinkApi` does not say so yet, and should.

Keys and messages are encoded in both. Passing them as values between two cores of one image needs typed doors between silos, which [silo-groups.md](silo-groups.md) plans.

**Directory.** The smallest one is a fixed table: each interface belongs to one of the two silos, decided when the firmware is built. It answers claims and lookups from that alone. No message crosses, and no lease can lapse, as no grain can live twice. Grains that either silo may host need a table of claims on the core that is always on: a later step, once somebody wants it.

**What the other silo sees.** The performance silo refuses new frames before it ends, and answers `Unknown` for those it had not read. While it is off, calls to its grains fail within their timeout. When it starts again it is a new incarnation, and calls reach it without anything to configure.

**What ships.** The fixed directory, and a link over a pair of rings that the user places, with a hook to wake the other core. Pins, DMA, interrupts and the UART link stay the user's.

## Replies in the platform's own answer

`LinkApi` carries frames one way, so a call over NATS takes four messages where NATS needs two. (210) It is the one trait found that holds a part down to what all platforms share.

A receiving link may ask the silo for the reply to a call it hands in. If the turn ends within a short wait (5 ms unless set), the reply travels in the platform's answer and stands for the receipt. If not, the receipt leaves alone and the reply follows as a frame, as today. So:

- declined, full and fenced are told at once, as they come before the silo takes the call;
- "taken" is told late by at most that wait, and a lost answer still means "unknown";
- a drain waits for the reply until the link has written it;
- a one-way link such as a UART changes nothing.

Rejected: several answers to one request, which NATS can and gRPC's unary calls cannot; and holding the answer for the whole turn, which hides whether a slow call was taken.

## Order of work

Each piece lands alone, and `sweep` stays whole after each.

1. Side by side: blocking work (206); a codec without a network (204); `silo!` over today's engine (203); a stop that ends every task (202); replies in the answer (210); the typed reference outside a silo (205).
2. After `silo!`: the tasks that run handlers are made by the silo, so a grain with one handler trait runs on any (201). Then the reference inside a grain (205), and joining in one call (204).
3. Crate by crate: remove the `Send` half of each grain (201).
4. The binding's pointer instead of `&'static`, in about 465 places of `teatro-silo` alone (202). The largest and least certain piece.
5. Delete the `Send` traits and give the local ones the plain names (201). It touches every crate, so nothing else runs beside it.

The two-core parts need only 202.

**For existing users**, handlers lose `+ Send` and `Local` names go; `Boot`, `routes!` and `Box::leak` give way to `silo!`; `&'static` silos become a running silo and its clients.

## What this rests on

- **Run in a miniature of the engine** on stable Rust: points 1 to 4 and 6 together, on tokio, on one thread, and on embassy. 200 silos started, used and stopped on each, some with a turn that never ends; the heap did not grow over the last 180.
- **Run in the real engine:** grains with only the local handler trait, stateless, virtual and pinned, on a silo of many threads. Pools, `call_into`, reminders, topics and channels were not tried.
- **Run in the real engine:** two silos on two threads as in the two-core case, over a pair of rings with four slots and the fixed directory. The second was started and drained three times, still leaked, and calls went both ways each time. Embassy's channels need room for as many calls as are made at once: with the default of 8, some of a first burst of 64 were refused.
- **Not run:** the UART, the answer of 210, joining in one call, the examples above as written.

rustc can fail to prove a generic future `Send` ("implementation of `Send` is not general enough") when a type such as `Box<dyn FnOnce()>` is itself a type parameter there. Wrapping it in a struct cures it. The miniature met this; the engine has not so far.

Whether `silo!` lowers rustc's memory for a test binary (item 215) was not measured. The engine is still compiled for each silo type, so little should change either way.
