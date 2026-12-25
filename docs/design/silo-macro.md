# `silo!` and silos that end

How a user puts a silo together, writes a grain and calls it, and how a silo leaves the process again. Backlog items 202 and 203 build what is left of it; each stays there until it is built.

The owner decided the six points marked **decided**. The rest was settled from [vision.md](../vision.md) and may be changed until it is built.

## What was decided

1. **Decided:** one `silo!` replaces the handwritten struct, `impl Silo` and `routes!`. A message to a grain that the silo does not host still does not compile. (203)
2. **Decided:** a silo is not leaked. It can be started, stopped and started again, and its memory comes back. (202)
3. **Decided:** one handler trait and one query trait, written as `async fn` where they await. (built)
4. **Decided:** a typed reference, the same outside a silo and inside a grain. (built)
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
        stocks: stored StockApi => Stock in TursoStore through outbox,
        database: pinned DatabaseApi => Database,
        log: pinned LogApi => MessageLog,
        outbox: channel in Postcard,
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

What the macro writes can be written by hand, and stays public and documented: also the tasks of the grains, which `tasks!` writes. A silo that hosts pinned grains on a second executor says `on local` in their fields, and its `stop` ends the tasks on both.

Three limits:

- The macro names the interface beside the grain. It cannot take it from the grain: for two grains of another crate rustc reports conflicting implementations (E0119).
- A grain's future is only checked to be `Send` where a silo hosts it. The error points at the handler's line, but a crate of grains needs a silo in its tests to see it.
- Library code that is generic over the silo and starts `Send` tasks itself, as the links of tonic and NATS do, keeps its `SharedSilo` bounds.

## Stopping and starting again

How a stopped silo is to give its memory back is in [silo-memory.md](silo-memory.md) (202).

## Two chips over a UART

Two silos on the cores of one chip are built: see the module `cores` of teatro-embassy, which has an example, and `fixed` of teatro-silo for the directory. That directory serves two chips on a wire as well. The link over the wire is not built, and pins, DMA and interrupts stay the user's. Against `LinkApi` as it is:

|                        | Rings in shared memory, as built                                  | UART                                                                      |
| ---------------------- | ----------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `Transmit`             | hands the frame to a task beside the silo; refuses without a peer | the same                                                                  |
| Frames without receipt | as many as the engine lets out, since the reader empties the ring | the same, if the reader empties its buffer in time; else a window         |
| How a frame is settled | a receipt that names its number, in a second ring                 | the same on the wire; a lost receipt means `Unknown`                      |
| Who reads, who wakes   | a task beside the silo, woken by the channel's waker              | a task beside the silo, woken by the DMA's idle interrupt                 |
| Framing                | none                                                              | COBS and a checksum; a damaged frame is dropped and its receipt stays out |
| The frame              | the buffer moves, as both cores share an allocator and one image  | bytes, encoded whole                                                      |

A link that does limit its frames without a receipt needs separate places for requests, for outcomes and for replies. A request or an outcome for a full grain keeps its place until the grain has room, and the reply that makes that room would wait behind it.

Keys and messages are encoded in both. Passing them as values between two cores of one image needs typed doors between silos, which [silo-groups.md](silo-groups.md) plans.

Grains that either silo may host need a table of claims on the one that is always on: a later step, once somebody wants it.

## Replies in the platform's own answer

Built (210): see "The reply to a call may travel in the transport's own answer to it" in [decisions.md](../decisions.md), and the module `link` of teatro-system.

## Order of work

Each piece lands alone, and `sweep` stays whole after each.

1. The rest of `silo!` over today's engine (203).
2. The steps of [silo-memory.md](silo-memory.md) (202). The largest and least certain piece.

On today's engine a silo that starts again and again, as one of two cores does, needs 202 to give all its memory back.

**For existing users**, `Boot`, `routes!` and `Box::leak` give way to `silo!` and stay for silos written by hand; `&'static` silos become a running silo and its clients.

## What this rests on

- **Run in a miniature of the engine**, which has no spawner grain, on stable Rust: points 1 to 4 and 6 together, on tokio, on one thread, and on embassy. 200 silos started, used and stopped on each, some with a turn that never ends; the heap did not grow over the last 180.
- **Run in the real engine:** grains with one handler trait, stateless, virtual, stored, pinned and in pools, on a silo of many threads that `silo!` wrote, and a virtual and a pinned one on silos written by hand. The virtual ones also set reminders, subscribe to topics and take messages of a persistent channel. A pinned one sends the outcome of a call on with `CallInto`. The engine's own grains, among them those of reminders, topics and channels, have only that trait too.
- **Not run:** a link over a UART, the examples above as written.

rustc can fail to prove a generic future `Send` ("implementation of `Send` is not general enough") when a type such as `Box<dyn FnOnce()>` is itself a type parameter there. Wrapping it in a struct cures it. The miniature met this, and so did the engine: a virtual grain on a silo of several threads cannot hand such a box to `cx.blocking`, nor a closure that holds one, but can hand over a closure that calls a method of the struct. One that calls the field captures the box alone.

Whether `silo!` lowers rustc's memory for a test binary (item 215) was not measured. The engine is still compiled for each silo type, so little should change either way.
