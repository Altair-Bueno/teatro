# teatro

A virtual actor framework for Rust, from a cloud cluster to a microcontroller.

You write a **grain**: state behind a key that handles one message at a time. Callers address a grain by its interface and key. A silo hosts grains. Nobody creates a virtual grain: its silo starts it when a message arrives.

> [!WARNING]
> teatro is experimental and has had no security audit. It is a research and learning project: its API, wire format and stored data may change at any time.

> [!IMPORTANT]
> The silos of one cluster trust each other. Protect the links between them, and put peers you do not trust behind [teatro-router](crates/teatro-router/src/lib.rs).

## Hello, world

teatro is not published yet, so use it from git. It needs Rust 1.100 or later.

```toml
[dependencies]
teatro = { git = "https://github.com/Altair-Bueno/teatro" }
teatro-silo = { git = "https://github.com/Altair-Bueno/teatro" }
teatro-tokio = { git = "https://github.com/Altair-Bueno/teatro" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
use core::error::Error;
use core::future::{Future, ready};

use teatro::Dispatch;
use teatro::grain::{Activation, Grain, Handle, Query, Virtual};
use teatro::messaging::NoReply;
use teatro::placement::Anywhere;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::Stored;
use teatro_silo::store::MemoryStores;
use teatro_tokio::Tokio;

// What callers know of a `Hello` grain: its key is the name it greets, and
// these are the messages it takes.
#[teatro::interface(name = "example.hello", version = 1, key = String, placement = Anywhere)]
pub trait HelloApi {
    fn greet() -> String;

    #[query]
    fn greetings() -> u64;
}

// One greeter per name. Its fields are what the silo stores for it.
#[derive(Debug, Default, Clone, Dispatch)]
pub struct Hello {
    greetings: u64,
}

impl Grain for Hello {
    type Interface = HelloApi;
    type Error = NoReply;
}

// A virtual grain: addressing a name is enough for its grain to exist.
impl Virtual for Hello {}

impl<C> Handle<Greet, C> for Hello
where
    C: Activation<Interface = HelloApi>,
{
    // `&mut self` needs no lock: a grain runs one such turn at a time.
    fn handle(&mut self, _: Greet, cx: &mut C) -> impl Future<Output = Result<String, NoReply>> {
        self.greetings += 1;
        let name = cx.id().key();
        let number = self.greetings;
        ready(Ok(format!("Hello, {name}! This is greeting #{number}.")))
    }
}

// Turns that only read take `&self`.
impl<C> Query<Greetings, C> for Hello {
    fn query(&self, _: Greetings, _: &mut C) -> impl Future<Output = Result<u64, NoReply>> {
        ready(Ok(self.greetings))
    }
}

teatro_silo::silo! {
    // The silo runs the grains' turns on tokio.
    struct Node on Tokio {
        // The `Hello` grains, and the store of their state: here, memory.
        hellos: stored HelloApi => Hello in MemoryStores,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let node = Node {
        hellos: Stored::new(MemoryStores),
    };
    let running = node.start(Tokio::current()?)?;

    let greeting = running.client().grain::<HelloApi>("Alice").greet().await?;
    println!("{greeting}");

    // Draining lets every grain finish and save before the program ends.
    let drained = running.drain(DrainConfig::default()).await;
    assert!(drained.is_clean());
    Ok(())
}
```

### Build times

A silo compiles much generic code in your own crate. If the first build takes long, you can ask for less debug information:

```toml
[profile.dev]
debug = "line-tables-only"
```

On a silo with 10 virtual grains it took about 40 % off the compiler's work for that crate, and off the size of `target/`. A build after an edit takes about as long as before. The price: backtraces keep functions, files and lines, but a debugger no longer shows variables.

## Crates

To write and host grains:

| Crate                                              | What it is for                           |
| -------------------------------------------------- | ---------------------------------------- |
| [teatro](crates/teatro/src/lib.rs)                 | Writing grains                           |
| [teatro-silo](crates/teatro-silo/src/lib.rs)       | Hosting them                             |
| [teatro-tokio](crates/teatro-tokio/src/lib.rs)     | Running a silo on tokio                  |
| [teatro-embassy](crates/teatro-embassy/src/lib.rs) | Running a silo on embassy, without `std` |
| [teatro-test](crates/teatro-test/src/lib.rs)       | Testing one grain without a silo         |

To encode, store and connect:

| Crate                                                | What it is for                                   |
| ---------------------------------------------------- | ------------------------------------------------ |
| [teatro-postcard](crates/teatro-postcard/src/lib.rs) | A small binary codec                             |
| [teatro-serde](crates/teatro-serde/src/lib.rs)       | Any serde format as the codec                    |
| [teatro-turso](crates/teatro-turso/src/lib.rs)       | Grain state and channel logs in SQLite           |
| [teatro-tonic](crates/teatro-tonic/src/lib.rs)       | gRPC links between silos                         |
| [teatro-etcd](crates/teatro-etcd/src/lib.rs)         | The directory of a cluster in etcd               |
| [teatro-nats](crates/teatro-nats/src/lib.rs)         | State, logs, topics, directory and links on NATS |

To serve peers you do not trust:

| Crate                                                                      | What it is for                                                     |
| -------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| [teatro-router](crates/teatro-router/src/lib.rs)                           | The border of a cluster: authentication, authorization and exports |
| [teatro-router-axum](crates/teatro-router-axum/src/lib.rs)                 | Calls over HTTP with a bearer token                                |
| [teatro-router-tonic](crates/teatro-router-tonic/src/lib.rs)               | Calls from silos outside, over mutual TLS                          |
| [teatro-router-jsonwebtoken](crates/teatro-router-jsonwebtoken/src/lib.rs) | Authentication by JSON Web Token                                   |
| [teatro-router-certificate](crates/teatro-router-certificate/src/lib.rs)   | Authentication by client certificate                               |

The other crates in [crates/](crates/) are what these are built on, tested with and measured by.

## Examples

Each is in [examples/](examples/), and `cargo run -p <name>` runs most of them.

| Example                                           | Shows                                           |
| ------------------------------------------------- | ----------------------------------------------- |
| [hello-world](examples/hello-world)               | One grain on one silo                           |
| [chat-room](examples/chat-room)                   | Topics                                          |
| [stocks](examples/stocks)                         | Grains that cache and wake themselves           |
| [hashing](examples/hashing)                       | Three kinds of hosting for slow work            |
| [shopping-cart](examples/shopping-cart)           | State in SQLite behind a web server             |
| [stock-reservations](examples/stock-reservations) | A persistent channel that survives a kill       |
| [clustering](examples/clustering)                 | A cluster on NATS                               |
| [cloud-to-things](examples/cloud-to-things)       | Cloud and edge silos with a router between them |
| [embassy](examples/embassy)                       | The grain of hello-world on embassy             |

[mise.toml](mise.toml) has tasks that start what clustering and cloud-to-things need.

## Documents

- [Vision](docs/vision.md): what teatro is for and what it promises
- [Use cases](docs/use-cases.md)
- [Decisions](docs/decisions.md): why it is as it is
- [Backlog](docs/backlog.md): what is missing
- [Hacking](HACKING.md): the rules of the code, and how to work on it
- [Security](SECURITY.md)

The API is documented in rustdoc: `cargo doc --no-deps --all-features --open` builds it.

## Licence

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your choice.
