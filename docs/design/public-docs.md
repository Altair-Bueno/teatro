# Public documentation

A newcomer who opens the pages `cargo doc` makes finds long flat lists of names and long texts beside them (item 190 of [backlog.md](../backlog.md)). **Recommended: every crate shows modules named after what they are for, each public item has one path, the page of a module teaches and the page of an item only says what it is, and what only macros and sibling crates need is `#[doc(hidden)]`.** Nothing is released, so paths change without a grace period.

## What a basic grain needs

This is a whole grain, and all it imports:

```rust
use teatro::LocalDispatch;
use teatro::grain::Grain;
use teatro::grain::LocalHandle;
use teatro::grain::LocalQuery;
use teatro::grain::Virtual;
use teatro::interface;
use teatro::messaging::NoReply;
use teatro::placement::Anywhere;

#[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
pub trait LampApi {
    fn switch(on: bool);
    #[query]
    fn lit() -> bool;
}

#[derive(Default, LocalDispatch)]
pub struct Lamp(bool);

impl Grain for Lamp {
    type Interface = LampApi;
    type Error = NoReply;
}

impl Virtual for Lamp {}

impl<C> LocalHandle<Switch, C> for Lamp {
    async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
        self.0 = on;
        Ok(())
    }
}

impl<C> LocalQuery<Lit, C> for Lamp {
    async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
        Ok(self.0)
    }
}
```

So it takes two macros, four traits, a placement and an error, out of the 45 names at the root today. A grain that talks to others adds `GrainId` and `Activation` from `grain`, and `LocalMessenger`, `LocalCaller` or `LocalCallInto` from `messaging`. One that uses hardware of its silo adds `LocalForKey` or `LocalOnSilo` from `placement`. One that skips saves adds `persistence`. One with reminders or topics adds `system::reminder` or `system::topic`. The grains of `examples/cloud-to-things` need nothing else.

## What `teatro` shows

The root holds its text, with the grain above, the five macros (`interface`, `Dispatch`, `LocalDispatch`, `Interfaces`, `Message`) and these modules:

| Module                                           | From          | For                                                |
| ------------------------------------------------ | ------------- | -------------------------------------------------- |
| `grain`                                          | teatro-core   | writing a grain                                    |
| `messaging`, `placement`, `persistence`, `time`  | teatro-core   | what a grain asks of its context                   |
| `system`, with a module per kind of system grain | teatro-system | reminders, topics, stores, and what backends serve |
| `wire`, `runtime`                                | teatro-core   | writing a codec, a backend or a runtime            |

- Modules are re-exported whole, each with `#[doc(inline)]`, so their text is written once, in the crate that has the items. Without that attribute rustdoc only prints a link, as it does for `system` today.
- `teatro` keeps teatro-core and teatro-system whole, so a user, a backend and an engine all depend on it alone. What a user adds are the crates that are a choice: teatro-silo, a binding such as teatro-tokio, a codec, a store, and teatro-test for tests.
- The feature `testing` goes, as the owner decided. Its users take teatro-test as a dev-dependency: teatro-silo, teatro-macros, teatro-etcd, teatro-nats, teatro-turso, and `api`, `cloud` and `edge` of the example.
- The feature `macros` goes too, and the macros are always there. teatro-system uses teatro-macros without asking, so leaving the feature out saves no build time today.

**One path per item.** An item is found in its module and not at the root as well. Tokio does the same, with `spawn` as its only exception. Rejected: the names of a basic grain at the root, since the page on grains would then explain traits that are listed elsewhere, and with both paths a reader meets two spellings of each. The advice of `effective-rust` to keep modules private and re-export main types at the root suits crates with a handful of types: a crate with at most about twenty names stays flat.

## Modules and their items

An item that is not listed as hidden is visible. A hidden one stays `pub`, because generated code, a sibling crate or a public bound names it.

### teatro-core

| Module               | Items                                                                                                                                                                                                             |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `grain`              | `Accepts`, `Activated`, `Activation`, `Grain`, `GrainId`, `GrainInterface`, `Handle`, `Interfaces`, `LifecycleApi`, `LocalHandle`, `LocalQuery`, `Message`, `Pinned`, `Query`, `Receives`, `Stateless`, `Virtual` |
| `messaging`          | `CallError`, `CallInto`, `Caller`, `LocalCallInto`, `LocalCaller`, `LocalMessenger`, `Messenger`, `NoReply`, `Outcome`, `Undelivered`                                                                             |
| `placement`          | `Anywhere`, `Capability`, `ForKey`, `LocalForKey`, `LocalOnSilo`, `NextTo`, `OnSilo`, `Placement`, `Remote`, `SameAs`, `SiloOnly`, `SingleActivation`, `Worker`                                                   |
| `persistence`        | `ChannelId`, `Persist`, `Persistence`, `Settled`                                                                                                                                                                  |
| `time`               | `Clock`                                                                                                                                                                                                           |
| `wire`               | `Acknowledgement`, `Catalog`, `Codec`, `Crosses`, `Decode`, `DecodeError`, `Encode`, `Fingerprint`, `InterfaceId`, `MessageInfo`, `Reach`                                                                         |
| `runtime`            | `Access`, `Capabilities`, `Dispatch`, `LocalDispatch`, `Mailboxes`, `Respond`, `activated`, and the rules every runtime follows                                                                                   |
| hidden, in `runtime` | `After`, `Also`, `Declared`, `DecodeMail`, `DecodeRequest`, `Decodes`, `Embed`, `EncodeMail`, `EncodeRequest`, `First`, `Holds`, `LocalServe`, `Pick`, `Reads`, `Serve`, `Writes`                                 |

The hidden ones are what the macros generate and what engines read from it. No example names one but in a bound of its silo's code, and hiding does not stop that.

`grain.rs` holds both sides today. The machinery moves to a private module that `runtime` re-exports, or `pub mod grain` would show it.

### teatro-system

| Module      | Items                                                                                                                                                                                                                                 |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `reminder`  | `LocalSetReminder`, `ReminderName`, `Schedule`, `SetReminder`, `SetReminderApi`, `Start`, `Stop`                                                                                                                                      |
| `topic`     | `Delivery`, `LocalSubscriptions`, `Publish`, `Subscribe`, `SubscribersApi`, `Subscriptions`, `Topic`, `TopicApi`, `Unsubscribe`                                                                                                       |
| `store`     | `Clear`, `Conflict`, `ETag`, `Load`, `Save`, `Saved`, `Scan`, `ScanApi`, `ScanCursor`, `ScanPage`, `StoreApi`                                                                                                                         |
| `spawn`     | `Spawn`, `SpawnApi`                                                                                                                                                                                                                   |
| `directory` | `Advertise`, `Claim`, `ClaimNumber`, `Claimed`, `DirectoryApi`, `Eligible`, `Hosting`, `Leave`, `Locate`, `Located`, `Presence`, `Release`, `Renew`, `Silos`, `Superseded`, `Term`                                                    |
| `link`      | `Continuation`, `DEFAULT_FRAME_LIMIT`, `Fate`, `Frame`, `Header`, `IngressApi`, `Kind`, `LinkApi`, `Loss`, `OneWayId`, `ParseTraceContextError`, `Receive`, `Refused`, `TraceContext`, `Transmit`, `Undeliverable`, `Wanted`          |
| `log`       | `Append`, `ForgetEntries`, `Identify`, `Identity`, `Line`, `LinePage`, `Lines`, `LogApi`, `Logged`, `Read`, `Unsettled`, `Waiting`                                                                                                    |
| hidden      | all of `attempt` (`ATTEMPT`, `Attempt`, `Entry`, `Held`, `Progress`, `Unrunnable`); in `link`: `Aftermath`, `Allow`, `CallId`, `IngressApiRequest`, `Respond`, `Retry`; in `topic`: `Delist`, `Enlist`, `StreamApi`, `SubscriberType` |

Only teatro-silo names the hidden ones of `link`: they are what a router of the engine tells itself. `Frame::aftermath` returns one and is hidden with it. The other hidden ones are between the engine and its own grains.

### teatro-router

| Module          | For                                  | Items                                                                                                                                                                                                                                                |
| --------------- | ------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `authenticate`  | who a peer is                        | `Attributes`, `Authenticate`, `AuthenticateApi`, `Credentials`, `FrontName`, `Identity`, `Refused`, `Scheme`, `Subject`, `Vouched`                                                                                                                   |
| `authorize`     | what it may do                       | `Action`, `AttributeTable`, `AttributesApi`, `AuthorizeApi`, `Context`, `Decide`, `Decision`, `FindAttributes`, `Grant`, `GrantsFromSubject`, `KeyRule`, `PermitExported`, `ReplaceAttributes`, `Resource`, `Rule`, `RulePolicy`, `RulePolicyConfig` |
| `border`        | opening a silo to the outside        | `Exports`, `Reauthenticate`, `RouterConfig`, `SessionsApi`, `encoded_key`, `pin_sessions`, `reauthenticate`                                                                                                                                          |
| `local`         | a border on one thread               | `Arrived`, `LocalBorder`, `LocalBorderApi`, `LocalBorderConfig`, `LocalExports`, `pin_border`                                                                                                                                                        |
| `beyond`        | reaching grains of another domain    | `Alone`, `Beyond`, `FindRoute`, `ReplaceRoutes`, `RouteTable`, `Routes`, `RoutesApi`                                                                                                                                                                 |
| `front`         | writing a front for another protocol | `Answer`, `Border`, `ChannelsOf`, `Close`, `Inbound`, `OutsideFrame`, `Reach`, `Refresh`, `Refusal`, `Report`, `SessionKey`, `shard_of`                                                                                                              |
| hidden, `front` |                                      | `Exported`, `Reported`, which no other crate names                                                                                                                                                                                                   |

The root text is about 150 lines. Its parts on trust and on several borders go to `border`, on edges to `local`, on plugs to `authenticate` and `authorize`, on protocols to `front`.

### teatro-silo

Of its 193 root names, 94 stay visible, 96 are hidden and 3 go. The root keeps `routes!`, `local` and `shared`, whose functions host the grains.

| Module      | For                                        | Items                                                                                                                                                                                             |
| ----------- | ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `silo`      | declaring a silo and calling it            | `Awaiting`, `Client`, `Cx`, `Declined`, `LocalPending`, `Responder`, `Route`, `SendPending`, `Silo`, `SiloConfig`                                                                                 |
| `host`      | what the hosting functions take and return | `Capacity`, `Host`, `HostConfig`, `Mail`, `PoolConfig`, `Stored`, `StoredConfig`                                                                                                                  |
| `lifecycle` | starting and stopping                      | `Boot`, `DrainConfig`, `Drained`, `Fencer`, `NotStarted`, `Running`                                                                                                                               |
| `store`     | where state is kept                        | `MemoryScanner`, `MemoryStore`, `MemoryStores`, `Scans`, `Stores`                                                                                                                                 |
| `reminder`  | hosting reminders                          | `FiringConfig`, `Lookout`, `ReminderFront`, `ReminderHosts`, `Reminders`, `RemindersApi`, `RemindersConfig`, `ScanConfig`                                                                         |
| `topic`     | hosting topics                             | `Publisher`, `Stream`, `Subscribers`, `TopicBuilder`, `TopicConfig`, `TopicHosts`                                                                                                                 |
| `channel`   | persistent channels                        | `Channel`, `ChannelApi`, `Pacing`, `ReplayConfig`                                                                                                                                                 |
| `clock`     | what wakes reminders                       | `Clock`, `ClockApi`, `ClockConfig`, `ClockFlavor`, `Flush`, `Flushed`, `Missed`, `Sleeping`, `Slots`, `Told`, `Wake`, `WakeAt`                                                                    |
| `cluster`   | several silos                              | `Awaits`, `BufferOf`, `Cluster`, `ClusterConfig`, `CodecOf`, `FrameSize`, `Joining`, `Network`, `PeerOf`, `Sends`, `SharedRoute`, `SharedSilo`, `Standalone`, `encode_growing`, `pick_advertiser` |
| `binding`   | running on another executor                | `Binding`, `Channels`, `Flavor`, `Local`, `LocalDriver`, `LocalTask`, `LocalTasks`, `Recv`, `Refused`, `SendChannels`, `SendTask`, `Shared`, `Spawn`, `SpawnLocal`, `Spawner`, `fatal`            |
| `seed`      | the randomness of a silo                   | `Domain`, `Draws`, `Seed`                                                                                                                                                                         |
| `trace`     | OpenTelemetry, as today                    |                                                                                                                                                                                                   |

- **Go:** `activated`, which `teatro::runtime` has, and `Loss` and `Undeliverable`, which `teatro::system::link` has.
- **Hidden:** all other names. Most are in the bounds of the hosting functions or of `Cx`, so they cannot be private. `routes!` names `Through`, `LookoutApi` and `FanoutApi`. Each is marked where it is written, and `activator`, `pace` and `reexport` are hidden whole. Rejected: one hidden module for all of them, which moves 96 names for nothing a reader sees.
- **The conformance suite** names 15 of the hidden ones, such as `Envelope`, `Resolver` and `Firing`, mostly in bounds of its own silo. That keeps the decision that nothing is exposed for tests: they are public because of the engine's own bounds, not because of the suite.
- **Fewer bounds** would let many of the 96 be private. That is a change of the engine and not of its pages, so it is no part of this item.

The root text of 215 lines becomes that of the modules: declaring, turns and delivery go to `silo`, what is promised and shutdown to `lifecycle`, and what moves with a grain to `store`. The long examples of `routes!` become one on `silo`, and the macro lists only its forms.

### teatro-nats

It has 16 names, but the log (item 184) and topics (item 182) take it past twenty, and its parts are independent. So it gets a module per part: `store` (`BucketError`, `NatsStore`, `ScanGrain`, `StoreConfig`, `StoreError`, `StoreGrain`), `directory` (`DirectoryConfig`, `DirectoryError`, `NatsDirectory`, `Publisher`, `Upkeep`), `link` (`LinkConfig`, `ListenError`, `NatsLink`, `NatsListener`, `Peer`), then `log` and `topic`.

### teatro-test and the small crates

- **teatro-test** keeps at its root what every test uses: `Drive`, `Effect`, `Fired`, `Kind`, `Local`, `Ran`, `Shared`, `Slot`, `Stage`, `StageCx`, `Turn`. A module `wire` takes `CodecCheck`, `Encodings`, `Unchecked` and `WireCatalog`, with the text on pinning the wire. Hidden there: `Carries`, `CarriesMail`, `CarriesRequest`, `CodecPlacement`.
- **teatro-tokio and teatro-embassy** no longer re-export `MemoryStore` and `MemoryStores`, which have their path in teatro-silo.
- **teatro-tokio, teatro-embassy, teatro-etcd, teatro-turso, teatro-tonic, teatro-serde, teatro-postcard, teatro-router-http, teatro-router-token, teatro-router-certificate and teatro-router-tonic** stay flat: each has under twenty names, and one purpose.
- **teatro-conformance, teatro-bench and the fixtures** are for this repository, and are left out.

## What the macros show

The page of an interface with two messages lists 15 impls of its own, most with long bounds. Three tell its reader something.

| Generated by                | Stays                                                                                        | Gets `#[doc(hidden)]`                                                                                                                            |
| --------------------------- | -------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `#[interface]`              | the type, a struct per message and its `Message`, `GrainInterface`, `Accepts` and `Receives` | the impls of `Serve`, `LocalServe`, `DecodeRequest`, `EncodeRequest`, `Decodes`, `Catalog`, `Holds`, `From` for the mailbox, `Debug` of the type |
| `Dispatch`, `LocalDispatch` |                                                                                              | the impl, and the `Handle` adapters of `reads(..)`: the author's own `Query` stays                                                               |
| `Interfaces`                |                                                                                              | the impl                                                                                                                                         |
| `Message`                   | the impl, which shows the reply                                                              |                                                                                                                                                  |
| `routes!`                   | `Route`, the list of what a silo serves                                                      |                                                                                                                                                  |

- The attribute goes on each generated impl. Tried with rustdoc: an impl disappears when it or its trait carries the attribute, but not when the trait merely lives in a hidden module.
- Nothing generated can become private. The mailbox enum is the `Request` of a public trait and tests name it, so it stays hidden as it is. Hiding breaks no use from another module or crate.
- Generated code names `teatro::…` or the crate given by `crate = …`. teatro-core has the same module names, so one set of paths serves both.

## Rules for the texts

| Page            | Holds                                                                                                                      | Length, without code          |
| --------------- | -------------------------------------------------------------------------------------------------------------------------- | ----------------------------- |
| crate           | what it is for, one complete example, which module to open for what, its features                                          | up to 300 words               |
| module          | how its items are used together: a section per kind or task, each with an example, then the promises and limits they share | as long as it takes, to 1,500 |
| item            | one sentence, what is special about it, `# Errors` and `# Panics` where they apply, a link to the section of its module    | up to 100 words               |
| field or method | what it does, its unit and its default                                                                                     | one to three sentences        |

- **One place per fact.** What holds for two items is written in their module and linked from both. The `shared` function has the text and the `local` one links to it, as today.
- **An item has an example only when it is used alone**, such as `Schedule`. For the rest the example is that of the module.
- **Why it was built so** goes to HACKING.md or decisions.md, not to rustdoc. The rules a runtime follows stay in `runtime`, since people write runtimes from them.
- **Links** are intra-doc links to the item, or to a heading of the module, such as `crate::grain#stateless-grains`. A renamed heading breaks such a link in silence, so headings are kept short and stable.
- **Examples compile.** `no_run` where one needs a network or a disk, `compile_fail` where that is the point, never `ignore`. Lines a reader does not need are hidden with `#`. An example writes `teatro::…`, so teatro-core and teatro-system get `teatro` as a dev-dependency.

All 11 `ignore` blocks of the crates above can go: the six of teatro-macros, the four of teatro-router and the one of teatro-router-token become doctests, since those crates have the dependencies they need or gain a dev-dependency on teatro. Of teatro-test's four, two run and the two with `insta` become `no_run`, as a snapshot would write files. The one of teatro-turso becomes `no_run`. The workspace is on edition 2024, which builds the doctests of a crate as one program, so each costs little. Each `compile_fail` is still built alone, so new ones need a reason.

The five `ignore` blocks of teatro-silo show a line or two of `routes!` or of a topic. They go, and the examples on `silo`, `reminder` and `topic` cover them.

## Checks

- **Clippy's `too_long_first_doc_paragraph`** is turned on in the workspace's lints once the texts are done. It keeps the lists on module pages short.
- **`mise run lint` refuses ` ```ignore `** in the libraries, with one `rg`.
- `missing_docs`, `unnameable_types` and `check-docs` with warnings denied exist already, and find an item that lost its place or a broken link.
- Rejected for now: a listing of the public API in the repository, by `cargo-public-api`. It needs a nightly toolchain, and every change would touch it. It pays off with the first release. Also rejected: a limit on names per root, which a review sees.

## Pieces

Moves and texts are separate commits, so that a review of a move only looks for a lost item. A move must not touch the files that import from it, as item 165 holds many of them. So a crate that moves its items keeps the old names at its root as `#[doc(hidden)] pub use`, until the last piece removes them.

| Piece                      | Files                                                                                                    | Starts                                              |
| -------------------------- | -------------------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| 1. core, moves             | `teatro-core/src`                                                                                        | now                                                 |
| 2. system, moves           | `teatro-system/src`                                                                                      | now                                                 |
| 3. macros, hiding          | `teatro-macros/src`                                                                                      | now                                                 |
| 4. router, moves           | `teatro-router`, `teatro-router-*` and `cloud-silo` of the example, without old names                    | now                                                 |
| 5. teatro-test             | `teatro-test`: `wire`, then texts                                                                        | once `testing` is gone                              |
| 6. `teatro`                | `teatro`, and `macros` out of every `Cargo.toml`                                                         | after 1 and 2, once `testing` is gone               |
| 7. core, texts             | `teatro-core/src`, `teatro/src/lib.rs`                                                                   | after 6                                             |
| 8. system, texts           | `teatro-system/src`                                                                                      | after 6                                             |
| 9. macros, paths and texts | `teatro-macros/src`                                                                                      | after 3 and 6                                       |
| 10. router, texts          | `teatro-router/src`, `teatro-router-token/src`                                                           | after 4                                             |
| 11. small crates, texts    | the sources of the other flat crates                                                                     | now                                                 |
| 12. silo, first moves      | `binding.rs` split into `binding` and `silo`, `host.rs`, `store.rs`, `stored.rs`, `seed.rs`, `config.rs` | now; only `lib.rs` is shared with item 165          |
| 13. silo, other moves      | `activator`, `clock`, `cluster`, `reminder`, `topic`, `channel`, `lookout.rs`                            | after 165                                           |
| 14. silo, texts            | `silo`, `host`, `lifecycle`, `store`, `binding`, `seed`, then the modules of 13                          | after 6 and 12, then after 13 and items 182 and 183 |
| 15. nats, moves and texts  | `teatro-nats/src`                                                                                        | after 184                                           |
| 16. the old names          | imports of the whole workspace, by a script from the tables above; the lint and the check                | last, when nothing else is being built              |

Pieces 1 to 4, 11 and 12 share no file with each other, and neither do 7 to 10. What is decided here goes to [decisions.md](../decisions.md) with piece 6.

## Sample: the page of the module `grain`

This is the text at the head of `grain.rs` in teatro-core. Its examples use teatro-silo and teatro-tokio as dev-dependencies. The names are those of the new modules, so the builder of piece 7 is the first to compile it.

````markdown
Grains: the actors of teatro, and the messages they take.

A grain is a value that handles one message at a time. You address it by its
interface and a key ([`GrainId`]), never by where it runs. There are three
kinds. They share the traits of this module, and differ in who creates them
and whether they are stored:

| Kind                           | Created                   | Stored | Use it for                   |
| ------------------------------ | ------------------------- | ------ | ---------------------------- |
| [virtual](#virtual-grains)     | when first addressed      | yes    | state with a key             |
| [stateless](#stateless-grains) | for each request          | no     | entry points that ask others |
| [pinned](#pinned-grains)       | by its silo, as it starts | no     | hardware, sockets, secrets   |

# Writing a grain

Declare the interface with [`interface`](macro@crate::interface), which makes
a struct of every method. Implement [`Grain`] and the trait of its kind, then
one handler per message: [`LocalHandle`] for those that change the grain and
[`LocalQuery`] for those that only read it. Derive `LocalDispatch`.

A handler that succeeds answers its caller. One that returns `Err` leaves the
caller without a reply. Bounds on the context `C` say what a handler needs,
such as calling another grain, and a silo that cannot offer it does not
compile.

[`Handle`], [`Query`] and the derive `Dispatch` are the same for grains whose
futures are `Send`. Take those for an executor of several threads, and the
`Local` ones for a single thread.

# Virtual grains

A [`Virtual`] grain exists for every key. Its first message activates it, and
it retires when idle. The value is its state: it starts from [`Default`], is
saved after each write turn, and is loaded again wherever it is next needed.

```
use teatro::LocalDispatch;
use teatro::grain::{Grain, LocalHandle, LocalQuery, Virtual};
use teatro::interface;
use teatro::messaging::NoReply;
use teatro::placement::Anywhere;

#[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
pub trait LampApi {
    fn switch(on: bool);
    #[query]
    fn lit() -> bool;
}

#[derive(Default, LocalDispatch)]
pub struct Lamp(bool);

impl Grain for Lamp {
    type Interface = LampApi;
    type Error = NoReply;
}

impl Virtual for Lamp {}

impl<C> LocalHandle<Switch, C> for Lamp {
    async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
        self.0 = on;
        Ok(())
    }
}

impl<C> LocalQuery<Lit, C> for Lamp {
    async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
        Ok(self.0)
    }
}
```

At most one activation of a key runs at a time, so its interface needs a
placement that promises that, such as `Anywhere`. The state is saved even when
a write turn fails: change it only once you know the outcome. To skip or delay
a save, see [`persistence`](crate::persistence).

Every virtual grain has a store. `host_stored` hosts the two together. With
`host_virtual` you host and route the store yourself, for example to share it.
Whether the state follows a grain to another silo depends on that store.

# Stateless grains

A [`Stateless`] grain is made for one request and dropped after it. Many run
at once, on the silo of their caller. It only answers queries, and its
interface is placed `Worker`.

```
# use teatro::placement::Anywhere;
# #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
# pub trait LampApi {
#     #[query]
#     fn lit() -> bool;
# }
use teatro::LocalDispatch;
use teatro::grain::{Grain, GrainId, LocalQuery, Stateless};
use teatro::interface;
use teatro::messaging::{LocalCaller, NoReply};
use teatro::placement::Worker;

#[interface(name = "doc.desk", version = 1, key = (), placement = Worker)]
pub trait DeskApi {
    #[query]
    fn is_lit(lamp: u8) -> bool;
}

#[derive(Default, LocalDispatch)]
pub struct Desk;

impl Grain for Desk {
    type Interface = DeskApi;
    type Error = NoReply;
}

impl Stateless for Desk {}

impl<C: LocalCaller<LampApi, Lit>> LocalQuery<IsLit, C> for Desk {
    async fn query(&self, IsLit { lamp }: IsLit, cx: &mut C) -> Result<bool, NoReply> {
        let reply = cx.call(&GrainId::new(lamp), Lit).await;
        Ok(reply.map_err(|_undelivered| NoReply)?.await?)
    }
}
```

This is the place to wait for other grains. A virtual grain that waits in a
write turn blocks its key, and waits for the whole timeout if the call comes
back to it: see [`messaging`](crate::messaging).

# Pinned grains

A [`Pinned`] grain is a value you build and hand to the silo, with what it
owns: a bus, a socket, a key. It is never stored, and lives as long as its
silo. Placed `SiloOnly` it is a capability, which only grains of its own silo
can ask for.

```
use teatro::LocalDispatch;
use teatro::grain::{Grain, LocalHandle, Pinned};
use teatro::interface;
use teatro::messaging::NoReply;
use teatro::placement::SiloOnly;

#[interface(name = "doc.bus", version = 1, key = u8, placement = SiloOnly)]
pub trait BusApi {
    #[silo_only]
    fn write(level: u8);
}

#[derive(Default, LocalDispatch)]
pub struct Bus {
    written: Vec<u8>,
}

impl Grain for Bus {
    type Interface = BusApi;
    type Error = NoReply;
}

impl Pinned for Bus {}

impl<C> LocalHandle<Write, C> for Bus {
    async fn handle(&mut self, Write { level }: Write, _: &mut C) -> Result<(), NoReply> {
        self.written.push(level);
        Ok(())
    }
}
```

You choose how many there are as you host it:

- `pin` takes one grain per key, such as one per bus.
- `pin_all` takes one grain that serves every key, such as a database.
- `pool` runs up to `PoolConfig::members` of them per key, for work that takes
  long. They are built with [`Default`], and an idle one takes the next
  request, so no two requests need reach the same one.

# Hosting them

A silo has one field per interface and names it in `routes!`. The functions of
`teatro_silo::local` host grains that stay on one thread, and those of
`teatro_silo::shared` the others.

```
# use teatro::LocalDispatch;
# use teatro::grain::{Grain, Pinned, Stateless, Virtual};
# use teatro::messaging::NoReply;
# use teatro::placement::{Anywhere, SiloOnly, Worker};
# #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
# pub trait LampApi {}
# #[teatro::interface(name = "doc.desk", version = 1, key = (), placement = Worker)]
# pub trait DeskApi {}
# #[teatro::interface(name = "doc.bus", version = 1, key = u8, placement = SiloOnly)]
# pub trait BusApi {}
# #[teatro::interface(name = "doc.signer", version = 1, key = (), placement = SiloOnly)]
# pub trait SignerApi {}
# #[derive(Default, LocalDispatch)]
# pub struct Lamp;
# #[derive(Default, LocalDispatch)]
# pub struct Desk;
# #[derive(Default, LocalDispatch)]
# pub struct Bus;
# #[derive(Default, LocalDispatch)]
# pub struct Signer;
# impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
# impl Grain for Desk { type Interface = DeskApi; type Error = NoReply; }
# impl Grain for Bus { type Interface = BusApi; type Error = NoReply; }
# impl Grain for Signer { type Interface = SignerApi; type Error = NoReply; }
# impl Virtual for Lamp {}
# impl Stateless for Desk {}
# impl Pinned for Bus {}
# impl Pinned for Signer {}
use std::num::NonZeroUsize;

use teatro::system::spawn::SpawnApi;
use teatro_silo::binding::LocalTask;
use teatro_silo::cluster::Standalone;
use teatro_silo::host::{Host, HostConfig, PoolConfig, Stored, StoredConfig};
use teatro_silo::lifecycle::Boot;
use teatro_silo::local;
use teatro_silo::silo::{Silo, SiloConfig};
use teatro_silo::store::MemoryStores;
use teatro_tokio::TokioLocal;

struct Node {
    binding: TokioLocal,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    lamps: Stored<Lamp, Self>,
    desks: Host<DeskApi, Self>,
    buses: Host<BusApi, Self>,
    signers: Host<SignerApi, Self>,
}

impl Silo for Node {
    type Binding = TokioLocal;
    type Cluster = Standalone;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<LocalTask> => spawner,
    stored LampApi = Lamp => lamps,
    DeskApi => desks,
    BusApi => buses,
    SignerApi => signers,
});

fn node(boot: &mut Boot<Node>, binding: TokioLocal) -> Node {
    let config = HostConfig::default;
    let four = PoolConfig::builder().members(NonZeroUsize::new(4).unwrap()).build();
    Node {
        binding,
        config: SiloConfig::default(),
        // Starts the activations of the virtual and stateless grains.
        spawner: local::spawner(boot, config()),
        lamps: local::host_stored(boot, StoredConfig::default(), MemoryStores),
        desks: local::host_stateless::<Desk, _>(boot, config()),
        buses: local::pin(boot, config(), [(1, Bus::default()), (2, Bus::default())]),
        signers: local::pool::<Signer, _>(boot, four, [()]),
    }
}
```

`teatro_silo::lifecycle` shows how to start the silo and call its grains.

# Rules all grains share

- A panic in a grain ends the process, as the grain may be left half changed.
  Return an error instead.
- Queries of one grain run side by side. A write turn runs alone.
- A grain that asks for [`Activated`] gets it before any other message, except
  a stateless one, which never does.
- A grain may take messages that are not in its interface, such as its own
  reminders: see [`Interfaces`].
````

## Sample: the page of an item

`Virtual` has two sections of text, a long example that must not compile, and a method whose text is longer than that of the trait. **Before:**

```rust
/// A grain activated on demand and resumable on another silo.
///
/// The grain value is its persisted state: there is no other in-memory state.
/// A grain never stored before starts from [`Default`]. After every
/// [`LocalHandle`] turn, `Ok` or `Err`, the runtime saves the value: a
/// handler that must not change state on failure leaves it untouched until
/// it knows the outcome. A turn that succeeds may skip or defer its save
/// through [`Persist`](crate::Persist). [`LocalQuery`] turns never save.
///
/// A silo can host the grain only if its context provides every capability
/// the handlers ask for, which is checked when the silo registers the grain.
///
/// Its interface must be placed with a [`SingleActivation`] placement, so a
/// stored grain is never activated twice:
///
/// (an example of 25 lines that does not compile)
pub trait Virtual: Grain<Interface: GrainInterface<Placement: SingleActivation>> + Default {
    /// Where the grain keeps which messages of persistent channels it
    /// settled: `None`, the default, when it keeps that nowhere and so runs
    /// none.
    ///
    /// A grain that hands out a [`Settled`] does so in every state, its
    /// [`Default`] included, and stores it with the rest of its value. The
    /// runtime alone changes it, and takes it out before every write turn, so
    /// a handler finds it empty and what it leaves there is dropped: one that
    /// sets the whole grain back to its [`Default`] does not lose it. A turn
    /// that asks for [`Persistence::Clear`](crate::Persistence::Clear) does not
    /// either, as described there.
    ///
    /// So each message takes effect once in the grain's state. What a turn did
    /// outside its grain, such as the messages it sent, is repeated when its
    /// save failed or its silo crashed: a receiver that must not count it twice
    /// needs an id of its own in the message, even behind a persistent channel,
    /// which stores the repeat as a new message.
    fn settled(&mut self) -> Option<&mut Settled> {
        None
    }
}
```

**After:**

```rust
/// A grain that exists for every key, and whose value is its stored state.
///
/// It is activated by its first message, from [`Default`] if it was never
/// stored, and saved after every write turn. Its interface needs a placement
/// that allows one activation per key, a [`SingleActivation`].
///
/// See [virtual grains](crate::grain#virtual-grains) for an example.
pub trait Virtual: Grain<Interface: GrainInterface<Placement: SingleActivation>> + Default {
    /// Where the grain keeps which messages of persistent channels it
    /// settled. `None`, the default, means that it takes none.
    ///
    /// Hand out the same field in every state, and leave it to the runtime:
    /// see [persistent channels](crate::persistence#persistent-channels).
    fn settled(&mut self) -> Option<&mut Settled> {
        None
    }
}
```

The example that must not compile moves to `SingleActivation`, whose rule it shows. The saves are told in the module, and the text on `settled` in `persistence`, beside `Settled`.
