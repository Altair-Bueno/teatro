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

## Checks

- **Clippy's `too_long_first_doc_paragraph`** is turned on in the workspace's lints once the texts are done. It keeps the lists on module pages short.
- **`mise run lint` refuses ` ```ignore `** in the libraries, with one `rg`.
- `missing_docs`, `unnameable_types` and `check-docs` with warnings denied exist already, and find an item that lost its place or a broken link.
- Rejected for now: a listing of the public API in the repository, by `cargo-public-api`. It needs a nightly toolchain, and every change would touch it. It pays off with the first release. Also rejected: a limit on names per root, which a review sees.

## Pieces

Moves and texts are separate commits, so that a review of a move only looks for a lost item. A move must not touch the files that import from it, as item 165 holds many of them. So a crate that moves its items keeps the old names at its root as `#[doc(hidden)] pub use`, until the last piece removes them.

| Piece                      | Files                                                                                     | Starts                                 |
| -------------------------- | ----------------------------------------------------------------------------------------- | -------------------------------------- |
| 1. core, moves             | `teatro-core/src`                                                                         | now                                    |
| 2. system, moves           | `teatro-system/src`                                                                       | now                                    |
| 3. macros, hiding          | `teatro-macros/src`                                                                       | now                                    |
| 4. router, moves           | `teatro-router`, `teatro-router-*` and `cloud-silo` of the example, without old names     | now                                    |
| 5. teatro-test             | `teatro-test`: `wire`, then texts                                                         | once `testing` is gone                 |
| 6. `teatro`                | `teatro`, and `macros` out of every `Cargo.toml`                                          | after 1 and 2, once `testing` is gone  |
| 7. core, texts             | `teatro-core/src`, `teatro/src/lib.rs`                                                    | after 6                                |
| 8. system, texts           | `teatro-system/src`                                                                       | after 6                                |
| 9. macros, paths and texts | `teatro-macros/src`                                                                       | after 3 and 6                          |
| 10. router, texts          | `teatro-router/src`, `teatro-router-token/src`                                            | after 4                                |
| 11. small crates, texts    | the sources of the other flat crates                                                      | now                                    |
| 12. the old names          | imports of the whole workspace, by a script from the tables above; the lint and the check | last, when nothing else is being built |

Pieces 1 to 4 and 11 share no file. So do 7 to 10. What is decided here goes to [decisions.md](../decisions.md) with piece 6.
