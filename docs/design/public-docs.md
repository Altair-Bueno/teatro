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

So it takes two macros, four traits, a placement and an error. It is the example of the crate page of `teatro`. A grain that talks to others adds `GrainId` and `Activation` from `grain`, and `LocalMessenger`, `LocalCaller` or `LocalCallInto` from `messaging`. One that uses hardware of its silo adds `LocalForKey` or `LocalOnSilo` from `placement`. One that skips saves adds `persistence`. One with reminders or topics adds `system::reminder` or `system::topic`. The grains of `examples/cloud-to-things` need nothing else.

## Modules and their items

An item that is not listed as hidden is visible. A hidden one stays `pub`, because generated code, a sibling crate or a public bound names it.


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

The workspace is on edition 2024, which builds the doctests of a crate as one program, so each costs little. Each `compile_fail` is still built alone, so new ones need a reason.

The two `ignore` blocks of teatro-silo, in `topic/sourced.rs`, show a line or two of `routes!` and of a topic. They go too.

## Checks

- **Clippy's `too_long_first_doc_paragraph`** is turned on in the workspace's lints once the texts are done. It keeps the lists on module pages short.
- **`mise run lint` refuses ` ```ignore `** in the libraries, with one `rg`.
- `missing_docs`, `unnameable_types` and `check-docs` with warnings denied exist already, and find an item that lost its place or a broken link.
- Rejected for now: a listing of the public API in the repository, by `cargo-public-api`. It needs a nightly toolchain, and every change would touch it. It pays off with the first release. Also rejected: a limit on names per root, which a review sees.

## Pieces

Moves and texts are separate commits, so that a review of a move only looks for a lost item. A move must not touch the files that import from it. So a crate that moves its items keeps the old names at its root as `#[doc(hidden)] pub use`, until the last piece removes them.

| Piece             | Files                                                                                          | Starts                                 |
| ----------------- | ---------------------------------------------------------------------------------------------- | -------------------------------------- |
| 16. the old names | imports of the whole workspace, by a script from the hidden re-exports; the lint and the check | last, when nothing else is being built |

Piece 16 also removes the re-exports of `MemoryStore` and `MemoryStores` from teatro-tokio and teatro-embassy, which have their path in teatro-silo.
