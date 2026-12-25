//! Test one grain without a silo.
//!
//! A [`Stage`] holds a grain and runs one turn per message. Before a turn
//! runs, the test says what the grain is expected to ask of its context, in
//! order, and what each request gets back. An expected request that never
//! comes fails the test, and so does an unexpected one, unless a catch-all or
//! a hosted grain answers it.
//!
//! # A first test
//!
//! This lamp rings a chime when it is switched on:
//!
//! ```
//! use teatro::LocalDispatch;
//! use teatro::grain::Grain;
//! use teatro::grain::GrainId;
//! use teatro::grain::LocalHandle;
//! use teatro::grain::LocalQuery;
//! use teatro::grain::Virtual;
//! use teatro::interface;
//! use teatro::messaging::LocalMessenger;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro_test::Stage;
//!
//! #[interface(name = "doc.chime", version = 1, key = u8, placement = Anywhere, derive(Debug, PartialEq))]
//! trait ChimeApi {
//!     fn ring();
//! }
//!
//! #[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere, derive(Debug, PartialEq))]
//! trait LampApi {
//!     fn switch(on: bool);
//!     #[query]
//!     fn lit() -> bool;
//! }
//!
//! #[derive(Default, LocalDispatch)]
//! struct Lamp(bool);
//!
//! impl Grain for Lamp {
//!     type Interface = LampApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Lamp {}
//!
//! impl<C: LocalMessenger<ChimeApi, Ring>> LocalHandle<Switch, C> for Lamp {
//!     async fn handle(&mut self, Switch { on }: Switch, cx: &mut C) -> Result<(), NoReply> {
//!         if on {
//!             let mut chime = cx.grain::<ChimeApi>(7_u8);
//!             chime.post(Ring).await.map_err(|_| NoReply)?;
//!         }
//!         self.0 = on;
//!         Ok(())
//!     }
//! }
//!
//! impl<C> LocalQuery<Lit, C> for Lamp {
//!     async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
//!         Ok(self.0)
//!     }
//! }
//!
//! // A stage for the lamp with key 1, never stored before.
//! let mut stage = Stage::<Lamp>::new(1);
//!
//! // One turn: the message, what the grain asks for, how the turn ends.
//! stage
//!     .on(Switch { on: true })
//!     .sends(&GrainId::<ChimeApi>::new(7), Ring)
//!     .replies(())
//!     .run();
//!
//! // What the grain holds now, and a read turn.
//! assert!(stage.grain().0);
//! stage.on(Lit).replies(true).only_reads().run();
//! ```
//!
//! A turn that ends in an error is not by itself a test failure: check it with
//! [`fails`](Turn::fails) or [`replies`](Turn::replies), or read the [`Ran`]
//! that [`run`](Turn::run) hands back.
//!
//! # Where to look
//!
//! - What the grain sends, calls and subscribes to, and how it saves: the
//!   methods of [`Turn`].
//! - A catch-all for requests the test does not care about:
//!   [`accepts`](Turn::accepts).
//! - Capabilities answered by a real grain: [`Stage::hosts`].
//! - Time and reminders: [`Stage::clock`] and [`Stage::fire`].
//! - What the grain stores and sends as bytes: [`wire`].
//!
//! # Limits
//!
//! - [`run`](Turn::run) polls the turn once. A grain that waits for something
//!   the stage does not answer, such as a database, needs
//!   [`run_async`](Turn::run_async).
//! - A grain hosted with [`Stage::hosts`] must be `Send`, runs with `()` as its
//!   context and must finish each turn in one poll.
//! - What a test compares exactly, such as a message in [`sends`](Turn::sends)
//!   or a reply in [`replies`](Turn::replies), must be `PartialEq + Debug +
//!   Send`. [`sends_where`](Turn::sends_where) takes a test of the message
//!   instead.
//! - A helper generic over the grain or the message has to repeat the bounds of
//!   the methods it calls, which are long.

#![no_std]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod context;
mod expect;
mod host;
mod script;
mod stage;
pub mod wire;

pub use context::StageCx;
pub use script::Effect;
pub use script::Kind;
pub use stage::Drive;
pub use stage::Fired;
pub use stage::Local;
pub use stage::Ran;
pub use stage::Shared;
pub use stage::Slot;
pub use stage::Stage;
pub use stage::Turn;
