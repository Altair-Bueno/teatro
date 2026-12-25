//! Build a program from grains: actors with a key that keep their state, on one
//! microcontroller or on many servers.
//!
//! A grain handles messages in turns. You send them to its interface and key,
//! and teatro finds the grain, loads its state, runs it and saves it. This
//! crate has what you need to write grains. Here is a lamp that remembers
//! whether it is lit:
//!
//! ```
//! use teatro::Dispatch;
//! use teatro::grain::{Grain, Handle, Query, Virtual};
//! use teatro::interface;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//!
//! // What others may ask of a lamp, which has a `u8` as its key.
//! #[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! pub trait LampApi {
//!     fn switch(on: bool);
//!     #[query]
//!     fn lit() -> bool;
//! }
//!
//! // Its state.
//! #[derive(Clone, Default, Dispatch)]
//! pub struct Lamp(bool);
//!
//! impl Grain for Lamp {
//!     type Interface = LampApi;
//!     type Error = NoReply;
//! }
//!
//! // It is stored, and made when first used.
//! impl Virtual for Lamp {}
//!
//! // What it does with each message.
//! impl<C> Handle<Switch, C> for Lamp {
//!     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
//!         self.0 = on;
//!         Ok(())
//!     }
//! }
//!
//! impl<C> Query<Lit, C> for Lamp {
//!     async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
//!         Ok(self.0)
//!     }
//! }
//! ```
//!
//! To run it, host it on a silo, the part of your program that runs grains.
//! Several silos can form a cluster. The page of teatro-tokio does so with this
//! very lamp. On a microcontroller, use teatro-embassy.
//!
//! # Where to look
//!
//! | You want to                                           | Open                 |
//! | ----------------------------------------------------- | -------------------- |
//! | write a grain, and choose its kind                    | [`grain`]            |
//! | declare an interface                                  | [`interface`]        |
//! | send messages, wait for replies, handle failures      | [`messaging`]        |
//! | choose where grains run, or use hardware of the silo  | [`placement`]        |
//! | save less often, or delete a grain                    | [`persistence`]      |
//! | read the clock                                        | [`time`]             |
//! | be woken later                                        | [`system::reminder`] |
//! | publish to many grains                                | [`system::topic`]    |
//! | write a store, a directory or a link                  | [`system`]           |
//! | write a codec, or check what goes over the wire       | [`wire`]             |
//! | write a runtime                                       | [`runtime`]          |
//!
//! # Build times
//!
//! A silo compiles much generic code in your own crate. If the first build
//! takes long, you can ask for less debug information:
//!
//! ```toml
//! [profile.dev]
//! debug = "line-tables-only"
//! ```
//!
//! On a silo with 10 virtual grains it took about 40 % off the compiler's work
//! for that crate, and off the size of `target/`. A build after an edit takes
//! about as long as before. The price: backtraces keep functions, files and
//! lines, but a debugger no longer shows variables.
//!
//! # Features
//!
//! - `serde`: derives `Serialize` and `Deserialize` for [`Settled`], and for
//!   the types of [`system`] that are stored or cross silos.
#![no_std]

#[doc(inline)]
pub use teatro_core::grain;
#[doc(inline)]
pub use teatro_core::messaging;
#[doc(inline)]
pub use teatro_core::persistence;
#[doc(inline)]
pub use teatro_core::placement;
#[doc(inline)]
pub use teatro_core::runtime;
#[doc(inline)]
pub use teatro_core::time;
#[doc(inline)]
pub use teatro_core::wire;
#[doc(hidden)]
pub use teatro_core::*;
pub use teatro_macros::Dispatch;
pub use teatro_macros::Interfaces;
pub use teatro_macros::Message;
pub use teatro_macros::interface;
#[doc(inline)]
pub use teatro_system as system;
