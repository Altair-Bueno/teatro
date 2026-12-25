//! The grain model of teatro: the traits a grain implements, and those it asks
//! of its silo.
//!
//! Depend on the crate `teatro` instead. It shows the modules of this crate
//! next to the macros that write most of a grain, and its page has a first
//! example. Examples here use those paths, such as `teatro::grain::Grain`.
//!
//! Begin with [`grain`]. This crate is `no_std`, and allocates only for a grain
//! that keeps a [`Settled`]. It runs nothing: a runtime
//! such as teatro-silo does.
//!
//! The feature `serde` derives `Serialize` and `Deserialize` for
//! [`Settled`] and
//! [`ChannelId`].
#![no_std]

extern crate alloc;

mod dispatch;
pub mod grain;
mod identity;
mod mail;
pub mod messaging;
pub mod persistence;
pub mod placement;
mod reference;
pub mod runtime;
pub mod time;
pub mod wire;

#[doc(hidden)]
pub use grain::Accepts;
#[doc(hidden)]
pub use grain::Activated;
#[doc(hidden)]
pub use grain::Activation;
#[doc(hidden)]
pub use grain::Grain;
#[doc(hidden)]
pub use grain::GrainId;
#[doc(hidden)]
pub use grain::GrainInterface;
#[doc(hidden)]
pub use grain::Handle;
#[doc(hidden)]
pub use grain::Interfaces;
#[doc(hidden)]
pub use grain::LifecycleApi;
#[doc(hidden)]
pub use grain::LocalHandle;
#[doc(hidden)]
pub use grain::LocalQuery;
#[doc(hidden)]
pub use grain::Message;
#[doc(hidden)]
pub use grain::Pinned;
#[doc(hidden)]
pub use grain::Query;
#[doc(hidden)]
pub use grain::Receives;
#[doc(hidden)]
pub use grain::Stateless;
#[doc(hidden)]
pub use grain::Virtual;
#[doc(hidden)]
pub use messaging::Blocking;
#[doc(hidden)]
pub use messaging::CallError;
#[doc(hidden)]
pub use messaging::CallInto;
#[doc(hidden)]
pub use messaging::Caller;
#[doc(hidden)]
pub use messaging::LocalBlocking;
#[doc(hidden)]
pub use messaging::LocalCallInto;
#[doc(hidden)]
pub use messaging::LocalCaller;
#[doc(hidden)]
pub use messaging::LocalMessenger;
#[doc(hidden)]
pub use messaging::Messenger;
#[doc(hidden)]
pub use messaging::NoReply;
#[doc(hidden)]
pub use messaging::Outcome;
#[doc(hidden)]
pub use messaging::Refusal;
#[doc(hidden)]
pub use messaging::Undelivered;
#[doc(hidden)]
pub use persistence::ChannelId;
#[doc(hidden)]
pub use persistence::Persist;
#[doc(hidden)]
pub use persistence::Persistence;
#[doc(hidden)]
pub use persistence::Settled;
#[doc(hidden)]
pub use placement::Anywhere;
#[doc(hidden)]
pub use placement::Capability;
#[doc(hidden)]
pub use placement::ForKey;
#[doc(hidden)]
pub use placement::LocalForKey;
#[doc(hidden)]
pub use placement::LocalOnSilo;
#[doc(hidden)]
pub use placement::NextTo;
#[doc(hidden)]
pub use placement::OnSilo;
#[doc(hidden)]
pub use placement::Placement;
#[doc(hidden)]
pub use placement::Remote;
#[doc(hidden)]
pub use placement::SameAs;
#[doc(hidden)]
pub use placement::SiloOnly;
#[doc(hidden)]
pub use placement::SingleActivation;
#[doc(hidden)]
pub use placement::Worker;
#[doc(hidden)]
pub use time::Clock;
#[doc(hidden)]
pub use wire::InterfaceId;
