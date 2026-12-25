//! What a runtime implements and calls to host grains.
//!
//! Open this module to write a runtime of your own, or a context that stands in
//! for one in tests. Applications need nothing from here: the macros write the
//! dispatch of their grains, and teatro-silo is the runtime.
//!
//! A runtime keeps the mailbox of each activation and runs its requests one
//! after the other, or its queries side by side: [`Access`] says which. For
//! each it calls [`LocalDispatch`] or [`Dispatch`], with a context and a
//! [`Respond`] that takes the reply. It implements the traits that grains ask
//! of their context, those of [`messaging`](crate::messaging),
//! [`placement`](crate::placement) and [`persistence`](crate::persistence),
//! once with `Send` futures and once without: neither follows from the other.
//!
//! # Rules every runtime follows
//!
//! - **Activation.** A virtual grain starts from [`Default`] only when its
//!   store answers that it holds none. If the store cannot read what it holds,
//!   or does not answer, the grain is not activated: saving a default would
//!   erase it.
//! - **Response timeout.** Every awaited reply ends once a configured time has
//!   passed since the call, its wait for room included: with
//!   [`CallError::NoReply`], or with [`CallError::Refused`] if the runtime
//!   knows that the call never ran and never will. This holds for calls to
//!   capabilities too. It is what ends a cycle of calls between grains in write
//!   turns.
//! - **Refusals.** A call ends with [`CallError::Refused`], or comes back as
//!   [`Undelivered`] with it, only when its turn certainly never started and
//!   never will, whichever silos it passed through. When the runtime cannot
//!   tell, the call got no reply. It is [`Refusal::Full`] only when the grain,
//!   or the persistent channel that keeps its messages, was last known to have
//!   no room for it.
//! - **Time to live.** What is left of [`Message::TTL`] goes down while a
//!   request waits, on the monotonic clock of its silo. A link bounds the
//!   transit of a frame by it. The receiving silo counts on from what was left
//!   when the frame was sent. A request that expired is never handled, and is
//!   answered with [`CallError::Refused`].
//! - **Versions.** A silo serves every message its interfaces know, whatever
//!   the version in the frame, and answers the rest with
//!   [`CallError::Refused`]. Given a choice, the directory prefers a silo with
//!   the version of the caller or a later one.
//!
//! [`CallError::NoReply`]: crate::messaging::CallError::NoReply
//! [`CallError::Refused`]: crate::messaging::CallError::Refused
//! [`Refusal::Full`]: crate::messaging::Refusal::Full
//! [`Message::TTL`]: crate::grain::Message::TTL
//! [`Undelivered`]: crate::messaging::Undelivered

pub use crate::dispatch::Access;
#[doc(hidden)]
pub use crate::dispatch::After;
#[doc(hidden)]
pub use crate::dispatch::Also;
#[doc(hidden)]
pub use crate::dispatch::Declared;
pub use crate::dispatch::Dispatch;
#[doc(hidden)]
pub use crate::dispatch::Embed;
#[doc(hidden)]
pub use crate::dispatch::First;
#[doc(hidden)]
pub use crate::dispatch::Holds;
pub use crate::dispatch::LocalDispatch;
#[doc(hidden)]
pub use crate::dispatch::LocalServe;
pub use crate::dispatch::Mailboxes;
#[doc(hidden)]
pub use crate::dispatch::Pick;
#[doc(hidden)]
pub use crate::dispatch::Reads;
pub use crate::dispatch::Respond;
#[doc(hidden)]
pub use crate::dispatch::Serve;
#[doc(hidden)]
pub use crate::dispatch::Writes;
use crate::grain::Activated;
use crate::grain::GrainId;
use crate::grain::GrainInterface;
#[doc(hidden)]
pub use crate::mail::DecodeMail;
#[doc(hidden)]
pub use crate::mail::DecodeRequest;
#[doc(hidden)]
pub use crate::mail::Decodes;
#[doc(hidden)]
pub use crate::mail::EncodeMail;
#[doc(hidden)]
pub use crate::mail::EncodeRequest;
use crate::placement::Capability;
#[doc(hidden)]
pub use crate::reference::Asks;
#[doc(hidden)]
pub use crate::reference::ask;
#[doc(hidden)]
pub use crate::wire::Acknowledgement;
#[doc(hidden)]
pub use crate::wire::Catalog;
#[doc(hidden)]
pub use crate::wire::Codec;
#[doc(hidden)]
pub use crate::wire::Crosses;
#[doc(hidden)]
pub use crate::wire::Decode;
#[doc(hidden)]
pub use crate::wire::DecodeError;
#[doc(hidden)]
pub use crate::wire::Encode;
#[doc(hidden)]
pub use crate::wire::Fingerprint;
#[doc(hidden)]
pub use crate::wire::MessageInfo;
#[doc(hidden)]
pub use crate::wire::Reach;

/// What a silo hosts, as a [`Placement`](crate::placement::Placement) asks it.
pub trait Capabilities {
    /// Whether the silo hosts the grain `id` of a capability.
    fn hosts<C: Capability>(&self, id: &GrainId<C>) -> bool;

    /// Whether the grain `id` may live on the silo: it hosts the interface, and
    /// the placement of the interface allows `id` there. Being able to reach
    /// the grain on another silo does not count.
    fn may_host<J: GrainInterface>(&self, id: &GrainId<J>) -> bool;
}

/// The [`Activated`] message, for the first turn of an activation. Only
/// runtimes make one.
#[must_use]
pub const fn activated() -> Activated {
    Activated::new()
}
