//! What the hosting functions take and return.

pub(crate) mod boot;
mod channels;
mod envelope;
pub(crate) mod running;
mod sink;
mod targets;

use core::num::NonZeroUsize;

pub(crate) use boot::Boot;
use boot::DrainHook;
pub(crate) use boot::Fence;
pub(crate) use boot::Hooks;
pub(crate) use boot::NotStarted;
pub(crate) use boot::Relocate;
use boot::RetireHook;
pub(crate) use boot::Shut;
use boot::call;
#[doc(hidden)]
pub use channels::Ask;
#[doc(hidden)]
pub use channels::Asker;
#[doc(hidden)]
pub use channels::Asks;
pub(crate) use channels::Awaited;
pub(crate) use channels::ChannelsOf;
#[doc(hidden)]
pub use channels::DeadlineReceiver;
#[doc(hidden)]
pub use channels::DeadlineSender;
#[doc(hidden)]
pub use channels::Done;
#[doc(hidden)]
pub use channels::Finished;
pub(crate) use channels::Implemented;
#[doc(hidden)]
pub use channels::Inbox;
pub(crate) use channels::Lineage;
pub use channels::Mail;
#[doc(hidden)]
pub use channels::Mailbox;
#[doc(hidden)]
pub use channels::ReplyReceiver;
#[doc(hidden)]
pub use channels::ReplySender;
#[doc(hidden)]
pub use channels::Resolution;
#[doc(hidden)]
pub use channels::Resolved;
#[doc(hidden)]
pub use channels::Resolver;
#[doc(hidden)]
pub use channels::Sight;
#[doc(hidden)]
pub use channels::Standing;
#[doc(hidden)]
pub use channels::StandingReceiver;
#[doc(hidden)]
pub use channels::StandingSender;
#[doc(hidden)]
pub use channels::Stop;
#[doc(hidden)]
pub use channels::Stopper;
#[doc(hidden)]
pub use channels::Teller;
#[doc(hidden)]
pub use channels::Viewer;
pub(crate) use channels::finished;
pub(crate) use channels::recv_until;
pub(crate) use channels::recv_within;
#[doc(hidden)]
pub use envelope::Envelope;
pub(crate) use running::Drained;
pub(crate) use running::Running;
use running::Waits;
pub(crate) use sink::Continue;
pub(crate) use sink::Hold;
pub(crate) use sink::Owed;
pub(crate) use sink::Proceed;
pub(crate) use sink::Released;
#[doc(hidden)]
pub use sink::Reply;
pub(crate) use sink::Sink;
pub(crate) use sink::failed;
pub(crate) use targets::Activate;
pub(crate) use targets::Allows;
pub use targets::Host;
pub(crate) use targets::Lanes;
pub(crate) use targets::Places;
pub(crate) use targets::Target;

pub use crate::config::HostConfig;
pub use crate::config::PoolConfig;
pub use crate::stored::Stored;
pub use crate::stored::StoredConfig;

/// How many of something are allowed: values a channel queues before
/// refusing more, frames in flight, attempts at a delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Capacity {
    /// At most this many.
    Bounded(NonZeroUsize),
    /// No limit but the memory of the silo.
    Unbounded,
}

impl Capacity {
    /// Room for a single value, as a reply needs.
    pub const ONE: Self = Self::Bounded(NonZeroUsize::MIN);

    /// `Bounded(n)`, or `Unbounded` for zero.
    #[must_use]
    pub const fn from_const(n: usize) -> Self {
        match NonZeroUsize::new(n) {
            Some(n) => Self::Bounded(n),
            None => Self::Unbounded,
        }
    }

    /// The bound, or `None` when there is none.
    #[must_use]
    pub const fn limit(self) -> Option<usize> {
        match self {
            Self::Bounded(n) => Some(n.get()),
            Self::Unbounded => None,
        }
    }
}

#[doc(hidden)]
pub use crate::activation::HostRemote;
#[doc(hidden)]
pub use crate::activation::HostsStateless;
#[doc(hidden)]
pub use crate::activation::HostsVirtual;
#[doc(hidden)]
pub use crate::activation::Pins;
#[doc(hidden)]
pub use crate::activation::PinsAll;
#[doc(hidden)]
pub use crate::activation::Pools;
#[doc(hidden)]
pub use crate::placement::Placed;
#[doc(hidden)]
pub use crate::tuple::Append;
#[doc(hidden)]
pub use crate::tuple::Prepend;
