//! Host grains on a silo, and set how much they queue, keep and wait.
//!
//! Each hosting function takes the [`Boot`] of the silo
//! and returns what a field of the silo holds: a [`Host`], or a [`Stored`] for
//! a grain with its store. The functions are in [`local`](crate::local), for
//! grains that stay on one thread, and in [`shared`](crate::shared), for grains
//! that may move between threads. Both modules have the same ones. A program
//! that hosts one grain of each kind is on the page of
//! [`grain`](teatro::grain#hosting-them).
//!
//! # Choosing the function
//!
//! | To host                                       | Call                                                                                   |
//! | --------------------------------------------- | -------------------------------------------------------------------------------------- |
//! | a virtual grain and its store                 | [`host_stored`](crate::shared::host_stored)                                            |
//! | a virtual grain whose store you host yourself | [`host_virtual`](crate::shared::host_virtual)                                          |
//! | a stateless grain                             | [`host_stateless`](crate::shared::host_stateless)                                      |
//! | a pinned grain for each of some keys          | [`pin`](crate::shared::pin)                                                            |
//! | one pinned grain for every key                | [`pin_all`](crate::shared::pin_all)                                                    |
//! | several equal pinned grains for each key      | [`pool`](crate::shared::pool)                                                          |
//! | what starts the grains of the silo            | [`spawner`](crate::shared::spawner)                                                    |
//! | what runs work that holds its thread          | [`blocking`](crate::shared::blocking)                                                  |
//! | no grain, but reach those of other silos      | [`host_remote`](crate::shared::host_remote)                                            |
//! | reminders and the clock they need             | [`host_reminders`](crate::shared::host_reminders), [`clock`](crate::shared::clock)     |
//! | the drains of a clock of your own             | [`drain_clock`](crate::shared::drain_clock)                                            |
//! | a topic                                       | [`topic`](crate::shared::topic)                                                        |
//! | a topic whose items an outside source keeps   | [`sourced`](crate::shared::sourced)                                                    |
//! | a persistent channel                          | [`channel`](crate::shared::channel)                                                    |
//! | the silo's part in a cluster                  | [`join`](crate::shared::join), or [`network`](crate::shared::network) for its parts    |
//! | a task that ends with the silo's drain        | [`accompany`](crate::shared::accompany)                                                |
//!
//! A silo with virtual or stateless grains, or in a cluster, needs a spawner.
//!
//! In a cluster, a silo also serves the grains it hosts to other silos, as far
//! as their [placement](teatro::placement) allows.
//!
//! # Setting limits
//!
//! By default mailboxes have no bound, and an activation
//! stays until the silo stops. Set a [`HostConfig`] to change that. These
//! activations end after ten minutes without a message, queue up to 100
//! messages, and save [deferred](teatro::persistence#deferring-saves) turns
//! after 20 of them or one second:
//!
//! ```
//! use core::time::Duration;
//! use teatro_silo::host::{Capacity, HostConfig, StoredConfig};
//!
//! let grains = HostConfig::builder()
//!     .idle(Some(Duration::from_secs(600)))
//!     .mailbox(Capacity::from_const(100))
//!     .defer_turns(Capacity::from_const(20))
//!     .defer_for(Some(Duration::from_secs(1)))
//!     .build();
//! let config = StoredConfig::builder().grains(grains).build();
//! # assert_eq!(config.store, HostConfig::default());
//! ```
//!
//! - While a mailbox is full, senders [wait](mod@crate::silo#delivery). They do
//!   not fail at once.
//! - With neither `defer_turns` nor `defer_for`, a deferred turn is saved like
//!   any other.
//! - A pool takes a [`PoolConfig`], where you must say how many `members` may
//!   serve each key at once.
//! - What holds for the whole silo, such as the response timeout, is in
//!   [`SiloConfig`](crate::silo::SiloConfig).
//!
//! # Sharing a pinned grain between silos
//!
//! [`Host::share`] gives another silo of the same type and process the host of
//! a pinned grain, such as a store that all of them use. The other silo hands
//! back messages to keys the grain does not serve, and does not advertise it.

pub(crate) mod answer;
pub(crate) mod boot;
mod channels;
mod envelope;
pub(crate) mod running;
mod sink;
mod targets;

use core::num::NonZeroUsize;

#[doc(hidden)]
pub use answer::Receipt;
pub(crate) use answer::Replying;
pub(crate) use answer::Waiter;
pub(crate) use boot::Boot;
use boot::DrainHook;
pub(crate) use boot::Fence;
pub(crate) use boot::Hooks;
pub(crate) use boot::NotStarted;
pub(crate) use boot::Reached;
pub(crate) use boot::Relocate;
use boot::Retire;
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
pub use channels::ReceiptReceiver;
#[doc(hidden)]
pub use channels::ReceiptSender;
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
