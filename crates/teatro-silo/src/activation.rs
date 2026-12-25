//! Activation loops and the functions that register grains while a silo is
//! built, for grains on the current thread and for `Send` ones.

use core::future::Future;

use teatro::GrainInterface;

use crate::binding::Silo;
use crate::host::Envelope;

/// The message every activation handles first, when its grain asks to.
const ACTIVATED: &str = <teatro::Activated as teatro::Message>::NAME;

/// The turn that `run` makes of the request in `envelope` on `silo`, within its
/// span.
#[cfg(feature = "tracing")]
fn in_span<I: GrainInterface, S: Silo, R, T: Future>(
    silo: &S,
    mut envelope: Envelope<I, S, R>,
    run: impl FnOnce(Envelope<I, S, R>) -> T,
) -> tracing::instrument::Instrumented<T> {
    let span = envelope.turn(silo);
    tracing::Instrument::instrument(run(envelope), span)
}

/// The turn that `run` makes of the request in `envelope`, which has no span.
#[cfg(not(feature = "tracing"))]
fn in_span<I: GrainInterface, S: Silo, R, T: Future>(
    _: &S,
    envelope: Envelope<I, S, R>,
    run: impl FnOnce(Envelope<I, S, R>) -> T,
) -> T {
    run(envelope)
}

type Key<G> = <<G as teatro::Grain>::Interface as GrainInterface>::Key;
type Of<G> = <G as teatro::Grain>::Interface;

mod activators;
mod ending;
mod fence;
mod persist;
mod pinned;
mod stateless;
mod stored_turns;
mod turns;
mod virtual_grain;

pub(crate) use self::activators::Activates;
pub use self::activators::HostRemote;
pub use self::pinned::PinnedJob;
pub(crate) use self::pinned::PinnedLoop;
pub use self::pinned::Pins;
pub use self::pinned::PinsAll;
pub use self::pinned::PoolJob;
pub(crate) use self::pinned::PoolLoop;
pub use self::pinned::Pools;
pub(crate) use self::pinned::Requests;
pub(crate) use self::pinned::pin_all_by;
pub(crate) use self::pinned::pin_by;
pub(crate) use self::pinned::pinned_task;
pub(crate) use self::pinned::pool_by;
pub use self::stateless::HostsStateless;
pub use self::stateless::StatelessJob;
pub(crate) use self::stateless::stateless_by;
pub(crate) use self::virtual_grain::Activation;
pub use self::virtual_grain::HostsVirtual;
pub use self::virtual_grain::StoreJob;
pub use self::virtual_grain::VirtualJob;
pub(crate) use self::virtual_grain::stored;
pub(crate) use self::virtual_grain::stored_by;
pub(crate) use self::virtual_grain::virtual_by;

/// Hosting grains that implement
/// [`LocalDispatch`](teatro::runtime::LocalDispatch), on the current thread.
/// The [`host`](crate::host) page says which function to call.
pub mod local {
    pub use crate::activation::activators::local::host_remote;
    pub use crate::activation::pinned::local::PinAll;
    pub use crate::activation::pinned::local::blocking;
    pub use crate::activation::pinned::local::pin;
    pub use crate::activation::pinned::local::pin_all;
    pub use crate::activation::pinned::local::pool;
    pub use crate::activation::pinned::local::spawner;
    pub use crate::activation::stateless::local::host_stateless;
    pub use crate::activation::virtual_grain::local::host_stored;
    pub use crate::activation::virtual_grain::local::host_virtual;
    pub use crate::channel::local::channel;
    pub use crate::clock::local::clock;
    pub use crate::cluster::companion::local::accompany;
    pub use crate::cluster::local::network;
    pub use crate::cluster::membership::local::join;
    pub use crate::reminders::local::host_reminders;
    pub use crate::topic::local::hand_out;
    pub use crate::topic::local::sourced;
    pub use crate::topic::local::topic;
}

/// Hosting grains that implement [`Dispatch`](teatro::runtime::Dispatch), and
/// the engine's own, on any thread. The [`host`](crate::host) page says which
/// function to call.
pub mod shared {
    pub use crate::activation::activators::shared::host_remote;
    pub use crate::activation::pinned::shared::PinAll;
    pub use crate::activation::pinned::shared::blocking;
    pub use crate::activation::pinned::shared::pin;
    pub use crate::activation::pinned::shared::pin_all;
    pub use crate::activation::pinned::shared::pin_all_by;
    pub use crate::activation::pinned::shared::pin_by;
    pub use crate::activation::pinned::shared::pool;
    pub use crate::activation::pinned::shared::spawner;
    pub use crate::activation::stateless::shared::host_stateless;
    pub use crate::activation::virtual_grain::shared::host_stored;
    pub use crate::activation::virtual_grain::shared::host_virtual;
    pub use crate::channel::shared::channel;
    pub use crate::clock::shared::clock;
    pub use crate::cluster::companion::shared::accompany;
    pub use crate::cluster::membership::shared::join;
    pub use crate::cluster::shared::network;
    pub use crate::reminders::shared::host_reminders;
    pub use crate::topic::shared::hand_out;
    pub use crate::topic::shared::sourced;
    pub use crate::topic::shared::topic;
}
