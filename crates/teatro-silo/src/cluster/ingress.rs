//! The silo's ingress grain, and the functions that serve interfaces to
//! other silos and join a cluster.

use core::time::Duration;

use relay::Sending;
use teatro::system::DirectoryApi;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::IngressApi;

use super::BufferOf;
use super::Loss;
use super::PeerOf;
use crate::binding::Silo;
use crate::delivery::Times;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Makes;
use crate::handle::SiloHandle;
use crate::held_back::HeldBack;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Hold;
use crate::host::Sink;

/// A flavour that carries what a frame passes through on its way: what the
/// calls grain, the links and the ingress of a silo read.
trait Admits<S: Silo>:
    Flavor + Crosses<S> + Carries<Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>
{
}

impl<F, S: Silo> Admits<S> for F where
    F: Flavor
        + Crosses<S>
        + Carries<Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>
{
}

/// A flavour in which the ingress of a silo runs: it [carries](Admits) frames,
/// also in tasks of their own, and what the directory reads.
trait Joins<S: Silo>:
    Admits<S>
    + Makes<Sending<S>>
    + Carries<Envelope<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>
{
}

impl<F, S: Silo> Joins<S> for F where
    F: Admits<S>
        + Makes<Sending<S>>
        + Carries<Envelope<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>
{
}

mod alarm;
mod grain;
mod inbound;
mod line;
mod membership;
mod receipts;
mod relay;
mod requests;
mod serve;

pub use grain::Connects;
pub use grain::Ingress;
pub(crate) use line::Counted;
pub(crate) use receipts::lose;
pub(crate) use receipts::lose_returned;
pub(crate) use receipts::need_of;
pub(crate) use receipts::outcome_frame;
pub(crate) use receipts::route;
pub(crate) use receipts::sender;
pub(crate) use receipts::turn_of;
pub(crate) use receipts::undelivered;
pub use serve::Seeks;
pub(crate) use serve::Served;
pub use serve::Serves;

/// Serving interfaces and joining a cluster, for this flavor.
pub(crate) mod local {
    pub use super::grain::local::network;
}

/// Serving interfaces and joining a cluster, for this flavor.
pub(crate) mod shared {
    pub use super::grain::shared::network;
}

/// Starts the task that delivers one incoming frame to its grain, telling
/// the receipt given whether the silo took it; `false` when neither the binding
/// nor the silo's spawner had room for the task. The task and the reply it
/// leads to hold up the silo's drains through the [`Passage`] given.
pub(crate) type Inbound<S> = fn(
    &SiloHandle<S>,
    PeerOf<S>,
    Frame<BufferOf<S>, PeerOf<S>>,
    Sink<S>,
    Attempt,
    Passage<S>,
) -> bool;

/// What a request holds up on its way through the silo.
pub(crate) struct Passage<S: Silo> {
    /// The silo's drains, until it was handed on and its reply left.
    held: Hold<S>,
    /// Those that have the silo take no more requests of its kind from peers,
    /// when a peer sent it: until the mailbox of its grain holds it, from where
    /// its grain answers for it, or it turned out to go elsewhere.
    entering: Option<Hold<S>>,
}

/// Which attempt at delivering a frame this is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Attempt {
    /// A link read the frame, or this silo sent it to itself.
    First {
        /// How long a message may wait in all, on the silo's clock, once it
        /// waited for the ingress.
        until: Option<Duration>,
    },
    /// A link read the frame, whose kind the silo's grains that keep running
    /// through a drain take from peers [no more](crate::host::Shut).
    Shut {
        /// As for the [`First`](Self::First).
        until: Option<Duration>,
    },
    /// This silo [retries](teatro::system::Retry) the frame, which its
    /// first peer refused or never received.
    Again {
        /// How long the frame waits first.
        wait: Duration,
        /// Why it is given up when its time runs out by then.
        loss: Loss,
        /// Whether a drain is known to leave its grain without a host.
        drained: bool,
    },
    /// This silo kept the call, which its first peer refused or never
    /// received, and the calls grain lets it leave again.
    Allowed {
        /// How long it may wait for room, on the silo's clock.
        until: Duration,
        /// Why it was kept last.
        loss: Loss,
        /// Whether a drain is known to leave its grain without a host.
        drained: bool,
    },
}

impl Attempt {
    /// Whether this silo retries the frame.
    const fn again(self) -> bool {
        matches!(self, Self::Again { .. } | Self::Allowed { .. })
    }

    /// Until when this silo holds the frame with `header`, sent first by
    /// `origin`. A message that waited for the ingress is given up once it
    /// waited as long as one that did not, but does not expire then: its header
    /// says nothing of it. A call is given up in time for its caller.
    fn times<S: Silo>(self, silo: &SiloHandle<S>, header: &Header, origin: &PeerOf<S>) -> Times {
        let times = Times::of(silo, header, origin, self.again());
        match self {
            Self::First { until } | Self::Shut { until } if times.ends.is_none() => Times {
                gives_up: until,
                ..times
            },
            Self::First { .. } | Self::Shut { .. } | Self::Again { .. } | Self::Allowed { .. } => {
                times
            }
        }
    }

    /// Why the frame is given up when its time runs out before it is tried.
    const fn loss(self) -> Loss {
        match self {
            Self::First { .. }
            | Self::Shut { .. }
            // It had its turn since, and then waited for a task.
            | Self::Allowed {
                loss: Loss::Full, ..
            } => Loss::Refused,
            Self::Again { loss, .. } | Self::Allowed { loss, .. } => loss,
        }
    }

    /// What is known of why no silo took the frame yet.
    const fn held_back(self) -> HeldBack {
        match self {
            Self::First { .. } | Self::Shut { .. } => HeldBack::known(false, Loss::Refused),
            Self::Again { loss, drained, .. } | Self::Allowed { loss, drained, .. } => {
                HeldBack::known(drained, loss)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_frame_that_got_its_turn_is_not_given_up_for_its_full_grain() {
        let given_up = |loss| {
            let until = Duration::ZERO;
            let drained = false;
            Attempt::Allowed {
                until,
                loss,
                drained,
            }
            .loss()
        };
        assert_eq!(given_up(Loss::Full), Loss::Refused);
        assert_eq!(given_up(Loss::Fenced), Loss::Fenced);
    }
}
