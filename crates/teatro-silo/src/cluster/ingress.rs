//! The silo's ingress grain, and the functions that serve interfaces to
//! other silos and join a cluster, stamped out for the local and the `Send`
//! dispatch traits.

use core::time::Duration;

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
use crate::held_back::HeldBack;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Hold;
use crate::host::Sink;

/// Hands `$stamp` the parameters of each flavor, once for `local` and once
/// for `shared`: the children of this module stamp out their flavors with it.
macro_rules! each_flavor {
    ($stamp:ident) => {
        $stamp!(
            local,
            LocalHandle,
            SpawnLocal::spawn_local,
            crate::binding::LocalTask,
            crate::flavor::Local,
            [],
            [],
            [],
            []
        );

        $stamp!(
            shared,
            Handle,
            Spawn::spawn,
            crate::binding::SendTask,
            crate::flavor::Shared,
            [+ Send],
            [
                S: Sync,
                ChannelsOf<S>: crate::binding::SendChannels,
                <S::Binding as crate::binding::Binding>::Sleep: Send,
                crate::host::ReplySender<S>: Send,
                crate::host::ReplyReceiver<S>: Send,
                crate::host::Finished<S>: Send,
                crate::host::DeadlineReceiver<S>: Send,
                crate::host::Done<S>: Send,
                crate::host::Stop<S>: Send,
                crate::host::Mailbox<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
                Envelope<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
                crate::host::Mailbox<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
                Envelope<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
                crate::host::Mailbox<crate::cluster::CallsApi<S>, S>: Send,
                Envelope<crate::cluster::CallsApi<S>, S>: Send,
            ]
        ,
            [
                I::Key: Send,
                crate::host::Mail<I, S>: Send,
                Envelope<I, S, crate::host::Mail<I, S>>: Send,
                Envelope<crate::ActivatorApi<I, S, crate::host::Mail<I, S>>, S>: Send,
                crate::host::Mailbox<I, S, crate::host::Mail<I, S>>: Send,
                crate::host::Mailbox<crate::ActivatorApi<I, S, crate::host::Mail<I, S>>, S>: Send,
                crate::host::Resolution<I, S, crate::host::Mail<I, S>>: Send,
                crate::host::Resolver<I, S, crate::host::Mail<I, S>>: Send,
            ]
        ,
            [
                crate::host::Inbox<crate::cluster::CallsApi<S>, S>: Send,
                crate::host::Asks<S>: Send,
                crate::host::Inbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
                crate::host::Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
                Host<crate::cluster::CallsApi<S>, S>: Sync,
                Host<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Sync,
                Calls<S>: Send + Sync,
                <crate::cluster::CallsApi<S> as GrainInterface>::Request: Send,
                crate::host::ReplyReceiver<S>: Send,
            ]
        );
    };
}

/// What the lists of `each_flavor` name, for the flavor modules of the
/// children.
mod prelude {
    pub(super) use teatro::GrainInterface;

    pub(super) use crate::cluster::BufferOf;
    pub(super) use crate::cluster::Calls;
    pub(super) use crate::cluster::PeerOf;
    pub(super) use crate::host::ChannelsOf;
    pub(super) use crate::host::Envelope;
    pub(super) use crate::host::Host;
}

/// A flavour that carries what the ingress of a silo reads, and what it sends
/// on: to the directory, the calls grain and the links.
trait Joins<S: Silo>:
    Crosses<S>
    + Carries<Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>
    + Carries<Envelope<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>
{
}

impl<F, S: Silo> Joins<S> for F where
    F: Crosses<S>
        + Carries<Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>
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

pub use grain::Ingress;
pub(crate) use line::Counted;
pub(crate) use receipts::lose;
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
pub(crate) type Inbound<S> =
    fn(&'static S, PeerOf<S>, Frame<BufferOf<S>, PeerOf<S>>, Sink<S>, Attempt, Passage<S>) -> bool;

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
    fn times<S: Silo>(self, silo: &'static S, header: &Header, origin: &PeerOf<S>) -> Times {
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
            Self::First { .. } | Self::Shut { .. } => Loss::Refused,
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
