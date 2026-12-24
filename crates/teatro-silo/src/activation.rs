//! Activation loops and the functions that register grains while a silo is
//! built, most of them stamped out for the local and the `Send` dispatch
//! traits.

use teatro::GrainInterface;

/// The message every activation handles first, when its grain asks to.
const ACTIVATED: &str = <teatro::Activated as teatro::Message>::NAME;

/// `$future`, the turn on `$silo` of the request in `$envelope`, within its
/// span.
macro_rules! turn {
    ($silo:expr, $envelope:ident, $future:expr) => {{
        #[cfg(feature = "tracing")]
        let (span, $envelope) = {
            let mut envelope = $envelope;
            (envelope.turn($silo), envelope)
        };
        let turn = $future;
        #[cfg(feature = "tracing")]
        let turn = tracing::Instrument::instrument(turn, span);
        turn
    }};
}

type Key<G> = <<G as teatro::Grain>::Interface as GrainInterface>::Key;
type Of<G> = <G as teatro::Grain>::Interface;

/// Hands `$stamp` the parameters of each flavor, once for `local` and once
/// for `shared`: the children of this module that are written per flavor are
/// stamped out with it.
macro_rules! each_flavor {
    ($stamp:ident) => {
        $stamp!(
            "Hosting grains that implement [`LocalDispatch`](teatro::runtime::LocalDispatch), on the current thread.",
            local,
            LocalDispatch,
            SpawnLocal::spawn_local,
            crate::binding::LocalTask,
            crate::flavor::Local,
            [],
            [],
            [],
            [],
            [],
            [],
            [],
            []
        );

        $stamp!(
            "Hosting grains that implement [`Dispatch`](teatro::runtime::Dispatch), on any thread.",
            shared,
            Dispatch,
            Spawn::spawn,
            crate::binding::SendTask,
            crate::flavor::Shared,
            [
                S: Sync,
                <S::Binding as Binding>::Sleep: Send,
                crate::host::ReplySender<S>: Send,
                crate::host::ReplyReceiver<S>: Send,
                crate::host::Asks<S>: Send,
                Done<S>: Send,
                Finished<S>: Send,
                Inbox<Of<G>, S>: Send,
                Key<G>: Send + Sync,
                <Of<G> as GrainInterface>::Request: Send,
                <G as teatro::Grain>::Error: Send,
                Host<Of<G>, S>: Sync,
                crate::host::Mailbox<Of<G>, S>: Send,
            ],
            [
                Mail<Of<G>, S>: Send,
                Envelope<Of<G>, S, Mail<Of<G>, S>>: Send,
                crate::host::Resolution<Of<G>, S, Mail<Of<G>, S>>: Send,
                Inbox<Of<G>, S, Mail<Of<G>, S>>: Send,
                Host<Of<G>, S, Mail<Of<G>, S>>: Sync,
                crate::host::Mailbox<Of<G>, S, Mail<Of<G>, S>>: Send,
                Inbox<crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>>, S>: Send,
                Activator<Of<G>, S, crate::binding::SendTask, Mail<Of<G>, S>>: Send + Sync,
                Done<S>: Send,
                Stop<S>: Send,
                crate::host::Stopper<S>: Send,
                Finished<S>: Send,
                crate::host::DeadlineSender<S>: Send,
                crate::host::DeadlineReceiver<S>: Send,
                crate::host::StandingReceiver<S>: Send,
                crate::host::Resolver<Of<G>, S, Mail<Of<G>, S>>: Send,
                Ask<S>: Send,
                Asker<S>: Send,
                crate::Offer<Of<G>, S, Mail<Of<G>, S>>: Send,
                <ChannelsOf<S> as Channels>::Receiver<Parked<Of<G>, S, Mail<Of<G>, S>>>: Send,
                Envelope<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
                Envelope<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
                crate::host::Mailbox<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
                crate::host::Mailbox<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
                crate::host::Resolution<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
                crate::host::Resolver<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
                <crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>> as GrainInterface>::Request: Send,
                crate::host::Mailbox<crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>>, S>: Send + Sync,
                ChannelsOf<S>: crate::binding::SendChannels,
                Envelope<crate::ActivatorApi<Of<G>, S, Mail<Of<G>, S>>, S>: Send,
                Envelope<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
                crate::host::Mailbox<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
            ],
            [
                S: Sync,
                crate::host::Asks<S>: Send,
                Done<S>: Send,
                Finished<S>: Send,
                Inbox<SpawnApi<crate::binding::SendTask>, S>: Send,
                crate::host::Mailbox<SpawnApi<crate::binding::SendTask>, S>: Send,
                crate::host::ReplySender<S>: Send,
                crate::host::ReplyReceiver<S>: Send,
            ],
            [
                ChannelsOf<S>: crate::binding::SendChannels,
                Envelope<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
                crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
                Ask<S>: Send,
                Asker<S>: Send,
                I::Key: Send,
                Envelope<I, S, Mail<I, S>>: Send,
                crate::host::Resolution<I, S, Mail<I, S>>: Send,
                crate::host::Resolver<I, S, Mail<I, S>>: Send,
            ],
            [
                ChannelsOf<S>: crate::binding::SendChannels,
                Envelope<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
                Envelope<crate::ActivatorApi<StoreApi<G>, S, Mail<StoreApi<G>, S>>, S>: Send,
                crate::host::Mailbox<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
                crate::host::Mailbox<crate::ActivatorApi<StoreApi<G>, S, Mail<StoreApi<G>, S>>, S>: Send,
                crate::host::Resolution<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
                crate::host::Resolver<StoreApi<G>, S, Mail<StoreApi<G>, S>>: Send,
                Key<G>: Send,
            ],
            [
                S: Sync,
                <S::Binding as Binding>::Sleep: Send,
                crate::host::ReplySender<S>: Send,
                crate::host::ReplyReceiver<S>: Send,
                crate::host::Asks<S>: Send,
                Mail<I, S>: Send,
                Envelope<I, S, Mail<I, S>>: Send,
                crate::host::Resolution<I, S, Mail<I, S>>: Send,
                Inbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
                Inbox<I, S, Mail<I, S>>: Send,
                Activator<I, S, crate::binding::SendTask, Mail<I, S>>: Send + Sync,
                Done<S>: Send,
                Stop<S>: Send,
                crate::host::Stopper<S>: Send,
                Finished<S>: Send,
                crate::host::DeadlineSender<S>: Send,
                crate::host::DeadlineReceiver<S>: Send,
                I::Key: Send,
                crate::host::StandingReceiver<S>: Send,
                crate::host::Resolver<I, S, Mail<I, S>>: Send,
                crate::host::Mailbox<I, S, Mail<I, S>>: Send,
                Ask<S>: Send,
                Asker<S>: Send,
                crate::Offer<I, S, Mail<I, S>>: Send,
                <ChannelsOf<S> as Channels>::Receiver<Parked<I, S, Mail<I, S>>>: Send,
                Envelope<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
                Envelope<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
                crate::host::Mailbox<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
                crate::host::Mailbox<crate::ActivatorApi<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>, S>: Send,
                crate::host::Resolution<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
                crate::host::Resolver<SpawnApi<crate::binding::SendTask>, S, Mail<SpawnApi<crate::binding::SendTask>, S>>: Send,
                <crate::ActivatorApi<I, S, Mail<I, S>> as GrainInterface>::Request: Send,
                crate::host::Mailbox<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send + Sync,
                ChannelsOf<S>: crate::binding::SendChannels,
                Envelope<crate::ActivatorApi<I, S, Mail<I, S>>, S>: Send,
                Envelope<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
                crate::host::Mailbox<teatro::system::DirectoryApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
            ],
            [
                G: Send,
            ],
            [
                S: Sync,
                <S::Binding as Binding>::Sleep: Send,
                crate::host::ReplySender<S>: Send,
                crate::host::ReplyReceiver<S>: Send,
                crate::host::Mailbox<crate::cluster::CallsApi<S>, S>: Send,
                Envelope<crate::cluster::CallsApi<S>, S>: Send,
                crate::host::Mailbox<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
                Envelope<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
            ]
        );
    };
}

/// What the lists of `each_flavor` name, for the flavor modules of the
/// children.
mod prelude {
    pub(super) use teatro::GrainInterface;
    pub(super) use teatro::system::SpawnApi;
    pub(super) use teatro::system::StoreApi;

    pub(super) use super::Key;
    pub(super) use super::Of;
    pub(super) use crate::activator::Activator;
    pub(super) use crate::activator::Parked;
    pub(super) use crate::binding::Binding;
    pub(super) use crate::binding::Channels;
    pub(super) use crate::host::Ask;
    pub(super) use crate::host::Asker;
    pub(super) use crate::host::ChannelsOf;
    pub(super) use crate::host::Done;
    pub(super) use crate::host::Envelope;
    pub(super) use crate::host::Finished;
    pub(super) use crate::host::Host;
    pub(super) use crate::host::Inbox;
    pub(super) use crate::host::Mail;
    pub(super) use crate::host::Stop;
}

mod activators;
mod ending;
mod fence;
mod persist;
mod pinned;
mod stateless;
mod stored_turns;
mod turns;
mod virtual_grain;

macro_rules! flavor {
    (
        $doc:literal,
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($extra:tt)*],
        [$($activated:tt)*],
        [$($spawner:tt)*],
        [$($reach:tt)*],
        [$($stored:tt)*],
        [$($interface:tt)*],
        [$($pool:tt)*],
        [$($handback:tt)*]
    ) => {
        #[doc = $doc]
        pub mod $flavor {
            pub use crate::activation::activators::$flavor::host_remote;
            pub(crate) use crate::activation::activators::$flavor::spawn_at_boot;
            pub use crate::activation::pinned::$flavor::PinAll;
            pub use crate::activation::pinned::$flavor::pin;
            pub use crate::activation::pinned::$flavor::pin_all;
            pub(crate) use crate::activation::pinned::$flavor::pinned_task;
            pub use crate::activation::pinned::$flavor::pool;
            pub use crate::activation::pinned::$flavor::spawner;
            pub use crate::activation::stateless::$flavor::host_stateless;
            pub use crate::activation::virtual_grain::$flavor::HostVirtual;
            pub use crate::activation::virtual_grain::$flavor::host_stored;
            pub use crate::activation::virtual_grain::$flavor::host_virtual;
            pub use crate::channel::$flavor::channel;
            pub use crate::clock::$flavor::clock;
            pub use crate::cluster::$flavor::network;
            pub use crate::reminders::$flavor::host_reminders;
            pub use crate::topic::$flavor::topic;
        }
    };
}

each_flavor!(flavor);
