//! What a silo must be for its futures to move between threads: one bound
//! for the silo and one for each interface it routes, instead of a list of
//! the channel ends those futures hold.

use core::time::Duration;

use duplicate::duplicate;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::system::DirectoryApi;
use teatro::system::IngressApi;
use teatro::system::LinkApi;

use crate::activator::ActivatorApi;
use crate::activator::Parked;
use crate::binding::Binding;
use crate::binding::Channels;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::Silo;
use crate::channel::ChannelApi;
use crate::cluster::BufferOf;
use crate::cluster::CallsApi;
use crate::cluster::PeerOf;
use crate::host::Ask;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Reply;
use crate::host::Resolved;
use crate::host::Sight;
use crate::host::Standing;

type Answered = Result<Reply, CallError>;
type Calls<S> = Envelope<CallsApi<S>, S>;
type Links<S> = Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>;
type Ingress<S> = Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>;
type Directory<S> = Envelope<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>;
type Persistent<S> = Envelope<ChannelApi<S>, S>;
type Mailed<J, S> = Envelope<J, S, Mail<J, S>>;
/// What a pinned grain reads: its interface's requests, which a route's mail
/// need not be.
type Requested<J, S> = Envelope<J, S>;
type Sought<J, S> = Envelope<ActivatorApi<J, S>, S>;
type Asked<J, S> = Envelope<ActivatorApi<J, S, Mail<J, S>>, S>;
type Found<J, S> = Resolved<J, S, Mail<J, S>>;
type Kept<J, S> = Parked<J, S, Mail<J, S>>;

duplicate! {
    [
        declared this;
        [
            /// A silo whose futures move between threads: its sleeps, its
            /// replies and the mailboxes of the grains it runs for itself
            /// are `Send`.
            ///
            /// Every silo that is [`Sync`] and whose binding has `Send`
            /// sleeps, and channels that implement [`SendChannels`] with `Send`
            /// ends for `Send` values, and `Sync` senders where the engine
            /// shares them, is one: there is nothing to implement. Code generic
            /// over the silo asks for [`SharedRoute`] instead where it sends to
            /// grains of an interface.
            pub trait SharedSilo
        ] [Self];
        [impl<S> SharedSilo for S where S] [S];
    ]
    declared: Sync
        + Silo<
            Binding: Binding<
                Sleep: Send,
                Channels: SendChannels<
                    Sender<Answered>: Send,
                    Receiver<Answered>: Send,
                    Sender<()>: Send,
                    Receiver<()>: Send,
                    Sender<Duration>: Send,
                    Receiver<Duration>: Send,
                    Sender<Standing>: Send + Sync,
                    Receiver<Standing>: Send,
                    Sender<Ask<this>>: Send + Sync,
                    Receiver<Ask<this>>: Send,
                    Sender<usize>: Send,
                    Sender<Sight>: Send,
                    Sender<Done<this>>: Send,
                    Receiver<Done<this>>: Send,
                    Sender<Calls<this>>: Send,
                    Sender<Links<this>>: Send,
                    Sender<Ingress<this>>: Send,
                    Sender<Directory<this>>: Send,
                    Sender<Persistent<this>>: Send,
                >,
            >,
        >
    {
    }
}

duplicate! {
    [
        declared this;
        [
            /// A [`SharedSilo`] that routes `J`, and whose messages to
            /// grains of `J` move between threads.
            ///
            /// Every [`SharedSilo`] with a [`Route`] for `J` whose
            /// [`Mail`](Route::Mail) and requests are `Send`, on channels as
            /// [`SharedSilo`] describes them, is one: there is nothing to
            /// implement.
            ///
            /// # Examples
            ///
            /// A task that any thread may run, on any silo with counters:
            ///
            /// ```
            /// use teatro::{GrainId, SiloOnly};
            /// use teatro_silo::{Client, SendTask, SharedRoute, SharedSilo, Silo};
            ///
            /// #[derive(teatro::Message)]
            /// #[message(name = "counter.add", reply = u64)]
            /// struct Add(u64);
            ///
            /// #[teatro::interface(name = "counter", version = 1, key = u64, placement = SiloOnly)]
            /// trait CounterApi {
            ///     #[accepts]
            ///     #[local]
            ///     fn add(_: Add);
            /// }
            ///
            /// fn count<S: SharedRoute<CounterApi>>(silo: &'static S) -> SendTask {
            ///     Box::pin(async move {
            ///         let counter = GrainId::<CounterApi>::new(7);
            ///         if let Ok(added) = Client::new(silo).request(&counter, Add(1)).await {
            ///             let _total = added.reply().await;
            ///         }
            ///         pause(silo).await;
            ///     })
            /// }
            ///
            /// fn pause<S: SharedSilo>(silo: &'static S) -> impl Future<Output = ()> + Send {
            ///     use teatro_silo::Binding as _;
            ///
            ///     async move { silo.binding().sleep(silo.config().response_timeout).await }
            /// }
            /// ```
            pub trait SharedRoute<J: GrainInterface<Key: Send>>
        ] [Self];
        [impl<J: GrainInterface<Key: Send>, S> SharedRoute<J> for S where S] [S];
    ]
    declared: SharedSilo
        + Route<
            J,
            Mail: Send,
            Binding: Binding<
                Channels: Channels<
                    Sender<Mailed<J, this>>: Send,
                    Receiver<Mailed<J, this>>: Send,
                    Sender<Asked<J, this>>: Send,
                    Receiver<Asked<J, this>>: Send,
                    Sender<Found<J, this>>: Send,
                    Receiver<Found<J, this>>: Send,
                    Sender<Kept<J, this>>: Send,
                    Receiver<Kept<J, this>>: Send,
                    Sender<Requested<J, this>>: Send + Sync,
                    Receiver<Requested<J, this>>: Send,
                    Sender<Sought<J, this>>: Send + Sync,
                >,
            >,
        >
    {
    }
}
