//! The two flavours of the engine, [`Local`] and [`Shared`], and what differs
//! between them. Also what a silo must be for its futures to move between
//! threads: one bound for the silo and one for each interface it routes,
//! instead of a list of the channel ends those futures hold.

use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;
use core::time::Duration;

use duplicate::duplicate;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::LocalDispatch;
use teatro::system::DirectoryApi;
use teatro::system::IngressApi;
use teatro::system::LinkApi;

use crate::activator::ActivatorApi;
use crate::activator::Parked;
use crate::binding::Binding;
use crate::binding::Channels;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::channel::ChannelApi;
use crate::clock::Flushed;
use crate::clock::Told;
use crate::clock::Wake;
use crate::cluster::BufferOf;
use crate::cluster::CallsApi;
use crate::cluster::PeerOf;
use crate::context::Cx;
use crate::context::Responder;
use crate::host::Ask;
use crate::host::ChannelsOf;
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
            ///     #[silo_only]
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

/// How a [`Clock`](crate::clock::Clock) runs: the task its sleeper runs to tell a grain it is
/// due, and the [`Wake`] it keeps for that grain.
pub trait ClockFlavor: Sized + 'static {
    /// The task telling a grain it is due.
    type Task: Future<Output = ()> + Unpin + 'static;
    /// The task telling a grain it is due, and how that went.
    type Telling: Future<Output = Told> + Unpin + 'static;
    /// The [`Wake`] of a grain, boxed in a [`WakeAt`](crate::clock::WakeAt).
    type Wake: ?Sized + Wake<Self>;
    /// What takes what a clock hands over, boxed in a [`Flush`](crate::clock::Flush).
    type HandOver: ?Sized + FnOnce(Flushed<Self>);
    /// What takes the count of a [`Settle`](crate::clock::Settle), boxed in it, and tells whether
    /// anybody still wants it.
    type Settled: ?Sized + FnOnce(usize) -> bool;
}

/// A silo running local grains, whose tasks are [`LocalTask`]s and stay on
/// their thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Local {}

/// A silo running `Send` grains, whose tasks are [`SendTask`]s and may move
/// between threads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Shared {}

impl ClockFlavor for Local {
    type Task = LocalTask;
    type Telling = Pin<Box<dyn Future<Output = Told>>>;
    type Wake = dyn Wake<Self>;
    type HandOver = dyn FnOnce(Flushed<Self>);
    type Settled = dyn FnOnce(usize) -> bool;
}

impl ClockFlavor for Shared {
    type Task = SendTask;
    type Telling = Pin<Box<dyn Future<Output = Told> + Send>>;
    type Wake = dyn Wake<Self> + Send + Sync;
    type HandOver = dyn FnOnce(Flushed<Self>) + Send;
    type Settled = dyn FnOnce(usize) -> bool + Send + Sync;
}

/// A flavour whose futures wait for room in the mailboxes of `C` that hold
/// `T`: any value for [`Local`], one that is `Send` for [`Shared`].
pub(crate) trait Carries<T: 'static, C: Channels> {
    /// [`Channels::reserve`], as a future of this flavour.
    fn reserve(sender: &C::Sender<T>) -> impl Future<Output = Option<C::Permit<'_, T>>>;
}

impl<T: 'static, C: Channels> Carries<T, C> for Local {
    fn reserve(sender: &C::Sender<T>) -> impl Future<Output = Option<C::Permit<'_, T>>> {
        C::reserve(sender)
    }
}

impl<T: Send + 'static, C: SendChannels> Carries<T, C> for Shared {
    fn reserve(sender: &C::Sender<T>) -> impl Future<Output = Option<C::Permit<'_, T>>> {
        C::reserve_send(sender)
    }
}

/// A flavour that runs the turns of `G` on silos `S`: through
/// [`LocalDispatch`] for [`Local`], and through [`Dispatch`] for [`Shared`].
///
/// Its futures say nothing of `Send`, and need not: where the flavour is
/// known, which is wherever a task is made, the compiler sees through them to
/// those of [`Dispatch`], which are.
pub(crate) trait Runs<G: Grain, S: Silo> {
    /// The requests `G` takes.
    type Mailbox: From<<G::Interface as GrainInterface>::Request> + 'static;

    /// Whether `request` needs a write turn.
    fn access(request: &Self::Mailbox) -> Access;

    /// Run the handler of `grain` for `request`.
    fn dispatch(
        grain: &mut G,
        request: Self::Mailbox,
        cx: &mut Cx<S, G::Interface>,
        responder: &mut Responder<S, G::Interface>,
    ) -> impl Future<Output = Result<(), G::Error>>;

    /// Run the query handler of `grain` for a read `request`, or hand a
    /// write request back.
    fn query(
        grain: &G,
        request: Self::Mailbox,
        cx: &mut Cx<S, G::Interface>,
        responder: &mut Responder<S, G::Interface>,
    ) -> impl Future<Output = Result<Result<(), G::Error>, Self::Mailbox>>;
}

impl<G, S: Silo> Runs<G, S> for Local
where
    G: LocalDispatch<Cx<S, <G as Grain>::Interface>, Responder<S, <G as Grain>::Interface>>,
{
    type Mailbox = G::Mailbox;

    fn access(request: &G::Mailbox) -> Access {
        G::access(request)
    }

    fn dispatch(
        grain: &mut G,
        request: G::Mailbox,
        cx: &mut Cx<S, G::Interface>,
        responder: &mut Responder<S, G::Interface>,
    ) -> impl Future<Output = Result<(), G::Error>> {
        grain.dispatch(request, cx, responder)
    }

    fn query(
        grain: &G,
        request: G::Mailbox,
        cx: &mut Cx<S, G::Interface>,
        responder: &mut Responder<S, G::Interface>,
    ) -> impl Future<Output = Result<Result<(), G::Error>, G::Mailbox>> {
        grain.query(request, cx, responder)
    }
}

impl<G, S: Silo> Runs<G, S> for Shared
where
    G: Dispatch<Cx<S, <G as Grain>::Interface>, Responder<S, <G as Grain>::Interface>>,
{
    type Mailbox = G::Mailbox;

    fn access(request: &G::Mailbox) -> Access {
        G::access(request)
    }

    fn dispatch(
        grain: &mut G,
        request: G::Mailbox,
        cx: &mut Cx<S, G::Interface>,
        responder: &mut Responder<S, G::Interface>,
    ) -> impl Future<Output = Result<(), G::Error>> {
        grain.dispatch(request, cx, responder)
    }

    fn query(
        grain: &G,
        request: G::Mailbox,
        cx: &mut Cx<S, G::Interface>,
        responder: &mut Responder<S, G::Interface>,
    ) -> impl Future<Output = Result<Result<(), G::Error>, G::Mailbox>> {
        grain.query(request, cx, responder)
    }
}

/// A flavour that carries what a grain of `J` and its activator read, where
/// its mailbox holds `R`.
pub(crate) trait Reaches<J: GrainInterface, S: Silo, R: 'static>:
    Carries<Envelope<J, S, R>, ChannelsOf<S>>
    + Carries<Envelope<ActivatorApi<J, S, R>, S>, ChannelsOf<S>>
{
}

impl<F, J: GrainInterface, S: Silo, R: 'static> Reaches<J, S, R> for F where
    F: Carries<Envelope<J, S, R>, ChannelsOf<S>>
        + Carries<Envelope<ActivatorApi<J, S, R>, S>, ChannelsOf<S>>
{
}

/// A flavour that carries what the calls grain and the links of a silo read:
/// all that a message for another silo passes through.
pub(crate) trait Crosses<S: Silo>:
    Carries<Calls<S>, ChannelsOf<S>> + Carries<Links<S>, ChannelsOf<S>>
{
}

impl<F, S: Silo> Crosses<S> for F where
    F: Carries<Calls<S>, ChannelsOf<S>> + Carries<Links<S>, ChannelsOf<S>>
{
}
