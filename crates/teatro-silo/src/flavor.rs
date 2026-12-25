//! The two flavours of the engine, [`Local`] and [`Shared`], and what differs
//! between them. Also what a silo must be for its futures to move between
//! threads: one bound for the silo and one for each interface it routes,
//! instead of a list of the channel ends those futures hold.

use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;
use core::time::Duration;

use duplicate::duplicate;
use duplicate::duplicate_item;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::system::DirectoryApi;
use teatro::system::GrainLinkApi;
use teatro::system::IngressApi;
use teatro::system::LinkApi;
use teatro::system::Undeliverable;

use crate::activator::ActivatorApi;
use crate::activator::Parked;
use crate::binding::Binding;
use crate::binding::Channels;
use crate::binding::Handles;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::binding::SpawnLocal;
use crate::channel::ChannelApi;
use crate::clock::Flushed;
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
use crate::host::Receipt;
use crate::host::Reply;
use crate::host::Resolved;
use crate::host::Sight;
use crate::host::Standing;
use crate::part::MakesTask;

type Answered = Result<Reply, CallError>;
type Calls<S> = Envelope<CallsApi<S>, S>;
type Links<S> = Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>;
type Named<S> = Envelope<GrainLinkApi<BufferOf<S>, PeerOf<S>>, S>;
type Ingress<S> = Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>;
/// What the directory reads.
pub(crate) type Told<S> = Envelope<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>;
type Persistent<S> = Envelope<ChannelApi<S>, S>;
type Mailed<J, S> = Envelope<J, S, Mail<J, S>>;
/// What a pinned grain reads: its interface's requests, which a route's mail
/// need not be.
type Requested<J, S> = Envelope<J, S>;
type Sought<J, S> = Envelope<ActivatorApi<J, S>, S>;
/// What the activator of `J` reads.
pub(crate) type Heard<J, S> = Envelope<ActivatorApi<J, S, Mail<J, S>>, S>;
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
            /// Every silo that is [`Send`] and [`Sync`], and whose binding has
            /// `Send` sleeps, [`Handles`](crate::Handles) that are `Send` and
            /// `Sync` for such a silo, and channels that implement
            /// [`SendChannels`] with `Send` ends for `Send` values, and `Sync`
            /// senders where the engine shares them, is one: there is nothing
            /// to implement. Code generic over the silo asks for
            /// [`SharedRoute`] instead where it sends to grains of an
            /// interface.
            pub trait SharedSilo
        ] [Self];
        [impl<S> SharedSilo for S where S] [S];
    ]
    declared: Sync
        + Silo<
            Binding: Binding<
                Sleep: Send,
                Handles: Handles<Ref<this>: Send + Sync, Weak<this>: Send + Sync>,
                Channels: SendChannels<
                    Sender<Answered>: Send,
                    Receiver<Answered>: Send,
                    Sender<Receipt<this>>: Send,
                    Receiver<Receipt<this>>: Send,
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
                    Sender<Named<this>>: Send,
                    Sender<Ingress<this>>: Send,
                    Sender<Told<this>>: Send,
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
            /// use teatro_silo::silo::SiloHandle;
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
            /// fn count<S: SharedRoute<CounterApi>>(silo: SiloHandle<S>) -> SendTask {
            ///     Box::pin(async move {
            ///         let counter = GrainId::<CounterApi>::new(7);
            ///         if let Ok(added) = Client::new(&silo).request(&counter, Add(1)).await {
            ///             let _total = added.reply().await;
            ///         }
            ///         pause(&silo).await;
            ///     })
            /// }
            ///
            /// fn pause<S: SharedSilo>(silo: &SiloHandle<S>) -> impl Future<Output = ()> + Send {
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
                    Sender<Heard<J, this>>: Send,
                    Receiver<Heard<J, this>>: Send,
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

/// A silo whose handles move between threads, as those of any [`Sync`] and
/// [`Send`] silo do on a binding of several threads.
pub(crate) trait SendSilo:
    Silo<Binding: Binding<Handles: Handles<Ref<Self>: Send + Sync, Weak<Self>: Send + Sync>>>
{
}

impl<S> SendSilo for S where
    S: Silo<Binding: Binding<Handles: Handles<Ref<S>: Send + Sync, Weak<S>: Send + Sync>>>
{
}

mod sealed {
    #[expect(
        unnameable_types,
        reason = "nobody outside this crate can name it, which is what seals `Flavor`"
    )]
    pub trait Sealed {}

    impl Sealed for super::Local {}
    impl Sealed for super::Shared {}
}

/// The flavour of a silo, [`Local`] or [`Shared`]: which tasks it runs. There
/// is no other, and none can be added outside this crate.
pub trait Flavor: sealed::Sealed + Sized + 'static {
    /// A boxed future that ends with a `T`. One that ends with nothing is a
    /// task the silo hands to its binding.
    type Boxed<T: 'static>: Future<Output = T> + Unpin + 'static;
    /// What hears of the messages given up, where the address of a peer is a
    /// `P`, boxed in a [`part::Undelivered`](crate::part::Undelivered).
    type Hears<P: 'static>: ?Sized + Fn(&Undeliverable<P>);
}

/// The kind of grains a clock wakes: [`Local`](crate::binding::Local) or
/// [`Shared`](crate::binding::Shared).
pub trait ClockFlavor: Flavor {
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

/// A silo whose tasks are [`SendTask`]s and may move between threads: its
/// grains, and what their handlers hold while they wait, are `Send`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Shared {}

impl Flavor for Local {
    type Boxed<T: 'static> = Pin<Box<dyn Future<Output = T>>>;
    type Hears<P: 'static> = dyn Fn(&Undeliverable<P>);
}

impl Flavor for Shared {
    type Boxed<T: 'static> = Pin<Box<dyn Future<Output = T> + Send>>;
    type Hears<P: 'static> = dyn Fn(&Undeliverable<P>) + Send + Sync;
}

impl ClockFlavor for Local {
    type Wake = dyn Wake<Self>;
    type HandOver = dyn FnOnce(Flushed<Self>);
    type Settled = dyn FnOnce(usize) -> bool;
}

impl ClockFlavor for Shared {
    type Wake = dyn Wake<Self> + Send + Sync;
    type HandOver = dyn FnOnce(Flushed<Self>) + Send;
    type Settled = dyn FnOnce(usize) -> bool + Send + Sync;
}

/// The flavour silo `S` names for its tasks. The bounds of `S` itself name it
/// so, where `S::Flavor` would make the compiler look for it among them.
pub(crate) type FlavorOf<S> = <S as Silo>::Flavor;

/// The tasks that the spawner of `S` runs.
pub(crate) type TaskOf<S> = <FlavorOf<S> as Flavor>::Boxed<()>;

/// A flavour whose tasks the binding `B` runs: any that spawns local tasks for
/// [`Local`], and `Send` ones for [`Shared`].
pub(crate) trait Spawns<B: Binding>: Flavor {
    /// Have `binding` run `task`, or hand it back when it cannot.
    fn spawn(binding: &B, task: Self::Boxed<()>) -> Result<(), Self::Boxed<()>>;
}

impl<B: SpawnLocal> Spawns<B> for Local {
    fn spawn(binding: &B, task: LocalTask) -> Result<(), LocalTask> {
        binding.spawn_local(task)
    }
}

impl<B: Spawn> Spawns<B> for Shared {
    fn spawn(binding: &B, task: SendTask) -> Result<(), SendTask> {
        binding.spawn(task)
    }
}

/// What one kind of task starts with, and what it then does on a silo of
/// flavour `F`.
///
/// Whatever holds a job asks its flavour for the task, through [`Makes`] or
/// [`MakesOn`].
pub(crate) trait Job<F>: 'static {
    /// What the task ends with: nothing, if a binding is to run it.
    type Output: 'static;

    /// The future the task boxes. It says nothing of `Send`.
    fn run(self) -> impl Future<Output = Self::Output> + 'static;
}

/// A flavour that makes the task of the job `J`, one of this crate alone: for
/// the grains that hosting takes, it is [`MakesOn`].
///
/// Code generic over the flavour cannot say that the future of a job is
/// `Send`. [`Local`] does not need it, and so makes the task of any [`Job`].
/// [`Shared`] has one short impl for each kind of job, beside it: there the
/// flavour and the job are named, and the compiler sees through to what the
/// future holds. Its bounds list what must be `Send` for that.
pub(crate) trait Makes<J, T: 'static = ()>: Flavor {
    /// The task that runs `job`.
    fn task(job: J) -> Self::Boxed<T>;
}

impl<J: Job<Self>> Makes<J, J::Output> for Local {
    fn task(job: J) -> Self::Boxed<J::Output> {
        Box::pin(job.run())
    }
}

/// A flavour whose silo `S` makes the task of the job `J`, one of the jobs of
/// [`part`](crate::part): what hosting a grain asks for.
///
/// - [`Local`] makes the task of any grain whose handlers are written.
/// - [`Shared`] asks the silo, through [`MakesTask`]: only code that knows both
///   the grain and the silo can say that the task is `Send`. [`silo!`] and
///   [`tasks!`] write that. The grains of this crate need nothing.
///
/// There is nothing to implement. Code generic over the silo asks for a trait
/// on the grain instead, such as [`shared::PinAll`](crate::shared::PinAll),
/// which includes this. Only a [`Part`](crate::part::Part) of your own that is
/// generic over the grain may have to name it:
///
/// ```
/// use teatro_silo::binding::{MakesOn, Shared, Spawn};
/// use teatro_silo::part::PinnedJob;
/// use teatro_silo::silo::Silo;
/// # use teatro::grain::Pinned;
///
/// fn hosts<G, S>()
/// where
///     G: Pinned,
///     S: Silo<Binding: Spawn>,
///     Shared: MakesOn<S, PinnedJob<G, S>>,
/// {
/// }
/// ```
///
/// [`silo!`]: crate::silo!
/// [`tasks!`]: crate::tasks
#[diagnostic::on_unimplemented(
    message = "the silo `{S}` does not make the task of `{J}`",
    label = "needs a silo that makes the task of this grain",
    note = "a silo of several threads written by hand names the grain in `tasks!`"
)]
pub trait MakesOn<S, J>: Flavor {
    /// The task that runs `job`.
    fn task(job: J) -> Self::Boxed<()>;
}

impl<S: Silo, J: Job<Self, Output = ()>> MakesOn<S, J> for Local {
    fn task(job: J) -> LocalTask {
        Box::pin(job.run())
    }
}

impl<S: MakesTask<J, Self>, J> MakesOn<S, J> for Shared {
    fn task(job: J) -> SendTask {
        S::task(job)
    }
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

/// What runs the turns of `G` on silos `S`, through [`Dispatch`].
///
/// Its futures say nothing of `Send`, and need not: where the grain is known,
/// which is wherever a task for [`Shared`] is made, the compiler sees through
/// them to those of the handlers.
pub(crate) trait Runs<G: Grain, S: Silo>: 'static {
    /// The requests `G` takes.
    type Mailbox: From<<G::Interface as GrainInterface>::Request> + 'static;

    /// Whether `request` needs a write turn.
    fn access(request: &Self::Mailbox) -> Access;

    /// The request every activation of `G` handles first, if `G` asks for one.
    fn activated() -> Option<Self::Mailbox>;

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

#[duplicate_item(runner; [Local]; [Shared])]
impl<G, S: Silo> Runs<G, S> for runner
where
    G: Dispatch<Cx<S, <G as Grain>::Interface>, Responder<S, <G as Grain>::Interface>>,
{
    type Mailbox = G::Mailbox;

    fn access(request: &G::Mailbox) -> Access {
        G::access(request)
    }

    fn activated() -> Option<G::Mailbox> {
        G::activated()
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

/// A flavour that carries what the calls grain, the links and the grain links
/// of a silo read: all that a message for another silo passes through.
pub(crate) trait Crosses<S: Silo>:
    Carries<Calls<S>, ChannelsOf<S>>
    + Carries<Links<S>, ChannelsOf<S>>
    + Carries<Named<S>, ChannelsOf<S>>
{
}

impl<F, S: Silo> Crosses<S> for F where
    F: Carries<Calls<S>, ChannelsOf<S>>
        + Carries<Links<S>, ChannelsOf<S>>
        + Carries<Named<S>, ChannelsOf<S>>
{
}
