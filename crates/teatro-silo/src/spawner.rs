use alloc::boxed::Box;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use duplicate::duplicate;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::Pinned;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::Wanted;

use crate::activation::PinnedJob;
use crate::activation::Requests;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::binding::SpawnLocal;
use crate::context::Cx;
use crate::flavor::SendSilo;
use crate::flavor::Shared;
use crate::flavor::Spawns;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Hold;
use crate::host::ReceiptSender;
use crate::host::Released;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::part::MakesTask;

/// The executor refused a task, so it never runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Refused;

/// Have the silo's binding run the task `start` makes, once the silo is shared.
pub(crate) fn spawn_at_boot<F, S>(
    boot: &mut Boot<S>,
    start: impl FnOnce(&SiloHandle<S>) -> F::Boxed<()> + 'static,
) where
    F: Spawns<S::Binding>,
    S: Silo,
{
    boot.defer(move |silo| F::spawn(silo.binding(), start(silo)).map_err(|_task| Refused));
}

/// The silo's [`SpawnApi`] grain: runs the tasks other grains hand it, such
/// as the activations an activator starts, on the silo's binding.
///
/// While the executor has no room for a task, the spawner keeps it and takes
/// no other, so that its mailbox fills and whoever hands it more tasks waits
/// for room there, or learns that there is none. A task that carries an
/// outcome, whose sender nobody could tell to try again, may come by the
/// spawner's [lane](teatro::GrainInterface::LANE) while the mailbox is full;
/// the spawner takes turns between the two. It drops a task only once the
/// executor is gone.
///
/// `F` is [`LocalTask`] on silos running local grains and [`SendTask`] on
/// silos running `Send` grains.
#[derive_where(Debug, Default)]
#[derive_where(skip_inner(Debug))]
#[derive(Dispatch)]
pub struct Spawner<F>(PhantomData<fn(F)>);

impl<F: Future<Output = ()> + 'static> Grain for Spawner<F> {
    type Interface = SpawnApi<F>;
    type Error = Refused;
}

impl<F: Future<Output = ()> + 'static> Pinned for Spawner<F> {}

duplicate! {
    [
        tasks       spawns       offers;
        [LocalTask] [SpawnLocal] [offer_local];
        [SendTask]  [Spawn]      [offer];
    ]
    impl<S> Handle<Run<tasks>, Cx<S, SpawnApi<tasks>>> for Spawner<tasks>
    where
        S: Silo<Binding: spawns>,
    {
        async fn handle(
            &mut self,
            Run(task): Run<tasks>,
            cx: &mut Cx<S, SpawnApi<tasks>>,
        ) -> Result<(), Refused> {
            let offered = cx.silo().binding().offers(task).await;
            offered.map_err(|_task| Refused)
        }
    }
}

impl<S> MakesTask<PinnedJob<Spawner<SendTask>, S>, Shared> for S
where
    S: SendSilo + Silo<Binding: Spawn>,
    ReplySender<S>: Send,
    ReceiptSender<S>: Send,
    ReplyReceiver<S>: Send,
    Requests<Spawner<SendTask>, S>: Send,
{
    fn task(job: PinnedJob<Spawner<SendTask>, S>) -> SendTask {
        Box::pin(job.run())
    }
}

/// Held by a task that carries the outcome of a call to its grain, or offers
/// an item of a topic, and tells the other end as it is dropped, wherever that
/// is: the outcome or item [left](Self::left), or was given up, as when the
/// task never ran, which an outcome tells only if it was to bring the
/// [reply](Wanted::Reply).
pub(crate) struct Underway<S: Silo> {
    silo: Waiting<S>,
    held: Hold<S>,
    wanted: Wanted,
    left: bool,
}

/// What [`Underway`] tells of an outcome or item that was given up, and when.
pub(crate) struct GaveUp(pub(crate) Duration);

impl<S: Silo> Underway<S> {
    /// What a task holds, and where the grain that starts it reads that it
    /// ended.
    pub(crate) fn new(silo: &SiloHandle<S>, wanted: Wanted) -> (Self, Released<S>) {
        let (held, ended) = ChannelsOf::<S>::channel(Capacity::ONE);
        let underway = Self {
            silo: silo.waiting(),
            held,
            wanted,
            left: false,
        };
        (underway, ended)
    }

    /// What the outcome is to tell its grain.
    pub(crate) const fn wanted(&self) -> Wanted {
        self.wanted
    }

    /// The outcome is in its grain's mailbox, or with the silo's ingress,
    /// which answers for it from now on; or whoever the item was offered to
    /// took it.
    pub(crate) fn left(mut self) {
        self.left = true;
    }
}

impl<S: Silo> Drop for Underway<S> {
    fn drop(&mut self) {
        let told = if self.left || self.wanted == Wanted::Acknowledgement {
            Reply(Box::new(()))
        } else if let Some(silo) = self.silo.hold() {
            Reply(Box::new(GaveUp(silo.binding().now())))
        } else {
            // The grain that started the task is gone with its silo.
            return;
        };
        let _spawner_gone = ChannelsOf::<S>::try_send(&self.held, Ok(told));
    }
}

/// Have the silo's spawner run the task `build` makes of `value`, which
/// carries the outcome of a call, which is to tell what is `wanted`, and holds
/// the [`Underway`] it is given: the silo's drains wait for it from now on.
/// Hands `value` back when the spawner's mailbox has no room, and then nothing
/// is built, nor counted.
pub(crate) fn try_spawn_carrying<S, F, T>(
    silo: &SiloHandle<S>,
    wanted: Wanted,
    value: T,
    build: impl FnOnce(T, Underway<S>) -> F,
) -> Result<(), T>
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    let host = <S as Route<SpawnApi<F>>>::host(silo);
    host.try_deliver(silo, (), value, |(), value| {
        carrying(silo, wanted, value, build)
    })
}

/// [`try_spawn_carrying`], whose task goes into the spawner's
/// [lane](teatro::GrainInterface::LANE) while the mailbox is full. Hands
/// `value` back when neither takes it, as when the silo hosts no spawner or
/// the binding bounds the lane too.
pub(crate) fn try_spawn_carrying_beside<S, F, T>(
    silo: &SiloHandle<S>,
    wanted: Wanted,
    value: T,
    build: impl FnOnce(T, Underway<S>) -> F,
) -> Result<(), T>
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    let host = <S as Route<SpawnApi<F>>>::host(silo);
    host.try_deliver_beside(silo, (), value, |(), value| {
        carrying(silo, wanted, value, build)
    })
}

/// Asks the spawner to run the task `build` makes of `value`, and tells it
/// when that ended.
fn carrying<S, F, T>(
    silo: &SiloHandle<S>,
    wanted: Wanted,
    value: T,
    build: impl FnOnce(T, Underway<S>) -> F,
) -> Envelope<SpawnApi<F>, S>
where
    S: Silo,
    F: Future<Output = ()> + 'static,
{
    let (underway, ended) = Underway::new(silo, wanted);
    Envelope::internal((), Run(build(value, underway)).into()).outlasted_by(ended)
}

pub(crate) fn spawn_detached<S, F>(silo: &SiloHandle<S>, task: F) -> bool
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    try_spawn_detached(silo, task).is_ok()
}

/// [`spawn_detached`], handing `task` back when the spawner did not take
/// it.
pub(crate) fn try_spawn_detached<S, F>(silo: &SiloHandle<S>, task: F) -> Result<(), F>
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    try_spawn_with(silo, task, |task| task)
}

/// Have the silo's spawner run the task `build` makes of `value`. Hands
/// `value` back when the spawner has no room, and then nothing is built.
pub(crate) fn try_spawn_with<S, F, T>(
    silo: &SiloHandle<S>,
    value: T,
    build: impl FnOnce(T) -> F,
) -> Result<(), T>
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    <S as Route<SpawnApi<F>>>::host(silo).try_deliver(silo, (), value, |key, value| {
        Envelope::internal(key, Run(build(value)).into())
    })
}
