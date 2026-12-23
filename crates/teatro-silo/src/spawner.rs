use alloc::boxed::Box;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;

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
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Hold;
use crate::host::Released;
use crate::host::Reply;

/// The executor refused a task, so it never runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Refused;

/// The silo's [`SpawnApi`] grain: runs the tasks other grains hand it, such
/// as the activations an activator starts, on the silo's binding.
///
/// While the executor has no room for a task, the spawner keeps it and takes
/// no other, so that its mailbox fills and whoever hands it more tasks waits
/// for room there, or learns that there is none. It drops a task only once
/// the executor is gone.
///
/// `F` is [`LocalTask`] on silos running local grains and [`SendTask`] on
/// silos running `Send` grains.
#[derive_where(Debug, Default)]
#[derive_where(skip_inner(Debug))]
#[derive(LocalDispatch, Dispatch)]
pub struct Spawner<F>(PhantomData<fn(F)>);

impl<F: Future<Output = ()> + 'static> Grain for Spawner<F> {
    type Interface = SpawnApi<F>;
    type Error = Refused;
}

impl<F: Future<Output = ()> + 'static> Pinned for Spawner<F> {}

impl<S> LocalHandle<Run<LocalTask>, Cx<S, SpawnApi<LocalTask>>> for Spawner<LocalTask>
where
    S: Silo<Binding: SpawnLocal>,
{
    async fn handle(
        &mut self,
        Run(task): Run<LocalTask>,
        cx: &mut Cx<S, SpawnApi<LocalTask>>,
    ) -> Result<(), Refused> {
        let offered = cx.silo().binding().offer_local(task).await;
        offered.map_err(|_task| Refused)
    }
}

impl<S> Handle<Run<SendTask>, Cx<S, SpawnApi<SendTask>>> for Spawner<SendTask>
where
    S: Silo<Binding: Spawn> + Sync,
{
    fn handle(
        &mut self,
        Run(task): Run<SendTask>,
        cx: &mut Cx<S, SpawnApi<SendTask>>,
    ) -> impl Future<Output = Result<(), Refused>> + Send {
        let silo = cx.silo();
        async move { silo.binding().offer(task).await.map_err(|_task| Refused) }
    }
}

/// What the outcome of a call is to the grain it goes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Nature {
    /// A message: once it is lost, nothing brings it back, so the silo
    /// [hears](Silo::undelivered) of it and its drains count it.
    Message,
    /// Only an acknowledgement: a grain that does not get it sends its request
    /// again, so losing it loses no message, and nobody is told.
    Acknowledgement,
}

/// Held by a task that carries the outcome of a call to its grain, and tells
/// the other end as it is dropped, wherever that is: the outcome
/// [left](Self::left), or was given up, as when the task never ran, which only
/// a [message](Nature::Message) tells.
pub(crate) struct Underway<S: Silo> {
    silo: &'static S,
    held: Hold<S>,
    nature: Nature,
    left: bool,
}

/// What [`Underway`] tells of an outcome that was given up, and when.
pub(crate) struct GaveUp(pub(crate) Duration);

impl<S: Silo> Underway<S> {
    /// What a task holds, and where the grain that starts it reads that it
    /// ended.
    pub(crate) fn new(silo: &'static S, nature: Nature) -> (Self, Released<S>) {
        let (held, ended) = ChannelsOf::<S>::channel(Capacity::ONE);
        let underway = Self {
            silo,
            held,
            nature,
            left: false,
        };
        (underway, ended)
    }

    /// What the outcome is to its grain.
    pub(crate) const fn nature(&self) -> Nature {
        self.nature
    }

    /// The outcome is in its grain's mailbox, or with the silo's ingress,
    /// which answers for it from now on.
    pub(crate) fn left(mut self) {
        self.left = true;
    }
}

impl<S: Silo> Drop for Underway<S> {
    fn drop(&mut self) {
        let told = if self.left || self.nature == Nature::Acknowledgement {
            Reply(Box::new(()))
        } else {
            Reply(Box::new(GaveUp(self.silo.binding().now())))
        };
        let _spawner_gone = ChannelsOf::<S>::try_send(&self.held, Ok(told));
    }
}

/// Have the silo's spawner run the task `build` makes of `value`, which
/// carries the outcome of a call, of the given `nature`, and holds the
/// [`Underway`] it is given: the silo's drains wait for it from now on. Hands
/// `value` back when the spawner has no room, and then nothing is built, nor
/// counted.
pub(crate) fn try_spawn_carrying<S, F, T>(
    silo: &'static S,
    nature: Nature,
    value: T,
    build: impl FnOnce(T, Underway<S>) -> F,
) -> Result<(), T>
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    Route::<SpawnApi<F>>::host(silo).try_deliver(silo, (), value, |key, value| {
        let (underway, ended) = Underway::new(silo, nature);
        Envelope::internal(key, Run(build(value, underway)).into()).outlasted_by(ended)
    })
}

pub(crate) fn spawn_detached<S, F>(silo: &'static S, task: F) -> bool
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    try_spawn_detached(silo, task).is_ok()
}

/// [`spawn_detached`], handing `task` back when the spawner did not take
/// it.
pub(crate) fn try_spawn_detached<S, F>(silo: &'static S, task: F) -> Result<(), F>
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    try_spawn_with(silo, task, |task| task)
}

/// Have the silo's spawner run the task `build` makes of `value`. Hands
/// `value` back when the spawner has no room, and then nothing is built.
pub(crate) fn try_spawn_with<S, F, T>(
    silo: &'static S,
    value: T,
    build: impl FnOnce(T) -> F,
) -> Result<(), T>
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    Route::<SpawnApi<F>>::host(silo).try_deliver(silo, (), value, |key, value| {
        Envelope::internal(key, Run(build(value)).into())
    })
}
