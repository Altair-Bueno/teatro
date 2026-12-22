use core::future::Future;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;

use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::binding::SpawnLocal;
use crate::context::Cx;
use crate::host::Envelope;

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

/// Have the silo's spawner run the task `build` makes of `value`, or hand
/// `value` back when the spawner did not take one, which is then never
/// built.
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
