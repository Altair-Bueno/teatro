use core::future::Future;
use core::future::ready;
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
    fn handle(
        &mut self,
        Run(task): Run<LocalTask>,
        cx: &mut Cx<S, SpawnApi<LocalTask>>,
    ) -> impl Future<Output = Result<(), Refused>> {
        ready(
            cx.silo()
                .binding()
                .spawn_local(task)
                .map_err(|_task| Refused),
        )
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
        ready(cx.silo().binding().spawn(task).map_err(|_task| Refused))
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
    Route::<SpawnApi<F>>::host(silo).try_deliver(silo, (), task, |key, task| {
        Envelope::internal(key, Run(task).into())
    })
}
