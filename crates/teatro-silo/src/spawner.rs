use core::fmt;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;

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
#[derive(LocalDispatch, Dispatch)]
pub struct Spawner<F>(PhantomData<fn(F)>);

impl<F> fmt::Debug for Spawner<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Spawner")
    }
}

impl<F> Default for Spawner<F> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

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

/// Run `task` through the silo's spawner grain without waiting: `false`
/// when the spawner's mailbox has no room for it.
pub(crate) fn spawn_detached<S, F>(silo: &'static S, task: F) -> bool
where
    S: Route<SpawnApi<F>>,
    F: Future<Output = ()> + 'static,
{
    Route::<SpawnApi<F>>::host(silo)
        .try_deliver(silo, (), task, |key, task| {
            Envelope::internal(key, Run(task).into())
        })
        .is_ok()
}
