use core::fmt;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;

use teatro::Grain;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;

use crate::binding::LocalTask;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::binding::SpawnLocal;
use crate::context::Cx;
use crate::context::Responder;

/// The executor refused a task, so it never runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Refused;

/// The silo's [`SpawnApi`] grain: runs the tasks other grains hand it, such
/// as the activations an activator starts, on the silo's binding.
///
/// `F` is [`LocalTask`] on silos running local grains and [`SendTask`] on
/// silos running `Send` grains.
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

impl<S> LocalDispatch<Cx<S, SpawnApi<LocalTask>>, Responder<S, SpawnApi<LocalTask>>>
    for Spawner<LocalTask>
where
    S: Silo<Binding: SpawnLocal>,
{
    type Mailbox = Run<LocalTask>;

    fn access(_: &Run<LocalTask>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        Run(task): Run<LocalTask>,
        cx: &mut Cx<S, SpawnApi<LocalTask>>,
        responder: &mut Responder<S, SpawnApi<LocalTask>>,
    ) -> impl Future<Output = Result<(), Refused>> {
        let spawned = cx.silo().binding().spawn_local(task);
        ready(match spawned {
            Ok(()) => {
                Respond::<Run<LocalTask>>::respond(responder, ());
                Ok(())
            }
            Err(_task) => Err(Refused),
        })
    }

    fn query(
        &self,
        request: Run<LocalTask>,
        _: &mut Cx<S, SpawnApi<LocalTask>>,
        _: &mut Responder<S, SpawnApi<LocalTask>>,
    ) -> impl Future<Output = Result<Result<(), Refused>, Run<LocalTask>>> {
        ready(Err(request))
    }
}

impl<S> Dispatch<Cx<S, SpawnApi<SendTask>>, Responder<S, SpawnApi<SendTask>>> for Spawner<SendTask>
where
    S: Silo<Binding: Spawn> + Sync,
{
    type Mailbox = Run<SendTask>;

    fn access(_: &Run<SendTask>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        Run(task): Run<SendTask>,
        cx: &mut Cx<S, SpawnApi<SendTask>>,
        responder: &mut Responder<S, SpawnApi<SendTask>>,
    ) -> impl Future<Output = Result<(), Refused>> + Send {
        let spawned = cx.silo().binding().spawn(task);
        ready(match spawned {
            Ok(()) => {
                Respond::<Run<SendTask>>::respond(responder, ());
                Ok(())
            }
            Err(_task) => Err(Refused),
        })
    }

    fn query(
        &self,
        request: Run<SendTask>,
        _: &mut Cx<S, SpawnApi<SendTask>>,
        _: &mut Responder<S, SpawnApi<SendTask>>,
    ) -> impl Future<Output = Result<Result<(), Refused>, Run<SendTask>>> + Send {
        ready(Err(request))
    }
}
