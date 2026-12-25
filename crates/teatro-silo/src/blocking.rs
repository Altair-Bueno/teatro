//! The silo's pool for work that holds its thread.

use alloc::boxed::Box;

use teatro::CallError;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::system::BlockingApi;
use teatro::system::Work;
use teatro::system::Worked;
use teatro::system::blocking::Run;

use crate::activation::PoolLoop;
use crate::activation::Requests;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::context::Cx;
use crate::context::deadline_of;
use crate::context::downcast;
use crate::delivery::Delivery;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::Shared;
use crate::held_back::HeldBack;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::ReceiptSender;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Sink;

/// A member of the silo's [`BlockingApi`] pool: has the binding
/// [run](crate::binding::Binding::block) one piece of work at a time, and
/// keeps its turn until that ended.
#[derive(Debug, Default, LocalDispatch)]
pub struct Blocker;

impl Grain for Blocker {
    type Interface = BlockingApi;
    type Error = NoReply;
}

impl Pinned for Blocker {}

impl<S: Silo> LocalHandle<Run, Cx<S, BlockingApi>> for Blocker {
    async fn handle(
        &mut self,
        Run(work): Run,
        cx: &mut Cx<S, BlockingApi>,
    ) -> Result<Worked, NoReply> {
        cx.silo().binding().block(work).await.ok_or(NoReply)
    }
}

impl<S> Makes<PoolLoop<Blocker, S>> for Shared
where
    S: Silo + Sync,
    ReplySender<S>: Send,
    ReceiptSender<S>: Send,
    ReplyReceiver<S>: Send,
    Requests<Blocker, S>: Send,
{
    fn task(job: PoolLoop<Blocker, S>) -> SendTask {
        Box::pin(Job::<Local>::run(job))
    }
}

impl<F> Delivery<F> {
    /// Have the silo's pool do `work`, waiting for room in its mailbox until
    /// the response timeout or `deadline`, and then for the value without a
    /// limit: the pool answers whatever it takes, also when `deadline` passed
    /// before the turn.
    pub(crate) async fn block<S>(
        silo: &'static S,
        deadline: Option<core::time::Duration>,
        work: Work,
    ) -> Result<Worked, CallError>
    where
        S: Route<BlockingApi>,
        F: Reaches<BlockingApi, S, Mail<BlockingApi, S>>,
    {
        let deadline = deadline_of::<S, Run>(silo, deadline);
        let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
        let asked = (Run(work), Sink::awaiting(answer));
        Self::deliver::<BlockingApi, S, _>(silo, (), asked, deadline, |key, (msg, sink)| {
            Envelope::message(key, msg, sink, deadline)
        })
        .await
        .map_err(|refusal| CallError::from(refusal.loss(HeldBack::default())))?;
        let gone = Route::<BlockingApi>::host(silo)
            .mailbox(silo, &())
            .is_none_or(|pool| ChannelsOf::<S>::room(pool).is_none());
        let reply = answer_of::<ChannelsOf<S>, _>(gone, &mut answered).await;
        Ok(downcast(reply.unwrap_or(Err(CallError::NoReply))?)?)
    }
}

/// The answer of a pool that was handed work and then looked at, unless it was
/// `gone`.
///
/// The executor of a pool may end on another thread between the moment the
/// sender got room in its mailbox and the moment the work went there. The work
/// then stays in the mailbox, with the sender of its answer, so an answer that
/// is not there yet never comes. A pool that ends after the look drops
/// what is in its mailbox, which ends the wait.
async fn answer_of<C: Channels, T: 'static>(
    gone: bool,
    answered: &mut C::Receiver<T>,
) -> Option<T> {
    if gone {
        C::try_recv(answered)
    } else {
        C::recv(answered).await
    }
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt as _;

    use super::*;
    use crate::still::Wires;

    /// The sender of the answer lives on, as in a mailbox nobody empties.
    #[test]
    fn nobody_waits_for_a_pool_that_is_gone() {
        let (pool, mailbox) = Wires::channel::<()>(Capacity::ONE);
        let (answer, mut answered) = Wires::channel::<u32>(Capacity::ONE);
        drop(mailbox);
        let gone = Wires::room(&pool).is_none();
        let mut reply = || answer_of::<Wires, _>(gone, &mut answered).now_or_never();
        assert_eq!(reply(), Some(None));
        assert_eq!(Wires::try_send(&answer, 7), Ok(()));
        assert_eq!(reply(), Some(Some(7)));
    }

    #[test]
    fn work_in_a_full_mailbox_is_waited_for() {
        let (pool, _mailbox) = Wires::channel::<()>(Capacity::ONE);
        let (answer, mut answered) = Wires::channel::<u32>(Capacity::ONE);
        assert_eq!(Wires::try_send(&pool, ()), Ok(()));
        let gone = Wires::room(&pool).is_none();
        let mut reply = || answer_of::<Wires, _>(gone, &mut answered).now_or_never();
        assert_eq!(reply(), None);
        assert_eq!(Wires::try_send(&answer, 7), Ok(()));
        assert_eq!(reply(), Some(Some(7)));
    }
}
