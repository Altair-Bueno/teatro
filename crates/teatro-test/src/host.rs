use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;

use teatro_core::CallError;
use teatro_core::Capability;
use teatro_core::GrainInterface;
use teatro_core::Message;
use teatro_core::NoReply;
use teatro_core::runtime::Access;
use teatro_core::runtime::LocalDispatch;

use crate::stage::Slot;
use crate::stage::poll_once;

/// A pinned grain the stage runs for capability `C`, turn by turn, with
/// `()` as its context.
trait Host<C: GrainInterface>: Send {
    /// Run a turn for `request`, and hand back its reply.
    fn ask(&mut self, request: C::Request) -> Result<Box<dyn Any + Send>, NoReply>;
}

impl<P> Host<P::Interface> for P
where
    P: LocalDispatch<(), Slot> + Send,
{
    fn ask(
        &mut self,
        request: <P::Interface as GrainInterface>::Request,
    ) -> Result<Box<dyn Any + Send>, NoReply> {
        let mut slot = Slot::default();
        let mailbox = P::Mailbox::from(request);
        let outcome = match P::access(&mailbox) {
            Access::Read => poll_once(LocalDispatch::query(self, mailbox, &mut (), &mut slot))
                .map_err(|_handed_back| NoReply)?,
            Access::Write => poll_once(LocalDispatch::dispatch(self, mailbox, &mut (), &mut slot)),
        };
        outcome.map_err(|_failed| NoReply)?;
        slot.take_any().ok_or(NoReply)
    }
}

/// One hosted grain of capability `C`, with its key.
struct Entry<C: GrainInterface> {
    key: C::Key,
    host: Box<dyn Host<C>>,
}

/// The pinned grains a stage hosts, by capability and key.
#[derive(Default)]
pub(crate) struct Hosts(Vec<Box<dyn Any + Send>>);

impl fmt::Debug for Hosts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Hosts").field(&self.0.len()).finish()
    }
}

impl Hosts {
    fn entry<C: Capability>(&mut self, key: &C::Key) -> Option<&mut Entry<C>> {
        self.0
            .iter_mut()
            .filter_map(|entry| entry.downcast_mut::<Entry<C>>())
            .find(|entry| entry.key == *key)
    }

    /// Host `grain` for capability `P::Interface` with key `key`, in place
    /// of any grain hosted there before.
    pub(crate) fn host<P>(&mut self, key: <P::Interface as GrainInterface>::Key, grain: P)
    where
        P: LocalDispatch<(), Slot> + Send,
        P::Interface: Capability<Key: Send>,
    {
        let host: Box<dyn Host<P::Interface>> = Box::new(grain);
        match self.entry::<P::Interface>(&key) {
            Some(entry) => entry.host = host,
            None => self.0.push(Box::new(Entry { key, host })),
        }
    }

    /// Whether a grain is hosted for capability `C` with key `key`.
    pub(crate) fn hosts<C: Capability>(&mut self, key: &C::Key) -> bool {
        self.entry::<C>(key).is_some()
    }

    /// Ask the grain hosted for capability `C` with key `key` to handle
    /// `msg`; `None` if there is none.
    pub(crate) fn ask<C, M>(&mut self, key: &C::Key, msg: M) -> Option<Result<M::Reply, CallError>>
    where
        C: Capability<Request: From<M>>,
        M: Message,
    {
        let entry = self.entry::<C>(key)?;
        Some(
            entry
                .host
                .ask(C::Request::from(msg))
                .and_then(|reply| reply.downcast().map(|reply| *reply).map_err(|_| NoReply))
                .map_err(|NoReply| CallError::NoReply),
        )
    }
}
