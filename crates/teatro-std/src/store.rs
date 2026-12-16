use alloc::fmt;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use std::collections::HashMap;

use teatro::Activation;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Pinned;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::StoreApi;
use teatro::system::StoreRequest;

type Key<G> = GrainId<<G as Grain>::Interface>;

/// Keeps virtual grains of type `G` in memory, as clones, for tests and
/// silos whose grains need not outlive the process.
///
/// One instance serves every grain of type `G` on its silo: pin it for all
/// keys.
pub struct MemoryStore<G: Virtual> {
    grains: HashMap<Key<G>, (G, ETag)>,
    issued: u64,
}

impl<G: Virtual> fmt::Debug for MemoryStore<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryStore")
            .field("grains", &self.grains.len())
            .finish_non_exhaustive()
    }
}

impl<G: Virtual> Default for MemoryStore<G> {
    fn default() -> Self {
        Self {
            grains: HashMap::new(),
            issued: 0,
        }
    }
}

impl<G: Virtual> Grain for MemoryStore<G> {
    type Interface = StoreApi<G>;
    type Error = Infallible;
}

impl<G: Virtual> Pinned for MemoryStore<G> {}

impl<G> MemoryStore<G>
where
    G: Virtual + Clone,
    <G::Interface as GrainInterface>::Key: Hash,
{
    fn apply<R>(&mut self, key: &Key<G>, request: StoreRequest<G>, responder: &mut R)
    where
        R: Respond<Load<G>> + Respond<Save<G>> + Respond<Clear<G>>,
    {
        let current = self.grains.get(key).map(|(_, tag)| *tag);
        match request {
            StoreRequest::Load(_) => {
                let loaded = self
                    .grains
                    .get(key)
                    .map(|(grain, tag)| (grain.clone(), *tag));
                Respond::<Load<G>>::respond(responder, loaded);
            }
            StoreRequest::Save(Save { grain, expected }) => {
                let outcome = if current == expected {
                    self.issued += 1;
                    let tag = ETag(self.issued);
                    self.grains.insert(key.clone(), (grain.clone(), tag));
                    Ok(tag)
                } else {
                    Err(Conflict)
                };
                Respond::<Save<G>>::respond(responder, Saved { grain, outcome });
            }
            StoreRequest::Clear(clear) => {
                let outcome = if current == Some(clear.expected) {
                    self.grains.remove(key);
                    Ok(())
                } else {
                    Err(Conflict)
                };
                Respond::<Clear<G>>::respond(responder, outcome);
            }
        }
    }
}

impl<G, C, R> LocalDispatch<C, R> for MemoryStore<G>
where
    G: Virtual + Clone,
    <G::Interface as GrainInterface>::Key: Hash,
    C: Activation<Interface = StoreApi<G>>,
    R: Respond<Load<G>> + Respond<Save<G>> + Respond<Clear<G>>,
{
    fn access(_: &StoreRequest<G>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: StoreRequest<G>,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        self.apply(cx.id().key(), request, responder);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: StoreRequest<G>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, StoreRequest<G>>> {
        ready(Err(request))
    }
}

impl<G, C, R> Dispatch<C, R> for MemoryStore<G>
where
    G: Virtual + Clone + Send + Sync,
    <G::Interface as GrainInterface>::Key: Hash + Send + Sync,
    C: Activation<Interface = StoreApi<G>>,
    R: Respond<Load<G>> + Respond<Save<G>> + Respond<Clear<G>>,
{
    fn access(_: &StoreRequest<G>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: StoreRequest<G>,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.apply(cx.id().key(), request, responder);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: StoreRequest<G>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, StoreRequest<G>>> + Send {
        ready(Err(request))
    }
}
