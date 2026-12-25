//! Loading, saving and clearing a stored grain, and the turns an activation
//! deferred.

use alloc::boxed::Box;
use core::hash::Hash;
use core::marker::PhantomData;
use core::time::Duration;

use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Settled;
use teatro::Virtual;
use teatro::system::Clear;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::StoreApi;

use crate::activation::Key;
use crate::activation::Of;
use crate::activation::fence::Fencing;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::Silo;
use crate::context::Called;
use crate::crash::fatal_call;
use crate::delivery::Delivery;
use crate::flavor::Reaches;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Sink;

/// The stored state of grains `G`, which silos `S` ask of [`StoreApi<G>`].
/// Its futures stay on the current thread when `F` is
/// [`Local`](crate::flavor::Local), or may move between threads when it is
/// [`Shared`](crate::flavor::Shared).
pub(super) struct Storage<F, G, S>(PhantomData<(F, G, S)>);

impl<F, G, S> Storage<F, G, S>
where
    F: Reaches<StoreApi<G>, S, Mail<StoreApi<G>, S>>,
    G: Virtual,
    S: Route<StoreApi<G>>,
    Key<G>: Hash,
{
    /// Ask the store of `G` with `msg` and await its reply.
    #[cfg_attr(feature = "tracing", tracing::instrument(
        target = "teatro::grain",
        level = "debug",
        name = "store",
        skip_all,
        fields(grain = Of::<G>::NAME, key = ?id.key(), request = M::NAME),
    ))]
    async fn ask<M>(silo: &SiloHandle<S>, id: &GrainId<Of<G>>, msg: M) -> Result<M::Reply, NoReply>
    where
        <StoreApi<G> as GrainInterface>::Request: From<M>,
        M: Message,
    {
        let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
        let delivered =
            Delivery::<F>::deliver::<StoreApi<G>, S, _>(silo, id.clone(), msg, None, |key, msg| {
                Envelope::message(key, msg, Sink::awaiting(sender), None)
            })
            .await;
        match delivered {
            Ok(()) => Ok(Called::<S, M::Reply>::new(silo, receiver)
                .reply(silo)
                .await?),
            Err(_refused) => Err(NoReply),
        }
    }

    /// Save `grain` if the store still holds `expected`.
    pub(super) async fn save(
        silo: &SiloHandle<S>,
        id: &GrainId<Of<G>>,
        grain: G,
        expected: Option<ETag>,
    ) -> Option<(G, ETag)> {
        match Self::ask(silo, id, Save { grain, expected }).await {
            Ok(Saved {
                grain,
                outcome: Ok(tag),
            }) => Some((grain, tag)),
            Ok(Saved {
                outcome: Err(_), ..
            })
            | Err(_) => {
                #[cfg(feature = "tracing")]
                tracing::error!(
                    target: crate::trace::GRAIN,
                    grain = Of::<G>::NAME,
                    key = ?id.key(),
                    "grain could not be saved"
                );
                None
            }
        }
    }

    /// Delete the stored grain `id` if the store still holds `expected`:
    /// `false` when it could not be deleted and the activation must end.
    async fn clear(silo: &SiloHandle<S>, id: &GrainId<Of<G>>, expected: Option<ETag>) -> bool {
        let cleared = matches!(Self::ask(silo, id, Clear::new(expected)).await, Ok(Ok(())));
        #[cfg(feature = "tracing")]
        if !cleared {
            tracing::error!(
                target: crate::trace::GRAIN,
                grain = Of::<G>::NAME,
                key = ?id.key(),
                "grain could not be cleared"
            );
        }
        cleared
    }

    /// Clear the stored grain `id`, or, once `grain` settled messages of
    /// persistent channels, store its default with what it settled instead,
    /// as they would run again otherwise. Returns the grain as it is and its
    /// new tag, or `None` when the store refused and the activation must
    /// end.
    pub(super) async fn wipe(
        silo: &SiloHandle<S>,
        id: &GrainId<Of<G>>,
        mut grain: G,
        expected: Option<ETag>,
    ) -> Option<(G, Option<ETag>)> {
        let settled = grain
            .settled()
            .filter(|settled| !settled.is_empty())
            .map(core::mem::take);
        if settled.is_none() {
            return Self::clear(silo, id, expected)
                .await
                .then_some((grain, None));
        }
        let mut blank = fatal_call(Of::<G>::NAME, G::default);
        restore(&mut blank, settled);
        let (mut blank, tag) = Box::pin(Self::save(silo, id, blank, expected)).await?;
        restore(&mut grain, blank.settled().map(core::mem::take));
        Some((grain, Some(tag)))
    }

    /// Save the deferred turns of an activation. Returns the grain and its
    /// new tag, or `None` when they could not be saved and the activation
    /// must end. Those saved only after the silo's claims lapsed, as `fence`
    /// tells, count as lost.
    pub(super) async fn flush(
        silo: &SiloHandle<S>,
        id: &GrainId<Of<G>>,
        grain: G,
        expected: Option<ETag>,
        unsaved: &mut Unsaved,
        fence: &mut Fencing<S>,
    ) -> Option<(G, Option<ETag>)> {
        let (grain, tag) = Self::save(silo, id, grain, expected).await?;
        unsaved.settle(fence.claims_lapsed(silo));
        Some((grain, Some(tag)))
    }

    /// Load the grain `id`, or a new one when the store holds none: `None`
    /// when it could not be read.
    pub(super) async fn load(
        silo: &SiloHandle<S>,
        id: &GrainId<Of<G>>,
    ) -> Option<(G, Option<ETag>)> {
        match Self::ask(silo, id, Load::new()).await {
            Ok(Some((grain, tag))) => Some((grain, Some(tag))),
            Ok(None) => Some((fatal_call(Of::<G>::NAME, G::default), None)),
            Err(_) => {
                #[cfg(feature = "tracing")]
                tracing::error!(
                    target: crate::trace::GRAIN,
                    grain = Of::<G>::NAME,
                    key = ?id.key(),
                    "grain could not be loaded"
                );
                None
            }
        }
    }

    /// Save the turns an ending activation deferred, if any; the store may
    /// refuse them. Whether it lost any.
    pub(super) async fn save_deferred(
        silo: &SiloHandle<S>,
        id: &GrainId<Of<G>>,
        grain: G,
        expected: Option<ETag>,
        mut unsaved: Unsaved,
        fence: &mut Fencing<S>,
    ) -> bool {
        if unsaved.any() {
            let _refused = Self::flush(silo, id, grain, expected, &mut unsaved, fence).await;
        }
        unsaved.lost()
    }
}

/// Deferred turns of an activation that replied before being saved.
#[derive(Default)]
pub(super) struct Unsaved {
    pub(super) turns: usize,
    pub(super) until: Option<Duration>,
    /// Whether some were saved only after the silo's claims lapsed, so that
    /// the grain's next activation may have loaded it without them.
    late: bool,
}

impl Unsaved {
    fn any(&self) -> bool {
        self.turns > 0
    }

    /// The store saved or cleared the grain, `late` when the silo's claims
    /// had lapsed by its answer.
    pub(super) fn settle(&mut self, late: bool) {
        *self = Self {
            late: self.late || (late && self.any()),
            ..Self::default()
        };
    }

    /// Whether an activation ending now loses any.
    pub(super) fn lost(&self) -> bool {
        self.late || self.any()
    }

    pub(super) fn due<S: Silo>(&self, silo: &SiloHandle<S>) -> bool {
        self.until
            .is_some_and(|until| silo.binding().now() >= until)
    }
}

/// Have `grain` keep `settled`, which was taken out of it or of another
/// state of the same grain.
pub(super) fn restore<G: Virtual>(grain: &mut G, settled: Option<Settled>) {
    if let (Some(settled), Some(kept)) = (settled, grain.settled()) {
        *kept = settled;
    }
}
