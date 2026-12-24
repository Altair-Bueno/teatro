//! Loading, saving and clearing a stored grain, and the turns an activation
//! deferred.

macro_rules! persist {
    (
        $doc:literal,
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($extra:tt)*],
        [$($activated:tt)*],
        [$($spawner:tt)*],
        [$($reach:tt)*],
        [$($stored:tt)*],
        [$($interface:tt)*],
        [$($pool:tt)*],
        [$($handback:tt)*]
    ) => {
        pub(in crate::activation) mod $flavor {
            use alloc::boxed::Box;
            use core::hash::Hash;
            use core::time::Duration;

            use teatro::system::{Clear, ETag, Load, Save, Saved};
            use teatro::{GrainId, NoReply, Settled, Virtual};

            use crate::activation::fence::Fencing;
            use crate::activation::prelude::*;
            use crate::binding::{Capacity, Route, Silo};
            use crate::context::Awaiting;
            use crate::crash::fatal_call;
            use crate::delivery::Delivery;
            use crate::host::Sink;

            /// Ask the store of `G` with `msg` and await its reply.
            #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::grain",
                level = "debug",
                name = "store",
                skip_all,
                fields(grain = Of::<G>::NAME, key = ?id.key(), request = M::NAME),
            ))]
            async fn store<G, S, M>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                msg: M,
            ) -> Result<M::Reply, NoReply>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                <StoreApi<G> as GrainInterface>::Request: From<M>,
                M: teatro::Message,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                let delivered = Delivery::<$kind>::deliver::<StoreApi<G>, S, _>(
                    silo,
                    id.clone(),
                    msg,
                    None,
                    |key, msg| Envelope::message(key, msg, Sink::awaiting(sender), None),
                )
                .await;
                match delivered {
                    Ok(()) => Ok(Awaiting::<S, M::Reply>::new(silo, receiver).reply().await?),
                    Err(_refused) => Err(NoReply),
                }
            }

            /// Deferred turns of an activation that replied before being
            /// saved.
            #[derive(Default)]
            pub(in crate::activation) struct Unsaved {
                pub(in crate::activation) turns: usize,
                pub(in crate::activation) until: Option<Duration>,
                /// Whether some were saved only after the silo's claims
                /// lapsed, so that the grain's next activation may have
                /// loaded it without them.
                late: bool,
            }

            impl Unsaved {
                fn any(&self) -> bool {
                    self.turns > 0
                }

                /// The store saved or cleared the grain, `late` when the
                /// silo's claims had lapsed by its answer.
                pub(in crate::activation) fn settle(&mut self, late: bool) {
                    *self = Self {
                        late: self.late || (late && self.any()),
                        ..Self::default()
                    };
                }

                /// Whether an activation ending now loses any.
                pub(in crate::activation) fn lost(&self) -> bool {
                    self.late || self.any()
                }

                pub(in crate::activation) fn due<S: Silo>(&self, silo: &'static S) -> bool {
                    self.until.is_some_and(|until| silo.binding().now() >= until)
                }
            }

            /// Save `grain` if the store still holds `expected`.
            pub(in crate::activation) async fn save<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                grain: G,
                expected: Option<ETag>,
            ) -> Option<(G, ETag)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                match store::<G, S, Save<G>>(silo, id, Save { grain, expected }).await {
                    Ok(Saved { grain, outcome: Ok(tag) }) => Some((grain, tag)),
                    Ok(Saved { outcome: Err(_), .. }) | Err(_) => {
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

            /// Delete the stored grain `id` if the store still holds
            /// `expected`: `false` when it could not be deleted and the
            /// activation must end.
            async fn clear<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                expected: Option<ETag>,
            ) -> bool
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                match store::<G, S, Clear<G>>(silo, id, Clear::new(expected)).await {
                    Ok(Ok(())) => true,
                    Ok(Err(_)) | Err(_) => {
                        #[cfg(feature = "tracing")]
                        tracing::error!(
                            target: crate::trace::GRAIN,
                            grain = Of::<G>::NAME,
                            key = ?id.key(),
                            "grain could not be cleared"
                        );
                        false
                    }
                }
            }

            /// Have `grain` keep `settled`, which was taken out of it or of
            /// another state of the same grain.
            pub(in crate::activation) fn restore<G: Virtual>(grain: &mut G, settled: Option<Settled>) {
                if let (Some(settled), Some(kept)) = (settled, grain.settled()) {
                    *kept = settled;
                }
            }

            /// Clear the stored grain `id`, or, once `grain` settled messages
            /// of persistent channels, store its default with what it settled
            /// instead, as they would run again otherwise. Returns the grain
            /// as it is and its new tag, or `None` when the store refused and
            /// the activation must end.
            pub(in crate::activation) async fn wipe<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                mut grain: G,
                expected: Option<ETag>,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let settled = grain.settled().filter(|settled| !settled.is_empty()).map(core::mem::take);
                if settled.is_none() {
                    return clear::<G, S>(silo, id, expected).await.then_some((grain, None));
                }
                let mut blank = fatal_call(Of::<G>::NAME, G::default);
                restore(&mut blank, settled);
                let (mut blank, tag) = Box::pin(save::<G, S>(silo, id, blank, expected)).await?;
                restore(&mut grain, blank.settled().map(core::mem::take));
                Some((grain, Some(tag)))
            }

            /// Save the deferred turns of an activation. Returns the grain
            /// and its new tag, or `None` when they could not be saved and
            /// the activation must end. Those saved only after the silo's
            /// claims lapsed, as `fence` tells, count as lost.
            pub(in crate::activation) async fn flush<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                grain: G,
                expected: Option<ETag>,
                unsaved: &mut Unsaved,
                fence: &mut Fencing<S>,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let (grain, tag) = save::<G, S>(silo, id, grain, expected).await?;
                unsaved.settle(fence.claims_lapsed(silo));
                Some((grain, Some(tag)))
            }

            /// Load the grain `id`, or a new one when the store holds none:
            /// `None` when it could not be read.
            pub(in crate::activation) async fn load<G, S>(silo: &'static S, id: &GrainId<Of<G>>) -> Option<(G, Option<ETag>)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                match store::<G, S, Load<G>>(silo, id, Load::new()).await {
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

            /// Save the turns an ending activation deferred, if any; the
            /// store may refuse them. Whether it lost any.
            pub(in crate::activation) async fn save_deferred<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                grain: G,
                expected: Option<ETag>,
                mut unsaved: Unsaved,
                fence: &mut Fencing<S>,
            ) -> bool
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                if unsaved.any() {
                    let _refused = flush::<G, S>(silo, id, grain, expected, &mut unsaved, fence).await;
                }
                unsaved.lost()
            }
        }
    };
}

each_flavor!(persist);
