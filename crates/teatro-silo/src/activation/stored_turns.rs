//! The turns of a stored grain: writes and attempts, persisted as they ask.

macro_rules! stored_turns {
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

            use teatro::runtime::{Access, $dispatch};
            use teatro::system::{ETag, Held, Progress, Unrunnable};
            use teatro::{ChannelId, GrainId, Persistence, Virtual};

            use crate::activation::fence::Fencing;
            use crate::activation::persist::{Storage, Unsaved, restore};
            use crate::activation::prelude::*;
            use crate::activation::turns::{Turn, Turns};
            use crate::attempt::{Attempted, Work, held};
            use crate::binding::{Route, Silo};
            use crate::context::{Cx, Responder};
            use crate::host::{Reply, Sink};

            /// Run a write turn of a virtual grain and persist it as the
            /// turn asked: saved before its reply, skipped, deferred, or
            /// cleared before its reply. A failed turn is always saved.
            /// Once `fence` tells that the silo's claims lapsed by the time
            /// the store answered, the turn gets no reply: the grain's next
            /// activation may have loaded it without the turn. Once the silo
            /// was fenced, a turn is not deferred but saved, as its later
            /// save might come after that.
            /// Returns the grain and its tag, `None` once cleared, or
            /// `None` when the grain could not be saved or cleared and the
            /// activation must end.
            pub(in crate::activation) async fn write_turn<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                mut grain: G,
                expected: Option<ETag>,
                unsaved: &mut Unsaved,
                fence: &mut Fencing<S>,
                envelope: Turn<$kind, G, S>,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let deadline = envelope.deadline();
                let Envelope { request, sink, .. } = envelope;
                let settled = grain.settled().map(core::mem::take);
                let (handled, reply) =
                    Turns::<$kind, G, S>::handle(silo, &mut grain, id.clone(), request, deadline, &sink).await;
                restore(&mut grain, settled);
                let deferral = Route::<Of<G>>::host(silo).deferral();
                let kept = match handled.unwrap_or(Persistence::Save) {
                    Persistence::Skip => {
                        sink.complete(reply);
                        return Some((grain, expected));
                    }
                    Persistence::Clear => Storage::<$kind, G, S>::wipe(silo, id, grain, expected).await,
                    Persistence::Defer if deferral.defers() && !fence.heard() => {
                        sink.complete(reply);
                        unsaved.turns = unsaved.turns.saturating_add(1);
                        if unsaved.until.is_none() {
                            unsaved.until = deferral
                                .within
                                .map(|within| silo.binding().now().saturating_add(within));
                        }
                        if deferral.turns.limit().is_some_and(|turns| unsaved.turns >= turns) {
                            return Storage::<$kind, G, S>::flush(silo, id, grain, expected, unsaved, fence).await;
                        }
                        return Some((grain, expected));
                    }
                    Persistence::Save | Persistence::Defer => Storage::<$kind, G, S>::save(silo, id, grain, expected)
                        .await
                        .map(|(grain, tag)| (grain, Some(tag))),
                };
                let late = fence.claims_lapsed(silo);
                if kept.is_some() {
                    unsaved.settle(late);
                }
                if kept.is_none() || late {
                    sink.turn_failed();
                } else {
                    sink.complete(reply);
                }
                kept
            }

            /// Run the turn of an entry at `position` of `channel`, and note
            /// in `grain` that it ran. Tells what the turn asked for: a read,
            /// which may be repeated no more than a write, waits for a later
            /// save.
            async fn entry_turn<G, S>(
                silo: &'static S,
                grain: &mut G,
                (channel, position): (ChannelId, u64),
                envelope: Turn<$kind, G, S>,
            ) -> Persistence
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let asked = if G::access(&envelope.request) == Access::Read {
                    Turns::<$kind, G, S>::query(silo, grain, envelope).await;
                    Persistence::Defer
                } else {
                    let deadline = envelope.deadline();
                    let Envelope { key, request, sink, .. } = envelope;
                    let settled = grain.settled().map(core::mem::take);
                    let (handled, reply) =
                        Turns::<$kind, G, S>::handle(silo, grain, GrainId::new(key), request, deadline, &sink).await;
                    restore(grain, settled);
                    sink.complete(reply);
                    handled.unwrap_or(Persistence::Save)
                };
                if let Some(settled) = grain.settled() {
                    settled.settle(channel, position);
                }
                asked
            }

            /// Save `grain`, or clear it when `asked` to, with the position
            /// of the entry that ran last, `ran`, and those before it, which
            /// `progress` then tells, unless the silo's claims lapsed by the
            /// time the store answered. Returns as [`flush`](Storage::flush) does.
            async fn settle<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                (grain, expected): (G, Option<ETag>),
                unsaved: &mut Unsaved,
                fence: &mut Fencing<S>,
                (progress, ran): (&mut Progress, Option<u64>),
                asked: Persistence,
            ) -> Option<(G, Option<ETag>)>
            where
                G: Virtual,
                S: Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let kept = if asked == Persistence::Clear {
                    Storage::<$kind, G, S>::wipe(silo, id, grain, expected).await?
                } else {
                    let (grain, tag) = Storage::<$kind, G, S>::save(silo, id, grain, expected).await?;
                    (grain, Some(tag))
                };
                let late = fence.claims_lapsed(silo);
                unsaved.settle(late);
                if !late {
                    progress.settled = ran;
                    progress.unsaved = None;
                }
                Some(kept)
            }

            /// Run the entries of `attempt` one after the other, the first
            /// that could be decoded being `request`, and note in `progress`
            /// how far a save settled them. See
            /// [`Client::attempt_local`](crate::Client::attempt_local) for when
            /// they are saved and when it ends early, for which `asked` tells
            /// whether a drain has the activation retire. Tells whether any entry
            /// ran, and returns the grain and its tag, or `None` when it could
            /// not be saved and the activation must end.
            async fn run_entries<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                mut kept: (G, Option<ETag>),
                unsaved: &mut Unsaved,
                (fence, mut asked): (&mut Fencing<S>, impl FnMut() -> bool),
                progress: &mut Progress,
                (attempt, request): (Attempted<G::Mailbox>, G::Mailbox),
            ) -> (bool, Option<(G, Option<ETag>)>)
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let Some(settled) = kept.0.settled() else {
                    *progress = held(attempt.first, Unrunnable::Unsettled);
                    return (false, Some(kept));
                };
                progress.settled = settled.position(attempt.channel);
                let mut ran = progress.settled;
                let mut carried = Some(request);
                let mut began = None;
                let mut waiting = false;
                for entry in attempt.entries {
                    let position = entry.position;
                    let request = match entry.work {
                        Work::Carried => carried.take(),
                        Work::Here(request) => Some(request),
                        Work::Undecodable => None,
                    };
                    if ran.is_some_and(|ran| position <= ran) {
                        continue;
                    }
                    let now = silo.binding().now();
                    let spent = match began {
                        Some(began) => now.saturating_sub(began) >= attempt.limit,
                        None => now >= attempt.deadline,
                    };
                    if spent || fence.heard() || asked() {
                        break;
                    }
                    // What is settled must not pass an entry that did not run:
                    // the channel would forget it unseen if this answer is lost.
                    if entry.deadline.is_some_and(|deadline| now >= deadline) {
                        break;
                    }
                    let Some(request) = request else {
                        progress.held = Some(Held { position, why: Unrunnable::Undecodable });
                        break;
                    };
                    began.get_or_insert(now);
                    let envelope = Envelope::new(id.key().clone(), request, Sink::ignore(), entry.deadline)
                        .caused(entry.message);
                    let at = (attempt.channel, position);
                    progress.unsaved = Some(position);
                    let asked = turn!(silo, envelope, entry_turn(silo, &mut kept.0, at, envelope)).await;
                    ran = Some(position);
                    waiting = true;
                    if matches!(asked, Persistence::Save | Persistence::Clear) || unsaved.due(silo) {
                        let settling = (&mut *progress, ran);
                        match settle::<G, S>(silo, id, kept, unsaved, fence, settling, asked).await {
                            Some(saved) => kept = saved,
                            None => return (true, None),
                        }
                        waiting = false;
                    }
                }
                if !waiting {
                    return (began.is_some(), Some(kept));
                }
                let settling = (progress, ran);
                let last = Persistence::Save;
                (true, settle::<G, S>(silo, id, kept, unsaved, fence, settling, last).await)
            }

            /// Run the attempt that `envelope` is, whose entries were taken
            /// out of it as `attempt`, and answer how far they are settled.
            /// Returns as [`run_entries`] does.
            pub(in crate::activation) async fn attempt_turn<G, S>(
                silo: &'static S,
                id: &GrainId<Of<G>>,
                kept: (G, Option<ETag>),
                unsaved: &mut Unsaved,
                ending: (&mut Fencing<S>, impl FnMut() -> bool),
                attempt: Box<Attempted<G::Mailbox>>,
                envelope: Turn<$kind, G, S>,
            ) -> (bool, Option<(G, Option<ETag>)>)
            where
                G: Virtual + $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>> + Send,
                S: Route<Of<G>> + Route<StoreApi<G>>,
                Key<G>: Hash,
                GrainId<Of<G>>: Hash,
                $($stored)*
            {
                let Envelope { request, sink, .. } = envelope;
                let mut progress = Progress::default();
                let entries = (*attempt, request);
                let ended = run_entries(silo, id, kept, unsaved, ending, &mut progress, entries).await;
                sink.complete(Ok(Reply(Box::new(progress))));
                ended
            }
        }
    };
}

each_flavor!(stored_turns);
