//! The turns of a stored grain: writes and attempts, persisted as they ask.

use alloc::boxed::Box;
use core::hash::Hash;
use core::marker::PhantomData;

use teatro::ChannelId;
use teatro::GrainId;
use teatro::Persistence;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::system::ETag;
use teatro::system::Progress;
use teatro::system::StoreApi;
use teatro::system::Unrunnable;

use crate::activation::Key;
use crate::activation::Of;
use crate::activation::fence::Fencing;
use crate::activation::in_span;
use crate::activation::persist::Storage;
use crate::activation::persist::Unsaved;
use crate::activation::persist::restore;
use crate::activation::turns::Turn;
use crate::activation::turns::Turns;
use crate::attempt::Attempted;
use crate::attempt::Work;
use crate::attempt::held;
use crate::binding::Binding as _;
use crate::binding::Route;
use crate::context::Cx;
use crate::flavor::Reaches;
use crate::flavor::Runs;
use crate::handle::SiloHandle;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Reply;
use crate::host::Sink;

/// An attempt, and the envelope it was taken out of.
type Attempting<F, G, S> = (Box<Attempted<<F as Runs<G, S>>::Mailbox>>, Turn<F, G, S>);

/// The turns of stored grains `G` on silos `S`, whose futures stay on the
/// current thread when `F` is [`Local`](crate::flavor::Local), or may move
/// between threads when it is [`Shared`](crate::flavor::Shared).
pub(super) struct StoredTurns<F, G, S>(PhantomData<(F, G, S)>);

impl<F, G, S> StoredTurns<F, G, S>
where
    F: Runs<G, S> + Reaches<StoreApi<G>, S, Mail<StoreApi<G>, S>>,
    G: Virtual,
    S: Route<Of<G>> + Route<StoreApi<G>>,
    Key<G>: Hash,
{
    /// Run a write turn of a virtual grain and persist it as the
    /// turn asked: saved before its reply, skipped, deferred, or
    /// cleared before its reply. A failed turn is always saved.
    /// Once `fence` tells that the silo's claims lapsed by the time
    /// the store answered, the turn gets no reply: the grain's next
    /// activation may have loaded it without the turn. Once the silo
    /// was fenced, a turn is not deferred but saved, as its later
    /// save might come after that.
    ///
    /// A silo that did not learn of its fence in time saves as ever. A store
    /// that checks the entity tag refuses that late save once the next
    /// activation saved and has not cleared the grain since. A late save
    /// before that is taken, and the next activation reads what it had loaded
    /// until its own save or clear conflicts, which fails that turn and
    /// reloads the grain.
    ///
    /// Returns the grain and its tag, `None` once cleared, or
    /// `None` when the grain could not be saved or cleared and the
    /// activation must end.
    pub(super) async fn write_turn(
        silo: &SiloHandle<S>,
        cx: &mut Option<Cx<S, Of<G>>>,
        id: &GrainId<Of<G>>,
        (mut grain, expected): (G, Option<ETag>),
        unsaved: &mut Unsaved,
        fence: &mut Fencing<S>,
        envelope: Turn<F, G, S>,
    ) -> Option<(G, Option<ETag>)> {
        let deadline = envelope.deadline();
        let Envelope { request, sink, .. } = envelope;
        let (key, settled) = (id.key().clone(), grain.settled().map(core::mem::take));
        let (handled, reply) =
            Turns::<F, G, S>::handle(silo, cx, &mut grain, key, request, deadline, &sink).await;
        restore(&mut grain, settled);
        let deferral = <S as Route<Of<G>>>::host(silo).deferral();
        let kept = match handled.unwrap_or(Persistence::Save) {
            Persistence::Skip => {
                sink.complete(reply);
                return Some((grain, expected));
            }
            Persistence::Clear => Storage::<F, G, S>::wipe(silo, id, grain, expected).await,
            Persistence::Defer if deferral.defers() && !fence.heard() => {
                sink.complete(reply);
                unsaved.turns = unsaved.turns.saturating_add(1);
                if unsaved.until.is_none() {
                    unsaved.until = deferral
                        .within
                        .map(|within| silo.binding().now().saturating_add(within));
                }
                if deferral
                    .turns
                    .limit()
                    .is_some_and(|turns| unsaved.turns >= turns)
                {
                    return Storage::<F, G, S>::flush(silo, id, grain, expected, unsaved, fence)
                        .await;
                }
                return Some((grain, expected));
            }
            Persistence::Save | Persistence::Defer => {
                Storage::<F, G, S>::save(silo, id, grain, expected)
                    .await
                    .map(|(grain, tag)| (grain, Some(tag)))
            }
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
    async fn entry_turn(
        silo: &SiloHandle<S>,
        cx: &mut Option<Cx<S, Of<G>>>,
        grain: &mut G,
        (channel, position): (ChannelId, u64),
        envelope: Turn<F, G, S>,
    ) -> Persistence {
        let asked = if F::access(&envelope.request) == Access::Read {
            Turns::<F, G, S>::query(silo, Some(cx), grain, envelope).await;
            Persistence::Defer
        } else {
            let deadline = envelope.deadline();
            let Envelope {
                key, request, sink, ..
            } = envelope;
            let settled = grain.settled().map(core::mem::take);
            let (handled, reply) =
                Turns::<F, G, S>::handle(silo, cx, grain, key, request, deadline, &sink).await;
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
    async fn settle(
        silo: &SiloHandle<S>,
        id: &GrainId<Of<G>>,
        (grain, expected): (G, Option<ETag>),
        unsaved: &mut Unsaved,
        fence: &mut Fencing<S>,
        (progress, ran): (&mut Progress, Option<u64>),
        asked: Persistence,
    ) -> Option<(G, Option<ETag>)> {
        let kept = if asked == Persistence::Clear {
            Storage::<F, G, S>::wipe(silo, id, grain, expected).await?
        } else {
            let (grain, tag) = Storage::<F, G, S>::save(silo, id, grain, expected).await?;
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
    async fn run_entries(
        silo: &SiloHandle<S>,
        cx: &mut Option<Cx<S, Of<G>>>,
        id: &GrainId<Of<G>>,
        mut kept: (G, Option<ETag>),
        unsaved: &mut Unsaved,
        (fence, mut asked): (&mut Fencing<S>, impl FnMut() -> bool),
        (attempt, request, progress): (Attempted<F::Mailbox>, F::Mailbox, &mut Progress),
    ) -> (bool, Option<(G, Option<ETag>)>) {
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
                progress.held = Some(teatro::system::Held {
                    position,
                    why: Unrunnable::Undecodable,
                });
                break;
            };
            began.get_or_insert(now);
            let envelope = Envelope::new(id.key().clone(), request, Sink::ignore(), entry.deadline)
                .caused(entry.message);
            let at = (attempt.channel, position);
            progress.unsaved = Some(position);
            let asked = in_span(silo, envelope, |envelope| {
                Self::entry_turn(silo, cx, &mut kept.0, at, envelope)
            })
            .await;
            ran = Some(position);
            waiting = true;
            if matches!(asked, Persistence::Save | Persistence::Clear) || unsaved.due(silo) {
                let settling = (&mut *progress, ran);
                match Self::settle(silo, id, kept, unsaved, fence, settling, asked).await {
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
        (
            true,
            Self::settle(silo, id, kept, unsaved, fence, settling, last).await,
        )
    }

    /// Run the attempt that `envelope` is, whose entries were taken
    /// out of it as `attempt`, and answer how far they are settled.
    /// Returns as [`run_entries`](Self::run_entries) does.
    pub(super) async fn attempt_turn(
        silo: &SiloHandle<S>,
        cx: &mut Option<Cx<S, Of<G>>>,
        id: &GrainId<Of<G>>,
        kept: (G, Option<ETag>),
        unsaved: &mut Unsaved,
        ending: (&mut Fencing<S>, impl FnMut() -> bool),
        (attempt, envelope): Attempting<F, G, S>,
    ) -> (bool, Option<(G, Option<ETag>)>) {
        let Envelope { request, sink, .. } = envelope;
        let mut progress = Progress::default();
        let entries = (*attempt, request, &mut progress);
        let ended = Self::run_entries(silo, cx, id, kept, unsaved, ending, entries).await;
        sink.complete(Ok(Reply(Box::new(progress))));
        ended
    }
}
