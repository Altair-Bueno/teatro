//! Attempts: messages of a persistent channel on their way to a grain, as one
//! envelope of its mailbox, and how a silo hands one over.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::hash::Hash;
use core::mem;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::ChannelId;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::runtime::DecodeMail;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Attempt;
use teatro::system::Held;
use teatro::system::Progress;
use teatro::system::Unrunnable;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::PeerOf;
use crate::cluster::encode;
use crate::context::Client;
use crate::context::downcast;
use crate::flavor::SharedRoute;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::NotStarted;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Sink;
use crate::host::Target;

/// The request of an [`Entry`](teatro::system::Entry).
pub(crate) enum Work<R> {
    /// The envelope carries it, as an envelope always has one.
    Carried,
    Here(R),
    Undecodable,
}

/// An [`Entry`](teatro::system::Entry) this silo decoded, or could not.
pub(crate) struct Decoded<R> {
    pub(crate) position: u64,
    /// The name of its message, for the trace.
    pub(crate) message: Option<&'static str>,
    /// When it expires, by the clock of this silo.
    pub(crate) deadline: Option<Duration>,
    pub(crate) work: Work<R>,
}

/// An [`Attempt`] in a mailbox, but for the request its envelope carries: that
/// of the first entry this silo could decode.
pub(crate) struct Attempted<R> {
    pub(crate) channel: ChannelId,
    pub(crate) limit: Duration,
    /// When it is too late to begin, by the clock of this silo.
    pub(crate) deadline: Duration,
    /// The position of the first entry.
    pub(crate) first: u64,
    pub(crate) entries: Vec<Decoded<R>>,
}

impl<R> Attempted<R> {
    /// Take the request the envelope is to carry, unless no entry could be
    /// decoded.
    fn carry(&mut self) -> Option<R> {
        let mut decoded = self.entries.iter_mut().map(|entry| &mut entry.work);
        let first = decoded.find(|work| matches!(work, Work::Here(_)))?;
        match mem::replace(first, Work::Carried) {
            Work::Here(request) => Some(request),
            Work::Carried | Work::Undecodable => None,
        }
    }

    /// This attempt with its requests in the mailbox of the grain that takes
    /// them.
    pub(crate) fn into_mailbox<T: From<R>>(self) -> Attempted<T> {
        let entries = self.entries.into_iter().map(|entry| Decoded {
            position: entry.position,
            message: entry.message,
            deadline: entry.deadline,
            work: match entry.work {
                Work::Carried => Work::Carried,
                Work::Here(request) => Work::Here(request.into()),
                Work::Undecodable => Work::Undecodable,
            },
        });
        Attempted {
            channel: self.channel,
            limit: self.limit,
            deadline: self.deadline,
            first: self.first,
            entries: entries.collect(),
        }
    }
}

/// What became of an [`Attempt`] offered to this silo.
pub(crate) enum Offered<S: Silo> {
    /// The mailbox of its grain holds it, and its [answer](answered) comes
    /// from there.
    Queued(ReplyReceiver<S>),
    /// It is answered without a turn of its grain.
    Answered(Progress),
    /// Its grain lives on another silo, and nothing of it ran.
    Elsewhere(PeerOf<S>),
    /// Nobody can tell where its grain lives, or its mailbox did not take it:
    /// nothing of it ran.
    Unknown,
}

/// How far the grain got with an attempt in its mailbox, or `None` when its
/// activation ended first.
pub(crate) async fn answered<S: Silo>(mut answer: ReplyReceiver<S>) -> Option<Progress> {
    let answer = ChannelsOf::<S>::recv(&mut answer).await?.ok()?;
    downcast::<Progress>(answer).ok()
}

/// What a grain answers that can never run the entry at `position`, for
/// `why`, nor any before it.
pub(crate) const fn held(position: u64, why: Unrunnable) -> Progress {
    Progress {
        settled: None,
        unsaved: None,
        held: Some(Held { position, why }),
    }
}

/// What is answered to an attempt that does not fit in a frame: a single entry
/// is held, unless its time to live is over. Of several, one alone may still
/// fit, so nothing is told and whoever keeps the messages tries that.
fn oversized<B>(attempt: &Attempt<B>) -> Option<Progress> {
    let [entry] = attempt.entries.as_slice() else {
        return None;
    };
    Some(if entry.ttl == Some(Duration::ZERO) {
        Progress::default()
    } else {
        held(entry.position, Unrunnable::Oversized)
    })
}

/// Decode `attempt`, which this silo got at `arrived`, into what grains of `J`
/// take here. It may begin for its limit and a response timeout from then:
/// whoever keeps the messages hands them over again by the end of that.
pub(crate) fn decode<J, S, B>(
    silo: &'static S,
    attempt: &Attempt<B>,
    arrived: Duration,
) -> Attempted<Mail<J, S>>
where
    B: AsRef<[u8]>,
    J: GrainInterface,
    S: Route<J, Implements: DecodeMail<CodecOf<S>>>,
{
    let entries = attempt.entries.iter().map(|entry| {
        let decoded = silo.network().and_then(|network| {
            S::Implements::decode_mail(&network.codec, entry.message, entry.payload.as_ref()).ok()
        });
        Decoded {
            position: entry.position,
            message: S::Implements::message_name(entry.message),
            deadline: entry.ttl.map(|ttl| arrived.saturating_add(ttl)),
            work: decoded.map_or(Work::Undecodable, |decoded| Work::Here(S::mail(decoded))),
        }
    });
    Attempted {
        channel: attempt.channel,
        limit: attempt.limit,
        deadline: arrived
            .saturating_add(attempt.limit)
            .saturating_add(silo.config().response_timeout),
        first: attempt.entries.first().map_or(0, |entry| entry.position),
        entries: entries.collect(),
    }
}

/// The route of `J` through the silo's persistent channel, if it has one,
/// whose attempts `carry` hands over.
fn routed_by<J, S>(
    silo: &'static S,
    carry: crate::channel::Carry<S>,
) -> Option<crate::channel::Routed<S>>
where
    J: GrainInterface,
    S: Route<J>,
{
    Route::<J>::channel(silo).map(|_| crate::channel::Routed {
        interface: Fingerprint::interface::<J>(),
        name: J::NAME,
        version: J::VERSION,
        carry,
    })
}

/// Refuse to start a silo that sends to grains of `J` through a persistent
/// channel, as it hosts one that keeps nothing of what it settled.
pub(crate) fn unsettled<J, S>(
    silo: &'static S,
) -> Result<Option<crate::channel::Routed<S>>, NotStarted>
where
    J: GrainInterface,
    S: Route<J>,
{
    match Route::<J>::channel(silo) {
        Some(_) => Err(NotStarted::Unsettled { interface: J::NAME }),
        None => Ok(None),
    }
}

macro_rules! attempts {
    (
        $flavor:ident, $attempt:ident, $task:ty, $kind:ty, [$($send:tt)*], [$($offer:tt)*], [$($remote:tt)*],
        [$($bounds:tt)*],
        $(#[$doc:meta])*
    ) => {
        pub(crate) mod $flavor {
            use teatro::runtime::Decode;
            use teatro::system::SpawnApi;

            use super::*;
            use crate::channel::Routed;
            use crate::cluster::routed;
            use crate::delivery::Need;
            use crate::delivery::Patience;
            use crate::delivery;
            use crate::delivery::Delivery;
            use crate::delivery::Refusal;
            use crate::host::Resolved;
            use crate::spawner::spawn_detached;

            /// What is answered for the grain `key`, as [`offer`] says, to an
            /// attempt none of whose entries this silo can decode, the first
            /// being at `first` and expiring at `deadline`: only the silo where
            /// the grain lives, or would once it got a message, can tell that
            /// it can never run them.
            async fn undecodable<J, S>(
                silo: &'static S,
                key: J::Key,
                asker: Option<PeerOf<S>>,
                (first, deadline): (u64, Option<Duration>),
            ) -> Offered<S>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($offer)*
            {
                let activator = match Route::<J>::host(silo).target(silo, &key) {
                    Target::Refused => return Offered::Unknown,
                    Target::Grain(_) => None,
                    Target::Activator(activator) => Some(activator.clone()),
                };
                if let Some(activator) = activator {
                    let mut fresh = false;
                    loop {
                        let until = delivery::until(silo, None);
                        let asked = (fresh, false, false);
                        match Delivery::<$kind>::resolve(silo, activator.clone(), key.clone(), until, asked, Need::Needed).await {
                            Some(Resolved::OnSilo(..)) => break,
                            Some(Resolved::Remote(holder)) if !fresh && asker.as_ref() == Some(&holder) => {
                                fresh = true;
                            }
                            Some(Resolved::Remote(holder)) => return Offered::Elsewhere(holder),
                            Some(Resolved::Draining | Resolved::Nowhere | Resolved::Fenced(_)) | None => {
                                return Offered::Unknown;
                            }
                        }
                    }
                }
                let expired = deadline.is_some_and(|deadline| silo.binding().now() >= deadline);
                Offered::Answered(if expired {
                    Progress::default()
                } else {
                    held(first, Unrunnable::Undecodable)
                })
            }

            /// Queue `attempted` for the grain `key` if it lives on this silo,
            /// waiting for room in its mailbox for a response timeout at most,
            /// and while the silo is fenced or drains as `patience` says. When
            /// the silo remembers the grain on that of `asker`, which sent the
            /// attempt here, it asks again where the grain lives.
            pub(crate) async fn offer<J, S>(
                silo: &'static S,
                key: J::Key,
                mut attempted: Attempted<Mail<J, S>>,
                asker: Option<PeerOf<S>>,
                patience: Patience,
            ) -> Offered<S>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($offer)*
            {
                let Some(first) = attempted.entries.first() else {
                    return Offered::Answered(Progress::default());
                };
                let first = (first.position, first.deadline);
                let Some(request) = attempted.carry() else {
                    drop(attempted);
                    return undecodable::<J, S>(silo, key, asker, first).await;
                };
                let (sender, answer) = ChannelsOf::<S>::channel(Capacity::ONE);
                let mut key = key;
                let mut value = (request, Box::new(attempted), Sink::awaiting(sender));
                let mut fresh = false;
                loop {
                    let delivered = Delivery::<$kind>::deliver_to::<J, S, _, _>(
                        silo,
                        routed::<J, S>,
                        key,
                        value,
                        None,
                        fresh,
                        false,
                        false,
                        (patience, Need::Needed),
                        &mut crate::held_back::HeldBack::default(),
                        |key, (request, attempted, sink)| {
                            Envelope::new(key, request, sink, None).attempting(attempted).caused(None)
                        },
                    )
                    .await;
                    match delivered {
                        Ok(()) => return Offered::Queued(answer),
                        Err(Refusal::Remote(holder, at, back)) if !fresh && asker.as_ref() == Some(&holder) => {
                            (key, value) = (at, back);
                            fresh = true;
                        }
                        Err(Refusal::Remote(holder, ..)) => return Offered::Elsewhere(holder),
                        Err(
                            Refusal::Refused(_) | Refusal::Full(_) | Refusal::Ended(_) | Refusal::Fenced(..),
                        ) => return Offered::Unknown,
                    }
                }
            }

            /// See [`Client::attempt_local`]. The entries' times to live count
            /// from `asked`, also while the task that runs this waits for room.
            pub(super) async fn hand<J, S, B>(
                silo: &'static S,
                key: J::Key,
                attempt: Attempt<B>,
                asked: Duration,
            ) -> Option<Progress>
            where
                B: AsRef<[u8]> $($send)*,
                J: GrainInterface<Key: Hash>,
                S: Route<J, Implements: DecodeMail<CodecOf<S>>>,
                CodecOf<S>: Encode<J::Key>,
                $($offer)*
                $($remote)*
            {
                let attempted = decode::<J, S, _>(silo, &attempt, asked);
                let holder = match offer::<J, S>(silo, key.clone(), attempted, None, Patience::Wait).await {
                    Offered::Queued(answer) => {
                        // The grain has its own copy of the messages.
                        drop(attempt);
                        return answered::<S>(answer).await;
                    }
                    Offered::Answered(progress) => return Some(progress),
                    Offered::Unknown => return None,
                    Offered::Elsewhere(holder) => holder,
                };
                hand_on::<J, S, B>(silo, holder, key, attempt, asked).await
            }

            /// Hand `attempt`, made at `asked`, to the grain `key` on the silo
            /// `holder`.
            async fn hand_on<J, S, B>(
                silo: &'static S,
                holder: PeerOf<S>,
                key: J::Key,
                mut attempt: Attempt<B>,
                asked: Duration,
            ) -> Option<Progress>
            where
                B: AsRef<[u8]> $($send)*,
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                CodecOf<S>: Encode<J::Key>,
                $($offer)*
                $($remote)*
            {
                let waited = silo.binding().now().saturating_sub(asked);
                for ttl in attempt.entries.iter_mut().filter_map(|entry| entry.ttl.as_mut()) {
                    *ttl = ttl.saturating_sub(waited);
                }
                let network = silo.network()?;
                let encoded = encode(&network.codec, &key, network.frame(silo));
                let bytes = attempt.to_bytes().filter(|bytes| bytes.len() <= network.frame_limit);
                let (Some(encoded), Some(bytes)) = (encoded, bytes) else {
                    return oversized(&attempt);
                };
                drop(attempt);
                Delivery::<$kind>::attempt_encoded::<S, J>(silo, holder, (key, encoded), bytes.into()).await
            }

            /// [`hand`], on a silo that runs no grains of `J` and so decodes
            /// none of their messages.
            async fn hand_away<J, S, B>(
                silo: &'static S,
                key: J::Key,
                attempt: Attempt<B>,
                asked: Duration,
            ) -> Option<Progress>
            where
                B: AsRef<[u8]> $($send)*,
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                CodecOf<S>: Encode<J::Key>,
                $($offer)*
                $($remote)*
            {
                let first = attempt.entries.first()?;
                let first = (first.position, first.ttl.map(|ttl| asked.saturating_add(ttl)));
                match undecodable::<J, S>(silo, key.clone(), None, first).await {
                    Offered::Elsewhere(holder) => {
                        hand_on::<J, S, B>(silo, holder, key, attempt, asked).await
                    }
                    Offered::Answered(progress) => Some(progress),
                    Offered::Queued(_) | Offered::Unknown => None,
                }
            }

            /// Have a task tell `answer` how the grain of `J` with the encoded
            /// `key` got on with an attempt of the silo's persistent channel,
            /// handed over by `handed`; `false` when the silo's spawner had no
            /// room for the task. The task ends by the time that nobody waits
            /// for the answer any more, `timeout` from now.
            fn carry_with<J, S, H>(
                silo: &'static S,
                key: &[u8],
                (first, timeout): (u64, Duration),
                answer: ReplySender<S>,
                hand: impl FnOnce(J::Key) -> H,
            ) -> bool
            where
                J: GrainInterface,
                S: Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<J::Key>,
                H: Future<Output = Option<Progress>> $($send)* + 'static,
                $($remote)*
            {
                let tell = |answer: &ReplySender<S>, progress: Progress| {
                    let progress = Ok(Reply(Box::new(progress)));
                    let _nobody_waits = ChannelsOf::<S>::try_send(answer, progress);
                };
                let key = silo.network().and_then(|network| network.codec.decode(key).ok());
                let Some(key) = key else {
                    tell(&answer, held(first, Unrunnable::Undecodable));
                    return true;
                };
                let handed = hand(key);
                let timeout = silo.binding().sleep(timeout);
                let task: $task = Box::pin(async move {
                    if let Either::Left((Some(progress), _)) = select(pin!(handed), pin!(timeout)).await {
                        tell(&answer, progress);
                    }
                });
                spawn_detached(silo, task)
            }

            /// The first position of `attempt`, and how long to wait for what
            /// came of it.
            fn terms<S: Silo, B>(silo: &S, attempt: &Attempt<B>) -> (u64, Duration) {
                let first = attempt.entries.first().map_or(0, |entry| entry.position);
                (first, attempt.limit.saturating_add(silo.config().response_timeout))
            }

            /// How the attempts for grains of `J`, some of which this silo runs,
            /// reach them, if it sends to them through a persistent channel.
            pub(crate) fn carried<J, S>(silo: &'static S) -> Result<Option<Routed<S>>, NotStarted>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Encode<J::Key> + Decode<J::Key>,
                $($offer)*
                $($remote)*
            {
                Ok(routed_by::<J, S>(silo, |silo, key, attempt, answer| {
                    let terms = terms(silo, &attempt);
                    let asked = silo.binding().now();
                    carry_with::<J, S, _>(silo, &key, terms, answer, |key| hand::<J, S, _>(silo, key, attempt, asked))
                }))
            }

            /// [`carried`], for a silo that runs no grains of `J`.
            pub(crate) fn carried_away<J, S>(silo: &'static S) -> Result<Option<Routed<S>>, NotStarted>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J> + Route<SpawnApi<$task>>,
                CodecOf<S>: Encode<J::Key> + Decode<J::Key>,
                $($offer)*
                $($remote)*
            {
                Ok(routed_by::<J, S>(silo, |silo, key, attempt, answer| {
                    let terms = terms(silo, &attempt);
                    let asked = silo.binding().now();
                    carry_with::<J, S, _>(silo, &key, terms, answer, |key| hand_away::<J, S, _>(silo, key, attempt, asked))
                }))
            }
        }

        impl<S: Silo> Client<S> {
            $(#[$doc])*
            pub fn $attempt<J>(
                &self,
                to: &GrainId<J>,
                attempt: Attempt<BufferOf<S>>,
            ) -> impl Future<Output = Option<Progress>> $($send)* + use<S, J>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J, Implements: DecodeMail<CodecOf<S>>>,
                CodecOf<S>: Encode<J::Key>,
                $($bounds)*
            {
                let silo = self.silo();
                $flavor::hand::<J, S, _>(silo, to.key().clone(), attempt, silo.binding().now())
            }
        }
    };
}

attempts!(
    local, attempt_local, crate::binding::LocalTask, crate::flavor::Local, [], [], [], [],
    /// Have the grain `to` run the messages of `attempt`, which a persistent
    /// channel keeps, and resolve to how far they are settled, as a future
    /// that stays on the current thread.
    ///
    /// The grain runs them one after the other, with nothing in between, and
    /// they are settled once a save holds both what their turns did and their
    /// position, which the grain keeps in
    /// [`Virtual::settled`](teatro::Virtual::settled). So each takes effect
    /// once: one that is settled already does not run again, and one whose turn
    /// was not saved runs again from the state before it. A turn that asks for
    /// [`Defer`](teatro::Persistence::Defer) or
    /// [`Skip`](teatro::Persistence::Skip), and a read, waits for the save at
    /// the end of the attempt, whatever
    /// [`defer_turns`](crate::HostConfig::defer_turns) and
    /// [`defer_for`](crate::HostConfig::defer_for) say, or for an earlier one:
    /// that of a turn that asks for its own or fails, or of ordinary turns
    /// deferred before the attempt whose time is up. A turn that fails is
    /// settled like any other.
    ///
    /// The attempt ends before its last entry once it ran for its
    /// [`limit`](Attempt::limit), as the silo is fenced, as a drain asks the
    /// activation to retire, at an entry that can never run or whose time to
    /// live ran out, or as the store refuses a save, which ends the activation.
    /// An attempt that is still queued as a fence or a drain comes, or for its
    /// limit and a response timeout, runs nothing. What the answer does not
    /// tell as settled is to be tried again. It may have been saved all the
    /// same, when the store answered late or its answer was lost: a further
    /// attempt finds out, and runs only what is not settled.
    ///
    /// The grain may live on any silo. Only that one tells that it does not know
    /// an entry, so one that this silo cannot decode may still run there.
    ///
    /// Resolves to `None` when nobody can tell: the grain could not be reached
    /// or loaded, it had left the silo that the attempt was sent to, its
    /// activation ended before the attempt began, or the answer got lost. An attempt is not sent again, nor
    /// on to where the grain moved, nor handed from a mailbox to the grain's
    /// next activation, and neither it nor an entry that expired is told to
    /// [`Silo::undelivered`]: whoever keeps the messages tries again.
    ///
    /// It waits for room in the grain's mailbox for a response timeout at
    /// most. For the answer of a grain on this silo it waits for as long as the
    /// grain takes, so whoever wants to try again sooner sets a limit of their
    /// own; for that of a grain on another, for a response timeout. An attempt
    /// that takes the grain longer goes on there all the same, and a further
    /// one tells what it settled. One for another silo has to fit in a frame:
    /// see [`Attempt::added`]. If it does not, a single entry is
    /// [held](Unrunnable::Oversized), and several resolve to `None`, as fewer
    /// of them may fit. Dropping the future does not stop the attempt.
);

attempts!(
    shared, attempt, crate::binding::SendTask, crate::flavor::Shared, [+ Send],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        J::Key: Send,
        Mail<J, S>: Send,
        crate::host::Mailbox<J, S, Mail<J, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<crate::ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        crate::host::Resolution<J, S, Mail<J, S>>: Send,
        crate::host::Resolver<J, S, Mail<J, S>>: Send,
    ],
    [
        S: Sync,
        BufferOf<S>: Send,
        PeerOf<S>: Send,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        crate::host::Mailbox<crate::cluster::CallsApi<S>, S>: Send,
        Envelope<crate::cluster::CallsApi<S>, S>: Send,
        crate::host::Mailbox<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ],
    [
        S: SharedRoute<J>,
        J::Key: Send,
        BufferOf<S>: Send,
    ],
    /// [`attempt_local`](Self::attempt_local), as a future that moves between
    /// threads.
);
