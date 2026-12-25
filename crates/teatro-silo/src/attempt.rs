//! Attempts: messages of a persistent channel on their way to a grain, as one
//! envelope of its mailbox, and how a silo hands one over.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::mem;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::ChannelId;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::runtime::Decode;
use teatro::runtime::DecodeMail;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Attempt;
use teatro::system::DirectoryApi;
use teatro::system::GrainLinkApi;
use teatro::system::LinkApi;
use teatro::system::Located;
use teatro::system::Progress;
use teatro::system::SpawnApi;
use teatro::system::Unrunnable;

use crate::activator::ActivatorApi;
use crate::activator::Trust;
use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::channel::Carry;
use crate::channel::Routed;
use crate::cluster::BufferOf;
use crate::cluster::CallsApi;
use crate::cluster::CodecOf;
use crate::cluster::PeerOf;
use crate::cluster::encode;
use crate::cluster::routed;
use crate::context::Client;
use crate::context::downcast;
use crate::delivery;
use crate::delivery::Delivery;
use crate::delivery::Need;
use crate::delivery::Patience;
use crate::delivery::Refusal;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::SendSilo;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::flavor::Told;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::held_back::HeldBack;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::NotStarted;
use crate::host::ReceiptSender;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Resolution;
use crate::host::Resolved;
use crate::host::Resolver;
use crate::host::Sink;
use crate::host::Target;
use crate::spawner::spawn_detached;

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
        held: Some(teatro::system::Held { position, why }),
    }
}

/// What is answered for an attempt whose first entry, at `position`, expires at
/// `deadline` and can never run, for `why`. One that expired by `now` is not
/// held, as whoever keeps it gives it up.
fn unrunnable(
    (position, deadline): (u64, Option<Duration>),
    now: Duration,
    why: Unrunnable,
) -> Progress {
    if deadline.is_some_and(|deadline| now >= deadline) {
        Progress::default()
    } else {
        held(position, why)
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
    silo: &SiloHandle<S>,
    attempt: &Attempt<B>,
    arrived: Duration,
) -> Attempted<Mail<J, S>>
where
    B: AsRef<[u8]>,
    J: GrainInterface,
    S: Route<J, Implements: DecodeMail<CodecOf<S>>>,
{
    let entries = attempt.entries.iter().map(|entry| {
        let decoded = silo.codec().and_then(|codec| {
            S::Implements::decode_mail(codec, entry.message, entry.payload.as_ref()).ok()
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
/// whose attempts `carry` hands over. Without `carry`, a silo with such a
/// channel is refused.
fn routed_by<J, S>(
    silo: &SiloHandle<S>,
    carry: Option<Carry<S>>,
) -> Result<Option<Routed<S>>, NotStarted>
where
    J: GrainInterface,
    S: Route<J>,
{
    if <S as Route<J>>::channel(silo).is_none() {
        return Ok(None);
    }
    let carry = carry.ok_or(NotStarted::Unsettled { interface: J::NAME })?;
    Ok(Some(Routed {
        interface: Fingerprint::interface::<J>(),
        name: J::NAME,
        version: J::VERSION,
        carry,
    }))
}

/// Refuse to start a silo that sends to grains of `J` through a persistent
/// channel, as it hosts one that keeps nothing of what it settled.
pub(crate) fn unsettled<J, S>(silo: &SiloHandle<S>) -> Result<Option<Routed<S>>, NotStarted>
where
    J: GrainInterface,
    S: Route<J>,
{
    routed_by::<J, S>(silo, None)
}

/// Reads an attempt for grains that this silo runs, as [`decode`] does.
type Decoder<J, S, B> = fn(&SiloHandle<S>, &Attempt<B>, Duration) -> Attempted<Mail<J, S>>;

/// Hands attempts to grains of `J` from silos `S` of flavour `F`.
pub(crate) struct Attempts<F, J, S>(PhantomData<(F, J, S)>);

impl<F, J, S> Attempts<F, J, S>
where
    F: Reaches<J, S, Mail<J, S>>,
    J: GrainInterface<Key: Hash>,
    S: Route<J>,
{
    /// What is answered for the grain `key`, as [`offer`](Self::offer) says,
    /// to an attempt none of whose entries this silo can decode, the first
    /// having the position and the deadline `first` tells: only the silo where
    /// the grain lives, or would once it got a message, can tell that it can
    /// never run them.
    async fn undecodable(
        silo: &SiloHandle<S>,
        key: J::Key,
        asker: Option<PeerOf<S>>,
        first: (u64, Option<Duration>),
    ) -> Offered<S> {
        let activator = match <S as Route<J>>::host(silo).target(silo, &key) {
            Target::Refused => return Offered::Unknown,
            Target::Grain(_) => None,
            Target::Activator(activator) => Some(activator.clone()),
        };
        if let Some(activator) = activator {
            let mut trust = Trust::Remembered;
            loop {
                let resolved = Delivery::<F>::resolve(
                    silo,
                    activator.clone(),
                    key.clone(),
                    delivery::until(silo, None),
                    (trust, false, false, asker.clone()),
                    Need::Needed,
                );
                match resolved.await {
                    Some(Resolved::OnSilo(..)) => break,
                    Some(Resolved::Remote(holder))
                        if trust != Trust::Fresh && asker.as_ref() == Some(&holder) =>
                    {
                        trust = Trust::Fresh;
                    }
                    Some(Resolved::Remote(holder)) => return Offered::Elsewhere(holder),
                    Some(
                        Resolved::Draining
                        | Resolved::Nowhere
                        | Resolved::Fenced(_)
                        | Resolved::ByName,
                    )
                    | None => {
                        return Offered::Unknown;
                    }
                }
            }
        }
        let now = silo.binding().now();
        Offered::Answered(unrunnable(first, now, Unrunnable::Undecodable))
    }

    /// Queue `attempted` for the grain `key` if it lives on this silo, waiting
    /// for room in its mailbox for a response timeout at most, and while the
    /// silo is fenced or drains as `patience` says. When the silo remembers the
    /// grain on that of `asker`, which sent the attempt here, it asks again
    /// where the grain lives.
    pub(crate) async fn offer(
        silo: &SiloHandle<S>,
        mut key: J::Key,
        mut attempted: Attempted<Mail<J, S>>,
        asker: Option<PeerOf<S>>,
        patience: Patience,
    ) -> Offered<S> {
        let Some(first) = attempted.entries.first() else {
            return Offered::Answered(Progress::default());
        };
        let first = (first.position, first.deadline);
        let Some(request) = attempted.carry() else {
            drop(attempted);
            return Self::undecodable(silo, key, asker, first).await;
        };
        let (sender, answer) = ChannelsOf::<S>::channel(Capacity::ONE);
        let mut value = (request, Box::new(attempted), Sink::awaiting(sender));
        let mut trust = Trust::Remembered;
        loop {
            let delivered = Delivery::<F>::deliver_to(
                silo,
                routed::<J, S>,
                key,
                value,
                None,
                trust,
                false,
                (false, asker.as_ref()),
                (patience, Need::Needed),
                &mut HeldBack::default(),
                |key, (request, attempted, sink)| {
                    Envelope::new(key, request, sink, None)
                        .attempting(attempted)
                        .caused(None)
                },
            )
            .await;
            match delivered {
                Ok(()) => return Offered::Queued(answer),
                Err(Refusal::Remote(holder, at, back))
                    if trust != Trust::Fresh && asker.as_ref() == Some(&holder) =>
                {
                    (key, value) = (at, back);
                    trust = Trust::Fresh;
                }
                Err(Refusal::Remote(holder, ..)) => return Offered::Elsewhere(holder),
                Err(
                    Refusal::Refused(_)
                    | Refusal::Full(_)
                    | Refusal::Ended(_)
                    | Refusal::ByName(..)
                    | Refusal::Fenced(..),
                ) => return Offered::Unknown,
            }
        }
    }

    /// See [`Client::attempt_local`]. The entries' times to live count from
    /// `asked`, also while the task that runs this waits for room. A silo that
    /// runs no grains of `J` has no `decoder` for their messages.
    async fn hand<B: AsRef<[u8]>>(
        silo: &SiloHandle<S>,
        key: J::Key,
        attempt: Attempt<B>,
        asked: Duration,
        decoder: Option<Decoder<J, S, B>>,
    ) -> Option<Progress>
    where
        F: Crosses<S> + Carries<Told<S>, ChannelsOf<S>>,
        CodecOf<S>: Encode<J::Key>,
    {
        let first = attempt.entries.first().map(|entry| {
            let deadline = entry.ttl.map(|ttl| asked.saturating_add(ttl));
            (entry.position, deadline)
        });
        let refused = matches!(
            <S as Route<J>>::host(silo).target(silo, &key),
            Target::Refused
        );
        let unhosted = |first| unrunnable(first, silo.binding().now(), Unrunnable::Unhosted);
        if let Some(first) = first.filter(|_| refused) {
            return Some(unhosted(first));
        }
        let offered = if let Some(decode) = decoder {
            let attempted = decode(silo, &attempt, asked);
            Self::offer(silo, key.clone(), attempted, None, Patience::Wait).await
        } else {
            Self::undecodable(silo, key.clone(), None, first?).await
        };
        match offered {
            Offered::Queued(answer) => {
                // The grain has its own copy of the messages.
                drop(attempt);
                answered::<S>(answer).await
            }
            Offered::Answered(progress) => Some(progress),
            Offered::Unknown => {
                let nowhere = Self::is_nowhere(silo, key, asked).await;
                first.filter(|_| nowhere).map(unhosted)
            }
            Offered::Elsewhere(holder) => Self::hand_on(silo, holder, key, attempt, asked).await,
        }
    }

    /// Whether the directory says, within a response timeout from `asked`, that
    /// no silo may host the grain `key`, which this one only reaches. Of a
    /// grain that this silo may host, or once it drains, nobody can tell: a
    /// fence or its own drain may be why the directory names no silo.
    async fn is_nowhere(silo: &SiloHandle<S>, key: J::Key, asked: Duration) -> bool
    where
        F: Crosses<S> + Carries<Told<S>, ChannelsOf<S>>,
        CodecOf<S>: Encode<J::Key>,
    {
        let Some(network) = silo.network() else {
            return false;
        };
        if network.drains() || <S as Route<J>>::host(silo).may_host(silo, &key) {
            return false;
        }
        let Some(encoded) = encode(&network.codec, &key, silo.config().into()) else {
            return false;
        };
        let interface = (Fingerprint::interface::<J>(), J::VERSION);
        let ends = asked.saturating_add(silo.config().response_timeout);
        let located = Delivery::<F>::located(silo, interface, encoded, ends).await;
        matches!(located, Some(Located::Nowhere))
    }

    /// Hand `attempt`, made at `asked`, to the grain `key` on the silo
    /// `holder`.
    async fn hand_on<B: AsRef<[u8]>>(
        silo: &SiloHandle<S>,
        holder: PeerOf<S>,
        key: J::Key,
        mut attempt: Attempt<B>,
        asked: Duration,
    ) -> Option<Progress>
    where
        F: Crosses<S>,
        CodecOf<S>: Encode<J::Key>,
    {
        let waited = silo.binding().now().saturating_sub(asked);
        for ttl in attempt
            .entries
            .iter_mut()
            .filter_map(|entry| entry.ttl.as_mut())
        {
            *ttl = ttl.saturating_sub(waited);
        }
        let network = silo.network()?;
        let encoded = encode(&network.codec, &key, silo.config().into());
        let bytes = attempt
            .to_bytes()
            .filter(|bytes| bytes.len() <= silo.config().frame_limit);
        let (Some(encoded), Some(bytes)) = (encoded, bytes) else {
            return oversized(&attempt);
        };
        drop(attempt);
        Delivery::<F>::attempt_encoded::<S, J>(silo, holder, (key, encoded), bytes.into()).await
    }
}

/// Tells `answer` how the grain `key` of `J` got on with `attempt`, one of the
/// silo's persistent channel, unless `timeout` ends first.
pub(crate) struct Carrying<J: GrainInterface, S: Route<J>> {
    silo: Waiting<S>,
    key: J::Key,
    attempt: Attempt<Vec<u8>>,
    asked: Duration,
    decoder: Option<Decoder<J, S, Vec<u8>>>,
    timeout: <S::Binding as Binding>::Sleep,
    answer: ReplySender<S>,
}

impl<F, J, S> Job<F> for Carrying<J, S>
where
    F: Flavor + Reaches<J, S, Mail<J, S>> + Crosses<S> + Carries<Told<S>, ChannelsOf<S>>,
    J: GrainInterface<Key: Hash>,
    S: Route<J>,
    CodecOf<S>: Encode<J::Key>,
{
    type Output = ();

    async fn run(self) {
        let Self {
            silo,
            key,
            attempt,
            asked,
            decoder,
            timeout,
            answer,
        } = self;
        let Some(silo) = silo.hold() else {
            return;
        };
        let handed = Attempts::<F, J, S>::hand(&silo, key, attempt, asked, decoder);
        if let Either::Left((Some(progress), _)) = select(pin!(handed), pin!(timeout)).await {
            tell::<S>(&answer, progress);
        }
    }
}

impl<J, S> Makes<Carrying<J, S>> for Shared
where
    J: GrainInterface<Key: Hash + Send>,
    S: SendSilo + Route<J, Mail: Send, Binding: Binding<Sleep: Send, Channels: SendChannels>>,
    CodecOf<S>: Encode<J::Key>,
    BufferOf<S>: Send,
    PeerOf<S>: Send,
    ReplySender<S>: Send,
    ReceiptSender<S>: Send,
    ReplyReceiver<S>: Send,
    Mailbox<J, S, Mail<J, S>>: Send,
    Envelope<J, S, Mail<J, S>>: Send,
    Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
    Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
    Resolution<J, S, Mail<J, S>>: Send,
    Resolver<J, S, Mail<J, S>>: Send,
    Told<S>: Send,
    Mailbox<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Mailbox<CallsApi<S>, S>: Send,
    Envelope<CallsApi<S>, S>: Send,
    Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Mailbox<GrainLinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Envelope<GrainLinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
{
    fn task(task: Carrying<J, S>) -> SendTask {
        Box::pin(Job::<Self>::run(task))
    }
}

/// Tell the persistent channel at `answer` how far a grain got.
fn tell<S: Silo>(answer: &ReplySender<S>, progress: Progress) {
    let progress = Ok(Reply(Box::new(progress)));
    let _nobody_waits = ChannelsOf::<S>::try_send(answer, progress);
}

/// `route`, the one of `J`, unless the silo has a persistent channel for it but
/// no spawner of flavour `F`: its attempts would never run.
fn spawned<F, J, S>(
    silo: &SiloHandle<S>,
    route: Option<Routed<S>>,
) -> Result<Option<Routed<S>>, NotStarted>
where
    F: Flavor,
    J: GrainInterface,
    S: Route<J> + Route<SpawnApi<F::Boxed<()>>>,
{
    let channel = <S as Route<J>>::channel(silo).and_then(|it| it.mailbox());
    let spawner = <S as Route<SpawnApi<F::Boxed<()>>>>::host(silo).mailbox(silo, &());
    if channel.is_some() && spawner.is_none() {
        return Err(NotStarted::NoSpawner);
    }
    Ok(route)
}

impl<F, J, S> Attempts<F, J, S>
where
    F: Makes<Carrying<J, S>>,
    J: GrainInterface,
    S: Route<J> + Route<SpawnApi<F::Boxed<()>>>,
    CodecOf<S>: Decode<J::Key>,
{
    /// Have a task tell `answer` how the grain with the encoded `key` got on
    /// with `attempt`, one of the silo's persistent channel, made now; `false`
    /// when the silo's spawner had no room for the task. The task ends by the
    /// time that nobody waits for the answer any more: a response timeout after
    /// the attempt's limit.
    fn carry(
        silo: &SiloHandle<S>,
        key: &[u8],
        attempt: Attempt<Vec<u8>>,
        answer: ReplySender<S>,
        decoder: Option<Decoder<J, S, Vec<u8>>>,
    ) -> bool {
        let asked = silo.binding().now();
        let key = silo.codec().and_then(|codec| codec.decode(key).ok());
        let Some(key) = key else {
            let first = attempt.entries.first().map_or(0, |entry| entry.position);
            tell::<S>(&answer, held(first, Unrunnable::Undecodable));
            return true;
        };
        let timeout = attempt.limit.saturating_add(silo.config().response_timeout);
        let carrying = Carrying {
            silo: silo.waiting(),
            key,
            attempt,
            asked,
            decoder,
            timeout: silo.binding().sleep(timeout),
            answer,
        };
        spawn_detached(silo, F::task(carrying))
    }

    /// How the attempts for grains of `J`, some of which this silo runs, reach
    /// them, if it sends to them through a persistent channel.
    pub(crate) fn carried(silo: &SiloHandle<S>) -> Result<Option<Routed<S>>, NotStarted>
    where
        <S as Route<J>>::Implements: DecodeMail<CodecOf<S>>,
    {
        let route = routed_by::<J, S>(
            silo,
            Some(|silo, key, attempt, answer| {
                Self::carry(silo, &key, attempt, answer, Some(decode::<J, S, _>))
            }),
        )?;
        spawned::<F, J, S>(silo, route)
    }

    /// [`carried`](Self::carried), on a silo that runs no grains of `J` and so
    /// decodes none of their messages.
    pub(crate) fn carried_away(silo: &SiloHandle<S>) -> Result<Option<Routed<S>>, NotStarted> {
        let route = routed_by::<J, S>(
            silo,
            Some(|silo, key, attempt, answer| Self::carry(silo, &key, attempt, answer, None)),
        )?;
        spawned::<F, J, S>(silo, route)
    }
}

impl<S: Silo> Client<S> {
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
    /// The grain may live on any silo. Only that one tells that it does not
    /// know an entry, so one that this silo cannot decode may still run there.
    ///
    /// An entry for a grain that no silo hosts now, as far as this one can
    /// tell, is [held](Unrunnable::Unhosted). That is so at the moment: a silo
    /// that hosts the grain may join later.
    ///
    /// Resolves to `None` when nobody can tell: the grain could not be reached
    /// or loaded, it had left the silo that the attempt was sent to, its
    /// activation ended before the attempt began, or the answer got lost. An
    /// attempt is not sent again, nor on to where the grain moved, nor handed
    /// from a mailbox to the grain's next activation, and neither it nor an
    /// entry that expired is told to [`Silo::undelivered`]: whoever keeps the
    /// messages tries again.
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
    pub fn attempt_local<J>(
        &self,
        to: &GrainId<J>,
        attempt: Attempt<BufferOf<S>>,
    ) -> impl Future<Output = Option<Progress>> + use<'_, S, J>
    where
        J: GrainInterface<Key: Hash>,
        S: Route<J, Implements: DecodeMail<CodecOf<S>>>,
        CodecOf<S>: Encode<J::Key>,
    {
        let (silo, key) = (self.held(), to.key().clone());
        let asked = silo.binding().now();
        Attempts::<Local, J, S>::hand(silo, key, attempt, asked, Some(decode::<J, S, _>))
    }

    /// [`attempt_local`](Self::attempt_local), as a future that moves between
    /// threads.
    pub fn attempt<J>(
        &self,
        to: &GrainId<J>,
        attempt: Attempt<BufferOf<S>>,
    ) -> impl Future<Output = Option<Progress>> + Send + use<'_, S, J>
    where
        J: GrainInterface<Key: Hash + Send>,
        S: SharedRoute<J> + Route<J, Implements: DecodeMail<CodecOf<S>>>,
        CodecOf<S>: Encode<J::Key>,
        BufferOf<S>: Send,
    {
        let (silo, key) = (self.held(), to.key().clone());
        let asked = silo.binding().now();
        Attempts::<Shared, J, S>::hand(silo, key, attempt, asked, Some(decode::<J, S, _>))
    }
}
