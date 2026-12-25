//! Delivery to a grain of this silo.

use core::future::Future;
use core::hash::Hash;
use core::time::Duration;

use futures_util::future::Either;
use teatro::GrainInterface;

use crate::activator::ActivatorApi;
use crate::activator::Evict;
use crate::activator::Resolve;
use crate::activator::Trust;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::cluster::Reach;
use crate::cluster::routed;
use crate::delivery::Delivery;
use crate::delivery::times::Need;
use crate::delivery::times::Patience;
use crate::delivery::times::Whereabouts;
use crate::delivery::times::until;
use crate::delivery::times::wait_out;
use crate::flavor::Reaches;
use crate::handle::SiloHandle;
use crate::held_back::HeldBack;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::Resolved;
use crate::host::Target;
use crate::host::recv_until;

impl<F> Delivery<F> {
    /// The mailbox of the activation of `key`, as its activator
    /// answers before `until`, asked as [`Resolve`] says with
    /// `trust` and `crosses`, with `until` when `foreign`, with the
    /// silo it came `from` and as `need` says.
    pub(crate) async fn resolve<J, S, R>(
        silo: &SiloHandle<S>,
        activator: Mailbox<ActivatorApi<J, S, R>, S>,
        key: J::Key,
        until: Duration,
        (trust, crosses, foreign, from): (Trust, bool, bool, Option<PeerOf<S>>),
        need: Need,
    ) -> Option<Resolved<J, S, R>>
    where
        J: GrainInterface<Key: Hash>,
        S: Silo,
        R: 'static,
        F: Reaches<J, S, R>,
    {
        let foreign = foreign.then_some(until);
        let (reply, mut resolution) = ChannelsOf::<S>::channel(Capacity::ONE);
        let asked = Self::offer(silo, activator, until, (key, reply), |(key, reply)| {
            Envelope::internal(
                (),
                Resolve {
                    key,
                    reply,
                    trust,
                    crosses,
                    foreign,
                    from,
                    need,
                }
                .into(),
            )
        });
        asked.await.ok()?;
        recv_until(silo, &mut resolution, until).await
    }

    /// Wait before asking `activator` again, but not past `until`; whether it
    /// may still answer then. One that is gone, as once the tasks of this silo
    /// ended, is not waited for: without them a sleep may end at once, and the
    /// caller would ask over and over.
    fn wait_to_ask<'a, S: Silo, T: 'static>(
        silo: &'a SiloHandle<S>,
        activator: &<ChannelsOf<S> as Channels>::Sender<T>,
        until: Duration,
    ) -> impl Future<Output = bool> + use<'a, F, S, T> {
        let answers = ChannelsOf::<S>::room(activator).is_some();
        async move { answers && wait_out(silo, Duration::ZERO, until).await }
    }

    /// Wait, on a silo that drains, until some silo hosts the grain
    /// `key`, for the response timeout. An activation of it still
    /// retiring here is waited for first. Without a network it is
    /// [nowhere](Whereabouts::Nowhere) at once.
    pub(crate) async fn await_host<J, S>(silo: &SiloHandle<S>, key: J::Key) -> Whereabouts
    where
        J: GrainInterface<Key: Hash>,
        S: Route<J>,
        F: Reaches<J, S, Mail<J, S>>,
    {
        if silo.network().is_none() {
            return Whereabouts::Nowhere;
        }
        let Some(activator) = <S as Route<J>>::host(silo).activator().cloned() else {
            return Whereabouts::Somewhere;
        };
        let mut nowhere_until = None;
        loop {
            let asked = until(silo, None);
            let asking = Self::resolve::<J, S, Mail<J, S>>(
                silo,
                activator.clone(),
                key.clone(),
                asked,
                (Trust::Remembered, false, false, None),
                Need::Expendable,
            );
            match asking.await {
                Some(Resolved::Nowhere) => {}
                Some(Resolved::OnSilo(..) | Resolved::Remote(_)) => return Whereabouts::Somewhere,
                None | Some(Resolved::Draining | Resolved::Fenced(_) | Resolved::ByName) => {
                    return Whereabouts::Doubtful;
                }
            }
            let until = *nowhere_until.get_or_insert_with(|| until(silo, None));
            if silo.binding().now() >= until {
                return Whereabouts::Nowhere;
            }
            wait_out(silo, Duration::ZERO, until).await;
        }
    }
}

/// Why a value did not reach a grain of `J` on this silo.
pub(crate) enum Refusal<J: GrainInterface, S: Silo, T> {
    /// It can go nowhere, or its grain's activator did not answer
    /// in time.
    Refused(T),
    /// The mailbox of its grain is open and had no room for it, at
    /// once or in time, as the delivery's [`Patience`] says: it was
    /// not queued.
    Full(T),
    /// Every activation it was offered to ended first, as often
    /// as [`resolve_attempts`](crate::SiloConfig::resolve_attempts)
    /// allows: a later one may still take it.
    Ended(T),
    /// The grain `J::Key` lives on another silo.
    Remote(PeerOf<S>, J::Key, T),
    /// Nothing is known of the grain `J::Key`, and the interface's grain
    /// link may find it by its name, as the delivery allowed.
    ByName(J::Key, T),
    /// The silo is fenced, and claims the grain `J::Key` no
    /// more until it renewed its lease; its claims lapse this
    /// long from now, never zero. Zero when no silo hosts the
    /// grain because of a drain instead: a peer told so waits
    /// for a host until the value's deadline. A delivery that
    /// waited by itself names what kept the value back
    /// last, as [`Loss::held_back`] does with this.
    Fenced(Duration, J::Key, T),
}

impl<J: GrainInterface, S: Silo, T> Refusal<J, S, T> {
    /// The refusal of `value`, for the grain `key`, by whatever
    /// `kept` it back last until its time ran out.
    fn kept(kept: HeldBack, key: J::Key, value: T) -> Self {
        match kept.last() {
            Some(lapse_in) => Self::Fenced(lapse_in, key, value),
            None => Self::Refused(value),
        }
    }

    /// The loss of the value if it is given up now: its grain was full, or
    /// what `kept` it back last.
    pub(crate) fn loss(&self, kept: HeldBack) -> Loss {
        match self {
            Self::Full(_) => Loss::Full,
            Self::Refused(_)
            | Self::Ended(_)
            | Self::Remote(..)
            | Self::ByName(..)
            | Self::Fenced(..) => kept.loss(Loss::Refused),
        }
    }

    /// The value handed back.
    pub(crate) fn into_value(self) -> T {
        match self {
            Self::Refused(value)
            | Self::Full(value)
            | Self::Ended(value)
            | Self::Remote(_, _, value)
            | Self::ByName(_, value)
            | Self::Fenced(_, _, value) => value,
        }
    }
}

impl<F> Delivery<F> {
    /// Queue `value`, wrapped into an envelope, for the grain `key`
    /// that `host` serves, waiting while its mailbox is full until
    /// the response timeout or `deadline`. Hands `value` back when
    /// the silo cannot take it: no grain serves the key, its
    /// placement forbids it here, no activation could be started
    /// for it, its mailbox stayed full, or each activation it was
    /// offered to had ended before it arrived, as often as
    /// [`resolve_attempts`](crate::SiloConfig::resolve_attempts)
    /// allows or until `deadline`; or when another silo
    /// holds the grain. While the silo is fenced, it waits as
    /// `patience` says until then, or hands `value` back at once, as
    /// [`Refusal::Fenced`] either way;
    /// a [hasty](Patience::Hasty) delivery waits for no room
    /// either, and hands `value` back as [`Refusal::Full`], but like
    /// any other it asks again for the grain's next activation when
    /// the mailbox it was told of closed meanwhile. Once told that no silo
    /// hosts the grain because of a drain, it notes so in `kept`, and from then
    /// on, or when `kept` says so already, a grain no silo hosts is waited
    /// for in the same way, even after the drain. `kept` also takes
    /// note of what kept the value back last, which names its loss.
    /// `trust` says whether it goes where the activator remembers the
    /// grain to live, and whether it comes back as [`Refusal::ByName`]
    /// when nothing is known of the grain.
    /// Only a value that `crosses` to
    /// another silo once wrapped is taken in for an activation
    /// retiring from a draining silo, to be handed on to the
    /// grain's next silo; any other waits for that activation to
    /// end, and comes back with where the grain lives next. One that is
    /// `foreign`, sent here by a peer for a stateless grain, comes back
    /// with another silo that hosts the grain once this silo drains,
    /// when the directory names one. One that came `from` another silo
    /// comes back with that one only when no other serves the grain.
    /// One that is not
    /// [needed](Need::Expendable) waits for no host once the directory
    /// answered that none can be.
    #[expect(
        clippy::too_many_arguments,
        reason = "every argument is part of the delivery and none belongs with another"
    )]
    pub(crate) async fn deliver_to<J, S, R, T>(
        silo: &SiloHandle<S>,
        host: Reach<J, S, R>,
        key: J::Key,
        value: T,
        deadline: Option<Duration>,
        mut trust: Trust,
        crosses: bool,
        (foreign, from): (bool, Option<&PeerOf<S>>),
        (patience, need): (Patience, Need),
        kept: &mut HeldBack,
        wrap: impl FnOnce(J::Key, T) -> Envelope<J, S, R>,
    ) -> Result<(), Refusal<J, S, T>>
    where
        J: GrainInterface<Key: Hash>,
        S: Silo,
        R: From<J::Request> + 'static,
        F: Reaches<J, S, R>,
    {
        let until = until(silo, deadline);
        let hasty = patience == Patience::Hasty;
        let found = host(silo).and_then(|host| {
            let target = match host.target(silo, &key) {
                Target::Refused => return None,
                Target::Grain(mailbox) => Either::Left(mailbox.clone()),
                Target::Activator(activator) => Either::Right(activator.clone()),
            };
            Some((target, host.idle()))
        });
        let Some((target, idle)) = found else {
            kept.clear();
            return Err(Refusal::Refused(value));
        };
        let activator = match target {
            Either::Left(mailbox) => {
                kept.clear();
                if let Some(permit) = ChannelsOf::<S>::try_reserve(&mailbox) {
                    ChannelsOf::<S>::send(permit, wrap(key, value));
                    return Ok(());
                }
                if !hasty && let Some(permit) = Self::reserve(silo, &mailbox, Some(until)).await {
                    ChannelsOf::<S>::send(permit, wrap(key, value));
                    return Ok(());
                }
                return Err(match ChannelsOf::<S>::room(&mailbox) {
                    Some(_) => Refusal::Full(value),
                    None => Refusal::Refused(value),
                });
            }
            Either::Right(activator) => activator,
        };
        let mut attempts = silo.config().resolve_attempts.get();
        loop {
            let resolved = Self::resolve::<J, S, R>(
                silo,
                activator.clone(),
                key.clone(),
                until,
                (trust, crosses, foreign, from.cloned()),
                need,
            )
            .await;
            kept.resolved(resolved.as_ref());
            let (mailbox, prepared) = match resolved {
                None if !kept.drained() && patience != Patience::Wait => {
                    return Err(Refusal::Refused(value));
                }
                None if !kept.drained() => return Err(Refusal::kept(*kept, key, value)),
                Some(Resolved::Nowhere) if need == Need::Expendable => {
                    return Err(Refusal::Refused(value));
                }
                None | Some(Resolved::Draining | Resolved::Nowhere) => {
                    if patience != Patience::Wait {
                        return Err(Refusal::Fenced(Duration::ZERO, key, value));
                    }
                    if !Self::wait_to_ask(silo, &activator, until).await {
                        return Err(Refusal::kept(*kept, key, value));
                    }
                    trust = Trust::Fresh;
                    continue;
                }
                Some(Resolved::Remote(peer)) => return Err(Refusal::Remote(peer, key, value)),
                Some(Resolved::ByName) => return Err(Refusal::ByName(key, value)),
                Some(Resolved::Fenced(lapse_in)) => {
                    if patience != Patience::Wait || !wait_out(silo, lapse_in, until).await {
                        let lapse_in = lapse_in.max(Duration::from_nanos(1));
                        return Err(Refusal::Fenced(lapse_in, key, value));
                    }
                    trust = Trust::Fresh;
                    continue;
                }
                Some(Resolved::OnSilo(mailbox, prepared)) => (mailbox, prepared),
            };
            if let Some(permit) = ChannelsOf::<S>::try_reserve(&mailbox) {
                ChannelsOf::<S>::send(permit, wrap(key, value));
                return Ok(());
            }
            if !hasty && let Some(permit) = Self::reserve(silo, &mailbox, Some(until)).await {
                ChannelsOf::<S>::send(permit, wrap(key, value));
                return Ok(());
            }
            let now = silo.binding().now();
            if (hasty || now >= until) && ChannelsOf::<S>::room(&mailbox).is_some() {
                return Err(Refusal::Full(value));
            }
            if now >= until {
                return Err(Refusal::Refused(value));
            }
            if idle.is_none_or(|idle| now.saturating_sub(prepared) < idle) {
                attempts -= 1;
            }
            if attempts == 0 {
                return Err(Refusal::Ended(value));
            }
        }
    }

    /// Queue `value`, wrapped into an envelope, for the grain `key`,
    /// waiting while its mailbox is full until the response timeout
    /// or `deadline`. Hands `value` back, with the reason, when the silo cannot
    /// take it: no grain serves the key, its placement forbids it here,
    /// no activation could be started for it, its mailbox stayed
    /// full, or it lives on another silo.
    pub(crate) async fn deliver<J, S, T>(
        silo: &SiloHandle<S>,
        key: J::Key,
        value: T,
        deadline: Option<Duration>,
        wrap: impl FnOnce(J::Key, T) -> Envelope<J, S>,
    ) -> Result<(), Refusal<J, S, T>>
    where
        J: GrainInterface<Key: Hash>,
        S: Route<J>,
        F: Reaches<J, S, Mail<J, S>>,
    {
        #[cfg(feature = "tracing")]
        let to = key.clone();
        let delivered = Self::deliver_to(
            silo,
            routed::<J, S>,
            key,
            value,
            deadline,
            Trust::Remembered,
            false,
            (false, None),
            (Patience::Wait, Need::Needed),
            &mut HeldBack::default(),
            move |key, value| wrap(key, value).into_mailbox(),
        )
        .await;
        #[cfg(feature = "tracing")]
        if delivered.is_err() {
            crate::trace::undelivered::<J>(&to, None);
        }
        delivered
    }

    /// [`deliver`](Self::deliver), for a request already in what the mailboxes of
    /// grains of `J` carry on this silo, such as a message of one of
    /// the other interfaces the grain implements.
    pub(crate) async fn deliver_mail<J, S>(
        silo: &SiloHandle<S>,
        key: J::Key,
        request: Mail<J, S>,
        deadline: Option<Duration>,
    ) -> Result<(), Mail<J, S>>
    where
        J: GrainInterface<Key: Hash>,
        S: Route<J>,
        F: Reaches<J, S, Mail<J, S>>,
    {
        #[cfg(feature = "tracing")]
        let to = key.clone();
        let delivered = Self::deliver_to(
            silo,
            routed::<J, S>,
            key,
            request,
            deadline,
            Trust::Remembered,
            false,
            (false, None),
            (Patience::Wait, Need::Needed),
            &mut HeldBack::default(),
            |key, request| Envelope::<J, S, Mail<J, S>>::request(key, request, None),
        )
        .await;
        #[cfg(feature = "tracing")]
        if delivered.is_err() {
            crate::trace::undelivered::<J>(&to, None);
        }
        delivered.map_err(Refusal::into_value)
    }

    /// Tell the activator of `J` that `peer` refused a message to
    /// `key`, or never confirmed taking it, waiting for room until
    /// `ends`, when the caller of that message stops waiting, or
    /// for the response timeout.
    pub(crate) async fn evict<J, S>(
        silo: &SiloHandle<S>,
        key: J::Key,
        peer: PeerOf<S>,
        ends: Option<Duration>,
    ) where
        J: GrainInterface<Key: Hash>,
        S: Route<J>,
        F: Reaches<J, S, Mail<J, S>>,
    {
        let Some(activator) = <S as Route<J>>::host(silo).activator().cloned() else {
            return;
        };
        let until = until(silo, ends);
        let _activator_gone =
            Self::offer(silo, activator, until, Evict::<J, S> { key, peer }, |msg| {
                Envelope::internal((), msg.into())
            })
            .await;
    }

    /// [`deliver`](Self::deliver), without a deadline, and waiting for a host
    /// as `need` says.
    pub(crate) async fn deliver_told<J, S, T>(
        silo: &SiloHandle<S>,
        key: J::Key,
        value: T,
        need: Need,
        wrap: impl FnOnce(J::Key, T) -> Envelope<J, S>,
    ) -> Result<(), Refusal<J, S, T>>
    where
        J: GrainInterface<Key: Hash>,
        S: Route<J>,
        F: Reaches<J, S, Mail<J, S>>,
    {
        Self::deliver_to(
            silo,
            routed::<J, S>,
            key,
            value,
            None,
            Trust::Remembered,
            false,
            (false, None),
            (Patience::Wait, need),
            &mut HeldBack::default(),
            move |key, value| wrap(key, value).into_mailbox(),
        )
        .await
    }
}
