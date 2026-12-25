//! The messages of grains and clients, wherever their grain lives.

use core::future::Future;
use core::hash::Hash;
use core::time::Duration;

use futures_util::TryFutureExt as _;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Receives;
use teatro::Undelivered;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::ATTEMPT;
use teatro::system::Progress;

use crate::activator::Trust;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::Silo;
use crate::channel::ChannelApi;
use crate::cluster::Awaits;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::Decoder;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::cluster::Sends;
use crate::cluster::named;
use crate::cluster::routed;
use crate::context::Called;
use crate::context::deadline_of;
use crate::delivery::Delivery;
use crate::delivery::grain::Refusal;
use crate::delivery::link::ByName;
use crate::delivery::link::Offered;
use crate::delivery::link::Terms;
use crate::delivery::link::To;
use crate::delivery::times::Need;
use crate::delivery::times::Patience;
use crate::delivery::times::until;
use crate::delivery::times::wait_out;
use crate::delivery::turn::Turn;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Reaches;
use crate::handle::SiloHandle;
use crate::held_back::HeldBack;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Sink;

/// Until when a message waits for room here, and how it takes a
/// fence: with a `turn`, until that ends, handed back meanwhile so
/// that others get the turn, and `leaves_by` without.
fn on_turn<S: Silo>(turn: Option<&Turn<S>>, leaves_by: Duration) -> (Option<Duration>, Patience) {
    turn.map_or((Some(leaves_by), Patience::Wait), |turn| {
        (Some(turn.ends), Patience::Refuse)
    })
}

/// What the first try of a message for a grain of `J` may rest on.
fn trust_at_first<J: GrainInterface, S: Route<J>>(silo: &SiloHandle<S>) -> Trust {
    if named::<J, S>(silo).is_some() {
        Trust::ByName
    } else {
        Trust::Remembered
    }
}

/// Note in the trace that a message `M` for the grain `to` went nowhere.
#[cfg(feature = "tracing")]
fn trace_undelivered<J: GrainInterface, M: Message>(to: &J::Key) {
    tracing::Span::current().record("outcome", "undelivered");
    crate::trace::undelivered::<J>(to, Some(M::NAME));
}

/// What became of a message sent by the name of its grain.
enum Addressed<M, S: Silo> {
    /// It left, or its sender was told what became of it.
    Sent,
    /// It is not to be sent again.
    Lost(((M, Sink<S>), Loss)),
    /// It did not leave, or nobody listened for its grain: the directory tells
    /// where it goes, for which it has a turn if it had to wait for one.
    Back((M, Sink<S>), Option<Turn<S>>),
}

impl<F> Delivery<F> {
    /// Send `msg` to the grain `key`, its outcome going to `sink`.
    /// Hands both back when it certainly went nowhere. A message
    /// whose link never confirmed taking it may have: a call then
    /// gets no reply, and only a one-way message is handed back. The
    /// loss tells why it is.
    async fn post<S, J, M>(
        silo: &SiloHandle<S>,
        mut key: J::Key,
        msg: M,
        sink: Sink<S>,
        mut terms: Terms<S>,
    ) -> Result<(), (M, Sink<S>, Loss)>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M>>,
        M: Message,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
    {
        terms.deadline = deadline_of::<S, M>(silo, terms.deadline);
        #[cfg(feature = "tracing")]
        let to = key.clone();
        let until = terms.leaves_by();
        let need = Need::of(&sink);
        let mut value = (msg, sink);
        let (mut kept, mut turn) = (HeldBack::default(), None::<Turn<S>>);
        let mut trust = trust_at_first::<J, S>(silo);
        let gone = loop {
            let (waits_until, patience) = on_turn(turn.as_ref(), until);
            let delivered = Self::deliver_to::<J, S, _, _>(
                silo,
                routed::<J, S>,
                key,
                value,
                waits_until,
                turn.as_ref().map_or(trust, |_| Trust::Fresh),
                true,
                (false, None),
                (patience, need),
                &mut kept,
                |key, (msg, sink)| Envelope::message(key, msg, sink, terms.deadline).into_mailbox(),
            )
            .await;
            let (peer, at, (msg, sink)) = match delivered {
                Err(Refusal::Remote(peer, at, value)) => (peer, at, value),
                Err(Refusal::ByName(at, (msg, sink))) => {
                    // What does not arrive this way asks the directory.
                    (trust, key) = (Trust::Remembered, at);
                    let going = Self::address::<S, J, M>(silo, key.clone(), msg, sink, &mut terms);
                    match alloc::boxed::Box::pin(going).await {
                        Addressed::Sent => return Ok(()),
                        Addressed::Lost(lost) => break lost,
                        Addressed::Back(back, granted) => (value, turn) = (back, granted),
                    }
                    continue;
                }
                delivered => {
                    let waits = turn.is_some();
                    if let Some(turn) = turn.take() {
                        Self::step_aside(silo, turn).await;
                    }
                    match delivered {
                        Ok(()) => return Ok(()),
                        Err(Refusal::Fenced(lapse_in, at, refused)) => {
                            if !waits || !wait_out(silo, lapse_in, until).await {
                                break (refused, kept.loss(Loss::Refused));
                            }
                            value = refused;
                            key = at;
                            continue;
                        }
                        Err(refusal) => {
                            let loss = refusal.loss(kept);
                            break (refusal.into_value(), loss);
                        }
                    }
                }
            };
            match alloc::boxed::Box::pin(Self::transmit::<S, J, M, _>(
                silo,
                To(peer.clone()),
                at.clone(),
                msg,
                sink,
                &mut terms,
                turn.take(),
            ))
            .await
            {
                Offered::Sent => return Ok(()),
                Offered::Look(msg, sink, granted) => {
                    (key, value) = (at, (msg, sink));
                    turn = Some(granted);
                }
                Offered::Failed(msg, sink, loss) => break ((msg, sink), loss),
                Offered::Unconfirmed(msg, sink) => {
                    Self::evict::<J, S>(silo, at, peer, terms.ends).await;
                    if !sink.ignored() {
                        sink.fail(CallError::NoReply);
                        return Ok(());
                    }
                    break ((msg, sink), Loss::Lost);
                }
                Offered::Retry(msg, sink) => {
                    #[cfg(feature = "tracing")]
                    crate::trace::peer_refused::<J>(&at, &peer);
                    Self::evict::<J, S>(silo, at.clone(), peer, terms.ends).await;
                    if !wait_out(silo, Duration::ZERO, until).await {
                        break ((msg, sink), Loss::Unreachable);
                    }
                    (key, value) = (at, (msg, sink));
                }
            }
        };
        #[cfg(feature = "tracing")]
        trace_undelivered::<J, M>(&to);
        let ((msg, sink), loss) = gone;
        Err((msg, sink, loss))
    }

    /// Send `msg` to the grain `key`, letting the interface's grain link find
    /// it by its name. When nobody knows whether it arrived, the activator
    /// hears so, and the next messages to the grain ask the directory.
    async fn address<S, J, M>(
        silo: &SiloHandle<S>,
        key: J::Key,
        msg: M,
        sink: Sink<S>,
        terms: &mut Terms<S>,
    ) -> Addressed<M, S>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M>>,
        M: Message,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
    {
        let way = ByName(named::<J, S>);
        let offered =
            Self::transmit::<S, J, M, _>(silo, way, key.clone(), msg, sink, terms, None).await;
        let (msg, sink) = match offered {
            Offered::Sent => return Addressed::Sent,
            Offered::Look(msg, sink, turn) => return Addressed::Back((msg, sink), Some(turn)),
            Offered::Retry(msg, sink) => return Addressed::Back((msg, sink), None),
            Offered::Failed(msg, sink, loss) => return Addressed::Lost(((msg, sink), loss)),
            Offered::Unconfirmed(msg, sink) => (msg, sink),
        };
        if let Some(network) = silo.network() {
            Self::evict::<J, S>(silo, key, network.me.clone(), terms.ends).await;
        }
        if sink.ignored() {
            return Addressed::Lost(((msg, sink), Loss::Lost));
        }
        sink.fail(CallError::NoReply);
        Addressed::Sent
    }

    /// Send `msg` one way to the grain `key`, through the persistent
    /// channel of its interface if the silo routes it through one.
    #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::message",
                level = "debug",
                name = "tell",
                skip_all,
                fields(
                    to = J::NAME,
                    key = ?key,
                    request = M::NAME,
                    outcome = tracing::field::Empty,
                ),
            ))]
    pub(crate) async fn send<S, J, M>(
        silo: &SiloHandle<S>,
        deadline: Option<Duration>,
        key: J::Key,
        msg: M,
    ) -> Result<(), Undelivered<M>>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M>>,
        M: Message,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
        F: Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>,
    {
        let sent = match <S as Route<J>>::channel(silo).map(|through| through.mailbox()) {
            None => {
                let terms = Terms::one_way(silo, deadline);
                Self::post(silo, key, msg, Sink::ignore(), terms)
                    .await
                    .map_err(|(msg, _, loss)| (msg, loss))
            }
            // Boxed, as only such a send pays for its size.
            Some(channel) => {
                alloc::boxed::Box::pin(Self::keep(silo, channel, deadline, key, msg)).await
            }
        };
        sent.map_err(|(msg, loss)| Undelivered::new(msg, loss.into()))
    }

    /// Send `msg` to the grain `key`, returning its reply to await, or
    /// `msg` and why it went nowhere. One response timeout from now
    /// covers both.
    #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::message",
                level = "debug",
                name = "ask",
                skip_all,
                fields(
                    to = J::NAME,
                    key = ?key,
                    request = M::NAME,
                    outcome = tracing::field::Empty,
                ),
            ))]
    pub(crate) async fn attempt<S, J, M>(
        silo: &SiloHandle<S>,
        deadline: Option<Duration>,
        key: J::Key,
        msg: M,
    ) -> Result<Called<S, M::Reply>, (M, Loss)>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
        M: Message<Reply: Send>,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
    {
        let ends = until(silo, None);
        let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
        let decode = crate::cluster::decoder::<S, J, M>();
        let expendable = crate::reminders::is_due(Fingerprint::message::<M>());
        let sink = Sink::calling(sender, decode, ends, expendable);
        let terms = Terms::awaited(deadline, ends, decode, true);
        match Self::post(silo, key, msg, sink, terms).await {
            Ok(()) => Ok(Called::spanned(receiver, ends)),
            Err((msg, _, loss)) => Err((msg, loss)),
        }
    }

    /// [`attempt`](Self::attempt), without telling why `msg` went nowhere.
    pub(crate) fn call<S, J, M>(
        silo: &SiloHandle<S>,
        deadline: Option<Duration>,
        key: J::Key,
        msg: M,
    ) -> impl Future<Output = Result<Called<S, M::Reply>, Undelivered<M>>>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
        M: Message<Reply: Send>,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
    {
        Self::attempt::<S, J, M>(silo, deadline, key, msg)
            .map_err(|(msg, loss)| Undelivered::new(msg, loss.into()))
    }

    /// Send `msg` to the grain `key`, its outcome becoming a message
    /// built by `then`, unless `msg` comes back.
    #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::message",
                level = "debug",
                name = "tell",
                skip_all,
                fields(
                    to = J::NAME,
                    key = ?key,
                    request = M::NAME,
                    outcome = tracing::field::Empty,
                ),
            ))]
    pub(crate) async fn call_then<S, J, M>(
        silo: &SiloHandle<S>,
        deadline: Option<Duration>,
        key: J::Key,
        msg: M,
        then: crate::host::Continue<S>,
    ) -> Result<(), Undelivered<M>>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M>>,
        M: Message,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
    {
        Self::post(
            silo,
            key,
            msg,
            Sink::then(silo, then),
            Terms::one_way(silo, deadline),
        )
        .await
        .map_err(|(msg, sink, loss)| {
            sink.release();
            Undelivered::new(msg, loss.into())
        })
    }

    /// Hand `attempt`, encoded, to `peer`, which held the grain
    /// `key`, also given `encoded`, when last heard of, and await for a
    /// response timeout how far the grain got. It is handed over once, and to
    /// no other silo: whoever keeps the messages tries again. As nothing sends
    /// it on from a silo that lost the grain, the activator then forgets that
    /// `peer` holds it, so that the next attempt asks the directory.
    pub(crate) async fn attempt_encoded<S, J>(
        silo: &SiloHandle<S>,
        peer: PeerOf<S>,
        (key, encoded): (J::Key, BufferOf<S>),
        attempt: BufferOf<S>,
    ) -> Option<Progress>
    where
        S: Route<J>,
        J: GrainInterface<Key: Hash>,
        CodecOf<S>: Encode<J::Key>,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
    {
        let ends = until(silo, None);
        let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
        let sink = Sink::calling(sender, progressed::<S>, ends, false);
        let mut terms = Terms::awaited(None, ends, progressed::<S>, false);
        let to = (Fingerprint::interface::<J>(), J::VERSION, ATTEMPT);
        let sending = Self::transmit_encoded(
            silo,
            To(peer.clone()),
            to,
            encoded,
            attempt,
            sink,
            &mut terms,
            None,
        );
        let progress = match alloc::boxed::Box::pin(sending).await {
            Offered::Sent => Called::<S, Progress>::ending(receiver, ends)
                .reply(silo)
                .await
                .ok(),
            Offered::Look(..)
            | Offered::Retry(..)
            | Offered::Failed(..)
            | Offered::Unconfirmed(..) => None,
        };
        if progress.is_none() {
            Self::evict::<J, S>(silo, key, peer, Some(ends)).await;
        }
        progress
    }
}

/// Reads the answer to an attempt, which has a layout of its own.
fn progressed<S: Silo>(_: &CodecOf<S>, bytes: &[u8]) -> Option<crate::host::Reply> {
    let progress = Progress::from_bytes(bytes)?;
    Some(crate::host::Reply(alloc::boxed::Box::new(progress)))
}

/// Reads any reply as an answer, whatever it holds.
pub(super) const fn answered<S: Silo>() -> Decoder<S> {
    |_, _| Some(crate::host::Reply(alloc::boxed::Box::new(())))
}
