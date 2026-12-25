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
use crate::cluster::routed;
use crate::context::Awaiting;
use crate::context::deadline_of;
use crate::delivery::Delivery;
use crate::delivery::grain::Refusal;
use crate::delivery::link::Offered;
use crate::delivery::link::Terms;
use crate::delivery::times::Need;
use crate::delivery::times::Patience;
use crate::delivery::times::until;
use crate::delivery::times::wait_out;
use crate::delivery::turn::Turn;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Reaches;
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

impl<F> Delivery<F> {
    /// Send `msg` to the grain `key`, its outcome going to `sink`.
    /// Hands both back when it certainly went nowhere. A message
    /// whose link never confirmed taking it may have: a call then
    /// gets no reply, and only a one-way message is handed back. The
    /// loss tells why it is.
    async fn post<S, J, M>(
        silo: &'static S,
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
        let mut kept = HeldBack::default();
        let mut turn = None::<Turn<S>>;
        let loss = loop {
            let (waits_until, patience) = on_turn(turn.as_ref(), until);
            let delivered = Self::deliver_to::<J, S, _, _>(
                silo,
                routed::<J, S>,
                key,
                value,
                waits_until,
                turn.is_some(),
                true,
                (false, None),
                (patience, need),
                &mut kept,
                |key, (msg, sink)| Envelope::message(key, msg, sink, terms.deadline).into_mailbox(),
            )
            .await;
            let (peer, at, (msg, sink)) = match delivered {
                Err(Refusal::Remote(peer, at, value)) => (peer, at, value),
                delivered => {
                    let held = turn.take();
                    let waits = held.is_some();
                    if let Some(turn) = held {
                        Self::step_aside(silo, turn).await;
                    }
                    match delivered {
                        Ok(()) => return Ok(()),
                        Err(Refusal::Fenced(lapse_in, at, refused)) => {
                            value = refused;
                            if !waits || !wait_out(silo, lapse_in, until).await {
                                break kept.loss(Loss::Refused);
                            }
                            key = at;
                            continue;
                        }
                        Err(refusal) => {
                            let loss = refusal.loss(kept);
                            value = refusal.into_value();
                            break loss;
                        }
                    }
                }
            };
            match alloc::boxed::Box::pin(Self::transmit::<S, J, M>(
                silo,
                peer.clone(),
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
                    key = at;
                    value = (msg, sink);
                    turn = Some(granted);
                }
                Offered::Failed(msg, sink, loss) => {
                    value = (msg, sink);
                    break loss;
                }
                Offered::Unconfirmed(msg, sink) => {
                    Self::evict::<J, S>(silo, at, peer, terms.ends).await;
                    if !sink.ignored() {
                        sink.fail(CallError::NoReply);
                        return Ok(());
                    }
                    value = (msg, sink);
                    break Loss::Lost;
                }
                Offered::Retry(msg, sink) => {
                    #[cfg(feature = "tracing")]
                    crate::trace::peer_refused::<J>(&at, &peer);
                    Self::evict::<J, S>(silo, at.clone(), peer, terms.ends).await;
                    key = at;
                    value = (msg, sink);
                    if !wait_out(silo, Duration::ZERO, until).await {
                        break Loss::Unreachable;
                    }
                }
            }
        };
        #[cfg(feature = "tracing")]
        {
            tracing::Span::current().record("outcome", "undelivered");
            crate::trace::undelivered::<J>(&to, Some(M::NAME));
        }
        Err((value.0, value.1, loss))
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
        silo: &'static S,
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
        let sent = match Route::<J>::channel(silo).map(|through| through.mailbox()) {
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
        silo: &'static S,
        deadline: Option<Duration>,
        key: J::Key,
        msg: M,
    ) -> Result<Awaiting<S, M::Reply>, (M, Loss)>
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
            Ok(()) => Ok(Awaiting::called(silo, receiver, ends)),
            Err((msg, _, loss)) => Err((msg, loss)),
        }
    }

    /// [`attempt`](Self::attempt), without telling why `msg` went nowhere.
    pub(crate) fn call<S, J, M>(
        silo: &'static S,
        deadline: Option<Duration>,
        key: J::Key,
        msg: M,
    ) -> impl Future<Output = Result<Awaiting<S, M::Reply>, Undelivered<M>>>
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
        silo: &'static S,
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
        silo: &'static S,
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
        let sending = Self::transmit_encoded::<S>(
            silo,
            peer.clone(),
            to,
            encoded,
            attempt,
            sink,
            &mut terms,
            None,
        );
        let progress = match alloc::boxed::Box::pin(sending).await {
            Offered::Sent => Awaiting::<S, Progress>::ending(silo, receiver, ends)
                .reply()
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
