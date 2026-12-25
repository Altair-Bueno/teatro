//! Handing on what a mailbox still held to where its grain lives now.

use core::hash::Hash;
use core::time::Duration;

use teatro::GrainInterface;
use teatro::runtime::Encode;
use teatro::runtime::EncodeMail;
use teatro::runtime::Fingerprint;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;

use crate::activator::Trust;
use crate::binding::Binding as _;
use crate::binding::Route;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::cluster::encode;
use crate::cluster::encode_mail;
use crate::cluster::routed;
use crate::delivery::Delivery;
use crate::delivery::grain::Refusal;
use crate::delivery::link::Handed;
use crate::delivery::link::Offered;
use crate::delivery::link::Terms;
use crate::delivery::link::To;
use crate::delivery::loss::give_up;
use crate::delivery::loss::give_up_queued;
use crate::delivery::loss::given_up_by;
use crate::delivery::times::Need;
use crate::delivery::times::Patience;
use crate::delivery::times::confirmed_by;
use crate::delivery::times::until;
use crate::delivery::times::wait_out;
use crate::flavor::Crosses;
use crate::flavor::Reaches;
use crate::handle::SiloHandle;
use crate::held_back::HeldBack;
use crate::host::Envelope;
use crate::host::Implemented;
use crate::host::Mail;
use crate::host::Sink;
use crate::unrun::Unrun;

impl<F> Delivery<F> {
    /// Send `request`, in what grains of `J` take on any silo, such
    /// as a reminder's, one way to the grain `key`, its outcome going
    /// to `sink`, without waiting for the grain: into its mailbox
    /// when it lives here, or, when another silo holds it, encoded
    /// to this silo's ingress, which sends it on as it does any
    /// frame, with where the outcome goes. `false`, with `sink` told
    /// nothing, when it did not leave: the mailbox had no room, the
    /// silo is fenced, where the grain lives was not known by
    /// `until`, or it cannot be encoded for the silo that holds the
    /// grain. Unless `fresh`, it trusts where the activator
    /// remembers the grain to live. A request that can cross is
    /// taken in at once for a grain retiring from a draining silo,
    /// to be handed on. Once it left, no turn takes it at or after
    /// `deadline`: `sink` hears then that it was refused.
    pub(crate) async fn send_into<J, S>(
        silo: &SiloHandle<S>,
        key: J::Key,
        request: Implemented<J, S>,
        sink: Sink<S>,
        (until, deadline, fresh): (Duration, Option<Duration>, bool),
    ) -> bool
    where
        J: GrainInterface<Key: Hash>,
        S: Route<J, Implements: EncodeMail<CodecOf<S>>>,
        CodecOf<S>: Encode<J::Key>,
        F: Reaches<J, S, Mail<J, S>>,
    {
        #[cfg(feature = "tracing")]
        let to = key.clone();
        let crosses = silo.network().is_some_and(|network| {
            <S as Route<J>>::Implements::encode_mail(&network.codec, &request, &mut []).is_some()
        });
        let need = Need::of(&sink);
        let delivered = Self::deliver_to::<J, S, _, _>(
            silo,
            routed::<J, S>,
            key,
            (request, sink),
            Some(until),
            Trust::unless(fresh),
            crosses,
            (false, None),
            (Patience::Hasty, need),
            &mut HeldBack::default(),
            |key, (request, sink)| {
                Envelope::new(key, S::mail(request), sink, deadline).caused(None)
            },
        )
        .await;
        let (sent, sink) = match delivered {
            Ok(()) => return true,
            Err(
                Refusal::Refused((_, sink))
                | Refusal::Full((_, sink))
                | Refusal::Ended((_, sink))
                | Refusal::ByName(_, (_, sink))
                | Refusal::Fenced(_, _, (_, sink)),
            ) => (false, sink),
            Err(Refusal::Remote(_, at, (request, sink))) => {
                let frame = crossing::<J, S>(silo, &at, &request, &sink, deadline);
                (
                    frame.is_some_and(|frame| crate::cluster::route(silo, frame)),
                    sink,
                )
            }
        };
        sink.release();
        #[cfg(feature = "tracing")]
        if !sent {
            crate::trace::undelivered::<J>(&to, None);
        }
        sent
    }
}

/// The one-way frame carrying `request` to the grain `key`, its
/// outcome going where `sink` says, with what is left until
/// `deadline`; `None` when one of them cannot be encoded.
fn crossing<J, S>(
    silo: &SiloHandle<S>,
    key: &J::Key,
    request: &Implemented<J, S>,
    sink: &Sink<S>,
    deadline: Option<Duration>,
) -> Option<Frame<BufferOf<S>, PeerOf<S>>>
where
    J: GrainInterface,
    S: Route<J, Implements: EncodeMail<CodecOf<S>>>,
    CodecOf<S>: Encode<J::Key>,
{
    let network = silo.network()?;
    let continuation = sink.continuation(silo)?;
    let key = encode(&network.codec, key, silo.config().into())?;
    let (message, payload) = encode_mail::<S, S::Implements>(silo, request)?;
    Some(Frame {
        header: Header {
            interface: Fingerprint::interface::<J>(),
            version: J::VERSION,
            message,
            kind: Kind::Send,
            ttl: deadline.map(|deadline| deadline.saturating_sub(silo.binding().now())),
            waits: None,
            leave: None,
            hops: 0,
            trace: crate::cluster::sender::<S>(silo),
        },
        key,
        payload,
        continuation: Some(continuation),
        peer: None,
        id: None,
    })
}

impl<F> Delivery<F> {
    /// Hand what an activation of the grain `key` never ran, as it
    /// was fenced or its store refused a turn, or what queued while
    /// one retired, back to the silo's delivery path, all at once,
    /// so that one that cannot go yet holds none of the others back: each
    /// goes to the grain's next activation once its activator knows
    /// where that is, or is given up once its own deadline, the
    /// response timeout from now, `cutoff`, or the time to [give
    /// up](crate::delivery::times::gives_up) a call of another silo passed first: as
    /// [fenced](Loss::Fenced), [drained](Loss::Drained),
    /// [full](Loss::Full) or [refused](Loss::Refused), whichever kept it back
    /// last; or as [lost](Loss::Lost) when its link
    /// never told whether it took it, as it may have run then.
    /// Tells when the last of those given up was, if any was, but for
    /// the [expendable](Sink::expendable) ones, which are no loss.
    pub(crate) async fn hand_back<J, S>(
        silo: &SiloHandle<S>,
        key: J::Key,
        leftovers: alloc::vec::Vec<Unrun<'_, J, S, Mail<J, S>>>,
        cutoff: Option<Duration>,
    ) -> Option<Duration>
    where
        J: GrainInterface<Key: Hash>,
        S: Route<J>,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
    {
        let handing = leftovers.into_iter().map(|unrun| {
            let envelope = unrun.take();
            let until = until(silo, envelope.deadline());
            let gives_up = given_up_by(silo, &envelope.sink);
            let until = cutoff
                .into_iter()
                .chain(gives_up)
                .fold(until, Duration::min);
            let need = Need::of(&envelope.sink);
            let unrun = Unrun::new(silo, envelope);
            Self::hand_on::<J, S>(silo, key.clone(), (unrun, need), until)
        });
        futures_util::future::join_all(handing)
            .await
            .into_iter()
            .max()
            .flatten()
    }

    /// Hand `unrun` on to the grain `key`, asking its activator
    /// again whenever it does not know where the grain lives yet,
    /// or the silo it names did not take it, until `until`, then
    /// give it up as [`hand_back`](Self::hand_back) says. A silo without a network
    /// that answers for no activation, as while it drains, gives it
    /// up at once: the grain can live nowhere else. An
    /// [expendable](Sink::expendable) one is given up as soon as the
    /// directory answered that no silo can host the grain. Tells when
    /// it was given up, if it was and is not expendable.
    ///
    /// Nothing tells any more which silo sent `unrun` here, so a one-way
    /// message may be drawn back to that one. It arrives there as this silo's
    /// own, not forwarded yet, so that silo does not take it for one that may
    /// have run there: it runs the message, declines it, after which it is
    /// tried again here, or sends it on as any other, which counts as its
    /// first forward. It leaves this silo out then if the directory names a
    /// set. If it names one silo, as for a virtual grain, that may be this one
    /// until the directory hears of its drain; a silo that hosts the grain
    /// stateless then runs the message itself.
    async fn hand_on<J, S>(
        silo: &SiloHandle<S>,
        key: J::Key,
        (unrun, need): (Unrun<'_, J, S, Mail<J, S>>, Need),
        until: Duration,
    ) -> Option<Duration>
    where
        J: GrainInterface<Key: Hash>,
        S: Route<J>,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
    {
        let handover = <S as Route<J>>::host(silo).handover();
        let gave_up = || (need != Need::Expendable).then(|| silo.binding().now());
        let mut unrun = unrun;
        let mut kept = HeldBack::default();
        loop {
            kept = kept.afresh();
            let delivered = Self::deliver_to::<J, S, _, _>(
                silo,
                routed::<J, S>,
                key.clone(),
                unrun,
                Some(until),
                Trust::Fresh,
                true,
                (false, None),
                (Patience::Wait, need),
                &mut kept,
                |_, unrun| unrun.take(),
            )
            .await;
            let settled = silo.network().is_none() || (kept.drained() && need == Need::Expendable);
            let nowhere = settled && matches!(delivered, Err(Refusal::Refused(_)));
            let loss;
            (unrun, loss) = match (delivered, handover) {
                (Ok(()), _) => return None,
                (Err(Refusal::Remote(peer, at, crossing)), Some(handover)) => {
                    let envelope = crossing.take();
                    match Self::cross::<J, S>(silo, peer.clone(), &at, envelope, handover).await {
                        Crossed::Sent => return None,
                        Crossed::Unconfirmed(envelope) => {
                            Self::evict::<J, S>(silo, at, peer, None).await;
                            give_up::<J, S>(silo, envelope, None, Loss::Lost);
                            return gave_up();
                        }
                        Crossed::Unfit(envelope) => (Unrun::new(silo, envelope), Loss::Refused),
                        Crossed::Refused(envelope) => {
                            let unrun = Unrun::new(silo, envelope);
                            Self::evict::<J, S>(silo, at, peer, None).await;
                            (unrun, Loss::Refused)
                        }
                    }
                }
                (Err(Refusal::Fenced(lapse_in, _, unrun)), _) => (unrun, Loss::held_back(lapse_in)),
                (Err(refusal), _) => {
                    let loss = refusal.loss(kept);
                    (refusal.into_value(), loss)
                }
            };
            if nowhere || !wait_out(silo, Duration::ZERO, until).await {
                give_up_queued::<J, S>(silo, &key, unrun.take(), loss);
                return gave_up();
            }
        }
    }
}

/// What became of a request handed to another silo.
enum Crossed<T> {
    /// The link took it.
    Sent,
    /// The link refused it: the grain may live elsewhere now.
    Refused(T),
    /// It cannot cross, or waited for the peer until its
    /// deadline.
    Unfit(T),
    /// Its link did not answer in time and may still deliver
    /// it: it is never sent again.
    Unconfirmed(T),
}

impl<F> Delivery<F> {
    /// Send `envelope`, a request for the grain `key` that an
    /// activation handed back, to `peer`, which holds the grain now,
    /// encoded by `handover`. Its outcome goes where it would have
    /// gone here: straight back to the silo that sent it, when that
    /// is another one. Hands `envelope` back when it did not cross.
    async fn cross<J, S>(
        silo: &SiloHandle<S>,
        peer: PeerOf<S>,
        key: &J::Key,
        mut envelope: Envelope<J, S, Mail<J, S>>,
        handover: crate::cluster::Handover<J, S, Mail<J, S>>,
    ) -> Crossed<Envelope<J, S, Mail<J, S>>>
    where
        J: GrainInterface,
        S: Route<J>,
        F: Crosses<S>,
    {
        let (mail, crossing) = handover(silo, key, envelope.request);
        envelope.request = mail;
        let Some((message, key, payload)) = crossing else {
            return Crossed::Unfit(envelope);
        };
        let deadline = envelope.deadline();
        let mut sink = core::mem::replace(&mut envelope.sink, Sink::ignore());
        // The silo it goes to may answer it: the link here waits no longer.
        sink.answer_on(None);
        let to = (Fingerprint::interface::<J>(), J::VERSION, message);
        let (refused, sink) = if let Some((origin, id)) = sink.caller() {
            let now = silo.binding().now();
            let gives_up = given_up_by(silo, &sink);
            let frame = Frame {
                header: Header {
                    interface: to.0,
                    version: to.1,
                    message,
                    kind: Kind::Call(id),
                    ttl: deadline.map(|deadline| deadline.saturating_sub(now)),
                    waits: sink.ends().map(|ends| ends.saturating_sub(now)),
                    leave: None,
                    hops: 1,
                    trace: crate::cluster::sender::<S>(silo),
                },
                key,
                payload,
                continuation: None,
                peer: Some(origin),
                id: None,
            };
            let until = until(silo, deadline.into_iter().chain(gives_up).min());
            let confirmed_by = confirmed_by(now, gives_up, sink.ends());
            match Self::hand(silo, peer, frame, until, confirmed_by, &mut None).await {
                Handed::Taken => {
                    sink.release();
                    return Crossed::Sent;
                }
                Handed::Refused => (Some(true), sink),
                Handed::Busy => (Some(false), sink),
                Handed::Unconfirmed => (None, sink),
            }
        } else {
            let last = sink.ends().unwrap_or_else(|| until(silo, None));
            let mut terms = Terms {
                deadline,
                ends: sink.ends(),
                decode: None,
                queues: false,
                last,
                place: None,
            };
            match alloc::boxed::Box::pin(Self::transmit_encoded(
                silo,
                To(peer),
                to,
                key,
                payload,
                sink,
                &mut terms,
                None,
            ))
            .await
            {
                Offered::Sent => return Crossed::Sent,
                Offered::Look((), sink, _) | Offered::Retry((), sink) => (Some(true), sink),
                Offered::Failed((), sink, _) => (Some(false), sink),
                Offered::Unconfirmed((), sink) => (None, sink),
            }
        };
        envelope.sink = sink;
        match refused {
            Some(true) => Crossed::Refused(envelope),
            Some(false) => Crossed::Unfit(envelope),
            None => Crossed::Unconfirmed(envelope),
        }
    }
}
