//! Handing messages to the link to another silo.

use core::hash::Hash;
use core::time::Duration;

use teatro::GrainInterface;
use teatro::Message;
use teatro::Receives;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Address;
use teatro::system::Frame;
use teatro::system::GrainLinkApi;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::OneWayId;
use teatro::system::Transmit;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::Abandoned;
use crate::cluster::BufferOf;
use crate::cluster::Callee;
use crate::cluster::Decoder;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::cluster::Reach;
use crate::cluster::Rider;
use crate::cluster::Sends;
use crate::cluster::Sort;
use crate::cluster::Toward;
use crate::cluster::boards;
use crate::cluster::calls;
use crate::cluster::links;
use crate::delivery::Delivery;
use crate::delivery::loss::refused;
use crate::delivery::loss::took;
use crate::delivery::place::Place;
use crate::delivery::times::until;
use crate::delivery::turn::Lent;
use crate::delivery::turn::Turn;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Sink;
use crate::host::recv_until;

/// What became of a frame handed to a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Handed {
    /// The link took it.
    Taken,
    /// It got no place among what is on its way to its peer until its
    /// deadline.
    Busy,
    /// The link refused it, or it never reached the link: it did not
    /// leave.
    Refused,
    /// The link did not answer in time: it may still take the frame, so the
    /// frame is not sent again.
    Unconfirmed,
}

/// The way a frame leaves the silo.
pub(super) trait Way<S: Silo> {
    /// What the grain that takes the frame serves.
    type Link: GrainInterface<Key: Hash>;

    /// Where a one-way message counts among those on their way: to its peer,
    /// or by name to grains of its `interface`.
    fn toward(&self, interface: Fingerprint) -> Toward<PeerOf<S>>;

    /// The host and the key of the grain that takes the frame.
    fn link(self) -> (Reach<Self::Link, S>, <Self::Link as GrainInterface>::Key);

    /// What hands `frame` to it.
    fn request(frame: Frame<BufferOf<S>, PeerOf<S>>) -> <Self::Link as GrainInterface>::Request;
}

/// Over the link to this peer.
pub(super) struct To<S: Silo>(pub(super) PeerOf<S>);

impl<S: Silo> Way<S> for To<S> {
    type Link = LinkApi<BufferOf<S>, PeerOf<S>>;

    fn toward(&self, _: Fingerprint) -> Toward<PeerOf<S>> {
        Toward::Peer(self.0.clone())
    }

    fn link(self) -> (Reach<Self::Link, S>, PeerOf<S>) {
        (links::<S>, self.0)
    }

    fn request(frame: Frame<BufferOf<S>, PeerOf<S>>) -> <Self::Link as GrainInterface>::Request {
        Transmit(frame).into()
    }
}

/// By the name of its grain, over this link.
pub(super) struct ByName<S: Silo>(pub(super) Reach<GrainLinkApi<BufferOf<S>, PeerOf<S>>, S>);

impl<S: Silo> Way<S> for ByName<S> {
    type Link = GrainLinkApi<BufferOf<S>, PeerOf<S>>;

    fn toward(&self, interface: Fingerprint) -> Toward<PeerOf<S>> {
        Toward::Name(interface.into())
    }

    fn link(self) -> (Reach<Self::Link, S>, ()) {
        (self.0, ())
    }

    fn request(frame: Frame<BufferOf<S>, PeerOf<S>>) -> <Self::Link as GrainInterface>::Request {
        Address(frame).into()
    }
}

impl<F> Delivery<F> {
    /// Hand `frame` to the link to `peer` and wait until it took or
    /// refused it, or until `until`: first, for a one-way message, an
    /// outcome or a call sent on, without a `turn`, until it has a place among
    /// those on their way to `peer`, then until the link has room for it; then
    /// for the link's answer, until `ends`, when the caller who awaits
    /// the frame's outcome stops waiting, or without one until a
    /// response timeout from now. The link may still take the frame
    /// after that. What is offered comes with its `turn`, which is
    /// left there when it did not leave: whoever has it then settles
    /// it. A one-way message without an id gets one, and keeps the
    /// instant at which it is given up while it waits for its grain.
    pub(crate) async fn hand<S>(
        silo: &SiloHandle<S>,
        peer: PeerOf<S>,
        mut frame: Frame<BufferOf<S>, PeerOf<S>>,
        until: Duration,
        ends: Option<Duration>,
        turn: &mut Option<Turn<S>>,
    ) -> Handed
    where
        S: Silo,
        F: Crosses<S>,
    {
        let stamped = silo.binding().now();
        let ends = ends.unwrap_or_else(|| stamped.saturating_add(silo.config().response_timeout));
        let rider = boards::<S>(silo, &frame).filter(|_| turn.is_none());
        let place = match rider {
            None => None,
            Some(rider @ (Rider::Outcome | Rider::SentOn)) => {
                let Some(place) = Self::board(silo, peer.clone(), rider, until).await else {
                    return Handed::Busy;
                };
                Some(place)
            }
            Some(Rider::Request) => {
                let to = Callee {
                    interface: frame.header.interface,
                    key: frame.key,
                };
                let sort = Sort::OneWay {
                    toward: Toward::Peer(peer.clone()),
                };
                let order = frame.id.map(|sent| sent.id);
                let gives_up = match (frame.id, frame.header.ttl) {
                    (None, _) => self::until(silo, Some(until)),
                    (Some(sent), None) => sent.until,
                    (Some(_), Some(ttl)) => self::until(silo, Some(stamped.saturating_add(ttl))),
                };
                let Ok(leaving) = Self::expect(silo, to, sort, Some(until), (false, order)).await
                else {
                    return Handed::Busy;
                };
                frame.key = leaving.to.key;
                frame.id = Some(OneWayId {
                    id: leaving.id,
                    until: gives_up,
                });
                leaving.place
            }
        };
        Self::depart(silo, To(peer), frame, stamped, until, ends, (place, turn)).await
    }

    /// [`hand`](Self::hand), for a frame that holds a place, if it boards, and whose
    /// header says what was left of its times at `stamped`, on any [`Way`].
    async fn depart<S, W>(
        silo: &SiloHandle<S>,
        way: W,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        stamped: Duration,
        until: Duration,
        ends: Duration,
        (place, turn): (Option<Place<S>>, &mut Option<Turn<S>>),
    ) -> Handed
    where
        S: Silo,
        W: Way<S>,
        F: Crosses<S> + Carries<Envelope<W::Link, S>, ChannelsOf<S>>,
    {
        let (sender, answer) = ChannelsOf::<S>::channel(Capacity::ONE);
        let given = turn.take();
        let lent = given
            .as_ref()
            .and_then(|turn| Some((turn.call.clone()?, turn.ends)));
        let (link, key) = way.link();
        let handed = Self::to_pinned(
            silo,
            link,
            key,
            (frame, (place, given)),
            Some(until),
            move |key, (mut frame, (place, turn))| {
                let waited = silo.binding().now().saturating_sub(stamped);
                let rest = |time: Duration| time.saturating_sub(waited);
                frame.header.ttl = frame.header.ttl.map(rest);
                frame.header.waits = frame.header.waits.map(rest);
                frame.header.leave = frame.header.leave.map(rest);
                let sink = match (place.and_then(Place::hand), turn) {
                    (Some(berth), _) => Sink::boarded(sender, silo, berth),
                    (None, Some(turn)) => Sink::offered(sender, turn),
                    (None, None) => Sink::awaiting(sender),
                };
                Envelope::new(key, W::request(frame), sink, None)
            },
        )
        .await;
        if let Err((_, (_, given))) = handed {
            *turn = given;
            return Handed::Refused;
        }
        let lent = lent.map(|(call, ends)| Turn::of(silo, call, ends));
        let mut lent = Lent { answer, turn: lent };
        let answer = recv_until(silo, &mut lent.answer, ends).await;
        let handed = match answer.or_else(|| lent.close()) {
            Some(answer) if refused(&answer) => {
                *turn = lent.turn.take();
                return Handed::Refused;
            }
            Some(answer) if took(&answer) => Handed::Taken,
            Some(_) => Handed::Unconfirmed,
            None => {
                // The calls grain hears it before the sender does, so
                // that what is reported as lost is not sent again.
                if let Some(call) = lent.turn.as_ref().and_then(|turn| turn.call.clone()) {
                    let gone = Abandoned::<S> { call };
                    let _calls_gone =
                        Self::to_pinned(silo, calls::<S>, (), gone, None, |key, msg| {
                            Envelope::internal(key, msg.into())
                        })
                        .await;
                }
                Handed::Unconfirmed
            }
        };
        // The link settles the turn, or its answer did.
        if let Some(turn) = lent.turn.take() {
            turn.hand();
        }
        handed
    }
}

/// How a message travels: until when it is worth delivering,
/// when its caller stops waiting, if one awaits its outcome, and
/// how its reply is read back from another silo.
pub(super) struct Terms<S: Silo> {
    pub(super) deadline: Option<Duration>,
    pub(super) ends: Option<Duration>,
    pub(super) decode: Option<Decoder<S>>,
    /// Whether it waits for a turn while its grain has a queue.
    pub(super) queues: bool,
    /// When its sender stops waiting for a turn, a place and the
    /// link, all together: when its caller does, or a response
    /// timeout after it was sent.
    pub(super) last: Duration,
    /// The place of a one-way message in the order of all that
    /// leave the silo, once it asked to.
    pub(super) place: Option<u64>,
}

impl<S: Silo> Terms<S> {
    /// Those of a message whose outcome its caller awaits until
    /// `ends`, read by `decode`.
    pub(super) const fn awaited(
        deadline: Option<Duration>,
        ends: Duration,
        decode: Decoder<S>,
        queues: bool,
    ) -> Self {
        Self {
            deadline,
            ends: Some(ends),
            decode: Some(decode),
            queues,
            last: ends,
            place: None,
        }
    }

    /// Those of a message sent now that no caller awaits.
    pub(super) fn one_way(silo: &SiloHandle<S>, deadline: Option<Duration>) -> Self {
        Self {
            deadline,
            ends: None,
            decode: None,
            queues: true,
            last: until(silo, None),
            place: None,
        }
    }

    /// Until when the message may wait to leave.
    pub(super) fn leaves_by(&self) -> Duration {
        self.deadline
            .map_or(self.last, |deadline| deadline.min(self.last))
    }
}

/// What became of a message offered to another silo.
pub(super) enum Offered<M, S: Silo> {
    /// Its link took it.
    Sent,
    /// It waited for a turn of the queue of its grain, which may live
    /// elsewhere by now, and has it: it did not leave yet.
    Look(M, Sink<S>, Turn<S>),
    /// Its link refused it, so the grain may live elsewhere now, or it was to
    /// go by name and found no place. It did not leave.
    Retry(M, Sink<S>),
    /// It cannot cross a link, or the peer stayed too busy for it
    /// until its deadline, as the loss tells.
    Failed(M, Sink<S>, Loss),
    /// Its link did not answer in time and may still deliver it: it
    /// is never sent again.
    Unconfirmed(M, Sink<S>),
}

impl<F> Delivery<F> {
    /// Send `msg` to the grain `key`, which `way` leads to. It waits for a
    /// `turn`, unless it has one, while its grain has a queue, and a one-way
    /// message for a place if it has no turn. A call registers where
    /// its reply goes before its frame leaves.
    pub(super) async fn transmit<S, J, M, W>(
        silo: &SiloHandle<S>,
        way: W,
        key: J::Key,
        msg: M,
        sink: Sink<S>,
        terms: &mut Terms<S>,
        turn: Option<Turn<S>>,
    ) -> Offered<M, S>
    where
        S: Silo,
        J: Receives<M> + GrainInterface<Placement: Sends<S, J, M>>,
        M: Message,
        W: Way<S>,
        F: Crosses<S> + Carries<Envelope<W::Link, S>, ChannelsOf<S>>,
    {
        let encoded = silo.network().and_then(|network| {
            <J::Placement as Sends<S, J, M>>::request(
                &network.codec,
                &key,
                &msg,
                silo.config().into(),
            )
        });
        let Some((key, payload)) = encoded else {
            return Offered::Failed(msg, sink, Loss::Undecodable);
        };
        let to = (
            Fingerprint::interface::<J>(),
            J::VERSION,
            Fingerprint::message::<M>(),
        );
        match Self::transmit_encoded(silo, way, to, key, payload, sink, terms, turn).await {
            Offered::Sent => Offered::Sent,
            Offered::Look((), sink, turn) => Offered::Look(msg, sink, turn),
            Offered::Retry((), sink) => Offered::Retry(msg, sink),
            Offered::Failed((), sink, loss) => Offered::Failed(msg, sink, loss),
            Offered::Unconfirmed((), sink) => Offered::Unconfirmed(msg, sink),
        }
    }

    /// Send a message, already encoded with its key, to a grain which
    /// `way` leads to: `to` holds the fingerprint and version of its
    /// interface and the fingerprint of the message.
    #[expect(
        clippy::too_many_arguments,
        reason = "every argument is part of the message and none belongs with another"
    )]
    pub(super) async fn transmit_encoded<S, W>(
        silo: &SiloHandle<S>,
        way: W,
        (interface, version, message): (Fingerprint, u16, Fingerprint),
        mut key: BufferOf<S>,
        payload: BufferOf<S>,
        mut sink: Sink<S>,
        terms: &mut Terms<S>,
        mut turn: Option<Turn<S>>,
    ) -> Offered<(), S>
    where
        S: Silo,
        W: Way<S>,
        F: Crosses<S> + Carries<Envelope<W::Link, S>, ChannelsOf<S>>,
    {
        let continuation = match (sink.continues(), sink.continuation(silo)) {
            (false, _) => None,
            (true, Some(continuation)) => Some(continuation),
            (true, None) => return Offered::Failed((), sink, Loss::Undecodable),
        };
        if silo.network().is_none() {
            return Offered::Failed((), sink, Loss::Refused);
        }
        let mut place = None;
        let (sort, stuck) = match (sink.awaited(), terms.decode.or_else(|| sink.decoder())) {
            (None, _) => {
                let toward = way.toward(interface);
                (Sort::OneWay { toward }, Loss::Unreachable)
            }
            (Some(_), None) => return Offered::Failed((), sink, Loss::Refused),
            (Some(reply), Some(decode)) => (Sort::Call { reply, decode }, Loss::Refused),
        };
        let one_way = matches!(sort, Sort::OneWay { .. });
        let id = if let Some(id) = turn.as_ref().and_then(Turn::id) {
            id
        } else {
            let to = Callee { interface, key };
            let order = if one_way { terms.place } else { sink.place() };
            let asked = Self::expect(
                silo,
                to,
                sort,
                Some(terms.leaves_by()),
                (terms.queues, order),
            )
            .await;
            let leaving = match asked {
                Ok(leaving) => leaving,
                Err(Refusal::Full) => return Offered::Failed((), sink, Loss::Full),
                Err(Refusal::Other) => return Offered::Failed((), sink, stuck),
            };
            if one_way {
                terms.place = Some(leaving.order);
            } else {
                sink.keep_place(leaving.order);
            }
            if leaving.crowded {
                return Offered::Retry((), sink);
            }
            (turn, place) = (leaving.turn, leaving.place);
            if leaving.waited
                && let Some(turn) = turn
            {
                return Offered::Look((), sink, turn);
            }
            key = leaving.to.key;
            leaving.id
        };
        let kind = if one_way { Kind::Send } else { Kind::Call(id) };
        let now = silo.binding().now();
        let ends = terms.ends.or_else(|| sink.ends());
        let frame = Frame {
            header: Header {
                interface,
                version,
                message,
                kind,
                ttl: terms.deadline.map(|deadline| deadline.saturating_sub(now)),
                waits: ends.map(|ends| ends.saturating_sub(now)),
                leave: turn.as_ref().map(|turn| turn.ends.saturating_sub(now)),
                hops: 0,
                trace: crate::cluster::sender::<S>(silo),
            },
            key,
            payload,
            continuation,
            peer: None,
            id: one_way.then(|| OneWayId {
                id,
                until: terms.leaves_by(),
            }),
        };
        let leaves_by = terms.leaves_by();
        let until = turn
            .as_ref()
            .map_or(leaves_by, |turn| turn.ends.min(leaves_by));
        let handed =
            Self::depart(silo, way, frame, now, until, terms.last, (place, &mut turn)).await;
        // What did not leave keeps its place in the order, not its turn.
        drop(turn);
        if handed == Handed::Taken {
            sink.release();
            return Offered::Sent;
        }
        if let Kind::Call(id) = kind {
            Self::forget(silo, id).await;
        }
        match handed {
            Handed::Refused => Offered::Retry((), sink),
            Handed::Unconfirmed => Offered::Unconfirmed((), sink),
            Handed::Taken | Handed::Busy => Offered::Failed((), sink, Loss::Unreachable),
        }
    }
}
