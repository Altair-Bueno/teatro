//! Queueing requests into mailboxes, waiting for room while they are full,
//! stamped out for futures that stay on one thread and futures that move
//! between threads.

use teatro::CallError;

/// What became of a frame handed to a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Handed {
    /// The link took it.
    Taken,
    /// Too many requests stayed on their way to its peer until its
    /// deadline.
    Busy,
    /// The link refused it, or it never reached the link: it did not
    /// leave.
    Refused,
    /// The link did not answer in time: it may still take the frame, so the
    /// frame is not sent again.
    Unconfirmed,
}

/// The turn of a call or a one-way message in the queue of its grain, which the
/// calls grain gave it: it may wait for room at that grain until `ends`.
/// Dropping it gives the turn back, unless what has it was handed to a link,
/// which does so as it settles that.
pub(crate) struct Turn<S: crate::binding::Silo> {
    silo: &'static S,
    call: Option<CallOf<S>>,
    ends: core::time::Duration,
}

/// A call that silo `S` sent.
type CallOf<S> = teatro::system::CallId<crate::cluster::PeerOf<S>>;

impl<S: crate::binding::Silo> Turn<S> {
    /// The turn of `call`, which waits for room until `ends` at most.
    pub(crate) const fn of(silo: &'static S, call: CallOf<S>, ends: core::time::Duration) -> Self {
        Self {
            silo,
            call: Some(call),
            ends,
        }
    }

    /// Somebody else gives the turn back: the link the call is handed to, or
    /// the ingress, which keeps the call.
    pub(crate) fn hand(mut self) {
        self.call = None;
    }

    /// Nobody will know how the call fared: the turn stays out until its leave
    /// ended. This settles it, as giving it back does.
    pub(crate) fn lose(mut self) {
        if let Some(call) = self.call.take() {
            free(self.silo, call, true);
        }
    }

    /// Whoever sent the call goes away before its link answered, which settles
    /// the turn later. Tells the calls grain without waiting, unless its
    /// mailbox is full: then drains wait until the link settles the turn, or
    /// for a call until that is given up.
    fn abandon(mut self) {
        if let Some(call) = self.call.take()
            && let Some(network) = self.silo.network()
        {
            let gone = crate::cluster::Abandoned { call };
            let _calls_busy = network.calls.try_deliver(self.silo, (), gone, |key, msg| {
                crate::host::Envelope::internal(key, msg.into())
            });
        }
    }

    /// The [`id`](teatro::system::CallId::id) of what has the turn, which this
    /// silo made.
    fn id(&self) -> Option<u64> {
        self.call.as_ref().map(|call| call.id)
    }

    /// The id of the call that has the turn, if this silo awaits its reply.
    fn awaited(&self) -> Option<u64> {
        let call = self.call.as_ref()?;
        call.origin.is_none().then_some(call.id)
    }
}

impl<S: crate::binding::Silo> Drop for Turn<S> {
    fn drop(&mut self) {
        if let Some(call) = self.call.take() {
            free(self.silo, call, false);
        }
    }
}

/// A frame that a link has, and what its sender knows of the turn of the call
/// in it, if it has one. Dropped before the link answered, it says that its
/// sender went away; the turn is settled as the link answers, or later by the
/// link if it takes the call.
struct Lent<S: crate::binding::Silo> {
    answer: crate::host::ReplyReceiver<S>,
    turn: Option<Turn<S>>,
}

impl<S: crate::binding::Silo> Lent<S> {
    /// Stop listening: what the link answered by now, if it did. Any later
    /// answer settles the turn by itself.
    fn close(&mut self) -> Option<Result<crate::host::Reply, CallError>> {
        use crate::binding::Channels as _;
        crate::host::ChannelsOf::<S>::close(&mut self.answer);
        crate::host::ChannelsOf::<S>::try_recv(&mut self.answer)
    }
}

impl<S: crate::binding::Silo> Drop for Lent<S> {
    fn drop(&mut self) {
        let Some(turn) = self.turn.take() else {
            return;
        };
        match self.close() {
            Some(answer) if refused(&answer) => drop(turn),
            // The link settles it, or its answer did.
            Some(_) => turn.hand(),
            None => turn.abandon(),
        }
    }
}

/// A call, or a one-way message to `peer`, that asked the calls grain to leave.
/// Dropped before it heard that it may, it gives back the turn or the place it
/// may have been granted meanwhile.
struct Asking<S: crate::binding::Silo> {
    silo: &'static S,
    peer: Option<crate::cluster::PeerOf<S>>,
    granted: crate::host::ReplyReceiver<S>,
}

/// A call or a one-way message that may leave. Dropped, it gives back the turn
/// or the place it has.
struct Leaving<S: crate::binding::Silo> {
    /// The grain it is for.
    to: crate::cluster::Callee<crate::cluster::BufferOf<S>>,
    /// Its [`id`](teatro::system::CallId::id).
    id: u64,
    /// Its place in the order of all that leave the silo.
    order: u64,
    /// Its turn, if its grain has a queue.
    turn: Option<Turn<S>>,
    /// The place of a one-way message without a turn.
    place: Option<Place<S>>,
    /// Whether it waited for its turn.
    waited: bool,
}

impl<S: crate::binding::Silo> Asking<S> {
    /// How it leaves, if `reply` tells that it may.
    fn leaving(&self, reply: crate::host::Reply) -> Option<Leaving<S>> {
        type Granted<S> = crate::cluster::Departure<crate::cluster::BufferOf<S>>;
        let departure = *reply.0.downcast::<Granted<S>>().ok()?;
        let id = departure.id?;
        let silo = self.silo;
        let turn = departure.turn.map(|ends| {
            let origin = self.peer.is_some().then(|| silo.network());
            let origin = origin.flatten().map(|network| network.me.clone());
            Turn::of(silo, teatro::system::CallId { origin, id }, ends)
        });
        let place = self.peer.as_ref().filter(|_| turn.is_none()).map(|peer| {
            let berth = crate::cluster::Berth {
                peer: peer.clone(),
                outcome: false,
            };
            Place::settling(silo, berth, false)
        });
        Some(Leaving {
            to: departure.to,
            id,
            order: departure.place,
            turn,
            place,
            waited: departure.waited,
        })
    }
}

impl<S: crate::binding::Silo> Drop for Asking<S> {
    fn drop(&mut self) {
        use crate::binding::Channels as _;
        crate::host::ChannelsOf::<S>::close(&mut self.granted);
        while let Some(reply) = crate::host::ChannelsOf::<S>::try_recv(&mut self.granted) {
            drop(reply.ok().and_then(|reply| self.leaving(reply)));
        }
    }
}

/// Give back, without waiting, the turn of `call`, as [`give_back`] does with
/// a place, or tell that nobody will know how the call fared if it is `lost`.
/// Whoever has the turn does so once, and the channel has room for that.
fn free<S: crate::binding::Silo>(silo: &'static S, call: CallOf<S>, lost: bool) {
    if silo
        .network()
        .is_some_and(|network| network.landing.free(call, lost))
    {
        nudge(silo);
    }
}

/// Have the calls grain go on with what came back, and with its queues,
/// without waiting, unless its mailbox is full, which already holds its next
/// turn.
pub(crate) fn nudge<S: crate::binding::Silo>(silo: &'static S) {
    let Some(network) = silo.network() else {
        return;
    };
    let _calls_busy = network
        .calls
        .try_deliver(silo, (), crate::cluster::Landed, |key, msg| {
            crate::host::Envelope::internal(key, msg.into())
        });
}

/// A place a request or an outcome holds, or is about to be granted, among
/// those on their way to a peer. Dropping it gives the place back, unless what
/// holds it was handed to a link, whose answer gives it back unless the link
/// took the frame, which gives it back once the peer answered.
pub(crate) struct Place<S: crate::binding::Silo> {
    silo: &'static S,
    berth: Option<crate::cluster::Berth<crate::cluster::PeerOf<S>>>,
    grant: Option<crate::host::ReplyReceiver<S>>,
    /// Whether the grant only turns the place, which a request holds until
    /// then, into one of an outcome.
    turns: bool,
    /// Whether what held it comes back to the silo as well.
    returned: bool,
}

impl<S: crate::binding::Silo> Place<S> {
    /// The place `berth` that a frame has, as it is about to leave, or as the
    /// link that carried it settles it. While it is held, the silo's drains
    /// wait for the frame: it goes back only once the ingress has what is sent
    /// again, and the silo was told of what is lost, as `returned` says of the
    /// frame.
    pub(crate) const fn settling(
        silo: &'static S,
        berth: crate::cluster::Berth<crate::cluster::PeerOf<S>>,
        returned: bool,
    ) -> Self {
        Self {
            silo,
            berth: Some(berth),
            grant: None,
            turns: false,
            returned,
        }
    }

    /// Somebody else gives the place back: the answer of the link that the
    /// frame is handed to, or who settles it.
    pub(crate) fn hand(mut self) -> Option<crate::cluster::Berth<crate::cluster::PeerOf<S>>> {
        self.berth.take()
    }
}

impl<S: crate::binding::Silo> Drop for Place<S> {
    fn drop(&mut self) {
        use crate::binding::Channels as _;
        let Some(mut berth) = self.berth.take() else {
            return;
        };
        if let Some(grant) = self.grant.as_mut() {
            crate::host::ChannelsOf::<S>::close(grant);
            let granted = crate::host::ChannelsOf::<S>::try_recv(grant).is_some();
            if self.turns {
                berth.outcome = granted;
            } else if !granted {
                return;
            }
        }
        give_back(self.silo, berth, self.returned);
    }
}

/// Give back, without waiting, the place `berth`: it goes to the calls grain's
/// channel for places of its kind, which has room for every one out, and the
/// grain is woken to read it unless its mailbox is full, which already holds
/// its next turn. `returned` tells whether what held it came back to the silo,
/// to be sent again through its ingress or to be told as lost.
pub(crate) fn give_back<S: crate::binding::Silo>(
    silo: &'static S,
    berth: crate::cluster::Berth<crate::cluster::PeerOf<S>>,
    returned: bool,
) {
    let Some(network) = silo.network() else {
        return;
    };
    if network.landing.give_back(berth, returned) {
        nudge(silo);
    }
}

/// What a delivery does when the silo it runs on is fenced and claims no
/// grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Patience {
    /// Wait until the silo's claims lapse, then ask again, until the
    /// delivery's deadline.
    Wait,
    /// Hand the value back at once, with how long until the claims lapse.
    Refuse,
    /// [`Refuse`](Self::Refuse), and hand the value back at once as well
    /// when the grain's mailbox is open and full, rather than wait for room.
    Hasty,
}

/// What a delivery does once the directory answered that no silo can host
/// the grain because of a drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Need {
    /// Wait for a host, as the delivery's [`Patience`] says.
    Needed,
    /// Hand the value back as refused at that answer: it is
    /// [expendable](crate::host::Sink::expendable), and a drain is not to
    /// wait for it.
    Expendable,
}

impl Need {
    /// The need for a request whose outcome goes to `sink`.
    pub(crate) fn of<S: crate::binding::Silo>(sink: &crate::host::Sink<S>) -> Self {
        if sink.expendable() {
            Self::Expendable
        } else {
            Self::Needed
        }
    }
}

/// Where a grain lives, for a draining silo that waited for it.
pub(crate) enum Whereabouts {
    /// Some silo hosts it, or may.
    Somewhere,
    /// Every answer of the directory during a whole response timeout named no
    /// silo that could host it.
    Nowhere,
    /// The silo is fenced, or the directory did not answer, or named this
    /// silo, which no longer may.
    Doubtful,
}

/// Wait until a fenced silo's claims lapsed `lapse_in` from now, or for
/// the silo's [`fenced_retry`](crate::ClusterConfig::fenced_retry) if that
/// is longer, or without a network its
/// [`delivery_retry_every`](crate::SiloConfig::delivery_retry_every), but not
/// past `until`; whether `until` is still ahead then.
pub(crate) async fn wait_out<S: crate::binding::Silo>(
    silo: &'static S,
    lapse_in: core::time::Duration,
    until: core::time::Duration,
) -> bool {
    use crate::binding::Binding as _;
    let floor = silo.network().map_or_else(
        || silo.config().delivery_retry_every,
        |network| network.fenced_retry,
    );
    let left = until.saturating_sub(silo.binding().now());
    let Some(rest) = crate::held_back::rest(lapse_in, floor, left) else {
        return false;
    };
    silo.binding().sleep(rest).await;
    silo.binding().now() < until
}

/// When a silo gives up a call it holds, made by `origin`, whose caller stops
/// waiting at `ends`: then, or for a call of another silo
/// [`refusal_margin`](crate::ClusterConfig::refusal_margin) before, so that
/// the caller still hears of it. A call with less than twice that left gets
/// half of its time, but not one that `came_back`: each attempt would halve
/// what is left again, until the caller hears nothing in time. `None` once
/// nobody waits any more, as nobody hears of it either way.
fn gives_up<S: crate::binding::Silo>(
    silo: &'static S,
    origin: &crate::cluster::PeerOf<S>,
    ends: core::time::Duration,
    came_back: bool,
) -> Option<core::time::Duration> {
    use crate::binding::Binding as _;
    let left = ends.saturating_sub(silo.binding().now());
    if left.is_zero() {
        return None;
    }
    let network = silo.network().filter(|network| network.me != *origin);
    let margin = network.map_or(core::time::Duration::ZERO, |network| network.refusal_margin);
    let margin = if came_back {
        margin
    } else {
        margin.min(left / 2)
    };
    Some(ends.saturating_sub(margin))
}

/// Until when to wait for a link to tell whether it took a call that is given
/// up at `gives_up` and whose caller stops waiting at `ends`: until it is
/// given up, or for half of the time left if that is later, as the caller of
/// one handed to its link just before would otherwise hear that it may have
/// run.
pub(crate) fn confirmed_by(
    now: core::time::Duration,
    gives_up: Option<core::time::Duration>,
    ends: Option<core::time::Duration>,
) -> Option<core::time::Duration> {
    let half = ends?.saturating_sub(now) / 2;
    Some(gives_up?.max(now.saturating_add(half)))
}

/// Until when a silo holds a request it read from a frame, by its own clock.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Times {
    /// When the message expires, if it does.
    pub(crate) deadline: Option<core::time::Duration>,
    /// When the caller of a call stops waiting, if the frame says so.
    pub(crate) ends: Option<core::time::Duration>,
    /// When the silo [gives a call up](gives_up).
    pub(crate) gives_up: Option<core::time::Duration>,
    /// Until when what is offered may wait for room at its grain.
    pub(crate) leave: Option<core::time::Duration>,
}

impl Times {
    /// Those of a frame with `header`, sent first by `origin`, that this silo
    /// takes in now, or that `came_back` to it after it had sent it.
    pub(crate) fn of<S: crate::binding::Silo>(
        silo: &'static S,
        header: &teatro::system::Header,
        origin: &crate::cluster::PeerOf<S>,
        came_back: bool,
    ) -> Self {
        use crate::binding::Binding as _;
        let now = silo.binding().now();
        let call = matches!(header.kind, teatro::system::Kind::Call(_));
        let waits = header.waits.filter(|_| call);
        let offered = call || header.kind == teatro::system::Kind::Send;
        let leave = header.leave.filter(|_| offered);
        let ends = waits.map(|waits| now.saturating_add(waits));
        Self {
            deadline: header.ttl.map(|ttl| now.saturating_add(ttl)),
            ends,
            gives_up: ends.and_then(|ends| gives_up(silo, origin, ends, came_back)),
            leave: leave.map(|leave| now.saturating_add(leave)),
        }
    }

    /// Until when the request may wait to be delivered or to leave, unless
    /// the response timeout passes first.
    pub(crate) fn leaves_by(self) -> Option<core::time::Duration> {
        self.deadline.into_iter().chain(self.gives_up).min()
    }

    /// Until when the request may wait for room at its grain, unless the
    /// response timeout passes first.
    pub(crate) fn waits_until(self) -> Option<core::time::Duration> {
        self.leaves_by().into_iter().chain(self.leave).min()
    }

    /// Have `header` say what is left of these times `now`, as its frame
    /// leaves.
    pub(crate) fn stamp(self, now: core::time::Duration, header: &mut teatro::system::Header) {
        header.ttl = self.deadline.map(|deadline| deadline.saturating_sub(now));
        header.waits = self.ends.map(|ends| ends.saturating_sub(now));
        header.leave = self.leave.map(|leave| leave.saturating_sub(now));
    }
}

/// Whether a link took the frame it answered with `outcome`.
pub(crate) fn took(outcome: &Result<crate::host::Reply, CallError>) -> bool {
    outcome.as_ref().is_ok_and(|reply| {
        reply
            .0
            .downcast_ref::<Result<(), teatro::system::Refused>>()
            == Some(&Ok(()))
    })
}

/// Whether a link refused the frame it answered with `outcome`.
pub(crate) fn refused(outcome: &Result<crate::host::Reply, CallError>) -> bool {
    outcome.as_ref().is_ok_and(|reply| {
        reply
            .0
            .downcast_ref::<Result<(), teatro::system::Refused>>()
            == Some(&Err(teatro::system::Refused))
    })
}

/// Refuse `envelope`, for which no turn may begin, as its deadline passed or
/// its grain takes no such request: the silo hears of a one-way message.
pub(crate) fn refuse<J, S, R>(silo: &'static S, envelope: crate::host::Envelope<J, S, R>)
where
    J: teatro::GrainInterface,
    S: crate::binding::Silo,
{
    if envelope.sink.ignored() {
        let interface = teatro::runtime::Fingerprint::interface::<J>();
        let to = (interface, J::VERSION, interface);
        let loss = crate::cluster::Loss::Refused;
        report(silo, to, loss, Some((J::NAME, &envelope.key)));
    }
    envelope.sink.fail(CallError::Refused);
}

/// The interface of a grain, its version, and a message to it.
type To = (
    teatro::runtime::Fingerprint,
    u16,
    teatro::runtime::Fingerprint,
);

/// Tell the silo that it gave up a one-way message to the grain of
/// interface, version and message `to`, for `loss`; `grain` is its name and
/// key, when known, for the trace.
pub(crate) fn report<S: crate::binding::Silo>(
    silo: &'static S,
    to: To,
    loss: crate::cluster::Loss,
    grain: Option<(&'static str, &dyn core::fmt::Debug)>,
) {
    crate::cluster::undelivered(silo, Need::Needed, &given_up(silo, to, loss), grain);
}

/// What the silo hears of a one-way message `to` a grain that it gave up for
/// `loss`.
pub(crate) fn given_up<S: crate::binding::Silo>(
    silo: &S,
    (interface, version, message): To,
    loss: crate::cluster::Loss,
) -> crate::cluster::Undeliverable<crate::cluster::PeerOf<S>> {
    let header = teatro::system::Header {
        interface,
        version,
        message,
        kind: teatro::system::Kind::Send,
        ttl: None,
        waits: None,
        leave: None,
        hops: 0,
        trace: crate::cluster::sender(silo),
    };
    crate::cluster::Undeliverable {
        header,
        origin: silo.network().map(|network| network.me.clone()),
        loss,
        position: None,
    }
}

macro_rules! delivery {
    (
        $doc:literal,
        $flavor:ident,
        $trait:path => $reserve:ident,
        [$($send:tt)*],
        [$($aside:tt)*],
        [$($offer:tt)*],
        [$($deliver:tt)*],
        [$($routed:tt)*],
        [$($forward:tt)*],
        [$($remote:tt)*],
        [$($pinned:tt)*],
        [$($directory:tt)*],
        [$($ingress:tt)*],
        [$($persistent:tt)*]
    ) => {
        #[doc = $doc]
        pub(crate) mod $flavor {
            use core::future::Future;
            use core::hash::Hash;
            use core::pin::pin;
            use core::time::Duration;

            use futures_util::TryFutureExt as _;
            use futures_util::future::{Either, select};
            use teatro::runtime::{Encode, EncodeMail, Fingerprint};
            use teatro::system::{ATTEMPT, Frame, Header, Kind, Line, Located, OneWayId, Progress, Receive, Retry, Transmit};
            use teatro::{CallError, GrainInterface, Message, Receives, Undelivered};

            use crate::activator::{Evict, Resolve};
            use crate::binding::{Binding as _, Capacity, Channels as _, Route, Silo};
            use crate::cluster::{
                Abandoned, Awaits, Berth, Board, BufferOf, Callee, CodecOf, Decoder, Expect, Forget, Load, Loss, PeerOf, Reach,
                Sends, Sort, Waits, boards, calls, encode, encode_mail, is_outcome, links, routed,
            };
            use crate::channel::{ChannelApi, Delete, Keep};
            use crate::context::{Awaiting, deadline_of, downcast};
            use crate::held_back::{HeldBack, Unrouted};
            use crate::host::{ChannelsOf, Envelope, Implemented, Mail, Mailbox, ReplyReceiver, ReplySender, Resolved, Sink, Target, recv_within};
            use super::{Asking, Handed, Leaving, Lent, Need, Patience, Place, Turn, Whereabouts, wait_out};

            type SenderOf<S, T> = <ChannelsOf<S> as crate::binding::Channels>::Sender<T>;

            /// What the silo's ingress takes in.
            type Incoming<S> = Envelope<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>;

            /// The instant until which a request with `deadline` may wait
            /// for room: its deadline, or the response timeout from now if
            /// that comes first.
            pub(crate) fn until<S: Silo>(silo: &S, deadline: Option<Duration>) -> Duration {
                let timeout = silo
                    .binding()
                    .now()
                    .saturating_add(silo.config().response_timeout);
                deadline.map_or(timeout, |deadline| deadline.min(timeout))
            }

            /// Room in `mailbox` once it has some; `None` when it closed, or
            /// had none until `until`, if given.
            fn reserve<'a, S, T>(
                silo: &'static S,
                mailbox: &'a SenderOf<S, T>,
                until: Option<Duration>,
            ) -> impl Future<Output = Option<<ChannelsOf<S> as crate::binding::Channels>::Permit<'a, T>>>
            where
                S: Silo,
                T: 'static,
                $($offer)*
            {
                let reserve = <ChannelsOf<S> as $trait>::$reserve(mailbox);
                let timeout = until.map(|until| {
                    let wait = until.saturating_sub(silo.binding().now());
                    silo.binding().sleep(wait)
                });
                async move {
                    let Some(timeout) = timeout else {
                        return reserve.await;
                    };
                    match select(pin!(reserve), pin!(timeout)).await {
                        Either::Left((permit, _)) => permit,
                        Either::Right(((), _)) => None,
                    }
                }
            }

            /// Wait until `mailbox` has room, or `until`, then queue
            /// `wrap(value)`. Hands `value` back when the mailbox closed or
            /// stayed full.
            pub(crate) async fn offer<S, T, U>(
                silo: &'static S,
                mailbox: SenderOf<S, T>,
                until: Duration,
                value: U,
                wrap: impl FnOnce(U) -> T,
            ) -> Result<(), U>
            where
                S: Silo,
                T: 'static,
                $($offer)*
            {
                if let Some(permit) = ChannelsOf::<S>::try_reserve(&mailbox) {
                    ChannelsOf::<S>::send(permit, wrap(value));
                    return Ok(());
                }
                match reserve(silo, &mailbox, Some(until)).await {
                    Some(permit) => {
                        ChannelsOf::<S>::send(permit, wrap(value));
                        Ok(())
                    }
                    None => Err(value),
                }
            }

            /// [`offer`], waiting `timeout` from now for room, or without
            /// limit when `timeout` is `None`.
            pub(crate) async fn offer_for<S, T, U>(
                silo: &'static S,
                mailbox: SenderOf<S, T>,
                timeout: Option<Duration>,
                value: U,
                wrap: impl FnOnce(U) -> T,
            ) -> Result<(), U>
            where
                S: Silo,
                T: 'static,
                $($offer)*
            {
                let Some(timeout) = timeout else {
                    return match reserve(silo, &mailbox, None).await {
                        Some(permit) => {
                            ChannelsOf::<S>::send(permit, wrap(value));
                            Ok(())
                        }
                        None => Err(value),
                    };
                };
                let until = silo.binding().now().saturating_add(timeout);
                offer(silo, mailbox, until, value, wrap).await
            }

            /// Queue `value`, wrapped into an envelope, for the silo's
            /// ingress [aside](crate::cluster::Network) from the mailbox its
            /// peers may fill, waiting for the room only a binding that
            /// bounds unbounded channels too may lack, until `until` if
            /// given. Hands `value` back when none came by then, or the silo
            /// has no network. The ingress itself never awaits this, as it is
            /// who makes the room.
            pub(crate) async fn aside<S, U>(
                silo: &'static S,
                until: Option<Duration>,
                value: U,
                wrap: impl FnOnce(U) -> Incoming<S>,
            ) -> Result<(), U>
            where
                S: Silo,
                $($aside)*
            {
                let room = silo.network().map(|network| reserve(silo, &network.aside, until));
                let Some(room) = room else {
                    return Err(value);
                };
                match room.await {
                    Some(permit) => {
                        ChannelsOf::<S>::send(permit, wrap(value));
                        Ok(())
                    }
                    None => Err(value),
                }
            }

            /// Hand `frame` to the silo's own ingress, as if this silo had
            /// received it, telling `receipt` whether the silo handed it on:
            /// its grain's mailbox holds it, or the link of the silo holding
            /// the grain took it. Whether the ingress has it.
            pub(crate) async fn reroute<S>(silo: &'static S, frame: Frame<BufferOf<S>, PeerOf<S>>, receipt: Sink<S>) -> bool
            where
                S: Silo,
                $($aside)*
            {
                let Some(from) = silo.network().map(|network| network.me.clone()) else {
                    return false;
                };
                let queued = aside(silo, None, Receive { from, frame }, |msg| {
                    Envelope::new((), msg.into(), receipt, None)
                })
                .await;
                queued.is_ok()
            }

            /// Queue `frame`, which a link read from `from`, for the silo's
            /// ingress, which tells `receipt` whether the silo took it. When
            /// the ingress's mailbox is full, a call is refused at once, and
            /// any other frame is queued as its [overflow], to be declined if the
            /// ingress gets to it only after `until`. Whether it was queued.
            ///
            /// [overflow]: crate::cluster::Network
            pub(crate) async fn admit<S>(
                silo: &'static S,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: crate::host::ReplySender<S>,
                until: Duration,
            ) -> bool
            where
                S: Silo,
                $($aside)*
            {
                let call = matches!(frame.header.kind, Kind::Call(_));
                let value = (Receive { from, frame }, receipt);
                let queued = match silo.network() {
                    Some(network) => network.ingress.try_deliver(silo, (), value, |key, (msg, receipt)| {
                        Envelope::new(key, msg.into(), Sink::awaiting(receipt), None)
                    }),
                    None => return false,
                };
                match queued {
                    Ok(()) => true,
                    Err(_) if call => false,
                    Err((msg, receipt)) => {
                        let room = silo.network().map(|network| reserve(silo, &network.overflow, Some(until)));
                        let Some(room) = room else {
                            return false;
                        };
                        let Some(permit) = room.await else {
                            return false;
                        };
                        let envelope = Envelope::new((), msg.into(), Sink::awaiting(receipt), Some(until));
                        ChannelsOf::<S>::send(permit, envelope);
                        true
                    }
                }
            }

            /// The mailbox of the activation of `key`, as its activator
            /// answers before `until`, asked as [`Resolve`] says with
            /// `fresh` and `crosses`, with `until` when `foreign`, and as
            /// `need` says.
            pub(crate) async fn resolve<J, S, R>(
                silo: &'static S,
                activator: crate::host::Mailbox<crate::ActivatorApi<J, S, R>, S>,
                key: J::Key,
                until: Duration,
                (fresh, crosses, foreign): (bool, bool, bool),
                need: Need,
            ) -> Option<Resolved<J, S, R>>
            where
                J: GrainInterface<Key: Hash>,
                S: Silo,
                R: 'static,
                $($deliver)*
            {
                let foreign = foreign.then_some(until);
                let expendable = need == Need::Expendable;
                let (reply, mut resolution) = ChannelsOf::<S>::channel(Capacity::ONE);
                let asked = offer(silo, activator, until, (key, reply), |(key, reply)| {
                    Envelope::internal((), Resolve { key, reply, fresh, crosses, foreign, expendable }.into())
                });
                asked.await.ok()?;
                let wait = until.saturating_sub(silo.binding().now());
                recv_within(silo, &mut resolution, wait).await
            }

            /// Wait, on a silo that drains, until some silo hosts the grain
            /// `key`, for the response timeout. An activation of it still
            /// retiring here is waited for first. Without a network it is
            /// [nowhere](Whereabouts::Nowhere) at once.
            pub(crate) async fn await_host<J, S>(silo: &'static S, key: J::Key) -> Whereabouts
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($routed)*
            {
                if silo.network().is_none() {
                    return Whereabouts::Nowhere;
                }
                let Some(activator) = Route::<J>::host(silo).activator().cloned() else {
                    return Whereabouts::Somewhere;
                };
                let mut nowhere_until = None;
                loop {
                    let asked = until(silo, None);
                    let asking = resolve::<J, S, Mail<J, S>>(silo, activator.clone(), key.clone(), asked, (false, false, false), Need::Expendable);
                    match asking.await {
                        Some(Resolved::Nowhere) => {}
                        Some(Resolved::Local(..) | Resolved::Remote(_)) => return Whereabouts::Somewhere,
                        None | Some(Resolved::Draining | Resolved::Fenced(_)) => return Whereabouts::Doubtful,
                    }
                    let until = *nowhere_until.get_or_insert_with(|| until(silo, None));
                    if silo.binding().now() >= until {
                        return Whereabouts::Nowhere;
                    }
                    wait_out(silo, Duration::ZERO, until).await;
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

                /// The value handed back.
                pub(crate) fn into_value(self) -> T {
                    match self {
                        Self::Refused(value) | Self::Full(value) | Self::Ended(value) | Self::Remote(_, _, value) | Self::Fenced(_, _, value) => {
                            value
                        }
                    }
                }
            }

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
            /// the mailbox it was told of closed meanwhile. Once told that no silo hosts the grain because of a
            /// drain, it notes so in `kept`, and from then on, or when
            /// `kept` says so already, a grain no silo hosts is waited
            /// for in the same way, even after the drain. `kept` also takes
            /// note of what kept the value back last, which names its loss.
            /// Unless `fresh`,
            /// it trusts where the activator remembers the grain to live.
            /// Only a value that `crosses` to
            /// another silo once wrapped is taken in for an activation
            /// retiring from a draining silo, to be handed on to the
            /// grain's next silo; any other waits for that activation to
            /// end, and comes back with where the grain lives next. One that is
            /// `foreign`, sent here by a peer for a stateless grain, comes back
            /// with another silo that hosts the grain once this silo drains,
            /// when the directory names one. One that is not
            /// [needed](Need::Expendable) waits for no host once the directory
            /// answered that none can be.
            #[expect(
                clippy::too_many_arguments,
                reason = "every argument is part of the delivery and none belongs with another"
            )]
            pub(crate) async fn deliver_to<J, S, R, T>(
                silo: &'static S,
                host: Reach<J, S, R>,
                key: J::Key,
                value: T,
                deadline: Option<Duration>,
                fresh: bool,
                crosses: bool,
                foreign: bool,
                (patience, need): (Patience, Need),
                kept: &mut HeldBack,
                wrap: impl FnOnce(J::Key, T) -> Envelope<J, S, R>,
            ) -> Result<(), Refusal<J, S, T>>
            where
                J: GrainInterface<Key: Hash>,
                S: Silo,
                R: From<J::Request> + 'static,
                $($deliver)*
            {
                let until = until(silo, deadline);
                let hasty = patience == Patience::Hasty;
                let (target, idle) = {
                    let Some(host) = host(silo) else {
                        kept.clear();
                        return Err(Refusal::Refused(value));
                    };
                    let target = match host.target(silo, &key) {
                        Target::Refused => None,
                        Target::Grain(mailbox) => Some(Either::Left(mailbox.clone())),
                        Target::Activator(activator) => Some(Either::Right(activator.clone())),
                    };
                    (target, host.idle())
                };
                let Some(target) = target else {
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
                        if !hasty && let Some(permit) = reserve(silo, &mailbox, Some(until)).await {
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
                let mut fresh = fresh;
                let mut attempts = silo.config().resolve_attempts.get();
                loop {
                    let resolved = resolve::<J, S, R>(silo, activator.clone(), key.clone(), until, (fresh, crosses, foreign), need).await;
                    kept.resolved(resolved.as_ref());
                    let (mailbox, prepared) = match resolved {
                        None if !kept.drained() && patience != Patience::Wait => return Err(Refusal::Refused(value)),
                        None if !kept.drained() => return Err(Refusal::kept(*kept, key, value)),
                        Some(Resolved::Nowhere) if need == Need::Expendable => {
                            return Err(Refusal::Refused(value));
                        }
                        None | Some(Resolved::Draining | Resolved::Nowhere) => {
                            if patience != Patience::Wait {
                                return Err(Refusal::Fenced(Duration::ZERO, key, value));
                            }
                            if !wait_out(silo, Duration::ZERO, until).await {
                                return Err(Refusal::kept(*kept, key, value));
                            }
                            fresh = true;
                            continue;
                        }
                        Some(Resolved::Remote(peer)) => return Err(Refusal::Remote(peer, key, value)),
                        Some(Resolved::Fenced(lapse_in)) if patience != Patience::Wait => {
                            return Err(Refusal::Fenced(lapse_in.max(Duration::from_nanos(1)), key, value));
                        }
                        Some(Resolved::Fenced(lapse_in)) => {
                            if !wait_out(silo, lapse_in, until).await {
                                return Err(Refusal::Fenced(lapse_in.max(Duration::from_nanos(1)), key, value));
                            }
                            fresh = true;
                            continue;
                        }
                        Some(Resolved::Local(mailbox, prepared)) => (mailbox, prepared),
                    };
                    if let Some(permit) = ChannelsOf::<S>::try_reserve(&mailbox) {
                        ChannelsOf::<S>::send(permit, wrap(key, value));
                        return Ok(());
                    }
                    if !hasty && let Some(permit) = reserve(silo, &mailbox, Some(until)).await {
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
                    let lived = now.saturating_sub(prepared);
                    if idle.is_none_or(|idle| lived < idle) {
                        attempts -= 1;
                    }
                    if attempts == 0 {
                        return Err(Refusal::Ended(value));
                    }
                }
            }

            /// Queue `value`, wrapped into an envelope, for the grain `key`,
            /// waiting while its mailbox is full until the response timeout
            /// or `deadline`. Hands `value` back when the silo cannot take
            /// it: no grain serves the key, its placement forbids it here,
            /// no activation could be started for it, its mailbox stayed
            /// full, or it lives on another silo.
            pub(crate) async fn deliver<J, S, T>(
                silo: &'static S,
                key: J::Key,
                value: T,
                deadline: Option<Duration>,
                wrap: impl FnOnce(J::Key, T) -> Envelope<J, S>,
            ) -> Result<(), T>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($routed)*
            {
                #[cfg(feature = "tracing")]
                let to = key.clone();
                let delivered = deliver_to(
                    silo,
                    routed::<J, S>,
                    key,
                    value,
                    deadline,
                    false,
                    false,
                    false,
                    (Patience::Wait, Need::Needed),
                    &mut HeldBack::default(),
                    move |key, value| wrap(key, value).into_mailbox(),
                )
                .await;
                #[cfg(feature = "tracing")]
                if delivered.is_err() {
                    crate::trace::undelivered::<J>(&to, None);
                }
                delivered.map_err(Refusal::into_value)
            }

            /// [`deliver`], for a request already in what the mailboxes of
            /// grains of `J` carry on this silo, such as a message of one of
            /// the other interfaces the grain implements.
            pub(crate) async fn deliver_mail<J, S>(
                silo: &'static S,
                key: J::Key,
                request: Mail<J, S>,
                deadline: Option<Duration>,
            ) -> Result<(), Mail<J, S>>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($routed)*
            {
                #[cfg(feature = "tracing")]
                let to = key.clone();
                let delivered = deliver_to(
                    silo,
                    routed::<J, S>,
                    key,
                    request,
                    deadline,
                    false,
                    false,
                    false,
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

            /// Send `request`, in what grains of `J` take on any silo, such
            /// as a timer's, one way to the grain `key`, its outcome going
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
                silo: &'static S,
                key: J::Key,
                request: Implemented<J, S>,
                sink: Sink<S>,
                (until, deadline, fresh): (Duration, Option<Duration>, bool),
            ) -> bool
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J, Implements: EncodeMail<CodecOf<S>>>,
                CodecOf<S>: Encode<J::Key>,
                $($routed)*
            {
                #[cfg(feature = "tracing")]
                let to = key.clone();
                let crosses = silo.network().is_some_and(|network| {
                    <S as Route<J>>::Implements::encode_mail(&network.codec, &request, &mut []).is_some()
                });
                let need = Need::of(&sink);
                let delivered = deliver_to::<J, S, _, _>(
                    silo,
                    routed::<J, S>,
                    key,
                    (request, sink),
                    Some(until),
                    fresh,
                    crosses,
                    false,
                    (Patience::Hasty, need),
                    &mut HeldBack::default(),
                    |key, (request, sink)| Envelope::new(key, S::mail(request), sink, deadline).caused(None),
                )
                .await;
                let (sent, sink) = match delivered {
                    Ok(()) => return true,
                    Err(Refusal::Refused((_, sink)) | Refusal::Full((_, sink)) | Refusal::Ended((_, sink)) | Refusal::Fenced(_, _, (_, sink))) => (false, sink),
                    Err(Refusal::Remote(_, at, (request, sink))) => {
                        let frame = crossing::<J, S>(silo, &at, &request, &sink, deadline);
                        (frame.is_some_and(|frame| crate::cluster::route(silo, frame)), sink)
                    }
                };
                sink.release();
                #[cfg(feature = "tracing")]
                if !sent {
                    crate::trace::undelivered::<J>(&to, None);
                }
                sent
            }

            /// The one-way frame carrying `request` to the grain `key`, its
            /// outcome going where `sink` says, with what is left until
            /// `deadline`; `None` when one of them cannot be encoded.
            fn crossing<J, S>(
                silo: &'static S,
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
                let continuation = sink.continuation()?;
                let key = encode(&network.codec, key, network.frame(silo))?;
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
                        trace: crate::cluster::sender(silo),
                    },
                    key,
                    payload,
                    continuation: Some(continuation),
                    peer: None,
                    id: None,
                })
            }

            /// Hand what an activation of the grain `key` never ran, as it
            /// was fenced or its store refused a turn, or what queued while
            /// one retired, back to the silo's delivery path, all at once,
            /// so that one that cannot go yet holds none of the others back: each
            /// goes to the grain's next activation once its activator knows
            /// where that is, or is given up once its own deadline, the
            /// response timeout from now, `cutoff`, or the time to [give
            /// up](super::gives_up) a call of another silo passed first: as
            /// [fenced](Loss::Fenced), [drained](Loss::Drained) or
            /// [refused](Loss::Refused), whichever kept it back
            /// last; or as [lost](Loss::Lost) when its link
            /// never told whether it took it, as it may have run then.
            /// Tells when the last of those given up was, if any was, but for
            /// the [expendable](Sink::expendable) ones, which are no loss.
            pub(crate) async fn hand_back<J, S>(
                silo: &'static S,
                key: J::Key,
                leftovers: alloc::vec::Vec<Envelope<J, S, Mail<J, S>>>,
                cutoff: Option<Duration>,
            ) -> Option<Duration>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($routed)*
                $($remote)*
            {
                let handing = leftovers.into_iter().map(|envelope| {
                    let until = until(silo, envelope.deadline());
                    let gives_up = given_up_by(silo, &envelope.sink);
                    let until = cutoff.into_iter().chain(gives_up).fold(until, Duration::min);
                    hand_on::<J, S>(silo, key.clone(), envelope, until)
                });
                futures_util::future::join_all(handing).await.into_iter().max().flatten()
            }

            /// When this silo [gives up](super::gives_up) the call of another
            /// silo that `sink` answers, if it is one.
            fn given_up_by<S: Silo>(silo: &'static S, sink: &Sink<S>) -> Option<Duration> {
                let (origin, _) = sink.caller()?;
                super::gives_up(silo, &origin, sink.ends()?, false)
            }

            /// Hand `envelope` on to the grain `key`, asking its activator
            /// again whenever it does not know where the grain lives yet,
            /// or the silo it names did not take it, until `until`, then
            /// give it up as [`hand_back`] says. A silo without a network
            /// that answers for no activation, as while it drains, gives it
            /// up at once: the grain can live nowhere else. An
            /// [expendable](Sink::expendable) one is given up as soon as the
            /// directory answered that no silo can host the grain. Tells when
            /// it was given up, if it was and is not expendable.
            async fn hand_on<J, S>(
                silo: &'static S,
                key: J::Key,
                envelope: Envelope<J, S, Mail<J, S>>,
                until: Duration,
            ) -> Option<Duration>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($routed)*
                $($remote)*
            {
                let handover = Route::<J>::host(silo).handover();
                let need = Need::of(&envelope.sink);
                let lost = || (need == Need::Needed).then(|| silo.binding().now());
                let mut envelope = envelope;
                let mut kept = HeldBack::default();
                loop {
                    kept = kept.afresh();
                    let delivered = deliver_to::<J, S, _, _>(
                        silo,
                        routed::<J, S>,
                        key.clone(),
                        envelope,
                        Some(until),
                        true,
                        true,
                        false,
                        (Patience::Wait, need),
                        &mut kept,
                        |_, envelope| envelope,
                    )
                    .await;
                    let settled = silo.network().is_none() || (kept.drained() && need == Need::Expendable);
                    let nowhere = settled && matches!(delivered, Err(Refusal::Refused(_)));
                    let loss;
                    (envelope, loss) = match (delivered, handover) {
                        (Ok(()), _) => return None,
                        (Err(Refusal::Remote(peer, at, envelope)), Some(handover)) => {
                            match cross::<J, S>(silo, peer.clone(), &at, envelope, handover).await {
                                Crossed::Sent => return None,
                                Crossed::Unconfirmed(envelope) => {
                                    evict::<J, S>(silo, at, peer, None).await;
                                    give_up::<J, S>(silo, envelope, None, Loss::Lost);
                                    return lost();
                                }
                                Crossed::Unfit(envelope) => (envelope, Loss::Refused),
                                Crossed::Refused(envelope) => {
                                    evict::<J, S>(silo, at, peer, None).await;
                                    (envelope, Loss::Refused)
                                }
                            }
                        }
                        (Err(Refusal::Fenced(lapse_in, _, envelope)), _) => {
                            (envelope, Loss::held_back(lapse_in))
                        }
                        (Err(refusal), _) => (refusal.into_value(), kept.loss(Loss::Refused)),
                    };
                    if nowhere || !wait_out(silo, Duration::ZERO, until).await {
                        give_up_queued::<J, S>(silo, &key, envelope, loss);
                        return lost();
                    }
                }
            }

            /// [`give_up`] on `envelope`, queued for the grain `key`, naming
            /// its message if it can cross to another silo.
            pub(crate) fn give_up_queued<J, S>(
                silo: &'static S,
                key: &J::Key,
                mut envelope: Envelope<J, S, Mail<J, S>>,
                loss: Loss,
            ) where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
            {
                let message = match Route::<J>::host(silo).handover() {
                    Some(handover) => {
                        let (mail, crossing) = handover(silo, key, envelope.request);
                        envelope.request = mail;
                        crossing.map(|(message, _, _)| message)
                    }
                    None => None,
                };
                give_up::<J, S>(silo, envelope, message, loss);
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

            /// Send `envelope`, a request for the grain `key` that an
            /// activation handed back, to `peer`, which holds the grain now,
            /// encoded by `handover`. Its outcome goes where it would have
            /// gone here: straight back to the silo that sent it, when that
            /// is another one. Hands `envelope` back when it did not cross.
            async fn cross<J, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                key: &J::Key,
                mut envelope: Envelope<J, S, Mail<J, S>>,
                handover: crate::cluster::Handover<J, S, Mail<J, S>>,
            ) -> Crossed<Envelope<J, S, Mail<J, S>>>
            where
                J: GrainInterface,
                S: Route<J>,
                $($remote)*
            {
                let (mail, crossing) = handover(silo, key, envelope.request);
                envelope.request = mail;
                let Some((message, key, payload)) = crossing else {
                    return Crossed::Unfit(envelope);
                };
                let deadline = envelope.deadline();
                let sink = core::mem::replace(&mut envelope.sink, Sink::ignore());
                let to = (Fingerprint::interface::<J>(), J::VERSION, message);
                let (refused, sink) = match sink.caller() {
                    Some((origin, id)) => {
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
                                trace: crate::cluster::sender(silo),
                            },
                            key,
                            payload,
                            continuation: None,
                            peer: Some(origin),
                            id: None,
                        };
                        let until = until(silo, deadline.into_iter().chain(gives_up).min());
                        let confirmed_by = super::confirmed_by(now, gives_up, sink.ends());
                        match hand(silo, peer, frame, until, confirmed_by, &mut None).await {
                            Handed::Taken => {
                                sink.release();
                                return Crossed::Sent;
                            }
                            Handed::Refused => (Some(true), sink),
                            Handed::Busy => (Some(false), sink),
                            Handed::Unconfirmed => (None, sink),
                        }
                    }
                    None => {
                        let last = sink.ends().unwrap_or_else(|| until(silo, None));
                        let mut terms = Terms { deadline, ends: sink.ends(), decode: None, queues: false, last, place: None };
                        match alloc::boxed::Box::pin(transmit_encoded::<S>(silo, peer, to, key, payload, sink, &mut terms, None)).await {
                            Offered::Sent => return Crossed::Sent,
                            Offered::Look((), sink, _) | Offered::Retry((), sink) => (Some(true), sink),
                            Offered::Failed((), sink, _) => (Some(false), sink),
                            Offered::Unconfirmed((), sink) => (None, sink),
                        }
                    }
                };
                envelope.sink = sink;
                match refused {
                    Some(true) => Crossed::Refused(envelope),
                    Some(false) => Crossed::Unfit(envelope),
                    None => Crossed::Unconfirmed(envelope),
                }
            }

            /// Give up on `envelope`, sent a message `message` when known,
            /// for `loss`, which tells its caller, or the grain its outcome
            /// goes to, whether it may have run; the silo
            /// [hears](Silo::undelivered) of a one-way message, as a frame
            /// from itself.
            pub(crate) fn give_up<J, S>(silo: &'static S, envelope: Envelope<J, S, Mail<J, S>>, message: Option<Fingerprint>, loss: Loss)
            where
                J: GrainInterface,
                S: Route<J>,
            {
                let interface = Fingerprint::interface::<J>();
                let to = (interface, J::VERSION, message.unwrap_or(interface));
                if envelope.sink.ignored() {
                    super::report(silo, to, loss, Some((J::NAME, &envelope.key)));
                } else {
                    #[cfg(feature = "tracing")]
                    crate::trace::undelivered::<J>(&envelope.key, None);
                }
                envelope.sink.fail(loss.into());
            }

            /// Queue `value`, wrapped into an envelope, for the pinned grain
            /// `key` that `host` serves, waiting while its mailbox is full
            /// until the response timeout or `deadline`.
            pub(crate) async fn to_pinned<J, S, R, T>(
                silo: &'static S,
                host: Reach<J, S, R>,
                key: J::Key,
                value: T,
                deadline: Option<Duration>,
                wrap: impl FnOnce(J::Key, T) -> Envelope<J, S>,
            ) -> Result<(), T>
            where
                J: GrainInterface<Key: Hash>,
                S: Silo,
                R: From<J::Request> + 'static,
                T: 'static,
                $($pinned)*
            {
                let mailbox = {
                    let Some(host) = host(silo) else {
                        return Err(value);
                    };
                    match host.target(silo, &key) {
                        Target::Grain(mailbox) => Some(mailbox.clone()),
                        Target::Refused | Target::Activator(_) => None,
                    }
                };
                let Some(mailbox) = mailbox else {
                    return Err(value);
                };
                offer(silo, mailbox, until(silo, deadline), (key, value), |(key, value)| {
                    wrap(key, value).into_mailbox()
                })
                .await
                .map_err(|(_, value)| value)
            }

            /// Take a place for an outcome among those on their way to `peer`,
            /// until `until`. `None` when no place came in time.
            async fn board<S>(silo: &'static S, peer: PeerOf<S>, until: Duration) -> Option<Place<S>>
            where
                S: Silo,
                $($remote)*
            {
                let (grant, granted) = ChannelsOf::<S>::channel(Capacity::ONE);
                let berth = Some(Berth { peer: peer.clone(), outcome: true });
                let place = Place { silo, berth, grant: Some(granted), turns: false, returned: false };
                to_pinned(
                    silo,
                    calls::<S>,
                    (),
                    Board::<S> { peer, load: Load::Outcome, grant },
                    Some(until),
                    |key, msg| Envelope::internal(key, msg.into()),
                )
                .await
                .ok()?;
                seat(silo, place, until).await
            }

            /// Turn the place of a request to `peer` into one of the outcome
            /// that its answer brought, so that the next request may leave
            /// while the silo takes the outcome in, and hand it back; or, for
            /// a request that was `offered` on a turn, and so has no place,
            /// take a new one. A drain
            /// sees one of the two all the while. It waits without limit, for
            /// the calls grain alone, unless as many outcomes are on their way
            /// as the binding has room for: then for one of them to land.
            pub(crate) async fn turn<S>(silo: &'static S, peer: PeerOf<S>, offered: bool) -> Place<S>
            where
                S: Silo,
                $($remote)*
            {
                let (grant, granted) = ChannelsOf::<S>::channel(Capacity::ONE);
                let berth = Some(Berth { peer: peer.clone(), outcome: offered });
                let mut place = Place { silo, berth, grant: Some(granted), turns: !offered, returned: false };
                let mailbox = calls::<S>(silo).and_then(|host| match host.target(silo, &()) {
                    Target::Grain(mailbox) => Some(mailbox.clone()),
                    Target::Refused | Target::Activator(_) => None,
                });
                let Some(mailbox) = mailbox else {
                    return place;
                };
                let load = if offered { Load::Outcome } else { Load::Brought };
                let _calls_gone = offer_for(silo, mailbox, None, Board::<S> { peer, load, grant }, |msg| {
                    Envelope::internal((), msg.into())
                })
                .await;
                let Some(grant) = place.grant.as_mut() else {
                    return place;
                };
                if ChannelsOf::<S>::recv(grant).await.is_some() {
                    place.grant = None;
                    place.berth = place.berth.take().map(|berth| Berth { outcome: true, ..berth });
                }
                place
            }

            /// Wait until `place` is granted, or until `until`. `None` when
            /// no grant came in time, or the grant closed unheard.
            async fn seat<S>(silo: &'static S, mut place: Place<S>, until: Duration) -> Option<Place<S>>
            where
                S: Silo,
                $($remote)*
            {
                let wait = until.saturating_sub(silo.binding().now());
                let timeout = silo.binding().sleep(wait);
                let grant = place.grant.as_mut()?;
                match select(ChannelsOf::<S>::recv(grant), pin!(timeout)).await {
                    Either::Left((Some(Ok(_)), _)) => {}
                    Either::Left((Some(Err(_)) | None, _)) | Either::Right(((), _)) => return None,
                }
                place.grant = None;
                Some(place)
            }

            /// Hand `frame` to the link to `peer` and wait until it took or
            /// refused it, or until `until`: first, for a one-way message or an
            /// outcome without a `turn`, until it has a place among those on
            /// their way to `peer`, then until the link has room for it; then
            /// for the link's answer, until `ends`, when the caller who awaits
            /// the frame's outcome stops waiting, or without one until a
            /// response timeout from now. The link may still take the frame
            /// after that. What is offered comes with its `turn`, which is
            /// left there when it did not leave: whoever has it then settles
            /// it. A one-way message without an id gets one, and keeps the
            /// instant at which it is given up while it waits for its grain.
            pub(crate) async fn hand<S>(
                silo: &'static S,
                peer: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                until: Duration,
                ends: Option<Duration>,
                turn: &mut Option<Turn<S>>,
            ) -> Handed
            where
                S: Silo,
                $($remote)*
            {
                let stamped = silo.binding().now();
                let ends = ends.unwrap_or_else(|| stamped.saturating_add(silo.config().response_timeout));
                let place = if turn.is_some() || !boards(silo, frame.header.kind) {
                    None
                } else if is_outcome(frame.header.kind) {
                    let Some(place) = board(silo, peer.clone(), until).await else {
                        return Handed::Busy;
                    };
                    Some(place)
                } else {
                    let to = Callee { interface: frame.header.interface, key: frame.key };
                    let sort = Sort::OneWay { peer: peer.clone() };
                    let order = frame.id.map(|sent| sent.id);
                    let gives_up = match (frame.id, frame.header.ttl) {
                        (None, _) => self::until(silo, Some(until)),
                        (Some(sent), None) => sent.until,
                        (Some(_), Some(ttl)) => self::until(silo, Some(stamped.saturating_add(ttl))),
                    };
                    let Some(leaving) = expect(silo, to, sort, Some(until), (false, order)).await else {
                        return Handed::Busy;
                    };
                    frame.key = leaving.to.key;
                    frame.id = Some(OneWayId { id: leaving.id, until: gives_up });
                    leaving.place
                };
                depart(silo, peer, frame, stamped, until, ends, (place, turn)).await
            }

            /// [`hand`], for a frame that holds a place, if it boards, and whose
            /// header says what was left of its times at `stamped`.
            async fn depart<S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                stamped: Duration,
                until: Duration,
                ends: Duration,
                (place, turn): (Option<Place<S>>, &mut Option<Turn<S>>),
            ) -> Handed
            where
                S: Silo,
                $($remote)*
            {
                let (sender, answer) = ChannelsOf::<S>::channel(Capacity::ONE);
                let given = turn.take();
                let lent = given.as_ref().and_then(|turn| Some((turn.call.clone()?, turn.ends)));
                let handed = to_pinned(
                    silo,
                    links::<S>,
                    peer.clone(),
                    (frame, (place, given)),
                    Some(until),
                    move |key, (mut frame, (place, turn))| {
                        let waited = silo.binding().now().saturating_sub(stamped);
                        let left = |time: Duration| time.saturating_sub(waited);
                        frame.header.ttl = frame.header.ttl.map(left);
                        frame.header.waits = frame.header.waits.map(left);
                        frame.header.leave = frame.header.leave.map(left);
                        let sink = match (place.and_then(Place::hand), turn) {
                            (Some(berth), _) => Sink::boarded(sender, silo, berth),
                            (None, Some(turn)) => Sink::offered(sender, turn),
                            (None, None) => Sink::awaiting(sender),
                        };
                        Envelope::new(key, Transmit(frame).into(), sink, None)
                    },
                )
                .await;
                if let Err((_, (_, given))) = handed {
                    *turn = given;
                    return Handed::Refused;
                }
                let wait = ends.saturating_sub(silo.binding().now());
                let lent = lent.map(|(call, ends)| Turn::of(silo, call, ends));
                let mut lent = Lent { answer, turn: lent };
                let answer = recv_within(silo, &mut lent.answer, wait).await;
                let handed = match answer.or_else(|| lent.close()) {
                    Some(answer) if $crate::delivery::refused(&answer) => {
                        *turn = lent.turn.take();
                        return Handed::Refused;
                    }
                    Some(answer) if $crate::delivery::took(&answer) => Handed::Taken,
                    Some(_) => Handed::Unconfirmed,
                    None => {
                        // The calls grain hears it before the sender does, so
                        // that what is reported as lost is not sent again.
                        if let Some(call) = lent.turn.as_ref().and_then(|turn| turn.call.clone()) {
                            let gone = Abandoned::<S> { call };
                            let _calls_gone = to_pinned(silo, calls::<S>, (), gone, None, |key, msg| {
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

            /// How a message travels: until when it is worth delivering,
            /// when its caller stops waiting, if one awaits its outcome, and
            /// how its reply is read back from another silo.
            struct Terms<S: Silo> {
                deadline: Option<Duration>,
                ends: Option<Duration>,
                decode: Option<Decoder<S>>,
                /// Whether it waits for a turn while its grain has a queue.
                queues: bool,
                /// When its sender stops waiting for a turn, a place and the
                /// link, all together: when its caller does, or a response
                /// timeout after it was sent.
                last: Duration,
                /// The place of a one-way message in the order of all that
                /// leave the silo, once it asked to.
                place: Option<u64>,
            }

            impl<S: Silo> Terms<S> {
                /// Those of a message whose outcome its caller awaits until
                /// `ends`, read by `decode`.
                const fn awaited(deadline: Option<Duration>, ends: Duration, decode: Decoder<S>, queues: bool) -> Self {
                    Self { deadline, ends: Some(ends), decode: Some(decode), queues, last: ends, place: None }
                }

                /// Those of a message sent now that no caller awaits.
                fn one_way(silo: &S, deadline: Option<Duration>) -> Self {
                    Self { deadline, ends: None, decode: None, queues: true, last: until(silo, None), place: None }
                }

                /// Until when the message may wait to leave.
                fn leaves_by(&self) -> Duration {
                    self.deadline.map_or(self.last, |deadline| deadline.min(self.last))
                }
            }

            /// What became of a message offered to another silo.
            enum Offered<M, S: Silo> {
                /// Its link took it.
                Sent,
                /// It waited for a turn of the queue of its grain, which may live
                /// elsewhere by now, and has it: it did not leave yet.
                Look(M, Sink<S>, Turn<S>),
                /// Its link refused it: the grain may live elsewhere now.
                Retry(M, Sink<S>),
                /// It cannot cross a link, or the peer stayed too busy for it
                /// until its deadline, as the loss tells.
                Failed(M, Sink<S>, Loss),
                /// Its link did not answer in time and may still deliver it: it
                /// is never sent again.
                Unconfirmed(M, Sink<S>),
            }

            /// Send `msg` to the grain `key` on `peer`. It waits for a `turn`,
            /// unless it has one, while its grain has a queue, and a one-way
            /// message for a place if it has no turn. A call registers where
            /// its reply goes before its frame leaves.
            async fn transmit<S, J, M>(
                silo: &'static S,
                peer: PeerOf<S>,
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
                $($remote)*
            {
                let encoded = silo.network().and_then(|network| {
                    <J::Placement as Sends<S, J, M>>::request(
                        &network.codec,
                        &key,
                        &msg,
                        network.frame(silo),
                    )
                });
                let Some((key, payload)) = encoded else {
                    return Offered::Failed(msg, sink, Loss::Undecodable);
                };
                let to = (Fingerprint::interface::<J>(), J::VERSION, Fingerprint::message::<M>());
                match transmit_encoded::<S>(silo, peer, to, key, payload, sink, terms, turn).await {
                    Offered::Sent => Offered::Sent,
                    Offered::Look((), sink, turn) => Offered::Look(msg, sink, turn),
                    Offered::Retry((), sink) => Offered::Retry(msg, sink),
                    Offered::Failed((), sink, loss) => Offered::Failed(msg, sink, loss),
                    Offered::Unconfirmed((), sink) => Offered::Unconfirmed(msg, sink),
                }
            }

            /// Send a message, already encoded with its key, to a grain on
            /// `peer`: `to` holds the fingerprint and version of its
            /// interface and the fingerprint of the message.
            #[expect(
                clippy::too_many_arguments,
                reason = "every argument is part of the message and none belongs with another"
            )]
            async fn transmit_encoded<S>(
                silo: &'static S,
                peer: PeerOf<S>,
                (interface, version, message): (Fingerprint, u16, Fingerprint),
                key: BufferOf<S>,
                payload: BufferOf<S>,
                sink: Sink<S>,
                terms: &mut Terms<S>,
                turn: Option<Turn<S>>,
            ) -> Offered<(), S>
            where
                S: Silo,
                $($remote)*
            {
                let continuation = match (sink.continues(), sink.continuation()) {
                    (false, _) => None,
                    (true, Some(continuation)) => Some(continuation),
                    (true, None) => return Offered::Failed((), sink, Loss::Undecodable),
                };
                if silo.network().is_none() {
                    return Offered::Failed((), sink, Loss::Refused);
                }
                let mut key = key;
                let mut turn = turn;
                let mut sink = sink;
                let mut place = None;
                let (sort, stuck) = match (sink.awaited(), terms.decode.or_else(|| sink.decoder())) {
                    (None, _) => (Sort::OneWay { peer: peer.clone() }, Loss::Unreachable),
                    (Some(_), None) => return Offered::Failed((), sink, Loss::Refused),
                    (Some(reply), Some(decode)) => (Sort::Call { reply, decode }, Loss::Refused),
                };
                let one_way = matches!(sort, Sort::OneWay { .. });
                let id = match turn.as_ref().and_then(Turn::id) {
                    Some(id) => id,
                    None => {
                        let to = Callee { interface, key };
                        let order = if one_way { terms.place } else { sink.place() };
                        let asked = expect(silo, to, sort, Some(terms.leaves_by()), (terms.queues, order)).await;
                        let Some(leaving) = asked else {
                            return Offered::Failed((), sink, stuck);
                        };
                        if one_way {
                            terms.place = Some(leaving.order);
                        } else {
                            sink.keep_place(leaving.order);
                        }
                        (turn, place) = (leaving.turn, leaving.place);
                        if leaving.waited && let Some(turn) = turn {
                            return Offered::Look((), sink, turn);
                        }
                        key = leaving.to.key;
                        leaving.id
                    }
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
                        trace: crate::cluster::sender(silo),
                    },
                    key,
                    payload,
                    continuation,
                    peer: None,
                    id: one_way.then(|| OneWayId { id, until: terms.leaves_by() }),
                };
                let leaves_by = terms.leaves_by();
                let until = turn.as_ref().map_or(leaves_by, |turn| turn.ends.min(leaves_by));
                let handed = depart(silo, peer, frame, now, until, terms.last, (place, &mut turn)).await;
                // What did not leave keeps its place in the order, not its turn.
                drop(turn);
                if handed == Handed::Taken {
                    sink.release();
                    return Offered::Sent;
                }
                if let Kind::Call(id) = kind {
                    forget(silo, id).await;
                }
                match handed {
                    Handed::Refused => Offered::Retry((), sink),
                    Handed::Unconfirmed => Offered::Unconfirmed((), sink),
                    Handed::Taken | Handed::Busy => Offered::Failed((), sink, Loss::Unreachable),
                }
            }

            /// Ask that a call or a one-way message may leave for the grain
            /// `to`, a call once the silo awaits its reply, and return how:
            /// while that grain has a queue and it `queues`, once it has a
            /// turn, in the `order` it got when it asked before, if it did,
            /// and a one-way message without a turn once it has a place.
            /// `None` when the silo awaits as many replies as it may, or
            /// neither came until `deadline`.
            async fn expect<S>(
                silo: &'static S,
                to: Callee<BufferOf<S>>,
                sort: Sort<S>,
                deadline: Option<Duration>,
                (queues, order): (bool, Option<u64>),
            ) -> Option<Leaving<S>>
            where
                S: Silo,
                $($remote)*
            {
                let (grant, granted) = ChannelsOf::<S>::channel(Capacity::from_const(2));
                let peer = match &sort {
                    Sort::Call { .. } => None,
                    Sort::OneWay { peer } => Some(peer.clone()),
                };
                let mut asking = Asking { silo, peer, granted };
                let until = until(silo, deadline);
                let expect = Expect::<S> { to, queues, place: order, sort, until, grant };
                to_pinned(silo, calls::<S>, (), expect, None, |key, msg| {
                    Envelope::internal(key, msg.into())
                })
                .await
                .ok()?;
                let mut answer = ChannelsOf::<S>::recv(&mut asking.granted).await?.ok()?;
                if answer.0.is::<Waits>() {
                    let wait = until.saturating_sub(silo.binding().now());
                    answer = recv_within(silo, &mut asking.granted, wait).await?.ok()?;
                }
                asking.leaving(answer)
            }

            /// Give back the `turn` of what does not leave on it, and expect the
            /// reply of a call no more, as it comes another way or never.
            async fn step_aside<S>(silo: &'static S, turn: Turn<S>)
            where
                S: Silo,
                $($remote)*
            {
                let id = turn.awaited();
                drop(turn);
                if let Some(id) = id {
                    forget(silo, id).await;
                }
            }

            /// Expect the reply of the call `id` no more: it did not leave.
            async fn forget<S>(silo: &'static S, id: u64)
            where
                S: Silo,
                $($remote)*
            {
                let _calls_gone = to_pinned(silo, calls::<S>, (), Forget { id }, None, |key, msg| {
                    Envelope::internal(key, msg.into())
                })
                .await;
            }

            /// Tell the activator of `J` that `peer` refused a message to
            /// `key`, or never confirmed taking it, waiting for room until
            /// `ends`, when the caller of that message stops waiting, or
            /// for the response timeout.
            pub(crate) async fn evict<J, S>(silo: &'static S, key: J::Key, peer: PeerOf<S>, ends: Option<Duration>)
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($routed)*
            {
                let Some(activator) = Route::<J>::host(silo).activator().cloned() else {
                    return;
                };
                let until = until(silo, ends);
                let _activator_gone = offer(silo, activator, until, Evict::<J, S> { key, peer }, |msg| {
                    Envelope::internal((), msg.into())
                })
                .await;
            }

            /// [`deliver`], as a future whose `Send`-ness is declared rather
            /// than inferred, for callers that build it outside the async
            /// block awaiting it.
            pub(crate) fn forward<J, S, T>(
                silo: &'static S,
                key: J::Key,
                value: T,
                deadline: Option<Duration>,
                wrap: impl FnOnce(J::Key, T) -> Envelope<J, S> $($send)* + 'static,
            ) -> impl Future<Output = Result<(), T>> $($send)*
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                T: 'static $($send)*,
                $($routed)*
                $($forward)*
            {
                deliver(silo, key, value, deadline, wrap)
            }

            /// [`forward`], telling apart a value refused here from one
            /// for a grain another silo holds, and waiting for a host as
            /// `need` says.
            pub(crate) fn forward_to<J, S, T>(
                silo: &'static S,
                key: J::Key,
                value: T,
                need: Need,
                wrap: impl FnOnce(J::Key, T) -> Envelope<J, S> $($send)* + 'static,
            ) -> impl Future<Output = Result<(), Refusal<J, S, T>>> $($send)*
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                T: 'static $($send)*,
                $($routed)*
                $($forward)*
            {
                async move {
                    deliver_to(silo, routed::<J, S>, key, value, None, false, false, false, (Patience::Wait, need), &mut HeldBack::default(), move |key, value| {
                        wrap(key, value).into_mailbox()
                    })
                    .await
                }
            }


            /// Until when a message waits for room here, and how it takes a
            /// fence: with a `turn`, until that ends, handed back meanwhile so
            /// that others get the turn, and `leaves_by` without.
            fn on_turn<S: Silo>(turn: Option<&Turn<S>>, leaves_by: Duration) -> (Option<Duration>, Patience) {
                turn.map_or((Some(leaves_by), Patience::Wait), |turn| (Some(turn.ends), Patience::Refuse))
            }

            /// Send `msg` to the grain `key`, its outcome going to `sink`.
            /// Hands both back when it certainly went nowhere. A message
            /// whose link never confirmed taking it may have: a call then
            /// gets no reply, and only a one-way message is handed back. The
            /// loss tells why it is.
            async fn post<S, J, M>(
                silo: &'static S,
                key: J::Key,
                msg: M,
                sink: Sink<S>,
                mut terms: Terms<S>,
            ) -> Result<(), (M, Sink<S>, Loss)>
            where
                S: Route<J>,
                J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M>>,
                M: Message,
                $($routed)*
                $($remote)*
            {
                terms.deadline = deadline_of::<S, M>(silo, terms.deadline);
                #[cfg(feature = "tracing")]
                let to = key.clone();
                let until = terms.leaves_by();
                let mut key = key;
                let need = Need::of(&sink);
                let mut value = (msg, sink);
                let mut kept = HeldBack::default();
                let mut turn = None::<Turn<S>>;
                let loss = loop {
                    let (waits_until, patience) = on_turn(turn.as_ref(), until);
                    let delivered = deliver_to::<J, S, _, _>(
                        silo,
                        routed::<J, S>,
                        key,
                        value,
                        waits_until,
                        turn.is_some(),
                        true,
                        false,
                        (patience, need),
                        &mut kept,
                        |key, (msg, sink)| {
                            Envelope::message(key, msg, sink, terms.deadline).into_mailbox()
                        },
                    )
                    .await;
                    let (peer, at, (msg, sink)) = match delivered {
                        Err(Refusal::Remote(peer, at, value)) => (peer, at, value),
                        delivered => {
                            let held = turn.take();
                            let waits = held.is_some();
                            if let Some(turn) = held {
                                step_aside(silo, turn).await;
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
                                    value = refusal.into_value();
                                    break kept.loss(Loss::Refused);
                                }
                            }
                        }
                    };
                    match alloc::boxed::Box::pin(transmit::<S, J, M>(silo, peer.clone(), at.clone(), msg, sink, &mut terms, turn.take())).await {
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
                            evict::<J, S>(silo, at, peer, terms.ends).await;
                            if !sink.ignored() {
                                sink.fail(CallError::NoReply);
                                return Ok(());
                            }
                            value = (msg, sink);
                            break Loss::Lost;
                        }
                        Offered::Retry(msg, sink) => {
                            #[cfg(feature = "tracing")]
                            tracing::trace!(
                                target: crate::trace::CLUSTER,
                                grain = J::NAME,
                                key = ?at,
                                ?peer,
                                "peer refused the message"
                            );
                            evict::<J, S>(silo, at.clone(), peer, terms.ends).await;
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
                let (msg, sink) = value;
                Err((msg, sink, loss))
            }

            /// Have the persistent channel behind `channel` store `msg` for
            /// the grain `key`, and wait until it did. It answers by the time
            /// a request may wait for room.
            async fn keep<S, J, M>(
                silo: &'static S,
                channel: Option<Mailbox<ChannelApi<S>, S>>,
                deadline: Option<Duration>,
                key: J::Key,
                msg: M,
            ) -> Result<(), (M, Loss)>
            where
                S: Route<J>,
                J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M>>,
                M: Message,
                $($routed)*
                $($remote)*
                $($persistent)*
            {
                let deadline = deadline_of::<S, M>(silo, deadline);
                let Some((channel, message)) = channel.zip(crate::channel::unsettled::<S, J, M>(silo, deadline, &key, &msg)) else {
                    return Err((msg, Loss::Refused));
                };
                let until = until(silo, deadline);
                let asked = ask(silo, channel, until, |answer| Keep { message, until, answer });
                let Some(stored) = asked.await else {
                    return Err((msg, Loss::Refused));
                };
                told::<S, _>(stored).await.map_err(|loss| (msg, loss))
            }

            /// Queue for `channel` what `msg` makes of where to answer it, once
            /// there is room or until `until`: where the answers come, or
            /// `None` when it was not queued.
            pub(crate) async fn ask<S, T>(
                silo: &'static S,
                channel: Mailbox<ChannelApi<S>, S>,
                until: Duration,
                msg: impl FnOnce(ReplySender<S>) -> T,
            ) -> Option<ReplyReceiver<S>>
            where
                S: Silo,
                T: Into<<ChannelApi<S> as GrainInterface>::Request>,
                $($offer)*
                $($persistent)*
            {
                let (answer, answers) = ChannelsOf::<S>::channel(Capacity::ONE);
                let asked = offer(silo, channel, until, msg(answer), |msg| Envelope::internal((), msg.into()));
                asked.await.is_ok().then_some(answers)
            }

            /// What the persistent channel answers to who waits at `answer`,
            /// as its grain does by the time it was given.
            async fn told<S: Silo, T: 'static>(mut answer: ReplyReceiver<S>) -> Result<T, Loss> {
                let answer = ChannelsOf::<S>::recv(&mut answer).await.and_then(Result::ok);
                let answer = answer.and_then(|answer| downcast::<Result<T, Loss>>(answer).ok());
                answer.unwrap_or(Err(Loss::Lost))
            }

            /// Have the persistent channel of `J` delete the message it keeps
            /// for the grain `key` at `position`, if it has it.
            pub(crate) async fn delete_entry<S, J>(
                silo: &'static S,
                key: J::Key,
                position: u64,
            ) -> Result<bool, CallError>
            where
                S: Route<J>,
                J: GrainInterface<Key: Hash>,
                CodecOf<S>: Encode<J::Key>,
                $($routed)*
                $($remote)*
                $($persistent)*
            {
                let channel = Route::<J>::channel(silo).and_then(|it| it.mailbox());
                let key = silo.network().and_then(|network| {
                    encode::<BufferOf<S>, _, _>(&network.codec, &key, network.frame(silo))
                });
                let (Some(channel), Some(key)) = (channel, key) else {
                    return Err(CallError::Refused);
                };
                let line = Line { interface: Fingerprint::interface::<J>(), key: key.as_ref().to_vec() };
                drop(key);
                let until = until(silo, None);
                let asked = ask(silo, channel, until, |answer| Delete { line, position, until, answer });
                let Some(deleted) = asked.await else {
                    return Err(CallError::Refused);
                };
                told::<S, _>(deleted).await.map_err(CallError::from)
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
                $($routed)*
                $($remote)*
                $($persistent)*
            {
                let sent = match Route::<J>::channel(silo).map(|through| through.mailbox()) {
                    None => {
                        let terms = Terms::one_way(silo, deadline);
                        post(silo, key, msg, Sink::ignore(), terms).await.map_err(|(msg, _, loss)| (msg, loss))
                    }
                    // Boxed, as only such a send pays for its size.
                    Some(channel) => {
                        alloc::boxed::Box::pin(keep(silo, channel, deadline, key, msg)).await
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
                $($routed)*
                $($remote)*
            {
                let ends = until(silo, None);
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                let decode = crate::cluster::decoder::<S, J, M>();
                let expendable = crate::timers::is_due(Fingerprint::message::<M>());
                let sink = Sink::calling(sender, decode, ends, expendable);
                let terms = Terms::awaited(deadline, ends, decode, true);
                match post(silo, key, msg, sink, terms).await {
                    Ok(()) => Ok(Awaiting::called(silo, receiver, ends)),
                    Err((msg, _, loss)) => Err((msg, loss)),
                }
            }

            /// [`attempt`], without telling why `msg` went nowhere.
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
                $($routed)*
                $($remote)*
            {
                attempt::<S, J, M>(silo, deadline, key, msg).map_err(|(msg, loss)| Undelivered::new(msg, loss.into()))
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
                $($routed)*
                $($remote)*
            {
                post(silo, key, msg, Sink::then(silo, then), Terms::one_way(silo, deadline))
                    .await
                    .map_err(|(msg, sink, loss)| {
                        sink.release();
                        Undelivered::new(msg, loss.into())
                    })
            }

            /// Hand `attempt`, encoded, to `peer`, which held the grain
            /// `key`, also given `encoded`, when last heard of, and await for a
            /// response timeout how far the grain got. It is handed over once, and to no other silo:
            /// whoever keeps the messages tries again. As nothing sends it on
            /// from a silo that lost the grain, the activator then forgets that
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
                $($routed)*
                $($remote)*
            {
                let ends = until(silo, None);
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                let sink = Sink::calling(sender, progressed::<S>, ends, false);
                let mut terms = Terms::awaited(None, ends, progressed::<S>, false);
                let to = (Fingerprint::interface::<J>(), J::VERSION, ATTEMPT);
                let sending = transmit_encoded::<S>(silo, peer.clone(), to, encoded, attempt, sink, &mut terms, None);
                let progress = match alloc::boxed::Box::pin(sending).await {
                    Offered::Sent => Awaiting::<S, Progress>::ending(silo, receiver, ends).reply().await.ok(),
                    Offered::Look(..) | Offered::Retry(..) | Offered::Failed(..) | Offered::Unconfirmed(..) => None,
                };
                if progress.is_none() {
                    evict::<J, S>(silo, key, peer, Some(ends)).await;
                }
                progress
            }

            /// Send message `M`, encoded as `payload`, to the grain under the
            /// encoded `key` of an interface this silo does not route, known
            /// by its fingerprint and version in `to`: to the silo the
            /// directory names for that grain, returning its outcome to
            /// await, or why the message went nowhere. When that is this
            /// silo, which may host the grain all the same, the message goes
            /// through its own ingress, as one from another silo would. One
            /// response timeout from now covers the directory's answer, the
            /// call and its outcome, and the message expires with it, when
            /// nobody awaits its outcome any more.
            ///
            /// While the directory names this silo and it is fenced, or knows
            /// no silo for the grain because of a drain, the message waits
            /// here, without a turn, and the directory is asked again, until
            /// its time runs out: what kept it back last names its loss then.
            /// Once a drain is known, it waits as well while the directory
            /// knows no silo for the grain any more, or does not answer.
            /// One that may have run is not sent again.
            pub(crate) async fn call_unrouted<S, M>(
                silo: &'static S,
                (interface, version): (Fingerprint, u16),
                key: BufferOf<S>,
                payload: BufferOf<S>,
            ) -> Result<Awaiting<S, ()>, Loss>
            where
                S: Silo,
                M: Message,
                $($remote)*
                $($directory)*
                $($ingress)*
            {
                let ends = until(silo, None);
                let deadline = deadline_of::<S, M>(silo, Some(ends));
                let me = silo.network().ok_or(Loss::Unserved)?.me.clone();
                let (sender, mut receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                let to = (interface, version, Fingerprint::message::<M>());
                let mut terms = Terms::awaited(deadline, ends, answered::<S>, true);
                let leaves_by = terms.leaves_by();
                let mut sink = Sink::calling(sender, answered::<S>, ends, false);
                let mut turn = None::<Turn<S>>;
                let mut kept = HeldBack::default();
                loop {
                    let located = located(silo, (interface, version), key.clone(), ends).await;
                    let holder = match located {
                        Some(Located::At(holder)) if holder != me => holder,
                        located => {
                            let waits_until = turn.as_ref().map(|turn| turn.ends);
                            let (reply, place) = (sink.awaited(), sink.place());
                            sink.release();
                            let entered = match (located, reply) {
                                (None, _) => Err(Unrouted::Silent),
                                (Some(Located::Draining), _) => Err(Unrouted::Draining),
                                (Some(Located::Nowhere), _) => Err(Unrouted::Nowhere),
                                (Some(Located::At(_)), None) => Err(Unrouted::Here(crate::Declined::Busy)),
                                (Some(Located::At(me)), Some(reply)) => {
                                    let deadline = deadline.into_iter().chain(waits_until).min();
                                    let sent = (key.clone(), payload.clone());
                                    enter(silo, me, to, sent, (reply, place), (deadline, ends)).await
                                }
                            };
                            if let Some(turn) = turn.take() {
                                step_aside(silo, turn).await;
                            }
                            let Err(why) = entered else {
                                return Ok(Awaiting::called(silo, receiver, ends));
                            };
                            let wait = kept.wait_for(why)?;
                            if !wait_out(silo, wait, leaves_by).await {
                                return Err(kept.loss(Loss::Unreachable));
                            }
                            let sender;
                            (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                            sink = Sink::calling(sender, answered::<S>, ends, false);
                            if let Some(place) = place {
                                sink.keep_place(place);
                            }
                            continue;
                        }
                    };
                    kept.clear();
                    let sending = transmit_encoded::<S>(silo, holder, to, key.clone(), payload.clone(), sink, &mut terms, turn.take());
                    match alloc::boxed::Box::pin(sending).await {
                        Offered::Sent => return Ok(Awaiting::called(silo, receiver, ends)),
                        Offered::Look((), unsent, granted) => {
                            sink = unsent;
                            turn = Some(granted);
                        }
                        Offered::Retry((), _) => return Err(Loss::Unreachable),
                        Offered::Failed((), _, loss) => return Err(loss),
                        Offered::Unconfirmed((), sink) => {
                            sink.fail(CallError::NoReply);
                            return Ok(Awaiting::called(silo, receiver, ends));
                        }
                    }
                }
            }

            /// Where the directory says the grain `key` of the interface and
            /// version given lives, if it answers until `ends`.
            async fn located<S>(
                silo: &'static S,
                (interface, version): (Fingerprint, u16),
                key: BufferOf<S>,
                ends: Duration,
            ) -> Option<Located<PeerOf<S>>>
            where
                S: Silo,
                $($remote)*
                $($directory)*
            {
                let locate = teatro::system::Locate::new(interface, version, key);
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                to_pinned(silo, crate::cluster::directory::<S>, (), locate, Some(ends), |key, locate| {
                    Envelope::new(key, locate.into(), Sink::awaiting(sender), None)
                })
                .await
                .ok()?;
                Awaiting::ending(silo, receiver, ends).reply().await.ok()
            }

            /// Hand a call, already encoded, to the ingress of this silo,
            /// `me`, as if another silo had sent it, except that no mailbox
            /// its peers filled refuses it, its reply going to `reply`, and
            /// with the `place` it has if it asked to leave before; why it went
            /// nowhere if the grain did not take it. Without word of that until
            /// `ends`, it may have. `to` is as for [`transmit_encoded`].
            async fn enter<S>(
                silo: &'static S,
                me: PeerOf<S>,
                (interface, version, message): (Fingerprint, u16, Fingerprint),
                (key, payload): (BufferOf<S>, BufferOf<S>),
                (reply, place): (crate::host::ReplySender<S>, Option<u64>),
                (deadline, ends): (Option<Duration>, Duration),
            ) -> Result<(), Unrouted>
            where
                S: Silo,
                $($remote)*
                $($ingress)*
            {
                let to = Callee { interface, key };
                let sort = Sort::Call { reply, decode: answered::<S> };
                let expected = expect(silo, to, sort, deadline, (false, place)).await;
                let Leaving { to, id, .. } = expected.ok_or(Unrouted::Unasked)?;
                let now = silo.binding().now();
                let frame = Frame {
                    header: Header {
                        interface,
                        version,
                        message,
                        kind: Kind::Call(id),
                        ttl: deadline.map(|deadline| deadline.saturating_sub(now)),
                        waits: Some(ends.saturating_sub(now)),
                        leave: None,
                        hops: 0,
                        trace: crate::cluster::sender(silo),
                    },
                    key: to.key,
                    payload,
                    continuation: None,
                    peer: None,
                    id: None,
                };
                let (sender, receipt) = crate::context::receipt_for_drop_and_decline::<S>();
                let until = until(silo, deadline);
                let received = Receive { from: me, frame };
                let timeout = silo.binding().sleep(ends.saturating_sub(now));
                let mut entered = false;
                let entering = async {
                    aside(silo, None, received, |msg| {
                        Envelope::new((), msg.into(), Sink::awaiting(sender), Some(until))
                    })
                    .await
                    .map_err(|_| Unrouted::Unasked)?;
                    entered = true;
                    crate::context::taken::<S>(receipt, true).await.map_err(Unrouted::Here)
                };
                let taken = match select(pin!(entering), pin!(timeout)).await {
                    Either::Left((taken, _)) => Some(taken),
                    Either::Right(((), _)) => None,
                };
                let taken = match taken {
                    Some(taken) => taken,
                    None if entered => Ok(()),
                    None => Err(Unrouted::Unasked),
                };
                if taken.is_err() {
                    forget(silo, id).await;
                }
                taken
            }

            /// Deliver `frame` again, a request that the peer `from` refused,
            /// being fenced or, when `wait` is zero, because of a drain, or
            /// that never reached it, once `wait` passed, or the silo's
            /// [`fenced_retry`](crate::ClusterConfig::fenced_retry) if that is
            /// longer; or, with [`Loss::Refused`], one whose grain was full,
            /// once it is its turn: through the silo's ingress, wherever its grain lives
            /// then. The ingress has it from now on, so that a drain waits for
            /// it. A frame whose time runs out first is given up: a call learns
            /// it has no reply, and the silo [hears](Silo::undelivered) of it as
            /// `loss`.
            pub(crate) async fn retry<S>(
                silo: &'static S,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                wait: Duration,
                loss: Loss,
            ) where
                S: Silo,
                $($aside)*
            {
                let drained = loss == Loss::Drained;
                let _ingress_gone = aside(silo, None, Retry { from, frame, wait, loss, drained }, internal).await;
            }

            /// Hand `frame`, which says that a call has no reply or no
            /// outcome, to `origin`: to this silo's ingress when it is this
            /// one, and to the link to it otherwise.
            pub(crate) async fn unanswered<S>(silo: &'static S, origin: PeerOf<S>, frame: Frame<BufferOf<S>, PeerOf<S>>)
            where
                S: Silo,
                $($remote)*
                $($ingress)*
            {
                if silo.network().is_some_and(|network| network.me == origin) {
                    let _ingress_has_it = reroute(silo, frame, Sink::ignore()).await;
                } else {
                    let _link_full = to_pinned(silo, links::<S>, origin, frame, None, |key, frame| {
                        Envelope::internal(key, Transmit(frame).into())
                    })
                    .await;
                }
            }

            /// A message to the silo's ingress nobody awaits the outcome of.
            fn internal<S, M>(msg: M) -> Incoming<S>
            where
                S: Silo,
                M: Into<<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request>,
            {
                Envelope::internal((), msg.into())
            }

            /// Reads the answer to an attempt, which has a layout of its own.
            fn progressed<S: Silo>(_: &CodecOf<S>, bytes: &[u8]) -> Option<crate::host::Reply> {
                let progress = Progress::from_bytes(bytes)?;
                Some(crate::host::Reply(alloc::boxed::Box::new(progress)))
            }

            /// Reads any reply as an answer, whatever it holds.
            fn answered<S: Silo>(_: &CodecOf<S>, _: &[u8]) -> Option<crate::host::Reply> {
                Some(crate::host::Reply(alloc::boxed::Box::new(())))
            }
        }
    };
}

delivery!(
    "Delivery whose futures stay on the current thread.",
    local,
    crate::binding::Channels => reserve,
    [],
    [],
    [],
    [],
    [],
    [],
    [],
    [],
    [],
    [],
    []
);

delivery!(
    "Delivery whose futures move between threads.",
    shared,
    crate::binding::SendChannels => reserve_send,
    [+ Send],
    [
        S: Sync,
        ChannelsOf<S>: crate::binding::SendChannels,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
    ],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        T: Send,
    ],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        J::Key: Send,
        Envelope<J, S, R>: Send,
        Envelope<crate::ActivatorApi<J, S, R>, S>: Send,
        crate::host::Resolution<J, S, R>: Send,
        crate::host::Resolver<J, S, R>: Send,
    ],
    [
        ChannelsOf<S>: crate::binding::SendChannels,
        J::Key: Send,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<crate::ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        crate::host::Resolution<J, S, Mail<J, S>>: Send,
        crate::host::Resolver<J, S, Mail<J, S>>: Send,
    ],
    [
        S: Sync,
        Mailbox<J, S, Mail<J, S>>: Send,
        Mailbox<crate::ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        ReplySender<S>: Send,
    ],
    [
        S: Sync,
        ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<crate::cluster::CallsApi<S>, S>: Send,
        Envelope<crate::cluster::CallsApi<S>, S>: Send,
        Mailbox<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ],
    [
        S: Sync,
        ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        Envelope<J, S, R>: Send,
        Mailbox<J, S, R>: Send,
    ],
    [
        Envelope<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Mailbox<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ],
    [
        Envelope<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ],
    [
        Mailbox<ChannelApi<S>, S>: Send,
        Envelope<ChannelApi<S>, S>: Send,
    ]
);
