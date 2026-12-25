//! What a link hands to the silo.

use core::future::Future;
use core::time::Duration;

use derive_where::derive_where;
use teatro::CallError;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::Receive;
use teatro::system::Undeliverable;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::PeerOf;
use crate::cluster::Toward;
use crate::context::Client;
use crate::delivery;
use crate::delivery::Delivery;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Local;
use crate::flavor::Shared;
use crate::flavor::SharedSilo;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Receipt;
use crate::host::ReceiptReceiver;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Replying;
use crate::host::Waiter;
use crate::host::recv_until;

/// The silo did not take a frame from a peer. The peer learns why, as the
/// link's [`Fate`](teatro::system::Fate).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Declined {
    /// It cannot take the frame, which certainly reached no mailbox: no
    /// grain here serves its key, no activation could be started, or its
    /// ingress had no room for a call as that arrived, in its mailbox or
    /// among [those it holds](crate::ClusterConfig::ingress_requests); or its
    /// ingress or the grain had no room for any other frame until its deadline
    /// or the response timeout; or its executor had no room for the task
    /// delivering the frame until the message expired or the caller of a call
    /// stopped waiting. The peer learns the frame was
    /// [declined](teatro::system::Fate::Declined).
    Busy,
    /// The mailbox of the grain that a call or a one-way message is for is
    /// open and has no room, or had none for an offered one until its
    /// [leave](teatro::system::Header::leave) ended:
    /// the message was certainly not queued. The peer learns that the grain is
    /// [full](teatro::system::Fate::Full), and keeps the message until it is its
    /// turn to be offered to the grain, or its time runs out.
    Full,
    /// The silo is fenced and claims nothing until it renewed its lease;
    /// its claims lapse this long from now, when another silo may take the
    /// grain over. Zero when a drain keeps the frame back instead: no silo
    /// hosts the grain because of one, or this silo drains and may not send
    /// the frame on to where the grain lives, as it came from there or was
    /// [forwarded too often](crate::cluster::ClusterConfig::max_forwards). The
    /// peer learns it is [fenced](teatro::system::Fate::Fenced) and sends the
    /// frame again once the claims lapsed, or after a rest if a drain is the
    /// reason.
    Fenced(Duration),
    /// Nobody can tell whether the silo took it: the task that was to
    /// deliver it ended without a word, as when the silo's executor is gone,
    /// so it may have reached its grain or another silo. The peer learns that
    /// its fate is [unknown](teatro::system::Fate::Unknown), and never sends
    /// it again.
    Unknown,
}

/// The instant a frame with `header` received now on `silo` stops being
/// worth delivering.
fn deadline_of_frame<S: Silo>(silo: &SiloHandle<S>, header: &Header) -> Option<Duration> {
    header
        .ttl
        .map(|ttl| silo.binding().now().saturating_add(ttl))
}

/// Where the silo tells whether it took a frame: room for both the word of a
/// task that drops its receipt, and of the ingress, which then says why.
pub(crate) fn receipt_for_drop_and_decline<S: Silo>() -> (ReplySender<S>, ReplyReceiver<S>) {
    ChannelsOf::<S>::channel(Capacity::from_const(2))
}

/// Room for what [`receipt_for_drop_and_decline`] has room for, and the reply.
pub(crate) const WORDS_AND_REPLY: Capacity = Capacity::from_const(3);

/// Whether the sender of a frame waiting on `receipt`, a `call` or not,
/// learnt that the silo took it. When the task delivering the frame ended
/// without telling, and nobody else says why, it may have reached its grain:
/// nobody can tell of a one-way frame, and the caller of a call hears that
/// from the silo itself.
pub(crate) async fn taken<S: Silo>(
    mut receipt: ReplyReceiver<S>,
    call: bool,
) -> Result<(), Declined> {
    loop {
        match ChannelsOf::<S>::recv(&mut receipt).await.map(verdict) {
            Some(Some(said)) => return said,
            Some(None) => {}
            None if call => return Ok(()),
            None => return Err(Declined::Unknown),
        }
    }
}

/// Whether the silo says in `told` that it took the frame, or why not; `None`
/// when only the task delivering the frame ended.
fn verdict(told: Result<Reply, CallError>) -> Option<Result<(), Declined>> {
    let declined = told.ok()?.0.downcast::<Declined>();
    Some(declined.map_or(Ok(()), |declined| Err(*declined)))
}

/// [`taken`], for a link that waits for the reply to a `call` on `words` too.
/// A reply that comes first says that the silo took the call.
pub(crate) async fn taken_or_answered<S: Silo>(
    silo: &SiloHandle<S>,
    mut words: ReceiptReceiver<S>,
    call: bool,
) -> Result<Answering<S>, Declined> {
    let reply = loop {
        match ChannelsOf::<S>::recv(&mut words).await {
            Some(Receipt::Reply(reply)) => break Some(reply),
            Some(Receipt::Told(told)) => {
                if let Some(said) = verdict(told) {
                    said?;
                    break None;
                }
            }
            None if call => break None,
            None => return Err(Declined::Unknown),
        }
    };
    Ok(Answering {
        reply,
        words,
        silo: silo.clone(),
    })
}

/// A frame the silo took, for a link whose transport has an answer that can
/// carry the [`reply`](Self::reply) to the call in it. Dropped, or once its wait
/// is over, the link answers that the silo took the frame, as with
/// [`receive`](Client::receive), and the reply comes in a frame of its own.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
#[must_use = "the reply to a call is sent in a frame of its own once this is dropped"]
pub struct Answering<S: Silo> {
    /// The reply, when it came before the silo said that it took the call.
    reply: Option<Replying<S>>,
    words: ReceiptReceiver<S>,
    silo: SiloHandle<S>,
}

impl<S: Silo> Answering<S> {
    /// Wait for the reply to the call, for as long as `within` at most. `None`
    /// once that is over, and at once when no reply can come this way: when the
    /// frame is no call, when another silo than the peer that sent the frame
    /// made the call, and when the silo sent the call on to another, or handed
    /// it over to one. The link then answers that the silo took the frame, and
    /// a reply that is yet to come leaves the ordinary way.
    ///
    /// The peer hears that the silo took its call only once the link answers,
    /// so `within` has to end well before the peer gives up on the answer.
    pub async fn reply(self, within: Duration) -> Option<Replying<S>> {
        let Self {
            silo,
            reply,
            mut words,
        } = self;
        if reply.is_some() {
            return reply;
        }
        let until = silo.binding().now().saturating_add(within);
        loop {
            if let Receipt::Reply(reply) = recv_until::<S, _>(&silo, &mut words, until).await? {
                return Some(reply);
            }
        }
    }
}

/// Queue `frame`, which a link read from `from`, for the silo's ingress, as
/// [`Delivery::admit`] does. `waiter` hears whether the silo took it.
fn admitted<F, S>(
    silo: &SiloHandle<S>,
    from: PeerOf<S>,
    mut frame: Frame<BufferOf<S>, PeerOf<S>>,
    waiter: Waiter<S>,
) -> impl Future<Output = bool> + use<'_, F, S>
where
    S: Silo,
    F: Carries<Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>,
{
    frame.id = None;
    let until = delivery::until::<S>(silo, deadline_of_frame(silo, &frame.header));
    Delivery::<F>::admit(silo, from, frame, waiter, until)
}

macro_rules! links_side {
    (
        $receive:ident, $receive_answering:ident, $settle:ident,
        $settle_addressed:ident, $settle_answered:ident, $kind:ty,
        [$($send:tt)*], [$($bounds:tt)*]
    ) => {
        impl<S: Silo> Client<S> {
            /// Hand a frame a link read from `from` to the silo's ingress
            /// grain, and wait until the silo took it: until the mailbox of
            /// the grain it is for holds it, or the silo answers for it from
            /// now on, as before it sends it on to the silo that holds the
            /// grain, or when it reports it undelivered.
            /// While that grain has no room, a call or a one-way message is
            /// declined at once, unless it comes with
            /// [leave](teatro::system::Header::leave) to wait for that, and an
            /// outcome waits until its deadline or the response timeout. While
            /// the ingress has no room, in its
            /// [mailbox](crate::ClusterConfig::ingress_mailbox) or among
            /// [those it holds](crate::ClusterConfig::ingress_requests), a call
            /// is declined at once, and any other frame waits as long, or until
            /// its leave ended, in a queue of the silo, which a drain
            /// waits for: dropping the future does not take it back. While the
            /// ingress's mailbox is full, the leave does not run yet: it starts
            /// once the ingress reads the frame. Replies wait for room in the
            /// mailbox alone. Links call it from the task that reads their
            /// transport, one per frame, and answer the peer once it returns.
            /// One whose answer can carry the reply to a call may use
            /// [`receive_answering`](Self::receive_answering) instead.
            ///
            /// # Errors
            ///
            /// [`Declined::Busy`] when the silo cannot take the frame: it has
            /// no network, does not host the grain or could not start it, its
            /// ingress was full, for a call, or its ingress or the grain
            /// stayed full until the deadline of any other frame or the
            /// response timeout. [`Declined::Full`] when the grain had no
            /// room for a call or a one-way message, at once or until its leave
            /// ended: the peer then keeps it for its next turn. When it gives a frame up, the
            /// peer reports it refused, and tells whoever waits for the reply
            /// or the outcome of a call that it never ran, which this silo
            /// does not, so a link that lost this answer must not say so
            /// itself.
            /// [`Declined::Unknown`] when nobody can tell whether the silo
            /// took a frame that is no call.
            /// [`Declined::Fenced`] when the silo is fenced and
            /// claims the grain no more: the peer then sends the frame
            /// again once the silo's claims lapsed. With a duration of zero, a
            /// drain keeps the frame back: no silo is known to host the grain
            /// because of one, or this silo drains and may not send the frame
            /// on to where the grain lives. The peer then sends the frame again
            /// until a silo takes it, or the frame's deadline passed.
            pub fn $receive(
                &self,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
            ) -> impl Future<Output = Result<(), Declined>> $($send)* + use<'_, S>
            where
                $($bounds)*
            {
                let call = matches!(frame.header.kind, Kind::Call(_));
                let (sender, receipt) = receipt_for_drop_and_decline::<S>();
                let waiter = Waiter::Receipt(sender);
                let queued = admitted::<$kind, S>(&self.silo, from, frame, waiter);
                async move {
                    if !queued.await {
                        return Err(Declined::Busy);
                    }
                    taken::<S>(receipt, call).await
                }
            }

            /// [`receive`](Self::receive), for a link whose transport has an
            /// answer of its own, such as the response of a request, which can
            /// carry the reply to a call: two messages then do what four do.
            /// Once the silo took the frame, wait for the
            /// [`reply`](Answering::reply) for as long as the peer may do
            /// without an answer. Send what it gives as the answer, and say so
            /// with [`Replying::sent`]; without one, answer that the silo took
            /// the frame. The peer hands an answer with a reply to
            /// [`settle_answered`](Self::settle_answered). See [answering with
            /// the reply](teatro::system::link#answering-with-the-reply).
            ///
            /// The reply leaves once: in the answer if the link says that it
            /// was sent, and otherwise in a frame of its own. A drain of the
            /// silo waits until then. On a binding that bounds its channels a
            /// silo may have no room for that frame, as for any reply, which is
            /// then lost, and a drain that waits says so.
            ///
            /// # Errors
            ///
            /// What [`receive`](Self::receive) declines a frame with, as early.
            pub fn $receive_answering(
                &self,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
            ) -> impl Future<Output = Result<Answering<S>, Declined>> $($send)* + use<'_, S>
            where
                $($bounds)*
            {
                let silo = &self.silo;
                let call = matches!(frame.header.kind, Kind::Call(_));
                let (sender, words) = ChannelsOf::<S>::channel(WORDS_AND_REPLY);
                let waiter = Waiter::Answer(sender);
                let queued = admitted::<$kind, S>(silo, from, frame, waiter);
                async move {
                    if !queued.await {
                        return Err(Declined::Busy);
                    }
                    taken_or_answered(silo, words, call).await
                }
            }

            /// Tell the silo how `frame`, which its link to `to` took
            /// `elapsed` ago, fared there. Every link calls it once for
            /// each frame it took, once the peer answered or never will:
            /// the request that frame carried gives its place among those
            /// on their way to `to` to the next one, and the silo hears
            /// what [`Fate::aftermath`](teatro::system::Fate::aftermath)
            /// says it must. It does not wait until a request to be sent
            /// again was. A one-way message, an outcome or a call that the
            /// silo sent on for another keeps its place until the silo heard
            /// all that, so that a drain of the silo misses none, and so does
            /// what was offered to a full grain with its turn, which goes to
            /// the next one for that grain.
            ///
            /// A link whose peer's answer brought the reply to the call, or the
            /// outcome of the request, calls
            /// [`settle_answered`](Self::settle_answered) instead.
            pub fn $settle(
                &self,
                to: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                fate: teatro::system::Fate,
                elapsed: Duration,
            ) -> impl Future<Output = ()> $($send)* + use<'_, S>
            where
                $($bounds)*
            {
                settled::<$kind, S>(&self.silo, Carrier::Peer(to), frame, fate, elapsed)
            }

            /// [`settle`](Self::settle) `frame`, which a link that finds grains
            /// by name took `elapsed` ago in an
            /// [`Address`](teatro::system::Address), as it was given. `by` is
            /// the peer that answered for it, and `None` when none did. Such a
            /// link calls it once for each frame it took, as other links call
            /// [`settle`](Self::settle):
            ///
            /// - With the answer of a peer, whatever that was. The silo does what
            ///   it does for a link to that peer.
            /// - With [`Gone`](teatro::system::Fate::Gone) when nobody listened
            ///   for the grain, and with
            ///   [`Unreachable`](teatro::system::Fate::Unreachable) when the
            ///   frame certainly never left, both without a peer. The silo
            ///   asks the directory where the grain lives and sends the frame
            ///   there, over the link to that silo.
            /// - With [`Unknown`](teatro::system::Fate::Unknown) when a silo may
            ///   have taken the frame. It is never sent again. What this silo
            ///   sends to that grain next goes where the directory says, for as
            ///   long as the silo
            ///   [remembers](crate::HostConfig::location_ttl) a location.
            ///
            /// The frame gives its place back to those on their way by name to
            /// grains of its interface, which all count together.
            pub fn $settle_addressed(
                &self,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                by: Option<PeerOf<S>>,
                fate: teatro::system::Fate,
                elapsed: Duration,
            ) -> impl Future<Output = ()> $($send)* + use<'_, S>
            where
                $($bounds)*
            {
                settled::<$kind, S>(&self.silo, Carrier::Name(by), frame, fate, elapsed)
            }

            /// [`settle`](Self::settle) the one-way `request` that the peer `to`
            /// took, and whose answer brought `outcome`, the frame for the
            /// grain that made the request, and hand that to the silo. The
            /// request gives its place, or its turn if it was offered to a full
            /// grain, to the next one as soon as the outcome
            /// has a place among outcomes, while the outcome may wait for room in
            /// its grain's mailbox: the turn that makes that room may be
            /// waiting to send another request. A drain of the silo waits for
            /// the one and then for the other. An
            /// outcome that the silo cannot take now, as while it is fenced, is
            /// sent to the grain again, or reported lost.
            ///
            /// Or settle the call in `request`, whose reply `outcome` is, as the
            /// answer of a peer that [answers with
            /// it](Self::receive_answering) brings it. The call then gives its
            /// place, or its turn, to the next one before the reply is handed to
            /// the silo, which may have no room for it at first. A reply that
            /// the silo does not take is [reported
            /// undelivered](Self::undelivered).
            pub fn $settle_answered(
                &self,
                to: PeerOf<S>,
                request: Frame<BufferOf<S>, PeerOf<S>>,
                outcome: Frame<BufferOf<S>, PeerOf<S>>,
            ) -> impl Future<Output = ()> $($send)* + use<'_, S>
            where
                $($bounds)*
            {
                let header = outcome.header;
                let reply = matches!(header.kind, Kind::Reply(_) | Kind::NoReply(..));
                let turn = (!reply).then(|| turn_of_frame(&self.silo, &request)).flatten();
                async move {
                    if reply {
                        let arrived = teatro::system::Fate::Arrived;
                        self.$settle(to.clone(), request, arrived, Duration::ZERO).await;
                        if self.$receive(to.clone(), outcome).await.is_err() {
                            let what = (delivery::Need::Needed, teatro::system::Loss::Refused);
                            crate::cluster::lose(&self.silo, header, Some(to), what, None);
                        }
                        return;
                    }
                    let place = Delivery::<$kind>::turn(&self.silo, to.clone(), turn.is_some()).await;
                    drop(turn);
                    let received = self.$receive(to.clone(), outcome.clone()).await;
                    let fate = match received {
                        Ok(()) => return drop(place),
                        Err(Declined::Fenced(lapse_in)) => teatro::system::Fate::Fenced(lapse_in),
                        Err(Declined::Busy) => teatro::system::Fate::Declined,
                        Err(Declined::Full) => teatro::system::Fate::Full,
                        Err(Declined::Unknown) => teatro::system::Fate::Unknown,
                    };
                    let _given_back_as_it_settles = place.hand();
                    // No time passed since the outcome got here.
                    self.$settle(to, outcome, fate, Duration::ZERO).await;
                }
            }
        }
    };
}

/// The link that settles a frame.
enum Carrier<P> {
    /// The one to this peer.
    Peer(P),
    /// One that finds grains by name, with the peer that answered, if any did.
    Name(Option<P>),
}

/// What [`Client::settle`] and [`Client::settle_addressed`] do, and their local
/// forms, as a future of flavour `F`.
fn settled<F, S>(
    silo: &SiloHandle<S>,
    carrier: Carrier<PeerOf<S>>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    fate: teatro::system::Fate,
    elapsed: Duration,
) -> impl Future<Output = ()> + use<'_, F, S>
where
    S: Silo,
    F: Crosses<S> + Carries<Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>,
{
    let mut frame = frame;
    let turn = turn_of_frame(silo, &frame);
    let rider = crate::cluster::boards::<S>(silo, &frame).filter(|_| turn.is_none());
    let boarded = rider.map(|rider| {
        let toward = match &carrier {
            Carrier::Peer(to) => Toward::Peer(to.clone()),
            Carrier::Name(_) => Toward::Name(frame.header.interface.into()),
        };
        crate::cluster::Berth { toward, rider }
    });
    let retried = match fate {
        teatro::system::Fate::Fenced(_)
        | teatro::system::Fate::Unreachable
        | teatro::system::Fate::Gone => true,
        teatro::system::Fate::Full => frame.header.waits.is_none(),
        teatro::system::Fate::Arrived
        | teatro::system::Fate::Declined
        | teatro::system::Fate::Unknown => false,
    };
    if retried && crate::cluster::for_grain(frame.header.kind) {
        let timeout = silo.config().response_timeout;
        let left = frame.id.map_or(timeout, |sent| {
            sent.until
                .saturating_sub(silo.binding().now())
                .saturating_add(elapsed)
        });
        frame.header.ttl = frame.header.ttl.or(Some(left));
    }
    let need = crate::cluster::need_of::<S>(&frame);
    let unheard = matches!(carrier, Carrier::Name(None));
    let aftermath = silo.network().map(|network| {
        let empty = BufferOf::<S>::from(alloc::vec::Vec::new());
        let me = network.me.clone();
        match carrier {
            Carrier::Peer(to) => fate.aftermath(me, to, frame, empty, elapsed),
            Carrier::Name(by) => fate.addressed(me, by, frame, empty, elapsed),
        }
    });
    async move {
        let returned = aftermath.as_ref().is_some_and(|aftermath| {
            aftermath.retry.is_some() || aftermath.lost.is_some() || aftermath.unanswered.is_some()
        });
        let _given_back_last =
            boarded.map(|berth| delivery::Place::settling(silo, berth, returned));
        let mut turn = turn;
        let Some(teatro::system::Aftermath {
            forget,
            unanswered,
            lost,
            retry,
        }) = aftermath
        else {
            return;
        };
        if let Some((from, frame, wait, loss)) = retry {
            Delivery::<F>::retry(silo, from, frame, (wait, unheard), loss).await;
            // The turn comes back as the calls grain hears of the
            // call.
            if let Some(turn) = turn.take() {
                turn.hand();
            }
        }
        if let Some((from, frame)) = forget {
            let _ingress_gone = Delivery::<F>::aside(silo, None, Receive { from, frame }, |msg| {
                Envelope::internal((), msg.into())
            })
            .await;
        }
        if let Some((origin, frame)) = unanswered {
            Delivery::<F>::unanswered(silo, origin, frame).await;
        }
        if let Some(lost) = lost {
            crate::cluster::undelivered(silo, need, &lost, None);
        }
        if let Some(turn) = turn.filter(|_| fate == teatro::system::Fate::Unknown) {
            turn.lose();
        }
    }
}

links_side!(
    receive_local,
    receive_answering_local,
    settle_local,
    settle_addressed_local,
    settle_answered_local,
    Local,
    [],
    []
);

links_side!(
    receive,
    receive_answering,
    settle,
    settle_addressed,
    settle_answered,
    Shared,
    [+ Send],
    [S: SharedSilo,]
);

/// The turn of what is in `frame`, which a link has, if it was offered to a
/// full grain.
fn turn_of_frame<S: Silo>(
    silo: &SiloHandle<S>,
    frame: &Frame<BufferOf<S>, PeerOf<S>>,
) -> Option<delivery::Turn<S>> {
    let me = || silo.network().map(|network| &network.me);
    let origin = frame.peer.as_ref().or_else(me)?;
    crate::cluster::turn_of(silo, (&frame.header, frame.id), origin)
}

impl<S: Silo> Client<S> {
    /// Tell the silo of a frame a link took but could not carry, as
    /// [`Silo::undelivered`] hears of it.
    pub fn undelivered(&self, undeliverable: &Undeliverable<PeerOf<S>>) {
        let need = delivery::Need::Needed;
        crate::cluster::undelivered(&self.silo, need, undeliverable, None);
    }
}
