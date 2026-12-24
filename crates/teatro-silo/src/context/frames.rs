//! What a link hands to the silo.

use core::future::Future;
use core::time::Duration;

use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Receive;
use teatro::system::Undeliverable;

use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::SendChannels;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CallsApi;
use crate::cluster::PeerOf;
use crate::context::Client;
use crate::delivery;
use crate::delivery::Delivery;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Local;
use crate::flavor::Shared;
use crate::flavor::SharedSilo;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mailbox;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;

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
    /// grain over. Zero when no silo hosts the grain because of a drain
    /// instead. The peer learns it is
    /// [fenced](teatro::system::Fate::Fenced) and sends the frame again
    /// once the claims lapsed.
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
fn deadline_of_frame<S: Silo>(silo: &S, header: &Header) -> Option<Duration> {
    header
        .ttl
        .map(|ttl| silo.binding().now().saturating_add(ttl))
}

/// Where the silo tells whether it took a frame: room for both the word of a
/// task that drops its receipt, and of the ingress, which then says why.
pub(crate) fn receipt_for_drop_and_decline<S: Silo>() -> (ReplySender<S>, ReplyReceiver<S>) {
    ChannelsOf::<S>::channel(Capacity::from_const(2))
}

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
        match ChannelsOf::<S>::recv(&mut receipt).await {
            Some(Ok(reply)) => {
                return reply
                    .0
                    .downcast::<Declined>()
                    .map_or(Ok(()), |declined| Err(*declined));
            }
            Some(Err(_)) => {}
            None if call => return Ok(()),
            None => return Err(Declined::Unknown),
        }
    }
}

macro_rules! links_side {
    (
        $receive:ident, $settle:ident, $settle_answered:ident, $kind:ty,
        [$($send:tt)*], [$($bounds:tt)*], [$($settles:tt)*]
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
            /// again once the silo's claims lapsed. With a duration of zero,
            /// no silo is known to host the grain because of a drain: the
            /// peer then sends the frame again until a silo does, or the
            /// frame's deadline passed.
            pub fn $receive(
                &self,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
            ) -> impl Future<Output = Result<(), Declined>> $($send)* + use<S>
            where
                $($bounds)*
            {
                let silo = self.silo;
                let mut frame = frame;
                frame.id = None;
                let deadline = deadline_of_frame(silo, &frame.header);
                let call = matches!(frame.header.kind, Kind::Call(_));
                let (sender, receipt) = receipt_for_drop_and_decline::<S>();
                let until = delivery::until(silo, deadline);
                let queued = Delivery::<$kind>::admit(silo, from, frame, sender, until);
                async move {
                    if !queued.await {
                        return Err(Declined::Busy);
                    }
                    taken::<S>(receipt, call).await
                }
            }

            /// Tell the silo how `frame`, which its link to `to` took
            /// `elapsed` ago, fared there. Every link calls it once for
            /// each frame it took, once the peer answered or never will:
            /// the request that frame carried gives its place among those
            /// on their way to `to` to the next one, and the silo hears
            /// what [`Fate::aftermath`](teatro::system::Fate::aftermath)
            /// says it must. It does not wait until a request to be sent
            /// again was. A one-way message or an outcome keeps its place
            /// until the silo heard all that, so that a drain of the silo
            /// misses none, and so does what was offered to a full grain with
            /// its turn, which goes to the next one for that grain.
            ///
            /// A link whose peer's answer brought the outcome of the request
            /// calls [`settle_answered`](Self::settle_answered) instead.
            pub fn $settle(
                &self,
                to: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                fate: teatro::system::Fate,
                elapsed: Duration,
            ) -> impl Future<Output = ()> $($send)* + use<S>
            where
                $($settles)*
            {
                settled::<$kind, S>(self.silo, to, frame, fate, elapsed)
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
            pub fn $settle_answered(
                &self,
                to: PeerOf<S>,
                request: Frame<BufferOf<S>, PeerOf<S>>,
                outcome: Frame<BufferOf<S>, PeerOf<S>>,
            ) -> impl Future<Output = ()> $($send)* + use<S>
            where
                $($bounds)*
            {
                let client = Client::new(self.silo);
                let turn = turn_of_frame(client.silo, &request);
                async move {
                    let place = Delivery::<$kind>::turn(client.silo, to.clone(), turn.is_some()).await;
                    drop(turn);
                    let received = client.$receive(to.clone(), outcome.clone()).await;
                    let fate = match received {
                        Ok(()) => return drop(place),
                        Err(Declined::Fenced(lapse_in)) => teatro::system::Fate::Fenced(lapse_in),
                        Err(Declined::Busy) => teatro::system::Fate::Declined,
                        Err(Declined::Full) => teatro::system::Fate::Full,
                        Err(Declined::Unknown) => teatro::system::Fate::Unknown,
                    };
                    let _given_back_as_it_settles = place.hand();
                    // No time passed since the outcome got here.
                    client.$settle(to, outcome, fate, Duration::ZERO).await;
                }
            }
        }
    };
}

/// What [`Client::settle`] and [`Client::settle_local`] do, as a future of
/// flavour `F`.
fn settled<F, S>(
    silo: &'static S,
    to: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    fate: teatro::system::Fate,
    elapsed: Duration,
) -> impl Future<Output = ()> + use<F, S>
where
    S: Silo,
    F: Crosses<S> + Carries<Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>,
{
    let kind = frame.header.kind;
    let mut frame = frame;
    let turn = turn_of_frame(silo, &frame);
    let boarded = (turn.is_none() && crate::cluster::boards(silo, kind)).then(|| {
        let outcome = crate::cluster::is_outcome(kind);
        crate::cluster::Berth {
            peer: to.clone(),
            outcome,
        }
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
    let aftermath = silo.network().map(|network| {
        let empty = BufferOf::<S>::from(alloc::vec::Vec::new());
        fate.aftermath(network.me.clone(), to, frame, empty, elapsed)
    });
    async move {
        let returned = aftermath
            .as_ref()
            .is_some_and(|aftermath| aftermath.retry.is_some() || aftermath.lost.is_some());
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
            Delivery::<F>::retry(silo, from, frame, wait, loss).await;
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
    settle_local,
    settle_answered_local,
    Local,
    [],
    [],
    []
);

links_side!(
    receive,
    settle,
    settle_answered,
    Shared,
    [+ Send],
    [S: SharedSilo,],
    [
        S: Sync,
        ChannelsOf<S>: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Mailbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    ]
);

/// The turn of what is in `frame`, which a link has, if it was offered to a
/// full grain.
fn turn_of_frame<S: Silo>(
    silo: &'static S,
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
        crate::cluster::undelivered(self.silo, need, undeliverable, None);
    }
}
