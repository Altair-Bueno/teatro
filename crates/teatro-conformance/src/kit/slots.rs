//! A link that bounds how many of its frames are unanswered at once, as
//! [`teatro::system::link`](mod@teatro::system::link) asks of one.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::poll_fn;
use core::task::Poll;
use core::time::Duration;

use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use teatro::Activation as _;
use teatro::Grain;
use teatro::Handle;
use teatro::Pinned;
use teatro::system::Fate;
use teatro::system::Kind;
use teatro::system::link::Header;
use teatro::system::link::LinkApi;
use teatro::system::link::Refused;
use teatro::system::link::Transmit;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::LocalTask;
use teatro_silo::Silo;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;

use super::links::KitFrame;
use super::links::KitFrames;
use super::links::KitLink;
use super::links::kit_answered;
use crate::KitPeer;

/// How many frames of each kind a [`BoundedLink`] has unanswered at once.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Slots {
    /// One-way and offered requests, whose answer a peer may hold back until it
    /// has room.
    pub(crate) requests: usize,
    /// Outcomes, which wait at a full grain for room.
    pub(crate) outcomes: usize,
    /// All others, which a peer answers without waiting for room: replies, and
    /// calls that are not offered.
    pub(crate) replies: usize,
}

/// Which of a [`BoundedLink`]'s [`Slots`] a frame takes, in the order of its
/// fields.
const fn kind_of(header: &Header) -> usize {
    match header.kind {
        Kind::Send => 0,
        Kind::Call(_) if header.leave.is_some() => 0,
        Kind::Outcome | Kind::NoOutcome(_) => 1,
        Kind::Call(_) | Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved => 2,
    }
}

type Queued<B> = <<B as Binding>::Channels as Channels>::Sender<Waiting>;

/// A frame, the silo it is for, and since when it waits.
type Waiting = (KitPeer, KitFrame, Duration);

/// A [`KitLink`] with few [`Slots`]. Its turn only queues the frame for a
/// task of its own, which waits for a slot.
#[derive(teatro::Dispatch)]
pub(crate) struct BoundedLink<B: Binding> {
    link: KitLink<B>,
    slots: Slots,
    queue: Option<Queued<B>>,
}

impl<B: Binding> BoundedLink<B> {
    pub(crate) const fn new(link: KitLink<B>, slots: Slots) -> Self {
        Self {
            link,
            slots,
            queue: None,
        }
    }
}

impl<B: Binding> Grain for BoundedLink<B> {
    type Interface = LinkApi<Vec<u8>, KitPeer>;
    type Error = Infallible;
}

impl<B: Binding> Pinned for BoundedLink<B> {}

impl<B, S> Handle<Transmit<Vec<u8>, KitPeer>, Cx<S, LinkApi<Vec<u8>, KitPeer>>> for BoundedLink<B>
where
    B: Binding + SpawnLocal,
    S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
{
    async fn handle(
        &mut self,
        Transmit(frame): Transmit<Vec<u8>, KitPeer>,
        cx: &mut Cx<S, LinkApi<Vec<u8>, KitPeer>>,
    ) -> Result<Result<(), Refused>, Infallible> {
        let to = *cx.id().key();
        if !self.link.peers.iter().any(|(peer, _)| *peer == to) {
            return Ok(Err(Refused));
        }
        if self.queue.is_none() {
            let silo = cx.silo_handle();
            let (queue, queued) = B::Channels::channel(Capacity::Unbounded);
            let (from, peers) = (self.link.me, self.link.peers.clone());
            let pumping: LocalTask = Box::pin(pump(silo.clone(), from, peers, self.slots, queued));
            if silo.binding().offer_local(pumping).await.is_err() {
                return Ok(Err(Refused));
            }
            self.queue = Some(queue);
        }
        let Some(queue) = &self.queue else {
            return Ok(Err(Refused));
        };
        // The task takes what is queued whether or not a slot is free.
        let Some(room) = B::Channels::reserve(queue).await else {
            return Ok(Err(Refused));
        };
        let since = cx.silo().binding().now();
        B::Channels::send(room, (to, frame, since));
        Ok(Ok(()))
    }
}

/// Send the frames of `queued` as slots come free, and settle each.
async fn pump<B, S>(
    silo: SiloHandle<S>,
    from: KitPeer,
    peers: Vec<(KitPeer, KitFrames<B>)>,
    slots: Slots,
    mut queued: <B::Channels as Channels>::Receiver<Waiting>,
) where
    B: Binding + SpawnLocal,
    S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
{
    let limits = [slots.requests, slots.outcomes, slots.replies];
    let mut waiting: [VecDeque<Waiting>; 3] = [VecDeque::new(), VecDeque::new(), VecDeque::new()];
    let mut taken = [0; 3];
    let mut flying = FuturesUnordered::new();
    let mut settling = FuturesUnordered::new();
    loop {
        for (kind, limit) in limits.into_iter().enumerate() {
            while taken[kind] < limit {
                let Some((to, mut frame, since)) = waiting[kind].pop_front() else {
                    break;
                };
                let wire = peers.iter().find(|(peer, _)| *peer == to);
                let binding = silo.binding();
                let started = binding.now();
                take_off(&mut frame.header, started.saturating_sub(since));
                let refused = frame.clone();
                let Ok((answer, kept)) =
                    KitLink::<B>::transmit(from, wire.map(|(_, wire)| wire), frame)
                else {
                    // The peer's reader is gone, with its silo.
                    settling.push(settle(
                        &silo,
                        to,
                        refused,
                        Err(Fate::Unknown),
                        Duration::ZERO,
                    ));
                    continue;
                };
                taken[kind] += 1;
                flying.push(async move {
                    let answered = kit_answered::<B>(answer).await;
                    let elapsed = binding.now().saturating_sub(started);
                    (kind, to, kept, answered, elapsed)
                });
            }
        }
        let (came, landed) = poll_fn(|cx| {
            while let Poll::Ready(Some(())) = settling.poll_next_unpin(cx) {}
            let came = match B::Channels::poll_recv(&mut queued, cx) {
                Poll::Ready(came) => Some(came),
                Poll::Pending => None,
            };
            let landed = match flying.poll_next_unpin(cx) {
                Poll::Ready(landed) => landed,
                Poll::Pending => None,
            };
            if came.is_none() && landed.is_none() {
                Poll::Pending
            } else {
                Poll::Ready((came, landed))
            }
        })
        .await;
        match came {
            Some(Some((to, frame, since))) => {
                waiting[kind_of(&frame.header)].push_back((to, frame, since));
            }
            // The silo is gone, and the link with it.
            Some(None) => return,
            None => {}
        }
        if let Some((kind, to, kept, answered, elapsed)) = landed {
            taken[kind] -= 1;
            // Settling may wait, and no slot is to be kept meanwhile.
            settling.push(settle(&silo, to, kept, answered, elapsed));
        }
    }
}

/// Take `waited` off the times of a frame that waited that long for a slot.
fn take_off(header: &mut Header, waited: Duration) {
    let rest = |time: Duration| time.saturating_sub(waited);
    header.ttl = header.ttl.map(rest);
    header.waits = header.waits.map(rest);
    header.leave = header.leave.map(rest);
}

/// Hand back `frame`, which was answered with a reply or fared as said.
async fn settle<B, S>(
    silo: &SiloHandle<S>,
    to: KitPeer,
    frame: KitFrame,
    answered: Result<Box<KitFrame>, Fate>,
    elapsed: Duration,
) where
    B: Binding + SpawnLocal,
    S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
{
    let client = &Client::new(silo);
    match answered {
        Ok(reply) => client.settle_answered_local(to, frame, *reply).await,
        Err(fate) => client.settle_local(to, frame, fate, elapsed).await,
    }
}
