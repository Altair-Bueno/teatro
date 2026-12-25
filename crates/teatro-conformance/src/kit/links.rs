//! The spawners and links of the suite, and those a test holds back.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;

use derive_where::derive_where;
use duplicate::duplicate;
use teatro::Activation as _;
use teatro::Grain;
use teatro::Handle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::system::Fate;
use teatro::system::Frame;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Receive;
use teatro::system::Refused;
use teatro::system::SpawnApi;
use teatro::system::Transmit;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::Declined;
use teatro_silo::Flavor;
use teatro_silo::LocalTask;
use teatro_silo::SendChannels;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::SiloHandle;
use teatro_silo::Spawn;
use teatro_silo::SpawnLocal;
use teatro_silo::binding::Local;
use teatro_silo::binding::Shared;

use crate::Ear;
use crate::KitPeer;
use crate::SaveGate;

/// The gates of one silo of the suite's cluster: where its counters'
/// store holds saves, where its view of the directory holds claims, and
/// where its spawner holds tasks, each when given, and who else hears of the
/// messages it gives up, and where the store of its reminder grains holds
/// saves.
pub(crate) type MemberGates<B> = (
    Option<SaveGate<B>>,
    Option<SaveGate<B>>,
    Option<SpawnGate<B>>,
    Option<Ear<B>>,
    Option<SaveGate<B>>,
);

/// Where a [`HeldSpawner`] is told to hold the next task it is handed,
/// tells that it holds one, and is let go.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct SpawnGate<B: Binding> {
    /// Each value asks to hold the next task.
    pub holds: <B::Channels as Channels>::Receiver<()>,
    /// Told as a task is held.
    pub entered: <B::Channels as Channels>::Sender<()>,
    /// Lets one held task through per value.
    pub release: <B::Channels as Channels>::Receiver<()>,
}

/// The spawner of the suite's cluster silos: it starts each task it is
/// handed on the binding, holding the next one, without starting any
/// other meanwhile, each time its [`SpawnGate`] asks it to.
#[derive(teatro::Dispatch)]
pub struct HeldSpawner<B: Binding> {
    gate: Option<SpawnGate<B>>,
}

impl<B: Binding> fmt::Debug for HeldSpawner<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldSpawner")
            .field("gated", &self.gate.is_some())
            .finish()
    }
}

impl<B: Binding> HeldSpawner<B> {
    /// A spawner holding tasks at `gate`, when given.
    #[must_use]
    pub const fn new(gate: Option<SpawnGate<B>>) -> Self {
        Self { gate }
    }
}

impl<B: Binding> Grain for HeldSpawner<B> {
    type Interface = SpawnApi<LocalTask>;
    type Error = teatro_silo::Refused;
}

impl<B: Binding> Pinned for HeldSpawner<B> {}

impl<B, S> Handle<teatro::system::Spawn<LocalTask>, Cx<S, SpawnApi<LocalTask>>> for HeldSpawner<B>
where
    B: Binding + SpawnLocal,
    S: Silo<Binding = B>,
{
    async fn handle(
        &mut self,
        teatro::system::Spawn(task): teatro::system::Spawn<LocalTask>,
        cx: &mut Cx<S, SpawnApi<LocalTask>>,
    ) -> Result<(), teatro_silo::Refused> {
        if let Some(gate) = &mut self.gate
            && B::Channels::try_recv(&mut gate.holds).is_some()
        {
            let _test_gone = B::Channels::try_send(&gate.entered, ());
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        cx.silo()
            .binding()
            .offer_local(task)
            .await
            .map_err(|_task| teatro_silo::Refused)
    }
}

/// Where the reader of a frame tells its sender whether the silo took it,
/// or why not, with the reply to the call in it when it answers with that.
pub type KitReceipt<B> =
    <<B as Binding>::Channels as Channels>::Sender<Result<Option<Box<KitFrame>>, Declined>>;

/// A frame on its way to one silo of the suite's cluster.
pub type KitWired = Receive<Vec<u8>, KitPeer>;

/// Frames on their way to one silo of the suite's cluster, each with where
/// its reader tells whether the silo took it.
pub type KitFrames<B> = <<B as Binding>::Channels as Channels>::Sender<(KitWired, KitReceipt<B>)>;

/// Where a test decides whether a [`KitLink`] that holds a request frame
/// takes it: `true` takes it, and `false` or dropping the sender refuses it.
pub type KitDecision<B> = <<B as Binding>::Channels as Channels>::Sender<bool>;

/// Where a [`KitLink`] that holds requests tells, for each call or one-way
/// frame, where to decide whether it takes the frame.
pub type KitHold<B> = <<B as Binding>::Channels as Channels>::Sender<KitDecision<B>>;

/// A silo's links to its peers: each frame goes straight into the channel
/// its peer's reader task drains, and the link settles it once the reader
/// tells whether the peer took it.
#[derive(teatro::Dispatch)]
pub struct KitLink<B: Binding> {
    pub(crate) me: KitPeer,
    pub(crate) peers: Vec<(KitPeer, KitFrames<B>)>,
    hold: Option<KitHold<B>>,
    every: bool,
}

impl<B: Binding> fmt::Debug for KitLink<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KitLink")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Grain for KitLink<B> {
    type Interface = LinkApi<Vec<u8>, KitPeer>;
    type Error = Infallible;
}

impl<B: Binding> Pinned for KitLink<B> {}

impl<B: Binding> KitLink<B> {
    /// The links of silo `me`, reaching each peer through its channel.
    #[must_use]
    pub const fn new(me: KitPeer, peers: Vec<(KitPeer, KitFrames<B>)>) -> Self {
        Self {
            me,
            peers,
            hold: None,
            every: false,
        }
    }

    /// These links, holding each call and one-way frame until the test
    /// decides at `hold` whether they take it.
    #[must_use]
    pub fn holding(self, hold: KitHold<B>) -> Self {
        Self {
            hold: Some(hold),
            ..self
        }
    }

    /// These links, holding each call and one-way frame until the test
    /// decides at `hold` whether they take it, and when `every`, every
    /// other frame too, replies included, as a test that cuts the silo off
    /// at some point does.
    #[must_use]
    pub fn severing(self, hold: KitHold<B>, every: bool) -> Self {
        Self {
            hold: Some(hold),
            every,
            ..self
        }
    }

    /// Send `frame` from `from` down `wire`, and return where its reader
    /// tells whether the peer took it, and the frame to settle.
    pub(crate) fn transmit(
        from: KitPeer,
        wire: Option<&KitFrames<B>>,
        frame: Frame<Vec<u8>, KitPeer>,
    ) -> Result<(KitAnswer<B>, KitFrame), Refused> {
        let wire = wire.ok_or(Refused)?;
        let (receipt, answer) = B::Channels::channel(Capacity::ONE);
        let kept = frame.clone();
        B::Channels::try_send(wire, (Receive { from, frame }, receipt)).map_err(|_| Refused)?;
        Ok((answer, kept))
    }
}

/// A frame between the suite's silos.
pub type KitFrame = Frame<Vec<u8>, KitPeer>;

/// Where a [`KitLink`] hears whether the peer took a frame, or why not, and
/// gets the reply that the peer answers with.
pub(crate) type KitAnswer<B> =
    <<B as Binding>::Channels as Channels>::Receiver<Result<Option<Box<KitFrame>>, Declined>>;

/// The reply that the reader of a frame answered on `answer` with, or how the
/// frame fared.
pub(crate) async fn kit_answered<B: Binding>(
    mut answer: KitAnswer<B>,
) -> Result<Box<KitFrame>, Fate> {
    match B::Channels::recv(&mut answer).await {
        Some(Ok(reply)) => reply.ok_or(Fate::Arrived),
        Some(Err(Declined::Busy)) => Err(Fate::Declined),
        Some(Err(Declined::Full)) => Err(Fate::Full),
        Some(Err(Declined::Fenced(lapse_in))) => Err(Fate::Fenced(lapse_in)),
        Some(Err(Declined::Unknown)) | None => Err(Fate::Unknown),
    }
}

/// How a [`KitLink`] on silo `S` settles a frame it took, as the flavour of
/// `S` starts tasks.
pub trait Settles<S>: Flavor
where
    S: Silo<Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
{
    /// Settle `kept`, sent to `to`, as `answer` tells, in a task of its own,
    /// and tell whether the binding took the task.
    fn settle(
        silo: &SiloHandle<S>,
        to: KitPeer,
        kept: KitFrame,
        answer: KitAnswer<S::Binding>,
    ) -> impl Future<Output = bool>;
}

duplicate! {
    [
        flavor spawn_trait offer_method settle_method answered_method shared_bounds;
        [Local] [SpawnLocal] [offer_local] [settle_local] [settle_answered_local] [];
        [Shared] [Spawn] [offer] [settle] [settle_answered] [
            S: SharedSilo,
            S::Binding: Sync,
            <S::Binding as Binding>::Channels: SendChannels,
            KitAnswer<S::Binding>: Send,
        ];
    ]
    impl<S> Settles<S> for flavor
    where
        S: Silo<Binding: spawn_trait, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
        shared_bounds
    {
        fn settle(
            silo: &SiloHandle<S>,
            to: KitPeer,
            kept: KitFrame,
            answer: KitAnswer<S::Binding>,
        ) -> impl Future<Output = bool> {
            let started = silo.binding().now();
            let client = Client::new(silo);
            let held = silo.clone();
            let settled = Box::pin(async move {
                match kit_answered::<S::Binding>(answer).await {
                    Ok(reply) => client.answered_method(to, kept, *reply).await,
                    Err(fate) => {
                        let elapsed = held.binding().now().saturating_sub(started);
                        client.settle_method(to, kept, fate, elapsed).await;
                    }
                }
            });
            async move { silo.binding().offer_method(settled).await.is_ok() }
        }
    }
}

impl<B, S> Handle<Transmit<Vec<u8>, KitPeer>, Cx<S, LinkApi<Vec<u8>, KitPeer>>> for KitLink<B>
where
    B: Binding,
    S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
    S::Flavor: Settles<S>,
{
    fn handle(
        &mut self,
        Transmit(frame): Transmit<Vec<u8>, KitPeer>,
        cx: &mut Cx<S, LinkApi<Vec<u8>, KitPeer>>,
    ) -> impl Future<Output = Result<Result<(), Refused>, Infallible>> {
        let silo = cx.silo_handle();
        let to = *cx.id().key();
        let from = self.me;
        let wire = self
            .peers
            .iter()
            .find(|(peer, _)| *peer == to)
            .map(|(_, wire)| wire.clone());
        let held = self
            .hold
            .as_ref()
            .filter(|_| self.every || matches!(frame.header.kind, Kind::Call(_) | Kind::Send))
            .map(|hold| {
                let (decide, decided) = B::Channels::channel(Capacity::ONE);
                let _test_gone = B::Channels::try_send(hold, decide);
                decided
            });
        async move {
            if let Some(mut decided) = held
                && B::Channels::recv(&mut decided).await != Some(true)
            {
                return Ok(Err(Refused));
            }
            let (answer, kept) = match Self::transmit(from, wire.as_ref(), frame) {
                Ok(sent) => sent,
                Err(refused) => return Ok(Err(refused)),
            };
            let taken = <S::Flavor as Settles<S>>::settle(&silo, to, kept, answer).await;
            Ok(taken.then_some(()).ok_or(Refused))
        }
    }
}

/// A call or one-way frame [`WideLink`] holds.
pub(crate) struct HeldSend<B: Binding> {
    /// The encoded key of the frame's grain.
    pub(crate) key: Vec<u8>,
    /// The encoded message.
    pub(crate) payload: Vec<u8>,
    /// Where the test decides whether the link takes the frame.
    pub(crate) decide: KitDecision<B>,
}

/// A [`KitLink`] that holds any number of calls and one-way frames at once,
/// each until the test decides whether it takes it.
#[derive(teatro::Dispatch)]
#[dispatch(reads)]
pub(crate) struct WideLink<B: Binding> {
    pub(crate) link: KitLink<B>,
    pub(crate) hold: <B::Channels as Channels>::Sender<HeldSend<B>>,
}

impl<B: Binding> Grain for WideLink<B> {
    type Interface = LinkApi<Vec<u8>, KitPeer>;
    type Error = Infallible;
}

impl<B: Binding> Pinned for WideLink<B> {}

impl<B, S> Query<Transmit<Vec<u8>, KitPeer>, Cx<S, LinkApi<Vec<u8>, KitPeer>>> for WideLink<B>
where
    B: Binding,
    S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
    S::Flavor: Settles<S>,
{
    async fn query(
        &self,
        Transmit(frame): Transmit<Vec<u8>, KitPeer>,
        cx: &mut Cx<S, LinkApi<Vec<u8>, KitPeer>>,
    ) -> Result<Result<(), Refused>, Infallible> {
        if matches!(frame.header.kind, Kind::Call(_) | Kind::Send) {
            let (decide, mut decided) = B::Channels::channel(Capacity::ONE);
            let held = HeldSend {
                key: frame.key.clone(),
                payload: frame.payload.clone(),
                decide,
            };
            let _test_gone = B::Channels::try_send(&self.hold, held);
            if B::Channels::recv(&mut decided).await != Some(true) {
                return Ok(Err(Refused));
            }
        }
        let mut link = KitLink::<B>::new(self.link.me, self.link.peers.clone());
        Handle::handle(&mut link, Transmit(frame), cx).await
    }
}

/// A [`KitLink`] that passes each one-way frame on to its peer and then fails
/// its turn, so that its silo never hears whether it took the frame.
#[derive(teatro::Dispatch)]
pub(crate) struct FailingLink<B: Binding> {
    pub(crate) link: KitLink<B>,
    /// Told of each one-way frame the link is handed.
    pub(crate) seen: <B::Channels as Channels>::Sender<()>,
}

impl<B: Binding> Grain for FailingLink<B> {
    type Interface = LinkApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for FailingLink<B> {}

impl<B, S> Handle<Transmit<Vec<u8>, KitPeer>, Cx<S, LinkApi<Vec<u8>, KitPeer>>> for FailingLink<B>
where
    B: Binding,
    S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>>,
    S::Flavor: Settles<S>,
{
    async fn handle(
        &mut self,
        Transmit(frame): Transmit<Vec<u8>, KitPeer>,
        cx: &mut Cx<S, LinkApi<Vec<u8>, KitPeer>>,
    ) -> Result<Result<(), Refused>, NoReply> {
        let one_way = frame.header.kind == Kind::Send;
        if one_way {
            let _test_gone = B::Channels::try_send(&self.seen, ());
        }
        match Handle::handle(&mut self.link, Transmit(frame), cx).await {
            Ok(Ok(())) if one_way => Err(NoReply),
            Ok(answer) => Ok(answer),
        }
    }
}
