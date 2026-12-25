//! A link that finds grains by their names, in memory.
//!
//! [`Exchange`] plays the transport: one pinned grain the silos of a cluster
//! share, which keeps who listens for what and picks, frame by frame, one
//! member of the listeners, as a queue group does. [`NamedLink`] is the link of
//! one silo: it asks the exchange where a frame goes and puts it into the
//! channel of that peer, as [`KitLink`](crate::KitLink) does.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::mem;

use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Receives;
use teatro::SiloOnly;
use teatro::runtime::Fingerprint;
use teatro::system::Address;
use teatro::system::Cease;
use teatro::system::Fate;
use teatro::system::GrainLinkApi;
use teatro::system::Kind;
use teatro::system::Listen;
use teatro::system::Receive;
use teatro::system::Refused;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Cx;
use teatro_silo::LocalTask;
use teatro_silo::Route;
use teatro_silo::Silo;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;

use super::claims::KitPeer;
use super::links::KitFrames;
use super::links::kit_answered;

/// The transport behind the [`NamedLink`]s of a cluster.
#[teatro::interface(name = "kit.names", version = 1, key = (), placement = SiloOnly)]
pub(crate) trait ExchangeApi {
    #[accepts]
    #[silo_only]
    fn change(_: Change);
    #[accepts]
    #[silo_only]
    fn post(_: Post);
    #[accepts]
    #[silo_only]
    fn settled(_: Settled);
    #[accepts]
    #[silo_only]
    fn rig(_: Rig);
    #[accepts]
    #[silo_only]
    fn listeners(_: Listeners);
    #[accepts]
    #[silo_only]
    fn hushed(_: Hushed);
    #[accepts]
    #[silo_only]
    fn log(_: Log);
}

/// A silo starts or stops listening.
#[derive(Debug, Clone, Message)]
#[message(name = "kit.names.change", reply = ())]
pub(crate) struct Change {
    peer: KitPeer,
    listen: bool,
    interface: Fingerprint,
    key: Vec<u8>,
}

/// A silo sends a frame to a grain by its name: where does it go?
#[derive(Debug, Clone, Message)]
#[message(name = "kit.names.post", reply = Verdict)]
pub(crate) struct Post {
    from: KitPeer,
    interface: Fingerprint,
    key: Vec<u8>,
    kind: Kind,
}

/// What became of a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// It goes to `peer`, whose receipt the link keeps back until the test
    /// lets it go when `held`.
    To { peer: KitPeer, held: bool },
    /// It goes to this peer, and the link then ends its turn without an
    /// answer: the silo cannot know that it left.
    Unanswered(KitPeer),
    /// Nobody listens.
    Nobody,
    /// The link refuses it.
    Refused,
    /// It leaves and is never heard of: it was dropped, or `peer` hangs.
    Swallowed { peer: Option<KitPeer> },
}

/// A link heard what became of a frame it took.
#[derive(Debug, Clone, Message)]
#[message(name = "kit.names.settled", reply = ())]
pub(crate) struct Settled {
    from: KitPeer,
    by: Option<KitPeer>,
    fate: Fate,
}

/// How the test makes the transport misbehave.
#[derive(Debug, Clone, Message)]
#[message(name = "kit.names.rig", reply = ())]
pub(crate) enum Rig {
    /// While `true`, no [`Listen`] or [`Cease`] takes effect; on `false`
    /// those held do, in the order they came.
    Delay(bool),
    /// The silo hangs: it stays subscribed, what it says of its
    /// subscriptions is ignored, and frames to it are never answered.
    Hush(KitPeer),
    /// The connection of the silo is gone, and its subscriptions with it.
    Cut(KitPeer),
    /// The silo is still listed for the grain, as when its [`Cease`] did not
    /// spread.
    Linger(KitPeer, Fingerprint, Vec<u8>),
    /// The next frame that finds the silo listening goes to it.
    Aim(KitPeer),
    /// Drop the next frames in silence.
    Lose(usize),
    /// Refuse the next frames.
    Refuse(usize),
    /// Hand over the next frames that somebody listens for, but give the silo
    /// that sends them no answer.
    DropAnswers(usize),
    /// While `true`, the receipt of each frame is held back.
    HoldReceipts(bool),
}

/// Who listens for a grain.
#[derive(Debug, Clone, Message)]
#[message(name = "kit.names.listeners", reply = Vec<KitPeer>)]
pub(crate) struct Listeners {
    pub(crate) interface: Fingerprint,
    pub(crate) key: Vec<u8>,
}

/// Whether the silo hangs.
#[derive(Debug, Clone, Copy, Message)]
#[message(name = "kit.names.hushed", reply = bool)]
pub(crate) struct Hushed(pub(crate) KitPeer);

/// Take what the exchange saw since it was last asked.
#[derive(Debug, Clone, Copy, Message)]
#[message(name = "kit.names.log", reply = Vec<Seen>)]
pub(crate) struct Log;

/// Something the exchange saw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Seen {
    /// A frame sent by name.
    Posted {
        from: KitPeer,
        interface: Fingerprint,
        kind: Kind,
        verdict: Verdict,
    },
    /// The fate a link settled a frame with.
    Settled {
        from: KitPeer,
        by: Option<KitPeer>,
        fate: Fate,
    },
}

/// The state of the transport.
#[derive(Debug, Default, teatro::Dispatch)]
pub(crate) struct Exchange {
    listening: Vec<(KitPeer, Fingerprint, Vec<u8>)>,
    delayed: bool,
    held: Vec<Change>,
    hushed: Vec<KitPeer>,
    aim: Option<KitPeer>,
    lose: usize,
    refuse: usize,
    drop_answers: usize,
    hold_receipts: bool,
    /// Counts the frames that had listeners, to take them in turn.
    turn: usize,
    seen: Vec<Seen>,
}

impl Exchange {
    fn apply(&mut self, change: Change) {
        if self.hushed.contains(&change.peer) {
            return;
        }
        let Change {
            peer,
            listen,
            interface,
            key,
        } = change;
        let entry = (peer, interface, key);
        self.listening.retain(|held| *held != entry);
        if listen {
            self.listening.push(entry);
        }
    }

    fn listening_for(&self, interface: Fingerprint, key: &[u8]) -> Vec<KitPeer> {
        let mut peers: Vec<KitPeer> = self
            .listening
            .iter()
            .filter(|(_, at, held)| *at == interface && held == key)
            .map(|(peer, ..)| *peer)
            .collect();
        peers.sort_unstable();
        peers.dedup();
        peers
    }

    fn pick(&mut self, interface: Fingerprint, key: &[u8]) -> Verdict {
        if self.refuse > 0 {
            self.refuse -= 1;
            return Verdict::Refused;
        }
        if self.lose > 0 {
            self.lose -= 1;
            return Verdict::Swallowed { peer: None };
        }
        let peers = self.listening_for(interface, key);
        let aimed = self.aim.filter(|aim| peers.contains(aim));
        let next = self.turn.checked_rem(peers.len()).map(|at| peers[at]);
        let Some(peer) = aimed.or(next) else {
            return Verdict::Nobody;
        };
        if aimed.is_some() {
            self.aim = None;
        }
        self.turn += 1;
        if self.hushed.contains(&peer) {
            Verdict::Swallowed { peer: Some(peer) }
        } else if self.drop_answers > 0 {
            self.drop_answers -= 1;
            Verdict::Unanswered(peer)
        } else {
            Verdict::To {
                peer,
                held: self.hold_receipts,
            }
        }
    }
}

impl Grain for Exchange {
    type Interface = ExchangeApi;
    type Error = Infallible;
}

impl Pinned for Exchange {}

impl<C> Handle<Change, C> for Exchange {
    fn handle(
        &mut self,
        change: Change,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> {
        if self.delayed {
            self.held.push(change);
        } else {
            self.apply(change);
        }
        ready(Ok(()))
    }
}

impl<C> Handle<Post, C> for Exchange {
    fn handle(
        &mut self,
        Post {
            from,
            interface,
            key,
            kind,
        }: Post,
        _: &mut C,
    ) -> impl Future<Output = Result<Verdict, Infallible>> {
        let verdict = self.pick(interface, &key);
        self.seen.push(Seen::Posted {
            from,
            interface,
            kind,
            verdict,
        });
        ready(Ok(verdict))
    }
}

impl<C> Handle<Settled, C> for Exchange {
    fn handle(
        &mut self,
        Settled { from, by, fate }: Settled,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> {
        self.seen.push(Seen::Settled { from, by, fate });
        ready(Ok(()))
    }
}

impl<C> Handle<Rig, C> for Exchange {
    fn handle(&mut self, rig: Rig, _: &mut C) -> impl Future<Output = Result<(), Infallible>> {
        match rig {
            Rig::Delay(delayed) => {
                self.delayed = delayed;
                if !delayed {
                    for change in mem::take(&mut self.held) {
                        self.apply(change);
                    }
                }
            }
            Rig::Hush(peer) => self.hushed.push(peer),
            Rig::Cut(peer) => {
                self.listening.retain(|(at, ..)| *at != peer);
                self.hushed.push(peer);
            }
            Rig::Linger(peer, interface, key) => {
                self.listening.push((peer, interface, key));
            }
            Rig::Aim(peer) => self.aim = Some(peer),
            Rig::Lose(frames) => self.lose = frames,
            Rig::Refuse(frames) => self.refuse = frames,
            Rig::DropAnswers(frames) => self.drop_answers = frames,
            Rig::HoldReceipts(held) => self.hold_receipts = held,
        }
        ready(Ok(()))
    }
}

impl<C> Handle<Listeners, C> for Exchange {
    fn handle(
        &mut self,
        Listeners { interface, key }: Listeners,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<KitPeer>, Infallible>> {
        ready(Ok(self.listening_for(interface, &key)))
    }
}

impl<C> Handle<Hushed, C> for Exchange {
    fn handle(
        &mut self,
        Hushed(peer): Hushed,
        _: &mut C,
    ) -> impl Future<Output = Result<bool, Infallible>> {
        ready(Ok(self.hushed.contains(&peer)))
    }
}

impl<C> Handle<Log, C> for Exchange {
    fn handle(
        &mut self,
        Log: Log,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<Seen>, Infallible>> {
        ready(Ok(mem::take(&mut self.seen)))
    }
}

/// Ask the exchange `msg` from `silo`.
pub(crate) async fn ask_exchange<S, M>(silo: &SiloHandle<S>, msg: M) -> M::Reply
where
    S: Route<ExchangeApi>,
    ExchangeApi: Receives<M>,
    M: Message<Reply: Send>,
{
    let exchange = GrainId::<ExchangeApi>::new(());
    let Ok(asked) = Client::new(silo).request_local(&exchange, msg).await else {
        unreachable!("the exchange's mailbox is unbounded");
    };
    let Ok(answer) = asked.reply().await else {
        unreachable!("the exchange answers all it is asked");
    };
    answer
}

/// Where a [`NamedLink`] whose receipts are held tells how to let one go:
/// drop or send on what comes.
pub(crate) type HeldReceipts<B> = <<B as Binding>::Channels as Channels>::Sender<
    <<B as Binding>::Channels as Channels>::Sender<()>,
>;

/// The link from one silo to grains by their names.
#[derive(teatro::Dispatch)]
pub(crate) struct NamedLink<B: Binding> {
    pub(crate) me: KitPeer,
    pub(crate) peers: Vec<(KitPeer, KitFrames<B>)>,
    pub(crate) held: HeldReceipts<B>,
}

impl<B: Binding> fmt::Debug for NamedLink<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NamedLink")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Grain for NamedLink<B> {
    type Interface = GrainLinkApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for NamedLink<B> {}

impl<B, S> Handle<Listen<Vec<u8>>, Cx<S, GrainLinkApi<Vec<u8>, KitPeer>>> for NamedLink<B>
where
    B: Binding,
    S: Silo<Binding = B> + Route<ExchangeApi>,
{
    async fn handle(
        &mut self,
        Listen { interface, key }: Listen<Vec<u8>>,
        cx: &mut Cx<S, GrainLinkApi<Vec<u8>, KitPeer>>,
    ) -> Result<(), NoReply> {
        let change = Change {
            peer: self.me,
            listen: true,
            interface,
            key,
        };
        ask_exchange(&cx.silo_handle(), change).await;
        Ok(())
    }
}

impl<B, S> Handle<Cease<Vec<u8>>, Cx<S, GrainLinkApi<Vec<u8>, KitPeer>>> for NamedLink<B>
where
    B: Binding,
    S: Silo<Binding = B> + Route<ExchangeApi>,
{
    async fn handle(
        &mut self,
        Cease { interface, key }: Cease<Vec<u8>>,
        cx: &mut Cx<S, GrainLinkApi<Vec<u8>, KitPeer>>,
    ) -> Result<(), NoReply> {
        let change = Change {
            peer: self.me,
            listen: false,
            interface,
            key,
        };
        ask_exchange(&cx.silo_handle(), change).await;
        Ok(())
    }
}

impl<B, S> Handle<Address<Vec<u8>, KitPeer>, Cx<S, GrainLinkApi<Vec<u8>, KitPeer>>> for NamedLink<B>
where
    B: Binding + SpawnLocal,
    S: Silo<Binding = B, Cluster: Cluster<Buffer = Vec<u8>, Peer = KitPeer>> + Route<ExchangeApi>,
{
    async fn handle(
        &mut self,
        Address(frame): Address<Vec<u8>, KitPeer>,
        cx: &mut Cx<S, GrainLinkApi<Vec<u8>, KitPeer>>,
    ) -> Result<Result<(), Refused>, NoReply> {
        let silo = cx.silo_handle();
        let from = self.me;
        let post = Post {
            from,
            interface: frame.header.interface,
            key: frame.key.clone(),
            kind: frame.header.kind,
        };
        let verdict = ask_exchange(&silo, post).await;
        let kept = frame.clone();
        let mut answer = None;
        let mut release = None;
        match verdict {
            Verdict::Refused => return Ok(Err(Refused)),
            Verdict::Unanswered(peer) => {
                if let Some((_, wire)) = self.peers.iter().find(|(at, _)| *at == peer) {
                    let (receipt, _unread) = B::Channels::channel(Capacity::ONE);
                    let _holder_gone =
                        B::Channels::try_send(wire, (Receive { from, frame }, receipt));
                }
                return Err(NoReply);
            }
            Verdict::Nobody | Verdict::Swallowed { .. } => {}
            Verdict::To { peer, held } => {
                let Some((_, wire)) = self.peers.iter().find(|(at, _)| *at == peer) else {
                    return Ok(Err(Refused));
                };
                let (receipt, answered) = B::Channels::channel(Capacity::ONE);
                if B::Channels::try_send(wire, (Receive { from, frame }, receipt)).is_err() {
                    return Ok(Err(Refused));
                }
                answer = Some(answered);
                if held {
                    let (let_go, released) = B::Channels::channel(Capacity::ONE);
                    let _test_gone = B::Channels::try_send(&self.held, let_go);
                    release = Some(released);
                }
            }
        }
        let started = silo.binding().now();
        let held = silo.clone();
        let settled: LocalTask = Box::pin(async move {
            let (by, fate) = match (verdict, answer) {
                (Verdict::To { peer, .. }, Some(answer)) => {
                    // No reader of a frame by name answers it with a reply.
                    let answered = kit_answered::<B>(answer).await;
                    let fate = answered.err().unwrap_or(Fate::Arrived);
                    let by = (fate != Fate::Unknown).then_some(peer);
                    (by, fate)
                }
                (Verdict::Nobody, _) => (None, Fate::Gone),
                _ => (None, Fate::Unknown),
            };
            if let Some(mut released) = release {
                let _let_go_or_dropped = B::Channels::recv(&mut released).await;
            }
            ask_exchange(&held, Settled { from, by, fate }).await;
            let elapsed = held.binding().now().saturating_sub(started);
            Client::new(&held)
                .settle_addressed_local(kept, by, fate, elapsed)
                .await;
        });
        let settling = silo.binding().offer_local(settled).await;
        Ok(settling.map_err(|_task| Refused))
    }
}
