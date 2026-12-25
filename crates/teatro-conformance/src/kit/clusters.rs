//! The clusters the scenarios run on.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::system::Locate;
use teatro::system::Located;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::LocalTask;
use teatro_silo::Loss;
use teatro_silo::Running;
use teatro_silo::Silo as _;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::Undeliverable;

use crate::Add;
use crate::Bump;
use crate::CounterApi;
use crate::CounterReminders;
use crate::Ear;
use crate::FENCE_MARGIN;
#[cfg(doc)]
use crate::GONE;
use crate::Harness;
use crate::HeldSend;
use crate::Holding;
use crate::Joint;
use crate::Kit;
use crate::KitDecision;
use crate::KitFrames;
use crate::KitHold;
use crate::KitInbox;
use crate::KitPeer;
use crate::LEFT;
use crate::MemberGates;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Role;
use crate::SaveGate;
use crate::SpawnGate;
use crate::Steer;
#[cfg(doc)]
use crate::THIRD;
#[cfg(doc)]
use crate::Tallies;
use crate::TallyApi;
use crate::TickLayout;
use crate::Tight;
use crate::Tuning;
use crate::Wires;
use crate::count;
use crate::counter_key;
use crate::directory;
use crate::started;

/// The counter that counts the frames the suite's silos dropped for
/// having been forwarded too often.
pub const LOST: u32 = 99;

/// The counter that counts the frames the suite's silos dropped for
/// failing to decode them.
pub const UNDECODABLE: u32 = 98;

/// The counter that counts the frames the suite's silos dropped for being
/// of an interface they do not serve to other silos.
pub const UNSERVED: u32 = 97;

/// The counter that counts the frames the suite's silos dropped because
/// the silo holding their grain never received them.
pub const NEVER_RECEIVED: u32 = 96;

/// The counter that counts the frames the suite's silos dropped because
/// their grain had no room for them until their deadline, or could not take
/// them for another reason: [`FULL`] tells the two apart.
pub const REFUSED: u32 = 95;

/// The tally of each silo that counts the messages it gave up because the
/// silo holding their grain was fenced and nobody took the grain over in
/// time: a fenced silo itself counts them, so a [`Tallies`] grain keeps
/// them rather than a counter.
pub const FENCED: u32 = 94;

/// The tally of each silo that counts the messages it gave up because no
/// silo hosted their grain for a drain in time, kept as [`FENCED`] is.
pub const LOST_TO_DRAIN: u32 = 93;

/// The tally of each silo that counts those of the messages in [`REFUSED`] that
/// their grain was full for, kept as [`FENCED`] is.
pub const FULL: u32 = 92;

/// Count every frame dropped for having been forwarded too often in counter
/// [`LOST`], for failing to decode in [`UNDECODABLE`], for an interface the
/// silo does not serve in [`UNSERVED`], for never reaching the silo
/// holding its grain in [`NEVER_RECEIVED`], and for finding its grain full or
/// being refused for another reason in [`REFUSED`]; tally every message given
/// up for a full grain in [`FULL`], for a fence in [`FENCED`], and for a drain
/// in [`LOST_TO_DRAIN`].
pub(crate) fn lost<B: Binding + SpawnLocal>(
    silo: &SiloHandle<Kit<B>>,
    undeliverable: &Undeliverable<KitPeer>,
) {
    let tally = match undeliverable.loss {
        Loss::Forwarded => LOST,
        Loss::Undecodable => UNDECODABLE,
        Loss::Unserved => UNSERVED,
        Loss::Lost => NEVER_RECEIVED,
        Loss::Refused | Loss::Full => REFUSED,
        Loss::Unreachable | Loss::Held => return,
        Loss::Fenced => return tallied(silo, FENCED),
        Loss::Drained => return tallied(silo, LOST_TO_DRAIN),
    };
    let full = undeliverable.loss == Loss::Full;
    let client = Client::new(silo);
    let counted: LocalTask = Box::pin(async move {
        if full {
            let _uncounted = client
                .post_local(&GrainId::<TallyApi>::new(FULL), Bump)
                .await;
        }
        let _uncounted = client
            .post_local(&GrainId::<CounterApi>::new(tally), Add(1))
            .await;
    });
    let _refused = silo.binding().spawn_local(counted);
}

/// Count one more in `tally` of `silo`.
pub(crate) fn tallied<B: Binding + SpawnLocal>(silo: &SiloHandle<Kit<B>>, tally: u32) {
    let client = Client::new(silo);
    let tallied: LocalTask = Box::pin(async move {
        let _uncounted = client
            .post_local(&GrainId::<TallyApi>::new(tally), Bump)
            .await;
    });
    let _refused = silo.binding().spawn_local(tallied);
}

/// The suite's two-silo cluster on `binding`, started: [`LEFT`] and
/// [`RIGHT`] share stores and a directory, and reach each other through
/// channels.
pub(crate) fn cluster<H: Harness>(
    binding: H::Binding,
    left: Role,
    right: Role,
    idle: Option<Duration>,
) -> Both<H::Binding> {
    let (left, right, _) =
        draining_cluster::<H>(binding, left, right, idle, ClusterConfig::default());
    (left, right)
}

/// The suite's two silos.
pub(crate) type Both<B> = (SiloHandle<Kit<B>>, SiloHandle<Kit<B>>);

/// The suite's two silos, and the handle that drains [`RIGHT`].
pub(crate) type Pair<B> = (SiloHandle<Kit<B>>, SiloHandle<Kit<B>>, Running<Kit<B>>);

/// [`cluster`], keeping the handle that drains [`RIGHT`].
pub(crate) fn draining_cluster<H: Harness>(
    binding: H::Binding,
    left: Role,
    right: Role,
    idle: Option<Duration>,
    config: ClusterConfig,
) -> Pair<H::Binding> {
    tuned_cluster::<H>(
        binding,
        (left, right),
        idle,
        config,
        Tuning::LOOSE,
        None,
        None,
    )
}

/// [`draining_cluster`], each counter's mailbox holding `mailbox` requests.
pub(crate) fn tight_cluster<H: Harness>(
    binding: H::Binding,
    left: Role,
    right: Role,
    idle: Option<Duration>,
    config: ClusterConfig,
    mailbox: Capacity,
) -> Pair<H::Binding> {
    let tuning = Tuning {
        tight: Tight {
            mailbox,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    tuned_cluster::<H>(binding, (left, right), idle, config, tuning, None, None)
}

/// [`draining_cluster`], with the silos tuned as `tuning` says, the
/// counters' store holding saves at `saves`, and the links of [`LEFT`]
/// holding its calls at `hold`, when given.
pub(crate) fn tuned_cluster<H: Harness>(
    binding: H::Binding,
    roles: (Role, Role),
    idle: Option<Duration>,
    config: ClusterConfig,
    tuning: Tuning,
    saves: Option<SaveGate<H::Binding>>,
    hold: Option<KitHold<H::Binding>>,
) -> Pair<H::Binding> {
    let gates = (saves, (hold, None), None, None, None);
    steered_cluster::<H>(binding, roles, idle, config, tuning, gates)
}

/// The gates of [`steered_cluster`]: where the counters' store holds saves,
/// where the links of [`LEFT`] hold its calls and one-way frames, then
/// where those of [`RIGHT`] hold every frame, how [`RIGHT`] reads the
/// frames from [`LEFT`], where the directory of [`RIGHT`] holds claims, and
/// where the spawner of [`RIGHT`] holds tasks, each when given.
pub(crate) type Gates<B, L = KitHold<B>> = (
    Option<SaveGate<B>>,
    (Option<L>, Option<L>),
    Option<Steer<B>>,
    Option<SaveGate<B>>,
    Option<SpawnGate<B>>,
);

/// [`tuned_cluster`], [`RIGHT`] also reading the frames from [`LEFT`] as the
/// steer of `gates` says, when given.
pub(crate) fn steered_cluster<H: Harness>(
    binding: H::Binding,
    roles: (Role, Role),
    idle: Option<Duration>,
    config: ClusterConfig,
    tuning: Tuning,
    gates: Gates<H::Binding>,
) -> Pair<H::Binding> {
    wired_cluster::<H>(
        binding,
        roles,
        idle,
        config,
        tuning,
        gates,
        (None, None, |_| {}),
    )
    .0
}

/// What comes with a [`wired_cluster`]: the wires to [`THIRD`], who else
/// hears of what [`RIGHT`] gives up, and what else is registered with it.
pub(crate) type Beside<B, P> = (Option<KitFrames<B>>, Option<Ear<B>>, P);

/// [`steered_cluster`], its silos also reaching [`THIRD`] through `third`,
/// when given, `ear` hearing of what [`RIGHT`] gives up, `prepare`
/// registering what else runs with it, and the
/// wires another silo reaches them through.
pub(crate) fn wired_cluster<H: Harness>(
    binding: H::Binding,
    (left, right): (Role, Role),
    idle: Option<Duration>,
    config: ClusterConfig,
    tuning: Tuning,
    (saves, (hold, right_hold), steer, claims, spawns): Gates<H::Binding>,
    joining: Beside<H::Binding, impl FnOnce(&mut Boot<Kit<H::Binding>>)>,
) -> (Pair<H::Binding>, Wires<H::Binding>) {
    let holds = (
        hold.map(|hold| Holding::InTurn(hold, false)),
        right_hold.map(|hold| Holding::InTurn(hold, true)),
    );
    let gates = (saves, holds, steer, claims, spawns);
    linked_cluster::<H>(binding, (left, right), idle, config, tuning, gates, joining)
}

/// [`wired_cluster`], the links of its silos holding frames as `gates` says.
pub(crate) fn linked_cluster<H: Harness>(
    binding: H::Binding,
    (left, right): (Role, Role),
    idle: Option<Duration>,
    config: ClusterConfig,
    tuning: Tuning,
    (saves, (hold, right_hold), steer, claims, spawns): Gates<H::Binding, Holding<H::Binding>>,
    (third, ear, prepare): Beside<H::Binding, impl FnOnce(&mut Boot<Kit<H::Binding>>)>,
) -> (Pair<H::Binding>, Wires<H::Binding>) {
    let (to_left, left_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_right, right_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let wires = Wires {
        left: to_left,
        right: to_right,
        third,
    };
    let joint = Joint {
        wires: &wires,
        seed: H::seed(),
        config,
        tuning,
        hold,
        source: None,
    };
    let (l, left_boot) = Kit::member(
        binding.clone(),
        LEFT,
        left,
        idle,
        None,
        &joint,
        (saves, None, None, None, None),
    );
    let joint = Joint {
        hold: right_hold,
        ..joint
    };
    let gates = (None, claims, spawns, ear, None);
    let (r, mut right_boot) = Kit::member(binding, RIGHT, right, idle, Some(&l), &joint, gates);
    prepare(&mut right_boot);
    let left = started(left_boot.start(l)).handle();
    let running = started(right_boot.start(r));
    let right = running.handle();
    Kit::read(&left, left_frames, None);
    Kit::read(&right, right_frames, steer);
    ((left, right, running), wires)
}

/// How the links of the two silos of a [`SourcedCluster`] hold frames, first
/// those of [`LEFT`].
type Holds<B> = (Option<Holding<B>>, Option<Holding<B>>);

/// The suite's two silos, both hosting counters and the grains of
/// [`Ticks`](crate::Ticks) laid out as [`TickLayout::Sourced`].
pub(crate) struct SourcedCluster<B: Binding> {
    pub(crate) left: SiloHandle<Kit<B>>,
    pub(crate) right: SiloHandle<Kit<B>>,
    /// Drains [`RIGHT`]. [`LEFT`] holds the claims and the stores, so it is
    /// never drained.
    pub(crate) running: Running<Kit<B>>,
    /// The items published on either silo, each with its stream.
    pub(crate) items: <B::Channels as Channels>::Receiver<(u32, u32)>,
    /// What either silo reports to [`teatro_silo::Silo::undelivered`].
    pub(crate) reports: <B::Channels as Channels>::Receiver<Undeliverable<KitPeer>>,
}

/// A [`SourcedCluster`], its silos tuned as `tuning` says and their links
/// holding frames as `holds` says, first those of [`LEFT`].
pub(crate) fn sourced_cluster<H: Harness>(
    binding: H::Binding,
    tuning: Tuning,
    (hold, right_hold): Holds<H::Binding>,
) -> SourcedCluster<H::Binding> {
    let (to_left, left_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_right, right_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (source, items) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (report, reports) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let wires = Wires {
        left: to_left,
        right: to_right,
        third: None,
    };
    let joint = Joint {
        wires: &wires,
        seed: H::seed(),
        config: ClusterConfig::builder().fenced_retry(FENCE_MARGIN).build(),
        tuning: Tuning {
            ticks: TickLayout::Sourced,
            ..tuning
        },
        hold,
        source: Some(source),
    };
    let ear = Some(Ear::Told(report.clone()));
    let (l, left_boot) = Kit::member(
        binding.clone(),
        LEFT,
        Role::Host,
        None,
        None,
        &joint,
        (None, None, None, ear, None),
    );
    let joint = Joint {
        hold: right_hold,
        ..joint
    };
    let gates = (None, None, None, Some(Ear::Told(report)), None);
    let (r, right_boot) = Kit::member(binding, RIGHT, Role::Host, None, Some(&l), &joint, gates);
    let left = started(left_boot.start(l)).handle();
    let running = started(right_boot.start(r));
    let right = running.handle();
    Kit::read(&left, left_frames, None);
    Kit::read(&right, right_frames, None);
    SourcedCluster {
        left,
        right,
        running,
        items,
        reports,
    }
}

/// The silo [`LEFT`] of a cluster it did not join yet.
pub(crate) struct Late<B: Binding> {
    pub(crate) silo: Kit<B>,
    pub(crate) boot: Boot<Kit<B>>,
    pub(crate) frames: KitInbox<B>,
}

impl<B: Binding + SpawnLocal + Clone> Late<B> {
    /// Have it join.
    pub(crate) fn join(self) -> Client<Kit<B>> {
        self.join_draining().0
    }

    /// [`join`](Self::join), keeping the handle that drains it.
    pub(crate) fn join_draining(self) -> (Client<Kit<B>>, Running<Kit<B>>) {
        let running = started(self.boot.start(self.silo));
        Kit::read(&running.handle(), self.frames, None);
        (running.client(), running)
    }
}

/// What [`lone_silo`] gives.
pub(crate) type Lone<B> = (Client<Kit<B>>, Running<Kit<B>>, Late<B>);

/// A cluster whose only silo is [`RIGHT`], the handle that drains it, and the
/// silo that may join it later, sharing the stores of [`RIGHT`] unless
/// `per_silo_stores`.
pub(crate) fn lone_silo<H: Harness>(
    binding: H::Binding,
    per_silo_stores: bool,
    config: ClusterConfig,
) -> Lone<H::Binding> {
    let tuning = Tuning {
        per_silo_stores,
        ..Tuning::LOOSE
    };
    gated_lone_silo::<H>(
        binding,
        tuning,
        config,
        (None, None, None, None, None),
        None,
    )
}

/// [`lone_silo`], its silos tuned as `tuning` says, and [`RIGHT`] held up and
/// heard as `gates` says, reading the frames sent to it as `steer` does, when
/// given.
pub(crate) fn gated_lone_silo<H: Harness>(
    binding: H::Binding,
    tuning: Tuning,
    config: ClusterConfig,
    gates: MemberGates<H::Binding>,
    steer: Option<Steer<H::Binding>>,
) -> Lone<H::Binding> {
    wired_lone_silo::<H>(binding, tuning, config, gates, steer, None)
}

/// [`gated_lone_silo`], both silos also reaching [`THIRD`] through `third`,
/// when given.
pub(crate) fn wired_lone_silo<H: Harness>(
    binding: H::Binding,
    tuning: Tuning,
    config: ClusterConfig,
    gates: MemberGates<H::Binding>,
    steer: Option<Steer<H::Binding>>,
    third: Option<KitFrames<H::Binding>>,
) -> Lone<H::Binding> {
    let (to_left, frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_right, right_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let wires = Wires {
        left: to_left,
        right: to_right,
        third,
    };
    let joint = Joint {
        wires: &wires,
        seed: H::seed(),
        config,
        tuning,
        hold: None,
        source: None,
    };
    let host = Role::Host;
    let (right, right_boot) = Kit::member(binding.clone(), RIGHT, host, None, None, &joint, gates);
    let ungated = (None, None, None, None, None);
    let (silo, boot) = Kit::member(binding, LEFT, host, None, Some(&right), &joint, ungated);
    let running = started(right_boot.start(right));
    Kit::read(&running.handle(), right_frames, steer);
    let late = Late { silo, boot, frames };
    (running.client(), running, late)
}

/// Silos with `response_timeout` join their cluster as `config` says, and
/// one reaches a grain on the other. What the settings they start with cost
/// is told to subscribers.
pub async fn silos_join_with<H: Harness>(
    binding: H::Binding,
    response_timeout: Duration,
    config: ClusterConfig,
) {
    let tuning = Tuning {
        response_timeout,
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Remote);
    let (left, right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    advertised(&binding, &Client::new(&left)).await;
    assert_eq!(count(&Client::new(&right), 1).await, Ok(0));
}

/// The counter whose messages take the places to [`RIGHT`], which hosts it.
pub(crate) const TO_RIGHT: u32 = 301;

/// The counter whose messages take the places to [`LEFT`], once it claimed
/// it.
pub(crate) const TO_LEFT: u32 = 302;

/// The counter whose messages take the places to [`GONE`], once it claimed
/// it.
pub(crate) const TO_GONE: u32 = 303;

/// The places among the requests on their way from one silo of a
/// [`laned_cluster`] to each of its peers, taken by real one-way messages:
/// the silo's links hold every request, so that a message has a place when
/// its frame reached its link, and has none while its frame does not.
pub(crate) struct Lanes<B: Binding> {
    binding: B,
    /// The silo whose links hold its requests.
    from: Client<Kit<B>>,
    holding: <B::Channels as Channels>::Receiver<HeldSend<B>>,
    /// The frames held that the test did not ask for yet.
    others: Vec<HeldSend<B>>,
}

/// [`draining_cluster`], none of its grains retiring, the links of
/// [`RIGHT`] when `from_right`, and of [`LEFT`] when not, holding each
/// request until the test decides, and the lanes of that silo.
pub(crate) fn laned_cluster<H: Harness>(
    binding: H::Binding,
    from_right: bool,
    config: ClusterConfig,
) -> (Pair<H::Binding>, Lanes<H::Binding>) {
    let (hold, holding) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let hold = Some(Holding::Abreast(hold));
    let holds = if from_right {
        (None, hold)
    } else {
        (hold, None)
    };
    let pair = linked_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        config,
        Tuning::LOOSE,
        (None, holds, None, None, None),
        (None, None, |_| {}),
    )
    .0;
    let from = &Client::new(if from_right { &pair.1 } else { &pair.0 });
    let lanes = Lanes {
        binding,
        from: from.clone(),
        holding,
        others: Vec::new(),
    };
    (pair, lanes)
}

impl<B: Binding + SpawnLocal> Lanes<B> {
    /// Wait until the frame of a request to counter `key` reached its link:
    /// where the test decides whether the link takes it.
    pub(crate) async fn reached(&mut self, key: u32) -> KitDecision<B> {
        let key = counter_key(key);
        if let Some(at) = self.others.iter().position(|held| held.key == key) {
            return self.others.remove(at).decide;
        }
        loop {
            let held = B::Channels::recv(&mut self.holding).await;
            let Some(held) = held else {
                unreachable!("the silo outlives the scenario");
            };
            if held.key == key {
                return held.decide;
            }
            self.others.push(held);
        }
    }

    /// Have the link take the next request to counter `key`.
    pub(crate) async fn let_through(&mut self, key: u32) {
        let taken = B::Channels::try_send(&self.reached(key).await, true);
        assert!(taken.is_ok(), "the link stopped holding the request");
    }

    /// How many requests to counter `key` reached their link and wait for
    /// the test to decide.
    pub(crate) fn undecided(&mut self, key: u32) -> usize {
        while let Some(held) = B::Channels::try_recv(&mut self.holding) {
            self.others.push(held);
        }
        let key = counter_key(key);
        self.others.iter().filter(|held| held.key == key).count()
    }

    /// Send counter `key` a one-way message, whose sender stops waiting
    /// after `patience` or once the frame reached its link. The message
    /// keeps its place until the value returned is dropped, when the link
    /// refuses it and nobody is left to send it again; `None` when it got
    /// no place.
    pub(crate) async fn board(&mut self, key: u32, patience: Duration) -> Option<KitDecision<B>> {
        let timeout = self.binding.sleep(patience);
        let grain = GrainId::<CounterApi>::new(key);
        let from = self.from.clone();
        let posting = from.post_local(&grain, Add(1));
        let boarding = pin!(async {
            match select(pin!(self.reached(key)), pin!(posting)).await {
                Either::Left((held, _)) => Some(held),
                Either::Right(_) => None,
            }
        });
        match select(boarding, pin!(timeout)).await {
            Either::Left((held, _)) => held,
            Either::Right(((), _)) => None,
        }
    }

    /// Whether exactly one more request finds a place on its way to
    /// [`RIGHT`], once the places come back.
    pub(crate) async fn one_left(&mut self) -> bool {
        let first = self.board(TO_RIGHT, RESPONSE_TIMEOUT).await;
        first.is_some() && self.board(TO_RIGHT, NO_PLACE).await.is_none()
    }

    /// Whether two requests at once find a place on their way to [`RIGHT`],
    /// once the places come back.
    pub(crate) async fn two_left(&mut self) -> bool {
        let first = self.board(TO_RIGHT, RESPONSE_TIMEOUT).await;
        let second = self.board(TO_RIGHT, RESPONSE_TIMEOUT).await;
        first.is_some() && second.is_some()
    }
}

/// How long a message waits for a place before a scenario holds that there
/// is none for it.
pub(crate) const NO_PLACE: Duration = Duration::from_millis(50);

/// Wait until `check` holds, or give up after the response timeout.
pub(crate) async fn eventually<B: Binding, F: Future<Output = bool>>(
    binding: &B,
    mut check: impl FnMut() -> F,
) -> bool {
    let until = binding.now().saturating_add(RESPONSE_TIMEOUT);
    while binding.now() < until {
        if check().await {
            return true;
        }
        binding.sleep(Duration::from_millis(5)).await;
    }
    false
}

/// What `work` gives, or `None` when it does not end within `most`.
pub(crate) async fn ended_within<B: Binding, F: Future>(
    binding: &B,
    most: Duration,
    work: F,
) -> Option<F::Output> {
    match select(pin!(work), pin!(binding.sleep(most))).await {
        Either::Left((output, _)) => Some(output),
        Either::Right(_) => None,
    }
}

/// Wait until the directory knows a silo that may host counters, and their
/// reminder grains.
pub(crate) async fn advertised<B: Binding + SpawnLocal>(binding: &B, client: &Client<Kit<B>>) {
    for interface in [
        Fingerprint::interface::<CounterApi>(),
        Fingerprint::interface::<CounterReminders>(),
    ] {
        let found = eventually(binding, || hosted(client, interface, 0));
        assert!(found.await, "no silo advertised counters");
    }
}

/// Whether the directory knows a silo that may host the grain `key` of
/// `interface`.
pub(crate) async fn hosted<B: Binding>(
    client: &Client<Kit<B>>,
    interface: Fingerprint,
    key: u32,
) -> bool {
    let locate = Locate::new(interface, 1, counter_key(key));
    matches!(
        directory(client, locate).await,
        Ok(Located::At(_) | Located::Among(_))
    )
}
