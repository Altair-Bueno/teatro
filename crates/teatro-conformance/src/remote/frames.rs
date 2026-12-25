//! Frames between silos that are refused, dropped or lost.

use alloc::vec::Vec;
use core::future::ready;
use core::time::Duration;

use futures_util::future::join;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::ClaimNumber;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Receive;
use teatro::system::Release;
use teatro::system::Wanted;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Fired;
use teatro_silo::Running;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;

use crate::Add;
use crate::BUS;
use crate::BusApi;
use crate::CounterApi;
use crate::CounterReminders;
use crate::EchoApi;
use crate::Get;
use crate::Harness;
use crate::Holding;
use crate::Joint;
use crate::KEPT;
use crate::KeeperApi;
use crate::Kept;
use crate::Kit;
use crate::KitClaimsApi;
use crate::KitFrame;
use crate::KitPeer;
use crate::KitReceipt;
use crate::KitWired;
use crate::LEFT;
use crate::LastReport;
use crate::Lend;
use crate::LendingApi;
use crate::MemberGates;
use crate::MeterApi;
use crate::NEVER_RECEIVED;
use crate::NobodyApi;
use crate::POOL;
use crate::Peek;
use crate::PoolApi;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Reported;
use crate::Role;
use crate::Total;
use crate::Tuning;
use crate::UNDECODABLE;
use crate::UNSERVED;
use crate::Wires;
use crate::WorkerApi;
use crate::advertised;
use crate::ask;
use crate::claim_as;
use crate::cluster;
use crate::count;
use crate::counter_key;
use crate::directory;
use crate::eventually;
use crate::kit::wire::KitWire as _;
use crate::started;

/// A grain pooled on one silo, and one pinned there, answer callers on a
/// silo that reaches them remotely, the pinned one after its `Activated` turn.
pub async fn pooled_and_pinned_grains_answer_other_silos<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let left = &Client::new(&left);
    advertised(&binding, left).await;
    let answered = eventually(&binding, || async {
        ask::<_, LendingApi, _>(left, POOL, Lend).await.is_ok()
    })
    .await;
    assert!(answered, "the pool on the other silo never answered");
    assert_eq!(ask::<_, KeeperApi, _>(left, KEPT, Kept).await, Ok(KEPT));
}

/// Capabilities pinned or pooled on a silo are never advertised to the
/// cluster.
pub async fn capabilities_are_never_advertised<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let left = &Client::new(&left);
    advertised(&binding, left).await;
    for interface in [
        Fingerprint::interface::<EchoApi>(),
        Fingerprint::interface::<BusApi>(),
        Fingerprint::interface::<PoolApi>(),
    ] {
        let located = directory(left, Locate::new(interface, 1, counter_key(BUS))).await;
        assert_eq!(located, Ok(Located::Nowhere));
    }
}

/// A message to a grain no silo of the cluster hosts is handed back.
pub async fn grains_no_silo_hosts_are_undelivered<H: Harness>(binding: H::Binding) {
    let (left, _right) = cluster::<H>(binding, Role::Remote, Role::Remote, None);
    let left = &Client::new(&left);
    let sent = left
        .post_local(&GrainId::<CounterApi>::new(3), Add(1))
        .await;
    assert_eq!(
        sent.map_err(|undelivered| (undelivered.error(), undelivered.into_message())),
        Err((CallError::Refused(Refusal::Other), Add(1)))
    );
}

/// Frames on their way from a silo of the suite's cluster to another.
pub(crate) type KitInbox<B> =
    <<B as Binding>::Channels as Channels>::Receiver<(KitWired, KitReceipt<B>)>;

/// The suite's [`LEFT`] silo, hosting counters and started, and the
/// frames it sends to [`RIGHT`], which no silo reads.
pub(crate) fn lone<H: Harness>(
    binding: H::Binding,
) -> (SiloHandle<Kit<H::Binding>>, KitInbox<H::Binding>) {
    let (left, right_frames, _) = watched::<H>(binding);
    (left, right_frames)
}

/// The suite's [`LEFT`] silo, the frames it sends to [`RIGHT`], and those
/// it sends to [`THIRD`].
pub(crate) type Watched<B> = (SiloHandle<Kit<B>>, KitInbox<B>, KitInbox<B>);

/// [`lone`], also reaching [`THIRD`]: the frames [`LEFT`] sends to
/// [`RIGHT`], then those it sends to [`THIRD`], which no silo reads either.
pub(crate) fn watched<H: Harness>(binding: H::Binding) -> Watched<H::Binding> {
    watched_with::<H>(binding, Tuning::LOOSE, (None, None, None, None, None))
}

/// [`watched`], [`LEFT`] tuned as `tuning` says and holding at `gates`.
pub(crate) fn watched_with<H: Harness>(
    binding: H::Binding,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
) -> Watched<H::Binding> {
    watched_in::<H>(binding, ClusterConfig::default(), tuning, gates)
}

/// [`watched_with`], [`LEFT`] joining its cluster as `config` says.
pub(crate) fn watched_in<H: Harness>(
    binding: H::Binding,
    config: ClusterConfig,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
) -> Watched<H::Binding> {
    watched_as::<H>(binding, Role::Host, config, tuning, gates)
}

/// [`watched_in`], [`LEFT`] in role `role`.
pub(crate) fn watched_as<H: Harness>(
    binding: H::Binding,
    role: Role,
    config: ClusterConfig,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
) -> Watched<H::Binding> {
    watched_draining::<H>(binding, role, config, tuning, gates).0
}

/// [`watched_as`], keeping the handle that drains [`LEFT`].
pub(crate) fn watched_draining<H: Harness>(
    binding: H::Binding,
    role: Role,
    config: ClusterConfig,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
) -> (Watched<H::Binding>, Running<Kit<H::Binding>>) {
    watched_holding::<H>(binding, role, config, tuning, gates, None)
}

/// [`watched_draining`], the links of [`LEFT`] holding frames as `hold` says,
/// when given.
pub(crate) fn watched_holding<H: Harness>(
    binding: H::Binding,
    role: Role,
    config: ClusterConfig,
    tuning: Tuning,
    gates: MemberGates<H::Binding>,
    hold: Option<Holding<H::Binding>>,
) -> (Watched<H::Binding>, Running<Kit<H::Binding>>) {
    let (to_left, left_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_right, right_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let (to_third, third_frames) =
        <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::Unbounded);
    let wires = Wires {
        left: to_left,
        right: to_right,
        third: Some(to_third),
    };
    let joint = Joint {
        wires: &wires,
        seed: H::seed(),
        config,
        tuning,
        hold,
        source: None,
    };
    let (left, boot) = Kit::member(binding, LEFT, role, None, None, &joint, gates);
    let running = started(boot.start(left));
    let left = running.handle();
    Kit::read(&left, left_frames, None);
    ((left, right_frames, third_frames), running)
}

/// A frame from [`RIGHT`] of `kind` for counter `key`, as interface `I`
/// with message `message`, carrying `payload`.
pub(crate) fn raw<I: GrainInterface>(
    key: u32,
    message: Fingerprint,
    kind: Kind,
    payload: Vec<u8>,
) -> Frame<Vec<u8>, KitPeer> {
    Frame {
        header: Header {
            interface: Fingerprint::interface::<I>(),
            version: I::VERSION,
            message,
            kind,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: counter_key(key),
        payload,
        continuation: None,
        peer: None,
        id: None,
    }
}

/// Hand `frame` to `silo` as if [`RIGHT`] had sent it.
pub(crate) async fn from_right<B: Binding>(
    silo: &SiloHandle<Kit<B>>,
    frame: Frame<Vec<u8>, KitPeer>,
) {
    let received = Client::new(silo).receive_local(RIGHT, frame).await;
    assert!(received.is_ok(), "the ingress refused the frame");
}

/// A call whose message a silo cannot decode is refused, and reported
/// undecodable.
pub async fn undecodable_calls_are_refused<H: Harness>(binding: H::Binding) {
    let (left, mut to_right) = lone::<H>(binding.clone());
    let client = &Client::new(&left);
    let add = Fingerprint::message::<Add>();
    from_right(&left, raw::<CounterApi>(31, add, Kind::Call(7), Vec::new())).await;
    let mut answers = Vec::new();
    let answered = eventually(&binding, || {
        while let Some((Receive { from, frame }, _)) =
            <<H::Binding as Binding>::Channels as Channels>::try_recv(&mut to_right)
        {
            answers.push((from, frame.header.kind));
        }
        ready(!answers.is_empty())
    })
    .await;
    assert!(answered, "the call was never answered");
    assert_eq!(
        answers,
        [(LEFT, Kind::NoReply(7, CallError::Refused(Refusal::Other)))]
    );
    assert!(
        eventually(&binding, || async {
            count(client, UNDECODABLE).await == Ok(1)
        })
        .await
    );
    assert_eq!(count(client, 31).await, Ok(0));
}

/// Every grain a silo hosts, virtual or stateless, answers calls from
/// other silos.
pub async fn hosted_grains_answer_other_silos<H: Harness>(binding: H::Binding) {
    let (left, mut to_right) = lone::<H>(binding.clone());
    let peek = Fingerprint::message::<Peek>();
    from_right(&left, raw::<MeterApi>(BUS, peek, Kind::Call(5), Vec::new())).await;
    let total = Fingerprint::message::<Total>();
    from_right(
        &left,
        raw::<WorkerApi>(33, total, Kind::Call(6), Vec::new()),
    )
    .await;
    let mut answers = Vec::new();
    let answered = eventually(&binding, || {
        while let Some((Receive { from, frame }, _)) =
            <<H::Binding as Binding>::Channels as Channels>::try_recv(&mut to_right)
        {
            answers.push((from, frame.header.kind, u32::read(frame.payload.as_ref())));
        }
        ready(answers.len() == 2)
    })
    .await;
    assert!(answered, "{answers:?}");
    answers.sort_by_key(|&(_, kind, _)| match kind {
        Kind::Reply(id) | Kind::NoReply(id, _) | Kind::Call(id) => id,
        Kind::Send | Kind::Outcome | Kind::NoOutcome(_) | Kind::Moved => 0,
    });
    assert_eq!(
        answers,
        [
            (LEFT, Kind::Reply(5), Some(0)),
            (LEFT, Kind::Reply(6), Some(0))
        ]
    );
}

/// One-way frames a silo cannot decode, a reminder's firing among them, or of
/// an interface it does not serve to other silos, are dropped and reported, and
/// nothing answers them.
pub async fn undecodable_one_way_frames_are_dropped<H: Harness>(binding: H::Binding) {
    let (left, mut to_right) = lone::<H>(binding.clone());
    let client = &Client::new(&left);
    let add = Fingerprint::message::<Add>();
    from_right(&left, raw::<CounterApi>(32, add, Kind::Send, Vec::new())).await;
    let total = Fingerprint::message::<Total>();
    let mut firing = raw::<CounterApi>(32, total, Kind::Send, Vec::new());
    firing.continuation = Some(Continuation {
        interface: Fingerprint::interface::<CounterReminders>(),
        version: 1,
        key: counter_key(32),
        message: Fingerprint::message::<Fired>(),
        wanted: Wanted::Acknowledgement,
        context: Vec::new(),
    });
    from_right(&left, firing).await;
    let get = Fingerprint::message::<Get>();
    from_right(&left, raw::<NobodyApi>(32, get, Kind::Send, Vec::new())).await;
    let counted = || async {
        (
            count(client, UNDECODABLE).await,
            count(client, UNSERVED).await,
        )
    };
    assert!(
        eventually(&binding, || async { counted().await == (Ok(2), Ok(1)) }).await,
        "{:?}",
        counted().await
    );
    assert_eq!(count(client, 32).await, Ok(0));
    assert!(
        <<H::Binding as Binding>::Channels as Channels>::try_recv(&mut to_right).is_none(),
        "a one-way frame was answered"
    );
}

/// A silo of the suite's cluster that no link reaches.
pub(crate) const GONE: KitPeer = 3;

/// Have [`LEFT`] receive the one-way frame adding 1 to counter `key` that
/// it sent on, as its link to `from` hands it back for not reaching it.
pub(crate) async fn came_back<B: Binding>(silo: &SiloHandle<Kit<B>>, from: KitPeer, key: u32) {
    let mut payload = alloc::vec![0; 4];
    assert_eq!(Add(1).write(&mut payload), Some(4));
    let mut frame = raw::<CounterApi>(key, Fingerprint::message::<Add>(), Kind::Send, payload);
    frame.header.hops = 1;
    frame.peer = Some(LEFT);
    let received = Client::new(silo).receive_local(from, frame).await;
    assert!(received.is_ok(), "the ingress refused the frame");
}

/// A one-way frame that came back from the silo the directory still names
/// for its grain is reported lost by [`LEFT`] in role `role`, and not sent
/// there again.
pub(crate) async fn returned_from_the_holder<H: Harness>(binding: H::Binding, role: Role) {
    let (silo, right) = cluster::<H>(binding.clone(), role, Role::Host, None);
    let (left, right) = (&Client::new(&silo), &Client::new(&right));
    advertised(&binding, left).await;
    claim_as(right, RIGHT, 43).await;
    came_back(&silo, RIGHT, 43).await;
    assert!(
        eventually(&binding, || async {
            count(left, NEVER_RECEIVED).await == Ok(1)
        })
        .await,
        "{:?}",
        count(left, NEVER_RECEIVED).await
    );
    assert_eq!(count(right, 43).await, Ok(0));
}

/// A one-way frame that came back from a silo the directory no longer
/// names for its grain goes to the silo it names, from [`LEFT`] in role
/// `role`.
pub(crate) async fn returned_from_a_former_holder<H: Harness>(binding: H::Binding, role: Role) {
    let (silo, right) = cluster::<H>(binding.clone(), role, Role::Host, None);
    let (left, right) = (&Client::new(&silo), &Client::new(&right));
    advertised(&binding, left).await;
    claim_as(right, RIGHT, 44).await;
    came_back(&silo, GONE, 44).await;
    assert!(
        eventually(&binding, || async { count(right, 44).await == Ok(1) }).await,
        "{:?}",
        count(right, 44).await
    );
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
}

/// A one-way frame its link could not carry to the silo the directory
/// still names for its grain is reported lost by a silo not hosting the
/// grain's interface.
pub async fn one_way_frames_the_holder_never_received_are_lost<H: Harness>(binding: H::Binding) {
    returned_from_the_holder::<H>(binding, Role::Remote).await;
}

/// A one-way frame its link could not carry to the silo the directory
/// still names for its grain is reported lost by a silo hosting the
/// grain's interface.
pub async fn one_way_frames_the_holder_never_received_are_lost_by_hosts<H: Harness>(
    binding: H::Binding,
) {
    returned_from_the_holder::<H>(binding, Role::Host).await;
}

/// A one-way frame its link could not carry goes from a silo not hosting
/// the grain's interface to the silo the directory names now.
pub async fn undelivered_one_way_frames_reach_the_new_holder<H: Harness>(binding: H::Binding) {
    returned_from_a_former_holder::<H>(binding, Role::Remote).await;
}

/// A one-way frame its link could not carry goes from a silo hosting the
/// grain's interface to the silo the directory names now.
pub async fn undelivered_one_way_frames_reach_the_new_holder_from_hosts<H: Harness>(
    binding: H::Binding,
) {
    returned_from_a_former_holder::<H>(binding, Role::Host).await;
}

/// A call made with `call_into` whose frame came back from the silo the
/// directory still names for its grain reaches the caller as no outcome.
pub async fn calls_the_holder_never_received_answer_no_outcome<H: Harness>(binding: H::Binding) {
    let (silo, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let (left, right) = (&Client::new(&silo), &Client::new(&right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 46, Add(1)).await, Ok(1));
    claim_as(right, RIGHT, 45).await;
    let mut frame = raw::<CounterApi>(45, Fingerprint::message::<Get>(), Kind::Send, Vec::new());
    frame.header.hops = 1;
    frame.peer = Some(LEFT);
    frame.continuation = Some(Continuation {
        interface: Fingerprint::interface::<CounterApi>(),
        version: CounterApi::VERSION,
        key: counter_key(46),
        message: Fingerprint::message::<Reported>(),
        context: counter_key(45),
        wanted: Wanted::Reply,
    });
    let received = left.receive_local(RIGHT, frame).await;
    assert!(received.is_ok(), "the ingress refused the frame");
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(right, 46, LastReport).await
                == Ok(Some(Err(CallError::NoReply)))
        })
        .await,
        "{:?}",
        ask::<_, CounterApi, _>(right, 46, LastReport).await
    );
    assert_eq!(count(right, 45).await, Ok(0));
}

/// A silo of the suite's cluster that only [`watched`] reaches, through a
/// wire the test reads.
pub(crate) const THIRD: KitPeer = 4;

/// A peer that sends the suite's silos frames nobody asked it for.
pub(crate) const HOSTILE: KitPeer = 5;

/// The frame of the next call [`LEFT`] sends down `right` or `third`,
/// within the response timeout, and the peer it went to: that peer takes
/// it.
pub(crate) async fn next_call<B: Binding>(
    binding: &B,
    right: &mut KitInbox<B>,
    third: &mut KitInbox<B>,
) -> Option<(KitPeer, KitFrame)> {
    let until = binding.now().saturating_add(RESPONSE_TIMEOUT);
    while binding.now() < until {
        for (peer, wire) in [(RIGHT, &mut *right), (THIRD, &mut *third)] {
            if let Some((Receive { frame, .. }, receipt)) = B::Channels::try_recv(wire) {
                let _sender_gone = B::Channels::try_send(&receipt, Ok(None));
                return Some((peer, frame));
            }
        }
        binding.sleep(Duration::from_millis(5)).await;
    }
    None
}

/// The reply `value` to the call in `call`, under its correlation id moved
/// on by `shift`; `None` when `call` is no call.
pub(crate) fn reply_to(call: &KitFrame, shift: u64, value: u32) -> Option<KitFrame> {
    let Kind::Call(id) = call.header.kind else {
        return None;
    };
    let mut payload = alloc::vec![0; 4];
    value.write(&mut payload)?;
    let kind = Kind::Reply(id.wrapping_add(shift));
    Some(Frame {
        header: Header {
            kind,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            ..call.header
        },
        key: Vec::new(),
        payload,
        continuation: None,
        peer: None,
        id: None,
    })
}

/// Answer the next call [`LEFT`] sends to [`RIGHT`] or [`THIRD`] with
/// `value`, from the peer it went to, and tell which peer that was.
pub(crate) async fn answer_next<B: Binding>(
    binding: &B,
    left: &SiloHandle<Kit<B>>,
    (right, third): (&mut KitInbox<B>, &mut KitInbox<B>),
    value: u32,
) -> Option<KitPeer> {
    let (peer, call) = next_call(binding, right, third).await?;
    let reply = reply_to(&call, 0, value)?;
    Client::new(left).receive_local(peer, reply).await.ok()?;
    Some(peer)
}

/// A call from `left` to counter `key`, which it knows to live on
/// [`RIGHT`], and the frame it crossed in.
pub(crate) async fn calling<B: Binding + SpawnLocal>(
    binding: &B,
    left: &SiloHandle<Kit<B>>,
    (right, third): (&mut KitInbox<B>, &mut KitInbox<B>),
    key: u32,
) -> (teatro_silo::Awaiting<Kit<B>, u32>, KitFrame) {
    let grain = GrainId::<CounterApi>::new(key);
    let client = Client::new(left);
    let requested = client.request_local(&grain, Add(1));
    let (Ok(awaiting), Some((_, call))) = join(requested, next_call(binding, right, third)).await
    else {
        unreachable!("the call never left");
    };
    (awaiting, call)
}

/// The notice from `from` that counter `key` lives on `holder`, handed to
/// `silo`, and a moment for the silo to act on it.
pub(crate) async fn moved_notice<B: Binding>(
    binding: &B,
    silo: &SiloHandle<Kit<B>>,
    from: KitPeer,
    key: u32,
    holder: KitPeer,
) {
    let header =
        raw::<CounterApi>(key, Fingerprint::message::<Add>(), Kind::Send, Vec::new()).header;
    let notice = Frame::moved(header, counter_key(key), Vec::new(), holder);
    let received = Client::new(silo).receive_local(from, notice).await;
    assert!(received.is_ok(), "the ingress refused the notice");
    binding.sleep(Duration::from_millis(20)).await;
}

/// [`LEFT`] of [`watched`], having called counter `key` on [`RIGHT`], which
/// the directory names for it, so that it knows where the counter lives.
pub(crate) async fn located_on_right<B: Binding + SpawnLocal>(
    binding: &B,
    left: &SiloHandle<Kit<B>>,
    wires: (&mut KitInbox<B>, &mut KitInbox<B>),
    key: u32,
) {
    let client = &Client::new(left);
    claim_as(client, RIGHT, key).await;
    let asked = ask::<_, CounterApi, _>(client, key, Add(1));
    let answered = answer_next(binding, left, wires, 7);
    assert_eq!(join(asked, answered).await, (Ok(7), Some(RIGHT)));
}

/// A notice that a grain moved, from a silo that was never asked about it,
/// changes nothing: the silo still places the grain itself.
pub async fn moved_notices_for_grains_never_asked_about_are_ignored<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    moved_notice(&binding, &left, HOSTILE, 61, RIGHT).await;
    let client = &Client::new(&left);
    let asked = ask::<_, CounterApi, _>(client, 61, Add(1));
    let answered = answer_next(&binding, &left, (&mut right, &mut third), 7);
    assert_eq!(join(asked, answered).await, (Ok(1), None));
}

/// A notice that a grain moved, from a silo other than the one known to
/// hold it, changes nothing: calls still go to the holder.
pub async fn moved_notices_from_silos_not_holding_the_grain_are_ignored<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    located_on_right(&binding, &left, (&mut right, &mut third), 62).await;
    moved_notice(&binding, &left, THIRD, 62, THIRD).await;
    let client = &Client::new(&left);
    let asked = ask::<_, CounterApi, _>(client, 62, Add(1));
    let answered = answer_next(&binding, &left, (&mut right, &mut third), 8);
    assert_eq!(join(asked, answered).await, (Ok(8), Some(RIGHT)));
}

/// A notice that a grain moved, from the silo known to hold it, sends the
/// next calls to the silo it names.
pub async fn moved_notices_from_the_holder_redirect_calls<H: Harness>(binding: H::Binding) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    located_on_right(&binding, &left, (&mut right, &mut third), 63).await;
    moved_notice(&binding, &left, RIGHT, 63, THIRD).await;
    let client = &Client::new(&left);
    let asked = ask::<_, CounterApi, _>(client, 63, Add(1));
    let answered = answer_next(&binding, &left, (&mut right, &mut third), 8);
    assert_eq!(join(asked, answered).await, (Ok(8), Some(THIRD)));
}

/// What another silo tells of where a grain moved is trusted no longer than
/// what the directory told this silo: once that is too old, the directory
/// is asked again, however recent the notice.
pub async fn moved_notices_do_not_make_a_location_trusted_longer<H: Harness>(binding: H::Binding) {
    let ttl = Duration::from_millis(200);
    let tuning = Tuning {
        short_location_ttl: Some(ttl),
        ..Tuning::LOOSE
    };
    let (left, mut right, mut third) = watched_in::<H>(
        binding.clone(),
        ClusterConfig::default(),
        tuning,
        (None, None, None, None, None),
    );
    located_on_right(&binding, &left, (&mut right, &mut third), 64).await;
    binding.sleep(ttl * 3 / 4).await;
    moved_notice(&binding, &left, RIGHT, 64, THIRD).await;
    // Too old since the directory told, and not yet since the notice.
    binding.sleep(ttl * 2 / 5).await;
    let client = &Client::new(&left);
    let asked = ask::<_, CounterApi, _>(client, 64, Add(1));
    let answered = answer_next(&binding, &left, (&mut right, &mut third), 8);
    assert_eq!(join(asked, answered).await, (Ok(8), Some(RIGHT)));
}

/// Release every claim of counter `key` that `holder` made in the suite's
/// directory.
pub(crate) async fn release_as<B: Binding>(client: &Client<Kit<B>>, holder: KitPeer, key: u32) {
    let release = Release {
        interface: Fingerprint::interface::<CounterApi>(),
        key: counter_key(key),
        number: ClaimNumber(u64::MAX),
    };
    let released = match client
        .request_local(&GrainId::<KitClaimsApi>::new(holder), release)
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    };
    assert_eq!(released, Ok(()));
}

/// Wait, within the response timeout, for the next frame [`LEFT`] sends
/// down `wire`, and drop it unanswered, as a peer that never acknowledges
/// it: whether one came.
pub(crate) async fn unacknowledged<B: Binding>(binding: &B, wire: &mut KitInbox<B>) -> bool {
    let until = binding.now().saturating_add(RESPONSE_TIMEOUT);
    while binding.now() < until {
        if B::Channels::try_recv(wire).is_some() {
            return true;
        }
        binding.sleep(Duration::from_millis(5)).await;
    }
    false
}

/// A call that the silo known to hold its grain never acknowledges has its
/// caller forget where the grain lives: once the directory names another
/// silo, the next call goes there, and the unacknowledged call is not sent
/// again.
pub async fn calls_the_holder_never_acknowledged_ask_the_directory_again<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    let client = &Client::new(&left);
    located_on_right(&binding, &left, (&mut right, &mut third), 65).await;
    let asked = ask::<_, CounterApi, _>(client, 65, Add(1));
    let dropped = unacknowledged(&binding, &mut right);
    assert_eq!(join(asked, dropped).await, (Err(CallError::NoReply), true));
    binding.sleep(Duration::from_millis(20)).await;
    release_as(client, RIGHT, 65).await;
    claim_as(client, THIRD, 65).await;
    let asked = ask::<_, CounterApi, _>(client, 65, Add(1));
    let answered = answer_next(&binding, &left, (&mut right, &mut third), 9);
    assert_eq!(
        join(asked, answered).await,
        (Ok(9), Some(THIRD)),
        "the call went to the silo that never acknowledged the last one"
    );
    assert!(
        <H::Binding as Binding>::Channels::try_recv(&mut right).is_none(),
        "the unacknowledged call was sent again"
    );
}

/// A reply under a correlation id the silo awaits no call for is dropped:
/// the call awaiting another id still gets its own reply.
pub async fn replies_to_calls_never_made_are_dropped<H: Harness>(binding: H::Binding) {
    let (left, mut right, _third) = watched::<H>(binding.clone());
    let client = &Client::new(&left);
    claim_as(client, RIGHT, 64).await;
    let asked = ask::<_, CounterApi, _>(client, 64, Add(1));
    let answered = async {
        let mut nowhere = <<H::Binding as Binding>::Channels as Channels>::channel(Capacity::ONE).1;
        let (_, call) = next_call(&binding, &mut right, &mut nowhere).await?;
        let stranger = reply_to(&call, 1, 99)?;
        Client::new(&left)
            .receive_local(HOSTILE, stranger)
            .await
            .ok()?;
        binding.sleep(Duration::from_millis(20)).await;
        let reply = reply_to(&call, 0, 7)?;
        Client::new(&left).receive_local(RIGHT, reply).await.ok()
    };
    assert_eq!(join(asked, answered).await, (Ok(7), Some(())));
}
