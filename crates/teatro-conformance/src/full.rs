//! Scenarios for what one silo tells another of a call it does not queue, and
//! for what a silo answers for once it sends a frame on: that a full grain is
//! told apart from a silo that cannot take the call, and that whoever made a
//! call hears what became of it while it still waits.

use alloc::boxed::Box;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::CallError;
use teatro::CallInto;
use teatro::GrainId;
use teatro::Outcome;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::LocalTask;
use teatro_silo::SpawnLocal;

use super::Add;
use super::CounterApi;
use super::Expiring;
use super::FENCE_MARGIN;
use super::Get;
use super::HELD;
use super::Harness;
use super::HeldSend;
use super::Holding;
use super::KEPT;
use super::KeeperApi;
use super::Kept;
use super::Kit;
use super::KitFrame;
use super::KitInbox;
use super::KitPeer;
use super::LEFT;
use super::Lapse;
use super::LastReport;
use super::Leases;
use super::Listen;
use super::NEVER_RECEIVED;
use super::NobodyApi;
use super::Plod;
use super::REFUSED;
use super::RESPONSE_TIMEOUT;
use super::RIGHT;
use super::Reported;
use super::Role;
use super::SETTLE;
use super::SaveGate;
use super::SpawnGate;
use super::THIRD;
use super::TickLayout;
use super::Tight;
use super::Tuning;
use super::add_one;
use super::advertised;
use super::ask;
use super::claim_as;
use super::claims_as;
use super::cluster;
use super::count;
use super::delivery::Refusing;
use super::directory;
use super::eventually;
use super::fenced_config;
use super::linked_cluster;
use super::meet_call;
use super::once;
use super::raw;
use super::reply;
use super::spawned_at_once;
use super::steered_cluster;
use super::tick;
use super::tuned_cluster;
use super::watched;
use super::watched_holding;
use super::watched_in;
use super::watched_with;
use super::wired_cluster;

mod links;
pub(crate) mod mailboxes;
pub(crate) mod spawner;

pub use links::messages_that_expire_waiting_for_a_slot_of_a_link_never_run;
pub use links::replies_pass_outcomes_for_a_full_grain_over_a_link_with_few_slots;
pub use links::replies_pass_requests_offered_over_a_link_with_few_slots;

/// How long the counters of the scenarios may idle.
const IDLE: Duration = Duration::from_millis(10);

/// How long a silo waits before it looks for a grain again.
const AGAIN: Duration = Duration::from_millis(10);

/// How long before the caller of a call stops waiting [`RIGHT`] gives it up in
/// a [`stale`] cluster.
const MARGIN: Duration = Duration::from_millis(200);

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;

type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// A gate that holds the counters' saves, and what tells of them and lets them
/// through.
pub(crate) fn held_saves<B: Binding>() -> (SaveGate<B>, Receiver<B, u32>, Sender<B, ()>) {
    let (entered, entering) = B::Channels::channel(Capacity::Unbounded);
    let (release, released) = B::Channels::channel(Capacity::ONE);
    let gate = SaveGate {
        entered,
        release: released,
    };
    (gate, entering, release)
}

/// Keep counter [`HELD`] busy: its turn ends only once its save is let
/// through.
async fn keep_busy<B: Binding + SpawnLocal>(
    client: &Client<Kit<B>>,
    entering: &mut Receiver<B, u32>,
) {
    let held = GrainId::<CounterApi>::new(HELD);
    let plod = Plod {
        duration: Duration::ZERO,
    };
    assert!(client.post_local(&held, plod).await.is_ok());
    let saving = B::Channels::recv(entering).await;
    assert_eq!(saving, Some(HELD), "the turn never saved");
}

impl Outcome<Expiring> for Reported {
    type Context = u32;
}

/// A silo tells whoever sends it a message for a grain whose mailbox has no
/// room that the grain is full, whether it is another silo or a sender on it,
/// and the message never runs. The grain may be busy, or still load its state.
/// The senders on the silo wait for less time than the save and the load may
/// take, after which the grain ends.
pub async fn calls_to_a_full_grain_are_told_so<H: Harness>(binding: H::Binding) {
    let (saves, mut entering, release) = held_saves::<H::Binding>();
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let gates = (Some(saves), None, None, None, None);
    let (left, _right, _third) = watched_with::<H>(binding.clone(), tuning, gates);
    let client = &Client::new(&left);
    keep_busy(client, &mut entering).await;
    // The store saves nothing of the one, so it does not load the other.
    let loads = 2;
    for key in [HELD, loads] {
        let grain = GrainId::<CounterApi>::new(key);
        assert!(client.post_local(&grain, Add(1)).await.is_ok());
        let received = client.receive_local(RIGHT, add_one(key, Kind::Call(7)));
        let sent = async {
            client
                .post_local(&grain, Expiring)
                .await
                .map_err(|left| left.error())
        };
        let called = ask::<_, CounterApi, _>(client, key, Expiring);
        let into = async {
            let mut from = client.clone();
            let asker = GrainId::new(key);
            CallInto::<CounterApi, Expiring, CounterApi, Reported>::call_into(
                &mut from, &grain, Expiring, &asker, key,
            )
            .await
            .map_err(|left| left.error())
        };
        let ((received, sent), (called, into)) =
            join(join(received, sent), join(called, into)).await;
        assert_eq!(received, Err(Declined::Full), "counter {key}");
        let full = CallError::Refused(Refusal::Full);
        assert_eq!(sent, Err(full), "sent to counter {key}");
        assert_eq!(called, Err(full), "called counter {key}");
        assert_eq!(into, Err(full), "called counter {key} for its outcome");
    }
    drop(release);
    for (key, expected) in [(HELD, 2), (loads, 1)] {
        let served = eventually(&binding, || async {
            count(client, key).await == Ok(expected)
        });
        assert!(served.await, "counter {key} did not serve what it held");
    }
}

/// A silo tells whoever sends it a call for a grain it cannot take, as it
/// hosts none of its interface or pins none under its key, that it cannot, and
/// not that the grain is full. It answers nobody else.
pub async fn calls_a_silo_cannot_take_are_told_so<H: Harness>(binding: H::Binding) {
    let (left, mut to_right, _third) = watched::<H>(binding.clone());
    let client = &Client::new(&left);
    let get = Fingerprint::message::<Get>();
    let kept = Fingerprint::message::<Kept>();
    let unserved = raw::<NobodyApi>(1, get, Kind::Call(7), alloc::vec::Vec::new());
    let unpinned = raw::<KeeperApi>(KEPT + 1, kept, Kind::Call(8), alloc::vec::Vec::new());
    for frame in [unserved, unpinned] {
        let kind = frame.header.kind;
        let told = client.receive_local(RIGHT, frame).await;
        assert_eq!(told, Err(Declined::Busy), "{kind:?}");
    }
    binding.sleep(SETTLE).await;
    let answer = <H::Binding as Binding>::Channels::try_recv(&mut to_right);
    let answer = answer.map(|(received, _)| received.frame.header.kind);
    assert_eq!(answer, None, "the silo that declined a call answered it");
}

/// `H`, whose silos start no activation: the executor hands back every task
/// their spawner offers.
#[derive_where(Debug)]
struct Idle<H>(PhantomData<fn() -> H>);

impl<H: Harness> Harness for Idle<H> {
    type Binding = Refusing<H::Binding>;

    fn seed() -> teatro_silo::Seed {
        H::seed()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        H::run(|binding| test(Refusing::new(binding).0));
    }
}

/// A silo tells whoever sends it a call for a grain it cannot start that it
/// cannot take it.
pub async fn calls_to_a_grain_that_never_starts_are_told_so<H: Harness>(binding: H::Binding) {
    let (binding, _refusals) = Refusing::new(binding);
    let (left, _right, _third) = watched::<Idle<H>>(binding);
    let told = Client::new(&left)
        .receive_local(RIGHT, add_one(1, Kind::Call(7)))
        .await;
    assert_eq!(told, Err(Declined::Busy));
}

/// `B`, whose next task a test may take out to run it by hand.
struct Stepped<B: Binding> {
    inner: B,
    /// Full until the test asks for a task.
    next: Sender<B, LocalTask>,
}

/// Where a test takes a task out of a [`Stepped`] binding.
struct Steps<B: Binding> {
    refill: Sender<B, LocalTask>,
    taken: Receiver<B, LocalTask>,
}

impl<B: Binding> Steps<B> {
    /// The next task `B` is handed, started by `cause`, which does not run
    /// until the test polls it.
    async fn next_of(&mut self, cause: impl Future) -> Option<LocalTask> {
        let _placeholder = B::Channels::try_recv(&mut self.taken);
        let mut cause = pin!(cause);
        let next = pin!(B::Channels::recv(&mut self.taken));
        let next = match select(next, cause.as_mut()).await {
            Either::Left((next, _)) => next,
            Either::Right((_, next)) => next.await,
        };
        let _full_again = B::Channels::try_send(&self.refill, Box::pin(ready(())));
        next
    }
}

impl<B: Binding> Stepped<B> {
    fn new(inner: B) -> (Self, Steps<B>) {
        let (next, taken) = B::Channels::channel::<LocalTask>(Capacity::ONE);
        let _full = B::Channels::try_send(&next, Box::pin(ready(())));
        let refill = next.clone();
        (Self { inner, next }, Steps { refill, taken })
    }
}

impl<B: Binding + Clone> Clone for Stepped<B> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            next: self.next.clone(),
        }
    }
}

impl<B: Binding> fmt::Debug for Stepped<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Stepped")
    }
}

impl<B: Binding> Binding for Stepped<B> {
    type Channels = B::Channels;
    type Handles = B::Handles;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.inner.since_epoch()
    }

    fn sleep(&self, duration: Duration) -> B::Sleep {
        self.inner.sleep(duration)
    }

    /// The tasks the test takes are the test's to run or drop.
    fn end(&self) -> impl Future<Output = ()> {
        self.inner.end()
    }
}

impl<B: Binding + SpawnLocal> SpawnLocal for Stepped<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        B::Channels::try_send(&self.next, task).or_else(|task| self.inner.spawn_local(task))
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        self.inner.offer_local(task)
    }
}

/// `H`, running each scenario on a [`Stepped`] binding.
#[derive_where(Debug)]
struct ByHand<H>(PhantomData<fn() -> H>);

impl<H: Harness> Harness for ByHand<H> {
    type Binding = Stepped<H::Binding>;

    fn seed() -> teatro_silo::Seed {
        H::seed()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        H::run(|binding| test(Stepped::new(binding).0));
    }
}

/// A call from another silo whose task learns of its grain's mailbox only
/// once the activation behind it retired reaches the next activation: the
/// silo neither says that the grain is full nor that it cannot take the call.
pub async fn calls_that_meet_a_closed_mailbox_reach_the_next_activation<H: Harness>(
    binding: H::Binding,
) {
    let (binding, mut steps) = Stepped::new(binding);
    let roles = (Role::Remote, Role::Host);
    let (left, right) = cluster::<ByHand<H>>(binding.clone(), roles.0, roles.1, Some(IDLE));
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let key = 111;
    let mut received = pin!(right.receive_local(LEFT, add_one(key, Kind::Call(7))));
    let Some(mut delivering) = steps.next_of(&mut received).await else {
        unreachable!("the silo outlives the scenario");
    };
    assert!(once(&mut delivering).await.is_pending());
    binding.sleep(IDLE * 10).await;
    let (told, ()) = join(received, delivering).await;
    assert_eq!(told, Ok(()));
    let served = eventually(&binding, || async { count(right, key).await == Ok(1) });
    assert!(served.await, "the call reached no activation");
}

/// The suite's two silos, [`RIGHT`] hosting the counters, which [`THIRD`]
/// says it holds `gone` of since [`LEFT`] learnt that [`RIGHT`] does.
struct Stale<B: Binding> {
    left: Client<Kit<B>>,
    right: Client<Kit<B>>,
    /// What [`RIGHT`] sends on to [`THIRD`].
    third: KitInbox<B>,
    /// The messages the links of [`RIGHT`] hold, if they do.
    held: Receiver<B, HeldSend<B>>,
}

/// [`Stale`], [`LEFT`] letting `in_flight` one-way messages to each peer at a
/// time leave, and the links of [`RIGHT`] holding messages when `holding`.
async fn stale<H: Harness>(
    binding: &H::Binding,
    gone: u32,
    in_flight: Capacity,
    holding: bool,
) -> Stale<H::Binding> {
    let config = ClusterConfig::builder()
        .fenced_retry(AGAIN)
        .refusal_margin(MARGIN)
        .in_flight(in_flight)
        .build();
    let (to_third, third) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (hold, requests) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let hold = holding.then_some(Holding::Abreast(hold));
    let ((left, right, _running), _wires) = linked_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        Some(IDLE),
        config,
        Tuning::LOOSE,
        (None, (None, hold), None, None, None),
        (Some(to_third), None, |_| {}),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(binding, left).await;
    assert_eq!(count(left, gone).await, Ok(0));
    let moved = eventually(binding, || async {
        claims_as(right, THIRD, gone).await == Ok(Ok(()))
    });
    assert!(moved.await, "the counter never retired");
    Stale {
        left: left.clone(),
        right: right.clone(),
        third,
        held: requests,
    }
}

/// Answer every frame that comes down `wire` as a silo without a host for
/// its grain does because of a drain, telling how many came on `met`.
async fn decline_all<B: Binding>(wire: &mut KitInbox<B>, met: &Sender<B, KitFrame>) {
    while let Some((received, receipt)) = B::Channels::recv(wire).await {
        let _test_gone = B::Channels::try_send(met, received.frame);
        let declined = Err(Declined::Fenced(Duration::ZERO));
        let _sender_gone = B::Channels::try_send(&receipt, declined);
    }
}

/// A call without a time to live that a second silo sent on, and that no
/// silo takes, is refused before its caller stops waiting: the second silo
/// holds it, and knows how long that is.
pub async fn calls_sent_on_are_refused_while_their_caller_still_waits<H: Harness>(
    binding: H::Binding,
) {
    let key = 112;
    let mut stale = stale::<H>(&binding, key, Capacity::Unbounded, false).await;
    let (met, mut frames) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let started = binding.now();
    let asked = pin!(ask::<_, CounterApi, _>(&stale.left, key, Add(1)));
    let declining = pin!(decline_all::<H::Binding>(&mut stale.third, &met));
    let Either::Left((asked, _)) = select(asked, declining).await else {
        unreachable!("the wire outlives the scenario");
    };
    let waited = binding.now().saturating_sub(started);
    let mut attempts = 0;
    while let Some(frame) = <H::Binding as Binding>::Channels::try_recv(&mut frames) {
        assert!(matches!(frame.header.kind, Kind::Call(_)));
        attempts += 1;
    }
    assert!(attempts > 1, "the call was not sent on again");
    assert_eq!(asked, Err(CallError::Refused(Refusal::Other)));
    // However often the call came back, what is left is not halved again.
    assert!(
        waited < RESPONSE_TIMEOUT.saturating_sub(MARGIN / 2),
        "the call was refused after {waited:?}"
    );
}

/// A call that a second silo sent on over a link that never tells whether it
/// took it gets no reply, and its caller hears so from that silo while it
/// still waits. It is not sent again.
pub async fn calls_sent_on_unconfirmed_get_no_reply_in_time<H: Harness>(binding: H::Binding) {
    let key = 113;
    let mut stale = stale::<H>(&binding, key, Capacity::Unbounded, true).await;
    let started = binding.now();
    let asked = ask::<_, CounterApi, _>(&stale.left, key, Add(1)).await;
    let waited = binding.now().saturating_sub(started);
    assert_eq!(asked, Err(CallError::NoReply));
    assert!(waited < RESPONSE_TIMEOUT, "the caller waited {waited:?}");
    let held = <H::Binding as Binding>::Channels::try_recv(&mut stale.held);
    assert!(held.is_some(), "the call never reached the link");
    binding.sleep(SETTLE).await;
    let again = <H::Binding as Binding>::Channels::try_recv(&mut stale.held);
    assert!(again.is_none(), "the call was sent again");
}

/// A call whose caller stops waiting while it is queued behind a long turn
/// still runs.
pub async fn calls_queued_as_their_caller_stops_waiting_still_run<H: Harness>(binding: H::Binding) {
    let (saves, mut entering, release) = held_saves::<H::Binding>();
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        Some(saves),
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    keep_busy(right, &mut entering).await;
    let asked = ask::<_, CounterApi, _>(left, HELD, Add(1)).await;
    assert_eq!(asked, Err(CallError::NoReply));
    drop(release);
    let served = eventually(&binding, || async { count(right, HELD).await == Ok(2) });
    assert!(served.await, "the call was dropped although it was queued");
}

/// One-way messages to an idle grain of a silo pass while that silo still
/// tries to send another one on, although only one may be on its way to it at
/// a time. The one it sends on arrives once.
pub async fn messages_pass_while_their_silo_sends_others_on<H: Harness>(binding: H::Binding) {
    let (gone, near) = (114, 115);
    let mut stale = stale::<H>(&binding, gone, Capacity::ONE, true).await;
    let post = |key| {
        let left = &stale.left;
        async move {
            let counter = GrainId::<CounterApi>::new(key);
            left.post_local(&counter, Add(1)).await.is_ok()
        }
    };
    assert!(post(gone).await, "the message was handed back");
    let Some(held) = <H::Binding as Binding>::Channels::recv(&mut stale.held).await else {
        unreachable!("the silo outlives the scenario");
    };
    assert!(post(near).await, "the message to an idle grain never left");
    let passed = eventually(&binding, || async {
        count(&stale.right, near).await == Ok(1)
    });
    assert!(passed.await, "the message to an idle grain never arrived");
    let _link_gone = <H::Binding as Binding>::Channels::try_send(&held.decide, true);
    let arrived = <H::Binding as Binding>::Channels::recv(&mut stale.third).await;
    let arrived = arrived.map(|(received, receipt)| {
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
        (received.frame.key, received.frame.peer)
    });
    assert_eq!(arrived, Some((gone.to_le_bytes().to_vec(), Some(LEFT))));
    binding.sleep(SETTLE).await;
    let again = <H::Binding as Binding>::Channels::try_recv(&mut stale.third);
    assert!(again.is_none(), "the message was sent on twice");
}

/// The silo that sends a message on answers for it: when its link refuses the
/// message, whoever waits for its outcome hears once that it was refused, and
/// the hooks of the silo that sent it first hear nothing of a loss.
pub async fn messages_a_silo_could_not_send_on_are_refused_once<H: Harness>(binding: H::Binding) {
    let (gone, waiting) = (116, 117);
    let mut stale = stale::<H>(&binding, gone, Capacity::Unbounded, true).await;
    let refusing = async |held: &mut Receiver<H::Binding, HeldSend<H::Binding>>| {
        let held = <H::Binding as Binding>::Channels::recv(held).await;
        held.is_some_and(|held| {
            <H::Binding as Binding>::Channels::try_send(&held.decide, false).is_ok()
        })
    };
    let asked = ask::<_, CounterApi, _>(&stale.left, gone, Add(1));
    let started = binding.now();
    let (asked, refused) = join(asked, refusing(&mut stale.held)).await;
    let waited = binding.now().saturating_sub(started);
    assert!(refused, "the call never reached the link");
    assert_eq!(asked, Err(CallError::Refused(Refusal::Other)));
    assert!(waited < RESPONSE_TIMEOUT / 2, "the refusal took {waited:?}");

    let received = async {
        let mut frame = raw::<CounterApi>(
            gone,
            Fingerprint::message::<Get>(),
            Kind::Send,
            alloc::vec::Vec::new(),
        );
        frame.continuation = Some(super::reported_to(waiting, gone));
        stale.right.receive_local(LEFT, frame).await
    };
    let (received, refused) = join(received, refusing(&mut stale.held)).await;
    assert!(refused, "the call for a grain never reached the link");
    assert_eq!(received, Ok(()), "the silo that sent it on answers for it");
    let heard = eventually(&binding, || async {
        ask::<_, CounterApi, _>(&stale.right, waiting, LastReport).await
            == Ok(Some(Err(CallError::Refused(Refusal::Other))))
    });
    assert!(
        heard.await,
        "the grain never heard that its call was refused"
    );
    assert_eq!(count(&stale.right, NEVER_RECEIVED).await, Ok(0));
}

/// A call tells every silo it reaches how long its caller still waits, less
/// each time it is sent again, and a call that no caller waits for says
/// nothing. Neither gets a time to live of its own when first sent.
pub async fn calls_tell_how_long_their_caller_waits<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder().fenced_retry(AGAIN).build();
    let gates = (None, None, None, None, None);
    let (left, mut right, _third) = watched_in::<H>(binding.clone(), config, Tuning::LOOSE, gates);
    let client = &Client::new(&left);
    let (asked, sent_on, into) = (118, 119, 120);
    for key in [asked, sent_on, into] {
        claim_as(client, RIGHT, key).await;
    }
    let fenced = Err(Declined::Fenced(Duration::ZERO));
    let met = async {
        let first = meet_call(&binding, &mut right, Some(fenced)).await?;
        let again = meet_call(&binding, &mut right, Some(Err(Declined::Busy))).await?;
        Some((first.header, again.header))
    };
    let (called, met) = join(ask::<_, CounterApi, _>(client, asked, Add(1)), met).await;
    assert_eq!(called, Err(CallError::Refused(Refusal::Other)));
    let Some((first, again)) = met else {
        unreachable!("the call never came twice");
    };
    assert_eq!(first.ttl, None, "the call got a time to live");
    let Some((first, again)) = first.waits.zip(again.waits) else {
        unreachable!("the call does not say how long its caller waits: {first:?}, {again:?}");
    };
    assert!(first <= RESPONSE_TIMEOUT, "{first:?}");
    assert!(
        again <= first.saturating_sub(AGAIN),
        "{again:?} of {first:?}"
    );

    let limit = RESPONSE_TIMEOUT / 2;
    let mut frame = add_one(sent_on, Kind::Call(7));
    frame.header.waits = Some(limit);
    let received = client.receive_local(THIRD, frame);
    let met = meet_call(&binding, &mut right, Some(Ok(())));
    let (received, met) = join(received, met).await;
    assert_eq!(received, Ok(()));
    let waits = met.and_then(|frame| frame.header.waits);
    assert!(
        waits.is_some_and(|waits| waits <= limit),
        "the call sent on says {waits:?}"
    );

    let mut from = client.clone();
    let (to, reply_to) = (GrainId::new(into), GrainId::new(into));
    let called = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut from, &to, Get, &reply_to, into,
    );
    let met = meet_call(&binding, &mut right, Some(Ok(())));
    let (called, met) = join(called, met).await;
    assert!(called.is_ok(), "the call was handed back");
    let waits = met.map(|frame| frame.header.waits);
    assert_eq!(waits, Some(None), "nobody waits for this call");
}

/// Two hosts of counters whose [`HELD`] is busy on [`RIGHT`] as `holder`
/// takes it over, and what lets its turn end.
struct TakenOver<B: Binding> {
    right: Client<Kit<B>>,
    /// What [`RIGHT`] sends to [`THIRD`].
    third: KitInbox<B>,
    release: Sender<B, ()>,
}

impl<B: Binding + SpawnLocal + Clone> TakenOver<B> {
    async fn by<H: Harness<Binding = B>>(
        binding: &B,
        holder: KitPeer,
        queue: impl AsyncFnOnce(&Client<Kit<B>>),
    ) -> Self {
        let (saves, mut entering, release) = held_saves::<B>();
        let (to_third, third) = B::Channels::channel(Capacity::Unbounded);
        let tuning = Tuning {
            defer_turns: Capacity::from_const(100),
            ..Tuning::LOOSE
        };
        let ((left, right, _running), _wires) = wired_cluster::<H>(
            binding.clone(),
            (Role::Host, Role::Host),
            None,
            fenced_config(FENCE_MARGIN),
            tuning,
            (Some(saves), (None, None), None, None, None),
            (Some(to_third), None, |_| {}),
        );
        let (left, right) = (&Client::new(&left), &Client::new(&right));
        advertised(binding, left).await;
        keep_busy(right, &mut entering).await;
        queue(right).await;
        assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
        claim_as(left, holder, HELD).await;
        // Those of the two hosts, once the lapsed one is back, and of `holder`.
        let renewed = eventually(binding, || async { directory(left, Leases).await == Ok(3) });
        assert!(renewed.await, "the silo never renewed its lease");
        Self {
            right: right.clone(),
            third,
            release,
        }
    }
}

/// Calls that a fenced silo hands on to the silo that took their grain over
/// still say how long their callers wait: one of another silo, and one made on
/// the fenced silo itself.
pub async fn calls_handed_over_tell_how_long_their_caller_waits<H: Harness>(binding: H::Binding) {
    let mut asked = None;
    let mut taken = TakenOver::by::<H>(&binding, THIRD, async |right| {
        let mut frame = add_one(HELD, Kind::Call(7));
        frame.header.waits = Some(RESPONSE_TIMEOUT);
        assert_eq!(right.receive_local(LEFT, frame).await, Ok(()));
        let held = GrainId::<CounterApi>::new(HELD);
        asked = right.request_local(&held, Add(1)).await.ok();
    })
    .await;
    drop(taken.release);
    let mut origins = alloc::vec::Vec::new();
    for _ in 0..2 {
        let frame = meet_call(&binding, &mut taken.third, Some(Err(Declined::Busy))).await;
        let Some(frame) = frame else {
            unreachable!("a call was not handed over");
        };
        let waits = frame.header.waits;
        assert!(
            waits.is_some_and(|waits| waits < RESPONSE_TIMEOUT),
            "the call handed over says {waits:?}"
        );
        assert_eq!(frame.header.ttl, None, "the call got a time to live");
        origins.push(frame.peer);
    }
    origins.sort_unstable();
    assert_eq!(origins, [None, Some(LEFT)]);
    assert_eq!(reply(asked).await, Err(CallError::Refused(Refusal::Other)));
}

/// A call of another silo that a fenced silo cannot hand on is refused
/// while its caller still waits.
pub async fn calls_nobody_takes_over_are_refused_while_their_caller_waits<H: Harness>(
    binding: H::Binding,
) {
    let waits = RESPONSE_TIMEOUT;
    let mut started = binding.now();
    let mut taken = TakenOver::by::<H>(&binding, super::GONE, async |right| {
        let mut frame = add_one(HELD, Kind::Call(7));
        frame.header.waits = Some(waits);
        started = binding.now();
        assert_eq!(right.receive_local(THIRD, frame).await, Ok(()));
    })
    .await;
    drop(taken.release);
    let told = <H::Binding as Binding>::Channels::recv(&mut taken.third).await;
    let waited = binding.now().saturating_sub(started);
    let told = told.map(|(received, _)| received.frame.header.kind);
    assert_eq!(
        told,
        Some(Kind::NoReply(7, CallError::Refused(Refusal::Other)))
    );
    assert!(waited < waits, "the caller heard after {waited:?}");
    let _alive = taken.right;
}

/// How many attempts to hand an item over the executor of a [`Crowding`]
/// refuses.
const CROWDED_ATTEMPTS: usize = 2;

/// `B`, whose executor is crowded while `room` has room: once the test took
/// words from its other end, it refuses that many tasks given at once, and
/// whoever waits for it to take one meanwhile waits for good, though the task
/// runs.
struct Crowding<B: Binding> {
    inner: B,
    room: Sender<B, ()>,
}

impl<B: Binding> Crowding<B> {
    /// `inner`, taking every task, and what has it refuse some.
    fn new(inner: B) -> (Self, Receiver<B, ()>) {
        let (room, words) = B::Channels::channel(Capacity::from_const(CROWDED_ATTEMPTS));
        for _word in 0..CROWDED_ATTEMPTS {
            let _room = B::Channels::try_send(&room, ());
        }
        (Self { inner, room }, words)
    }
}

impl<B: Binding + Clone> Clone for Crowding<B> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            room: self.room.clone(),
        }
    }
}

impl<B: Binding> fmt::Debug for Crowding<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Crowding")
    }
}

impl<B: Binding> Binding for Crowding<B> {
    type Channels = B::Channels;
    type Handles = B::Handles;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, duration: Duration) -> B::Sleep {
        self.inner.sleep(duration)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.inner.since_epoch()
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.inner.end()
    }
}

impl<B: Binding + SpawnLocal> SpawnLocal for Crowding<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        if B::Channels::try_send(&self.room, ()).is_ok() {
            Err(task)
        } else {
            self.inner.spawn_local(task)
        }
    }

    async fn offer_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        let crowded = B::Channels::room(&self.room).is_some_and(|room| room > 0);
        let offered = self.inner.offer_local(task).await;
        if crowded {
            pending::<()>().await;
        }
        offered
    }
}

/// `H`, running each scenario on a [`Crowding`] binding that takes every task.
#[derive_where(Debug)]
struct Crowded<H>(PhantomData<fn() -> H>);

impl<H: Harness> Harness for Crowded<H> {
    type Binding = Crowding<H::Binding>;

    fn seed() -> teatro_silo::Seed {
        H::seed()
    }

    fn run<F, T>(test: F)
    where
        F: FnOnce(Self::Binding) -> T,
        T: Future<Output = ()> + 'static,
    {
        H::run(|binding| test(Crowding::new(binding).0));
    }
}

/// An item for subscribers of a type that the publishing silo hosts and its
/// fanout does not know, offered while neither the executor nor the spawner
/// takes a task, is reported refused, as it reached no grain.
pub async fn items_no_task_can_hand_to_unknown_subscribers_are_reported_refused<H: Harness>(
    binding: H::Binding,
) {
    let (binding, mut words) = Crowding::new(binding);
    let (holds, held_next) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (entered, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        tight: Tight {
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        ticks: TickLayout::SubscribersUnknown,
        delivery_attempts: Capacity::from_const(CROWDED_ATTEMPTS),
        ..Tuning::LOOSE
    };
    let spawns = SpawnGate {
        holds: held_next,
        entered,
        release: released,
    };
    let (_left, right, _running) = steered_cluster::<Crowded<H>>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (None, None), None, None, Some(spawns)),
    );
    let client = &Client::new(&right);
    let listening = ask::<_, CounterApi, _>(client, 61, Listen { stream: 21 }).await;
    assert_eq!(listening, Ok(true));
    for tally in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(client, tally).await, Ok(0));
    }

    // The spawner holds the task that hands the item over.
    let _held = <H::Binding as Binding>::Channels::try_send(&holds, ());
    tick(client, 21, 3).await;
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut held).await,
        Some(())
    );
    // The spawner never gets past starting the held task, so what fills its
    // mailbox now stays there.
    let idle: LocalTask = Box::pin(async {});
    assert!(spawned_at_once(&right, idle), "the spawner had no room");
    for _attempt in 0..CROWDED_ATTEMPTS {
        let word = <H::Binding as Binding>::Channels::try_recv(&mut words);
        assert_eq!(word, Some(()));
    }
    let _let_go = <H::Binding as Binding>::Channels::try_send(&release, ());

    let reported = eventually(&binding, || async {
        count(client, REFUSED).await == Ok(1) || count(client, NEVER_RECEIVED).await == Ok(1)
    });
    assert!(reported.await, "the item was not given up in time");
    assert_eq!(count(client, NEVER_RECEIVED).await, Ok(0));
    assert_eq!(count(client, REFUSED).await, Ok(1));
    assert_eq!(count(client, 61).await, Ok(0));
}

/// A call with a time to live that a silo sent on, and that waited for room at
/// a full link, tells the silo it reaches what is left of both of its times
/// from when the link took it.
pub async fn calls_that_waited_for_a_link_say_what_is_left_of_their_time_to_live<H: Harness>(
    binding: H::Binding,
) {
    let (offer, mut handed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        links: Capacity::ONE,
        ..Tuning::LOOSE
    };
    let ((left, mut to_right, _third), _running) = watched_holding::<H>(
        binding.clone(),
        Role::Host,
        ClusterConfig::default(),
        tuning,
        (None, None, None, None, None),
        Some(Holding::InTurn(offer, true)),
    );
    let client = &Client::new(&left);
    let keys = [124, 125, 126];
    for (key, id) in keys.into_iter().zip(7..) {
        claim_as(client, RIGHT, key).await;
        let mut call = add_one(key, Kind::Call(id));
        call.header.ttl = Some(RESPONSE_TIMEOUT * 2);
        call.header.waits = Some(RESPONSE_TIMEOUT * 2);
        assert_eq!(client.receive_local(THIRD, call).await, Ok(()));
    }
    let held_back = RESPONSE_TIMEOUT / 4;
    // The link holds one call and its mailbox another, so that the third
    // waits for room.
    binding.sleep(held_back).await;
    let let_go = async {
        while let Some(decide) = <H::Binding as Binding>::Channels::recv(&mut handed).await {
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, true);
        }
    };
    let taken = async {
        let mut last = None;
        for _ in keys {
            let (received, receipt) =
                <H::Binding as Binding>::Channels::recv(&mut to_right).await?;
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
            let header = received.frame.header;
            assert!(matches!(header.kind, Kind::Call(_)));
            last = header.ttl.zip(header.waits);
        }
        last
    };
    let Either::Right((Some((ttl, waits)), _)) = select(pin!(let_go), pin!(taken)).await else {
        unreachable!("the last call does not say both of its times");
    };
    let most = (RESPONSE_TIMEOUT * 2).saturating_sub(held_back);
    assert!(ttl <= most, "the call that waited says it lives {ttl:?}");
    assert!(
        waits <= most,
        "the call that waited says it waits {waits:?}"
    );
}

/// A call that waited for room at a full link tells the silo it reaches how
/// long its caller waits from when the link took it.
pub async fn calls_that_waited_for_a_link_say_what_is_left_of_their_wait<H: Harness>(
    binding: H::Binding,
) {
    let (offer, mut handed) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        links: Capacity::ONE,
        ..Tuning::LOOSE
    };
    let ((left, mut to_right, _third), _running) = watched_holding::<H>(
        binding.clone(),
        Role::Host,
        ClusterConfig::default(),
        tuning,
        (None, None, None, None, None),
        Some(Holding::InTurn(offer, true)),
    );
    let client = &Client::new(&left);
    let keys = [121, 122, 123];
    for key in keys {
        claim_as(client, RIGHT, key).await;
    }
    let held_back = RESPONSE_TIMEOUT / 4;
    // The link holds one call and its mailbox another, so that the third
    // waits for room.
    let calls = join_all(keys.map(|key| ask::<_, CounterApi, _>(client, key, Add(1))));
    let taken = async {
        binding.sleep(held_back).await;
        let mut waits = alloc::vec::Vec::new();
        for _ in keys {
            let decide = <H::Binding as Binding>::Channels::recv(&mut handed).await?;
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, true);
            let (received, receipt) =
                <H::Binding as Binding>::Channels::recv(&mut to_right).await?;
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
            waits.push(received.frame.header.waits);
        }
        Some(waits)
    };
    let Either::Right((waits, _)) = select(pin!(calls), pin!(taken)).await else {
        unreachable!("nobody answers the calls");
    };
    let Some(&[_, _, Some(last)]) = waits.as_deref() else {
        unreachable!("the link did not take three calls: {waits:?}");
    };
    assert!(
        last <= RESPONSE_TIMEOUT.saturating_sub(held_back),
        "the call that waited says {last:?}"
    );
}
