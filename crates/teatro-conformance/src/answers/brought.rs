//! Scenarios for a link whose answer brings the reply to the call it sent:
//! which calls get theirs that way, and what becomes of a reply that the
//! answer did not carry.

use alloc::boxed::Box;
use core::future::Future;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro_silo::Answering;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Replying;
use teatro_silo::SpawnLocal;

use crate::Add;
use crate::CounterApi;
use crate::FENCE_MARGIN;
use crate::HELD;
use crate::Harness;
use crate::Holding;
use crate::Kit;
use crate::KitFrame;
use crate::KitInbox;
use crate::KitPeer;
use crate::KitReceipt;
use crate::LEFT;
use crate::Mishap;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Role;
use crate::SETTLE;
use crate::Steer;
use crate::THIRD;
use crate::TIGHT_SPAWNER;
use crate::Tight;
use crate::Tuning;
use crate::add_one;
use crate::advertised;
use crate::ask;
use crate::claim_as;
use crate::count;
use crate::draining_cluster;
use crate::ended_within;
use crate::fenced_config;
use crate::full::held_saves;
use crate::hold_the_spawner;
use crate::in_time;
use crate::leases::fenced;
use crate::leases::supersede;
use crate::queues::comes;
use crate::reply_to;
use crate::spawn_gate;
use crate::steered_cluster;
use crate::watched;
use crate::watched_draining;
use crate::watched_holding;
use crate::watched_in;
use crate::watched_with;

/// How long a link waits for a reply to answer with. A scenario in which it
/// must not wait at all fails if this passes.
const WITHIN: Duration = RESPONSE_TIMEOUT;

/// The counter that is called.
const CALLED: u32 = 190;

/// The id of the call.
const CALL: u64 = 7;

/// Hand `silo` a call for counter `key` that `peer` sent, over a link that can
/// answer with the reply.
async fn called<B: Binding + SpawnLocal>(
    silo: &Client<Kit<B>>,
    peer: KitPeer,
    key: u32,
) -> Result<Answering<Kit<B>>, Declined> {
    let call = add_one(key, Kind::Call(CALL));
    silo.receive_answering_local(peer, call).await
}

/// The reply that a link waits for as `answering`.
async fn replied<B: Binding>(answering: Answering<Kit<B>>) -> Replying<Kit<B>> {
    let Some(replying) = answering.reply(WITHIN).await else {
        unreachable!("the reply never came");
    };
    assert_eq!(replying.frame().header.kind, Kind::Reply(CALL));
    replying
}

/// What `work` gives, which must not wait for a reply.
async fn at_once<B: Binding, T>(binding: &B, work: impl Future<Output = T>) -> T {
    let started = binding.now();
    let done = work.await;
    let took = binding.now().saturating_sub(started);
    assert!(took < WITHIN, "it waited {took:?} for a reply");
    done
}

/// Answer the frame behind `receipt` with `answer`.
fn answer<B: Binding>(receipt: &KitReceipt<B>, answer: Result<Option<Box<KitFrame>>, Declined>) {
    let heard = B::Channels::try_send(receipt, answer).is_ok();
    assert!(heard, "nobody waited for the answer");
}

/// Check that no frame comes down `wire` for a while.
async fn stays_quiet<B: Binding>(binding: &B, wire: &mut KitInbox<B>) {
    binding.sleep(SETTLE).await;
    let came = B::Channels::try_recv(wire).map(|(received, _)| received.frame.header.kind);
    assert_eq!(came, None, "a frame came");
}

/// The reply to a call that ends in time comes in the answer to it: its caller
/// gets it, and the silo that was called sends no frame.
pub async fn quick_replies_come_in_the_answer_to_their_call<H: Harness>(binding: H::Binding) {
    let (hold, mut sent) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        answers: Some(WITHIN),
        ..Tuning::LOOSE
    };
    let gates = (None, (None, Some(hold)), None, None, None);
    let config = ClusterConfig::default();
    let roles = (Role::Remote, Role::Host);
    let (left, _right, _running) =
        steered_cluster::<H>(binding.clone(), roles, None, config, tuning, gates);
    let left = &Client::new(&left);
    advertised(&binding, left).await;
    for n in 1..=3 {
        assert_eq!(ask::<_, CounterApi, _>(left, CALLED, Add(1)).await, Ok(n));
    }
    binding.sleep(SETTLE).await;
    let sent = <H::Binding as Binding>::Channels::try_recv(&mut sent);
    assert!(sent.is_none(), "the silo that was called sent a frame");
}

/// A link that waited long enough for a reply answers that the silo took the
/// call, and the reply comes later, once, in a frame of its own.
pub async fn slow_replies_come_in_a_frame_after_the_receipt<H: Harness>(binding: H::Binding) {
    let (saves, mut saving, finish) = held_saves::<H::Binding>();
    let gates = (Some(saves), None, None, None, None);
    let (left, mut right, _third) = watched_with::<H>(binding.clone(), Tuning::LOOSE, gates);
    let Ok(answering) = called(&Client::new(&left), RIGHT, HELD).await else {
        unreachable!("the silo declined the call");
    };
    let turn = <H::Binding as Binding>::Channels::recv(&mut saving).await;
    assert_eq!(turn, Some(HELD), "the call never ran");
    let replying = answering.reply(SETTLE).await;
    assert!(replying.is_none(), "the reply came before its turn ended");
    stays_quiet(&binding, &mut right).await;
    let _store_gone = <H::Binding as Binding>::Channels::try_send(&finish, ());
    let (reply, receipt) = comes(&binding, &mut right).await;
    assert_eq!(reply.header.kind, Kind::Reply(CALL));
    answer::<H::Binding>(&receipt, Ok(None));
    stays_quiet(&binding, &mut right).await;
}

/// A link that would wait for the reply hears at once that a grain is full, or
/// that the silo is fenced.
pub async fn calls_that_are_declined_wait_for_no_reply<H: Harness>(binding: H::Binding) {
    let (saves, mut saving, finish) = held_saves::<H::Binding>();
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let gates = (Some(saves), None, None, None, None);
    let (left, _right, _third) = watched_with::<H>(binding.clone(), tuning, gates);
    let left = &Client::new(&left);
    let held = GrainId::<CounterApi>::new(HELD);
    assert!(left.post_local(&held, Add(1)).await.is_ok());
    let turn = <H::Binding as Binding>::Channels::recv(&mut saving).await;
    assert_eq!(turn, Some(HELD), "the turn never saved");
    assert!(left.post_local(&held, Add(1)).await.is_ok());
    let told = at_once(&binding, called(left, RIGHT, HELD)).await;
    assert_eq!(told.err(), Some(Declined::Full));
    drop(finish);

    let config = fenced_config(FENCE_MARGIN);
    let (host, joined) = (Role::Host, config.clone());
    let (left, right, _running) = draining_cluster::<H>(binding.clone(), host, host, None, joined);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let first = CALLED + 1;
    assert_eq!(ask::<_, CounterApi, _>(right, first, Add(1)).await, Ok(1));
    supersede(left, &config).await;
    fenced(&binding, right, first).await;
    let told = at_once(&binding, called(right, LEFT, CALLED)).await.err();
    assert!(matches!(told, Some(Declined::Fenced(_))), "{told:?}");
}

/// A drain waits for the reply that a link has in its hand, and ends cleanly
/// once the link says that the answer carried it.
pub async fn drains_wait_for_a_reply_in_the_hand_of_a_link<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::default();
    let gates = (None, None, None, None, None);
    let ((left, mut right, _third), running) =
        watched_draining::<H>(binding.clone(), Role::Host, config, Tuning::LOOSE, gates);
    let Ok(answering) = called(&Client::new(&left), RIGHT, CALLED).await else {
        unreachable!("the silo declined the call");
    };
    let replying = replied(answering).await;
    let mut drain = pin!(running.drain(DrainConfig::default()));
    let early = ended_within(&binding, SETTLE, drain.as_mut()).await;
    assert_eq!(early, None, "the drain did not wait for the reply");
    replying.sent();
    assert_eq!(drain.await, Drained::default());
    stays_quiet(&binding, &mut right).await;
}

/// A reply that was offered to a link which stopped waiting, or that the link
/// had in its hand and dropped, as its answer went nowhere, leaves once in a
/// frame of its own. A drain waits until a link took that.
pub async fn replies_an_answer_did_not_carry_leave_once_in_a_frame<H: Harness>(
    binding: H::Binding,
) {
    for in_its_hand in [false, true] {
        let config = ClusterConfig::default();
        let gates = (None, None, None, None, None);
        let ((left, mut right, _third), running) =
            watched_draining::<H>(binding.clone(), Role::Host, config, Tuning::LOOSE, gates);
        let left = &Client::new(&left);
        let Ok(answering) = called(left, RIGHT, CALLED).await else {
            unreachable!("the silo declined the call");
        };
        // The turn of the call ended before this one, so its reply is there.
        assert_eq!(count(left, CALLED).await, Ok(1));
        let dropped = if in_its_hand {
            Either::Left(replied(answering).await)
        } else {
            Either::Right(answering)
        };
        let mut drain = pin!(running.drain(DrainConfig::default()));
        let early = ended_within(&binding, SETTLE, drain.as_mut()).await;
        assert_eq!(early, None, "the drain left the reply, {in_its_hand}");
        drop(dropped);
        let leaving = Box::pin(comes(&binding, &mut right));
        let Either::Right(((reply, receipt), _)) = select(drain.as_mut(), leaving).await else {
            unreachable!("the drain ended before the reply left, {in_its_hand}");
        };
        assert_eq!(reply.header.kind, Kind::Reply(CALL), "{in_its_hand}");
        answer::<H::Binding>(&receipt, Ok(None));
        assert_eq!(drain.await, Drained::default(), "{in_its_hand}");
        stays_quiet(&binding, &mut right).await;
    }
}

/// A reply that a link hands back while neither the spawner nor its executor
/// has room leaves in a frame before a drain ends.
pub async fn replies_handed_back_to_a_full_spawner_leave_in_a_frame<H: Harness>(
    binding: H::Binding,
) {
    let (spawns, (holds, mut held, unhold)) = spawn_gate::<H::Binding>();
    let (config, gates) = (
        ClusterConfig::default(),
        (None, None, Some(spawns), None, None),
    );
    let ((left, mut right, _third), running) =
        watched_draining::<H>(binding.clone(), Role::Host, config, TIGHT_SPAWNER, gates);
    let client = &Client::new(&left);
    assert_eq!(count(client, CALLED).await, Ok(0));
    hold_the_spawner(&left, &holds, &mut held).await;
    let Ok(answering) = called(client, RIGHT, CALLED).await else {
        unreachable!("the silo declined the call");
    };
    drop(replied(answering).await);
    let drain = pin!(running.drain(DrainConfig::default()));
    let leaving = Box::pin(comes(&binding, &mut right));
    let Either::Right(((reply, receipt), drain)) = select(drain, leaving).await else {
        unreachable!("the drain ended before the reply left");
    };
    assert_eq!(reply.header.kind, Kind::Reply(CALL));
    let _spawner_gone = <H::Binding as Binding>::Channels::try_send(&unhold, ());
    answer::<H::Binding>(&receipt, Ok(None));
    assert_eq!(drain.await, Drained::default());
    stays_quiet(&binding, &mut right).await;
}

/// The caller whose answer is lost on its way hears that there is no reply,
/// although the call ran, and it is not sent again. The silo that answered
/// drains cleanly, as it does not know.
pub async fn calls_whose_answer_is_lost_run_once<H: Harness>(binding: H::Binding) {
    let (plan, plans) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (seen, mut calls) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let steer = Steer {
        interface: Fingerprint::interface::<CounterApi>(),
        unfollowed: false,
        plans,
        seen,
    };
    let tuning = Tuning {
        answers: Some(WITHIN),
        ..Tuning::LOOSE
    };
    let gates = (None, (None, None), Some(steer), None, None);
    let config = ClusterConfig::default();
    let roles = (Role::Remote, Role::Host);
    let (left, right, running) =
        steered_cluster::<H>(binding.clone(), roles, None, config, tuning, gates);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    assert!(<H::Binding as Binding>::Channels::try_send(&plan, Mishap::Mute).is_ok());
    let asked = ask::<_, CounterApi, _>(left, CALLED, Add(1)).await;
    assert_eq!(asked, Err(CallError::NoReply));
    binding.sleep(SETTLE).await;
    let arrived = <H::Binding as Binding>::Channels::try_recv(&mut calls);
    assert_eq!(
        arrived.map(|kind| matches!(kind, Kind::Call(_))),
        Some(true)
    );
    let again = <H::Binding as Binding>::Channels::try_recv(&mut calls);
    assert_eq!(again, None, "the call was sent again");
    assert_eq!(
        count(right, CALLED).await,
        Ok(1),
        "the call did not run once"
    );
    assert_eq!(
        running.drain(DrainConfig::default()).await,
        Drained::default()
    );
}

/// A call that a silo sent on for another brings its reply in no answer: the
/// link does not wait, and the silo that made the call gets the reply in one
/// frame. A call that names the peer it came from gets its reply as any other.
pub async fn replies_to_calls_sent_on_go_to_their_caller<H: Harness>(binding: H::Binding) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    let left = &Client::new(&left);
    let mut call = add_one(CALLED, Kind::Call(CALL));
    call.header.hops = 1;
    call.peer = Some(THIRD);
    let sent_on = async {
        let answering = left.receive_answering_local(RIGHT, call).await;
        let Ok(answering) = answering else {
            unreachable!("the silo declined the call");
        };
        answering.reply(WITHIN).await
    };
    let replying = at_once(&binding, sent_on).await;
    assert!(replying.is_none(), "the silo that sent it on got the reply");
    let (reply, receipt) = comes(&binding, &mut third).await;
    assert_eq!(reply.header.kind, Kind::Reply(CALL));
    answer::<H::Binding>(&receipt, Ok(None));
    stays_quiet(&binding, &mut third).await;

    let mut call = add_one(CALLED, Kind::Call(CALL));
    call.peer = Some(RIGHT);
    let Ok(answering) = left.receive_answering_local(RIGHT, call).await else {
        unreachable!("the silo declined the call");
    };
    replied(answering).await.sent();
    stays_quiet(&binding, &mut right).await;
}

/// A link does not wait for the reply to a call that the silo sends on, whose
/// grain lives elsewhere: that silo answers the caller itself.
pub async fn calls_a_silo_sends_on_wait_for_no_reply<H: Harness>(binding: H::Binding) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    let left = &Client::new(&left);
    claim_as(left, THIRD, CALLED).await;
    let sent_on = async {
        let Ok(answering) = called(left, RIGHT, CALLED).await else {
            unreachable!("the silo declined the call");
        };
        answering.reply(WITHIN).await
    };
    let replying = at_once(&binding, sent_on).await;
    assert!(
        replying.is_none(),
        "a silo that holds no such grain replied"
    );
    let (call, receipt) = comes(&binding, &mut third).await;
    assert_eq!(call.header.kind, Kind::Call(CALL));
    assert_eq!(call.peer, Some(RIGHT), "it does not name its caller");
    answer::<H::Binding>(&receipt, Ok(None));
    stays_quiet(&binding, &mut third).await;
    let answered = |kind: Kind| matches!(kind, Kind::Reply(_) | Kind::NoReply(..));
    while let Some((received, _)) = <H::Binding as Binding>::Channels::try_recv(&mut right) {
        let kind = received.frame.header.kind;
        assert!(!answered(kind), "the call was answered as {kind:?}");
    }
}

/// A link does not wait for the reply to a call that the silo sends on while
/// that call is still on its way to where its grain lives.
pub async fn calls_on_their_way_elsewhere_wait_for_no_reply<H: Harness>(binding: H::Binding) {
    let (gate, mut held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let ((left, _right, mut third), _running) = watched_holding::<H>(
        binding.clone(),
        Role::Host,
        ClusterConfig::default(),
        Tuning::LOOSE,
        (None, None, None, None, None),
        Some(Holding::Abreast(gate)),
    );
    let left = &Client::new(&left);
    claim_as(left, THIRD, CALLED).await;
    let Ok(answering) = called(left, RIGHT, CALLED).await else {
        unreachable!("the silo declined the call");
    };
    let started = binding.now();
    let replying = answering.reply(WITHIN).await;
    let waited = binding.now().saturating_sub(started);
    assert!(
        replying.is_none(),
        "a silo that holds no such grain replied"
    );
    assert!(waited < WITHIN / 2, "it waited {waited:?} for a reply");
    let sent_on = in_time(&binding, "the call", async {
        <H::Binding as Binding>::Channels::recv(&mut held).await
    });
    let Some(sent_on) = sent_on.await else {
        unreachable!("the silo outlives the scenario");
    };
    let taken = <H::Binding as Binding>::Channels::try_send(&sent_on.decide, true);
    assert!(
        taken.is_ok(),
        "the link let the call go before it was decided"
    );
    let (call, receipt) = comes(&binding, &mut third).await;
    assert_eq!(call.header.kind, Kind::Call(CALL));
    answer::<H::Binding>(&receipt, Ok(None));
}

/// A call whose answer brings the reply gives its turn at a full grain to the
/// next one, and holds up no message to that silo, where one may be on its way:
/// each caller gets its own reply.
pub async fn replies_in_answers_free_what_their_call_held<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(10))
        .in_flight(Capacity::ONE)
        .offers(NonZeroUsize::MIN)
        .build();
    let gates = (None, None, None, None, None);
    let (left, mut right, _third) = watched_in::<H>(binding.clone(), config, Tuning::LOOSE, gates);
    let left = &Client::new(&left);
    claim_as(left, RIGHT, CALLED).await;
    let asked = join_all([1, 2].map(|n| ask::<_, CounterApi, _>(left, CALLED, Add(n))));
    let playing = async {
        for _ in 0..2 {
            let (_, receipt) = comes(&binding, &mut right).await;
            answer::<H::Binding>(&receipt, Err(Declined::Full));
        }
        for _ in 0..2 {
            // The second offer leaves only once the first gave its turn back.
            let (offer, receipt) = comes(&binding, &mut right).await;
            assert!(offer.header.leave.is_some(), "it left without a turn");
            let added = offer.payload.first().copied().unwrap_or_default();
            let reply = reply_to(&offer, 0, u32::from(added) * 10);
            assert!(reply.is_some(), "it is no call");
            answer::<H::Binding>(&receipt, Ok(reply.map(Box::new)));
        }
        let counter = GrainId::<CounterApi>::new(CALLED);
        let posting = left.post_local(&counter, Add(3));
        let (posted, (message, receipt)) = join(posting, comes(&binding, &mut right)).await;
        assert!(posted.is_ok(), "the message had no place");
        assert_eq!(message.header.kind, Kind::Send);
        answer::<H::Binding>(&receipt, Ok(None));
    };
    let (asked, ()) = in_time(&binding, "the replies", join(asked, playing)).await;
    assert_eq!(asked, [Ok(10), Ok(20)]);
}
