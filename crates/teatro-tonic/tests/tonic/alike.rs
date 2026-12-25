//! Pinned, pooled and stateless grains behave the same for a caller on
//! another silo as for one on their own: each test takes the same steps
//! for both, and compares what they saw.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::num::NonZeroUsize;
use core::ops::Range;
use core::pin::pin;
use core::time::Duration;

use duplicate::duplicate_item;
use futures_util::future::join_all;
use teatro::CallError;
use teatro::CallInto;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Eligible;
use teatro::system::Hosting as Advertised;
use teatro::system::Kind;
use teatro::system::Loss;
use teatro::system::Sharing;
use teatro_silo::Capacity;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use super::cluster::RegistryApi;
use super::cluster::anyone;
use super::gated::Caller;
use super::gated::Hosting;
use super::gated::KeptApi;
use super::gated::Learnt;
use super::gated::Pass;
use super::gated::Passed;
use super::gated::Plan;
use super::gated::PooledApi;
use super::gated::Site;
use super::gated::ToldApi;
use super::gated::Turn;
use super::gated::Turns;

/// The key of the grain that silos hosting one pin or pool.
const KEY: u32 = 1;

/// A key no silo pins or pools.
const NOBODYS: u32 = 9;

/// Where a caller is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum From {
    TheGrainsSilo,
    AnotherSilo,
}

/// A silo hosting grains as `plan` says, and one hosting none.
struct Pair {
    host: Site,
    other: Site,
    turns: Turns,
}

impl Pair {
    async fn start(plan: Plan, hosting: Hosting) -> Self {
        let (host, turns) = plan.start();
        let other = Plan::default().join(&host);
        other.caller.finds(hosting, KEY).await;
        Self { host, other, turns }
    }

    fn caller(&self, from: From) -> Caller {
        match from {
            From::TheGrainsSilo => self.host.caller.clone(),
            From::AnotherSilo => self.other.caller.clone(),
        }
    }

    /// The losses either silo reported so far.
    fn losses(&mut self) -> Vec<Loss> {
        [self.host.losses.rest(), self.other.losses.rest()].concat()
    }
}

/// A silo hosting [`KEY`] as `hosting` says, or stateless grains.
fn hosts(hosting: Hosting) -> Plan {
    let plan = Plan::default();
    match hosting {
        Hosting::Kept => Plan {
            keeps: &[KEY],
            ..plan
        },
        Hosting::Pooled => Plan {
            pools: &[KEY],
            ..plan
        },
        Hosting::Hired => Plan {
            hires: true,
            ..plan
        },
    }
}

/// [`hosts`], where each grain queues one message at most.
fn tight(hosting: Hosting) -> Plan {
    Plan {
        mailbox: Capacity::ONE,
        ..hosts(hosting)
    }
}

/// A silo that pins or pools key 1 of an interface reaches key 2, which only
/// another silo hosts, over a real link and across threads, as a silo hosting
/// neither does. The conformance suite has the rest of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_pinning_a_grain_reach_those_pinned_elsewhere() {
    let pins = |keys: &'static [u32]| Plan {
        keeps: keys,
        pools: keys,
        ..Plan::default()
    };
    let (two, mut turns) = pins(&[2]).start();
    let one = pins(&[1]).join(&two);
    let neither = Plan::default().join(&two);
    for hosting in [Hosting::Kept, Hosting::Pooled] {
        neither.caller.finds(hosting, 2).await;
        let mut learnt = Vec::new();
        for caller in [&two.caller, &neither.caller, &one.caller] {
            let called = turns.passing(caller.call(hosting, 2, 7)).await;
            learnt.push((called, caller.post(hosting, 2, 8).await));
        }
        assert_eq!(learnt, [(Learnt::Told(Ok(7)), true); 3], "{hosting:?}");
    }
}

/// One-way messages for a full grain wait for room, and all of them run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_messages_wait_for_room_from_any_silo() {
    for hosting in [Hosting::Kept, Hosting::Pooled] {
        for from in [From::TheGrainsSilo, From::AnotherSilo] {
            let mut pair = Pair::start(tight(hosting), hosting).await;
            let caller = pair.caller(from);
            assert!(caller.post(hosting, KEY, 0).await);
            let first = pair.turns.next().await;
            let posts = tokio::spawn(join_all((1..=8).map(|id| caller.post(hosting, KEY, id))));
            assert_eq!(first.pass(), 0);
            pair.turns.pass(9).await;
            assert_eq!(posts.await.unwrap(), [true; 8], "{hosting:?} {from:?}");
            assert_eq!(pair.turns.numbers(), (0..9).collect::<Vec<_>>());
            assert_eq!(pair.losses(), [], "{hosting:?} {from:?}");
        }
    }
}

/// Have the grain [`KEY`] run turn 1 and queue message 2, so that it has no
/// room, call it, and tell what the call learns while it stays full, or
/// `None` when it waits, and what it learns once the grain goes on.
async fn call_a_full_grain(hosting: Hosting, from: From) -> (Option<Learnt>, Learnt) {
    let mut pair = Pair::start(tight(hosting), hosting).await;
    let own = pair.host.caller.clone();
    assert!(own.post(hosting, KEY, 1).await);
    let first = pair.turns.next().await;
    assert!(own.post(hosting, KEY, 2).await);
    let mut call = pin!(pair.caller(from).call(hosting, KEY, 3));
    let meanwhile = timeout(Duration::from_secs(2), &mut call).await.ok();
    assert_eq!(first.pass(), 1);
    let learnt = match meanwhile {
        Some(learnt) => learnt,
        None => pair.turns.passing(call).await,
    };
    (meanwhile, learnt)
}

/// A call to a full grain waits for room, and then runs, whichever silo made
/// it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_grains_have_calls_from_any_silo_wait() {
    let cases = [Hosting::Kept, Hosting::Pooled].map(|hosting| {
        [From::TheGrainsSilo, From::AnotherSilo].map(|from| async move {
            let learnt = call_a_full_grain(hosting, from).await;
            assert_eq!(learnt, (None, Learnt::Told(Ok(3))), "{hosting:?} {from:?}");
        })
    });
    join_all(cases.into_iter().flatten()).await;
}

/// A call to a grain of its own silo that stays full is handed back once
/// the response timeout passed, and never runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_a_grain_that_stays_full_are_handed_back_on_its_silo() {
    for hosting in [Hosting::Kept, Hosting::Pooled] {
        let plan = Plan {
            response_timeout: Duration::from_millis(200),
            ..tight(hosting)
        };
        let (host, mut turns) = plan.start();
        assert!(host.caller.post(hosting, KEY, 1).await);
        let first = turns.next().await;
        assert!(host.caller.post(hosting, KEY, 2).await);
        let learnt = host.caller.call(hosting, KEY, 3).await;
        assert_eq!(learnt, Learnt::HandedBack, "{hosting:?}");
        assert_eq!(first.pass(), 1);
        turns.pass(2).await;
        assert!(host.caller.post(hosting, KEY, 4).await);
        turns.pass(3).await;
        assert_eq!(turns.numbers(), [1, 2, 4], "{hosting:?}");
    }
}

/// A pool runs as many requests at once as it has members, wherever they
/// come from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pools_serve_with_every_member_from_any_silo() {
    const MEMBERS: usize = 3;
    for from in [From::TheGrainsSilo, From::AnotherSilo] {
        let plan = Plan {
            members: NonZeroUsize::new(MEMBERS).unwrap(),
            ..hosts(Hosting::Pooled)
        };
        let mut pair = Pair::start(plan, Hosting::Pooled).await;
        let caller = pair.caller(from);
        let calls = tokio::spawn(join_all(
            (0..5).map(|id| caller.call(Hosting::Pooled, KEY, id)),
        ));
        let mut running = Vec::new();
        for _ in 0..MEMBERS {
            running.push(pair.turns.next().await);
        }
        assert!(pair.turns.is_quiet(), "{from:?}");
        for turn in running {
            turn.pass();
        }
        let learnt = pair.turns.passing(calls).await.unwrap();
        let answered: Vec<_> = (0..5).map(|id| Learnt::Told(Ok(id))).collect();
        assert_eq!(learnt, answered, "{from:?}");
    }
}

/// A call whose turn fails gets no reply, and nobody hears of a one-way
/// message whose turn does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_turns_are_told_the_same_to_any_silo() {
    for hosting in [Hosting::Kept, Hosting::Pooled, Hosting::Hired] {
        for from in [From::TheGrainsSilo, From::AnotherSilo] {
            let mut pair = Pair::start(hosts(hosting), hosting).await;
            let caller = pair.caller(from);
            let (posted, ()) = tokio::join!(caller.post(hosting, KEY, 1), async {
                pair.turns.next().await.fail();
            });
            assert!(posted, "{hosting:?} {from:?}");
            let (learnt, ()) = tokio::join!(caller.call(hosting, KEY, 2), async {
                pair.turns.next().await.fail();
            });
            assert_eq!(
                learnt,
                Learnt::Told(Err(CallError::NoReply)),
                "{hosting:?} {from:?}"
            );
            let after = pair.turns.passing(caller.call(hosting, KEY, 3)).await;
            assert_eq!(after, Learnt::Told(Ok(3)), "{hosting:?} {from:?}");
            assert_eq!(pair.losses(), [], "{hosting:?} {from:?}");
        }
    }
}

/// Messages to a grain nobody hosts are handed back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_nobody_pins_are_told_the_same_to_any_silo() {
    for hosting in [Hosting::Kept, Hosting::Pooled] {
        for from in [From::TheGrainsSilo, From::AnotherSilo] {
            let mut pair = Pair::start(hosts(hosting), hosting).await;
            let caller = pair.caller(from);
            assert!(
                !caller.post(hosting, NOBODYS, 1).await,
                "{hosting:?} {from:?}"
            );
            let learnt = caller.call(hosting, NOBODYS, 2).await;
            assert_eq!(learnt, Learnt::HandedBack, "{hosting:?} {from:?}");
            assert_eq!(pair.losses(), [], "{hosting:?} {from:?}");
        }
    }
}

/// A silo hosting stateless grains runs its own requests, and those of a
/// silo hosting none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_answer_on_their_own_silo_and_for_those_without() {
    let (first, mut turns) = hosts(Hosting::Hired).start();
    let second = hosts(Hosting::Hired).join(&first);
    let none = Plan::default().join(&first);
    none.caller.finds(Hosting::Hired, KEY).await;
    for (id, site) in (0..).zip([&first, &second, &none]) {
        let call = site.caller.call(Hosting::Hired, KEY, id);
        assert_eq!(turns.passing(call).await, Learnt::Told(Ok(id)));
    }
    let [(0, at_first), (1, at_second), (2, _)] = turns.began.as_slice() else {
        panic!("{:?}", turns.began);
    };
    assert_eq!((at_first, at_second), (&first.me, &second.me));
}

/// Post messages `ids` for the grain [`KEY`] at once; how many left.
async fn post_all(caller: &Caller, hosting: Hosting, ids: Range<u32>) -> usize {
    let posts = ids.map(|id| caller.post(hosting, KEY, id));
    let sent = join_all(posts).await;
    sent.into_iter().filter(|sent| *sent).count()
}

/// Call the grain [`KEY`] for turns `ids` at once.
async fn call_all(caller: &Caller, hosting: Hosting, ids: Range<u32>) -> Vec<Learnt> {
    join_all(ids.map(|id| caller.call(hosting, KEY, id))).await
}

/// The answers to calls for turns `ids` that all ran.
fn answers(ids: Range<u32>) -> Vec<Learnt> {
    ids.map(|id| Learnt::Told(Ok(id))).collect()
}

/// Have the grain [`KEY`] of `host`, the only silo that hosts it so far, run
/// turn 0 for `caller`, and return that turn and the call. The caller's silo
/// remembers that `host` serves the grain, and no silo that joins later.
async fn occupy(
    host: &Site,
    turns: &mut Turns,
    caller: &Caller,
    hosting: Hosting,
) -> (Turn, JoinHandle<Learnt>) {
    let held = tokio::spawn(caller.call(hosting, KEY, 0));
    let first = turns.next().await;
    assert_eq!(first.at, host.me);
    (first, held)
}

/// Drain `host` while its grain runs turn 0 for `caller`, as [`occupy`] left
/// it. The caller meanwhile posts messages 1 to 4 and makes calls 5 to 8:
/// every call runs, and every message is taken.
async fn drain_under_load(
    host: &Site,
    turns: &mut Turns,
    caller: &Caller,
    hosting: Hosting,
    (first, held): (Turn, JoinHandle<Learnt>),
) {
    let drain = host.running.drain(DrainConfig::default());
    let load = async {
        first.pass();
        tokio::join!(
            post_all(caller, hosting, 1..5),
            call_all(caller, hosting, 5..9)
        )
    };
    let (drained, sent) = turns.passing(async { tokio::join!(drain, load) }).await;
    assert!(!drained.cut_short, "{drained:?}");
    assert_eq!(held.await.unwrap(), Learnt::Told(Ok(0)));
    assert_eq!(sent, (4, answers(5..9)));
}

/// Requests for the stateless grains of a silo that drains, then stops its
/// server, all run, there or on the other silo hosting them, and on that
/// one only once the server stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callers_of_workers_move_on_from_a_silo_that_stopped() {
    let hired = Hosting::Hired;
    let mut pair = Pair::start(hosts(hired), hired).await;
    let caller = pair.other.caller.clone();
    let busy = occupy(&pair.host, &mut pair.turns, &caller, hired).await;
    let mut next = hosts(hired).join(&pair.host);
    caller.finds_at(hired, KEY, &next.me).await;
    drain_under_load(&pair.host, &mut pair.turns, &caller, hired, busy).await;
    pair.turns.pass(9).await;
    assert_eq!(pair.turns.numbers(), (0..9).collect::<Vec<_>>());
    pair.host.server.stop().await;
    let load = async {
        tokio::join!(
            post_all(&caller, hired, 9..12),
            call_all(&caller, hired, 12..15)
        )
    };
    assert_eq!(pair.turns.passing(load).await, (3, answers(12..15)));
    pair.turns.pass(15).await;
    assert_eq!(pair.turns.numbers(), (0..15).collect::<Vec<_>>());
    let moved = &pair.turns.began[9..];
    assert!(moved.iter().all(|(_, at)| *at == next.me), "{moved:?}");
    assert_eq!([pair.other.losses.rest(), next.losses.rest()].concat(), []);
}

/// Requests for stateless grains go to another silo hosting them once the
/// one they went to drained, which may stop at any time from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callers_of_workers_move_on_from_a_drained_silo() {
    let hired = Hosting::Hired;
    let mut pair = Pair::start(hosts(hired), hired).await;
    let caller = pair.other.caller.clone();
    let busy = occupy(&pair.host, &mut pair.turns, &caller, hired).await;
    let next = hosts(hired).join(&pair.host);
    caller.finds_at(hired, KEY, &next.me).await;
    drain_under_load(&pair.host, &mut pair.turns, &caller, hired, busy).await;
    pair.turns.pass(9).await;
    assert_eq!(pair.turns.numbers(), (0..9).collect::<Vec<_>>());
    let learnt = pair.turns.passing(caller.call(hired, KEY, 9)).await;
    assert_eq!(learnt, Learnt::Told(Ok(9)));
    assert_eq!(pair.turns.began.last(), Some(&(9, next.me)));
}

/// Calls to a pinned grain whose silo drains all run while the silo does.
/// So do one-way messages, unless they reach the silo at the end of its
/// drain: those wait for another silo that pins the grain, and are reported
/// lost once their time ran out. What is sent once its server stopped is
/// given up to its senders.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn senders_to_a_pinned_grain_hear_of_all_a_drain_costs() {
    let kept = Hosting::Kept;
    let mut pair = Pair::start(hosts(kept), kept).await;
    let caller = pair.other.caller.clone();
    let busy = occupy(&pair.host, &mut pair.turns, &caller, kept).await;
    drain_under_load(&pair.host, &mut pair.turns, &caller, kept, busy).await;
    let mut refused = 0;
    while pair.turns.began.len() + refused < 9 {
        tokio::select! {
            turn = pair.turns.next() => {
                turn.pass();
            }
            lost = pair.other.losses.next() => {
                assert_eq!(lost.header.kind, Kind::Send);
                assert_eq!(lost.loss, Loss::Drained, "{lost:?}");
                refused += 1;
            }
        }
    }
    let mut numbers = pair.turns.numbers();
    numbers.retain(|id| !(1..5).contains(id));
    assert_eq!(numbers, [0, 5, 6, 7, 8]);
    pair.host.server.stop().await;
    if caller.post(kept, KEY, 9).await {
        let lost = loop {
            let lost = pair.other.losses.next().await;
            if lost.header.kind == Kind::Send {
                break lost.loss;
            }
        };
        assert!(
            matches!(lost, Loss::Unreachable | Loss::Unserved),
            "{lost:?}"
        );
    }
    let learnt = caller.call(kept, KEY, 10).await;
    assert!(
        matches!(learnt, Learnt::HandedBack | Learnt::Told(Err(_))),
        "{learnt:?}"
    );
    assert!(pair.turns.is_quiet());
}

/// A drain waits for the turn of a one-way message to a pinned, pooled or
/// stateless grain, whichever silo sent it, and reports one that goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drains_count_one_way_messages_from_any_silo() {
    for hosting in [Hosting::Kept, Hosting::Pooled, Hosting::Hired] {
        for from in [From::TheGrainsSilo, From::AnotherSilo] {
            let plan = Plan {
                response_timeout: Duration::from_millis(200),
                ..hosts(hosting)
            };
            let mut pair = Pair::start(plan, hosting).await;
            assert!(pair.caller(from).post(hosting, KEY, 1).await);
            let running = pair.turns.next().await;
            let drained = pair.host.running.drain(DrainConfig::default()).await;
            assert!(!drained.is_clean(), "{hosting:?} {from:?}: {drained:?}");
            running.pass();
            let drained = pair.host.running.drain(DrainConfig::default()).await;
            assert!(drained.is_clean(), "{hosting:?} {from:?}: {drained:?}");
        }
    }
}

/// The key of the grain an outcome goes to.
const ASKER: u32 = 5;

/// Call the kept grain [`KEY`] on `site`, whose outcome goes to the grain
/// [`ASKER`] of `interface`, and wait until its turn begins.
#[duplicate_item(
    call                 interface;
    [call_for_a_pool]    [PooledApi];
    [call_for_a_virtual] [ToldApi];
)]
async fn call(site: &Site, turns: &mut Turns) -> Turn {
    let Caller(mut client) = site.caller.clone();
    let called = CallInto::<KeptApi, Pass, interface, Passed>::call_into(
        &mut client,
        &GrainId::new(KEY),
        Pass(1),
        &GrainId::new(ASKER),
        (),
    )
    .await;
    assert!(called.is_ok(), "{called:?}");
    turns.next().await
}

/// The loss of the one [`Passed`] `site` gave up.
async fn lost_outcome<R: GrainInterface>(site: &mut Site) -> Loss {
    let lost = site.losses.next().await;
    assert_eq!(lost.header.interface, Fingerprint::interface::<R>());
    lost.loss
}

/// The outcome of a call answered on a silo of threads is reported for what
/// left its grain without one: a drain of its last host.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outcomes_answered_across_threads_are_reported_for_a_drain() {
    let plan = Plan {
        response_timeout: Duration::from_secs(1),
        ..hosts(Hosting::Kept)
    };
    let (mut site, mut turns) = plan.start();
    let Caller(client) = &site.caller;
    let draining = Advertise {
        interface: Fingerprint::interface::<PooledApi>(),
        version: PooledApi::VERSION,
        eligible: Eligible::AnyKey,
        hosting: Advertised::Draining,
        sharing: Sharing::One,
    };
    let registry = GrainId::<RegistryApi>::new(anyone());
    let told = client.request(&registry, draining).await.unwrap();
    assert!(told.reply().await.is_ok());

    call_for_a_pool(&site, &mut turns).await.pass();

    assert_eq!(lost_outcome::<PooledApi>(&mut site).await, Loss::Drained);
}

/// So it is for a fence of the silo, met once the call was answered. The
/// outcome goes to a virtual grain: only the activator of one hears of a
/// fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outcomes_answered_across_threads_are_reported_for_a_fence() {
    let plan = Plan {
        response_timeout: Duration::from_secs(1),
        cluster: ClusterConfig::builder()
            .lease(Duration::from_secs(60))
            .renew_every(Duration::from_secs(20))
            .build(),
        ..hosts(Hosting::Kept)
    };
    let (mut site, mut turns) = plan.start();
    // Fence a silo that joined and advertised, as one in service has.
    site.caller.finds(Hosting::Kept, KEY).await;
    let turn = call_for_a_virtual(&site, &mut turns).await;

    site.running.fencer().fence();
    turn.pass();

    assert_eq!(lost_outcome::<ToldApi>(&mut site).await, Loss::Fenced);
}
