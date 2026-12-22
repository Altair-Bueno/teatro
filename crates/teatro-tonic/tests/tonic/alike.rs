//! Pinned, pooled and stateless grains behave the same for a caller on
//! another silo as for one on their own: each test takes the same steps
//! for both, and compares what they saw.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::num::NonZeroUsize;
use core::ops::Range;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::join_all;
use teatro::CallError;
use teatro::system::Kind;
use teatro::system::Loss;
use teatro_silo::Capacity;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use tokio::time::timeout;

use super::gated::Caller;
use super::gated::Hosting;
use super::gated::Learnt;
use super::gated::Plan;
use super::gated::Site;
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

    const fn caller(&self, from: From) -> Caller {
        match from {
            From::TheGrainsSilo => self.host.caller,
            From::AnotherSilo => self.other.caller,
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

/// Whether a silo that hosts key 1 of an interface reaches key 2, which
/// only another silo hosts, as a silo hosting neither does.
async fn reaches_other_keys(hosting: Hosting) {
    let (one, two) = match hosting {
        Hosting::Kept => (
            Plan {
                keeps: &[1],
                ..Plan::default()
            },
            Plan {
                keeps: &[2],
                ..Plan::default()
            },
        ),
        Hosting::Pooled => (
            Plan {
                pools: &[1],
                ..Plan::default()
            },
            Plan {
                pools: &[2],
                ..Plan::default()
            },
        ),
        Hosting::Hired => return,
    };
    let (two, mut turns) = two.start();
    let one = one.join(&two);
    let neither = Plan::default().join(&two);
    neither.caller.finds(hosting, 2).await;
    let mut learnt = Vec::new();
    for caller in [two.caller, neither.caller, one.caller] {
        let called = turns.passing(caller.call(hosting, 2, 7)).await;
        learnt.push((called, caller.post(hosting, 2, 8).await));
    }
    assert_eq!(learnt, [(Learnt::Told(Ok(7)), true); 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a silo that pins an interface never asks the directory for a key it does not: `Host::target` refuses it"]
async fn silos_pinning_a_grain_reach_those_pinned_elsewhere() {
    reaches_other_keys(Hosting::Kept).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a silo that pools an interface never asks the directory for a key it does not: `Host::target` refuses it"]
async fn silos_pooling_a_grain_reach_those_pooled_elsewhere() {
    reaches_other_keys(Hosting::Pooled).await;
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
/// `None` when it waits, and what it learns in the end.
async fn call_a_full_grain(hosting: Hosting, from: From) -> (Option<Learnt>, Learnt) {
    let mut pair = Pair::start(tight(hosting), hosting).await;
    let own = pair.host.caller;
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

/// A call to a full grain waits for room on the grain's own silo, and then
/// runs. One from another silo is refused while the grain is still full.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_grains_have_calls_of_their_silo_wait_and_refuse_others() {
    let refused = Learnt::Told(Err(CallError::Refused));
    for hosting in [Hosting::Kept, Hosting::Pooled] {
        let own = call_a_full_grain(hosting, From::TheGrainsSilo).await;
        assert_eq!(own, (None, Learnt::Told(Ok(3))), "{hosting:?}");
        let other = call_a_full_grain(hosting, From::AnotherSilo).await;
        assert_eq!(other, (Some(refused), refused), "{hosting:?}");
    }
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
async fn post_all(caller: Caller, hosting: Hosting, ids: Range<u32>) -> usize {
    let posts = ids.map(|id| caller.post(hosting, KEY, id));
    let sent = join_all(posts).await;
    sent.into_iter().filter(|sent| *sent).count()
}

/// Call the grain [`KEY`] for turns `ids` at once.
async fn call_all(caller: Caller, hosting: Hosting, ids: Range<u32>) -> Vec<Learnt> {
    join_all(ids.map(|id| caller.call(hosting, KEY, id))).await
}

/// The answers to calls for turns `ids` that all ran.
fn answers(ids: Range<u32>) -> Vec<Learnt> {
    ids.map(|id| Learnt::Told(Ok(id))).collect()
}

/// Drain `host` while its grain runs turn 0 for `caller`, which meanwhile
/// posts messages 1 to 4 and makes calls 5 to 8: every one runs, wherever.
async fn drain_under_load(host: &Site, turns: &mut Turns, caller: Caller, hosting: Hosting) {
    let held = tokio::spawn(caller.call(hosting, KEY, 0));
    let first = turns.next().await;
    assert_eq!(first.at, host.me);
    let drain = host.running.drain(DrainConfig::default());
    let load = async {
        first.pass();
        tokio::join!(
            post_all(caller, hosting, 1..5),
            call_all(caller, hosting, 5..9)
        )
    };
    let (drained, sent) = turns.passing(async { tokio::join!(drain, load) }).await;
    assert!(drained.is_clean(), "{drained:?}");
    assert_eq!(held.await.unwrap(), Learnt::Told(Ok(0)));
    assert_eq!(sent, (4, answers(5..9)));
    turns.pass(9).await;
    assert_eq!(turns.numbers(), (0..9).collect::<Vec<_>>());
}

/// Requests for the stateless grains of a silo that drains, then stops its
/// server, all run, there or on the other silo hosting them, and on that
/// one only once the server stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn callers_of_workers_move_on_from_a_silo_that_stopped() {
    let hired = Hosting::Hired;
    let mut pair = Pair::start(hosts(hired), hired).await;
    let mut next = hosts(hired).join(&pair.host);
    let caller = pair.other.caller;
    drain_under_load(&pair.host, &mut pair.turns, caller, hired).await;
    pair.host.server.stop().await;
    let load = async {
        tokio::join!(
            post_all(caller, hired, 9..12),
            call_all(caller, hired, 12..15)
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
#[ignore = "callers trust a remembered location for `location_ttl`, and a drained silo keeps taking requests for stateless grains"]
async fn callers_of_workers_move_on_from_a_drained_silo() {
    let hired = Hosting::Hired;
    let mut pair = Pair::start(hosts(hired), hired).await;
    let next = hosts(hired).join(&pair.host);
    let caller = pair.other.caller;
    drain_under_load(&pair.host, &mut pair.turns, caller, hired).await;
    let learnt = pair.turns.passing(caller.call(hired, KEY, 9)).await;
    assert_eq!(learnt, Learnt::Told(Ok(9)));
    assert_eq!(pair.turns.began.last(), Some(&(9, next.me)));
}

/// Requests for a pinned grain whose silo drains all run while the silo
/// does, and those sent once its server stopped are given up to their
/// senders.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn senders_to_a_pinned_grain_hear_of_all_a_drain_costs() {
    let kept = Hosting::Kept;
    let mut pair = Pair::start(hosts(kept), kept).await;
    let caller = pair.other.caller;
    drain_under_load(&pair.host, &mut pair.turns, caller, kept).await;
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

/// Whether message 2, which a pinned grain queued for a caller `from`
/// there, ran or was reported by the time its silo stopped, right after a
/// clean drain.
async fn outlives_a_drain(from: From) -> bool {
    let kept = Hosting::Kept;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let one_by_one = Plan {
        cluster: ClusterConfig::builder().in_flight(Capacity::ONE).build(),
        ..Plan::default()
    };
    let (other, turns) = one_by_one.start();
    let host = Plan {
        grains: Some(runtime.handle().clone()),
        server: Some(runtime.handle().clone()),
        ..hosts(kept)
    }
    .join(&other);
    other.caller.finds(kept, KEY).await;
    let mut pair = Pair { host, other, turns };
    let caller = pair.caller(from);
    assert!(caller.post(kept, KEY, 1).await);
    let first = pair.turns.next().await;
    assert!(caller.post(kept, KEY, 2).await);
    assert!(caller.post(kept, KEY, 3).await, "2 was not answered");
    let mut drain = pin!(pair.host.running.drain(DrainConfig::default()));
    let drained = match timeout(Duration::from_secs(1), &mut drain).await {
        Ok(drained) => drained,
        Err(_waiting) => {
            first.pass();
            pair.turns.passing(drain).await
        }
    };
    let ran = pair.turns.numbers().contains(&2);
    tokio::task::spawn_blocking(move || drop(runtime))
        .await
        .unwrap();
    ran || !drained.is_clean() || !pair.losses().is_empty()
}

/// A one-way message a pinned grain queued runs before a drain of its silo
/// ends cleanly, or somebody hears of it, since the silo may stop then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a drain does not wait for the one-way messages pinned grains queue"]
async fn drains_leave_no_message_to_a_pinned_grain_behind() {
    let outlives = [
        outlives_a_drain(From::TheGrainsSilo).await,
        outlives_a_drain(From::AnotherSilo).await,
    ];
    assert_eq!(outlives, [true; 2]);
}
