//! Full grains behind a link that bounds its unanswered frames.

use core::time::Duration;

use futures_util::future::join;
use futures_util::future::join_all;
use teatro::GrainId;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Running;
use teatro_silo::SpawnLocal;

use crate::Add;
use crate::CounterApi;
use crate::Expiring;
use crate::Harness;
use crate::Holding;
use crate::Kit;
use crate::LastReport;
use crate::Plod;
use crate::RESPONSE_TIMEOUT;
use crate::Ring;
use crate::Role;
use crate::SETTLE;
use crate::Slots;
use crate::Survey;
use crate::Tight;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::in_time;
use crate::linked_cluster;

/// The suite's two silos, each hosting counters whose mailboxes hold one
/// request, over links with two slots of each kind.
async fn few_slots<H: Harness>(
    binding: &H::Binding,
) -> (
    Client<Kit<H::Binding>>,
    Client<Kit<H::Binding>>,
    Running<Kit<H::Binding>>,
) {
    let slots = || {
        Some(Holding::Bounded(Slots {
            requests: 2,
            outcomes: 2,
            replies: 2,
        }))
    };
    let tuning = Tuning {
        tight: Tight {
            mailbox: Capacity::ONE,
            ..Tight::LOOSE
        },
        ..Tuning::LOOSE
    };
    let ((left, right, running), _wires) = linked_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (slots(), slots()), None, None, None),
        (None, None, |_| {}),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(binding, left).await;
    (left, right, running)
}

/// Check that what began at `started` did not wait for the response timeout,
/// and that `running` then drains cleanly.
async fn ended_early<B: Binding + SpawnLocal>(
    binding: &B,
    started: Duration,
    running: Running<Kit<B>>,
) {
    let waited = binding.now().saturating_sub(started);
    assert!(waited < RESPONSE_TIMEOUT / 2, "answered after {waited:?}");
    let drained = running.drain(DrainConfig::default());
    let drained = in_time(binding, "the drain", drained).await;
    assert!(drained.is_clean(), "{drained:?}");
}

/// More calls than a link has slots, each to a grain on another silo whose
/// turn calls a grain back on the caller's, are all answered well before the
/// response timeout: the reply that ends a turn passes the requests offered to
/// the full grain, which keep their slots until it has room. Fails with the
/// replies sharing those slots.
pub async fn replies_pass_requests_offered_over_a_link_with_few_slots<H: Harness>(
    binding: H::Binding,
) {
    const CALLS: usize = 8;
    const FULL: u32 = 175;
    const CALLED_BACK: u32 = 176;
    let (left, right, running) = few_slots::<H>(&binding).await;
    // Each grain lives where it is first called from.
    assert_eq!(count(left, CALLED_BACK).await, Ok(0));
    assert_eq!(count(right, FULL).await, Ok(0));
    let started = binding.now();
    let rung = join_all((0..CALLS).map(|_| {
        let ring = Ring {
            other: CALLED_BACK,
            back: false,
        };
        ask::<H::Binding, CounterApi, _>(left, FULL, ring)
    }));
    let rung = in_time(&binding, "the calls", rung).await;
    assert_eq!(rung, [Ok(()); CALLS]);
    let heard = ask::<_, CounterApi, _>(right, FULL, LastReport).await;
    assert_eq!(heard, Ok(Some(Ok(0))), "the grain called back");
    ended_early(&binding, started, running).await;
}

/// The reply a turn awaits crosses while more outcomes than a link has slots
/// wait for room at the grain of that turn, well before the response timeout.
/// Fails with the outcomes sharing the slots of the replies.
pub async fn replies_pass_outcomes_for_a_full_grain_over_a_link_with_few_slots<H: Harness>(
    binding: H::Binding,
) {
    const ASKING: u32 = 177;
    const CALLED: u32 = 178;
    const SURVEYED: [u32; 4] = [179, 180, 181, 182];
    let (left, right, running) = few_slots::<H>(&binding).await;
    assert_eq!(count(left, ASKING).await, Ok(0));
    // The surveyed counters answer while the turn that rings is waiting, and
    // the counter it calls only after them.
    let plods = SURVEYED
        .map(|key| (key, RESPONSE_TIMEOUT / 10))
        .into_iter()
        .chain([(CALLED, RESPONSE_TIMEOUT / 5)]);
    for (key, duration) in plods {
        assert_eq!(count(right, key).await, Ok(0));
        let plodding = right.post_local(&GrainId::<CounterApi>::new(key), Plod { duration });
        assert!(plodding.await.is_ok());
    }
    let started = binding.now();
    let surveys = join_all(
        SURVEYED.map(|other| ask::<H::Binding, CounterApi, _>(left, ASKING, Survey { other })),
    );
    let ring = Ring {
        other: CALLED,
        back: false,
    };
    let both = join(
        surveys,
        ask::<H::Binding, CounterApi, _>(left, ASKING, ring),
    );
    let (surveyed, answered) = in_time(&binding, "the calls", both).await;
    assert!(surveyed.iter().all(Result::is_ok), "{surveyed:?}");
    assert_eq!(answered, Ok(()));
    ended_early(&binding, started, running).await;
}

/// A message that outlives its time to live while it waits for a slot of the
/// link does not run: the link takes the wait off the frame's times. Fails
/// with the frame sent as it was queued.
pub async fn messages_that_expire_waiting_for_a_slot_of_a_link_never_run<H: Harness>(
    binding: H::Binding,
) {
    const FULL: u32 = 183;
    const OTHER: u32 = 184;
    const CALLS: usize = 4;
    let (left, right, running) = few_slots::<H>(&binding).await;
    assert_eq!(count(right, FULL).await, Ok(0));
    assert_eq!(count(right, OTHER).await, Ok(0));
    let full = GrainId::<CounterApi>::new(FULL);
    let duration = RESPONSE_TIMEOUT * 2 / 5;
    assert!(right.post_local(&full, Plod { duration }).await.is_ok());
    assert!(right.post_local(&full, Add(1)).await.is_ok());
    // These are offered, and hold the slots until the counter has room.
    let calls = join_all((0..CALLS).map(|_| ask::<H::Binding, CounterApi, _>(left, FULL, Add(1))));
    let posting = async {
        binding.sleep(SETTLE).await;
        let other = GrainId::<CounterApi>::new(OTHER);
        assert!(left.post_local(&other, Expiring).await.is_ok());
    };
    let both = join(calls, posting);
    let (asked, ()) = in_time(&binding, "the calls", both).await;
    assert!(asked.iter().all(Result::is_ok), "{asked:?}");
    binding.sleep(SETTLE).await;
    assert_eq!(count(right, OTHER).await, Ok(0), "an expired message ran");
    let drained = running.drain(DrainConfig::default());
    let drained = in_time(&binding, "the drain", drained).await;
    assert!(drained.is_clean(), "{drained:?}");
}
