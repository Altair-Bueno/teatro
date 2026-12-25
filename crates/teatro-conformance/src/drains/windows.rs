//! Drains that are dropped or that pass their window.

use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Kind;
use teatro::system::Sharing;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Loss;
use teatro_silo::Running;
use teatro_silo::Silo;

use crate::Add;
use crate::Busy;
use crate::CounterApi;
use crate::Ear;
use crate::Harness;
use crate::Kit;
use crate::NEVER_RECEIVED;
use crate::Pair;
use crate::QUEUED;
use crate::REFUSED;
use crate::RESPONSE_TIMEOUT;
use crate::RETIRING;
#[cfg(doc)]
use crate::RIGHT;
use crate::Role;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::directory;
use crate::draining_cluster;
use crate::eventually;
use crate::reply;
use crate::settles_at;
use crate::steered_cluster;
use crate::tight_cluster;
use crate::told;
use crate::tuned_cluster;
use crate::wired_cluster;

/// A silo that may host a grain itself, though it lets the directory place
/// it, hosts it while its advertisements did not reach the directory yet,
/// rather than fail its senders.
pub async fn hosts_not_advertised_yet_take_the_grains_they_may_host<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        prefer_own_silo: false,
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Remote);
    let config = ClusterConfig::default();
    let (left, _right, _running) =
        tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let left = &Client::new(&left);
    advertised(&binding, left).await;
    let withdraw = Advertise {
        interface: Fingerprint::interface::<CounterApi>(),
        version: 1,
        eligible: Eligible::AnyKey,
        hosting: Hosting::Withdrawn,
        sharing: Sharing::One,
    };
    assert_eq!(directory(left, withdraw).await, Ok(()));
    assert_eq!(ask::<_, CounterApi, _>(left, 83, Add(1)).await, Ok(1));
}

/// Every one-way message sent to a grain retiring from a draining silo as
/// the drain's window passes either reaches the grain's next activation or
/// is reported to the silo's undelivered hooks, those whose senders had
/// reserved room in the mailbox taking them in included.
pub async fn messages_taken_in_as_a_window_passes_are_all_accounted_for<H: Harness>(
    binding: H::Binding,
) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let key = 61;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(
            &grain,
            Busy {
                duration: WINDOW * 2,
            },
        )
        .await
        .ok();
    let senders = (0..QUEUED * 4).map(|n| {
        let binding = binding.clone();
        let grain = grain.clone();
        async move {
            let before = WINDOW.saturating_sub(WINDOW / 8);
            binding.sleep(before + WINDOW / 32 * n).await;
            right.post_local(&grain, Add(1)).await.is_ok()
        }
    });
    let config = DrainConfig::builder().window(Some(WINDOW)).build();
    let (posted, report) = join(join_all(senders), running.drain(config)).await;
    let posted = u32::try_from(posted.into_iter().filter(|posted| *posted).count()).unwrap_or(0);
    assert!(report.cut_short, "the drain ended {report:?}");
    assert_eq!(reply(busy).await, Ok(()));
    let accounted = eventually(&binding, || async {
        let arrived = count(left, key).await.map_or(0, |count| count - 4);
        let refused = count(left, REFUSED).await.unwrap_or(0);
        arrived + refused == posted
    })
    .await;
    assert!(accounted, "messages were lost unseen");
}

/// How long the drain of [`drains_past_their_window_answer_waiting_senders`]
/// may take.
pub(crate) const WINDOW: Duration = RETIRING;

/// Drain the silo behind `running`, for at most [`WINDOW`].
pub(crate) async fn drain_within<B: Binding>(running: &Running<Kit<B>>) -> Drained {
    let config = DrainConfig::builder().window(Some(WINDOW)).build();
    running.drain(config).await
}

/// Drain the silo behind `running` with no window, and check that the
/// drain did all it had to.
pub(crate) async fn drain_fully<S: Silo>(running: &Running<S>) {
    let drained = running.drain(DrainConfig::default()).await;
    assert!(drained.is_clean(), "the drain ended {drained:?}");
}

/// A drain of the last silo that may host a grain gives up the messages
/// taken in for it within one response timeout of the activation's end,
/// all of them together, rather than one response timeout per message, and
/// says that it was cut short.
pub async fn drains_of_the_last_host_give_parked_messages_up_together<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (_left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let right = &Client::new(&right);
    let key = 59;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let started = binding.now();
    let (posted, drained) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let mut posted = 0;
            for _ in 0..QUEUED {
                if right.post_local(&grain, Add(1)).await.is_ok() {
                    posted += 1;
                }
            }
            posted
        },
        running.drain(DrainConfig::default()),
    )
    .await;
    let took = binding.now().saturating_sub(started);
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(posted, QUEUED, "one-way messages were refused at once");
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            ..Drained::default()
        }
    );
    assert!(
        took < RETIRING + RESPONSE_TIMEOUT * 2,
        "the drain took {took:?}"
    );
}

/// Messages a sender sends to a grain retiring from a draining silo, then
/// once its activation ended, reach the grain's next activation in the
/// order they were sent: the later ones do not overtake those taken in.
pub async fn messages_to_a_retired_grain_keep_their_order<H: Harness>(binding: H::Binding) {
    let ((left, right, running), deciding) = held_first_cluster::<H>(binding.clone());
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 58;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        let grain = GrainId::<CounterApi>::new(key);
        let busy = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let (asked, ()) = join(
            async {
                binding.sleep(RETIRING / 4).await;
                for _ in 0..QUEUED {
                    assert!(right.post_local(&grain, Add(1)).await.is_ok());
                }
                binding.sleep(RETIRING).await;
                ask::<_, CounterApi, _>(right, key, Add(1)).await
            },
            drain_fully(&running),
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(
            asked,
            Ok(4 + QUEUED + 1),
            "the later call overtook the messages taken in"
        );
    });
    let Either::Left(((), _)) = select(scenario, pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// The suite's two hosts, whose [`RIGHT`] silo's links hold the first frame
/// it sends for [`RETIRING`], and take every frame. The future returned
/// decides for those links, and must run alongside the scenario.
pub(crate) fn held_first_cluster<H: Harness>(
    binding: H::Binding,
) -> (Pair<H::Binding>, impl Future<Output = ()>) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, (None, Some(hold)), None, None, None);
    let roles = (Role::Host, Role::Host);
    let config = ClusterConfig::default();
    let pair = steered_cluster::<H>(binding.clone(), roles, None, config, Tuning::LOOSE, gates);
    let deciding = async move {
        let Some(first) = <H::Binding as Binding>::Channels::recv(&mut decisions).await else {
            return;
        };
        let ((), ()) = join(
            async {
                binding.sleep(RETIRING).await;
                let _link_gone = <H::Binding as Binding>::Channels::try_send(&first, true);
            },
            async {
                while let Some(decide) =
                    <H::Binding as Binding>::Channels::recv(&mut decisions).await
                {
                    let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, true);
                }
            },
        )
        .await;
    };
    (pair, deciding)
}

/// One-way messages taken in for a grain retiring from a draining silo, which
/// were being handed on when the drain's caller dropped its future, each
/// reach the grain's next activation all the same.
pub async fn drains_dropped_while_handing_on_lose_nothing<H: Harness>(binding: H::Binding) {
    let ((left, right, running), deciding) = held_first_cluster::<H>(binding.clone());
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 57;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        let grain = GrainId::<CounterApi>::new(key);
        let busy = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let (posted, _gave_up) = join(
            async {
                binding.sleep(RETIRING / 4).await;
                let mut posted = 0;
                for _ in 0..QUEUED {
                    if right.post_local(&grain, Add(1)).await.is_ok() {
                        posted += 1;
                    }
                }
                posted
            },
            select(
                pin!(running.drain(DrainConfig::default())),
                pin!(binding.sleep(RETIRING + RETIRING / 2)),
            ),
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(posted, QUEUED, "one-way messages were refused at once");
        assert!(settles_at(&binding, left, key, 4 + QUEUED).await);
        assert_eq!(count(left, REFUSED).await, Ok(0));
        assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    });
    let Either::Left(((), _)) = select(scenario, pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// A drain whose window passes while it hands the messages taken in for a
/// retired grain on, its link still holding the first, gives the others
/// up, each one-way message reported to the silo's undelivered hooks, and
/// returns once that link answered: none is lost unseen.
pub async fn drains_past_their_window_give_up_what_they_still_hand_on<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), deciding) = held_first_cluster::<H>(binding.clone());
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let deciding = pin!(deciding);
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 56;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        let grain = GrainId::<CounterApi>::new(key);
        let busy = right
            .request_local(&grain, Busy { duration: RETIRING })
            .await
            .ok();
        let window = RETIRING + RETIRING / 2;
        let (posted, report) = join(
            async {
                binding.sleep(RETIRING / 4).await;
                let mut posted = 0;
                for _ in 0..QUEUED {
                    if right.post_local(&grain, Add(1)).await.is_ok() {
                        posted += 1;
                    }
                }
                posted
            },
            running.drain(DrainConfig::builder().window(Some(window)).build()),
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(posted, QUEUED, "one-way messages were refused at once");
        assert!(!report.is_clean(), "the drain ended {report:?}");
        let refused = QUEUED - 1;
        let reported = eventually(&binding, || async {
            count(left, REFUSED).await == Ok(refused)
        })
        .await;
        assert!(reported, "the one-way messages given up were not reported");
        assert!(settles_at(&binding, left, key, 5).await);
        assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    });
    let Either::Left(((), _)) = select(scenario, deciding).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// A drain whose window passes while a grain still retires returns then,
/// and answers every sender still waiting for the grain: a caller on
/// another silo gets no reply at once, and a one-way message sent on the
/// draining silo is reported undelivered, rather than either waiting for
/// the activation or being dropped unseen.
pub async fn drains_past_their_window_answer_waiting_senders<H: Harness>(binding: H::Binding) {
    // The test hears of the loss itself: a hook that hands it on to a grain
    // as the window passes may meet the fence that the outlasting turn brings.
    let (ear, mut hearing) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let ((left, right, running), _wires) = wired_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        (None, (None, None), None, None, None),
        (None, Some(Ear::Told(ear)), |_| {}),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let key = 52;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(
            &grain,
            Busy {
                duration: WINDOW * 4,
            },
        )
        .await
        .ok();
    let started = binding.now();
    let ((posted, (asked, answered)), (report, drained)) = join(
        async {
            binding.sleep(WINDOW / 4).await;
            let posted = right.post_local(&grain, Add(1)).await.is_ok();
            let asked = ask::<_, CounterApi, _>(left, key, Add(1)).await;
            (posted, (asked, binding.now().saturating_sub(started)))
        },
        async {
            let report = drain_within(&running).await;
            (report, binding.now().saturating_sub(started))
        },
    )
    .await;
    assert_eq!(
        report,
        Drained {
            cut_short: true,
            unsaved: 0,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        }
    );
    assert!(drained < WINDOW * 2, "the drain returned after {drained:?}");
    assert!(posted, "the one-way message was refused at once");
    assert_eq!(asked, Err(CallError::Refused(Refusal::Other)));
    assert!(
        answered < WINDOW * 2,
        "the caller waited {answered:?} for its answer"
    );
    let lost = told::<H::Binding>(&binding, &mut hearing).await;
    assert_eq!((lost.header.kind, lost.loss), (Kind::Send, Loss::Refused));
    assert_eq!(reply(busy).await, Ok(()));
    assert!(settles_at(&binding, left, key, 5).await);
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    let again = <H::Binding as Binding>::Channels::try_recv(&mut hearing);
    assert!(again.is_none(), "heard of {again:?} too");
}

/// Messages to a grain retiring from a draining silo beyond what its
/// mailbox holds wait for room, as for a full mailbox, then, beyond what
/// may wait for the grain's next location, ask again; each reaches the
/// grain's next activation once.
pub async fn messages_beyond_a_retiring_grains_mailbox_arrive_once<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (left, right, running) = tight_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        config,
        Capacity::ONE,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let key = 55;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let (posted, ()) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let mut posted = 0;
            for _ in 0..QUEUED {
                if right.post_local(&grain, Add(1)).await.is_ok() {
                    posted += 1;
                }
            }
            posted
        },
        async {
            binding.sleep(RETIRING / 8).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(posted, QUEUED, "one-way messages were undelivered");
    assert!(settles_at(&binding, left, key, 4 + QUEUED).await);
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
    assert_eq!(count(left, REFUSED).await, Ok(0));
}

/// A one-way message taken in for a grain retiring from a draining silo
/// whose drain's caller stopped waiting for the drain, by dropping its
/// future, reaches the grain's next activation all the same.
pub async fn drains_dropped_early_lose_nothing<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let key = 54;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let grain = GrainId::<CounterApi>::new(key);
    let busy = right
        .request_local(&grain, Busy { duration: RETIRING })
        .await
        .ok();
    let (posted, _gave_up) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            right.post_local(&grain, Add(1)).await.is_ok()
        },
        select(
            pin!(running.drain(DrainConfig::default())),
            pin!(binding.sleep(RETIRING / 2)),
        ),
    )
    .await;
    assert!(posted, "the one-way message was refused at once");
    assert_eq!(reply(busy).await, Ok(()));
    assert!(settles_at(&binding, left, key, 5).await);
    assert_eq!(count(left, REFUSED).await, Ok(0));
    assert_eq!(count(left, NEVER_RECEIVED).await, Ok(0));
}
