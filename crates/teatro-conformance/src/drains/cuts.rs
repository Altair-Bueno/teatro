//! Drains over links a test cuts, and what leaves before they return.

use alloc::vec::Vec;
use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;

use crate::Add;
use crate::Busy;
use crate::CONFLICTING;
use crate::CounterApi;
use crate::Ear;
use crate::FENCE_MARGIN;
use crate::Fail;
use crate::Get;
use crate::Harness;
use crate::Kit;
#[cfg(doc)]
use crate::LEFT;
use crate::LastReport;
use crate::Pair;
use crate::Plod;
use crate::RESPONSE_TIMEOUT;
use crate::RETIRING;
#[cfg(doc)]
use crate::RIGHT;
use crate::Role;
use crate::Slow;
use crate::Steer;
use crate::Survey;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::drain_fully;
use crate::eventually;
use crate::reply;
use crate::steered_cluster;
use crate::wired_cluster;

/// Where a scenario cuts [`RIGHT`] off.
pub(crate) type Sever<B> = <<B as Binding>::Channels as Channels>::Sender<()>;

/// What the links of a silo cut off do with every frame, replies included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cut {
    /// They refuse it, as those of a silo whose executor stopped would.
    Refusing,
    /// They never answer for it.
    Silent,
}

/// The suite's two hosts, whose [`RIGHT`] silo is cut off once told so on
/// the [`Sever`] returned: until then its links take every frame, and from
/// then on they do what `cut` says. The future returned decides for those
/// links, and must run alongside the scenario; it never ends.
pub(crate) fn severable_cluster<H: Harness>(
    binding: H::Binding,
    cut: Cut,
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    let config = ClusterConfig::default();
    severable_cluster_with::<H>(binding, cut, config, Tuning::LOOSE, None)
}

/// [`severable_cluster`], joined as `config` says, tuned by `tuning` and
/// [`RIGHT`] heard by `ear`, as in [`wired_cluster`].
pub(crate) fn severable_cluster_with<H: Harness>(
    binding: H::Binding,
    cut: Cut,
    config: ClusterConfig,
    tuning: Tuning,
    ear: Option<Ear<H::Binding>>,
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    severable_cluster_steered::<H>(binding, cut, config, tuning, None, (ear, |_| {}))
}

/// [`severable_cluster_with`], [`RIGHT`] reading the frames from [`LEFT`]
/// as `steer` says, when given.
pub(crate) fn severable_cluster_steered<H: Harness>(
    binding: H::Binding,
    cut: Cut,
    config: ClusterConfig,
    tuning: Tuning,
    steer: Option<Steer<H::Binding>>,
    (ear, prepare): (
        Option<Ear<H::Binding>>,
        impl FnOnce(&mut Boot<Kit<H::Binding>>),
    ),
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (sever, mut severed) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let gates = (None, (None, Some(hold)), steer, None, None);
    let roles = (Role::Host, Role::Host);
    let pair = wired_cluster::<H>(
        binding,
        roles,
        None,
        config,
        tuning,
        gates,
        (None, ear, prepare),
    )
    .0;
    let deciding = async move {
        let mut off = false;
        let mut unanswered = Vec::new();
        while let Some(decide) = <H::Binding as Binding>::Channels::recv(&mut decisions).await {
            off |= <H::Binding as Binding>::Channels::try_recv(&mut severed).is_some();
            if off && cut == Cut::Silent {
                unanswered.push(decide);
            } else {
                let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, !off);
            }
        }
    };
    (pair, sever, deciding)
}

/// The replies of a grain's last turns on a draining silo to callers on
/// another silo leave the silo before the drain returns, so that stopping
/// the executor once it returned loses none of them.
pub async fn replies_of_the_last_turns_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = pin!(async {
        advertised(&binding, left).await;
        let key = 53;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let busy = right
            .request_local(
                &GrainId::<CounterApi>::new(key),
                Busy { duration: RETIRING },
            )
            .await
            .ok();
        let (asked, ()) = join(
            async {
                binding.sleep(RETIRING / 8).await;
                ask::<_, CounterApi, _>(left, key, Add(1)).await
            },
            async {
                binding.sleep(RETIRING / 4).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(reply(busy).await, Ok(()));
        assert_eq!(
            asked,
            Ok(6),
            "the reply of a last turn had not left when the drain returned"
        );
    });
    let Either::Left(((), _)) = select(scenario, pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// Run `scenario` with the links of [`RIGHT`] served by `deciding`, as
/// [`severable_cluster`] asks.
pub(crate) async fn alongside(
    scenario: impl Future<Output = ()>,
    deciding: impl Future<Output = ()>,
) {
    let Either::Left(((), _)) = select(pin!(scenario), pin!(deciding)).await else {
        unreachable!("the links of the draining silo outlive the scenario");
    };
}

/// The replies of the reads a grain on a draining silo runs as the drain
/// begins, one alone and one that joined it, leave for their callers on
/// another silo before the drain returns.
pub async fn replies_of_the_last_reads_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        let key = 80;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let slow = Slow { duration: RETIRING };
        let (first, second, ()) = futures_util::future::join3(
            ask::<_, CounterApi, _>(left, key, slow),
            ask::<_, CounterApi, _>(left, key, slow),
            async {
                binding.sleep(RETIRING / 2).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(
            (first, second),
            (Ok(5), Ok(5)),
            "the reply of a last read had not left when the drain returned"
        );
    };
    alongside(scenario, deciding).await;
}

/// The caller on another silo of a grain's last turn on a draining silo that
/// fails is told so before the drain returns, rather than left to its
/// response timeout; and one whose turn never ran there, because the grain
/// could not be saved before it, is answered by the grain's next activation.
pub async fn failures_of_the_last_turns_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        let failing = 81;
        for key in [failing, CONFLICTING] {
            assert_eq!(count(right, key).await, Ok(0));
            assert_eq!(count(left, key).await, Ok(0));
        }
        let busy = Busy { duration: RETIRING };
        for key in [failing, CONFLICTING] {
            let posted = right
                .post_local(&GrainId::<CounterApi>::new(key), busy)
                .await;
            assert!(posted.is_ok(), "counter {key} took no busy turn");
        }
        let asked = binding.now();
        let (failed, unsaved, ()) = futures_util::future::join3(
            async {
                let failed = ask::<_, CounterApi, _>(left, failing, Fail).await;
                (failed, binding.now().saturating_sub(asked))
            },
            async {
                let unsaved = ask::<_, CounterApi, _>(left, CONFLICTING, Add(1)).await;
                (unsaved, binding.now().saturating_sub(asked))
            },
            async {
                binding.sleep(RETIRING / 2).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(failed.0, Err(CallError::NoReply));
        assert_eq!(unsaved.0, Ok(1));
        for waited in [failed.1, unsaved.1] {
            assert!(
                waited < RESPONSE_TIMEOUT / 2,
                "a caller was answered after {waited:?}"
            );
        }
    };
    alongside(scenario, deciding).await;
}

/// The outcome of a call that a grain on another silo made to a grain on a
/// draining silo, and that one of its last turns answers, leaves for the
/// caller before the drain returns.
pub async fn outcomes_of_the_last_turns_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        let (key, other) = (82, 83);
        assert_eq!(ask::<_, CounterApi, _>(right, other, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, other, Add(1)).await, Ok(5));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(1));
        let busy = Busy { duration: RETIRING };
        let posted = right
            .post_local(&GrainId::<CounterApi>::new(other), busy)
            .await;
        assert!(posted.is_ok(), "the counter took no busy turn");
        let survey = Survey { other };
        assert_eq!(ask::<_, CounterApi, _>(left, key, survey).await, Ok(()));
        binding.sleep(RETIRING / 2).await;
        drain_fully(&running).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        let reported = eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, key, LastReport).await == Ok(Some(Ok(5)))
        })
        .await;
        assert!(
            reported,
            "the outcome of a last turn had not left when the drain returned: {:?}",
            ask::<_, CounterApi, _>(left, key, LastReport).await
        );
    };
    alongside(scenario, deciding).await;
}

/// The outcome of a call between two grains of a draining silo, answered by
/// one of the last turns once the grain that made the call retired, leaves
/// for that grain's next silo before the drain returns.
pub async fn outcomes_between_drained_grains_leave_before_the_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        let (key, other) = (86, 87);
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
        assert_eq!(ask::<_, CounterApi, _>(right, other, Add(5)).await, Ok(5));
        let busy = Busy { duration: RETIRING };
        let posted = right
            .post_local(&GrainId::<CounterApi>::new(other), busy)
            .await;
        assert!(posted.is_ok(), "the counter took no busy turn");
        let survey = Survey { other };
        assert_eq!(ask::<_, CounterApi, _>(right, key, survey).await, Ok(()));
        drain_fully(&running).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        let reported = eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, key, LastReport).await == Ok(Some(Ok(5)))
        })
        .await;
        assert!(
            reported,
            "the outcome of a last turn had not left when the drain returned: {:?}",
            ask::<_, CounterApi, _>(left, key, LastReport).await
        );
    };
    alongside(scenario, deciding).await;
}

/// The reply of a turn that outlasted a fence leaves before a drain
/// returns, although the silo claimed the grain again since and another
/// activation of it waits for that turn to end.
pub async fn replies_of_activations_fenced_before_a_drain_leave_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let ((left, right, running), sever, deciding) =
        severable_cluster_with::<H>(binding.clone(), Cut::Refusing, config, Tuning::LOOSE, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        let key = 88;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let slow = Slow {
            duration: RETIRING * 2,
        };
        let (asked, _next, ()) = futures_util::future::join3(
            ask::<_, CounterApi, _>(left, key, slow),
            async {
                binding.sleep(RETIRING / 2).await;
                ask::<_, CounterApi, _>(right, key, Get).await
            },
            async {
                binding.sleep(RETIRING / 4).await;
                running.fencer().fence();
                binding.sleep(RETIRING).await;
                drain_fully(&running).await;
                let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
            },
        )
        .await;
        assert_eq!(
            asked,
            Ok(5),
            "the reply of a fenced activation had not left when the drain returned"
        );
    };
    alongside(scenario, deciding).await;
}

/// Drain [`RIGHT`] for at most `window` while one of its counters answers a
/// call from [`LEFT`] through a link cut off as `cut` says, and tell how the
/// drain ended and how long it took. The turn that answers takes
/// [`RETIRING`] from when the drain begins, or a little less.
pub(crate) async fn drained_over_a_cut_link<H: Harness>(
    binding: H::Binding,
    cut: Cut,
    window: Option<Duration>,
) -> (Drained, Duration) {
    let ((left, right, running), sever, deciding) = severable_cluster::<H>(binding.clone(), cut);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let (ended, mut end) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let scenario = async {
        advertised(&binding, left).await;
        let key = 84;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        let plod = Plod { duration: RETIRING };
        let (asked, drained) = join(ask::<_, CounterApi, _>(left, key, plod), async {
            binding.sleep(RETIRING / 8).await;
            let started = binding.now();
            let config = DrainConfig::builder().window(window).build();
            let drained = running.drain(config).await;
            (drained, binding.now().saturating_sub(started))
        })
        .await;
        assert_eq!(asked, Err(CallError::NoReply));
        let _scenario_gone = <H::Binding as Binding>::Channels::try_send(&ended, drained);
    };
    alongside(scenario, deciding).await;
    let drained = <H::Binding as Binding>::Channels::try_recv(&mut end);
    assert!(drained.is_some(), "the drain never ended");
    drained.unwrap_or_default()
}

/// A drain with no window gives up the reply of a last turn whose link
/// never answers for it, once the response timeout passed, and reports that
/// it was cut short.
pub async fn drains_give_up_replies_their_link_never_answers_for<H: Harness>(binding: H::Binding) {
    let (drained, took) = drained_over_a_cut_link::<H>(binding, Cut::Silent, None).await;
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            unsaved: 0,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        }
    );
    assert!(
        took >= RESPONSE_TIMEOUT,
        "the drain gave the reply up after {took:?}"
    );
    assert!(
        took < RESPONSE_TIMEOUT + RETIRING * 3,
        "the drain waited {took:?} for the reply"
    );
}

/// A drain whose window passes before the link of a last turn's reply
/// answered for it returns then, and reports that it was cut short.
pub async fn drains_past_their_window_leave_unanswered_replies<H: Harness>(binding: H::Binding) {
    let window = RETIRING * 2;
    let (drained, took) = drained_over_a_cut_link::<H>(binding, Cut::Silent, Some(window)).await;
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            unsaved: 0,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        }
    );
    assert!(took >= window, "the drain ended after {took:?}");
    assert!(
        took < RESPONSE_TIMEOUT,
        "the drain outlasted its window: {took:?}"
    );
}

/// A drain reports that it was cut short when the link refused the reply
/// of a last turn: that reply is lost, although nothing is left to wait
/// for.
pub async fn drains_report_replies_their_link_refused<H: Harness>(binding: H::Binding) {
    let (drained, took) = drained_over_a_cut_link::<H>(binding, Cut::Refusing, None).await;
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            unsaved: 0,
            unfinished: 0,
            unwoken: 0,
            kept: 0,
        }
    );
    assert!(
        took < RESPONSE_TIMEOUT,
        "the drain waited {took:?} for a reply already lost"
    );
}

/// A drain reports that it was cut short when the outcome of a last turn,
/// which the silo routes through its own ingress, was refused by the link
/// of the silo it goes to.
pub async fn drains_report_outcomes_their_link_refused<H: Harness>(binding: H::Binding) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        let (key, other) = (89, 90);
        assert_eq!(ask::<_, CounterApi, _>(right, other, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, other, Add(1)).await, Ok(5));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(1));
        let busy = Busy { duration: RETIRING };
        let posted = right
            .post_local(&GrainId::<CounterApi>::new(other), busy)
            .await;
        assert!(posted.is_ok(), "the counter took no busy turn");
        let survey = Survey { other };
        assert_eq!(ask::<_, CounterApi, _>(left, key, survey).await, Ok(()));
        binding.sleep(RETIRING / 2).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        let drained = running.drain(DrainConfig::default()).await;
        assert!(drained.cut_short, "the lost outcome went unreported");
    };
    alongside(scenario, deciding).await;
}

/// A reply lost before a drain began is none of the drain's: it ends
/// cleanly.
pub async fn drains_do_not_report_replies_lost_before_them<H: Harness>(binding: H::Binding) {
    let ((left, right, running), sever, deciding) =
        severable_cluster::<H>(binding.clone(), Cut::Refusing);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    let scenario = async {
        advertised(&binding, left).await;
        let key = 91;
        assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
        assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert_eq!(
            ask::<_, CounterApi, _>(left, key, Add(1)).await,
            Err(CallError::NoReply)
        );
        drain_fully(&running).await;
    };
    alongside(scenario, deciding).await;
}

/// A drain waits for the reply of a turn that ended before the drain began,
/// while the link has not taken that reply yet.
pub async fn replies_on_their_way_as_a_drain_begins_leave_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gates = (None, (None, Some(hold)), None, None, None);
    let roles = (Role::Host, Role::Host);
    let config = ClusterConfig::default();
    let (left, right, running) =
        steered_cluster::<H>(binding.clone(), roles, None, config, Tuning::LOOSE, gates);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let key = 92;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let (asked, ()) = join(ask::<_, CounterApi, _>(left, key, Add(1)), async {
        let replying = <H::Binding as Binding>::Channels::recv(&mut decisions).await;
        assert!(replying.is_some(), "the reply never reached its link");
        let mut draining = pin!(drain_fully(&running));
        let waited = pin!(binding.sleep(RETIRING));
        let early = matches!(select(draining.as_mut(), waited).await, Either::Left(_));
        assert!(!early, "the drain returned before the link took the reply");
        if let Some(decide) = replying {
            let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, true);
        }
        draining.await;
    })
    .await;
    assert_eq!(asked, Ok(5));
}
