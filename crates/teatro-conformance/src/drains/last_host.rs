//! Callers of the last silo that hosts a grain.

use alloc::vec::Vec;
use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Kind;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Sharing;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::SpawnLocal;

use crate::Add;
use crate::BUS;
use crate::Busy;
use crate::CounterApi;
use crate::GONE;
use crate::Gated;
use crate::HELD;
use crate::Hang;
use crate::Harness;
use crate::Joint;
use crate::Kit;
use crate::KitClaimsApi;
use crate::KitInbox;
use crate::KitPeer;
#[cfg(doc)]
use crate::LEFT;
use crate::Lapse;
use crate::Leases;
use crate::Measure;
use crate::MeterApi;
use crate::Outage;
use crate::Pair;
use crate::Peek;
use crate::RESPONSE_TIMEOUT;
use crate::RETIRING;
use crate::RIGHT;
use crate::Role;
use crate::Sought;
use crate::THIRD;
use crate::Tuning;
use crate::Wires;
use crate::advertised;
use crate::ask;
use crate::claim_as;
use crate::cluster;
use crate::count;
use crate::counter_key;
use crate::directory;
use crate::directory_as;
use crate::drain_fully;
use crate::draining_cluster;
use crate::eventually;
use crate::lone;
use crate::raw;
use crate::reply;
use crate::save_gate;
use crate::tuned_cluster;
use crate::watched_as;
use crate::wired_cluster;

/// A call from another silo to a grain whose only host drains waits for a
/// host until just before its caller stops waiting, and fails only then,
/// rather than at its first retry. The drain, which had taken the call in,
/// says that it was cut short.
pub async fn callers_on_other_silos_of_the_last_host_fail_only_at_the_deadline<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .refusal_margin(Duration::from_millis(20))
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let (left, right) = (&Client::new(left), &Client::new(right));
    advertised(&binding, left).await;
    let key = 51;
    assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(1));
    let busy = right
        .request_local(
            &GrainId::<CounterApi>::new(key),
            Busy { duration: RETIRING },
        )
        .await
        .ok();
    let ((added, waited), drained) = join(
        async {
            binding.sleep(RETIRING / 4).await;
            let sent = binding.now();
            let added = ask::<_, CounterApi, _>(left, key, Add(1)).await;
            (added, binding.now().saturating_sub(sent))
        },
        async {
            binding.sleep(RETIRING / 8).await;
            running.drain(DrainConfig::default()).await
        },
    )
    .await;
    assert_eq!(reply(busy).await, Ok(()));
    assert_eq!(
        drained,
        Drained {
            cut_short: true,
            ..Drained::default()
        }
    );
    assert!(
        matches!(added, Err(CallError::Refused(_) | CallError::NoReply)),
        "{added:?}"
    );
    assert!(
        waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
        "the caller gave up after {waited:?}"
    );
}

/// A caller on another silo that never reached a grain, sending to it once
/// the grain's only host drained and left the directory, fails at once: the
/// drain is over, and nothing tells that silo from one that never was.
pub async fn new_callers_of_a_drained_last_host_fail_at_once<H: Harness>(binding: H::Binding) {
    let (left, right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Remote,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let (left, right) = (&Client::new(left), &Client::new(right));
    advertised(&binding, left).await;
    let key = 60;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(1)).await, Ok(1));
    drain_fully(&running).await;
    fails_at_once(&binding, left, key).await;
}

/// How long `sending` takes, and what it answers.
pub(crate) async fn timed<B: Binding, F: Future>(binding: &B, sending: F) -> (F::Output, Duration) {
    let sent = binding.now();
    let outcome = sending.await;
    (outcome, binding.now().saturating_sub(sent))
}

/// Check that a call and a one-way message to counter `key` from the silo
/// of `client` both fail well before their deadline.
pub(crate) async fn fails_at_once<B: Binding + SpawnLocal>(
    binding: &B,
    client: &Client<Kit<B>>,
    key: u32,
) {
    let (added, waited) = timed(binding, ask::<_, CounterApi, _>(client, key, Add(1))).await;
    assert_eq!(added, Err(CallError::Refused(Refusal::Other)));
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "the caller waited {waited:?}"
    );
    let grain = GrainId::<CounterApi>::new(key);
    let (posted, waited) = timed(binding, client.post_local(&grain, Add(1))).await;
    assert_eq!(
        posted.map_err(teatro::Undelivered::into_message),
        Err(Add(1))
    );
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "the sender waited {waited:?}"
    );
}

/// Senders to a grain that no silo ever hosted fail at once on every silo,
/// whether their silo only reaches such grains elsewhere or hosts others of
/// the interface.
pub async fn senders_to_grains_nothing_ever_hosted_fail_at_once<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Remote, Role::Remote, None);
    for silo in [left, right] {
        let client = &Client::new(silo);
        fails_at_once(&binding, client, 70).await;
        let (measured, waited) =
            timed(&binding, ask::<_, MeterApi, _>(client, BUS + 1, Measure)).await;
        assert_eq!(measured, Err(CallError::Refused(Refusal::Other)));
        assert!(
            waited < RESPONSE_TIMEOUT / 2,
            "the caller waited {waited:?}"
        );
    }
}

/// Senders to a grain whose key the directory cannot be told, as it does not
/// fit in a frame, fail at once, although their silo may host the grain, and
/// so do those that come after them.
pub async fn senders_to_grains_whose_key_fits_no_frame_fail_at_once<H: Harness>(
    binding: H::Binding,
) {
    let tuning = Tuning {
        frame_limit: size_of::<u32>() - 1,
        ..Tuning::LOOSE
    };
    let roles = (Role::Host, Role::Remote);
    let config = ClusterConfig::default();
    let (left, ..) = tuned_cluster::<H>(binding.clone(), roles, None, config, tuning, None, None);
    let left = &Client::new(left);
    fails_at_once(&binding, left, 71).await;
    fails_at_once(&binding, left, 71).await;
}

/// A call and a one-way message from a peer for a grain of an interface
/// this silo serves, but that no silo may host, are declined at once, and
/// not as by a fenced silo, which would have the peer send them again.
pub async fn frames_from_peers_to_grains_nothing_hosts_are_declined_at_once<H: Harness>(
    binding: H::Binding,
) {
    let (left, _to_right) = lone::<H>(binding.clone());
    let left = &Client::new(left);
    let peek = Fingerprint::message::<Peek>();
    for kind in [Kind::Call(5), Kind::Send] {
        let frame = raw::<MeterApi>(BUS + 1, peek, kind, Vec::new());
        let (received, waited) = timed(&binding, left.receive_local(RIGHT, frame)).await;
        assert_eq!(received, Err(Declined::Busy), "{kind:?}");
        assert!(
            waited < RESPONSE_TIMEOUT / 2,
            "{kind:?} waited for {waited:?}"
        );
    }
}

/// While the directory does not answer, a sender to a grain its silo does
/// not know the holder of fails at once: no drain is known to be in
/// progress.
pub async fn senders_fail_at_once_while_the_directory_does_not_answer<H: Harness>(
    binding: H::Binding,
) {
    let (left, _right) = cluster::<H>(binding.clone(), Role::Remote, Role::Host, None);
    let left = &Client::new(left);
    advertised(&binding, left).await;
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    fails_at_once(&binding, left, 71).await;
}

/// How long the lease of the silos of
/// [`senders_to_a_crashed_last_host_fail_once_the_directory_forgets_it`]
/// holds.
pub(crate) const CRASH_LEASE: Duration = Duration::from_millis(100);

/// What the suite's directory tells of a counter nothing holds.
pub(crate) async fn hosts<B: Binding>(
    client: &Client<Kit<B>>,
) -> Result<Located<KitPeer>, CallError> {
    let interface = Fingerprint::interface::<CounterApi>();
    directory(client, Locate::new(interface, 1, counter_key(0))).await
}

/// Wait until the directory tells that the silos that hosted counters drain.
pub(crate) async fn told_of_a_drain<B: Binding>(binding: &B, client: &Client<Kit<B>>) {
    let told = eventually(binding, || async {
        hosts(client).await == Ok(Located::Draining)
    })
    .await;
    assert!(told, "the directory never told of the drain");
}

/// Once the directory forgot the only host of a grain, cut off from it for
/// a whole lease, senders to that grain fail at once, whether the silo was
/// `draining` as it was cut off or not. The directory tells of a drain
/// before that only when it was.
pub(crate) async fn forgotten<H: Harness>(binding: H::Binding, draining: bool) {
    let config = ClusterConfig::builder()
        .lease(CRASH_LEASE)
        .renew_every(CRASH_LEASE / 10)
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let (left, right) = (&Client::new(left), &Client::new(right));
    advertised(&binding, left).await;
    let busy = Busy {
        duration: RESPONSE_TIMEOUT * 2,
    };
    let sent = right
        .post_local(&GrainId::<CounterApi>::new(72), busy)
        .await;
    assert!(sent.is_ok(), "the message was refused");
    let crashing = async {
        if draining {
            told_of_a_drain(&binding, left).await;
        } else {
            assert_eq!(hosts(left).await, Ok(Located::At(RIGHT)));
        }
        assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
        let forgotten = eventually(&binding, || async {
            directory(left, Leases).await == Ok(1)
        })
        .await;
        assert!(forgotten, "the directory never forgot the silo");
        fails_at_once(&binding, left, 73).await;
    };
    if !draining {
        return crashing.await;
    }
    let drain = pin!(running.drain(DrainConfig::default()));
    let Either::Left(((), _)) = select(pin!(crashing), drain).await else {
        unreachable!("the busy grain outlives the scenario");
    };
}

/// Senders to a grain whose only host was cut off from the directory fail
/// at once, as soon as the directory forgot that silo.
pub async fn senders_to_a_crashed_last_host_fail_once_the_directory_forgets_it<H: Harness>(
    binding: H::Binding,
) {
    forgotten::<H>(binding, false).await;
}

/// While the directory still names a silo that no link reaches as the
/// holder of a grain, a caller waits that silo out until its message's
/// deadline, though no silo drains; once the directory forgot it, senders
/// fail well before theirs.
pub async fn callers_wait_out_an_unreachable_holder_the_directory_still_names<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (left, _right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Remote, None, config);
    let left = &Client::new(left);
    let key = 79;
    claim_as(left, GONE, key).await;
    let (added, waited) = timed(&binding, ask::<_, CounterApi, _>(left, key, Add(1))).await;
    assert_eq!(added, Err(CallError::Refused(Refusal::Other)));
    assert!(
        waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
        "the caller gave up after {waited:?}"
    );
    assert_eq!(directory(left, Lapse(GONE)).await, Ok(()));
    fails_at_once(&binding, left, key).await;
}

/// The drain of a silo cut off from the directory is over once the
/// directory forgot the silo: senders to grains it was the only host of
/// fail at once from then on.
pub async fn senders_to_a_last_host_that_crashed_while_draining_fail_once_it_is_forgotten<
    H: Harness,
>(
    binding: H::Binding,
) {
    forgotten::<H>(binding, true).await;
}

/// A sender on another silo to a grain it never reached, whose only host is
/// draining, waits for a host until its message's deadline.
pub async fn new_callers_of_a_draining_last_host_fail_only_at_the_deadline<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let (left, right) = (&Client::new(left), &Client::new(right));
    advertised(&binding, left).await;
    let busy = Busy {
        duration: RESPONSE_TIMEOUT * 2,
    };
    let sent = right
        .post_local(&GrainId::<CounterApi>::new(74), busy)
        .await;
    assert!(sent.is_ok(), "the message was refused");
    let grain = GrainId::<CounterApi>::new(76);
    let (((added, called), (posted, sent)), ()) = join(
        async {
            told_of_a_drain(&binding, left).await;
            join(
                timed(&binding, ask::<_, CounterApi, _>(left, 75, Add(1))),
                timed(&binding, left.post_local(&grain, Add(1))),
            )
            .await
        },
        drain_fully(&running),
    )
    .await;
    assert_eq!(added, Err(CallError::Refused(Refusal::Other)));
    assert_eq!(
        posted.map_err(teatro::Undelivered::into_message),
        Err(Add(1))
    );
    for waited in [called, sent] {
        assert!(
            waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
            "a sender gave up after {waited:?}"
        );
    }
}

/// [`LEFT`], hosting no counter, and [`RIGHT`], their only host, whose
/// drain lasts until the scenario lets the save of counter [`HELD`] go.
pub(crate) struct LastHost<B: Binding> {
    pair: Pair<B>,
    gated: Gated<B>,
    config: ClusterConfig,
    wires: Wires<B>,
    /// What [`LEFT`] sends to [`THIRD`].
    third: KitInbox<B>,
}

pub(crate) fn last_host<H: Harness>(binding: H::Binding) -> LastHost<H::Binding> {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (gate, (entering, release)) = save_gate::<H::Binding>();
    let (to_third, third) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (pair, wires) = wired_cluster::<H>(
        binding,
        (Role::Remote, Role::Host),
        None,
        config.clone(),
        Tuning::LOOSE,
        (Some(gate), (None, None), None, None, None),
        (Some(to_third), None, |_| {}),
    );
    LastHost {
        pair,
        gated: (entering, release),
        config,
        wires,
        third,
    }
}

/// Wait until a sender to each counter in `keys` found no host for it, from
/// now on.
pub(crate) async fn sought_again<B: Binding>(binding: &B, client: &Client<Kit<B>>, keys: [u32; 2]) {
    let asked = async |key| directory(client, Sought(counter_key(key))).await.ok();
    let mut before = Vec::new();
    for key in keys {
        before.push((key, asked(key).await));
    }
    for (key, before) in before {
        assert!(
            eventually(binding, || async { asked(key).await > before }).await,
            "no sender to {key} looked for a host"
        );
    }
}

/// What `sending` answers, started once the directory tells that [`RIGHT`]
/// drains. That silo leaves only once the senders to the counters `keys`
/// found no host, and `then` runs once they looked again after it left.
pub(crate) async fn outlive_a_drain<B: Binding + SpawnLocal, F: Future>(
    binding: &B,
    (left, right, running): Pair<B>,
    (mut entering, release): Gated<B>,
    keys: [u32; 2],
    sending: F,
    then: impl AsyncFnOnce(),
) -> F::Output {
    let (left, right) = (&Client::new(left), &Client::new(right));
    advertised(binding, left).await;
    let held = GrainId::<CounterApi>::new(HELD);
    assert!(right.post_local(&held, Add(1)).await.is_ok());
    assert_eq!(B::Channels::recv(&mut entering).await, Some(HELD));
    let (leave, mut left_it) = B::Channels::channel(Capacity::ONE);
    let draining = async {
        drain_fully(&running).await;
        let _scenario_gone = B::Channels::try_send(&leave, ());
    };
    let waiting = async {
        told_of_a_drain(binding, left).await;
        let watching = async {
            sought_again(binding, left, keys).await;
            drop(release);
            assert_eq!(B::Channels::recv(&mut left_it).await, Some(()));
            assert_eq!(hosts(left).await, Ok(Located::Nowhere));
            sought_again(binding, left, keys).await;
            then().await;
        };
        join(sending, watching).await.0
    };
    join(draining, waiting).await.1
}

/// Senders told to wait while the only host of their grain drained keep
/// waiting for a host once that silo left the directory, and fail only at
/// their message's deadline.
pub async fn senders_waiting_out_a_drain_fail_only_at_the_deadline<H: Harness>(
    binding: H::Binding,
) {
    let LastHost { pair, gated, .. } = last_host::<H>(binding.clone());
    let left = &Client::new(pair.0);
    let (called, told) = (77, 78);
    let grain = GrainId::<CounterApi>::new(told);
    let sending = join(
        timed(&binding, ask::<_, CounterApi, _>(left, called, Add(1))),
        timed(&binding, left.post_local(&grain, Add(1))),
    );
    let ((added, asking), (posted, telling)) =
        outlive_a_drain(&binding, pair, gated, [called, told], sending, async || {}).await;
    assert_eq!(added, Err(CallError::Refused(Refusal::Other)));
    assert_eq!(
        posted.map_err(teatro::Undelivered::into_message),
        Err(Add(1))
    );
    for waited in [asking, telling] {
        assert!(
            waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
            "a sender gave up after {waited:?}"
        );
    }
}

/// Messages told to wait while the only host of their grain drained reach,
/// once each, a silo that starts hosting it only after that one left.
pub async fn messages_waiting_out_a_drain_reach_the_next_host_once<H: Harness>(
    binding: H::Binding,
) {
    let LastHost {
        pair,
        gated,
        config,
        wires,
        third,
    } = last_host::<H>(binding.clone());
    let silo = pair.0;
    let left = &Client::new(silo);
    let (called, told) = (80, 81);
    let grain = GrainId::<CounterApi>::new(told);
    let sending = join(
        ask::<_, CounterApi, _>(left, called, Add(1)),
        left.post_local(&grain, Add(1)),
    );
    let starting = async || {
        let joint = Joint {
            wires: &wires,
            seed: H::seed(),
            config,
            tuning: Tuning::LOOSE,
            hold: None,
            source: None,
        };
        let gates = (None, None, None, None, None);
        let (next, boot) = Kit::member(
            binding.clone(),
            THIRD,
            Role::Host,
            None,
            Some(silo),
            &joint,
            gates,
        );
        assert!(
            boot.start(next).is_ok(),
            "the binding refused a suite grain"
        );
        Kit::read(next, third, None);
    };
    let (added, posted) =
        outlive_a_drain(&binding, pair, gated, [called, told], sending, starting).await;
    assert_eq!(added, Ok(1));
    assert!(posted.is_ok(), "the message was handed back");
    assert!(eventually(&binding, || async { count(left, told).await == Ok(1) }).await);
    assert_eq!(count(left, called).await, Ok(1));
}

/// What the directory tells of a grain once its only host left it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Left {
    /// No silo hosts it, and none drains.
    Nobody,
    /// No silo hosts it, but another one that may have hosted it drains.
    Drainer,
    /// Nothing: it does not answer.
    Silence,
}

/// How long a call waits that [`LEFT`] sends in role `role` to [`RIGHT`],
/// the only host of its grain, which declines its frame as `why` as it
/// leaves the directory, that telling `then` of the grain. In the role of a
/// host, the grain is one [`LEFT`] serves but may not host itself. Also why
/// the call failed.
pub(crate) async fn declined_by_a_host_that_left<H: Harness>(
    binding: H::Binding,
    role: Role,
    why: Declined,
    then: Left,
) -> (CallError, Duration) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build();
    let (silo, mut to_right, _to_third) = watched_as::<H>(
        binding.clone(),
        role,
        config,
        Tuning::LOOSE,
        (None, None, None, None, None),
    );
    let left = &Client::new(silo);
    let (interface, key) = match role {
        Role::Host => (Fingerprint::interface::<MeterApi>(), BUS + 1),
        Role::Remote => (Fingerprint::interface::<CounterApi>(), 82),
    };
    let claim = Claim::new(interface, counter_key(key), ClaimNumber(1));
    let claimed = left
        .request_local(&GrainId::<KitClaimsApi>::new(RIGHT), claim)
        .await
        .ok();
    assert_eq!(reply(claimed).await, Ok(Ok(())));
    let declining = async {
        let Some((_, receipt)) = <H::Binding as Binding>::Channels::recv(&mut to_right).await
        else {
            unreachable!("the silo outlives the scenario");
        };
        assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
        match then {
            Left::Nobody => {}
            Left::Drainer => {
                let advert = Advertise {
                    interface,
                    version: 1,
                    eligible: Eligible::AnyKey,
                    hosting: Hosting::Draining,
                    sharing: Sharing::One,
                };
                assert_eq!(directory_as(left, GONE, advert).await, Ok(()));
            }
            Left::Silence => assert_eq!(directory(left, Outage(true)).await, Ok(())),
        }
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Err(why));
    };
    let asking = async {
        match role {
            Role::Host => ask::<_, MeterApi, _>(left, key, Measure).await,
            Role::Remote => ask::<_, CounterApi, _>(left, key, Add(1)).await,
        }
    };
    let ((asked, waited), ()) = join(timed(&binding, asking), declining).await;
    let Err(error) = asked else {
        unreachable!("the call was answered: {asked:?}");
    };
    (error, waited)
}

/// Check that a call [`declined_by_a_host_that_left`] waited until its
/// deadline: whether it is refused by then or its caller stops waiting
/// first, nobody says.
pub(crate) async fn declined_calls_wait<H: Harness>(
    binding: H::Binding,
    role: Role,
    why: Declined,
    then: Left,
) {
    let (_, waited) = declined_by_a_host_that_left::<H>(binding, role, why, then).await;
    assert!(
        waited >= RESPONSE_TIMEOUT.saturating_sub(Duration::from_millis(50)),
        "the caller gave up after {waited:?}"
    );
}

/// Check that a call [`declined_by_a_host_that_left`], a fenced one, was
/// refused well before its deadline.
pub(crate) async fn declined_calls_fail<H: Harness>(binding: H::Binding, role: Role, then: Left) {
    let (error, waited) = declined_by_a_host_that_left::<H>(binding, role, FENCED_PEER, then).await;
    assert_eq!(error, CallError::Refused(Refusal::Other));
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "the caller waited {waited:?}"
    );
}

/// How a draining silo that knows no other host declines a frame.
pub(crate) const DRAINING_PEER: Declined = Declined::Fenced(Duration::ZERO);

/// How a fenced silo declines a frame.
pub(crate) const FENCED_PEER: Declined = Declined::Fenced(Duration::from_millis(1));

/// A call whose frame a draining silo declined, as it knew no other host,
/// waits for one until its deadline, even when that silo left before the
/// frame is sent again.
pub async fn calls_a_draining_silo_declined_wait_until_their_deadline<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_wait::<H>(binding, Role::Host, DRAINING_PEER, Left::Nobody).await;
}

/// The same holds on a silo that only calls the grain's interface.
pub async fn calls_a_draining_silo_declined_wait_on_silos_hosting_nothing<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_wait::<H>(binding, Role::Remote, DRAINING_PEER, Left::Nobody).await;
}

/// Whoever waits, on a silo that drained, for a silo that hosts the grain of
/// its message hears that there is none as the tasks of its own silo end,
/// rather than asking what is gone until its deadline.
pub async fn senders_waiting_out_a_drain_hear_as_their_silo_ends<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .fenced_retry(RESPONSE_TIMEOUT / 10)
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    advertised(&binding, &Client::new(left)).await;
    drain_fully(&running).await;
    let started = binding.now();
    let counter = GrainId::<CounterApi>::new(6);
    let client = Client::new(right);
    let sending = client.post_local(&counter, Add(1));
    let ending = async {
        binding.sleep(RESPONSE_TIMEOUT / 8).await;
        right.binding.end().await;
    };
    let (sent, ()) = join(sending, ending).await;
    assert!(sent.is_err(), "a silo that ended took a message");
    let took = binding.now().saturating_sub(started);
    assert!(took >= RESPONSE_TIMEOUT / 8, "the sender did not wait");
    assert!(
        took < RESPONSE_TIMEOUT / 2,
        "the sender waited for {took:?}"
    );
}

/// On a silo that only calls the grain's interface, a call whose frame a
/// fenced silo declined waits until its deadline when the directory names
/// a silo that drains once the frame is sent again.
pub async fn calls_a_fenced_silo_declined_wait_for_a_drain_on_silos_hosting_nothing<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_wait::<H>(binding, Role::Remote, FENCED_PEER, Left::Drainer).await;
}

/// A call whose frame a fenced silo declined fails well before its
/// deadline once the directory names no host for its grain: no drain is
/// known to be in progress.
pub async fn calls_a_fenced_silo_declined_fail_once_it_left<H: Harness>(binding: H::Binding) {
    declined_calls_fail::<H>(binding, Role::Host, Left::Nobody).await;
}

/// The same holds on a silo that only calls the grain's interface.
pub async fn calls_a_fenced_silo_declined_fail_on_silos_hosting_nothing<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_fail::<H>(binding, Role::Remote, Left::Nobody).await;
}

/// On a silo that only calls the grain's interface, a call whose frame a
/// fenced silo declined fails well before its deadline while the directory
/// does not answer.
pub async fn calls_a_fenced_silo_declined_fail_without_a_directory<H: Harness>(
    binding: H::Binding,
) {
    declined_calls_fail::<H>(binding, Role::Remote, Left::Silence).await;
}
