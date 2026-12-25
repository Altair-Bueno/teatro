//! Scenarios for the leases of silos and what a silo does without its own.

use alloc::string::String;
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
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Running;
use teatro_silo::Silo;

use crate::Activations;
use crate::Add;
use crate::Asked;
use crate::Busy;
use crate::CounterApi;
use crate::FENCE_MARGIN;
use crate::GONE;
use crate::Gated;
use crate::Get;
use crate::HELD;
use crate::Hang;
use crate::HangFrom;
use crate::Harness;
use crate::Holder;
use crate::Join;
use crate::Kit;
use crate::LEFT;
use crate::Lapse;
use crate::LapseThenHang;
use crate::LapseUnheard;
use crate::Leases;
use crate::NEAR;
use crate::Note;
use crate::Outage;
use crate::Pair;
use crate::RESPONSE_TIMEOUT;
use crate::RETIRING;
use crate::RIGHT;
use crate::Renewals;
use crate::Repeated;
use crate::Role;
use crate::SaveGate;
use crate::Tuning;
use crate::Unanswered;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::counter_key;
use crate::directory;
use crate::directory_as;
use crate::drain_fully;
use crate::draining_cluster;
use crate::eventually;
use crate::fenced_config;
use crate::gated_cluster_with;
use crate::hosted;
use crate::hosts;
use crate::let_go;
use crate::reply;
use crate::settles_at;
use crate::told_of_a_drain;
use crate::tuned_cluster;

/// The directory places no more grains on a drained silo, nor tells of its
/// drain any longer.
pub async fn drained_silos_are_named_no_more<H: Harness>(binding: H::Binding) {
    let (left, _right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Remote,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let left = Client::new(left);
    advertised(&binding, left).await;
    drain_fully(&running).await;
    assert_eq!(hosts(left).await, Ok(Located::Nowhere));
}

/// A silo that starts to drain while the directory does not answer says so
/// once it answers again, while its grains still retire: the directory stops
/// naming it for grains well before the drain ends, and tells of the drain.
pub async fn drains_begun_during_a_directory_outage_show_once_it_answers<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(OUTAGE_LEASE)
        .renew_every(OUTAGE_LEASE / 10)
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 59;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    let busy = Busy {
        duration: OUTAGE_LEASE,
    };
    let grain = GrainId::<CounterApi>::new(key);
    assert!(right.post_local(&grain, busy).await.is_ok());
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    let showing = async {
        binding.sleep(RETIRING).await;
        assert_eq!(hosts(left).await, Err(CallError::NoReply));
        assert_eq!(directory(left, Outage(false)).await, Ok(()));
        told_of_a_drain(&binding, left).await;
    };
    join(showing, drain_fully(&running)).await;
}

/// How long the lease of the silos of
/// [`drains_during_a_directory_outage_leave_once_it_answers`]
/// holds.
pub(crate) const OUTAGE_LEASE: Duration = Duration::from_millis(1000);

/// A drain whose window passed before it began, on a silo that runs no
/// activation, still waits for the directory to answer that the silo left,
/// when it answers: once the drain returned, the directory holds no lease of
/// the silo, so stopping the executor then leaves nothing behind.
pub async fn drains_past_their_window_still_leave_the_directory<H: Harness>(binding: H::Binding) {
    let (left, _right, running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        ClusterConfig::default(),
    );
    let left = Client::new(left);
    advertised(&binding, left).await;
    assert_eq!(directory(left, Leases).await, Ok(2));
    let _cut_short_or_not = running
        .drain(DrainConfig::builder().window(Some(Duration::ZERO)).build())
        .await;
    assert_eq!(
        directory(left, Leases).await,
        Ok(1),
        "the drain returned before its silo left the directory"
    );
}

/// A drain of a silo that runs no turn returns at its window while the
/// directory does not answer, not once the drained silo gave up ending its
/// lease; and once the directory answers again, the drained silo leaves
/// it well before that lease runs out. That frees the claim of a grain that
/// retired meanwhile, whose release the directory never took.
pub async fn drains_during_a_directory_outage_leave_once_it_answers<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(OUTAGE_LEASE)
        .renew_every(OUTAGE_LEASE / 10)
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let key = 59;
    let window = RETIRING * 2;
    assert_eq!(ask::<_, CounterApi, _>(right, key, Add(4)).await, Ok(4));
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    let started = binding.now();
    let _cut_short_or_not = running
        .drain(DrainConfig::builder().window(Some(window)).build())
        .await;
    let took = binding.now().saturating_sub(started);
    assert_eq!(directory(left, Outage(false)).await, Ok(()));
    assert!(
        took < window + OUTAGE_LEASE / 2,
        "the drain took {took:?}, past its window"
    );
    let interface = Fingerprint::interface::<CounterApi>();
    let left_it = eventually(&binding, || async {
        directory(left, Leases).await == Ok(1)
            && directory(left, Locate::new(interface, 1, counter_key(key))).await
                == Ok(Located::At(LEFT))
    })
    .await;
    assert!(
        left_it,
        "the drained silo was still in the directory: {:?} leases, {:?} named",
        directory(left, Leases).await,
        directory(left, Locate::new(interface, 1, counter_key(key))).await,
    );
    assert!(settles_at(&binding, left, key, 4).await);
}

/// A silo that could not renew its lease for a whole lease retires its
/// activations, and claims their grains again once the directory is back.
pub async fn silos_that_lose_their_lease_fence_their_grains<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_millis(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Outage(true)).await, Ok(()));
    binding.sleep(Duration::from_millis(250)).await;
    assert_eq!(directory(left, Outage(false)).await, Ok(()));
    binding.sleep(Duration::from_millis(100)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Activations).await, Ok(2));
    assert_eq!(count(right, 12).await, Ok(1));
}

/// A silo whose renewal hangs fences its grains once its lease ends, not
/// once the renewal gives up: another silo may claim them by then.
pub async fn silos_whose_renewals_hang_fence_in_time<H: Harness>(binding: H::Binding) {
    let lease = Duration::from_millis(100);
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    binding.sleep(lease * 2).await;
    assert!(lease * 3 < RESPONSE_TIMEOUT);
    assert_eq!(
        ask::<_, CounterApi, _>(right, 12, Add(1)).await,
        Err(CallError::Refused(Refusal::Other))
    );
}

/// The suite's two hosts, advertised, joined with `lease` and
/// `renew_every`, their counters' store holding at a [`SaveGate`].
pub(crate) async fn leased_cluster<H: Harness>(
    binding: &H::Binding,
    lease: Duration,
    renew_every: Duration,
) -> (Pair<H::Binding>, Gated<H::Binding>) {
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(renew_every)
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let ((left, right, running), gated) = gated_cluster_with::<H>(binding.clone(), config);
    advertised(binding, Client::new(left)).await;
    ((left, right, running), gated)
}

/// Have counter [`HELD`] of `client` run a write turn, and wait until the
/// store, which tells `entering`, holds its save. It never does when the
/// silo is fenced.
pub(crate) async fn held_turn<B: Binding>(
    binding: &B,
    client: Client<Kit<B>>,
    entering: &mut <B::Channels as Channels>::Receiver<u32>,
) -> Option<teatro_silo::Awaiting<Kit<B>, u32>> {
    let held = client
        .request_local(&GrainId::<CounterApi>::new(HELD), Add(1))
        .await
        .ok();
    let entered = pin!(B::Channels::recv(entering));
    let patience = pin!(binding.sleep(RESPONSE_TIMEOUT));
    let Either::Left((Some(HELD), _)) = select(entered, patience).await else {
        unreachable!("the store never held a save");
    };
    held
}

/// Run a drain that `during` does not see end.
pub(crate) async fn while_draining<S: Silo>(
    running: &Running<S>,
    during: impl Future<Output = ()>,
) {
    let drain = pin!(running.drain(DrainConfig::default()));
    let Either::Left(((), _)) = select(pin!(during), drain).await else {
        unreachable!("the drain outlives the scenario");
    };
}

/// A silo whose directory stops answering as its drain starts is fenced
/// once its lease ends, not once the directory left every advertisement of
/// the drain unanswered: a write turn still running as another silo claims
/// its grain gets no reply.
pub async fn draining_silos_whose_directory_hangs_fence_in_time<H: Harness>(binding: H::Binding) {
    let renew_every = RESPONSE_TIMEOUT / 10;
    let ((left, right, running), (mut entering, release)) =
        leased_cluster::<H>(&binding, renew_every * 4, renew_every).await;
    let (left, right) = (Client::new(left), Client::new(right));
    assert_eq!(count(right, NEAR).await, Ok(0));
    let held = held_turn(&binding, right, &mut entering).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::CountersDraining)).await,
        Ok(())
    );
    assert_eq!(
        ask::<_, CounterApi, _>(right, NEAR, Activations).await,
        Ok(1),
        "the silo was fenced before its drain began"
    );
    while_draining(&running, async {
        let_go(&binding, left, HELD).await;
        drop(release);
        assert_eq!(reply(held).await, Err(CallError::NoReply));
    })
    .await;
}

/// A drain whose window passes while its directory hangs waits for one more
/// request at most, the one that ends the lease: not until each of the
/// silo's advertisements went unanswered.
pub async fn drains_past_their_window_stop_asking_a_directory_that_hangs<H: Harness>(
    binding: H::Binding,
) {
    let ((left, right, running), (mut entering, _release)) =
        leased_cluster::<H>(&binding, Duration::from_secs(60), Duration::from_secs(20)).await;
    let left = Client::new(left);
    let _held = held_turn(&binding, Client::new(right), &mut entering).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::CountersDraining)).await,
        Ok(())
    );
    let window = RESPONSE_TIMEOUT / 10;
    let config = DrainConfig::builder().window(Some(window)).build();
    let started = binding.now();
    let drained = running.drain(config).await;
    let took = binding.now().saturating_sub(started);
    assert!(drained.cut_short, "the drain ended {drained:?}");
    assert!(
        took < window + RESPONSE_TIMEOUT * 2,
        "the drain waited {took:?} for the directory"
    );
}

/// A draining silo whose directory answers its renewals, but not all that it
/// advertises of its drain, keeps its lease and is not fenced: a turn its grain
/// runs is answered after more renewals, `renew_every` apart, than its claims
/// would have lasted without one.
pub async fn draining_silos_renew_their_lease_while_the_word_of_it_hangs<H: Harness>(
    binding: H::Binding,
) {
    let renew_every = RESPONSE_TIMEOUT / 50;
    let ((left, right, running), (mut entering, release)) =
        leased_cluster::<H>(&binding, renew_every * 10, renew_every).await;
    let left = Client::new(left);
    let held = held_turn(&binding, Client::new(right), &mut entering).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::Draining)).await,
        Ok(())
    );
    while_draining(&running, async {
        let telling = eventually(&binding, || async {
            matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > 0)
        })
        .await;
        assert!(telling, "the silo never told of its drain");
        let before = directory(left, Renewals(RIGHT)).await.unwrap_or_default();
        let kept = eventually(&binding, || async {
            matches!(directory(left, Renewals(RIGHT)).await, Ok(now) if now >= before + 13)
        })
        .await;
        assert!(kept, "the silo stopped renewing its lease");
        drop(release);
        assert_eq!(reply(held).await, Ok(1));
    })
    .await;
}

/// A silo whose directory answers its renewals, but not its advertisements,
/// asks for them side by side and goes on renewing: it is not fenced, and a
/// turn its grain runs is answered after more renewals, `renew_every`
/// apart, than its claims would have lasted without one. Nor does it ask
/// again for an advertisement the directory has yet to answer. It may drain
/// meanwhile.
pub(crate) async fn renewing_while_advertisements_hang<H: Harness>(
    binding: H::Binding,
    drains: bool,
) {
    let renew_every = RESPONSE_TIMEOUT / 50;
    let ((left, right, running), (mut entering, release)) =
        leased_cluster::<H>(&binding, renew_every * 10, renew_every).await;
    let left = Client::new(left);
    let held = held_turn(&binding, Client::new(right), &mut entering).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::Advert)).await,
        Ok(())
    );
    let renewed = async |times: usize| {
        let before = directory(left, Renewals(RIGHT)).await.unwrap_or_default();
        let renewed = eventually(&binding, || async {
            matches!(directory(left, Renewals(RIGHT)).await, Ok(now) if now >= before + times)
        })
        .await;
        assert!(renewed, "the silo stopped renewing its lease");
    };
    let hanging = eventually(&binding, || async {
        matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > 0)
    })
    .await;
    assert!(hanging, "the silo never advertised");
    let during = async {
        renewed(2).await;
        let hanging = directory(left, Unanswered(RIGHT)).await;
        assert!(
            matches!(hanging, Ok(hanging) if hanging >= 3),
            "one advertisement held up the others: {hanging:?}"
        );
        renewed(11).await;
        assert_eq!(directory(left, Repeated(RIGHT)).await, Ok(0));
        drop(release);
        assert_eq!(reply(held).await, Ok(1));
    };
    if drains {
        while_draining(&running, during).await;
    } else {
        during.await;
    }
}

/// A silo goes on renewing its lease while its advertisements hang.
pub async fn silos_renew_their_lease_while_advertisements_hang<H: Harness>(binding: H::Binding) {
    renewing_while_advertisements_hang::<H>(binding, false).await;
}

/// A silo that starts draining while its advertisements hang goes on
/// renewing its lease as it waits for them.
pub async fn draining_silos_renew_their_lease_while_advertisements_hang<H: Harness>(
    binding: H::Binding,
) {
    renewing_while_advertisements_hang::<H>(binding, true).await;
}

/// A silo whose lease lapsed advertises again as soon as a renewal told it
/// so, even while other advertisements hang: the directory names it again
/// before it is asked for another renewal. Nor do those that hung wait for
/// one: the silo asks for them again as soon as it gave them up, and not
/// before.
pub async fn silos_whose_lease_lapsed_are_found_again_at_once<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(RESPONSE_TIMEOUT * 3 / 4)
        .build();
    let (left, _right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Remote, Role::Host, None, config);
    let left = Client::new(left);
    advertised(&binding, left).await;
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::Advert)).await,
        Ok(())
    );
    let hanging = eventually(&binding, || async {
        matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > 0)
    })
    .await;
    assert!(hanging, "the silo never advertised");
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    // The only advertisement that does not hang.
    let counters = Fingerprint::interface::<CounterApi>();
    let found = eventually(&binding, || hosted(left, counters, 0)).await;
    assert!(found, "no silo advertised counters again");
    assert_eq!(directory(left, Renewals(RIGHT)).await, Ok(1));
    let before = directory(left, Unanswered(RIGHT)).await.unwrap_or_default();
    let again = eventually(&binding, || async {
        matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > before)
    })
    .await;
    assert!(again, "the silo never asked again for what hung");
    assert_eq!(
        directory(left, Renewals(RIGHT)).await,
        Ok(1),
        "what hung waited for another renewal"
    );
    assert_eq!(directory(left, Repeated(RIGHT)).await, Ok(0));
}

/// A drain waits until the silo tried once to tell the directory of it, and
/// not for another try when that goes unanswered. The suite's directory then
/// answers nothing that writes either, so the drain waits a response timeout
/// each, one after the other: for its word, for the pinned directory to finish
/// anything, and for the answer to its leaving.
pub async fn drains_return_while_the_word_of_them_hangs<H: Harness>(binding: H::Binding) {
    let renew_every = RESPONSE_TIMEOUT / 50;
    let ((left, _right, running), _gated) =
        leased_cluster::<H>(&binding, renew_every * 10, renew_every).await;
    let left = Client::new(left);
    assert_eq!(
        directory(left, HangFrom(RIGHT, Asked::Draining)).await,
        Ok(())
    );
    let started = binding.now();
    let drain = pin!(running.drain(DrainConfig::default()));
    let limit = pin!(binding.sleep(RESPONSE_TIMEOUT * 5));
    assert!(
        matches!(select(drain, limit).await, Either::Left(_)),
        "the drain waited for every answer"
    );
    let took = binding.now().saturating_sub(started);
    assert!(
        took >= RESPONSE_TIMEOUT * 3,
        "the drain took {took:?}, and did not wait for its word"
    );
    assert!(matches!(directory(left, Unanswered(RIGHT)).await, Ok(hung) if hung > 0));
}

/// A silo that renews its lease only as it ends is fenced each time, and
/// serves again each time the directory confirms the renewal.
pub async fn silos_renewing_as_their_lease_ends_serve_again<H: Harness>(binding: H::Binding) {
    let lease = RESPONSE_TIMEOUT / 10;
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(lease)
        .fence_margin(FENCE_MARGIN)
        .fenced_retry(FENCE_MARGIN)
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let renewed = eventually(&binding, || async {
        matches!(directory(left, Renewals(RIGHT)).await, Ok(renewals) if renewals >= 3)
    })
    .await;
    assert!(renewed, "the silo stopped renewing its lease");
    let served = eventually(&binding, || async { count(right, 12).await == Ok(0) }).await;
    assert!(served, "the renewed silo stayed fenced");
}

/// A silo told that its lease lapsed fences its grains on that renewal,
/// without waiting out the lease, and keeps serving under the new one.
pub async fn silos_whose_lease_lapsed_fence_at_once<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Lapse(LEFT)).await, Ok(()));
    assert_eq!(directory(right, Lapse(RIGHT)).await, Ok(()));
    binding.sleep(Duration::from_millis(250)).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Activations).await, Ok(2));
    assert_eq!(count(right, 12).await, Ok(1));
}

/// A silo told that its lease lapsed is fenced before it advertises again,
/// even when the directory then leaves the advertisements unanswered: a turn
/// still running once another silo took its grain gets no reply.
pub async fn silos_whose_lease_lapsed_fence_before_they_advertise<H: Harness>(binding: H::Binding) {
    let ((left, right, _running), (mut entering, release)) =
        leased_cluster::<H>(&binding, Duration::from_secs(60), RESPONSE_TIMEOUT / 25).await;
    let left = Client::new(left);
    let held = held_turn(&binding, Client::new(right), &mut entering).await;
    assert_eq!(directory(left, LapseThenHang(RIGHT)).await, Ok(()));
    let advertising = eventually(&binding, || async {
        matches!(directory(left, Unanswered(RIGHT)).await, Ok(hanging) if hanging > 0)
    })
    .await;
    assert!(advertising, "the silo never advertised again");
    let_go(&binding, left, HELD).await;
    drop(release);
    assert_eq!(reply(held).await, Err(CallError::NoReply));
}

/// A silo whose directory granted it another lease, but whose answer saying
/// so was lost, learns of the lapse with the next answer: it fences its
/// grains, and a silo that took one over is the only one to run it.
pub async fn silos_that_miss_the_answer_about_a_lapse_fence_with_the_next<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, LapseUnheard(RIGHT)).await, Ok(()));
    assert_eq!(ask::<_, CounterApi, _>(left, 12, Add(1)).await, Ok(2));
    // The answer to the first renewal is lost, and the third is asked only
    // once the silo heard the second.
    let answered = eventually(&binding, || async {
        matches!(directory(left, Renewals(RIGHT)).await, Ok(renewals) if renewals >= 3)
    })
    .await;
    assert!(answered, "the silo stopped renewing its lease");
    assert_eq!(count(right, 12).await, Ok(2), "two silos run the counter");
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(3));
    assert_eq!(count(left, 12).await, Ok(3));
    assert_eq!(ask::<_, CounterApi, _>(left, 12, Activations).await, Ok(2));
}

/// Have the suite's directory know [`RIGHT`] by a name, and then a later run
/// that starts under the same name, [`GONE`], which nobody runs.
pub(crate) async fn supersede<B: Binding>(client: Client<Kit<B>>, config: &ClusterConfig) {
    let join = Join {
        name: Some(String::from("host")),
        lease: config.lease,
        renew_every: config.renew_every,
    };
    for run in [RIGHT, GONE] {
        assert_eq!(directory_as(client, run, join.clone()).await, Ok(()));
    }
}

/// Wait until the silo of `client`, where counter `key` ran, serves it no
/// more, being fenced. A call the fence catches in the mailbox may fail in
/// another way than those after it.
pub(crate) async fn fenced<B: Binding>(binding: &B, client: Client<Kit<B>>, key: u32) {
    let refused = eventually(binding, || async move { count(client, key).await.is_err() }).await;
    assert!(refused, "the superseded silo went on serving");
}

/// A silo superseded by a later run of its name fences with its next
/// renewal, long before its lease would have run out, and runs nothing for as
/// long as the later run lives. Once that left, it hosts grains again.
pub async fn superseded_silos_stay_fenced_until_the_later_run_left<H: Harness>(
    binding: H::Binding,
) {
    let config = fenced_config(FENCE_MARGIN);
    let (left, right, _running) = draining_cluster::<H>(
        binding.clone(),
        Role::Host,
        Role::Host,
        None,
        config.clone(),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    supersede(left, &config).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 12, Add(1)).await, Ok(2));
    fenced(&binding, right, 12).await;
    for key in [12, 22] {
        assert_eq!(
            ask::<_, CounterApi, _>(right, key, Add(1)).await,
            Err(CallError::Refused(Refusal::Other))
        );
    }
    assert_eq!(count(left, 12).await, Ok(2));

    assert_eq!(directory_as(left, GONE, Leave).await, Ok(()));
    let hosts = eventually(&binding, || async {
        ask::<_, CounterApi, _>(right, 23, Get).await == Ok(0)
    })
    .await;
    assert!(hosts, "the silo stayed fenced after the later run left");
    let holder = Holder {
        interface: Fingerprint::interface::<CounterApi>(),
        key: counter_key(23),
    };
    assert_eq!(directory(left, holder).await, Ok(Some(RIGHT)));
    assert_eq!(count(right, 12).await, Ok(2));
    assert_eq!(count(right, 22).await, Ok(0));
}

/// The claims of a superseded silo count as lapsed from the renewal that
/// said so: a turn still running then gets no reply. Its drain ends, and
/// leaves the later run in the directory.
pub async fn drains_of_superseded_silos_end<H: Harness>(binding: H::Binding) {
    let config = fenced_config(FENCE_MARGIN);
    let ((left, right, running), (mut entering, release)) =
        gated_cluster_with::<H>(binding.clone(), config.clone());
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(count(right, 12).await, Ok(0));
    let held = held_turn(&binding, right, &mut entering).await;
    supersede(left, &config).await;
    fenced(&binding, right, 12).await;
    drop(release);
    assert_eq!(reply(held).await, Err(CallError::NoReply));
    // The silo gives up a message as it is superseded, which a drain that
    // begins at the same instant of a paused clock counts. The clock moves
    // only once the silo is idle, so this puts the loss before the drain.
    binding.sleep(FENCE_MARGIN).await;
    let drain = pin!(running.drain(DrainConfig::default()));
    let limit = pin!(binding.sleep(RESPONSE_TIMEOUT * 5));
    let Either::Left((drained, _)) = select(drain, limit).await else {
        unreachable!("the drain of a superseded silo ends");
    };
    assert!(!drained.cut_short, "the drain ended {drained:?}");
    assert_eq!(directory(left, Leases).await, Ok(2));
}

/// A fenced silo serves nothing more from the activations it retired: not
/// a request reaching one still finishing its turn, nor one coming while
/// it winds down, which would otherwise start an activation following it
/// without the directory giving the grain to the silo again.
pub async fn fenced_silos_serve_nothing_more<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let (left, right, running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 12, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    let busy = Duration::from_millis(200);
    let (_finished, asked) = join(
        ask::<_, CounterApi, _>(right, 12, Busy { duration: busy }),
        async {
            binding.sleep(busy / 4).await;
            running.fencer().fence();
            binding.sleep(busy / 4).await;
            let during = ask::<_, CounterApi, _>(right, 12, Get).await;
            binding.sleep(busy).await;
            (during, ask::<_, CounterApi, _>(right, 12, Get).await)
        },
    )
    .await;
    let refused = Err(CallError::Refused(Refusal::Other));
    assert_eq!(asked, (refused, refused));
}

/// A fenced silo starts no activation following one that closed its
/// mailbox, while that one's retirement has not reached its activator yet,
/// unless the directory gives the silo the grain again.
pub async fn fenced_silos_claim_again_before_following_closed_activations<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::builder()
        .lease(Duration::from_secs(60))
        .renew_every(Duration::from_millis(10))
        .build();
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let (entered, mut entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SaveGate {
        entered,
        release: released,
    };
    let roles = (Role::Host, Role::Host);
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        roles,
        None,
        config,
        tuning,
        Some(gate),
        None,
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    assert_eq!(
        ask::<_, CounterApi, _>(right, HELD, Note { n: 1 }).await,
        Ok(1)
    );
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    binding.sleep(Duration::from_millis(50)).await;
    running.fencer().fence();
    assert_eq!(
        <H::Binding as Binding>::Channels::recv(&mut entering).await,
        Some(HELD),
        "the fenced activation never saved its deferred turn"
    );
    let (asked, ()) = join(ask::<_, CounterApi, _>(right, HELD, Get), async move {
        binding.sleep(RESPONSE_TIMEOUT / 4).await;
        drop(release);
    })
    .await;
    assert_eq!(asked, Err(CallError::Refused(Refusal::Other)));
}
