//! Scenarios for the places of calls awaited on another silo.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::CallError;
use teatro::CallInto;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro::system::Receive;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal;

use crate::Activations;
use crate::Add;
use crate::BUS;
use crate::Busy;
use crate::CounterApi;
use crate::EchoApi;
use crate::FENCE_MARGIN;
use crate::FENCED;
use crate::Feel;
use crate::GONE;
use crate::Get;
use crate::Hang;
use crate::Harness;
use crate::Holding;
use crate::Kit;
use crate::KitDecision;
use crate::KitFrame;
use crate::KitInbox;
use crate::KitPeer;
use crate::LEFT;
use crate::Lanes;
use crate::LastReport;
use crate::NEVER_RECEIVED;
use crate::NO_PLACE;
use crate::Plod;
use crate::REFUSED;
use crate::RESPONSE_TIMEOUT;
use crate::RIGHT;
use crate::Reported;
use crate::Role;
use crate::THIRD;
use crate::TO_GONE;
use crate::TO_LEFT;
use crate::TO_RIGHT;
use crate::Tallied;
use crate::TallyApi;
use crate::Tight;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::came_back;
use crate::claim_as;
use crate::count;
use crate::directory;
use crate::drain_fully;
use crate::draining_cluster;
use crate::eventually;
use crate::kit::wire::KitWire as _;
use crate::laned_cluster;
use crate::linked_cluster;
use crate::once;
use crate::raw;
use crate::release_as;
use crate::reply_to;
use crate::stored;
use crate::tight_cluster;
use crate::tuned_cluster;
use crate::watched;
use crate::watched_in;

/// The suite's two silos, [`RIGHT`] hosting counters whose mailboxes hold
/// `mailbox` requests, and [`LEFT`] reaching them with at most `in_flight`
/// requests on their way at once, and as many offered to a full one.
pub(crate) async fn narrow<H: Harness>(
    binding: H::Binding,
    mailbox: NonZeroUsize,
    in_flight: NonZeroUsize,
) -> (Client<Kit<H::Binding>>, Client<Kit<H::Binding>>) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::Bounded(in_flight))
        .offers(in_flight)
        .build();
    let mailbox = Capacity::Bounded(mailbox);
    let (left, right, _running) = tight_cluster::<H>(
        binding.clone(),
        Role::Remote,
        Role::Host,
        None,
        config,
        mailbox,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    (left.clone(), right.clone())
}

/// One-way messages to a slow grain on another silo make their sender wait
/// for room, as they do on the grain's own silo, rather than being lost:
/// each arrives, none is reported undelivered, and the last sender is let
/// go only once few enough are left.
pub async fn remote_senders_wait_for_slow_grains<H: Harness>(binding: H::Binding) {
    const POSTS: u32 = 12;
    const MAILBOX: usize = 2;
    const IN_FLIGHT: usize = 2;
    let plod = Duration::from_millis(10);
    let (left, ref right) = narrow::<H>(
        binding.clone(),
        NonZeroUsize::new(MAILBOX).unwrap_or(NonZeroUsize::MIN),
        NonZeroUsize::new(IN_FLIGHT).unwrap_or(NonZeroUsize::MIN),
    )
    .await;
    let counter = GrainId::<CounterApi>::new(51);
    let started = binding.now();
    let posts =
        join_all((0..POSTS).map(|_| left.post_local(&counter, Plod { duration: plod }))).await;
    let waited = binding.now().saturating_sub(started);
    assert!(
        posts.iter().all(Result::is_ok),
        "a sender got its message back"
    );
    // Those given back before the queue began, and those offered since.
    let away = IN_FLIGHT * 2;
    let ahead = u32::try_from(away + MAILBOX + 1).unwrap_or(u32::MAX);
    assert!(
        waited >= plod * POSTS.saturating_sub(ahead + 1),
        "the senders waited {waited:?}"
    );
    assert!(
        eventually(&binding, || async { count(right, 51).await == Ok(POSTS) }).await,
        "{:?}",
        count(right, 51).await
    );
    for tally in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(right, tally).await, Ok(0), "tally {tally}");
    }
}

/// One-way messages to a grain on another silo that stays busy are not
/// delivered once the response timeout passed, after their sender waited
/// for room: one that got no turn at the full grain is handed back to its
/// sender, as one to a full mailbox on the sender's silo is, and one that
/// the grain gave back is reported refused by the sender's silo. The suite's
/// hook counts that report with a message to the busy silo, which may itself
/// find no place, so at least one refusal is counted.
pub async fn remote_grains_that_stay_busy_hand_messages_back<H: Harness>(binding: H::Binding) {
    let (left, ref right) =
        narrow::<H>(binding.clone(), NonZeroUsize::MIN, NonZeroUsize::MIN).await;
    let counter = GrainId::<CounterApi>::new(52);
    let busy = Plod {
        duration: RESPONSE_TIMEOUT * 4,
    };
    assert!(
        left.post_local(&counter, busy).await.is_ok(),
        "the idle grain took the busy request"
    );
    binding.sleep(Duration::from_millis(20)).await;
    assert!(
        left.post_local(&counter, Add(1)).await.is_ok(),
        "the empty mailbox took a request"
    );
    assert!(
        left.post_local(&counter, Add(2)).await.is_ok(),
        "a request found a place on its way"
    );
    binding.sleep(Duration::from_millis(20)).await;
    let started = binding.now();
    let last = left.post_local(&counter, Add(4)).await;
    let waited = binding.now().saturating_sub(started);
    assert!(
        waited >= RESPONSE_TIMEOUT / 2,
        "the sender waited {waited:?}: {:?}",
        last.as_ref()
            .err()
            .map(|undelivered| *undelivered.message())
    );
    let last = last.map_err(teatro::Undelivered::into_message);
    assert!(matches!(last, Ok(()) | Err(Add(4))), "{last:?} came back");
    binding.sleep(RESPONSE_TIMEOUT * 4).await;
    assert!(
        eventually(&binding, || async { count(right, 52).await == Ok(2) }).await,
        "{:?}",
        count(right, 52).await
    );
    let refused = count(right, REFUSED).await;
    assert!(
        refused.is_ok_and(|refused| (1..=2).contains(&refused)),
        "{last:?}, {refused:?} refused"
    );
}

/// A request finds a place on its way to one peer while every place to
/// another is taken, and a place whose request was dropped comes back.
pub async fn places_are_kept_per_peer_and_come_back_when_dropped<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder().in_flight(Capacity::ONE).build();
    let ((left, _right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    advertised(&binding, &Client::new(&left)).await;
    claim_as(&Client::new(&left), GONE, TO_GONE).await;
    let held = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(held.is_some(), "the first request found no place");
    let elsewhere = lanes.board(TO_GONE, NO_PLACE).await;
    assert!(elsewhere.is_some(), "a full peer held up another one");
    let full = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(full.is_none(), "a second request found a place");
    drop(held);
    let again = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(again.is_some(), "the dropped place never came back");
}

/// A call to a grain on another silo takes no place among the requests on
/// their way there: it leaves while every place is taken, is answered and
/// handled once, and leaves the places to the requests holding them.
pub async fn calls_leave_while_every_place_to_their_peer_is_taken<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder().in_flight(Capacity::ONE).build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let (client, host) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, client).await;
    let held = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(held.is_some(), "the first request found no place");
    let started = binding.now();
    let asked = ask::<_, CounterApi, _>(client, 53, Add(1));
    let replied = match select(pin!(asked), pin!(lanes.let_through(53))).await {
        Either::Left((replied, _)) => replied,
        Either::Right(((), asked)) => asked.await,
    };
    let waited = binding.now().saturating_sub(started);
    assert_eq!(replied, Ok(1), "the call while every place was taken");
    assert!(waited < RESPONSE_TIMEOUT / 2, "the call waited {waited:?}");
    assert_eq!(count(host, 53).await, Ok(1), "the call was handled twice");
    let full = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(full.is_none(), "the call gave back a place it never took");
    drop(held);
}

/// A call beyond those a silo may await is refused on its own silo at
/// once, and never handled, while the call before it is answered.
pub async fn calls_beyond_those_awaited_are_refused_on_their_silo<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::ONE)
        .pending_calls(Capacity::ONE)
        .build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let (client, host) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, client).await;
    let counter = GrainId::<CounterApi>::new(54);
    let duration = RESPONSE_TIMEOUT / 4;
    let slow = client.request_local(&counter, Plod { duration });
    let (slow, ()) = join(slow, lanes.let_through(54)).await;
    assert!(slow.is_ok(), "the first call did not leave");
    let started = binding.now();
    let beyond = client
        .request_local(
            &counter,
            Plod {
                duration: Duration::ZERO,
            },
        )
        .await;
    let waited = binding.now().saturating_sub(started);
    assert!(beyond.is_err(), "the call beyond the limit left");
    assert!(waited < RESPONSE_TIMEOUT / 8, "the refusal took {waited:?}");
    let place = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(place.is_some(), "the call refused took a place");
    drop(place);
    let replied = match slow {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    };
    assert_eq!(replied, Ok(()), "the first call");
    assert_eq!(count(host, 54).await, Ok(1), "the call refused was handled");
}

/// What [`dropped_at_the_link`] sets up.
pub(crate) type DroppedAtTheLink<B> = (
    Lanes<B>,
    Client<Kit<B>>,
    Option<KitDecision<B>>,
    KitDecision<B>,
);

/// The suite's two silos, [`LEFT`] reaching the counters [`RIGHT`] hosts
/// with at most two requests on their way at once, through links that hold
/// each request until the test decides; the lanes of [`LEFT`]; one of those
/// places, held; a call to `counter` dropped while the link holds it; and
/// where the test decides whether the link takes it.
pub(crate) async fn dropped_at_the_link<H: Harness>(
    binding: &H::Binding,
    counter: u32,
) -> DroppedAtTheLink<H::Binding> {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let (client, host) = (&Client::new(&left), &Client::new(&right));
    advertised(binding, client).await;
    let kept = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(kept.is_some(), "the first request found no place");
    let decide = {
        let id = GrainId::<CounterApi>::new(counter);
        let duration = Duration::ZERO;
        let call = client.request_local(&id, Plod { duration });
        match select(pin!(call), pin!(lanes.reached(counter))).await {
            Either::Right((decide, _)) => Some(decide),
            Either::Left(_) => None,
        }
    };
    let Some(decide) = decide else {
        unreachable!("the call never reached its link");
    };
    (lanes, host.clone(), kept, decide)
}

/// A call dropped while its link still decides whether to take its frame
/// holds no place meanwhile, and arrives once the link took it.
pub async fn calls_dropped_at_their_link_hold_no_place_and_arrive_once_taken<H: Harness>(
    binding: H::Binding,
) {
    let (mut lanes, host, kept, decide) = dropped_at_the_link::<H>(&binding, 55).await;
    let free = lanes.one_left().await;
    let taken = <H::Binding as Binding>::Channels::try_send(&decide, true);
    assert!(taken.is_ok(), "the link stopped holding the call");
    assert!(
        eventually(&binding, || async { count(&host, 55).await == Ok(1) }).await,
        "the call its link took never arrived: {:?}",
        count(&host, 55).await
    );
    assert!(free, "a call its link still held took a place");
    assert!(
        lanes.one_left().await,
        "a place went missing once the call arrived"
    );
    drop(kept);
}

/// A call dropped while its link still decides whether to take its frame,
/// which the link then refuses, holds no place and is never handled.
pub async fn calls_dropped_at_their_link_hold_no_place_and_are_not_handled_once_refused<
    H: Harness,
>(
    binding: H::Binding,
) {
    let (mut lanes, host, kept, decide) = dropped_at_the_link::<H>(&binding, 56).await;
    let free = lanes.one_left().await;
    let refused = <H::Binding as Binding>::Channels::try_send(&decide, false);
    assert!(refused.is_ok(), "the link stopped holding the call");
    assert!(free, "a call its link still held took a place");
    assert!(
        lanes.one_left().await,
        "a place went missing once the call was refused"
    );
    assert_eq!(
        count(&host, 56).await,
        Ok(0),
        "the refused call was handled"
    );
    drop(kept);
}

/// The suite's two silos, [`LEFT`] reaching the counters [`RIGHT`] hosts
/// with at most two requests on their way at once, through links that hold
/// each request until the test decides; a request to add one to `counter`,
/// a call when `call`, whose link holds it past the response timeout and
/// then takes it. Checks that the sender of a one-way request got it back
/// and that a call got no reply, that while the link held it one place was free
/// for a one-way message and both for a call, which takes none, that exactly
/// one frame of it reached the link and was handled, and that every place was
/// free in the end.
pub(crate) async fn held_past_the_timeout<H: Harness>(
    binding: H::Binding,
    counter: u32,
    call: bool,
) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let (client, host) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, client).await;
    let id = GrainId::<CounterApi>::new(counter);
    let sent = async {
        if call {
            match client.request_local(&id, Add(1)).await {
                Ok(awaiting) => awaiting.reply().await != Err(CallError::NoReply),
                Err(_handed_back) => true,
            }
        } else {
            let posted = client.post_local(&id, Add(1)).await;
            posted.map_err(|undelivered| undelivered.error()) != Err(CallError::NoReply)
        }
    };
    let waited = async {
        let decide = lanes.reached(counter).await;
        binding.sleep(RESPONSE_TIMEOUT * 2).await;
        let first = lanes.board(TO_RIGHT, NO_PLACE).await;
        let second = lanes.board(TO_RIGHT, NO_PLACE).await;
        (decide, first.is_some() && second.is_some() == call)
    };
    let (sent, (decide, kept_its_own)) = join(sent, waited).await;
    assert!(
        !sent,
        "the sender of a request its link never answered for was not told so"
    );
    assert!(
        kept_its_own,
        "the held request did not keep exactly the places it took"
    );
    let taken = <H::Binding as Binding>::Channels::try_send(&decide, true);
    assert!(taken.is_ok(), "the link stopped holding the request");
    assert!(
        eventually(&binding, || async { count(host, counter).await == Ok(1) }).await,
        "the request its link took was not handled once: {:?}",
        count(host, counter).await
    );
    binding.sleep(RESPONSE_TIMEOUT).await;
    assert_eq!(
        lanes.undecided(counter),
        0,
        "a second frame of the request reached its link"
    );
    assert_eq!(
        count(host, counter).await,
        Ok(1),
        "the request was handled twice"
    );
    let back = lanes.two_left().await;
    assert!(back, "the place of the held request never came back");
}

/// A call whose link does not answer before the response timeout gets no
/// reply and is never sent again, though the link may still take it, and
/// holds no place meanwhile.
pub async fn calls_held_by_their_link_past_the_timeout_leave_once<H: Harness>(binding: H::Binding) {
    held_past_the_timeout::<H>(binding, 57, true).await;
}

/// A one-way message whose link does not answer before the response
/// timeout is handed back to its sender and never sent again, though the
/// link may still take it, and its place comes back once the link settles
/// it.
pub async fn one_way_messages_held_by_their_link_past_the_timeout_leave_once<H: Harness>(
    binding: H::Binding,
) {
    held_past_the_timeout::<H>(binding, 58, false).await;
}

/// A one-way message whose link fails after it passed the frame on, long
/// before the response timeout, is handed back to its sender and never sent
/// again, though the sender's message had time left for another attempt.
pub async fn one_way_messages_whose_link_fails_after_taking_them_leave_once<H: Harness>(
    binding: H::Binding,
) {
    let (seen, mut frames) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let holds = (Some(Holding::Failing(seen)), None);
    // A refused frame would be offered again within the post's time.
    let config = ClusterConfig::builder().fenced_retry(FENCE_MARGIN).build();
    let (left, right, _running) = linked_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        config,
        Tuning::LOOSE,
        (None, holds, None, None, None),
        (None, None, |_| {}),
    )
    .0;
    let (client, host) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, client).await;
    let counter = 59;
    let started = binding.now();
    let sent = client
        .post_local(&GrainId::<CounterApi>::new(counter), Add(1))
        .await;
    let waited = binding.now().saturating_sub(started);
    assert!(
        eventually(&binding, || async { count(host, counter).await != Ok(0) }).await,
        "the frame its link passed on was not handled"
    );
    binding.sleep(RESPONSE_TIMEOUT).await;
    let frames =
        core::iter::from_fn(|| <H::Binding as Binding>::Channels::try_recv(&mut frames)).count();
    assert_eq!(frames, 1, "a second frame of the message reached its link");
    assert_eq!(
        count(host, counter).await,
        Ok(1),
        "the message was handled more than once"
    );
    assert!(
        sent.is_err(),
        "the sender of a message its link never answered for was not told so"
    );
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "no time was left for a second attempt after {waited:?}"
    );
}

/// A one-way frame that came back from a silo the directory no longer
/// names for its grain, and that [`LEFT`] in role `role` sends on through
/// links that take it and never answer, is reported lost by [`LEFT`] and
/// not sent again.
pub(crate) async fn unconfirmed_on_its_way_to_the_holder<H: Harness>(
    binding: H::Binding,
    role: Role,
    key: u32,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (role, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        None,
        Some(hold),
    );
    let silo = left;
    let (left, right) = (&Client::new(&silo), &Client::new(&right));
    advertised(&binding, left).await;
    claim_as(right, RIGHT, key).await;
    came_back(&silo, GONE, key).await;
    let decide = <H::Binding as Binding>::Channels::recv(&mut decisions).await;
    let Some(decide) = decide else {
        unreachable!("the frame never reached its link");
    };
    binding.sleep(RESPONSE_TIMEOUT * 2).await;
    let taken = <H::Binding as Binding>::Channels::try_send(&decide, true);
    assert!(taken.is_ok(), "the link stopped holding the frame");
    let observed = async {
        let settled = eventually(&binding, || async {
            count(left, NEVER_RECEIVED).await == Ok(1) && count(right, key).await == Ok(1)
        })
        .await;
        binding.sleep(RESPONSE_TIMEOUT).await;
        (
            settled,
            count(left, NEVER_RECEIVED).await,
            count(right, key).await,
        )
    };
    let granting = async {
        while let Some(decide) = <H::Binding as Binding>::Channels::recv(&mut decisions).await {
            let _taken = <H::Binding as Binding>::Channels::try_send(&decide, true);
        }
    };
    let observed = match select(pin!(observed), pin!(granting)).await {
        Either::Left((observed, _)) => Some(observed),
        Either::Right(_) => None,
    };
    assert_eq!(
        observed,
        Some((true, Ok(1), Ok(1))),
        "the frame was not reported lost exactly once, or was sent again"
    );
}

/// A one-way frame its link took and never answered for, on its way from a
/// silo not hosting the grain's interface to the silo holding the grain, is
/// reported lost, and never sent again.
pub async fn one_way_frames_unconfirmed_on_the_way_to_the_holder_are_lost<H: Harness>(
    binding: H::Binding,
) {
    unconfirmed_on_its_way_to_the_holder::<H>(binding, Role::Remote, 61).await;
}

/// A one-way frame its link took and never answered for, on its way from a
/// silo hosting the grain's interface to the silo holding the grain, is
/// reported lost, and never sent again.
pub async fn one_way_frames_unconfirmed_on_the_way_to_the_holder_are_lost_by_hosts<H: Harness>(
    binding: H::Binding,
) {
    unconfirmed_on_its_way_to_the_holder::<H>(binding, Role::Host, 62).await;
}

/// A call whose link never confirms taking it, on its way to the silo known
/// to hold its grain, has its caller forget where the grain lives: once the
/// directory names no silo for the grain, the next call claims it within a
/// response timeout of the first, rather than going to the silo that never
/// answered, and the unconfirmed call is not sent again.
pub async fn calls_their_link_never_confirmed_ask_the_directory_again<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        None,
        Some(hold),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    claim_as(right, RIGHT, 66).await;
    let asked = ask::<_, CounterApi, _>(left, 66, Add(1));
    let granted = async {
        let decide = <H::Binding as Binding>::Channels::recv(&mut decisions).await?;
        <H::Binding as Binding>::Channels::try_send(&decide, true).ok()
    };
    assert_eq!(join(asked, granted).await, (Ok(1), Some(())));
    let started = binding.now();
    let asked = ask::<_, CounterApi, _>(left, 66, Add(1));
    let undecided = <H::Binding as Binding>::Channels::recv(&mut decisions);
    let (asked, undecided) = join(asked, undecided).await;
    assert_eq!(asked, Err(CallError::NoReply));
    assert!(undecided.is_some(), "the call never reached its link");
    release_as(right, RIGHT, 66).await;
    let asked = ask::<_, CounterApi, _>(left, 66, Add(1));
    let again = <H::Binding as Binding>::Channels::recv(&mut decisions);
    let claimed = match select(pin!(asked), pin!(again)).await {
        Either::Left((asked, _)) => Some(asked),
        Either::Right(_) => None,
    };
    assert_eq!(
        claimed,
        Some(Ok(2)),
        "the call went to the silo that never confirmed the last one"
    );
    let waited = binding.now().saturating_sub(started);
    assert!(
        waited < RESPONSE_TIMEOUT * 2,
        "the grain was claimed {waited:?} after the unconfirmed call"
    );
    drop(undecided);
    binding.sleep(RESPONSE_TIMEOUT).await;
    assert!(
        <H::Binding as Binding>::Channels::try_recv(&mut decisions).is_none(),
        "the unconfirmed call was sent again"
    );
    assert_eq!(
        count(right, 66).await,
        Ok(1),
        "the unconfirmed call arrived"
    );
}

/// Places given back while the mailbox of the silo's calls grain is full
/// all come back: here the senders of two one-way messages stop waiting
/// once each was granted a place, right after more calls than that mailbox
/// holds were registered there.
pub async fn places_given_back_to_a_full_calls_grain_come_back<H: Harness>(binding: H::Binding) {
    const CALLS: u32 = 4;
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .calls_mailbox(Capacity::from_const(2))
        .build();
    let ((left, _right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    let client = &Client::new(&left);
    advertised(&binding, client).await;
    let known = lanes.board(TO_RIGHT, RESPONSE_TIMEOUT).await;
    assert!(known.is_some(), "the first request found no place");
    drop(known);
    let grain = GrainId::<CounterApi>::new(TO_RIGHT);
    let mut unsent: Vec<_> = (0..2)
        .map(|_| Box::pin(client.post_local(&grain, Add(1))))
        .collect();
    // The first turn asks where the grain lives, the second for a place.
    for _ in 0..2 {
        for posting in &mut unsent {
            assert!(once(posting).await.is_pending(), "a message left");
        }
        binding.sleep(Duration::from_millis(10)).await;
    }
    let full = lanes.board(TO_RIGHT, NO_PLACE).await;
    assert!(full.is_none(), "the messages were granted no place");
    let mut calls: Vec<_> = (0..CALLS)
        .map(|_| Box::pin(client.request_local(&grain, Add(1))))
        .collect();
    for call in &mut calls {
        assert!(once(call).await.is_pending(), "a call left");
    }
    binding.sleep(Duration::from_millis(10)).await;
    for call in &mut calls {
        assert!(once(call).await.is_pending(), "a call left");
    }
    drop(unsent);
    drop(calls);
    assert!(
        lanes.two_left().await,
        "a place given back to a full calls grain was lost"
    );
}

/// The suite's two silos, [`LEFT`] reaching the counters [`RIGHT`] hosts,
/// whose mailboxes hold two requests, with at most two requests on their
/// way at once, behind a calls grain whose mailbox holds two.
pub(crate) async fn crowded<H: Harness>(
    binding: &H::Binding,
) -> (Client<Kit<H::Binding>>, Client<Kit<H::Binding>>) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .calls_mailbox(Capacity::from_const(2))
        .build();
    let (left, right, _running) = tight_cluster::<H>(
        binding.clone(),
        Role::Remote,
        Role::Host,
        None,
        config,
        Capacity::from_const(2),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(binding, left).await;
    (left.clone(), right.clone())
}

/// More one-way messages than there are places among the requests on their
/// way to another silo wait for a place, and each is handled once: none is
/// lost, refused or handled twice.
pub async fn senders_beyond_every_place_wait_and_are_served_once<H: Harness>(binding: H::Binding) {
    const POSTS: u32 = 16;
    let (left, ref right) = crowded::<H>(&binding).await;
    let counter = GrainId::<CounterApi>::new(64);
    let posts = join_all((0..POSTS).map(|_| left.post_local(&counter, Add(1)))).await;
    assert!(
        posts.iter().all(Result::is_ok),
        "a sender got its message back"
    );
    assert!(
        eventually(&binding, || async { count(right, 64).await == Ok(POSTS) }).await,
        "{:?} of {POSTS}",
        count(right, 64).await
    );
    for tally in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(right, tally).await, Ok(0), "tally {tally}");
    }
}

/// More calls at once than a grain on another silo has room for wait for it on
/// their own silo, and each is handled once and answered long before the
/// response timeout.
pub async fn calls_beyond_the_room_of_a_grain_elsewhere_are_all_served_once<H: Harness>(
    binding: H::Binding,
) {
    const CALLS: u32 = 16;
    let (ref left, ref right) = crowded::<H>(&binding).await;
    let started = binding.now();
    let calls = join_all((0..CALLS).map(|_| ask::<_, CounterApi, _>(left, 69, Add(1)))).await;
    let waited = binding.now().saturating_sub(started);
    assert!(
        waited < RESPONSE_TIMEOUT / 2,
        "the callers waited {waited:?}"
    );
    let mut counts = calls;
    counts.sort_unstable_by_key(|count| count.unwrap_or_default());
    assert_eq!(counts, (1..=CALLS).map(Ok).collect::<Vec<_>>());
    binding.sleep(RESPONSE_TIMEOUT).await;
    assert_eq!(
        count(right, 69).await,
        Ok(CALLS),
        "a call was handled twice"
    );
}

/// [`LEFT`] calls a counter on [`RIGHT`] whose mailbox, of room for one
/// request, holds one behind a turn that lasts twice the response timeout:
/// what the call got and how long it took, and the counter's count once
/// the turn and the request behind it were handled.
pub(crate) async fn called_while_busy<H: Harness>(
    binding: H::Binding,
    key: u32,
) -> (Result<u32, CallError>, Duration, Result<u32, CallError>) {
    let (ref left, ref right) =
        narrow::<H>(binding.clone(), NonZeroUsize::MIN, NonZeroUsize::MIN).await;
    let counter = GrainId::<CounterApi>::new(key);
    let busy = Plod {
        duration: RESPONSE_TIMEOUT * 2,
    };
    assert!(left.post_local(&counter, busy).await.is_ok());
    binding.sleep(Duration::from_millis(20)).await;
    assert!(left.post_local(&counter, Add(1)).await.is_ok());
    binding.sleep(Duration::from_millis(20)).await;
    let started = binding.now();
    let called = ask::<_, CounterApi, _>(left, key, Add(1)).await;
    let waited = binding.now().saturating_sub(started);
    binding.sleep(RESPONSE_TIMEOUT * 2).await;
    let handled = eventually(&binding, || async { count(right, key).await == Ok(2) }).await;
    binding.sleep(RESPONSE_TIMEOUT / 2).await;
    let total = count(right, key).await;
    assert!(
        handled,
        "the busy turn and the request behind it: {total:?}"
    );
    (called, waited, total)
}

/// A call to a grain on another silo whose mailbox stays full is reported
/// refused at the response timeout, as one to a grain here is handed back.
pub async fn calls_to_a_full_grain_elsewhere_are_refused_at_the_response_timeout<H: Harness>(
    binding: H::Binding,
) {
    let (called, waited, _) = called_while_busy::<H>(binding, 70).await;
    assert_eq!(
        called,
        Err(CallError::Refused(Refusal::Full)),
        "the call to the full grain"
    );
    assert!(
        (RESPONSE_TIMEOUT..RESPONSE_TIMEOUT * 3 / 2).contains(&waited),
        "the refusal took {waited:?}"
    );
}

/// A call refused by a grain on another silo whose mailbox was full is
/// never handled there later.
pub async fn calls_refused_by_a_full_grain_elsewhere_are_never_handled<H: Harness>(
    binding: H::Binding,
) {
    let (called, _, total) = called_while_busy::<H>(binding, 71).await;
    assert_eq!(
        called,
        Err(CallError::Refused(Refusal::Full)),
        "the call to the full grain"
    );
    assert_eq!(total, Ok(2), "the refused call was handled");
}

/// A call to a grain on the caller's silo whose mailbox stays full is
/// handed back with its message, and never handled later.
pub async fn calls_to_a_full_grain_here_are_handed_back_and_never_handled<
    B: Binding + SpawnLocal,
>(
    binding: B,
) {
    let tight = Tight {
        mailbox: Capacity::ONE,
        ..Tight::LOOSE
    };
    let silo = Kit::build(binding, None, tight);
    let client = &Client::new(&silo);
    let counter = GrainId::<CounterApi>::new(1);
    let busy = Busy {
        duration: RESPONSE_TIMEOUT * 2,
    };
    assert!(client.post_local(&counter, busy).await.is_ok());
    silo.binding().sleep(Duration::from_millis(20)).await;
    assert!(client.post_local(&counter, Add(1)).await.is_ok());
    let called = client.request_local(&counter, Add(2)).await;
    assert_eq!(
        called.map(drop).map_err(teatro::Undelivered::into_message),
        Err(Add(2)),
        "the call to the full grain"
    );
    silo.binding().sleep(RESPONSE_TIMEOUT * 2).await;
    assert_eq!(
        count(client, 1).await,
        Ok(1),
        "the refused call was handled"
    );
}

/// A turn that calls a capability its silo does not have learns that the
/// call was refused.
pub async fn calls_to_a_capability_the_silo_lacks_are_refused<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    let lacking = ask::<_, EchoApi, _>(client, 1, Feel { bus: BUS + 1 }).await;
    assert_eq!(lacking, Ok(Err(CallError::Refused(Refusal::Other))));
    let reached = ask::<_, EchoApi, _>(client, 1, Feel { bus: BUS }).await;
    assert_eq!(reached, Ok(Ok(BUS * 10)));
}

/// The next call [`LEFT`] sends down `wire`, within the response timeout,
/// which its peer answers with `taken`, or never when that is `None`.
pub(crate) async fn meet_call<B: Binding>(
    binding: &B,
    wire: &mut KitInbox<B>,
    taken: Option<Result<(), Declined>>,
) -> Option<KitFrame> {
    let until = binding.now().saturating_add(RESPONSE_TIMEOUT);
    while binding.now() < until {
        if let Some((Receive { frame, .. }, receipt)) = B::Channels::try_recv(wire) {
            if let Some(taken) = taken {
                let _sender_gone = B::Channels::try_send(&receipt, taken.map(|()| None));
            }
            return Some(frame);
        }
        binding.sleep(Duration::from_millis(5)).await;
    }
    None
}

/// A call whose peer never told whether it took it got no reply, rather
/// than being refused: the peer may have handled it.
pub async fn calls_lost_on_their_way_get_no_reply<H: Harness>(binding: H::Binding) {
    let (left, mut right, _third) = watched::<H>(binding.clone());
    let client = &Client::new(&left);
    claim_as(client, RIGHT, 80).await;
    let asked = ask::<_, CounterApi, _>(client, 80, Add(1));
    let met = meet_call(&binding, &mut right, None);
    let (asked, met) = join(asked, met).await;
    assert!(met.is_some(), "the call never left");
    assert_eq!(asked, Err(CallError::NoReply));
}

/// A call that a fenced peer sent back, and that found no room once it was
/// sent again, was refused: neither attempt ran.
pub async fn calls_refused_once_sent_again_are_refused<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(10))
        .build();
    let (left, mut right, _third) = watched_in::<H>(
        binding.clone(),
        config,
        Tuning::LOOSE,
        (None, None, None, None, None),
    );
    let client = &Client::new(&left);
    claim_as(client, RIGHT, 81).await;
    let asked = ask::<_, CounterApi, _>(client, 81, Add(1));
    let met = async {
        let fenced = Declined::Fenced(Duration::ZERO);
        let first = meet_call(&binding, &mut right, Some(Err(fenced))).await;
        let again = meet_call(&binding, &mut right, Some(Err(Declined::Busy))).await;
        (first.is_some(), again.is_some())
    };
    let (asked, met) = join(asked, met).await;
    assert_eq!(met, (true, true), "the call was not sent again");
    assert_eq!(asked, Err(CallError::Refused(Refusal::Other)));
}

/// A call [`LEFT`] sent on for a third silo to the silo holding the grain,
/// which had no room for it, is answered to that third silo as refused,
/// long before it stops waiting; a call [`LEFT`] awaits itself under the
/// same correlation id is left alone, and gets its own reply.
pub async fn calls_sent_on_and_then_refused_answer_their_first_sender<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    let client = &Client::new(&left);
    claim_as(client, RIGHT, 82).await;
    claim_as(client, RIGHT, 83).await;
    let asked = ask::<_, CounterApi, _>(client, 82, Add(1));
    let met = async {
        let own = meet_call(&binding, &mut right, Some(Ok(()))).await?;
        let mut payload = alloc::vec![0; 4];
        Add(1).write(&mut payload)?;
        let add = Fingerprint::message::<Add>();
        let sent_on = raw::<CounterApi>(83, add, own.header.kind, payload);
        client.receive_local(THIRD, sent_on).await.ok()?;
        meet_call(&binding, &mut right, Some(Err(Declined::Busy))).await?;
        let mut told = meet_call(&binding, &mut third, Some(Ok(()))).await?;
        if told.header.kind == Kind::Moved {
            told = meet_call(&binding, &mut third, Some(Ok(()))).await?;
        }
        client
            .receive_local(RIGHT, reply_to(&own, 0, 7)?)
            .await
            .ok()?;
        Some((own.header.kind, told.header.kind))
    };
    let (asked, met) = join(asked, met).await;
    let Some((Kind::Call(id), told)) = met else {
        unreachable!("a frame never came: {met:?}, {asked:?}");
    };
    let refused = Kind::NoReply(id, CallError::Refused(Refusal::Other));
    assert_eq!(told, refused, "what the first sender was told");
    assert_eq!(asked, Ok(7), "the call under the same id");
}

/// The outcome of a call whose link never told whether it took it comes as
/// no reply to the grain it is for, rather than the call being handed back
/// as if it had never left.
pub async fn outcomes_of_calls_their_link_never_confirmed_come_as_no_reply<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (left, right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        None,
        Some(hold),
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    claim_as(right, RIGHT, 84).await;
    assert_eq!(ask::<_, CounterApi, _>(left, 85, Add(1)).await, Ok(1));
    let (to, reply_to) = (GrainId::new(84), GrainId::new(85));
    let mut client = left.clone();
    let called = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut client,
        &to,
        Get,
        &reply_to,
        84,
    );
    let undecided = <H::Binding as Binding>::Channels::recv(&mut decisions);
    let (called, undecided) = join(called, undecided).await;
    assert!(undecided.is_some(), "the call never reached its link");
    assert!(called.is_ok(), "the call was handed back");
    let reported = eventually(&binding, || async {
        ask::<_, CounterApi, _>(left, 85, LastReport).await == Ok(Some(Err(CallError::NoReply)))
    })
    .await;
    assert!(reported, "the outcome never came");
}

/// The most places a silo hands out among the requests on their way to
/// all its peers together, when its binding bounds them closely enough to
/// fill: what its channels hold.
pub(crate) const FILLABLE: usize = 1024;

/// Places among the requests on their way to all peers together are
/// capped by what the binding's channels hold, whatever `in_flight` allows
/// each peer beyond that: with every place out, a request to any peer waits,
/// and a place that comes back from one peer goes to a request waiting for
/// another. A binding whose channels hold more than `FILLABLE` values
/// caps nothing a silo can reach, and has nothing to check.
pub async fn places_to_all_peers_together_are_capped_and_shared<H: Harness>(binding: H::Binding) {
    let (probe, _probed) =
        <H::Binding as Binding>::Channels::channel::<KitPeer>(Capacity::Unbounded);
    let room = <H::Binding as Binding>::Channels::room(&probe);
    let Some(total) = room.filter(|room| *room <= FILLABLE) else {
        return;
    };
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(FILLABLE * 2))
        .build();
    let ((left, _right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), false, config);
    advertised(&binding, &Client::new(&left)).await;
    claim_as(&Client::new(&left), GONE, TO_GONE).await;
    let mut held = Vec::new();
    for at in 0..total {
        let key = if at == 0 { TO_GONE } else { TO_RIGHT };
        held.push(lanes.board(key, NO_PLACE).await);
    }
    assert!(
        held.iter().all(Option::is_some),
        "a place within the cap was refused"
    );
    assert!(
        lanes.board(TO_GONE, NO_PLACE).await.is_none(),
        "a request found a place beyond the cap"
    );
    let (seated, ()) = join(lanes.board(TO_GONE, RESPONSE_TIMEOUT / 2), async {
        binding.sleep(Duration::from_millis(20)).await;
        drop(held.pop());
    })
    .await;
    assert!(
        seated.is_some(),
        "a place that came back from one peer never went to a request for another"
    );
}

/// The reply to a call crosses back to its caller's silo while every place
/// among the requests on their way there is taken: replies take no place,
/// so it arrives once, and the places stay with the requests holding them.
pub async fn replies_cross_full_lanes_back_to_their_caller<H: Harness>(binding: H::Binding) {
    let config = ClusterConfig::builder()
        .in_flight(Capacity::from_const(2))
        .build();
    let ((left, right, _running), mut lanes) = laned_cluster::<H>(binding.clone(), true, config);
    let (client, host) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, client).await;
    claim_as(client, LEFT, TO_LEFT).await;
    let first = lanes.board(TO_LEFT, NO_PLACE).await;
    let second = lanes.board(TO_LEFT, NO_PLACE).await;
    assert!(
        first.is_some() && second.is_some(),
        "the requests back to the caller found no place"
    );
    assert_eq!(ask::<_, CounterApi, _>(client, 65, Add(1)).await, Ok(1));
    assert_eq!(count(host, 65).await, Ok(1), "the call was handled twice");
    assert!(
        lanes.board(TO_LEFT, NO_PLACE).await.is_none(),
        "the reply gave a place back it never took"
    );
    drop((first, second));
}

/// One-way messages from [`LEFT`], sent in bursts while every request to
/// [`RIGHT`] must wait for the only place on its way there, keep coming
/// while [`RIGHT`], cut off from the directory, fences itself and its
/// claims lapse: each reaches the grain once, on [`RIGHT`] until its
/// fence's deadline and on [`LEFT`] once it took the grain over, none is
/// reported undelivered, and no sender gets its message back.
pub async fn senders_waiting_for_a_place_to_a_silo_that_stays_fenced_reach_the_next_holder<
    H: Harness,
>(
    binding: H::Binding,
) {
    const BURST: u32 = 3;
    let lease = Duration::from_millis(100);
    let config = ClusterConfig::builder()
        .lease(lease)
        .renew_every(Duration::from_millis(40))
        .fence_margin(Duration::from_millis(10))
        .fenced_retry(FENCE_MARGIN)
        .in_flight(Capacity::ONE)
        .build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, None, config);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    assert_eq!(ask::<_, CounterApi, _>(right, 67, Add(1)).await, Ok(1));
    assert_eq!(directory(left, Hang(RIGHT)).await, Ok(()));
    let counter = GrainId::<CounterApi>::new(67);
    let started = binding.now();
    let mut sent = 0;
    while binding.now() < started + lease * 3 {
        let burst = join_all((0..BURST).map(|_| left.post_local(&counter, Add(1)))).await;
        assert!(
            burst.iter().all(Result::is_ok),
            "a sender got its message back"
        );
        sent += BURST;
        binding.sleep(Duration::from_millis(10)).await;
    }
    let total = 1 + sent;
    let all_arrived = eventually(
        &binding,
        || async move { count(left, 67).await == Ok(total) },
    )
    .await;
    assert!(all_arrived, "{:?} of {total}", count(left, 67).await);
    assert_eq!(ask::<_, CounterApi, _>(left, 67, Activations).await, Ok(2));
    for tally in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(left, tally).await, Ok(0), "tally {tally}");
    }
    assert_eq!(
        ask::<_, TallyApi, _>(left, FENCED, Tallied).await,
        Ok(0),
        "a message was given up for the fence"
    );
}

/// One-way messages from [`LEFT`] waiting for the only place on their way
/// to a busy counter on [`RIGHT`] while [`RIGHT`] drains all reach the
/// grain once, on the silo that takes it over, and none is reported
/// undelivered. Open: the draining silo declines what it can no longer
/// serve, and [`LEFT`] reports it refused.
pub async fn senders_waiting_for_a_place_to_a_draining_silo_lose_nothing<H: Harness>(
    binding: H::Binding,
) {
    const POSTS: u32 = 4;
    let config = ClusterConfig::builder().in_flight(Capacity::ONE).build();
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
    assert_eq!(ask::<_, CounterApi, _>(right, 66, Add(1)).await, Ok(1));
    let counter = GrainId::<CounterApi>::new(66);
    let busy = RESPONSE_TIMEOUT / 4;
    assert!(
        left.post_local(&counter, Busy { duration: busy })
            .await
            .is_ok()
    );
    binding.sleep(Duration::from_millis(10)).await;
    assert!(left.post_local(&counter, Add(1)).await.is_ok());
    let (posts, ()) = join(
        join_all((0..POSTS).map(|_| left.post_local(&counter, Add(1)))),
        async {
            binding.sleep(Duration::from_millis(20)).await;
            drain_fully(&running).await;
        },
    )
    .await;
    assert!(
        posts.iter().all(Result::is_ok),
        "a sender got its message back"
    );
    let total = 2 + POSTS;
    let arrived = eventually(&binding, || async { stored(left, 66).await == Some(total) }).await;
    assert!(
        arrived,
        "{:?} of {total} stored, {:?} reported refused",
        stored(left, 66).await,
        count(left, REFUSED).await,
    );
    for tally in [REFUSED, NEVER_RECEIVED] {
        assert_eq!(count(left, tally).await, Ok(0), "tally {tally}");
    }
}
