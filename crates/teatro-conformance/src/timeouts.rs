//! Scenarios for how long a call takes until its caller hears an outcome:
//! one response timeout covers its wait for room, its way and its reply.

use core::convert::Infallible;
use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;

use super::Add;
use super::Busy;
use super::CounterApi;
use super::Harness;
use super::Kit;
use super::KitDecision;
use super::KitWire as _;
use super::Listen;
use super::NEVER_RECEIVED;
use super::RESPONSE_TIMEOUT;
use super::RIGHT;
use super::Role;
use super::TickLayout;
use super::Tight;
use super::Tuning;
use super::advertised;
use super::ask;
use super::count;
use super::eventually;
use super::raw;
use super::steered_cluster;
use super::tick;
use super::tuned_cluster;

/// How long a call of the scenarios waits before a grain has it.
const WAITING: Duration = Duration::from_millis(125);

/// A turn that ends long after whoever awaits it gave up.
const ENDLESS: Busy = Busy {
    duration: Duration::from_millis(1500),
};

type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// What `call` came to once a little more than one response timeout passed
/// since it was made, if it ended by then. A call that waited for
/// [`WAITING`] and then for a whole response timeout has not.
async fn after_one_timeout<B: Binding, T>(binding: &B, call: impl Future<Output = T>) -> Option<T> {
    let over = RESPONSE_TIMEOUT.saturating_add(WAITING / 2);
    match select(pin!(call), pin!(binding.sleep(over))).await {
        Either::Left((outcome, _)) => Some(outcome),
        Either::Right(((), _)) => None,
    }
}

/// A call that waits for room in the full mailbox of a grain on its silo,
/// and whose turn then outlasts the rest of its time, gets no reply one
/// response timeout after it was made.
pub async fn calls_that_waited_for_room_here_end_after_one_timeout<H: Harness>(
    binding: H::Binding,
) {
    let tight = Tight {
        mailbox: Capacity::ONE,
        ..Tight::LOOSE
    };
    let client = Client::new(Kit::build(binding.clone(), None, tight));
    let counter = GrainId::<CounterApi>::new(1);
    let busy = Busy { duration: WAITING };
    assert!(client.post_local(&counter, busy).await.is_ok());
    assert!(client.post_local(&counter, Add(1)).await.is_ok());
    let called = after_one_timeout(&binding, ask::<_, CounterApi, _>(client, 1, ENDLESS)).await;
    assert_eq!(called, Some(Err(CallError::NoReply)));
}

/// [`LEFT`](super::LEFT), whose link to [`RIGHT`], where the counters live,
/// holds each request until the test decides, and those decisions.
async fn held<H: Harness>(
    binding: &H::Binding,
) -> (
    Client<Kit<H::Binding>>,
    Receiver<H::Binding, KitDecision<H::Binding>>,
) {
    let (hold, decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (left, _right, _running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        Tuning::LOOSE,
        None,
        Some(hold),
    );
    let left = Client::new(left);
    advertised(binding, left).await;
    (left, decisions)
}

/// Have the link that holds the next request take it after [`WAITING`].
async fn let_go_late<B: Binding>(binding: &B, decisions: &mut Receiver<B, KitDecision<B>>) {
    let decide = B::Channels::recv(decisions).await;
    binding.sleep(WAITING).await;
    let taken = decide.map(|decide| B::Channels::try_send(&decide, true).is_ok());
    assert_eq!(taken, Some(true), "no link held the request");
}

/// A call its link takes late, and whose turn on another silo then outlasts
/// the rest of its time, gets no reply one response timeout after it was
/// made.
pub async fn calls_their_link_took_late_end_after_one_timeout<H: Harness>(binding: H::Binding) {
    let (left, mut decisions) = held::<H>(&binding).await;
    let called = after_one_timeout(&binding, ask::<_, CounterApi, _>(left, 1, ENDLESS));
    let (called, ()) = join(called, let_go_late(&binding, &mut decisions)).await;
    assert_eq!(called, Some(Err(CallError::NoReply)));
}

/// The same for a call sent as it was stored, already encoded.
pub async fn encoded_calls_their_link_took_late_end_after_one_timeout<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut decisions) = held::<H>(&binding).await;
    let counter = GrainId::<CounterApi>::new(1);
    let mut payload = alloc::vec![0; 16];
    let written = ENDLESS.write(&mut payload);
    assert!(written.is_some(), "the message was not encoded");
    payload.truncate(written.unwrap_or(0));
    let called = left.request_encoded_local::<CounterApi, Busy>(&counter, payload);
    let called = after_one_timeout(&binding, called);
    let (called, ()) = join(called, let_go_late(&binding, &mut decisions)).await;
    assert_eq!(called, Some(Err(CallError::NoReply)));
}

/// The reply to an encoded call that arrives before the link answered
/// whether it took the call reaches its caller, although the link never
/// answers.
pub async fn replies_that_overtake_their_links_answer_are_heard<H: Harness>(binding: H::Binding) {
    let (left, mut decisions) = held::<H>(&binding).await;
    let counter = GrainId::<CounterApi>::new(1);
    let one = || 1_u32.to_le_bytes().to_vec();
    let called = left.request_encoded_local::<CounterApi, Add>(&counter, one());
    let answered = async {
        let undecided = <H::Binding as Binding>::Channels::recv(&mut decisions).await;
        // Which id the call got shows only in its frame, which the link
        // holds. A silo counts its calls from zero.
        for id in 0..8 {
            let add = Fingerprint::message::<Add>();
            let reply = raw::<CounterApi>(1, add, Kind::Reply(id), one());
            assert!(left.receive_local(RIGHT, reply).await.is_ok());
        }
        undecided
    };
    let (called, undecided) = join(after_one_timeout(&binding, called), answered).await;
    assert!(undecided.is_some(), "the call never reached its link");
    assert_eq!(called, Some(Ok(())));
}

/// Have the link holding each request told at `decisions` take it at once.
async fn let_go_all<B: Binding>(decisions: &mut Receiver<B, KitDecision<B>>) -> Infallible {
    while let Some(decide) = B::Channels::recv(decisions).await {
        let _link_gone = B::Channels::try_send(&decide, true);
    }
    unreachable!("the links hold requests as long as their silo runs")
}

/// `done`, while the links holding requests at `decisions` take each.
async fn while_let_go<B: Binding, T>(
    decisions: &mut Receiver<B, KitDecision<B>>,
    done: impl Future<Output = T>,
) -> T {
    match select(pin!(done), pin!(let_go_all::<B>(decisions))).await {
        Either::Left((done, _)) => done,
        Either::Right((never, _)) => match never {},
    }
}

/// An item for a type of subscriber unknown to the publishing silo, taken
/// late by the link to the silo hosting them, which never answers it, is
/// reported lost one response timeout after it was offered, and not one
/// after the link took it.
pub async fn items_for_unknown_types_are_given_up_after_one_timeout<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut decisions) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (hold_answers, mut answers) =
        <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let tuning = Tuning {
        ticks: TickLayout::SubscribersUnknownLeft,
        delivery_attempts: Capacity::ONE,
        ..Tuning::LOOSE
    };
    let (left, right, _running) = steered_cluster::<H>(
        binding.clone(),
        (Role::Remote, Role::Host),
        None,
        ClusterConfig::default(),
        tuning,
        (None, (Some(hold), Some(hold_answers)), None, None, None),
    );
    let (left, right) = (Client::new(left), Client::new(right));
    advertised(&binding, left).await;
    let listened = ask::<_, CounterApi, _>(right, 61, Listen { stream: 21 });
    let listened = while_let_go::<H::Binding, _>(&mut answers, listened).await;
    assert_eq!(listened, Ok(true));
    tick(left, 21, 3).await;
    let offered = <H::Binding as Binding>::Channels::recv(&mut decisions).await;
    binding.sleep(RESPONSE_TIMEOUT / 2).await;
    let timeout = binding.sleep(RESPONSE_TIMEOUT);
    let taken =
        offered.map(|offered| <H::Binding as Binding>::Channels::try_send(&offered, true).is_ok());
    assert_eq!(taken, Some(true), "the item never reached its link");
    // The report is counted on the other silo, so it needs the link too.
    let reported = <H::Binding as Binding>::Channels::recv(&mut decisions);
    let reported = match select(pin!(reported), pin!(timeout)).await {
        Either::Left((reported, _)) => reported,
        Either::Right(((), _)) => None,
    };
    let reported = reported
        .map(|reported| <H::Binding as Binding>::Channels::try_send(&reported, true).is_ok());
    assert_eq!(
        reported,
        Some(true),
        "the item was still awaited a response timeout after its link took it"
    );
    assert!(
        eventually(&binding, || async {
            count(right, NEVER_RECEIVED).await == Ok(1)
        })
        .await,
        "the item was not reported lost"
    );
}
