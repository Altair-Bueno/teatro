//! Drains that meet a full ingress.

use alloc::vec::Vec;
use core::future::Future;
use core::future::poll_fn;
use core::pin::Pin;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::maybe_done;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Fate;
use teatro::system::Kind;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::Undeliverable;

use crate::Add;
use crate::Busy;
use crate::CounterApi;
use crate::Cut;
use crate::Ear;
use crate::HELD;
use crate::Harness;
use crate::Kit;
use crate::KitFrame;
use crate::KitPeer;
use crate::LEFT;
use crate::LastReport;
use crate::Pair;
use crate::REFUSED;
use crate::RESPONSE_TIMEOUT;
use crate::RETIRING;
#[cfg(doc)]
use crate::RIGHT;
use crate::Sever;
use crate::Steer;
use crate::Tuning;
use crate::advertised;
use crate::alongside;
use crate::ask;
use crate::count;
use crate::eventually;
use crate::raw;
use crate::refusals::in_time;
use crate::reported_to;
use crate::settles_at;
use crate::severable_cluster_steered;
use crate::severable_cluster_with;

/// Where a test lets the drain of [`RIGHT`] go on past its hook.
pub(crate) type Unhook<B> = <<B as Binding>::Channels as Channels>::Sender<()>;

/// [`severable_cluster_with`], refusing once cut off, where every drain of
/// [`RIGHT`] waits at a hook, once its activations retired too, until the
/// test uses the [`Unhook`] the drain sends on `hold` as it begins.
pub(crate) fn hooked_cluster<H: Harness>(
    binding: H::Binding,
    config: ClusterConfig,
    hold: <<H::Binding as Binding>::Channels as Channels>::Sender<Unhook<H::Binding>>,
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    hooked_cluster_steered::<H>(binding, config, None, hold)
}

/// [`hooked_cluster`], [`RIGHT`] reading the frames from [`LEFT`] as `steer`
/// says, when given.
pub(crate) fn hooked_cluster_steered<H: Harness>(
    binding: H::Binding,
    config: ClusterConfig,
    steer: Option<Steer<H::Binding>>,
    hold: <<H::Binding as Binding>::Channels as Channels>::Sender<Unhook<H::Binding>>,
) -> (
    Pair<H::Binding>,
    Sever<H::Binding>,
    impl Future<Output = ()>,
) {
    let prepare = |boot: &mut Boot<Kit<H::Binding>>| {
        boot.on_drain(move |_| {
            let (release, mut released) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
            let _test_gone = <H::Binding as Binding>::Channels::try_send(&hold, release);
            async move {
                let _released: Option<()> =
                    <H::Binding as Binding>::Channels::recv(&mut released).await;
            }
        });
    };
    let (cut, tuning) = (Cut::Refusing, Tuning::LOOSE);
    severable_cluster_steered::<H>(binding, cut, config, tuning, steer, (None, prepare))
}

/// Run the drain of `right`, which waits at its hook and hosts no counter,
/// until `right` learnt from the other silo what counter `key` counts: zero.
pub(crate) async fn retired<B: Binding + SpawnLocal>(
    draining: impl Future<Output = Drained> + Unpin,
    right: &Client<Kit<B>>,
    key: u32,
) {
    let Either::Right((Ok(0), _)) = select(draining, pin!(count(right, key))).await else {
        unreachable!("the drain waits for its hook while the silo sends on what it is asked");
    };
}

/// Poll `future` once: what it resolved to, if it did.
pub(crate) async fn once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
}

/// A frame telling counter `key` to add one, sent as `kind`.
pub(crate) fn add_one(key: u32, kind: Kind) -> KitFrame {
    let add = Fingerprint::message::<Add>();
    raw::<CounterApi>(key, add, kind, 1_u32.to_le_bytes().to_vec())
}

/// A silo in whose ingress peers queue one frame at most.
pub(crate) fn one_frame() -> ClusterConfig {
    ClusterConfig::builder()
        .ingress_mailbox(Capacity::ONE)
        .build()
}

/// A call from another silo that finds the mailbox of the silo's ingress
/// full, as the drain is done with the silo's activations, is refused, or
/// waited for: here the links of the draining silo refuse every frame by
/// then, so a drain that waited for the call reports it lost.
pub async fn calls_waiting_for_the_ingress_as_a_drain_ends_are_not_lost_unseen<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, running), sever, deciding) =
        hooked_cluster::<H>(binding.clone(), one_frame(), hold);
    let scenario = async {
        let (left, right) = (&Client::new(&left), &Client::new(&right));
        advertised(&binding, left).await;
        let key = 96;
        assert_eq!(count(left, key).await, Ok(0));
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut filling = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut filling).await, Poll::Pending);
        let mut calling = pin!(maybe_done(
            right.receive_local(LEFT, add_one(key, Kind::Call(7)))
        ));
        let _refused_or_waits = once(&mut calling).await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let (drained, ()) = join(draining, calling.as_mut()).await;
        let received = calling.as_mut().take_output();
        assert!(
            drained.cut_short || matches!(received, Some(Err(_))),
            "the call was lost and nobody heard: the drain ended {drained:?}, the link {received:?}"
        );
    };
    alongside(scenario, deciding).await;
}

/// A call from another silo that finds the mailbox of the silo's ingress
/// full is refused at once, as by a grain whose mailbox is full.
pub async fn calls_to_a_full_ingress_are_refused_at_once<H: Harness>(binding: H::Binding) {
    let (hold, _holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, _running), _sever, deciding) =
        hooked_cluster::<H>(binding.clone(), one_frame(), hold);
    let scenario = async {
        let (left, right) = (&Client::new(&left), &Client::new(&right));
        advertised(&binding, left).await;
        let key = 41;
        assert_eq!(count(left, key).await, Ok(0));
        let mut filling = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut filling).await, Poll::Pending);
        let mut calling = pin!(right.receive_local(LEFT, add_one(key, Kind::Call(7))));
        assert_eq!(
            once(&mut calling).await,
            Poll::Ready(Err(Declined::Busy)),
            "the call waits for room"
        );
        assert_eq!(filling.await, Ok(()));
    };
    alongside(scenario, deciding).await;
}

/// A drain waits for a one-way message a peer refused and the silo is yet
/// to send again.
pub async fn messages_to_send_again_as_a_drain_ends_leave_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    sent_again_before_a_drain_returns::<H>(binding, Kind::Send).await;
}

/// A drain waits for a call of another silo that a peer refused and the
/// silo is yet to send again.
pub async fn calls_to_send_again_as_a_drain_ends_leave_before_it_returns<H: Harness>(
    binding: H::Binding,
) {
    sent_again_before_a_drain_returns::<H>(binding, Kind::Call(7)).await;
}

/// The other silo tells [`RIGHT`] that no silo hosts the grain of a request
/// it sent on, sent as `kind`, because of a drain; it waits to be sent again
/// as the drain of [`RIGHT`] is done with the silo's activations.
pub(crate) async fn sent_again_before_a_drain_returns<H: Harness>(binding: H::Binding, kind: Kind) {
    let config = ClusterConfig::builder().fenced_retry(RETIRING).build();
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, running), sever, deciding) =
        hooked_cluster::<H>(binding.clone(), config, hold);
    let scenario = async {
        let (left, right) = (&Client::new(&left), &Client::new(&right));
        advertised(&binding, left).await;
        let key = 42;
        assert_eq!(count(left, key).await, Ok(0));
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut frame = add_one(key, kind);
        frame.peer = Some(LEFT);
        let declined = Fate::Fenced(Duration::ZERO);
        let mut settling = pin!(right.settle_local(LEFT, frame, declined, Duration::ZERO));
        let _settled_or_waits = once(&mut settling).await;
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let drained = draining.await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert!(drained.is_clean(), "the drain ended {drained:?}");
        assert!(
            settles_at(&binding, left, key, 1).await,
            "the request to send again was lost"
        );
    };
    alongside(scenario, deciding).await;
}

/// A drain waits for a one-way message from another silo that found the
/// mailbox of the silo's ingress full.
pub async fn one_way_frames_beyond_a_full_ingress_leave_before_a_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, running), sever, deciding) =
        hooked_cluster::<H>(binding.clone(), one_frame(), hold);
    let scenario = async {
        let (left, right) = (&Client::new(&left), &Client::new(&right));
        advertised(&binding, left).await;
        let key = 43;
        assert_eq!(count(left, key).await, Ok(0));
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut filling = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut filling).await, Poll::Pending);
        let mut beyond = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut beyond).await, Poll::Pending);
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let drained = draining.await;
        let _decider_gone = <H::Binding as Binding>::Channels::try_send(&sever, ());
        assert!(drained.is_clean(), "the drain ended {drained:?}");
        assert!(
            settles_at(&binding, left, key, 2).await,
            "the message that found the ingress full was lost"
        );
    };
    alongside(scenario, deciding).await;
}

/// The silo's undelivered hooks hear, before a drain returns, of a one-way
/// message a peer declined, although the mailbox of the silo's ingress is
/// full as its link reports it.
pub async fn losses_reported_to_a_full_ingress_are_heard_before_a_drain_returns<H: Harness>(
    binding: H::Binding,
) {
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::ONE);
    let ((left, right, running), _sever, deciding) =
        hooked_cluster::<H>(binding.clone(), one_frame(), hold);
    let scenario = async {
        let (left, right) = (&Client::new(&left), &Client::new(&right));
        advertised(&binding, left).await;
        let key = 44;
        assert_eq!(count(left, key).await, Ok(0));
        let mut draining = pin!(running.drain(DrainConfig::default()));
        let release = <H::Binding as Binding>::Channels::try_recv(&mut holding);
        assert!(release.is_some(), "the drain began without its hook");
        retired(draining.as_mut(), right, key).await;
        let mut filling = pin!(right.receive_local(LEFT, add_one(key, Kind::Send)));
        assert_eq!(once(&mut filling).await, Poll::Pending);
        let declined = add_one(key, Kind::Send);
        let mut settling = pin!(right.settle_local(LEFT, declined, Fate::Declined, Duration::ZERO));
        let _settled_or_waits = once(&mut settling).await;
        if let Some(release) = release {
            let _drain_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
        }
        let drained = draining.await;
        assert!(drained.is_clean(), "the drain ended {drained:?}");
        assert!(
            settles_at(&binding, left, REFUSED, 1).await,
            "no hook heard of the declined message"
        );
    };
    alongside(scenario, deciding).await;
}

/// More frames than an unbounded channel of any harness holds.
pub(crate) const FLOOD: usize = 200;

/// Queue all the frames of peers that the ingress of `silo` has room for, as
/// the silo tells its hooks of a frame it dropped. The silo ignores them.
pub(crate) fn flood<B: Binding>(silo: &SiloHandle<Kit<B>>, _: &Undeliverable<KitPeer>) {
    for _ in 0..FLOOD {
        let frame = add_one(0, Kind::NoReply(u64::MAX, CallError::NoReply));
        let client = Client::new(silo);
        let mut filling = pin!(client.receive_local(LEFT, frame));
        let _queued = filling
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
    }
}

/// The outcome of a request the silo gives up reaches the grain it is for,
/// although peers sent the silo's ingress, which takes it there, more than
/// it has room for.
pub async fn outcomes_meeting_a_full_ingress_are_not_lost<H: Harness>(binding: H::Binding) {
    let ((left, right, _running), _sever, deciding) = severable_cluster_with::<H>(
        binding.clone(),
        Cut::Refusing,
        one_frame(),
        Tuning::LOOSE,
        Some(Ear::Hook(flood)),
    );
    let scenario = async {
        let (left, right) = (&Client::new(&left), &Client::new(&right));
        advertised(&binding, left).await;
        let (key, asker) = (45, 46);
        assert_eq!(count(left, asker).await, Ok(0));
        let add = Fingerprint::message::<Add>();
        let mut unreadable = raw::<CounterApi>(key, add, Kind::Send, Vec::new());
        unreadable.continuation = Some(reported_to(asker, key));
        assert_eq!(right.receive_local(LEFT, unreadable).await, Ok(()));
        let heard = eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, asker, LastReport).await
                == Ok(Some(Err(CallError::Refused(Refusal::Other))))
        });
        assert!(heard.await, "the grain never heard that its request failed");
    };
    alongside(scenario, deciding).await;
}

/// The messages a suite silo gives up, as it tells the test of them.
pub(crate) type Told<B> = <<B as Binding>::Channels as Channels>::Receiver<Undeliverable<KitPeer>>;

/// What a silo tells of the next message it gives up.
pub(crate) async fn told<B: Binding>(binding: &B, hearing: &mut Told<B>) -> Undeliverable<KitPeer> {
    let next = <B::Channels as Channels>::recv(hearing);
    let lost = in_time(binding, "hearing of the message given up", next).await;
    let Some(lost) = lost else {
        unreachable!("the silo keeps the sender");
    };
    lost
}

/// How long the busy turn of [`fill_up`] runs: several times as long as
/// anything waits for room behind it.
pub(crate) const BUSY_FOR: Duration = RESPONSE_TIMEOUT.saturating_mul(8);

/// Keep counter [`HELD`] in a turn that runs for [`BUSY_FOR`], with its
/// mailbox of one full.
pub(crate) async fn fill_up<B: Binding + SpawnLocal>(client: &Client<Kit<B>>) {
    let held = GrainId::<CounterApi>::new(HELD);
    let busy = Busy { duration: BUSY_FOR };
    assert!(client.post_local(&held, busy).await.is_ok());
    // Queued once the grain took the busy message out of its mailbox.
    assert!(client.post_local(&held, Add(1)).await.is_ok());
}

/// A silo without a network, telling the test what it gives up, whose
/// counters' mailboxes hold one message and whose items are offered once.
pub(crate) fn lone_hearing<B: Binding + SpawnLocal>(binding: B) -> (SiloHandle<Kit<B>>, Told<B>) {
    let (ear, hearing) = <B::Channels as Channels>::channel(Capacity::Unbounded);
    let config = SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .delivery_retry_every(Duration::from_millis(10))
        .delivery_attempts(Capacity::ONE)
        .build();
    let (silo, _running) = Kit::assembled(
        binding,
        HostConfig::builder().mailbox(Capacity::ONE).build(),
        HostConfig::default(),
        HostConfig::default(),
        (None, config, Some(Ear::Told(ear))),
    );
    (silo, hearing)
}
