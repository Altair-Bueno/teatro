//! Scenarios for what a drain tells of messages that virtual grains lost
//! while it ran, and of the turns they lost: whichever drain gave them up,
//! and also when none did.

use alloc::vec::Vec;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join3;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Continuation;
use teatro::system::Kind;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Wanted;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Fired;
use teatro_silo::Running;

use super::Add;
use super::CONFLICTING;
use super::CounterApi;
use super::CounterReminders;
use super::FENCE_MARGIN;
use super::HELD;
use super::Harness;
use super::Kit;
use super::KitPeer;
use super::LEFT;
use super::LOOKED_UP;
use super::Note;
use super::Pair;
use super::Reported;
use super::Role;
use super::SaveGate;
use super::Tuning;
use super::UNREADABLE;
use super::UNSAVABLE;
use super::add_one;
use super::advertised;
use super::ask;
use super::count;
use super::counter_key;
use super::directory;
use super::eventually;
use super::fenced_config;
use super::raw;
use super::reply;
use super::steered_cluster;

pub(crate) mod heard;

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;
type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// What a drain reports that gave a message up.
const GAVE_UP: Drained = Drained {
    cut_short: true,
    unsaved: 0,
    unfinished: 0,
    unwoken: 0,
    kept: 0,
};

/// A silo that drains while the counters' store holds the saves of counter
/// [`HELD`], and with them everything asked of the store after.
struct Dock<B: Binding> {
    left: Client<Kit<B>>,
    right: Client<Kit<B>>,
    running: Running<Kit<B>>,
    entering: Receiver<B, u32>,
    release: Sender<B, ()>,
}

/// The silo that drains, beside one of role `left`, whose links hold every
/// frame of its at `hold`, when given.
fn dock<H: Harness>(
    binding: &H::Binding,
    left: Role,
    hold: Option<super::KitHold<H::Binding>>,
) -> Dock<H::Binding> {
    searching_dock::<H>(binding, left, hold, None)
}

/// [`dock`], the silo that drains having its lookups of counter [`LOOKED_UP`]
/// wait at `lookups`, when given.
fn searching_dock<H: Harness>(
    binding: &H::Binding,
    left: Role,
    hold: Option<super::KitHold<H::Binding>>,
    lookups: Option<SaveGate<H::Binding>>,
) -> Dock<H::Binding> {
    let (entered, entering) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let saves = SaveGate {
        entered,
        release: released,
    };
    let tuning = Tuning {
        defer_turns: Capacity::from_const(100),
        ..Tuning::LOOSE
    };
    let (left, right, running): Pair<H::Binding> = steered_cluster::<H>(
        binding.clone(),
        (left, Role::Host),
        None,
        fenced_config(FENCE_MARGIN),
        tuning,
        (Some(saves), (None, hold), None, lookups, None),
    );
    Dock {
        left: Client::new(left),
        right: Client::new(right),
        running,
        entering,
        release,
    }
}

impl<B: Binding + teatro_silo::SpawnLocal> Dock<B> {
    /// Have counter [`HELD`] of the silo defer a turn, which it saves as it
    /// retires.
    async fn note(&self) {
        let noted = ask::<_, CounterApi, _>(self.right, HELD, Note { n: 1 }).await;
        assert_eq!(noted, Ok(1));
    }

    /// Post `posts` one-way messages to counter `key` of the silo.
    async fn post(&self, key: u32, posts: u32) {
        for _ in 0..posts {
            let posted = self
                .right
                .post_local(&GrainId::<CounterApi>::new(key), Add(1));
            assert!(posted.await.is_ok(), "a message was refused at once");
        }
    }
}

/// Wait until the store, which tells `entering`, holds a save of counter
/// [`HELD`].
async fn saving<B: Binding>(entering: &mut Receiver<B, u32>) {
    let saving = B::Channels::recv(entering).await;
    assert_eq!(saving, Some(HELD), "the store never held a save");
}

/// Two drains that run at once both say that they were cut short when a
/// message taken in for a retiring grain is given up, as no other silo hosts
/// it, whichever of them was handing it on.
pub async fn drains_at_once_both_tell_of_a_message_given_up<H: Harness>(binding: H::Binding) {
    let mut dock = dock::<H>(&binding, Role::Remote, None);
    dock.note().await;
    let mut first = pin!(dock.running.drain(DrainConfig::default()));
    drain_until(&mut first, saving::<H::Binding>(&mut dock.entering)).await;
    let (first, second, ()) = join3(first, dock.running.drain(DrainConfig::default()), async {
        let grain = GrainId::<CounterApi>::new(HELD);
        assert!(dock.right.post_local(&grain, Add(1)).await.is_ok());
        let _store_gone = <H::Binding as Binding>::Channels::try_send(&dock.release, ());
    })
    .await;
    assert_eq!((first, second), (GAVE_UP, GAVE_UP));
}

/// A drain that begins while an earlier one hands on a message taken in for a
/// retired grain waits until that is over, and says that it was cut short when
/// the message is given up.
pub async fn drains_wait_for_what_an_earlier_one_hands_on<H: Harness>(binding: H::Binding) {
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let mut dock = dock::<H>(&binding, Role::Host, Some(hold));
    advertised(&binding, dock.left).await;
    dock.note().await;
    let mut first = pin!(dock.running.drain(DrainConfig::default()));
    let taken_in = pin!(async {
        saving::<H::Binding>(&mut dock.entering).await;
        let grain = GrainId::<CounterApi>::new(HELD);
        assert!(dock.right.post_local(&grain, Add(1)).await.is_ok());
        let _store_gone = <H::Binding as Binding>::Channels::try_send(&dock.release, ());
        <H::Binding as Binding>::Channels::recv(&mut holding).await
    });
    let Either::Right((crossing, _)) = select(first.as_mut(), taken_in).await else {
        unreachable!("the link holds the message that the drain hands on");
    };
    assert!(crossing.is_some(), "no message crossed");
    let (first, second, ()) = join3(first, dock.running.drain(DrainConfig::default()), async {
        // The link never says what became of the message.
        drop(crossing);
    })
    .await;
    assert_eq!((first, second), (GAVE_UP, GAVE_UP));
}

/// Two drains that run at once both end cleanly when nothing is lost,
/// although one hands a message on for a retiring grain: it runs once on the
/// grain's next silo.
pub async fn drains_at_once_that_lose_nothing_end_cleanly<H: Harness>(binding: H::Binding) {
    let mut dock = dock::<H>(&binding, Role::Host, None);
    advertised(&binding, dock.left).await;
    dock.note().await;
    let mut first = pin!(dock.running.drain(DrainConfig::default()));
    drain_until(&mut first, saving::<H::Binding>(&mut dock.entering)).await;
    let (first, second, ()) = join3(first, dock.running.drain(DrainConfig::default()), async {
        let grain = GrainId::<CounterApi>::new(HELD);
        assert!(dock.right.post_local(&grain, Add(1)).await.is_ok());
        // Nothing waits at the store any more.
        drop(dock.release);
    })
    .await;
    let clean = Drained::default();
    assert_eq!((first, second), (clean, clean));
    assert_eq!(count(dock.left, HELD).await, Ok(2));
}

/// A drain without a window waits for a running turn also when the window of
/// an earlier one passes meanwhile, which ends that one alone.
pub async fn drains_outwait_the_window_of_an_earlier_one<H: Harness>(binding: H::Binding) {
    let mut dock = dock::<H>(&binding, Role::Remote, None);
    let grain = GrainId::<CounterApi>::new(HELD);
    let held = dock.right.request_local(&grain, Add(1)).await.ok();
    saving::<H::Binding>(&mut dock.entering).await;
    let window = DrainConfig {
        window: Some(FENCE_MARGIN),
    };
    let first = pin!(dock.running.drain(window));
    let second = pin!(dock.running.drain(DrainConfig::default()));
    let Either::Left((first, second)) = select(first, second).await else {
        unreachable!("the second drain left a running turn behind");
    };
    assert!(first.cut_short, "a turn outlasted the window: {first:?}");
    let more = pin!(binding.sleep(FENCE_MARGIN));
    let Either::Right(((), second)) = select(second, more).await else {
        unreachable!("the second drain left a running turn behind");
    };
    drop(dock.release);
    let (_fenced, second) = join(reply(held), second).await;
    assert_eq!(second, Drained::default(), "the turn was all there was");
}

/// A peer's one-way message that waits for the directory as the window of a
/// drain passes waits on while another drain without a window does, and runs
/// on the silo that holds its grain: that drain ends cleanly.
pub async fn drains_outwait_the_lookups_an_earlier_one_leaves<H: Harness>(binding: H::Binding) {
    let (entered, mut looking) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (found, release) = <H::Binding as Binding>::Channels::channel::<()>(Capacity::Unbounded);
    let lookups = SaveGate { entered, release };
    let mut dock = searching_dock::<H>(&binding, Role::Host, None, Some(lookups));
    let there = ask::<_, CounterApi, _>(dock.left, LOOKED_UP, Add(4)).await;
    assert_eq!(there, Ok(4));
    dock.note().await;
    let mut second = pin!(dock.running.drain(DrainConfig::default()));
    drain_until(&mut second, saving::<H::Binding>(&mut dock.entering)).await;
    {
        // The link breaks before the silo answers it, so that nobody but the
        // silo knows what becomes of the message.
        let message = add_one(LOOKED_UP, Kind::Send);
        let received = pin!(dock.right.receive_local(LEFT, message));
        let looked_up = pin!(<H::Binding as Binding>::Channels::recv(&mut looking));
        drain_until(&mut second, async {
            let Either::Right((key, _)) = select(received, looked_up).await else {
                unreachable!("the silo took the message in before the lookup");
            };
            assert_eq!(key, Some(LOOKED_UP));
        })
        .await;
    }
    let window = DrainConfig {
        window: Some(FENCE_MARGIN),
    };
    let first = pin!(dock.running.drain(window));
    let Either::Left((first, second)) = select(first, second).await else {
        unreachable!("the second drain left a message behind");
    };
    assert!(first.cut_short, "a lookup outlasted the window: {first:?}");
    drop((found, dock.release));
    assert_eq!(second.await, Drained::default());
    assert_eq!(count(dock.left, LOOKED_UP).await, Ok(5));
}

/// A drain tells of deferred turns lost between the call that began it and the
/// first poll of its future.
pub async fn drains_tell_of_turns_lost_before_their_first_poll<H: Harness>(binding: H::Binding) {
    let dock = dock::<H>(&binding, Role::Host, None);
    drop(dock.release);
    assert_eq!(count(dock.right, CONFLICTING).await, Ok(0));
    let noted = ask::<_, CounterApi, _>(dock.right, CONFLICTING, Note { n: 1 }).await;
    assert_eq!(noted, Ok(1));
    let drain = dock.running.drain(DrainConfig::default());
    let refused = ask::<_, CounterApi, _>(dock.right, CONFLICTING, Add(1)).await;
    assert_eq!(refused, Err(CallError::NoReply));
    // The next activation starts only after the last one told of its loss.
    assert_eq!(count(dock.right, CONFLICTING).await, Ok(0));
    let lost = Drained {
        unsaved: 1,
        ..Drained::default()
    };
    assert_eq!(drain.await, lost);
}

/// Drain the only silo that hosts counters once `send` sent it messages while
/// the store was busy, and tell how that ended.
async fn drained_behind_a_busy_store<H: Harness>(
    binding: &H::Binding,
    prepare: impl AsyncFnOnce(Client<Kit<H::Binding>>),
    send: impl AsyncFnOnce(&Dock<H::Binding>),
) -> Drained {
    let mut dock = dock::<H>(binding, Role::Remote, None);
    prepare(dock.right).await;
    let grain = GrainId::<CounterApi>::new(HELD);
    let held = dock.right.request_local(&grain, Add(1)).await.ok();
    saving::<H::Binding>(&mut dock.entering).await;
    send(&dock).await;
    let (drained, ()) = join(dock.running.drain(DrainConfig::default()), async {
        drop(dock.release);
    })
    .await;
    assert_eq!(reply(held).await, Ok(1));
    drained
}

/// A drain during which the store refuses a save, which ends the activation,
/// says that it was cut short when a message queued behind that turn is given
/// up, as no other silo hosts the grain.
pub async fn drains_tell_of_messages_behind_a_refused_save<H: Harness>(binding: H::Binding) {
    let started = async |client| assert_eq!(count(client, CONFLICTING).await, Ok(0));
    let post = async |dock: &Dock<H::Binding>| dock.post(CONFLICTING, 2).await;
    let drained = drained_behind_a_busy_store::<H>(&binding, started, post).await;
    assert_eq!(drained, GAVE_UP);
}

/// A drain says that it was cut short when a grain activated just before it
/// cannot be loaded, and its message is given up.
pub async fn drains_tell_of_messages_to_a_grain_that_does_not_load<H: Harness>(
    binding: H::Binding,
) {
    let nothing = async |_| {};
    let post = async |dock: &Dock<H::Binding>| dock.post(UNREADABLE, 1).await;
    let drained = drained_behind_a_busy_store::<H>(&binding, nothing, post).await;
    assert_eq!(drained, GAVE_UP);
}

/// A firing and an acknowledgement in the place of that message are no loss:
/// the drain ends cleanly.
pub async fn drains_do_not_tell_of_firings_for_a_grain_that_does_not_load<H: Harness>(
    binding: H::Binding,
) {
    let nothing = async |_| {};
    let fire = async |dock: &Dock<H::Binding>| {
        let mut firing = add_one(UNREADABLE, Kind::Send);
        firing.continuation = Some(Continuation {
            interface: Fingerprint::interface::<CounterReminders>(),
            version: 1,
            key: counter_key(UNREADABLE),
            message: Fingerprint::message::<Fired>(),
            wanted: Wanted::Acknowledgement,
            context: Vec::new(),
        });
        let received = dock.right.receive_local(LEFT, firing).await;
        assert_eq!(received, Ok(()), "the ingress refused the firing");
        let reported = Fingerprint::message::<Reported>();
        let refused = Kind::NoOutcome(CallError::Refused(Refusal::Other));
        let mut outcome = raw::<CounterApi>(UNREADABLE, reported, refused, Vec::new());
        outcome.continuation = Some(Continuation {
            interface: Fingerprint::interface::<CounterApi>(),
            version: 1,
            key: counter_key(UNREADABLE),
            message: reported,
            wanted: Wanted::Acknowledgement,
            context: 1_u32.to_le_bytes().to_vec(),
        });
        let received = dock.right.receive_local(LEFT, outcome).await;
        assert_eq!(received, Ok(()), "the ingress refused the outcome");
    };
    let drained = drained_behind_a_busy_store::<H>(&binding, nothing, fire).await;
    assert_eq!(drained, Drained::default());
}

/// A drain says that it was cut short when the store refuses the `Activated`
/// turn of a grain activated just before it, and its message is given up.
pub async fn drains_tell_of_messages_to_a_grain_whose_first_save_is_refused<H: Harness>(
    binding: H::Binding,
) {
    let nothing = async |_| {};
    let post = async |dock: &Dock<H::Binding>| dock.post(UNSAVABLE, 1).await;
    let drained = drained_behind_a_busy_store::<H>(&binding, nothing, post).await;
    assert_eq!(drained, GAVE_UP);
}

/// A drain ends cleanly although a message was given up before it began.
pub async fn drains_do_not_tell_of_messages_given_up_before_them<H: Harness>(binding: H::Binding) {
    let dock = dock::<H>(&binding, Role::Remote, None);
    let lost = ask::<_, CounterApi, _>(dock.right, UNREADABLE, Add(1)).await;
    assert!(lost.is_err(), "the grain was loaded: {lost:?}");
    // A drain counts a loss at the instant it begins, as it cannot tell which
    // came first. A paused clock moves only when something sleeps, and nothing
    // that happens here does, so this puts the loss before the drain.
    binding.sleep(Duration::from_millis(5)).await;
    let drained = dock.running.drain(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
}

/// The first of the counters of the scenarios below, and how many there are:
/// more than a channel of a binding that bounds them all may hold.
const FLEET: u32 = 5000;
const SHIPS: u32 = 12;

/// The counter after the fleet, which is asked nothing as the silo drains.
const IDLE: u32 = FLEET + SHIPS;

/// Poll `drain` until `ready`, and then no more.
async fn drain_until(drain: &mut (impl Future<Output = Drained> + Unpin), ready: impl Future) {
    let Either::Right(_) = select(drain, pin!(ready)).await else {
        unreachable!("the drain waits for what is not over");
    };
}

/// Wait until the directory names `next` for counter `key`: its claim is
/// released once its activator heard that its activation ended.
async fn left_the_silo<B: Binding>(
    binding: &B,
    client: Client<Kit<B>>,
    key: u32,
    next: &Located<KitPeer>,
) {
    let interface = Fingerprint::interface::<CounterApi>();
    let left = eventually(binding, || async move {
        let locate = Locate::new(interface, 1, counter_key(key));
        directory(client, locate).await.as_ref() == Ok(next)
    });
    assert!(left.await, "counter {key} never left the silo");
}

/// Wait until every counter of the fleet [left the silo](left_the_silo).
async fn fleet_left<B: Binding>(binding: &B, client: Client<Kit<B>>, next: &Located<KitPeer>) {
    for key in FLEET..IDLE {
        left_the_silo(binding, client, key, next).await;
    }
}

/// A drain hands on what it took in for more retiring grains than a channel
/// holds, when all of them ended before it looked: every message runs once on
/// the grain's next silo, and the drain ends cleanly.
pub async fn drains_hand_on_for_more_grains_than_a_channel_holds<H: Harness>(binding: H::Binding) {
    let mut dock = dock::<H>(&binding, Role::Host, None);
    advertised(&binding, dock.left).await;
    for key in FLEET..=IDLE {
        assert_eq!(count(dock.right, key).await, Ok(0));
    }
    dock.post(HELD, 1).await;
    saving::<H::Binding>(&mut dock.entering).await;
    for key in FLEET..IDLE {
        dock.post(key, 1).await;
    }
    let mut drain = pin!(dock.running.drain(DrainConfig::default()));
    drain_until(&mut drain, async {
        // Once the idle counter left, the activator knows of the drain, and
        // the others still run the turn that the store holds.
        left_the_silo(&binding, dock.left, IDLE, &Located::At(LEFT)).await;
        for key in FLEET..IDLE {
            dock.post(key, 1).await;
        }
    })
    .await;
    drop(dock.release);
    fleet_left(&binding, dock.left, &Located::At(LEFT)).await;
    assert_eq!(drain.await, Drained::default());
    for key in FLEET..IDLE {
        assert_eq!(count(dock.left, key).await, Ok(2), "counter {key}");
    }
}

/// A drain counts every activation that lost the turns it deferred, more than
/// a channel holds, also when all of them ended before it looked.
pub async fn drains_count_more_unsaved_grains_than_a_channel_holds<H: Harness>(
    binding: H::Binding,
) {
    let dock = dock::<H>(&binding, Role::Remote, None);
    for key in FLEET..IDLE {
        let noted = ask::<_, CounterApi, _>(dock.right, key, Note { n: 1 }).await;
        assert_eq!(noted, Ok(1));
    }
    let mut drain = pin!(dock.running.drain(DrainConfig::default()));
    // The claims lapsed already, so no save counts any more.
    drain_until(&mut drain, async { dock.running.fencer().fence() }).await;
    fleet_left(&binding, dock.left, &Located::Draining).await;
    let drained = drain.await;
    assert_eq!(u32::try_from(drained.unsaved), Ok(SHIPS), "{drained:?}");
}
