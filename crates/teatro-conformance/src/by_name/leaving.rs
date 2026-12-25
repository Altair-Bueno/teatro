//! Grains that move, retire or drain while messages are sent to them by name.

use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::join3;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;

use super::Add;
use super::Binding;
use super::CALLER;
use super::CallError;
use super::Duration;
use super::Fingerprint;
use super::GrainId;
use super::HOLDER;
use super::Harness;
use super::KEY;
use super::LEFT;
use super::NoteApi;
use super::Occupy;
use super::PATIENCE;
use super::RETRY;
use super::RIGHT;
use super::Rig;
use super::Site;
use super::SpawnLocal;
use super::THIRD;
use super::TillApi;
use super::Town;
use super::Vec;
use super::Verdict;
use super::counter_key;
use super::ended_within;
use super::heard;
use super::pin;
use super::runs;
use super::sent_by;
use super::to;
use crate::Hang;

/// After how long without a message the notes of these scenarios retire.
const IDLE: Duration = Duration::from_millis(100);

/// How long the drain of a stop may take.
const WINDOW: DrainConfig = DrainConfig { window: Some(IDLE) };

/// Calls and one-way messages sent while the note keeps retiring run at most
/// once, and each is answered, or its sender is told.
pub async fn by_name_messages_across_idle_ends_run_at_most_once<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    town.idle = Some(IDLE);
    town.location_ttl = IDLE / 4;
    let holder = town.start(RIGHT, HOLDER).await;
    let _other = town.start(THIRD, HOLDER).await;
    let caller = town.start(LEFT, CALLER).await;
    town.advertised(&caller, &[RIGHT, THIRD]).await;
    town.activate(&holder).await;
    let mut calls = Vec::new();
    let mut posts = Vec::new();
    let pauses = [IDLE, IDLE * 2, IDLE / 3].into_iter().cycle();
    for (item, pause) in (1..=18).zip(pauses) {
        town.binding.sleep(pause).await;
        if item % 2 == 0 {
            calls.push((item, caller.call(KEY, item).await));
        } else {
            posts.push((item, caller.post(KEY, item).await));
        }
    }
    town.settle().await;
    let turns = town.turns();
    for (item, answer) in calls {
        let ran = runs(&turns, item);
        match answer {
            Ok(said) => assert_eq!((said, ran), (item, 1), "{turns:?}"),
            Err(CallError::NoReply) => assert!(ran <= 1, "{item} ran twice: {turns:?}"),
            Err(CallError::Refused(_)) => assert_eq!(ran, 0, "{item} was refused, and ran"),
        }
    }
    let mut unrun = 0;
    for (item, posted) in posts {
        let ran = runs(&turns, item);
        assert!(ran <= 1, "{item} ran twice: {turns:?}");
        unrun += usize::from(posted.is_ok() && ran == 0);
    }
    let losses = town.losses();
    assert!(unrun <= losses.len(), "{unrun} lost in silence: {losses:?}");
    let sent = sent_by(&caller.log().await, LEFT);
    assert!(sent.iter().any(|sent| matches!(sent, Verdict::To { .. })));
    assert!(
        sent.contains(&Verdict::Nobody),
        "no idle end was met: {sent:?}"
    );
}

/// A frame that reaches a silo the grain left goes on to its new holder, and
/// runs there once.
pub async fn by_name_messages_follow_a_grain_that_moved<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    town.idle = Some(IDLE);
    let before = town.start(RIGHT, HOLDER).await;
    let after = town.start(THIRD, HOLDER).await;
    let caller = town.start(LEFT, CALLER).await;
    town.advertised(&caller, &[RIGHT, THIRD]).await;
    town.activate(&before).await;
    town.binding.sleep(IDLE * 3).await;
    town.released(&caller).await;
    town.listening(&caller, &[]).await;
    assert_eq!(after.call(KEY, 0).await, Ok(0));
    town.listening(&caller, &[THIRD]).await;
    town.forget(&caller).await;
    let note = Fingerprint::interface::<NoteApi>();
    caller.rig(Rig::Linger(RIGHT, note, counter_key(KEY))).await;
    caller.rig(Rig::Aim(RIGHT)).await;
    assert_eq!(caller.call(KEY, 1).await, Ok(1));
    let log = caller.log().await;
    assert_eq!(sent_by(&log, LEFT).first(), Some(&to(RIGHT)), "{log:?}");
    assert_eq!(town.turns(), [(THIRD, 1)]);
    assert_eq!(town.losses(), []);
}

/// Messages sent by name while the holder drains all run once, and the holder
/// no longer listens once it is drained.
pub async fn by_name_drains_of_a_holder_lose_no_message<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    // The first silo keeps what the silos share, and so is not drained.
    let staying = town.start(THIRD, HOLDER).await;
    let leaving = town.start(RIGHT, HOLDER).await;
    let caller = town.start(LEFT, CALLER).await;
    town.advertised(&caller, &[RIGHT, THIRD]).await;
    town.activate(&leaving).await;
    let calls = join_all((1..=4).map(|item| caller.call(KEY, item)));
    let posts = join_all((5..=8).map(|item| caller.post(KEY, item)));
    let draining = leaving.running.drain(DrainConfig::default());
    let (drained, (calls, posts)) = join(draining, join(calls, posts)).await;
    assert!(drained.is_clean(), "the drain ended {drained:?}");
    assert_eq!(calls, [Ok(1), Ok(2), Ok(3), Ok(4)]);
    assert!(posts.iter().all(Result::is_ok), "{posts:?}");
    town.settle().await;
    let turns = town.turns();
    for item in 1..=8 {
        assert_eq!(runs(&turns, item), 1, "item {item}: {turns:?}");
    }
    assert_eq!(town.losses(), []);
    assert!(!staying.listeners::<NoteApi>().await.contains(&RIGHT));
    let log = caller.log().await;
    assert!(!sent_by(&log, LEFT).is_empty(), "nothing was sent by name");
}

/// A drain of the holder waits until the reply of a call that came by name
/// left.
pub async fn by_name_drains_of_a_holder_wait_for_the_replies_of_calls<H: Harness>(
    binding: H::Binding,
) {
    let mut town = Town::new::<H>(binding);
    let caller = town.start(LEFT, CALLER).await;
    let holder = town.start(RIGHT, HOLDER).await;
    town.advertised(&caller, &[RIGHT]).await;
    town.activate(&holder).await;
    let note = GrainId::<NoteApi>::new(KEY);
    let Ok(asked) = caller.client.request_local(&note, Occupy).await else {
        unreachable!("the call was handed back");
    };
    let release = heard(&town.binding, &mut town.busy.1).await;
    let log = caller.log().await;
    assert_eq!(sent_by(&log, LEFT), [to(RIGHT)], "not sent by name");
    let mut draining = pin!(holder.running.drain(DrainConfig::default()));
    let early = ended_within(&town.binding, IDLE, &mut draining).await;
    assert!(early.is_none(), "the drain did not wait: {early:?}");
    drop(release);
    assert_eq!(asked.reply().await, Ok(()));
    let drained = draining.await;
    assert!(drained.is_clean(), "the drain ended {drained:?}");
}

/// A sender that drains waits until a frame it sent by name is settled, and
/// loses nothing: the message runs once.
pub async fn by_name_drains_of_a_sender_lose_no_message_on_its_way<H: Harness>(
    binding: H::Binding,
) {
    let mut town = Town::new::<H>(binding);
    let holder = town.start(RIGHT, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT]).await;
    town.activate(&holder).await;
    holder.rig(Rig::HoldReceipts(true)).await;
    let posting = sender.post(KEY, 1);
    let draining = async {
        let receipt = heard(&town.binding, &mut town.held.1).await;
        let mut draining = pin!(sender.running.drain(DrainConfig::default()));
        let early = ended_within(&town.binding, IDLE, &mut draining).await;
        assert!(early.is_none(), "the drain did not wait: {early:?}");
        drop(receipt);
        draining.await
    };
    let (posted, drained) = join(posting, draining).await;
    assert_eq!(posted, Ok(()));
    assert!(drained.is_clean(), "the drain ended {drained:?}");
    town.settle().await;
    assert_eq!(town.turns(), [(RIGHT, 1)]);
    assert_eq!(town.losses(), []);
    let log = holder.log().await;
    let held = Verdict::To {
        peer: RIGHT,
        held: true,
    };
    assert_eq!(sent_by(&log, LEFT), [held]);
}

/// Nothing listens for a pool, even on silos that route it over their grain
/// link: its messages find nobody by name and arrive through the directory.
pub async fn by_name_pools_are_found_through_the_directory<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    let _one = town.start(RIGHT, HOLDER).await;
    let _other = town.start(THIRD, HOLDER).await;
    let caller = town.start(LEFT, CALLER).await;
    town.advertised(&caller, &[RIGHT, THIRD]).await;
    town.forget(&caller).await;
    for item in 1..=4 {
        assert_eq!(caller.post_till(item).await, Ok(()));
        town.binding.sleep(RETRY).await;
    }
    town.settle().await;
    let turns = town.turns();
    for item in 1..=4 {
        assert_eq!(runs(&turns, item), 1, "item {item}: {turns:?}");
    }
    assert_eq!(town.losses(), []);
    assert_eq!(town.lookups(&caller), 1, "the location was not remembered");
    assert_eq!(sent_by(&caller.log().await, LEFT), [Verdict::Nobody]);
    assert_eq!(caller.listeners::<TillApi>().await, []);
}

/// A silo that stops while nobody has said how its frames by name fared does
/// not wait for the link to give up on them: the caller hears that it gets no
/// reply, and the report that the stop was cut short. The grain runs each
/// message once, as nothing is sent again.
pub async fn by_name_stops_of_a_sender_end_its_frames_under_way<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    let holder = town.start(RIGHT, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT]).await;
    town.activate(&holder).await;
    let note = GrainId::<NoteApi>::new(KEY);
    let occupied = holder.client.post_local(&note, Occupy).await;
    assert!(occupied.is_ok(), "the note was not occupied");
    let release = heard(&town.binding, &mut town.busy.1).await;
    holder.rig(Rig::HoldReceipts(true)).await;
    let (called, drained, sent) = stopped(&town, &holder, sender, PATIENCE / 2).await;
    assert_eq!(called, Err(CallError::NoReply));
    assert!(drained.cut_short, "the stop hid a loss: {drained:?}");
    let held = Verdict::To {
        peer: RIGHT,
        held: true,
    };
    assert_eq!(sent, [held; 2]);
    drop(release);
    town.settle().await;
    assert_eq!(sent_by(&holder.log().await, LEFT), []);
    let turns = town.turns();
    assert_eq!((runs(&turns, 1), runs(&turns, 2)), (1, 1), "{turns:?}");
}

/// A silo also stops while its directory does not answer where the grain lives
/// that nobody listens for: the frames had come back from the link. Such a
/// directory holds up any stop for one response timeout, so the call and the
/// lookups run out of time first. The caller hears that it gets no reply, the
/// stop ends all the same, and nothing is sent again or runs.
pub async fn by_name_stops_of_a_sender_end_its_frames_on_their_way_back<H: Harness>(
    binding: H::Binding,
) {
    let mut town = Town::new::<H>(binding);
    let holder = town.start(RIGHT, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT]).await;
    holder.directory(Hang(LEFT)).await;
    // The directory hangs once it leaves a renewal unanswered.
    town.binding.sleep(town.cluster.renew_every).await;
    let (called, drained, sent) = stopped(&town, &holder, sender, PATIENCE * 2).await;
    assert_eq!(called, Err(CallError::NoReply));
    assert!(drained.cut_short, "the stop hid a loss: {drained:?}");
    assert_eq!(sent, [Verdict::Nobody; 2]);
    town.settle().await;
    assert_eq!(sent_by(&holder.log().await, LEFT), []);
    assert_eq!(town.turns(), []);
}

/// Have `sender` call the note and post to it, and stop it once both frames
/// left by name: what the caller hears, what the stop reports, and where the
/// frames went. All of it must end within `limit`. The silo `other` goes on.
async fn stopped<B: Binding + SpawnLocal + Clone>(
    town: &Town<B>,
    other: &Site<B>,
    sender: Site<B>,
    limit: Duration,
) -> (Result<u32, CallError>, Drained, Vec<Verdict>) {
    let Site {
        client, running, ..
    } = sender;
    let note = GrainId::<NoteApi>::new(KEY);
    let calling = async {
        match client.request_local(&note, Add(1)).await {
            Ok(asked) => asked.reply().await,
            Err(undelivered) => Err(undelivered.error()),
        }
    };
    let posting = async {
        let _taken_or_back = client.post_local(&note, Add(2)).await;
    };
    let stopping = async {
        let mut sent = Vec::new();
        while sent.len() < 2 {
            town.binding.sleep(RETRY / 10).await;
            sent.extend(sent_by(&other.log().await, LEFT));
        }
        town.binding.sleep(RETRY).await;
        (running.stop(WINDOW).await, sent)
    };
    let ended = join3(calling, posting, stopping);
    let Some((called, (), (drained, sent))) = ended_within(&town.binding, limit, ended).await
    else {
        unreachable!("somebody waits although the silo stopped");
    };
    (called, drained, sent)
}
