//! Silos and frames that fail while messages are sent by name.

use futures_util::future::join;
use teatro::system::Fate;

use super::Binding;
use super::CALLER;
use super::CallError;
use super::Capacity;
use super::Duration;
use super::GrainId;
use super::HOLDER;
use super::Harness;
use super::KEY;
use super::LEFT;
use super::Loss;
use super::NoteApi;
use super::Occupy;
use super::PATIENCE;
use super::RETRY;
use super::RIGHT;
use super::Rig;
use super::Seen;
use super::Site;
use super::SpawnLocal;
use super::THIRD;
use super::Town;
use super::Verdict;
use super::ended_within;
use super::heard;
use super::sent_by;
use super::to;
use crate::FENCE_MARGIN;
use crate::Hang;
use crate::Lapse;
use crate::fenced_config;

/// A fenced silo that is still listened for gives the frame back, and its
/// sender sends it again once the claims lapsed: it runs once, elsewhere.
pub async fn by_name_fenced_holders_decline_until_their_claims_lapse<H: Harness>(
    binding: H::Binding,
) {
    let mut town = Town::new::<H>(binding);
    town.cluster = fenced_config(FENCE_MARGIN);
    let other = town.start(THIRD, HOLDER).await;
    let fenced = town.start(RIGHT, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT, THIRD]).await;
    town.activate(&fenced).await;
    other.rig(Rig::Delay(true)).await;
    other.directory(Hang(RIGHT)).await;
    fenced.running.fencer().fence();
    let binding = town.binding.clone();
    let posting = sender.post(KEY, 1);
    let lapsing = async {
        let mut declined = false;
        while !declined {
            declined = sender.log().await.iter().any(|seen| {
                matches!(
                    seen,
                    Seen::Settled {
                        from: LEFT,
                        by: Some(RIGHT),
                        fate: Fate::Fenced(_),
                    }
                )
            });
            town.binding.sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(town.turns(), [], "a fenced silo ran it");
        other.directory(Lapse(RIGHT)).await;
        other.rig(Rig::Delay(false)).await;
    };
    let waited = ended_within(&binding, PATIENCE, join(posting, lapsing)).await;
    let Some((posted, ())) = waited else {
        unreachable!("no frame was given back for the fence");
    };
    assert_eq!(posted, Ok(()));
    town.settle().await;
    assert_eq!(town.turns(), [(THIRD, 1)]);
    assert_eq!(town.losses(), []);
}

/// Have `successor` take over the note of `hung`, which stays listened for.
async fn take_over<B: Binding + SpawnLocal + Clone>(
    town: &mut Town<B>,
    hung: &Site<B>,
    successor: &Site<B>,
) {
    successor.rig(Rig::Hush(hung.me)).await;
    successor.directory(Hang(hung.me)).await;
    successor.directory(Lapse(hung.me)).await;
    // Its first message may go to the hung silo by name, and be in doubt.
    if successor.call(KEY, 0).await.is_err() {
        // The caller may hear so in the instant in which its silo does.
        town.binding.sleep(Duration::from_millis(1)).await;
        assert_eq!(successor.call(KEY, 0).await, Ok(0));
    }
    town.listening(successor, &[hung.me, successor.me]).await;
    town.forget(successor).await;
}

/// A message in doubt at a hung holder is told to its sender once and never
/// sent again. Its sender then goes through the directory, and by name again
/// once it forgot the trouble.
pub async fn by_name_a_hung_holder_leaves_one_message_in_doubt<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    town.location_ttl = Duration::from_secs(2);
    let hung = town.start(RIGHT, HOLDER).await;
    let successor = town.start(THIRD, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT, THIRD]).await;
    town.activate(&hung).await;
    take_over(&mut town, &hung, &successor).await;
    sender.rig(Rig::Aim(RIGHT)).await;
    let posted = sender.post(KEY, 1).await;
    let told = usize::from(posted == Err(CallError::NoReply));
    town.binding.sleep(RETRY * 3).await;
    let losses = town.losses();
    assert_eq!(told + losses.len(), 1, "{posted:?}, {losses:?}");
    assert!(
        losses.iter().all(|(_, loss)| *loss == Loss::Lost),
        "{losses:?}"
    );
    let log = sender.log().await;
    let swallowed = Verdict::Swallowed { peer: Some(RIGHT) };
    assert_eq!(sent_by(&log, LEFT), [swallowed], "sent again");
    sender.rig(Rig::Aim(RIGHT)).await;
    for item in [2, 3] {
        assert_eq!(sender.post(KEY, item).await, Ok(()));
    }
    town.binding.sleep(RETRY).await;
    assert_eq!(sent_by(&sender.log().await, LEFT), [], "sent by name");
    assert!(town.lookups(&sender) > 0, "the directory was not asked");
    assert_eq!(town.turns(), [(THIRD, 2), (THIRD, 3)]);
    town.binding.sleep(town.location_ttl * 2).await;
    sender.rig(Rig::Aim(THIRD)).await;
    assert_eq!(sender.post(KEY, 4).await, Ok(()));
    town.binding.sleep(RETRY).await;
    assert_eq!(sent_by(&sender.log().await, LEFT), [to(THIRD)]);
    assert_eq!(town.turns(), [(THIRD, 4)]);
    assert_eq!(town.losses(), []);
}

/// A one-way message that left by name, but for which the link gives its silo
/// no answer, is in doubt: its sender hears so, and it is not sent again.
pub async fn by_name_a_message_its_link_never_answers_for_runs_once<H: Harness>(
    binding: H::Binding,
) {
    let mut town = Town::new::<H>(binding);
    let holder = town.start(RIGHT, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT]).await;
    town.activate(&holder).await;
    sender.rig(Rig::DropAnswers(1)).await;
    assert_eq!(sender.post(KEY, 1).await, Err(CallError::NoReply));
    town.settle().await;
    let sent = sent_by(&sender.log().await, LEFT);
    assert_eq!(sent, [Verdict::Unanswered(RIGHT)], "sent again");
    assert_eq!(town.turns(), [(RIGHT, 1)]);
    assert_eq!(town.losses(), [], "told twice");
}

/// Messages by name to a holder that does not answer, as one that hangs, may
/// hold every place of their interface: those to grains on another silo
/// then arrive through the directory, without waiting for a place.
pub async fn by_name_a_silent_holder_holds_up_no_other_grain<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    town.cluster.in_flight = Capacity::ONE;
    let hung = town.start(RIGHT, HOLDER).await;
    let other = town.start(THIRD, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT, THIRD]).await;
    for key in [KEY + 1, KEY + 2] {
        assert_eq!(other.call(key, 0).await, Ok(0));
    }
    town.activate(&hung).await;
    other.rig(Rig::HoldReceipts(true)).await;
    assert_eq!(sender.post(KEY, 1).await, Ok(()));
    let receipt = heard(&town.binding, &mut town.held.1).await;
    other.rig(Rig::HoldReceipts(false)).await;
    for (key, item) in [(KEY + 1, 2), (KEY + 2, 3)] {
        let posting = sender.post(key, item);
        let posted = ended_within(&town.binding, RETRY, posting).await;
        assert_eq!(posted, Some(Ok(())), "it waited for a place");
        town.binding.sleep(RETRY).await;
    }
    let mut turns = town.turns();
    turns.sort_unstable();
    assert_eq!(turns, [(RIGHT, 1), (THIRD, 2), (THIRD, 3)]);
    assert!(town.lookups(&sender) > 0, "the directory was not asked");
    let log = sender.log().await;
    let held = Verdict::To {
        peer: RIGHT,
        held: true,
    };
    assert_eq!(sent_by(&log, LEFT), [held], "another went by name");
    drop(receipt);
    town.settle().await;
    assert_eq!(town.turns(), []);
    assert_eq!(town.losses(), []);
}

/// A sender that remembered a holder that hangs gives it up after one message,
/// and does not return to it by name.
pub async fn by_name_a_sender_does_not_return_to_a_holder_it_gave_up<H: Harness>(
    binding: H::Binding,
) {
    let mut town = Town::new::<H>(binding);
    let hung = town.start(RIGHT, HOLDER).await;
    let successor = town.start(THIRD, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT, THIRD]).await;
    // Found through the directory, the holder is remembered.
    hung.rig(Rig::Delay(true)).await;
    assert_eq!(hung.call(KEY, 0).await, Ok(0));
    assert_eq!(sender.call(KEY, 0).await, Ok(0));
    hung.rig(Rig::Delay(false)).await;
    town.listening(&hung, &[RIGHT]).await;
    take_over(&mut town, &hung, &successor).await;
    sender.rig(Rig::Aim(RIGHT)).await;
    let told = usize::from(sender.post(KEY, 1).await == Err(CallError::NoReply));
    town.settle().await;
    assert_eq!(told + town.losses().len(), 1);
    let _first = sender.log().await;
    sender.rig(Rig::Aim(RIGHT)).await;
    assert_eq!(sender.post(KEY, 2).await, Ok(()));
    town.settle().await;
    assert_eq!(sent_by(&sender.log().await, LEFT), [], "went back by name");
    assert_eq!(town.turns(), [(THIRD, 2)]);
    assert_eq!(town.losses(), []);
}

/// Messages to a crashed holder, which nobody listens for, wait until its
/// lease ended, and run once on another silo.
pub async fn by_name_messages_wait_out_a_crashed_holder<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    let crashed = town.start(RIGHT, HOLDER).await;
    let other = town.start(THIRD, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT, THIRD]).await;
    town.activate(&crashed).await;
    other.rig(Rig::Cut(RIGHT)).await;
    other.directory(Hang(RIGHT)).await;
    town.crash(RIGHT).await;
    let posting = sender.post(KEY, 1);
    let lapsing = async {
        town.binding.sleep(RETRY * 3).await;
        assert_eq!(town.turns(), [], "it ran before the lease ended");
        other.directory(Lapse(RIGHT)).await;
    };
    let (posted, ()) = join(posting, lapsing).await;
    assert_eq!(posted, Ok(()));
    town.settle().await;
    assert_eq!(town.turns(), [(THIRD, 1)]);
    assert_eq!(town.losses(), []);
    let log = sender.log().await;
    assert_eq!(sent_by(&log, LEFT).first(), Some(&Verdict::Nobody));
}

/// A frame the link refuses certainly did not leave: it goes through the
/// directory, and runs once.
pub async fn by_name_a_refused_frame_goes_through_the_directory<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    let holder = town.start(RIGHT, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT]).await;
    town.activate(&holder).await;
    holder.rig(Rig::Refuse(1)).await;
    assert_eq!(sender.call(KEY, 1).await, Ok(1));
    let log = sender.log().await;
    assert_eq!(sent_by(&log, LEFT), [Verdict::Refused]);
    assert!(town.lookups(&sender) > 0, "the directory was not asked");
    assert_eq!(town.turns(), [(RIGHT, 1)]);
    assert_eq!(town.losses(), []);
}

/// A call whose frame is dropped in silence fails with
/// [`CallError::NoReply`], and is never sent again.
pub async fn by_name_a_frame_dropped_in_silence_is_never_sent_again<H: Harness>(
    binding: H::Binding,
) {
    let mut town = Town::new::<H>(binding);
    let holder = town.start(RIGHT, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT]).await;
    town.activate(&holder).await;
    holder.rig(Rig::Lose(1)).await;
    assert_eq!(sender.call(KEY, 1).await, Err(CallError::NoReply));
    town.settle().await;
    let log = sender.log().await;
    let swallowed = Verdict::Swallowed { peer: None };
    assert_eq!(sent_by(&log, LEFT), [swallowed]);
    assert_eq!(town.turns(), []);
}

/// A message by name to a grain that has no room waits for it on its sender,
/// and runs once.
pub async fn by_name_a_full_grain_takes_the_message_in_its_turn<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    town.mailbox = Capacity::ONE;
    let holder = town.start(RIGHT, HOLDER).await;
    let sender = town.start(LEFT, CALLER).await;
    town.advertised(&sender, &[RIGHT]).await;
    town.activate(&holder).await;
    let note = GrainId::<NoteApi>::new(KEY);
    let occupied = holder.client.post_local(&note, Occupy).await;
    assert!(occupied.is_ok(), "the message was handed back");
    let release = heard(&town.binding, &mut town.busy.1).await;
    assert_eq!(holder.post(KEY, 1).await, Ok(()));
    let posting = sender.post(KEY, 2);
    let freeing = async {
        let mut full = false;
        while !full {
            full = sender.log().await.iter().any(|seen| {
                matches!(
                    seen,
                    Seen::Settled {
                        from: LEFT,
                        fate: Fate::Full,
                        ..
                    }
                )
            });
            town.binding.sleep(Duration::from_millis(1)).await;
        }
        drop(release);
    };
    let waited = ended_within(&town.binding.clone(), PATIENCE, join(posting, freeing)).await;
    let Some((posted, ())) = waited else {
        unreachable!("the grain never said that it was full");
    };
    assert_eq!(posted, Ok(()));
    town.settle().await;
    assert_eq!(town.turns(), [(RIGHT, 1), (RIGHT, 2)]);
    assert_eq!(town.losses(), []);
}
