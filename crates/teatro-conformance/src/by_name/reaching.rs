//! Which way a message goes: by name, or through the directory.

use super::Binding;
use super::CALLER;
use super::Fingerprint;
use super::HOLDER;
use super::Harness;
use super::KEY;
use super::LEFT;
use super::NoteApi;
use super::Plan;
use super::RETRY;
use super::RIGHT;
use super::Rig;
use super::Seen;
use super::SpawnLocal;
use super::THIRD;
use super::Town;
use super::Verdict;
use super::counter_key;
use super::sent_by;
use super::to;

/// A silo that remembers nothing of a grain active elsewhere sends it a call
/// without asking the directory where it lives, and the next none either.
pub async fn by_name_messages_need_no_lookup<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    let holder = town.start(RIGHT, HOLDER).await;
    let caller = town.start(LEFT, CALLER).await;
    town.advertised(&caller, &[RIGHT]).await;
    town.activate(&holder).await;
    assert_eq!(caller.call(KEY, 1).await, Ok(1));
    let log = caller.log().await;
    assert_eq!(sent_by(&log, LEFT), [to(RIGHT)], "not sent by name");
    assert_eq!(town.lookups(&caller), 0, "the first message was looked up");
    assert_eq!(caller.call(KEY, 2).await, Ok(2));
    assert_eq!(town.lookups(&caller), 0, "the second message was looked up");
    assert_eq!(town.turns(), [(RIGHT, 1), (RIGHT, 2)]);
    assert_eq!(town.losses(), []);
}

/// A message to a grain nobody listens for goes through the directory, is
/// claimed, and runs once, without a pause.
pub async fn by_name_nobody_listening_falls_back_at_once<H: Harness>(binding: H::Binding) {
    nobody_listens(Town::new::<H>(binding)).await;
}

/// [`by_name_nobody_listening_falls_back_at_once`], on silos that send no
/// frame on: finding nobody by name is no forward.
pub async fn by_name_nobody_listening_costs_no_forward<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    town.cluster.max_forwards = 0;
    nobody_listens(town).await;
}

async fn nobody_listens<B: Binding + SpawnLocal + Clone>(mut town: Town<B>) {
    let holder = town.start(RIGHT, HOLDER).await;
    let caller = town.start(LEFT, CALLER).await;
    town.advertised(&caller, &[RIGHT]).await;
    town.forget(&holder).await;
    let began = town.binding.now();
    assert_eq!(caller.call(KEY, 1).await, Ok(1));
    let took = town.binding.now().saturating_sub(began);
    assert!(took < RETRY / 10, "the message paused for {took:?}");
    let log = caller.log().await;
    assert_eq!(sent_by(&log, LEFT), [Verdict::Nobody]);
    assert!(
        log.contains(&Seen::Settled {
            from: LEFT,
            by: None,
            fate: teatro::system::Fate::Gone,
        }),
        "{log:?}"
    );
    assert!(town.lookups(&caller) > 0, "the directory was not asked");
    assert_eq!(town.turns(), [(RIGHT, 1)]);
    assert_eq!(town.losses(), []);
    assert_eq!(caller.holder().await, Some(RIGHT));
    town.listening(&caller, &[RIGHT]).await;
}

/// Until the holder's interest spread, its senders find nobody and go through
/// the directory, which names it: nothing is lost, and each runs once.
pub async fn by_name_unspread_interest_goes_through_the_directory<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    let holder = town.start(RIGHT, HOLDER).await;
    let caller = town.start(LEFT, CALLER).await;
    town.advertised(&caller, &[RIGHT]).await;
    holder.rig(Rig::Delay(true)).await;
    assert_eq!(holder.call(KEY, 0).await, Ok(0));
    town.forget(&holder).await;
    assert_eq!(caller.call(KEY, 1).await, Ok(1));
    let log = caller.log().await;
    assert_eq!(sent_by(&log, LEFT), [Verdict::Nobody]);
    assert!(town.lookups(&caller) > 0, "the directory was not asked");
    assert_eq!(town.turns(), [(RIGHT, 1)]);
    assert_eq!(town.losses(), []);
    holder.rig(Rig::Delay(false)).await;
    town.listening(&caller, &[RIGHT]).await;
}

/// A frame that reaches the silo that sent it, as when its own subscription
/// did not end yet, goes on to the holder of the grain.
pub async fn by_name_a_silo_takes_its_own_frame<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    let sender = Plan {
        prefer_own: false,
        ..HOLDER
    };
    let sender = town.start(RIGHT, sender).await;
    let holder = town.start(THIRD, HOLDER).await;
    town.advertised(&holder, &[RIGHT, THIRD]).await;
    town.activate(&holder).await;
    let note = Fingerprint::interface::<NoteApi>();
    sender.rig(Rig::Linger(RIGHT, note, counter_key(KEY))).await;
    sender.rig(Rig::Aim(RIGHT)).await;
    assert_eq!(sender.call(KEY, 1).await, Ok(1));
    let log = sender.log().await;
    assert_eq!(sent_by(&log, RIGHT).first(), Some(&to(RIGHT)), "{log:?}");
    town.settle().await;
    assert_eq!(town.turns(), [(THIRD, 1)]);
    assert_eq!(town.losses(), []);
}

/// A silo that does not route an interface by name finds a grain held by one
/// that does through the directory.
pub async fn by_name_silos_without_the_route_find_those_with_it<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    let holder = town.start(RIGHT, HOLDER).await;
    let plain = Plan {
        named: false,
        ..CALLER
    };
    let caller = town.start(LEFT, plain).await;
    town.advertised(&caller, &[RIGHT]).await;
    town.activate(&holder).await;
    assert_eq!(caller.call(KEY, 1).await, Ok(1));
    let log = caller.log().await;
    assert_eq!(sent_by(&log, LEFT), [], "sent by name without the route");
    assert!(town.lookups(&caller) > 0, "the directory was not asked");
    assert_eq!(town.turns(), [(RIGHT, 1)]);
}

/// A silo that routes an interface by name finds a grain held by one that does
/// not, and so never listens, through the directory.
pub async fn by_name_silos_with_the_route_find_those_without_it<H: Harness>(binding: H::Binding) {
    let mut town = Town::new::<H>(binding);
    let plain = Plan {
        named: false,
        ..HOLDER
    };
    let holder = town.start(RIGHT, plain).await;
    let caller = town.start(LEFT, CALLER).await;
    town.advertised(&caller, &[RIGHT]).await;
    assert_eq!(holder.call(KEY, 0).await, Ok(0));
    town.forget(&holder).await;
    assert_eq!(caller.call(KEY, 1).await, Ok(1));
    town.binding.sleep(RETRY).await;
    assert_eq!(caller.call(KEY, 2).await, Ok(2));
    assert_eq!(caller.listeners::<NoteApi>().await, []);
    let log = caller.log().await;
    assert_eq!(sent_by(&log, LEFT), [Verdict::Nobody]);
    assert_eq!(town.lookups(&caller), 1, "the location was not remembered");
    assert_eq!(town.turns(), [(RIGHT, 1), (RIGHT, 2)]);
    assert_eq!(town.losses(), []);
}
