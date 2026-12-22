//! The contract of [`Channels`](teatro_silo::Channels), checked on
//! [`EmbassyChannels`].

use teatro_embassy::EmbassyChannels;
use teatro_fixtures::channels;

type Channels = EmbassyChannels<8>;

#[test]
fn capacity_is_respected() {
    channels::capacity_is_respected::<Channels>();
}

#[test]
fn permits_hold_room() {
    channels::permits_hold_room::<Channels>();
}

#[test]
fn dropped_permit_gives_room_back() {
    channels::dropped_permit_gives_room_back::<Channels>();
}

#[test]
fn dropped_reserve_future_gives_room_back() {
    channels::dropped_reserve_future_gives_room_back::<Channels>();
}

#[test]
fn close_stops_senders_and_drains() {
    channels::close_stops_senders_and_drains::<Channels>();
}

#[test]
fn close_wakes_waiting_senders() {
    channels::close_wakes_waiting_senders::<Channels>();
}

#[test]
fn receiver_drop_refuses_reservations() {
    channels::receiver_drop_refuses_reservations::<Channels>();
}

#[test]
fn receiver_drop_wakes_waiting_senders() {
    channels::receiver_drop_wakes_waiting_senders::<Channels>();
}

#[test]
fn one_sender_arrives_in_order() {
    channels::one_sender_arrives_in_order::<Channels>();
}

#[test]
fn waiting_senders_are_woken_in_order() {
    channels::waiting_senders_are_woken_in_order::<Channels>();
}

#[test]
fn waiting_senders_do_not_wake_each_other() {
    channels::waiting_senders_do_not_wake_each_other::<Channels>();
}

#[test]
fn waiting_senders_are_all_served() {
    channels::waiting_senders_are_all_served::<Channels>(5);
}

/// The channel has room for eight wakers, and the others are not lost.
#[test]
fn more_waiting_senders_than_wakers_are_all_served() {
    channels::waiting_senders_are_all_served::<Channels>(20);
}

#[test]
fn woken_senders_that_leave_lose_no_room() {
    channels::woken_senders_that_leave_lose_no_room::<Channels>();
}

#[test]
fn waiting_senders_are_woken_through_their_last_waker() {
    channels::waiting_senders_are_woken_through_their_last_waker::<Channels>();
}
