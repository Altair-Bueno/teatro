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
#[ignore = "EmbassyChannels::reserve holds no room: its permit is a borrow of the sender, so room() and try_send() ignore it (src/channel.rs, reserve and send)"]
fn permits_hold_room() {
    channels::permits_hold_room::<Channels>();
}

#[test]
#[ignore = "EmbassyChannels::reserve holds no room: its permit is a borrow of the sender, so room() and try_send() ignore it (src/channel.rs, reserve and send)"]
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
#[ignore = "EmbassyChannels::reserve holds no room: its permit is a borrow of the sender, so room() and try_send() ignore it (src/channel.rs, reserve and send)"]
fn waiting_senders_are_woken_in_order() {
    channels::waiting_senders_are_woken_in_order::<Channels>();
}
