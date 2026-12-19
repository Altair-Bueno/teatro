//! The derives, used through `teatro` as grain authors do.

use core::time::Duration;

use teatro::Message;

#[derive(Message)]
#[message(name = "test.counter.add", reply = u32)]
struct Add;

#[derive(Message)]
#[message(name = "test.counter.get", reply = u32, ttl = Duration::from_secs(3))]
struct Get;

#[test]
fn messages_have_their_name_reply_and_ttl() {
    assert_eq!(Add::NAME, "test.counter.add");
    assert_eq!(Add::TTL, None);
    assert_eq!(Get::TTL, Some(Duration::from_secs(3)));
}

/// Bound by its `Message` impl only.
#[derive(Message)]
#[message(name = "test.wrapped", reply = (), bounds(T: 'static))]
struct Wrapped<T>(T);

#[test]
fn bounds_apply_to_the_impl_only() {
    assert_eq!(<Wrapped<u8> as Message>::NAME, "test.wrapped");
    let Wrapped(inner) = Wrapped(1_u8);
    assert_eq!(inner, 1);
}

use teatro as renamed;

/// Named through a path other than `::teatro`.
#[derive(Message)]
#[message(name = "test.renamed", reply = (), crate = renamed)]
struct Renamed;

#[test]
fn the_crate_path_can_be_renamed() {
    assert_eq!(Renamed::NAME, "test.renamed");
}
