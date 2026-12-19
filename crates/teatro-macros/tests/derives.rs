//! The derives, used through `teatro` as grain authors do.

use core::future::Future;
use core::future::ready;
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

#[renamed::interface(crate = renamed, private)]
trait RenamedApi {}

/// A grain whose derives name teatro through another path.
#[derive(renamed::Interfaces, renamed::LocalDispatch)]
#[dispatch(crate = renamed)]
#[interfaces(renamed::LifecycleApi)]
struct RenamedGrain;

impl renamed::Grain for RenamedGrain {
    type Interface = RenamedApi;
    type Error = renamed::NoReply;
}

impl<C> renamed::LocalHandle<renamed::Activated, C> for RenamedGrain {
    fn handle(
        &mut self,
        _: renamed::Activated,
        _: &mut C,
    ) -> impl Future<Output = Result<(), renamed::NoReply>> {
        ready(Ok(()))
    }
}

/// Takes the replies of [`RenamedGrain`].
struct Ack;

impl renamed::runtime::Respond<renamed::Activated> for Ack {
    fn respond(&mut self, (): ()) {}
}

#[test]
fn grain_derives_name_the_crate_through_dispatch() {
    let activated = <RenamedGrain as renamed::runtime::LocalDispatch<(), Ack>>::activated();
    assert!(matches!(activated, Some(renamed::runtime::Also::There(_))));
}
