//! `#[interface]` in a crate that forbids what generated code may be tempted
//! to allow, and that uses only some of what it writes.

#![forbid(missing_docs, dead_code)]

use core::future::Ready;
use core::future::ready;

use teatro::grain::Accepts;
use teatro::grain::GrainId;
use teatro::grain::GrainInterface;
use teatro::grain::Message;
use teatro::messaging::CallError;
use teatro::messaging::LocalCaller;
use teatro::messaging::Refusal;
use teatro::messaging::Undelivered;
use teatro::placement::Anywhere;
use teatro::placement::Remote;

/// A lamp.
#[teatro::interface(name = "test.lamp", version = 1, key = String, placement = Anywhere)]
pub trait LampApi {
    /// Dim the lamp.
    fn dim(percent: u8) -> u8;
    /// Never sent here.
    fn blink();
}

/// Not public, so whatever is unused in it could be reported.
#[teatro::interface(name = "test.fan", version = 1, key = String, placement = Anywhere)]
trait FanApi {
    /// Turn the fan.
    fn turn();
    /// Never sent here.
    fn stop();
}

async fn evening<C>(cx: &mut C) -> Result<u8, CallError>
where
    C: LocalCaller<LampApi, Dim> + LocalCaller<FanApi, Turn>,
{
    cx.grain::<FanApi>("ceiling").turn().await?;
    cx.grain::<LampApi>("desk").dim(20).await
}

/// Refuses every call.
struct Nowhere;

impl<I, M> LocalCaller<I, M> for Nowhere
where
    I: Accepts<M> + GrainInterface<Placement: Remote>,
    M: Message,
{
    type Pending = Ready<Result<M::Reply, CallError>>;

    fn call(
        &mut self,
        _: &GrainId<I>,
        msg: M,
    ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> {
        let refused = CallError::Refused(Refusal::Other);
        ready(Err(Undelivered::new(msg, refused)))
    }
}

#[test]
fn interfaces_compile_where_lints_are_forbidden() {
    let refused = pollster::block_on(evening(&mut Nowhere));
    assert_eq!(refused, Err(CallError::Refused(Refusal::Other)));
}
