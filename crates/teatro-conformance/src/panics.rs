//! Scenarios for codecs that panic on what a peer sent.
//!
//! [`panic_tests!`](crate::panic_tests) runs them apart from the suite, on
//! executors that end only the task that panicked, such as tokio's. On one
//! that polls every task inside a single future, such as embassy's, any
//! panic unwinds through the driver and ends the silo, and the test with
//! it, wherever the codec runs.

use core::pin::pin;

use futures_util::future::join;
use teatro::CallError;
use teatro::system::Kind;
use teatro_silo::Client;

use super::Add;
use super::CounterApi;
use super::HOSTILE;
use super::Harness;
use super::PANICKING;
use super::RIGHT;
use super::add_one;
use super::answer_next;
use super::ask;
use super::calling;
use super::from_right;
use super::located_on_right;
use super::moved_notice;
use super::next_call;
use super::once;
use super::reply_to;
use super::watched;

/// A reply whose decoding panics costs only its own call, which hears so at
/// once: one waiting beside it since before is still answered afterwards,
/// and so is the next one.
pub async fn replies_that_panic_on_decoding_cost_only_their_call<H: Harness>(binding: H::Binding) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    located_on_right(&binding, &left, (&mut right, &mut third), 80).await;
    let (beside, first) = calling(&binding, &left, (&mut right, &mut third), 80).await;
    let mut beside = pin!(beside.reply());
    assert!(once(&mut beside).await.is_pending());
    let (broken, second) = calling(&binding, &left, (&mut right, &mut third), 80).await;
    let (Some(readable), Some(panicking)) =
        (reply_to(&first, 0, 8), reply_to(&second, 0, PANICKING))
    else {
        unreachable!("both frames are calls");
    };
    from_right(&left, panicking).await;
    assert_eq!(broken.reply().await, Err(CallError::NoReply));
    from_right(&left, readable).await;
    assert_eq!(beside.await, Ok(8), "the call beside it was lost");
    let client = &Client::new(&left);
    let asked = ask::<_, CounterApi, _>(client, 80, Add(1));
    let answered = answer_next(&binding, &left, (&mut right, &mut third), 9);
    assert_eq!(join(asked, answered).await, (Ok(9), Some(RIGHT)));
}

/// A notice that a grain moved whose key panics on decoding costs the silo
/// only that notice: it still answers the calls of its peers.
pub async fn moved_notices_that_panic_on_decoding_cost_only_themselves<H: Harness>(
    binding: H::Binding,
) {
    let (left, mut right, mut third) = watched::<H>(binding.clone());
    moved_notice(&binding, &left, HOSTILE, PANICKING, RIGHT).await;
    from_right(&left, add_one(81, Kind::Call(3))).await;
    let answer = next_call(&binding, &mut right, &mut third).await;
    assert_eq!(
        answer.map(|(peer, frame)| (peer, frame.header.kind, frame.payload)),
        Some((RIGHT, Kind::Reply(3), 1_u32.to_le_bytes().to_vec()))
    );
}

/// Expands one `#[test]` per scenario of a codec that panics, for a
/// [`Harness`] whose executor ends only the task that panicked.
#[macro_export]
macro_rules! panic_tests {
    ($harness:ty) => {
        $crate::panic_tests!($harness;
            replies_that_panic_on_decoding_cost_only_their_call,
            moved_notices_that_panic_on_decoding_cost_only_themselves,
        );
    };
    ($harness:ty; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                <$harness as $crate::Harness>::run(
                    $crate::panics::$scenario::<$harness>,
                );
            }
        )*
    };
}
