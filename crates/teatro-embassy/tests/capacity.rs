//! What a channel capacity smaller than the burst of requests does: the
//! capacity also bounds the mailbox of the pinned store every new
//! activation loads from.

extern crate alloc;

use alloc::vec::Vec;
use core::pin::pin;

use futures_executor::block_on;
use futures_util::future::{Either, join_all, select};
use teatro::{GrainId, NoReply};
use teatro_embassy::{Embassy, LocalRawMutex, drive};
use teatro_silo::Client;
use teatro_silo::conformance::{Add, CounterApi, Kit};

#[test]
fn a_burst_of_new_activations_overflows_the_store_mailbox() {
    let binding = Embassy::<LocalRawMutex, 2>::new();
    let client = Client::new(Kit::start(binding, None));
    let burst = async {
        let pending: Vec<_> = (100..106)
            .map(|key| {
                client
                    .request(&GrainId::<CounterApi>::new(key), Add(1))
                    .ok()
                    .map(teatro_silo::Awaiting::reply)
            })
            .collect();
        join_all(pending.into_iter().map(|awaiting| async move {
            match awaiting {
                Some(awaiting) => awaiting.await,
                None => Err(NoReply),
            }
        }))
        .await
    };
    let replies = match block_on(select(pin!(burst), pin!(drive(binding.driver())))) {
        Either::Left((replies, _)) => replies,
        Either::Right((never, _)) => match never {},
    };
    let answered = replies.iter().filter(|reply| **reply == Ok(1)).count();
    let lost = replies
        .iter()
        .filter(|reply| **reply == Err(NoReply))
        .count();
    assert_eq!(
        (answered, lost),
        (2, 4),
        "the store takes 2 loads at a time"
    );
}
