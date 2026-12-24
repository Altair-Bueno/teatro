//! What each hasher does with a request, each turn run on a stage.

use core::time::Duration;
use std::time::Instant;

use hashing::Digest;
use hashing::Hashed;
use hashing::PooledHasher;
use hashing::StatelessHasher;
use hashing::VirtualHasher;
use hashing::most_at_once;
use hashing::slow_hash;
use teatro_test::Shared;
use teatro_test::Stage;

fn request() -> Digest {
    Digest {
        data: "hello".to_owned(),
    }
}

#[tokio::test]
async fn the_three_hashers_give_the_same_hash() {
    let expected = slow_hash("hello");

    let mut one = Stage::<VirtualHasher>::new(());
    let turn = one.on(request()).run_async::<Shared>().await;
    assert_eq!(turn.reply().digest, expected);

    let mut stateless = Stage::<StatelessHasher>::new(());
    let turn = stateless
        .on(request())
        .only_reads()
        .run_async::<Shared>()
        .await;
    assert_eq!(turn.reply().digest, expected);

    let mut member = Stage::<PooledHasher>::new(());
    let turn = member.on(request()).run_async::<Shared>().await;
    assert_eq!(turn.reply().digest, expected);
}

#[test]
fn most_at_once_counts_only_hashes_that_overlap() {
    let origin = Instant::now();
    let hashed = |from, to| Hashed {
        digest: [0; 32],
        started: origin + Duration::from_secs(from),
        finished: origin + Duration::from_secs(to),
    };

    assert_eq!(most_at_once(&[]), 0);
    // One after another, even when one starts as the other ends.
    assert_eq!(most_at_once(&[hashed(0, 1), hashed(1, 2)]), 1);
    // The first two overlap, and so do the last two, never all three.
    let chain = [hashed(0, 2), hashed(1, 4), hashed(3, 5)];
    assert_eq!(most_at_once(&chain), 2);
}
