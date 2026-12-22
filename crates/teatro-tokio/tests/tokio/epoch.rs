//! The time since the Unix epoch the bindings tell.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::time::Duration;

use teatro_silo::Binding;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;

const GIVEN: Duration = Duration::from_hours(500_000);
const PASSED: Duration = Duration::from_secs(90);

async fn advances(binding: impl Binding) -> Duration {
    let before = binding.since_epoch().unwrap();
    tokio::time::sleep(PASSED).await;
    assert_eq!(binding.since_epoch().unwrap(), before + PASSED);
    before
}

#[tokio::test(start_paused = true)]
async fn the_time_given_is_told_and_advanced_by_the_bindings_clock() {
    tokio::time::sleep(PASSED).await;
    let shared = Tokio::current().unwrap().with_since_epoch(GIVEN);
    assert_eq!(advances(shared).await, GIVEN);
    let local = TokioLocal::current().unwrap().with_since_epoch(GIVEN);
    assert_eq!(advances(local).await, GIVEN);
}

#[tokio::test(start_paused = true)]
async fn the_systems_clock_is_read_once_unless_a_time_is_given() {
    let read = std::time::UNIX_EPOCH.elapsed().unwrap();
    assert!(advances(Tokio::current().unwrap()).await >= read);
    assert!(advances(TokioLocal::current().unwrap()).await >= read);
}
