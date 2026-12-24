//! How long the bindings sleep.

use core::time::Duration;

use teatro_silo::Binding;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;

const PASSED: Duration = Duration::from_secs(90);

async fn sleeps_until_its_clock_tells_the_instant(binding: impl Binding) {
    tokio::time::sleep(PASSED).await;
    let now = binding.now();
    binding.sleep_until(now + PASSED).await;
    assert_eq!(binding.now(), now + PASSED);
    binding.sleep_until(now).await;
    assert_eq!(binding.now(), now + PASSED, "that instant had passed");
}

#[tokio::test(start_paused = true)]
async fn a_sleep_until_an_instant_ends_when_the_bindings_clock_tells_it() {
    sleeps_until_its_clock_tells_the_instant(Tokio::current().unwrap()).await;
    sleeps_until_its_clock_tells_the_instant(TokioLocal::current().unwrap()).await;
}
