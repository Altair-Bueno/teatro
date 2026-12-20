use core::future::Future;
use core::time::Duration;

/// How long [`eventually`](Self::eventually) keeps checking a condition.
#[derive(Debug, Clone, Copy, bon::Builder)]
pub struct Patience {
    /// The time the checks are spread over: the condition is checked once per
    /// [`every`](Self::every) for as many times as fit in it.
    #[builder(default = Duration::from_secs(2))]
    pub within: Duration,
    /// The pause between two checks.
    #[builder(default = Duration::from_millis(5))]
    pub every: Duration,
}

/// Whether `check` holds within the default [`Patience`]: two seconds, checked
/// every five milliseconds.
pub async fn eventually<F: Future<Output = bool>>(check: impl FnMut() -> F) -> bool {
    Patience::builder().build().eventually(check).await
}

impl Patience {
    /// How many times the condition is checked.
    fn attempts(&self) -> u128 {
        self.within
            .as_nanos()
            .div_ceil(self.every.as_nanos().max(1))
    }

    /// Whether `check` holds before the attempts run out, pausing with tokio's
    /// timer between them. A slow `check` stretches the wait, never shortens
    /// it.
    pub async fn eventually<F: Future<Output = bool>>(&self, check: impl FnMut() -> F) -> bool {
        self.eventually_after(tokio::time::sleep, check).await
    }

    /// Whether `check` holds before the attempts run out, pausing with
    /// `sleep` between them: for runtimes that do not drive tokio's timer.
    pub async fn eventually_after<S: Future<Output = ()>, F: Future<Output = bool>>(
        &self,
        mut sleep: impl FnMut(Duration) -> S,
        mut check: impl FnMut() -> F,
    ) -> bool {
        for _ in 0..self.attempts() {
            if check().await {
                return true;
            }
            sleep(self.every).await;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quick(within_millis: u64) -> Patience {
        Patience::builder()
            .within(Duration::from_millis(within_millis))
            .every(Duration::from_millis(1))
            .build()
    }

    #[test]
    fn the_defaults_are_two_seconds_in_steps_of_five_milliseconds() {
        let patience = Patience::builder().build();
        assert_eq!(patience.within, Duration::from_secs(2));
        assert_eq!(patience.every, Duration::from_millis(5));
        assert_eq!(patience.attempts(), 400);
    }

    #[test]
    fn the_attempts_cover_the_time_given() {
        let patience = Patience::builder()
            .within(Duration::from_secs(10))
            .every(Duration::from_millis(20))
            .build();
        assert_eq!(patience.attempts(), 500);
    }

    #[tokio::test]
    async fn a_condition_that_holds_ends_the_wait() {
        let mut checked = 0_u32;
        let held = quick(1000)
            .eventually(|| {
                checked += 1;
                let holds = checked == 3;
                async move { holds }
            })
            .await;
        assert!(held);
        assert_eq!(checked, 3);
    }

    #[tokio::test]
    async fn a_condition_that_never_holds_is_checked_for_every_attempt() {
        let patience = quick(20);
        let mut checked = 0_u32;
        let held = patience
            .eventually(|| {
                checked += 1;
                async { false }
            })
            .await;
        assert!(!held);
        assert_eq!(u128::from(checked), patience.attempts());
    }
}
