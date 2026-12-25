use core::time::Duration;

use backon::BackoffBuilder as _;
use backon::ExponentialBuilder;

/// How long to wait before each of a run of failed attempts: the base delay
/// first, then twice as long each time, up to the longest, optionally with
/// jitter.
#[derive(Debug)]
pub struct Pace {
    builder: ExponentialBuilder,
    delays: <ExponentialBuilder as backon::BackoffBuilder>::Backoff,
    last: Duration,
    base: Duration,
    longest: Duration,
    /// The last wait but for its jitter, zero before the first.
    grown: Duration,
}

impl Pace {
    #[must_use]
    pub fn new(base: Duration, longest: Duration, jitter: bool, seed: u64) -> Self {
        let mut builder = ExponentialBuilder::new()
            .with_min_delay(base)
            .with_max_delay(longest.max(base))
            .without_max_times()
            .with_jitter_seed(seed);
        if jitter {
            builder = builder.with_jitter();
        }
        Self {
            builder,
            delays: builder.build(),
            last: base,
            base,
            longest: longest.max(base),
            grown: Duration::ZERO,
        }
    }

    /// The wait before the next attempt, longer than the last.
    pub fn wait(&mut self) -> Duration {
        if let Some(delay) = self.delays.next() {
            self.last = delay;
        }
        let next = self.grown.saturating_mul(2).max(self.base);
        self.grown = next.min(self.longest);
        self.last
    }

    /// Whether the last [`wait`](Self::wait) was the longest, but for its
    /// jitter: those that follow grow no more. Without a base delay none ever
    /// grows, so this is always so.
    #[must_use]
    pub fn is_longest(&self) -> bool {
        self.base.is_zero() || self.grown >= self.longest
    }

    /// A pace that starts over, as this one did.
    #[must_use]
    pub fn fresh(&self) -> Self {
        Self {
            builder: self.builder,
            delays: self.builder.build(),
            last: self.last,
            base: self.base,
            longest: self.longest,
            grown: Duration::ZERO,
        }
    }

    /// An attempt went well: the next failure waits the base delay again.
    pub fn reset(&mut self) {
        self.delays = self.builder.build();
        self.grown = Duration::ZERO;
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use super::Pace;

    const BASE: Duration = Duration::from_millis(100);
    const LONGEST: Duration = Duration::from_millis(350);

    #[test]
    fn waits_double_up_to_the_longest() {
        let mut pace = Pace::new(BASE, LONGEST, false, 7);
        assert_eq!(pace.wait(), BASE);
        assert!(pace.wait().abs_diff(BASE * 2) < Duration::from_millis(1));
        for _ in 0..3 {
            assert_eq!(pace.wait(), LONGEST);
        }
    }

    #[test]
    fn a_success_starts_the_waits_over() {
        let mut pace = Pace::new(BASE, LONGEST, false, 7);
        let _ = (pace.wait(), pace.wait());
        pace.reset();
        assert_eq!(pace.wait(), BASE);
    }

    #[test]
    fn it_tells_its_longest_wait_whatever_the_jitter() {
        for jitter in [false, true] {
            let mut pace = Pace::new(BASE, BASE * 4, jitter, 7);
            for _ in 0..2 {
                assert!(!pace.is_longest(), "it did not wait yet");
                let told = [(); 4].map(|()| {
                    let _ = pace.wait();
                    pace.is_longest()
                });
                assert_eq!(told, [false, false, true, true]);
                assert!(!pace.fresh().is_longest());
                pace.reset();
            }
        }
    }

    #[test]
    fn jitter_only_stretches_waits() {
        let mut pace = Pace::new(BASE, LONGEST, true, 7);
        for expected in [BASE, BASE * 2, LONGEST, LONGEST] {
            let wait = pace.wait();
            assert!(wait >= expected && wait < expected * 2, "{wait:?}");
        }
    }

    #[test]
    fn the_same_seed_gives_the_same_waits() {
        let mut left = Pace::new(BASE, LONGEST, true, 7);
        let mut right = Pace::new(BASE, LONGEST, true, 7);
        for _ in 0..4 {
            assert_eq!(left.wait(), right.wait());
        }
    }
}
