use core::time::Duration;

use backon::BackoffBuilder as _;
use backon::ExponentialBuilder;

/// How long to wait before each of a run of failed attempts: the base delay
/// first, then twice as long each time, up to the longest, optionally with
/// jitter.
#[derive(Debug)]
pub(crate) struct Pace {
    builder: ExponentialBuilder,
    delays: <ExponentialBuilder as backon::BackoffBuilder>::Backoff,
    last: Duration,
}

impl Pace {
    pub(crate) fn new(base: Duration, longest: Duration, jitter: bool, seed: u64) -> Self {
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
        }
    }

    /// A pace that starts over, as this one did.
    pub(crate) fn fresh(&self) -> Self {
        Self {
            builder: self.builder,
            delays: self.builder.build(),
            last: self.last,
        }
    }

    /// The wait before the next attempt, longer than the last.
    pub(crate) fn next(&mut self) -> Duration {
        if let Some(delay) = self.delays.next() {
            self.last = delay;
        }
        self.last
    }

    /// An attempt went well: the next failure waits the base delay again.
    pub(crate) fn reset(&mut self) {
        self.delays = self.builder.build();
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
        assert_eq!(pace.next(), BASE);
        assert!(pace.next().abs_diff(BASE * 2) < Duration::from_millis(1));
        for _ in 0..3 {
            assert_eq!(pace.next(), LONGEST);
        }
    }

    #[test]
    fn a_success_starts_the_waits_over() {
        let mut pace = Pace::new(BASE, LONGEST, false, 7);
        let _ = (pace.next(), pace.next());
        pace.reset();
        assert_eq!(pace.next(), BASE);
    }

    #[test]
    fn jitter_only_stretches_waits() {
        let mut pace = Pace::new(BASE, LONGEST, true, 7);
        for expected in [BASE, BASE * 2, LONGEST, LONGEST] {
            let wait = pace.next();
            assert!(wait >= expected && wait < expected * 2, "{wait:?}");
        }
    }

    #[test]
    fn the_same_seed_gives_the_same_waits() {
        let mut left = Pace::new(BASE, LONGEST, true, 7);
        let mut right = Pace::new(BASE, LONGEST, true, 7);
        for _ in 0..4 {
            assert_eq!(left.next(), right.next());
        }
    }
}
