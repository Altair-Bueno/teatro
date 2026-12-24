//! The one reminder that serves many waits of the ingress.

use alloc::boxed::Box;
use core::future::Future as _;
use core::pin::Pin;
use core::task::Context;
use core::time::Duration;

use crate::binding::Binding;
use crate::binding::Silo;

type SleepOf<S> = <<S as Silo>::Binding as Binding>::Sleep;

/// A wait on the clock of silo `S`, and what ends then.
pub(super) struct Alarm<S: Silo>(Option<(Duration, Pin<Box<SleepOf<S>>>)>);

impl<S: Silo> Alarm<S> {
    /// One that is not set.
    pub(super) const fn new() -> Self {
        Self(None)
    }

    /// Ring at `at`, and not when asked before.
    pub(super) fn set(&mut self, silo: &'static S, at: Duration) {
        let wait = at.saturating_sub(silo.binding().now());
        self.0 = Some((at, Box::pin(silo.binding().sleep(wait))));
    }

    /// Ring at `at` too, unless it rings before.
    pub(super) fn advance(&mut self, silo: &'static S, at: Duration) {
        if self.0.as_ref().is_none_or(|(set, _)| at < *set) {
            self.set(silo, at);
        }
    }

    /// Whether it rings now, which it does once, however early the binding's
    /// clock ends a sleep. `cx` is woken when it does later.
    pub(super) fn poll(&mut self, silo: &'static S, cx: &mut Context<'_>) -> bool {
        while let Some((at, sleep)) = &mut self.0 {
            let at = *at;
            if silo.binding().now() >= at {
                self.0 = None;
                return true;
            }
            if sleep.as_mut().poll(cx).is_pending() {
                return false;
            }
            self.set(silo, at);
        }
        false
    }
}
