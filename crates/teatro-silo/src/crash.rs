//! A panic of a grain ends the process, on every binding, as does one of a
//! loop the silo cannot live without.

use core::future::Future;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;

pin_project_lite::pin_project! {
    /// Polls `inner`, and aborts the process when it panics, whoever would
    /// catch that further up: nothing outside of `inner` is dropped by then,
    /// so nothing there can answer for it. Dropping this is no panic. Made by
    /// [`fatal`].
    #[derive(Debug)]
    pub struct Fatal<F> {
        #[pin]
        inner: F,
    }
}

/// `inner`, whose panics end the process as a panic in a grain does: see
/// [`Fatal`].
///
/// For whoever writes a loop that a silo cannot live without, such as a
/// listener or a backend's deliveries: on an executor that runs it as a task
/// of its own, a panic would end that task alone, and the silo would go on
/// without it. Not for tasks that each serve one message, whose panic should
/// cost that message only.
pub const fn fatal<F>(inner: F) -> Fatal<F> {
    Fatal { inner }
}

impl<F: Future> Future for Fatal<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        fatal_call(|| self.project().inner.poll(cx))
    }
}

/// Run `call`, and abort the process when it panics, before anything outside
/// of it is dropped: for user code that is called outside of a turn, where
/// [`fatal`] alone would first drop what the loop around the call holds.
pub(crate) fn fatal_call<T>(call: impl FnOnce() -> T) -> T {
    let mut unwinding = Unwinding(true);
    let returned = call();
    unwinding.0 = false;
    returned
}

/// Aborts as it is dropped, while it holds `true`.
struct Unwinding(bool);

impl Drop for Unwinding {
    fn drop(&mut self) {
        if self.0 {
            abort();
        }
    }
}

/// Ends the process without `std`: a panic does not leave a function of the
/// C ABI, but aborts there.
#[expect(clippy::panic, reason = "a panic that aborts is the point")]
extern "C" fn abort() {
    panic!("a grain panicked, which ends the process");
}

#[cfg(test)]
mod tests {
    extern crate std;

    use alloc::boxed::Box;
    use core::future::pending;
    use core::future::ready;
    use core::pin::pin;
    use core::task::Waker;
    use std::panic::catch_unwind;

    use super::*;

    #[test]
    fn what_does_not_panic_is_left_alone() {
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(pin!(fatal(ready(7))).poll(&mut cx), Poll::Ready(7));
        assert_eq!(fatal_call(|| 7), 7);
        let mut halfway = Box::pin(fatal(pending::<()>()));
        assert!(halfway.as_mut().poll(&mut cx).is_pending());
        drop(halfway);
        let caught = pin!(fatal(async { catch_unwind(|| panic!("caught")).is_err() }));
        assert_eq!(caught.poll(&mut cx), Poll::Ready(true));
    }

    /// Dropped while its thread unwinds from a panic elsewhere, a future did
    /// not panic itself.
    #[test]
    fn a_panic_elsewhere_that_drops_the_future_is_left_alone() {
        let unwound = catch_unwind(|| {
            let mut halfway = Box::pin(fatal(pending::<()>()));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(halfway.as_mut().poll(&mut cx).is_pending());
            panic!("elsewhere");
        });
        assert!(unwound.is_err());
    }
}
