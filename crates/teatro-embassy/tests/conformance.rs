//! The conformance suite on the embassy binding, with the driver polled by
//! a plain `block_on` next to each scenario, on both locks.

use core::future::Future;
use core::pin::pin;

use futures_executor::block_on;
use futures_util::future::{Either, select};
use teatro_embassy::{CriticalSectionRawMutex, Embassy, LocalRawMutex, Lock, drive};

fn run<R: Lock, F, T>(test: F)
where
    F: FnOnce(Embassy<R>) -> T,
    T: Future<Output = ()> + 'static,
{
    let binding = Embassy::<R>::new();
    let test = pin!(test(binding));
    match block_on(select(test, pin!(drive(binding.driver())))) {
        Either::Left(((), _)) => {}
        Either::Right((never, _)) => match never {},
    }
}

mod critical_section_lock {
    use super::*;

    struct Harness;

    impl teatro_silo::conformance::Harness for Harness {
        type Binding = Embassy<CriticalSectionRawMutex>;

        fn run<F, T>(test: F)
        where
            F: FnOnce(Self::Binding) -> T,
            T: Future<Output = ()> + 'static,
        {
            run(test);
        }
    }

    teatro_silo::conformance_tests!(Harness);
}

mod local_lock {
    use super::*;

    struct Harness;

    impl teatro_silo::conformance::Harness for Harness {
        type Binding = Embassy<LocalRawMutex>;

        fn run<F, T>(test: F)
        where
            F: FnOnce(Self::Binding) -> T,
            T: Future<Output = ()> + 'static,
        {
            run(test);
        }
    }

    teatro_silo::conformance_tests!(Harness);
}
