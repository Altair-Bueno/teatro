//! Telling the silo's clock when to wake a reminder grain.

use alloc::boxed::Box;
use core::any::Any;
use core::future::Future;
use core::hash::Hash;
use core::hash::Hasher;
use core::time::Duration;

use duplicate::duplicate;
use teatro::GrainInterface;
use teatro::Receives;

use super::Due;
use super::NotArmed;
use super::Reminders;
use super::RemindersApi;
use super::Told;
use super::Waking;
use super::firing::table_now;
use crate::binding::Binding as _;
use crate::binding::Route;
use crate::clock;
use crate::clock::ClockApi;
use crate::clock::ClockFull;
use crate::clock::Wake;
use crate::clock::WakeAt;
use crate::cluster::Awaits;
use crate::cluster::Sends;
use crate::context::ask;
use crate::delivery::Delivery;
use crate::delivery::Whereabouts;
use crate::flavor::ClockFlavor;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::host::Mail;

/// An interface whose grains silo `S` can tell that they are [`Due`].
pub(super) trait Woken<S: Route<Self>>:
    Receives<Due> + GrainInterface<Key: Hash, Placement: Sends<S, Self, Due> + Awaits<S, Self, Due>>
{
}

impl<S: Route<J>, J> Woken<S> for J where
    J: Receives<Due> + GrainInterface<Key: Hash, Placement: Sends<S, J, Due> + Awaits<S, J, Due>>
{
}

/// A flavour whose clock on silo `S` wakes the grains of `J`.
pub(super) trait Wakes<S: 'static, J: GrainInterface>: ClockFlavor {
    /// `waking`, for the clock to keep.
    fn wake(waking: Waking<S, J>) -> Box<Self::Wake>;

    /// Tell the clock that the grain of `waking` did not answer, again after
    /// each `retry` until it took that.
    fn missed(waking: Waking<S, J>, retry: Duration) -> impl Future<Output = ()>;
}

impl<S, J> Wakes<S, J> for Local
where
    S: Route<J> + Route<ClockApi<Self>>,
    J: Woken<S>,
{
    fn wake(waking: Waking<S, J>) -> Box<<Self as ClockFlavor>::Wake> {
        Box::new(waking)
    }

    fn missed(waking: Waking<S, J>, retry: Duration) -> impl Future<Output = ()> {
        clock::missed::<Self, S>(waking.silo, Self::wake(waking), retry)
    }
}

impl<S, J> Wakes<S, J> for Shared
where
    S: SharedRoute<J> + SharedRoute<ClockApi<Self>>,
    J: Woken<S> + GrainInterface<Key: Send + Sync>,
{
    fn wake(waking: Waking<S, J>) -> Box<<Self as ClockFlavor>::Wake> {
        Box::new(waking)
    }

    fn missed(waking: Waking<S, J>, retry: Duration) -> impl Future<Output = ()> {
        clock::missed::<Self, S>(waking.silo, Self::wake(waking), retry)
    }
}

impl<S, J: GrainInterface> Waking<S, J> {
    /// Tell the grain that it is due, and wait until it answered: `false` when
    /// it did not.
    async fn answered<F>(&self) -> bool
    where
        F: Reaches<J, S, Mail<J, S>> + Crosses<S>,
        S: Route<J>,
        J: Woken<S>,
    {
        let answer = Delivery::<F>::call::<S, J, Due>(self.silo, None, self.key.clone(), Due);
        ask(answer).await.is_ok()
    }
}

/// Tells a grain, as its silo drains, that it is due once some silo hosts it.
struct Telling<S: 'static, J: GrainInterface>(Waking<S, J>);

/// Tells a grain that it is due, and the clock when the grain did not answer.
struct Nudging<S: 'static, J: GrainInterface> {
    waking: Waking<S, J>,
    retry: Duration,
}

impl<F, S, J> Job<F> for Telling<S, J>
where
    F: Reaches<J, S, Mail<J, S>> + Crosses<S> + 'static,
    S: Route<J>,
    J: Woken<S>,
{
    type Output = clock::Told;

    async fn run(self) -> clock::Told {
        let Self(waking) = self;
        match Delivery::<F>::await_host::<J, S>(waking.silo, waking.key.clone()).await {
            Whereabouts::Somewhere => {}
            Whereabouts::Doubtful => return clock::Told::Missed,
            Whereabouts::Nowhere => {
                let kept = Route::<J>::host(waking.silo).store_outlives_silo();
                return clock::Told::Nowhere { kept };
            }
        }
        if waking.answered::<F>().await {
            clock::Told::Answered
        } else {
            clock::Told::Missed
        }
    }
}

impl<F, S, J> Job<F> for Nudging<S, J>
where
    F: Wakes<S, J> + Reaches<J, S, Mail<J, S>> + Crosses<S>,
    S: Route<J>,
    J: Woken<S>,
{
    type Output = ();

    async fn run(self) {
        let Self { waking, retry } = self;
        if !waking.answered::<F>().await {
            F::missed(waking, retry).await;
        }
    }
}

duplicate! {
    [
        Kind      told;
        [Telling] [clock::Told];
        [Nudging] [()];
    ]
    impl<S, J> Makes<Kind<S, J>, told> for Shared
    where
        S: SharedRoute<J> + SharedRoute<ClockApi<Self>>,
        J: Woken<S> + GrainInterface<Key: Send + Sync>,
    {
        fn task(job: Kind<S, J>) -> <Self as Flavor>::Boxed<told> {
            Box::pin(Job::<Self>::run(job))
        }
    }
}

impl<F, S, J> Wake<F> for Waking<S, J>
where
    F: Wakes<S, J> + Makes<Telling<S, J>, clock::Told> + Makes<Nudging<S, J>>,
    S: Route<J>,
    J: Woken<S>,
{
    fn tell(&self) -> F::Boxed<clock::Told> {
        F::task(Telling(self.clone()))
    }

    fn another(&self) -> Box<F::Wake> {
        F::wake(self.clone())
    }

    fn due(&self, retry: Duration) -> F::Boxed<()> {
        F::task(Nudging {
            waking: self.clone(),
            retry,
        })
    }

    fn hash_into(&self, mut state: &mut dyn Hasher) {
        self.key.hash(&mut state);
    }

    fn same(&self, other: &dyn Any) -> bool {
        other
            .downcast_ref::<Self>()
            .is_some_and(|other| other.key == self.key)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl<I: GrainInterface, Q: Clone + 'static> Reminders<I, Q> {
    /// Tell the silo's clock what it does not know yet of this grain's
    /// earliest deadline.
    pub(super) async fn tell_clock<F, S>(
        &mut self,
        silo: &'static S,
        key: &I::Key,
    ) -> Result<(), NotArmed>
    where
        F: Wakes<S, RemindersApi<I, Q>>
            + Reaches<ClockApi<F>, S, Mail<ClockApi<F>, S>>
            + Crosses<S>,
        S: Route<ClockApi<F>> + Route<RemindersApi<I, Q>>,
    {
        let Some(wanted) = self.untold() else {
            return Ok(());
        };
        // The silo's clock sleeps on the monotonic one. The table's time is
        // read first, so that the clock is never early.
        let at = match wanted {
            Told::At(at) => {
                let now = table_now::<S, I, Q>(silo).ok_or(NotArmed)?;
                Some(silo.binding().now().saturating_add(at.since(now)))
            }
            Told::Nothing | Told::Unknown => None,
        };
        let wake = F::wake(Waking {
            silo,
            key: key.clone(),
        });
        let asked = Delivery::<F>::call::<S, ClockApi<F>, _>(silo, None, (), WakeAt { at, wake });
        match ask(asked).await {
            Ok(Ok(())) => {
                self.told = wanted;
                Ok(())
            }
            Ok(Err(ClockFull)) | Err(_) => Err(NotArmed),
        }
    }
}
