//! Telling the silo's clock when to wake a reminder grain.

use alloc::boxed::Box;
use core::any::Any;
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
use crate::binding::Silo;
use crate::clock;
use crate::clock::ClockApi;
use crate::clock::ClockFull;
use crate::clock::Posts;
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
use crate::handle::SiloHandle;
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
pub(super) trait Wakes<S: Silo, J: GrainInterface>: ClockFlavor {
    /// `waking`, for the clock to keep.
    fn wake(waking: Waking<S, J>) -> Box<Self::Wake>;
}

impl<S, J> Wakes<S, J> for Local
where
    S: Route<J> + Route<ClockApi<Self>>,
    J: Woken<S>,
{
    fn wake(waking: Waking<S, J>) -> Box<<Self as ClockFlavor>::Wake> {
        Box::new(waking)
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
}

/// Tell the grain `key` that it is due, and wait until it answered: `false`
/// when it did not.
async fn answered<F, S, J>(silo: &SiloHandle<S>, key: &J::Key) -> bool
where
    F: Reaches<J, S, Mail<J, S>> + Crosses<S>,
    S: Route<J>,
    J: Woken<S>,
{
    let answer = Delivery::<F>::call::<S, J, Due>(silo, None, key.clone(), Due);
    ask(silo, answer).await.is_ok()
}

/// Tells a grain, as its silo drains, that it is due once some silo hosts it,
/// unless its reminders end with this silo.
struct Telling<S: Silo, J: GrainInterface>(Waking<S, J>);

/// Tells a grain that it is due, and the clock when the grain did not answer.
struct Nudging<S: Silo, J: GrainInterface> {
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
        let Self(Waking { key, silo }) = self;
        let Some(silo) = silo.hold() else {
            return clock::Told::Missed;
        };
        // No other silo has the grain's table then, wherever it lives next.
        if !<S as Route<J>>::host(&silo).store_outlives_silo() {
            return clock::Told::Lost;
        }
        match Delivery::<F>::await_host::<J, S>(&silo, key.clone()).await {
            Whereabouts::Somewhere => {}
            Whereabouts::Doubtful => return clock::Told::Missed,
            Whereabouts::Nowhere => return clock::Told::Nowhere,
        }
        if answered::<F, S, J>(&silo, &key).await {
            clock::Told::Answered
        } else {
            clock::Told::Missed
        }
    }
}

impl<F, S, J> Job<F> for Nudging<S, J>
where
    F: Wakes<S, J> + Reaches<J, S, Mail<J, S>> + Posts<S>,
    S: Route<J> + Route<ClockApi<F>>,
    J: Woken<S>,
{
    type Output = ();

    async fn run(self) {
        let Self { waking, retry } = self;
        let Some(silo) = waking.silo.hold() else {
            return;
        };
        if !answered::<F, S, J>(&silo, &waking.key).await {
            clock::missed::<F, S>(&silo, F::wake(waking), retry).await;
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
        silo: &SiloHandle<S>,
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
            key: key.clone(),
            silo: silo.waiting(),
        });
        let asked = Delivery::<F>::call::<S, ClockApi<F>, _>(silo, None, (), WakeAt { at, wake });
        match ask(silo, asked).await {
            Ok(Ok(())) => {
                self.told = wanted;
                Ok(())
            }
            Ok(Err(ClockFull)) | Err(_) => Err(NotArmed),
        }
    }
}
