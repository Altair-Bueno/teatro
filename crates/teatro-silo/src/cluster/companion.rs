//! Tasks that run beside a silo and end with its drain, such as a listener.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::type_name;
use core::error::Error;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::context::Client;
use crate::crash::fatal;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Shared;
use crate::flavor::SharedSilo;
use crate::flavor::Spawns;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Drained;
use crate::host::Fence;
use crate::host::Finished;
use crate::host::Stop;
use crate::host::Stopper;
use crate::host::finished;
use crate::host::running::Fencer;
use crate::spawner::Refused;

/// How a [`Companion`] ended. An error tells why it could not go on.
pub type CompanionResult = Result<(), Box<dyn Error + Send + Sync>>;

/// A task that runs beside a silo from its start to the end of its drain, such
/// as the listener where frames of its peers arrive, or what keeps a
/// directory tidy.
///
/// [`shared::accompany`](crate::shared::accompany) and
/// [`local::accompany`](crate::local::accompany) register one, as does a
/// [`Membership`](crate::cluster::Membership) for its two.
/// [What becomes of it](crate::lifecycle#tasks-beside-the-silo) when the silo
/// drains, or when the task ends sooner, is told there. `()` is one that does
/// nothing.
///
/// `F` is the flavour of the silo's tasks, [`Local`](crate::binding::Local) or
/// [`Shared`](crate::binding::Shared), which also says how to box the future.
///
/// # Examples
///
/// Hand what arrives on a channel to a grain, until the silo drained:
///
/// ```
/// use teatro::grain::GrainId;
/// use teatro::placement::SiloOnly;
/// use teatro_silo::binding::Shared;
/// use teatro_silo::cluster::{Accompanied, Companion, CompanionResult, SharedRoute};
/// use tokio::sync::mpsc::Receiver;
///
/// #[teatro::interface(name = "doc.gauge", version = 1, key = u8, placement = SiloOnly)]
/// trait GaugeApi {
///     fn measured(value: u32);
/// }
///
/// struct Readings(Receiver<u32>);
///
/// impl<S: SharedRoute<GaugeApi>> Companion<S, Shared> for Readings {
///     fn run(
///         mut self,
///         silo: Accompanied<S>,
///     ) -> core::pin::Pin<Box<dyn Future<Output = CompanionResult> + Send>> {
///         Box::pin(async move {
///             let client = silo.client();
///             let reading = async {
///                 while let Some(value) = self.0.recv().await {
///                     let gauge = GrainId::<GaugeApi>::new(1);
///                     let _given_back = client.request(&gauge, Measured { value }).await;
///                 }
///             };
///             match silo.until_drained(reading).await {
///                 Some(()) => Err("the sensor is gone".into()),
///                 None => Ok(()),
///             }
///         })
///     }
/// }
/// ```
pub trait Companion<S: Silo, F: Flavor>: Sized + 'static {
    /// Register on `boot` what the task needs of the silo before it starts,
    /// such as something to do [as a drain begins](Boot::on_drain). Nothing,
    /// by default.
    fn prepare(&self, _: &mut Boot<S>) {}

    /// The task, made as the executor first runs it, once the silo's grains
    /// started. On a silo of several threads that is on any of them, so the
    /// companion must be `Send` there. The task should end soon after the silo
    /// [drained](Accompanied::drained), as the drain waits for that.
    fn run(self, silo: Accompanied<S>) -> F::Boxed<CompanionResult>;
}

impl<S: Silo> Companion<S, Local> for () {
    fn run(self, _: Accompanied<S>) -> <Local as Flavor>::Boxed<CompanionResult> {
        Box::pin(ready(Ok(())))
    }
}

impl<S: Silo> Companion<S, Shared> for () {
    fn run(self, _: Accompanied<S>) -> <Shared as Flavor>::Boxed<CompanionResult> {
        Box::pin(ready(Ok(())))
    }
}

/// The silo a [`Companion`] runs beside.
pub struct Accompanied<S: Silo> {
    fencer: Fencer<S>,
    stop: Finished<S>,
    silo: SiloHandle<S>,
}

impl<S: Silo> fmt::Debug for Accompanied<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Accompanied").finish_non_exhaustive()
    }
}

impl<S: Silo> Accompanied<S> {
    /// Sends messages to the silo's grains, and hands it frames of its peers.
    #[must_use]
    pub fn client(&self) -> Client<S> {
        Client::new(&self.silo)
    }

    /// Fences the silo once the task learns that its lease ended.
    #[must_use]
    pub fn fencer(&self) -> Fencer<S> {
        self.fencer.clone()
    }

    /// Resolves once a drain asks the task to end, which it does after the
    /// silo's grains, replies and lease are gone.
    /// A silo that is never drained never does, and a
    /// [stop](crate::lifecycle#stopping-a-silo) may drop the task without it.
    pub async fn drained(self) {
        finished::<S>(self.stop).await;
    }

    /// What `work` ends with, or `None` once the silo [drained](Self::drained)
    /// first, and then `work` is dropped where it stands.
    pub async fn until_drained<T>(self, work: impl Future<Output = T>) -> Option<T> {
        match select(pin!(work), pin!(self.drained())).await {
            Either::Left((ended, _)) => Some(ended),
            Either::Right(((), _)) => None,
        }
    }

    /// The silo itself, for a listener, which takes a clone of the handle.
    #[must_use]
    pub const fn silo(&self) -> &SiloHandle<S> {
        &self.silo
    }
}

/// Starts one companion, and tells where a drain asks it to end.
pub(crate) type Escort<S> =
    Box<dyn FnOnce(&SiloHandle<S>, Vec<Fence<S>>) -> Result<Stopper<S>, Refused>>;

/// What [`shared::accompany`](crate::shared::accompany) and
/// [`local::accompany`](crate::local::accompany) ask of a task: the one bound
/// that lets code generic over the silo call them.
///
/// Every [`Companion`] is one on a silo whose binding runs the tasks of `F`.
/// For [`Shared`](crate::Shared), the companion must also be `Send` and the silo
/// a [`SharedSilo`]. There is nothing to implement.
pub trait Accompanies<S: Silo, F: Flavor>: Companion<S, F> {
    /// See [`shared::accompany`](crate::shared::accompany).
    fn accompany(self, boot: &mut Boot<S>);
}

impl<C, F, S> Accompanies<S, F> for C
where
    C: Companion<S, F>,
    F: Spawns<S::Binding> + Makes<Accompanying<C, S>>,
    S: Silo,
{
    fn accompany(self, boot: &mut Boot<S>) {
        self.prepare(boot);
        boot.accompany(Box::new(move |silo: &SiloHandle<S>, fences| {
            let (stopper, asked) = ChannelsOf::<S>::channel(Capacity::Unbounded);
            let (running, stop) = ChannelsOf::<S>::channel(Capacity::ONE);
            let job = Accompanying {
                silo: silo.waiting(),
                companion: self,
                fences,
                stop,
                asked,
                running,
            };
            F::spawn(silo.binding(), F::task(job)).map_err(|_task| Refused)?;
            Ok(stopper)
        }));
    }
}

/// The task around a companion's, which hears the drains for it.
pub(crate) struct Accompanying<C, S: Silo> {
    /// Held from the first poll on. One that is never polled, as when the
    /// executor refuses a later companion and the silo does not start, does not
    /// keep the silo.
    silo: Waiting<S>,
    companion: C,
    fences: Vec<Fence<S>>,
    /// Closed once the silo drained.
    stop: Finished<S>,
    /// Where each drain that wants the companion to end leaves what it waits
    /// for, to be dropped once the companion ended.
    asked: Stop<S>,
    /// Dropped to tell the companion that the silo drained.
    running: Done<S>,
}

impl<F: Flavor, C: Companion<S, F>, S: Silo> Job<F> for Accompanying<C, S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            silo,
            companion,
            fences,
            stop,
            asked,
            running,
        } = self;
        let start = move || {
            let silo = silo.hold()?;
            let fencer = Fencer::new(&silo, fences);
            Some(companion.run(Accompanied { fencer, stop, silo }))
        };
        fatal(
            type_name::<C>(),
            accompanying::<C, S, _>(start, asked, running),
        )
    }
}

impl<C: Companion<S, Self> + Send, S: SharedSilo> Makes<Accompanying<C, S>> for Shared {
    fn task(job: Accompanying<C, S>) -> <Self as Flavor>::Boxed<()> {
        Box::pin(Job::<Self>::run(job))
    }
}

/// Runs the task of the companion `C`, which `start` makes unless the silo is
/// gone.
async fn accompanying<C, S, T>(
    start: impl FnOnce() -> Option<T>,
    mut asked: Stop<S>,
    running: Done<S>,
) where
    S: Silo,
    T: Future<Output = CompanionResult> + Unpin,
{
    let Some(mut task) = start() else { return };
    let mut running = Some(running);
    let mut waiting = Vec::new();
    let ended = loop {
        match select(&mut task, ChannelsOf::<S>::recv(&mut asked)).await {
            Either::Left((ended, _)) => break ended,
            Either::Right((Some(drain), _)) => {
                waiting.push(drain);
                running = None;
            }
            // Nobody can drain the silo any more, so the task runs on, unless
            // a drain asked it to end before.
            Either::Right((None, _)) => break (&mut task).await,
        }
    };
    ended_with(type_name::<C>(), ended, running.is_none());
    // A drain that asks from here on finds the channel closed. Those that did
    // before stop waiting as what they left here is dropped.
    ChannelsOf::<S>::close(&mut asked);
    while let Some(drain) = ChannelsOf::<S>::try_recv(&mut asked) {
        drop(drain);
    }
}

/// Log a companion that failed: as an error when nobody had asked it to end.
#[cfg(feature = "tracing")]
fn ended_with(name: &'static str, ended: CompanionResult, asked: bool) {
    let Err(error) = ended else { return };
    if asked {
        tracing::warn!(
            target: crate::trace::CLUSTER,
            task = name,
            %error,
            "a task beside the silo failed as it ended"
        );
    } else {
        tracing::error!(
            target: crate::trace::CLUSTER,
            task = name,
            %error,
            "a task beside the silo failed, and the silo goes on without it"
        );
    }
}

#[cfg(not(feature = "tracing"))]
fn ended_with(_: &'static str, ended: CompanionResult, _: bool) {
    drop(ended);
}

/// Ask the companions behind `companions` to end, and wait until all did: until
/// the end of the drain's window, or for a response timeout when it has none.
pub(crate) async fn part<S: Silo>(
    silo: &SiloHandle<S>,
    companions: Vec<Stopper<S>>,
    until: Option<Duration>,
) -> Drained {
    if companions.is_empty() {
        return Drained::default();
    }
    // Where channels are bounded, more drains at once than one holds wait for
    // room rather than take the companion for ended.
    let ending = companions.iter().map(|companion| async move {
        if let Some(room) = ChannelsOf::<S>::reserve(companion).await {
            let (drain, ended) = ChannelsOf::<S>::channel(Capacity::ONE);
            ChannelsOf::<S>::send(room, drain);
            finished::<S>(ended).await;
        }
    });
    let timeout = silo.config().response_timeout;
    let until = until.unwrap_or_else(|| silo.binding().now().saturating_add(timeout));
    let lapsed = pin!(silo.binding().sleep_until(until));
    Drained {
        cut_short: matches!(select(join_all(ending), lapsed).await, Either::Right(_)),
        ..Drained::default()
    }
}

/// Running a task beside the silo, for this flavor.
pub(crate) mod local {
    use super::Accompanies;
    use super::Boot;
    use super::Local;
    use super::Silo;

    /// [`shared::accompany`](crate::shared::accompany), for a task that stays
    /// on the current thread.
    pub fn accompany<S: Silo>(boot: &mut Boot<S>, companion: impl Accompanies<S, Local>) {
        companion.accompany(boot);
    }
}

/// Running a task beside the silo, for this flavor.
pub(crate) mod shared {
    use super::Accompanies;
    use super::Boot;
    use super::Shared;
    use super::Silo;

    /// Run `companion` beside the silo once its grains started, and end it with
    /// the silo's drain, as
    /// [tasks beside the silo](crate::lifecycle#tasks-beside-the-silo) tells.
    pub fn accompany<S: Silo>(boot: &mut Boot<S>, companion: impl Accompanies<S, Shared>) {
        companion.accompany(boot);
    }
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt as _;

    use super::*;
    use crate::activator::model::Node;
    use crate::activator::model::node;

    /// As with more drains at once than a bounded channel holds.
    #[test]
    fn a_drain_that_finds_no_room_to_ask_waits_for_the_companion() {
        let (stopper, mut asked) = ChannelsOf::<Node>::channel(Capacity::ONE);
        let (first, _) = ChannelsOf::<Node>::channel(Capacity::ONE);
        assert!(ChannelsOf::<Node>::try_send(&stopper, first).is_ok());
        let silo = node();
        let mut drain = pin!(part(&silo, [stopper].into(), None));
        assert!(drain.as_mut().now_or_never().is_none(), "nobody was asked");

        assert!(ChannelsOf::<Node>::try_recv(&mut asked).is_some());
        assert!(drain.as_mut().now_or_never().is_none(), "nothing ended");
        let second = ChannelsOf::<Node>::try_recv(&mut asked);
        assert!(second.is_some(), "the drain did not ask");
        drop(second);
        let ended = drain.now_or_never();
        assert!(
            ended.is_some_and(|drained| drained.is_clean()),
            "the drain waits on"
        );
    }
}
