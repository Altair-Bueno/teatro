//! A started silo: draining it and fencing it.

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;

use crate::backlog::Glance;
use crate::binding::Binding as _;
use crate::binding::Silo;
use crate::config::DrainConfig;
use crate::handle::SiloHandle;
use crate::host::Ask;
use crate::host::Asker;
use crate::host::Awaited;
#[cfg(doc)]
use crate::host::Boot;
use crate::host::DrainHook;
use crate::host::Fence;
#[cfg(doc)]
use crate::host::Host;
use crate::host::Retire;
use crate::host::RetireHook;
use crate::host::Shut;
use crate::host::Standing;
use crate::host::Stopper;
use crate::host::call;

/// What a drain that may take until the instant given waits for once it
/// retired every activation, one after the other, as each may still hand
/// something to those after it. Each tells how that went.
///
/// The activations retire first, beside the futures of
/// [`Boot::on_drain`]. All the waits share the end of the drain's window.
/// Without one, the activations and [`moved`](Self::moved) have no limit, and
/// the others have their own. When the requests of [`replied`](Self::replied)
/// took a whole response timeout, the drain then leaves out what
/// [activators](Self::activators) and [pinned](Self::pinned) grains have
/// queued, [`settled`](Self::settled) and [`landed`](Self::landed), and is cut
/// short; it leaves out `landed` too when the waits before it were cut short.
/// The wait for the tasks of [`pinned`](Self::pinned) does not count for that:
/// an item that no subscriber takes costs other messages no wait.
///
/// Before the lease ends come the rounds of [`wake_and_retire`]. If an outcome
/// started an activation, the drain waits for [`landed`](Self::landed) once
/// more, as that may have sent something to other silos.
///
/// Each drain asks everything anew: a further one waits for the same
/// activations, those still handing on what they never ran included, and
/// for what pinned and stateless grains have by then. Dropping the future of
/// a drain leaves the activations retiring and the lease not ended, and
/// gives nothing up.
pub(super) struct Waits<S: Silo> {
    /// The grains with reminders that the clock wakes: those whose state
    /// outlives the silo are handed to other silos, and the others counted as
    /// lost.
    pub(super) moved: Vec<RetireHook<S>>,
    /// The requests from other silos that the silo's ingress had by the time
    /// the activations ended, and the silo's own that a peer refused or never
    /// received: each is handed on or answered, and its reply taken by the
    /// link, those of reads, failures and outcomes, and those of pinned and
    /// stateless grains, included, as a drain should lose none.
    pub(super) replied: Vec<RetireHook<S>>,
    /// What activators have queued, and the turns of stateless grains they
    /// started: the first that the drain waits for of what grains accepted,
    /// each of the three counted as the drain gets to it, not what comes
    /// later.
    pub(super) activators: Vec<Asker<S>>,
    /// What the other pinned grains have queued, waited for after the
    /// [activators](Self::activators), and then the tasks that carry the
    /// outcomes of calls answered on this silo or offer the items of topics,
    /// those of the last turns included. A task that shares an item out ends
    /// after those it started, which the drain may not have counted.
    pub(super) pinned: Vec<Asker<S>>,
    /// The persistent channel, which only a [stop](Running::stop) asks
    /// anything here, after all the others.
    pub(super) last: Vec<Asker<S>>,
    /// What pinned grains go on with that is in no mailbox.
    pub(super) settled: Vec<RetireHook<S>>,
    /// The one-way requests, outcomes and calls sent on that are on their way
    /// to other silos. A reply of any grain lost since the drain began, as a
    /// link refused it or the spawner or the ingress had no room for it, is
    /// told here and cuts the drain short.
    pub(super) landed: Vec<RetireHook<S>>,
    /// Where the silo's ingress hears that it takes something from peers no
    /// more, to hold the end given until what it took of that left. Requests
    /// are shut before the waits for pinned grains, outcomes just before the
    /// drain returns.
    pub(super) shutters: Vec<(Shut, Stopper<S>)>,
    /// The end of the silo's lease, as it then holds nothing the cluster
    /// must know about. The lease is renewed until here, while activations
    /// retire, replies leave and pinned grains catch up. A silo that let its
    /// lease lapse, as activations outlasted a window, is not left by a
    /// later drain either.
    pub(super) left: Vec<RetireHook<S>>,
    /// What is still to be told once all that is over.
    pub(super) drained: Vec<RetireHook<S>>,
}

/// A started silo, which [`drain`](Self::drain) empties and
/// [`stop`](Self::stop) ends.
pub struct Running<S: Silo> {
    pub(super) drains: Vec<DrainHook<S>>,
    pub(super) retiring: Vec<Retire<S>>,
    pub(super) waits: Waits<S>,
    pub(super) fences: Vec<Fence<S>>,
    /// Where the tasks beside the silo hear that they are to end.
    pub(super) companions: Vec<Stopper<S>>,
    // Last, so that the silo outlives what the rest tells it as it goes.
    pub(super) silo: SiloHandle<S>,
}

/// How a [drain](Running::drain) ended: what stopping the process now would
/// lose, and what is lost already.
///
/// [What a drain reports](crate::lifecycle#what-a-drain-reports) tells what
/// each field means and what may be done about it. After a
/// [stop](Running::stop), nothing is under way any more: what these fields say
/// still runs was [dropped](crate::lifecycle#stopping-a-silo).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[must_use = "a drain cut short gave messages up"]
pub struct Drained {
    /// Whether something was given up or is still under way, as when the
    /// drain's [window](DrainConfig::window) passed first. Activations may
    /// still run then. See [cut short](crate::lifecycle#cut-short).
    pub cut_short: bool,
    /// How many activations ended during the drain without saving the turns
    /// they deferred, although their callers saw them succeed. See
    /// [unsaved turns](crate::lifecycle#unsaved-turns).
    pub unsaved: usize,
    /// How many one-way messages pinned grains, pools and stateless grains had
    /// accepted and not finished. They still run while the process goes on. See
    /// [unfinished messages](crate::lifecycle#unfinished-messages).
    pub unfinished: usize,
    /// How many grains lost every [reminder](crate::Reminders) they had here,
    /// as their table is in a store that ends with this silo, whether or not
    /// another silo hosts them next. It counts grains, not reminders. See
    /// [unwoken grains](crate::lifecycle#unwoken-grains).
    pub unwoken: usize,
    /// How many messages the silo's [persistent channel](crate::local::channel)
    /// still keeps in its log, at most, of those it told of. They are not lost.
    /// See [kept messages](crate::lifecycle#kept-messages).
    pub kept: usize,
}

impl Drained {
    /// Whether the drain was not [cut short](Self::cut_short) and counts no
    /// [unsaved](Self::unsaved) turns, [unfinished](Self::unfinished) messages
    /// or [unwoken](Self::unwoken) grains. It may still have
    /// [kept](Self::kept) messages. See
    /// [after a clean drain](crate::lifecycle#after-a-clean-drain).
    #[must_use]
    pub const fn is_clean(&self) -> bool {
        !self.cut_short && self.unsaved == 0 && self.unfinished == 0 && self.unwoken == 0
    }

    /// What a part of a drain tells that only knows whether it was cut short.
    pub(crate) fn cut(cut_short: bool) -> Self {
        Self {
            cut_short,
            ..Self::default()
        }
    }

    /// What two parts of one drain tell together.
    pub(crate) const fn and(self, other: Self) -> Self {
        Self {
            cut_short: self.cut_short || other.cut_short,
            unsaved: self.unsaved.saturating_add(other.unsaved),
            unfinished: self.unfinished.saturating_add(other.unfinished),
            unwoken: self.unwoken.saturating_add(other.unwoken),
            kept: self.kept.saturating_add(other.kept),
        }
    }
}

impl<S: Silo> fmt::Debug for Running<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Running")
            .field("drains", &self.drains.len())
            .field("retiring", &self.retiring.len())
            .field("drained", &self.waits.left.len())
            .field("fences", &self.fences.len())
            .field("companions", &self.companions.len())
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Running<S> {
    /// A client of the silo, to call its grains with.
    #[must_use]
    pub fn client(&self) -> crate::silo::Client<S> {
        crate::silo::Client::new(&self.silo)
    }

    /// A handle of the silo, for what serves it from outside, such as a server
    /// that other processes connect to. Call grains with
    /// [`client`](Self::client).
    #[must_use]
    pub fn handle(&self) -> SiloHandle<S> {
        self.silo.clone()
    }

    /// Retire the silo's virtual grains, let what it took in finish or leave,
    /// and tell what stopping now would lose. `config` may bound the wait with
    /// a window.
    ///
    /// Dropping the future does not undo what the drain began. A silo that goes
    /// on running [refuses some messages](crate::lifecycle#messages-a-drain-refuses)
    /// for good. The future is not `Send`: await it where the silo was built,
    /// or in the program's main task.
    ///
    /// See [what a drain does](crate::lifecycle#what-a-drain-does).
    pub fn drain(&self, config: DrainConfig) -> impl Future<Output = Drained> + use<'_, S> {
        let silo = &self.silo;
        let began = silo.binding().now();
        let until = config.window.map(|window| began.saturating_add(window));
        let retiring = self.retiring.clone();
        let draining: Vec<_> = self.drains.iter().map(|drain| drain(silo)).collect();
        let moved = call(&self.waits.moved, silo, until);
        let replied = call(&self.waits.replied, silo, until);
        let activators = self.waits.activators.clone();
        let pinned = self.waits.pinned.clone();
        let shutters = self.waits.shutters.clone();
        let pinned_settled = call(&self.waits.settled, silo, until);
        let drained = call(&self.waits.drained, silo, until);
        let landed = call(&self.waits.landed, silo, until);
        let landed_again = call(&self.waits.landed, silo, until);
        let left = call(&self.waits.left, silo, until);
        let companions = self.companions.clone();
        async move {
            #[cfg(feature = "tracing")]
            tracing::info!(target: crate::trace::CLUSTER, "silo draining");
            let hooks = async move {
                let draining = pin!(join_all(draining));
                let Some(until) = until else {
                    draining.await;
                    return Drained::default();
                };
                let lapsed = pin!(silo.binding().sleep_until(until));
                Drained::cut(matches!(select(draining, lapsed).await, Either::Right(_)))
            };
            let retired = async {
                let firsts = activators.iter().map(|asked| Glance::at(silo, asked));
                let firsts = join_all(firsts).await;
                (firsts, retire(silo, &retiring, until, false).await)
            };
            let ((mut firsts, retired), hooked) = join(retired, hooks).await;
            let report = hooked.and(retired).and(moved.await);
            let retired = silo.binding().now();
            let mut report = report.and(replied.await);
            let replied = silo.binding().now();
            let in_time = replied.saturating_sub(retired) < silo.config().response_timeout;
            let shut = if until.is_some() || in_time {
                until
            } else {
                Some(replied)
            };
            let shut = crate::backlog::shut(silo, &shutters, Shut::Requests, shut).await;
            if until.is_some() || in_time {
                let mut settled = shut;
                for asked in [&activators, &pinned] {
                    let asked = crate::backlog::settle(silo, asked, Ask::Wait, until).await;
                    settled = settled.and(asked);
                }
                let carried = crate::backlog::settle(silo, &pinned, Ask::Carried, until).await;
                settled = settled.and(pinned_settled.await);
                if until.is_some() || !settled.cut_short {
                    settled = settled.and(landed.await);
                }
                report = report.and(settled).and(carried);
            } else {
                report.cut_short = true;
            }
            let asked = (&*activators, &*pinned);
            let (woke, woken) = wake_and_retire(silo, &retiring, asked, &mut firsts, until).await;
            let mut report = report.and(woken);
            if woke && (until.is_some() || !report.cut_short) {
                report = report.and(landed_again.await);
            }
            let report = report.and(left.await);
            let shut = until.or_else(|| report.cut_short.then(|| silo.binding().now()));
            let shut = crate::backlog::shut(silo, &shutters, Shut::Outcomes, shut).await;
            let report = report.and(shut);
            let looks = async {
                let look = |(asked, first)| crate::backlog::look(silo, asked, first, began);
                // A task that the spawner counts no more told the activators
                // of its outcome before, so they are asked after it.
                let pinned = join_all(pinned.into_iter().map(|asked| look((asked, None)))).await;
                let activators = activators.into_iter().zip(firsts.into_iter().map(Some));
                (pinned, join_all(activators.map(look)).await)
            };
            let ((pinned, activators), drained) = join(looks, drained).await;
            let looks = pinned.into_iter().chain(activators);
            let mut report = looks.fold(report.and(drained), Drained::and);
            // Turns that go on may still await replies, which a listener among
            // the companions brings. What is unsaved or unwoken is lost
            // already.
            if !report.cut_short && report.unfinished == 0 {
                report = report.and(crate::cluster::part(silo, companions, until).await);
            }
            #[cfg(feature = "tracing")]
            if report.is_clean() {
                tracing::info!(target: crate::trace::CLUSTER, "silo drained");
            } else {
                tracing::warn!(target: crate::trace::CLUSTER, ?report, "silo drained, cut short");
            }
            report
        }
    }

    /// [`drain`](Self::drain) the silo, then drop its grains and every other
    /// task it runs, and tell what that lost. Once this returns, the silo runs
    /// nothing, and its [`Binding`](crate::Binding) may run another silo.
    ///
    /// That includes the [tasks beside the
    /// silo](crate::lifecycle#tasks-beside-the-silo): one that the drain left
    /// running is dropped at its next `await`, maybe without having been asked
    /// to end. What such a task started elsewhere, as with `tokio::spawn`, is
    /// not the silo's, and goes on.
    ///
    /// Whoever still waits for a message hears what became of it. A message
    /// whose turn never began is refused, and one whose turn was cut off gets
    /// no reply.
    ///
    /// Give a [window](DrainConfig::window). `DrainConfig::default()` has none,
    /// and with it this never returns while a turn of a virtual grain does not
    /// end. Do not await this in a task of the silo's
    /// own binding, which would then wait for itself, and do not drop the
    /// future before it ends: the silo would go on running, with nothing left
    /// to stop it.
    ///
    /// The silo's memory is not given back yet: a silo of a few grains keeps
    /// about 11 KB, 11,316 bytes on embassy on a 64-bit host, each time one is
    /// started and stopped.
    ///
    /// See [stopping a silo](crate::lifecycle#stopping-a-silo).
    pub async fn stop(self, config: DrainConfig) -> Drained {
        let silo = &self.silo;
        let began = silo.binding().now();
        let drained = self.drain(config).await;
        let grains = self.waits.activators.iter().chain(&self.waits.pinned);
        let closed = crate::backlog::close(silo, grains, began).await;
        // The others may still hand these something as they refuse what they
        // had.
        let last = crate::backlog::close(silo, &self.waits.last, began);
        let ingress = crate::backlog::shut(silo, &self.waits.shutters, Shut::All, None);
        let (last, ingress) = join(last, ingress).await;
        let closed = closed.and(last).and(ingress);
        let report = Drained {
            cut_short: drained.cut_short || closed.cut_short,
            unsaved: drained.unsaved.max(closed.unsaved),
            unfinished: closed.unfinished,
            ..drained
        };
        silo.binding().end().await;
        #[cfg(feature = "tracing")]
        tracing::info!(target: crate::trace::CLUSTER, ?report, "silo stopped");
        report
    }

    /// A handle that fences the silo from wherever its directory learns
    /// that the silo's lease ended, sooner than the next renewal would.
    #[must_use]
    pub fn fencer(&self) -> Fencer<S> {
        Fencer::new(&self.silo, self.fences.clone())
    }
}

/// Retire the activations of every interface by `until`, if given, for the
/// `last` time before the lease ends or not.
async fn retire<S: Silo>(
    silo: &SiloHandle<S>,
    retiring: &[Retire<S>],
    until: Option<Duration>,
    last: bool,
) -> Drained {
    let retired = join_all(retiring.iter().map(|retire| retire(silo, until, last))).await;
    retired.into_iter().fold(Drained::default(), Drained::and)
}

/// Retire the activations that outcomes of calls woke as the silo drained, and
/// wait for what those had under way, round after round, until no outcome woke
/// one since the round before: `firsts` is what the activators told before.
/// Returns whether one did. The rounds end with the drain's window, or,
/// without one, the response timeout after they begin. The activations woken by
/// then are still asked to retire, and the drain is cut short.
///
/// On a silo with a network, which claims the grains it wakes, the activators
/// hear in the first round without such an activation, or in the last one, that
/// no outcome wakes a grain any more. One woken just before gets another round.
/// So nothing is claimed as the lease ends, nor does an activation run that the
/// membership did not hear of.
async fn wake_and_retire<S: Silo>(
    silo: &SiloHandle<S>,
    retiring: &[Retire<S>],
    (activators, pinned): (&[Asker<S>], &[Asker<S>]),
    firsts: &mut [Glance<S>],
    until: Option<Duration>,
) -> (bool, Drained) {
    let begun = silo.binding().now();
    let until = until.unwrap_or_else(|| begun.saturating_add(silo.config().response_timeout));
    let mut report = Drained::default();
    let mut closed = silo.network().is_none();
    let mut any = false;
    loop {
        let woke = any_woke(silo, activators, firsts).await;
        any |= woke;
        if closed && !woke {
            return (any, report);
        }
        let last = silo.binding().now() >= until;
        let ends = !closed && (last || !woke);
        closed |= ends;
        report = report.and(retire(silo, retiring, Some(until), ends).await);
        if last {
            let woke = woke || any_woke(silo, activators, firsts).await;
            report.cut_short |= woke;
            return (any || woke, report);
        }
        if !woke {
            continue;
        }
        let waits: [(_, Awaited<S>); 3] = [
            (activators, Ask::Wait),
            (pinned, Ask::Wait),
            (pinned, Ask::Carried),
        ];
        for (asked, ask) in waits {
            report = report.and(crate::backlog::settle(silo, asked, ask, Some(until)).await);
        }
    }
}

/// Whether an outcome woke an activation since the activators last told, as
/// `firsts` has it.
async fn any_woke<S: Silo>(
    silo: &SiloHandle<S>,
    activators: &[Asker<S>],
    firsts: &mut [Glance<S>],
) -> bool {
    let woke = firsts.iter_mut().zip(activators);
    let woke = join_all(woke.map(|(first, asked)| first.woke(silo, asked))).await;
    woke.contains(&true)
}

/// Fences a started silo, from [`Running::fencer`].
#[derive_where(Clone)]
pub struct Fencer<S: Silo> {
    fences: Vec<Fence<S>>,
    silo: SiloHandle<S>,
}

impl<S: Silo> fmt::Debug for Fencer<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fencer")
            .field("fences", &self.fences.len())
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Fencer<S> {
    pub(crate) fn new(silo: &SiloHandle<S>, fences: Vec<Fence<S>>) -> Self {
        let silo = silo.clone();
        Self { fences, silo }
    }

    /// Fence the silo, whose claims lapsed already, as the silo does when its
    /// lease ended: its virtual grains stop serving, and another silo may
    /// claim them now.
    ///
    /// See [after a fence](crate::lifecycle#after-a-fence).
    pub fn fence(&self) {
        self.fence_until(self.silo.binding().now());
    }

    /// [`fence`](Self::fence), for a silo whose claims lapse `window` from
    /// now: its activations keep serving what they queued, and let the
    /// reads they run finish, until
    /// [`fence_margin`](crate::ClusterConfig::fence_margin) before then.
    pub fn fence_within(&self, window: Duration) {
        self.fence_until(self.silo.binding().now().saturating_add(window));
    }

    /// Fence the silo, whose claims lapse at `lapse` on the binding's
    /// clock.
    fn fence_until(&self, lapse: Duration) {
        #[cfg(feature = "tracing")]
        tracing::warn!(target: crate::trace::CLUSTER, "silo fenced: its lease ended");
        for fence in &self.fences {
            fence(&self.silo, Standing::Fenced(lapse));
        }
    }
}
