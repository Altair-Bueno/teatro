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
use crate::host::Ask;
use crate::host::Asker;
#[cfg(doc)]
use crate::host::Boot;
use crate::host::DrainHook;
use crate::host::Fence;
#[cfg(doc)]
use crate::host::Host;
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
    /// stateless grains, included, as a drain should lose none. A reply of any
    /// grain lost since the drain began, as a link refused it or the spawner
    /// or the ingress had no room for it, cuts the drain short.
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
    /// What pinned grains go on with that is in no mailbox.
    pub(super) settled: Vec<RetireHook<S>>,
    /// The one-way requests and outcomes on their way to other silos.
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

/// A started silo, which [`drain`](Self::drain) shuts down gracefully.
pub struct Running<S: Silo> {
    pub(super) silo: &'static S,
    pub(super) drains: Vec<DrainHook<S>>,
    pub(super) retiring: Vec<RetireHook<S>>,
    pub(super) waits: Waits<S>,
    pub(super) fences: Vec<Fence<S>>,
}

/// How a [drain](Running::drain) ended: what stopping the process now would
/// lose, and what is lost already.
///
/// [What a drain reports](crate::lifecycle#what-a-drain-reports) tells what
/// each field means and what may be done about it.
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

    /// What two parts of one drain tell together.
    pub(super) const fn and(self, other: Self) -> Self {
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
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Running<S> {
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
    pub fn drain(&self, config: DrainConfig) -> impl Future<Output = Drained> + use<S> {
        let silo = self.silo;
        let began = silo.binding().now();
        let until = config.window.map(|window| began.saturating_add(window));
        let retiring: Vec<_> = self
            .retiring
            .iter()
            .map(|retire| retire(silo, until))
            .collect();
        let draining: Vec<_> = self.drains.iter().map(|drain| drain(silo)).collect();
        let moved = call(&self.waits.moved, silo, until);
        let replied = call(&self.waits.replied, silo, until);
        let activators = self.waits.activators.clone();
        let pinned = self.waits.pinned.clone();
        let shutters = self.waits.shutters.clone();
        let pinned_settled = call(&self.waits.settled, silo, until);
        let drained = call(&self.waits.drained, silo, until);
        let landed = call(&self.waits.landed, silo, until);
        let left = call(&self.waits.left, silo, until);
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
                Drained {
                    cut_short: matches!(select(draining, lapsed).await, Either::Right(_)),
                    ..Drained::default()
                }
            };
            let retired = async {
                let firsts = activators.iter().map(|asked| Glance::at(silo, asked));
                let firsts = join_all(firsts).await;
                (firsts, join_all(retiring).await)
            };
            let ((firsts, retired), hooked) = join(retired, hooks).await;
            let report = retired.into_iter().fold(hooked, Drained::and);
            let report = report.and(moved.await);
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
            let report = report.and(left.await);
            let shut = until.or_else(|| report.cut_short.then(|| silo.binding().now()));
            let shut = crate::backlog::shut(silo, &shutters, Shut::Outcomes, shut).await;
            let report = report.and(shut);
            let activators = activators.into_iter().zip(firsts.into_iter().map(Some));
            let looks = activators.chain(pinned.into_iter().map(|asked| (asked, None)));
            let looks = looks.map(|(asked, first)| crate::backlog::look(silo, asked, first, began));
            let (looks, drained) = join(join_all(looks), drained).await;
            let report = looks.into_iter().fold(report.and(drained), Drained::and);
            #[cfg(feature = "tracing")]
            if report.is_clean() {
                tracing::info!(target: crate::trace::CLUSTER, "silo drained");
            } else {
                tracing::warn!(target: crate::trace::CLUSTER, ?report, "silo drained, cut short");
            }
            report
        }
    }

    /// A handle that fences the silo from wherever its directory learns
    /// that the silo's lease ended, sooner than the next renewal would.
    #[must_use]
    pub fn fencer(&self) -> Fencer<S> {
        Fencer {
            silo: self.silo,
            fences: self.fences.clone(),
        }
    }
}

/// Fences a started silo, from [`Running::fencer`].
#[derive_where(Clone)]
pub struct Fencer<S: Silo> {
    silo: &'static S,
    fences: Vec<Fence<S>>,
}

impl<S: Silo> fmt::Debug for Fencer<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fencer")
            .field("fences", &self.fences.len())
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Fencer<S> {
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
            fence(self.silo, Standing::Fenced(lapse));
        }
    }
}
