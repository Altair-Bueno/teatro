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
use crate::host::Awaited;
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
pub(super) struct Waits<S: Silo> {
    /// The grains with reminders that move to other silos.
    pub(super) moved: Vec<RetireHook<S>>,
    /// The requests the silo's ingress had.
    pub(super) replied: Vec<RetireHook<S>>,
    /// What activators have queued, and the turns of stateless grains they
    /// started.
    pub(super) activators: Vec<Asker<S>>,
    /// What the other pinned grains have queued.
    pub(super) pinned: Vec<Asker<S>>,
    /// What pinned grains go on with that is in no mailbox.
    pub(super) settled: Vec<RetireHook<S>>,
    /// The one-way requests and outcomes on their way to other silos.
    pub(super) landed: Vec<RetireHook<S>>,
    /// Where the silo's ingress hears that it takes something from peers no
    /// more, to hold the end given until what it took of that left.
    pub(super) shutters: Vec<(Shut, Stopper<S>)>,
    /// The end of the silo's lease, as it then holds nothing the cluster
    /// must know about.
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

/// How a [drain](Running::drain) ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[must_use = "a drain cut short gave messages up"]
pub struct Drained {
    /// Whether the drain's [window](DrainConfig::window) passed first: it
    /// gave up what still waited for a retiring grain, unless another drain
    /// waited for that too, and left the activations still running, the
    /// requests still on their way through the silo's ingress with their
    /// replies, those waiting to be sent again included, of which no hook
    /// hears, and the futures of [`Boot::on_drain`] still pending, to the
    /// executor. Also set, with or without a window, when a response timeout
    /// after the activations ended some of those requests, from other silos or
    /// the silo's own that wait to be sent again, had not left, or when a reply
    /// to another silo, of any grain, was lost since the drain began: a link
    /// refused it, or the silo's spawner or ingress had no room for it. Also
    /// set when pinned grains, pools or stateless grains had not
    /// [finished](Self::unfinished) what the drain waits for by the window,
    /// or, without one, when none of it finished for a response timeout, and
    /// when one-way messages, or outcomes of a
    /// [`CallInto`](teatro::CallInto), were still on their way to other silos.
    /// Also when the silo gave up, since the drain began, such an outcome
    /// that a task of it carried, as no grain here took it in time. And when
    /// a message for a virtual grain, one way or a call, was given up since the
    /// drain began, whatever its deadline: one taken in for a retiring grain or
    /// left in its queue that no other silo took in time, as when none hosts
    /// the grain, or whose link never told whether it did, or one queued for a
    /// grain that could not be loaded or whose `Activated` turn failed. And
    /// when the silo's clock was gone, or said nothing by the window, before it
    /// told how many grains it left [unwoken](Self::unwoken). And when the
    /// silo's [persistent channel](crate::local::channel) did not say how many
    /// messages it keeps, or had not read yet what its log holds, so that
    /// [`kept`](Self::kept) is only what is known of.
    ///
    /// Giving up a reminder's firing, the [acknowledgement] of one, or what the
    /// clock tells a reminder grain does not set it by itself, as the reminder
    /// stays in its table and fires again. Such a message still under way as
    /// the window passes does, like any other.
    ///
    /// [acknowledgement]: teatro::system::Wanted::Acknowledgement
    ///
    /// Activations of virtual grains may still run then, which this does not
    /// tell apart: their silo is fenced and keeps their claims until its lease
    /// lapses. Whoever ends that lease sooner, as by revoking it in the
    /// directory while the process goes on, lets other silos run those grains
    /// beside them.
    pub cut_short: bool,
    /// How many activations ended during the drain without saving the
    /// turns they deferred, because the store refused or did not answer
    /// the save, or a save or clear that would have covered them, or
    /// answered it only after a fence's claims lapsed: those turns are
    /// lost, or may be, although their callers saw them succeed. Those lost as
    /// the drain begins, before its future first runs, may be counted as one
    /// activation, however many there were.
    pub unsaved: usize,
    /// How many one-way messages, calls whose outcome becomes a message
    /// included, pinned grains, pools and stateless grains had accepted and
    /// not finished as the drain returned: they came after the drain counted
    /// what it waits for, or it was cut short. A stateless grain counts from
    /// when its activation started, whatever message it waits for. An outcome
    /// of such a call counts too while a task of the silo carries it to its
    /// grain.
    ///
    /// They still run while the process goes on, and are lost if it stops
    /// first; the [silo](Silo::undelivered) does not hear
    /// of them. To have them run, keep the process up, or drain again, which
    /// waits for them anew. A message accepted after the drain looked is not
    /// counted. Only this silo's own grains can still send one by then: it
    /// [takes none](Running::drain) from its peers any more.
    ///
    /// A pinned grain that always has a message on its way to itself never
    /// lets a drain end cleanly, and grains that keep sending to each other
    /// may not. The messages of a grain this silo [shares](Host::share) count,
    /// whichever silo they came from.
    pub unfinished: usize,
    /// How many grains with [reminders](crate::Reminders) were given up, losing
    /// every reminder of each: for a whole response timeout the directory named
    /// no silo that could host the grain that keeps them, and their table is
    /// in a store that [ends with this silo](crate::Stores::outlives_silo). A
    /// silo without a network, which no other silo can stand in for, gives
    /// them up at once. It counts grains, not reminders.
    ///
    /// Not counted are those whose table outlives the silo, as nothing is
    /// lost: they fire once a silo that hosts them
    /// [finds](crate::Lookout) them there. Nor are those that another silo
    /// took over without the table, which stayed in this silo's store,
    /// although their reminders are lost: a clean drain does not say that such
    /// reminders live on.
    ///
    /// A drain [cut short](Self::cut_short) by its window while grains were
    /// still being told of their reminders leaves out those given up until
    /// then. The next drain waits for the others, and counts both. Of drains
    /// that run at once, only those that wait for the grains as the last is
    /// given up count them.
    pub unwoken: usize,
    /// How many messages the silo's [persistent channel](crate::local::channel)
    /// still kept in its log as the drain returned, at most: a grain may have
    /// settled some of them already without the channel having heard of it.
    /// They are not lost, but they run only while this silo's process goes on,
    /// or once this silo starts again on its log: no other silo runs them
    /// meanwhile. Until then a drain with some of them is
    /// [clean](Self::is_clean) all the same.
    ///
    /// Those that are held for their grain count, until they are
    /// [deleted](crate::Client::delete_entry). Not counted are those a sender
    /// did not hear `Ok` for yet that wait to be stored.
    ///
    /// Nor are those that the channel did not tell of, as it had not read all
    /// of its log yet or did not answer: the drain is then
    /// [cut short](Self::cut_short). So a count of zero means that none is left
    /// only in a drain that is not cut short.
    pub kept: usize,
}

impl Drained {
    /// Whether the drain did all it had to, lost no deferred turn, left no
    /// one-way message it saw [unfinished](Self::unfinished), and gave up no
    /// reminders that [end with the silo](Self::unwoken). A clean drain may still
    /// have [kept](Self::kept) messages that run only once this silo starts
    /// again on its log.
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
    /// Retire every activation of the silo's virtual grains, as an idle
    /// timeout does: each closes its mailbox, handles the requests already
    /// queued, saves its deferred turns and ends. From then on the silo
    /// starts no activation of them. [What is promised](crate#what-is-promised)
    /// says what callers can count on.
    ///
    /// A silo in a cluster sends messages to them, from its own grains and
    /// from other silos, to the silo holding the grain, asking the
    /// directory where that is without claiming the grain. A message for an
    /// activation still retiring, its own last turns' messages to its grain
    /// included, is taken in at once, as many as the grain's mailbox holds
    /// (the senders of the others wait for room, as for a full mailbox);
    /// once the activation ended, its task sends them on, one after the
    /// other in the order they came, to the grain's next activation on
    /// another silo; a message sent once the activation ended may overtake
    /// them. A message that cannot cross to another silo, such as an
    /// outcome or a request only the grain's own silo may send, is not
    /// taken in: its sender waits for the activation to end and is told
    /// where the grain lives next, as for any grain another silo holds, so
    /// that a [`Client::deliver_local`](crate::Client::deliver_local) hands
    /// it back. While no other silo may host the grain,
    /// its senders ask again until their message's deadline, then fail as
    /// for a fenced silo. Callers thus see a pause, not an error. A
    /// standalone silo has nowhere to send them, and hands them back
    /// undelivered.
    ///
    /// Resolves once every such activation ended, every message taken in
    /// for them was handed to the link of the silo holding the grain next,
    /// or given up, at the latest a response timeout after its activation
    /// ended or the message before it left, which has the drain
    /// [cut short](Drained::cut_short), every activation that had ended before, as when its
    /// store refused a save or the silo was fenced, was done handing on or
    /// giving up the requests it never ran, no sender waits for the directory
    /// to say where a grain lives, and every request that the silo's ingress
    /// had by the time the activations ended was handed on or answered, its
    /// reply taken by the link: replies of reads, failures and outcomes of a
    /// [`CallInto`](teatro::CallInto) included, and those of pinned and
    /// stateless grains too, as a drain should lose no reply. Those are the
    /// requests from other silos, one-way ones that found the ingress's
    /// [mailbox](crate::ClusterConfig::ingress_mailbox) full, or
    /// [as many held](crate::ClusterConfig::ingress_requests) as may be,
    /// included, and
    /// those that another silo refused or never received, the silo's own or
    /// sent on for another, which wait to be sent again.
    /// It waits for them for the response timeout at most once the
    /// activations ended, and reports that it was
    /// [cut short](Drained::cut_short) when one did not leave by then, or
    /// was lost since the drain began.
    ///
    /// Before it waits for those requests, the silo's [clock](crate::Clock)
    /// has handed the grains with reminders over to the silos that host them
    /// next. The drain waits for that as long as some silo may take such a
    /// grain, and gives the grain up once every answer of the directory during
    /// a whole response timeout named none. So the last silo of a cluster
    /// drains too, while a directory that never answers holds up a drain
    /// without a window. A silo without a network gives them up at once. Those
    /// whose reminders end with the silo are reported as
    /// [`unwoken`](Drained::unwoken).
    ///
    /// The drain then waits for the turns that stateless grains run for
    /// one-way messages, and after them for what pinned grains and pools run
    /// or hold in their mailboxes, the silo's system grains included, and then
    /// for the tasks that carry the outcomes of a
    /// [`CallInto`](teatro::CallInto) answered on this silo to their grains,
    /// those of the last turns it waited for included. It counts each of the
    /// three as it gets there, and does not wait for what comes later, such as
    /// a message one of those turns sends to another pinned grain, but reports
    /// what is [unfinished](Drained::unfinished) as it returns. Without a
    /// window, it waits for each of the three as long as something it counted
    /// there, of any grain, finishes within each response timeout, and is cut
    /// short otherwise: so ends a drain that a turn of a pinned or stateless
    /// grain itself awaits. When the requests before took the whole response
    /// timeout, it does not wait for any of this.
    ///
    /// While stateless grains keep running, requests of peers for them go to
    /// another silo that hosts the grain, from the start of the drain on and
    /// for as long as this silo runs, and the peer hears of that silo. They run
    /// here when the directory names none, or gave no answer by half of the
    /// time the request had left, as those of this silo itself always do.
    ///
    /// Before it waits for these three, the silo stops taking one-way messages,
    /// a [`CallInto`](teatro::CallInto) included, from peers for its pinned,
    /// pooled and stateless grains, also those a peer only sent on, so that a
    /// peer that never stops sending them keeps no drain from ending cleanly.
    /// It waits first until the mailboxes of their grains hold those it took.
    /// The peer then looks for another silo that hosts the grain, every
    /// [`fenced_retry`](crate::ClusterConfig::fenced_retry), and its silo
    /// [hears](Silo::undelivered) of the message as lost when none did by its
    /// deadline. Outcomes of calls are taken until just before the drain
    /// returns, and then refused in the same way. Calls go on being served, as
    /// their callers learn of a loss. **A silo that goes on running after
    /// a drain keeps refusing those messages for good**, also when the window
    /// passed, and when the future was dropped once the silo had begun to.
    ///
    /// After these three, it waits for what the silo's
    /// [persistent channel](crate::local::channel) had stored by then, as the
    /// grains that messages are for may live on other silos: as long as grains
    /// settle some of that within each response timeout, and for at most half
    /// of what is left of the window. The rest stays in the log and is counted
    /// as [`kept`](Drained::kept), which does not cut the drain short,
    /// unless the channel cannot tell how much it is. So the last silo of a
    /// cluster, with messages for grains that no silo hosts any more, waits one
    /// response timeout for them.
    ///
    /// Last, it waits until the peers took the one-way messages and the
    /// outcomes that the silo's links carry to them, and until what came back
    /// was sent again or reported lost. That takes until no message is on its
    /// way to any of these peers for a moment, within the window, or one
    /// response timeout without one, and is skipped when the wait before was
    /// cut short. Without a window it is skipped too, along with the waits for
    /// stateless and pinned grains, when the requests before took the whole
    /// response timeout, and the drain is then cut short.
    ///
    /// Pinned and stateless grains keep running, so that the last saves
    /// reach their stores. A silo in a cluster tells its directory as the
    /// drain starts that it [drains](teatro::system::Hosting::Draining), so
    /// that it gets no more grains and their senders wait for another silo. It
    /// keeps renewing its lease while activations retire, replies leave and
    /// pinned grains catch up, and ends the lease after that, so other silos
    /// may take its grains at once. Draining again waits for the same
    /// activations, those still handing on what they never ran or what was
    /// taken in for them included, and anew for pinned and stateless grains.
    ///
    /// The report tells whether a message was given up that an activation had
    /// queued or that was taken in for it, and counts, as
    /// [`unsaved`](Drained::unsaved), the activations that ended without saving
    /// the turns they deferred, from the beginning of the drain until it looks
    /// for the last time. Drains that run at once each tell of all that was
    /// lost so while they ran, whichever of them caused it. One whose window
    /// passed may count too few, but it is [cut short](Drained::cut_short)
    /// anyway.
    ///
    /// The drain takes at most `config`'s
    /// [window](DrainConfig::window), when it has one: once that passed,
    /// it gives up what still waits for a retiring grain, unless another
    /// drain waits for that too, stops waiting for what ended activations still
    /// hand on, for the futures of [`Boot::on_drain`], for the requests waiting
    /// to be sent again, for the replies to other silos and for pinned and
    /// stateless grains, leaving them to the executor, ends the lease, and
    /// returns [cut short](Drained::cut_short). When activations still run by then,
    /// it does not end the lease, as other silos could run their grains
    /// beside them. It fences the silo instead, as
    /// [`Fencer::fence_within`] does, and stops renewing the lease, which
    /// lapses with their claims as told below, also when the process stops.
    /// Until then their grains are served nowhere else and their senders on
    /// other silos wait, while a grain whose activation ended is free at
    /// once. Senders on this silo wait until the activation ended, or until
    /// their deadline: they cannot reach a grain that moved to another silo
    /// after the lapse while its old turn still runs here. A write
    /// turn that ends after the claims lapsed gets no reply. The silo claims
    /// nothing any more, and draining it again waits for those activations
    /// but does not end the lease.
    ///
    /// Otherwise it waits for the directory's answer
    /// to its first request to end the lease, but no longer past the
    /// window while the directory does not answer: the silo keeps asking,
    /// while the executor runs, for at most a lease
    /// ([`ClusterConfig::lease`](crate::ClusterConfig::lease)). A lease the
    /// directory never heard end, as while it does not answer, lapses on
    /// its own, with the claims and advertisements it holds, a lease and a
    /// renewal period ([`ClusterConfig::renew_every`](crate::ClusterConfig::renew_every))
    /// after the directory last confirmed it.
    ///
    /// Dropping the future instead leaves the activations retiring, and the
    /// lease not ended. While the executor runs, they go on handing on what
    /// was taken in for them: the drop itself gives no message up.
    ///
    /// Several drains may run at once, and the window of one ends only its own
    /// wait: what waits for activations still retiring, or for the directory,
    /// is given up then only when no other drain waits for these any more.
    /// What was taken in for an activation that has ended by then is handed on
    /// until the last window of the drains that waited as that began, or
    /// without a window if one of them has none; the requests it never ran are
    /// handed on whatever the windows. Either is given up at the latest as told
    /// above.
    ///
    /// The future is not `Send`: await it where the silo was built, or in
    /// the program's main task.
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
                let left = until.saturating_sub(silo.binding().now());
                let lapsed = pin!(silo.binding().sleep(left));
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
                let waits: [(_, Awaited<S>); 3] = [
                    (&activators, Ask::Wait),
                    (&pinned, Ask::Wait),
                    (&pinned, Ask::Carried),
                ];
                for (asked, ask) in waits {
                    settled = settled.and(crate::backlog::settle(silo, asked, ask, until).await);
                }
                settled = settled.and(pinned_settled.await);
                if until.is_some() || !settled.cut_short {
                    settled = settled.and(landed.await);
                }
                report = report.and(settled);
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
    /// Fence the silo, whose claims lapsed already, as the silo does when
    /// its lease ended: another silo may claim its grains now. Every
    /// activation of its virtual grains stops serving at once: it finishes
    /// the write turn it is running, which cannot be interrupted and, if it
    /// is saved or cleared, gets no reply, and the reads it is running, whose
    /// requests went to the grain already, saves the turns it deferred,
    /// and hands
    /// every request and one-way message still queued for it back to the
    /// silo, which sends each to the grain's next activation once the
    /// directory names it: on the silo that took the grain over, or here
    /// once this silo claimed it again. A message whose own deadline, or
    /// the response timeout, passes first is given up: its caller gets no
    /// reply, and the [silo](Silo::undelivered)
    /// hears of a one-way message.
    /// [What is promised](crate#what-is-promised) says what a fence may still
    /// let through.
    ///
    /// Until the silo's next confirmed renewal lifts the fence, it claims
    /// no grain: what it is sent meanwhile waits, and silos sending to it
    /// are told to try again once its claims lapsed. While the silo drains,
    /// this goes only for grains whose activation still runs on it.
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
