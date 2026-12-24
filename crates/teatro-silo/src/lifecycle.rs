//! Start a silo, stop it, and know what is safe when one fails.
//!
//! A [`Boot`] collects the grains of a silo while you build it.
//! [`Boot::start`] starts them and gives you a [`Running`] silo.
//! [`Running::drain`] retires its virtual grains and tells what stopping now
//! would lose.
//!
//! # Starting and stopping
//!
//! ```
//! use core::time::Duration;
//! use teatro_silo::lifecycle::{Boot, DrainConfig, Drained, NotStarted};
//! use teatro_silo::silo::Silo;
//!
//! async fn run<S: Silo>(
//!     boot: Boot<S>,
//!     node: &'static S,
//!     stop: impl Future<Output = ()>,
//! ) -> Result<Drained, NotStarted> {
//!     let running = boot.start(node)?;
//!     stop.await;
//!     let window = Some(Duration::from_secs(20));
//!     Ok(running.drain(DrainConfig { window }).await)
//! }
//! ```
//!
//! Keep the executor running until the drain returns. Then ask
//! [`Drained::is_clean`]. After a clean drain, stop the process. After any
//! other, the fields of [`Drained`] say what is lost already and what stopping
//! now would lose too. For the latter, keep the process up, or drain again.
//! Either way, the silo goes on [refusing](#messages-a-drain-refuses) what a
//! drain stops taking from its peers.
//!
//! Without a [window](DrainConfig::window) a drain waits for every activation
//! to end. Give it one if something stops the process after a while, as
//! systemd and Kubernetes do: longer than your slowest turn, and shorter than
//! the time they leave you.
//!
//! # What a drain does
//!
//! The sections below follow the order of a drain. Pinned and stateless grains
//! keep running, so that the last saves reach their stores. What becomes of a
//! grain's state on its next silo depends on its [`store`](crate::store).
//!
//! ## Virtual grains
//!
//! The silo retires every activation of its virtual grains, as an idle timeout
//! does: each closes its mailbox, handles the requests already queued, saves
//! its deferred turns and ends. From then on the silo starts no activation of
//! them.
//!
//! A silo in a cluster sends messages to them, from its own grains and from
//! other silos, to the silo holding the grain. It asks the directory where that
//! is without claiming the grain.
//!
//! - A message for an activation still retiring, its own last turns' messages
//!   to its grain included, is taken in at once, as many as the grain's mailbox
//!   holds. The senders of the others wait for room, as for a full mailbox.
//! - Once the activation ended, its task sends on what was taken in, one after
//!   the other in the order it came, to the grain's next activation on another
//!   silo. A message sent once the activation ended may overtake them.
//! - A message that cannot cross to another silo, such as an outcome or a
//!   request only the grain's own silo may send, is not taken in. Its sender
//!   waits for the activation to end and is told where the grain lives next, as
//!   for any grain another silo holds. So
//!   [`Client::deliver_local`](crate::silo::Client::deliver_local) hands it
//!   back.
//!
//! While the only silos that may have hosted a grain drain, its senders on
//! every silo ask again for a host until their message's deadline, also once
//! those silos left the directory, and then fail as for a fenced silo. Callers
//! thus see a pause, not an error. A silo that starts hosting the grain
//! meanwhile, such as the same one restarted, gets the message. A message first
//! sent after they left fails at once, as for any grain no silo hosts. A silo
//! without a network has nowhere to send messages, and hands them back
//! undelivered.
//!
//! ## Grains with reminders
//!
//! The silo's [clock](crate::clock::Clock) hands the grains with reminders over
//! to the silos that host them next, before the drain waits for the requests of
//! other silos. The drain waits for that as long as some silo may take such a
//! grain. It gives the grain up once every answer of the directory during a
//! whole response timeout named no silo that could host the
//! [reminder grain](crate::reminder#where-the-reminder-grain-lives) that keeps
//! its reminders. So the last silo of a cluster drains too, while a directory
//! that never answers holds up a drain without a window. A silo without a
//! network, which no other silo can stand in for, gives them up at once. Those
//! whose reminders end with the silo are reported as
//! [`unwoken`](#unwoken-grains).
//!
//! ## Replies and requests of peers
//!
//! The drain waits until:
//!
//! - every retiring activation ended;
//! - every message taken in for them was handed to the link of the silo holding
//!   the grain next, or given up. It is given up at the latest a response
//!   timeout after its activation ended or the message before it left, and the
//!   drain is then [cut short](#cut-short);
//! - every activation that had ended before, as when its store refused a save
//!   or the silo was fenced, was done handing on or giving up the requests it
//!   never ran;
//! - no sender waits for the directory to say where a grain lives;
//! - every request that the silo's ingress had by the time the activations
//!   ended was handed on or answered, its reply taken by the link.
//!
//! A drain should lose no reply, so those include replies of reads, failures
//! and outcomes of a [`CallInto`](teatro::messaging::CallInto), and those of pinned
//! and stateless grains. The requests are those from other silos, including
//! one-way ones that found the ingress's
//! [mailbox](crate::cluster::ClusterConfig::ingress_mailbox) full, or
//! [as many held](crate::cluster::ClusterConfig::ingress_requests) as may be.
//! They are also those that another silo refused or never received, the silo's
//! own or sent on for another, which wait to be sent again. The drain waits for
//! them for the response timeout at most once the activations ended.
//!
//! While stateless grains keep running, requests of peers for them go to
//! another silo that hosts the grain, and the peer hears of that silo, from the
//! start of the drain on and for as long as this silo runs. They run here when
//! the directory names none, or gave no answer by half of the time the request
//! had left, as those of this silo itself always do.
//!
//! ## Messages a drain refuses
//!
//! Before it waits for pinned and stateless grains, the silo stops taking
//! one-way messages, a [`CallInto`](teatro::messaging::CallInto) included, from
//! peers for its pinned, pooled and stateless grains, also those a peer only
//! sent on. So a peer that never stops sending them keeps no drain from ending
//! cleanly. The drain waits first until the mailboxes of their grains hold what
//! the silo took. The peer then looks for another silo that hosts the grain,
//! every [`fenced_retry`](crate::cluster::ClusterConfig::fenced_retry), and its
//! silo [hears](crate::silo::Silo::undelivered) of the message as lost when none
//! did by its deadline.
//!
//! Outcomes of calls are taken until just before the drain returns, and then
//! refused in the same way. Calls go on being served, as their callers learn of
//! a loss.
//!
//! **A silo that goes on running after a drain keeps refusing those messages
//! for good**, also when the window passed, and when the future was dropped
//! once the silo had begun to.
//!
//! ## Stateless and pinned grains
//!
//! The drain then waits, in this order, for:
//!
//! 1. the turns that stateless grains run for one-way messages;
//! 2. what pinned grains and pools run or hold in their mailboxes, the silo's
//!    system grains included;
//! 3. the tasks that carry the outcomes of a
//!    [`CallInto`](teatro::messaging::CallInto) answered on this silo to their
//!    grains, those of the last turns it waited for included.
//!
//! It counts each of the three as it gets there, and does not wait for what
//! comes later, such as a message one of those turns sends to another pinned
//! grain, but reports what is [unfinished](#unfinished-messages) as it returns.
//!
//! Without a window, it waits for each of the three as long as something it
//! counted there, of any grain, finishes within each response timeout, and is
//! cut short otherwise: so ends a drain that a turn of a pinned or stateless
//! grain itself awaits. Without a window, when the requests before took the
//! whole response timeout, it does not wait for any of this and is cut short.
//!
//! ## Channels and messages on their way
//!
//! After these three, the drain waits for what the silo's
//! [persistent channel](crate::channel) had stored by then, as the grains that
//! messages are for may live on other silos. It waits as long as grains settle
//! some of that within each response timeout, and for at most half of what is
//! left of the window. The rest stays in the log and is counted as
//! [`kept`](#kept-messages), which does not cut the drain short, unless the
//! channel cannot tell how much it is. So the last silo of a cluster, with
//! messages for grains that no silo hosts any more, waits one response timeout
//! for them.
//!
//! Last, it waits until the peers took the one-way messages and the outcomes
//! that the silo's links carry to them, and until what came back was sent again
//! or reported lost. That takes until no message is on its way to any of these
//! peers for a moment, within the window, or one response timeout without one.
//! A passed window leaves no time for it. Without a window it is skipped when
//! the wait for pinned and stateless grains was cut short or left out.
//!
//! ## The lease
//!
//! A silo in a cluster tells its directory as the drain starts that it
//! [drains](teatro::system::Hosting::Draining), so that it gets no more grains
//! and their senders wait for another silo. It keeps renewing its lease while
//! activations retire, replies leave and pinned grains catch up, and ends the
//! lease after that, so other silos may take its grains at once.
//!
//! It waits for the directory's answer to its first request to end the lease,
//! but no longer past the window while the directory does not answer: the silo
//! keeps asking, while the executor runs, for at most a
//! [`lease`](crate::cluster::ClusterConfig::lease). A lease the directory never
//! heard end, as while it does not answer, lapses on its own, with the claims
//! and advertisements it holds, a lease and a
//! [`renew_every`](crate::cluster::ClusterConfig::renew_every) after the
//! directory last confirmed it.
//!
//! ## As the window passes
//!
//! Once the [window](DrainConfig::window) passed, the drain gives up what still
//! waits for a retiring grain, unless another drain waits for that too. It
//! stops waiting for what ended activations still hand on, for the futures of
//! [`Boot::on_drain`], for the requests waiting to be sent again, for the
//! replies to other silos and for pinned and stateless grains, leaving them to
//! the executor. It ends the lease and returns [cut short](#cut-short).
//!
//! When activations still run by then, it does not end the lease, as other
//! silos could run their grains beside them. It [fences](#after-a-fence) the silo
//! instead, as [`Fencer::fence_within`] does, and stops renewing the lease,
//! which lapses with their claims, also when the process stops.
//!
//! - Until then their grains are served nowhere else and their senders on other
//!   silos wait, while a grain whose activation ended is free at once.
//! - Senders on this silo wait until the activation ended, or until their
//!   deadline: they cannot reach a grain that moved to another silo after the
//!   lapse while its old turn still runs here.
//! - A write turn that ends after the claims lapsed gets no reply.
//! - The silo claims nothing any more. Draining it again waits for those
//!   activations but does not end the lease.
//!
//! ## Further and dropped drains
//!
//! Draining again waits for the same activations, those still handing on what
//! they never ran or what was taken in for them included, and anew for pinned
//! and stateless grains.
//!
//! Dropping the future of a drain leaves the activations retiring, and the
//! lease not ended. While the executor runs, they go on handing on what was
//! taken in for them: the drop itself gives no message up.
//!
//! Several drains may run at once, and the window of one ends only its own
//! wait: what waits for activations still retiring, or for the directory, is
//! given up then only when no other drain waits for these any more. What was
//! taken in for an activation that has ended by then is handed on until the
//! last window of the drains that waited as that began, or without a window if
//! one of them has none; the requests it never ran are handed on whatever the
//! windows. Either is given up at the latest [as told above](#replies-and-requests-of-peers).
//!
//! # What a drain reports
//!
//! [`Drained`] is [clean](Drained::is_clean) when it was not cut short and
//! counts no unsaved turns, unfinished messages or unwoken grains. Kept
//! messages leave it clean.
//!
//! ## Cut short
//!
//! [`cut_short`](Drained::cut_short) says that something was given up or is
//! still under way. It is set when:
//!
//! - the window passed first;
//! - with or without a window, a response timeout after the activations ended,
//!   requests from other silos, or the silo's own that wait to be sent again,
//!   had not left;
//! - a reply to another silo, of any grain, was lost since the drain began: a
//!   link refused it, or the silo's spawner or ingress had no room for it;
//! - pinned grains, pools or stateless grains had not
//!   [finished](#unfinished-messages) what the drain waits for by the window,
//!   or, without one, none of it finished for a response timeout;
//! - a pinned grain or a pool did not say within a response timeout what it
//!   still has;
//! - the silo's ingress did not confirm, by the window or within a response
//!   timeout, that it [takes no more](#messages-a-drain-refuses) from peers;
//! - one-way messages, or outcomes of a
//!   [`CallInto`](teatro::messaging::CallInto), were still on their way to
//!   other silos;
//! - since the drain began, the silo gave up such an outcome that a task of it
//!   carried, as no grain here took it in time;
//! - since the drain began, a message for a virtual grain, one way or a call,
//!   was given up, whatever its deadline: one taken in for a retiring grain or
//!   left in its queue that no other silo took in time, as when none hosts the
//!   grain, or whose link never told whether it did, or one queued for a grain
//!   that could not be loaded or whose `Activated` turn failed;
//! - the silo's clock was gone, or said nothing by the window, before it told
//!   how many grains it left [unwoken](#unwoken-grains);
//! - the silo's [persistent channel](crate::channel) did not say how many
//!   messages it keeps, or had not read yet what its log holds, so that
//!   [`kept`](#kept-messages) is only what is known of.
//!
//! Giving up a reminder's firing, the
//! [acknowledgement](teatro::system::Wanted::Acknowledgement) of one, or what
//! the clock tells a reminder grain does not set it by itself, as the reminder
//! stays in its table and fires again. Such a message still under way as the
//! window passes does, like any other.
//!
//! [`Silo::undelivered`] hears of the one-way messages given up while they
//! waited for a retiring grain, and not of what may still be delivered while
//! the process runs. For the latter, keep the process up, or drain again.
//!
//! Activations of virtual grains may still run, which the flag does not tell
//! apart: their silo is [fenced](#as-the-window-passes). Whoever ends its lease
//! sooner, as by revoking it in the directory while the process goes on, lets
//! other silos run those grains beside them.
//!
//! ## Unsaved turns
//!
//! [`unsaved`](Drained::unsaved) counts the activations that ended during the
//! drain without saving the turns they deferred, because the store refused or
//! did not answer the save, or a save or clear that would have covered them, or
//! answered it only after a fence's claims lapsed. Those turns are lost, or may
//! be, although their callers saw them succeed. The silo is not told of them.
//!
//! Those lost as the drain begins, before its future first runs, may be counted
//! as one activation, however many there were. Drains that run at once each
//! tell of all that was lost so while they ran, whichever of them caused it.
//! One whose window passed may count too few, but it is cut short anyway.
//!
//! ## Unfinished messages
//!
//! [`unfinished`](Drained::unfinished) counts the one-way messages, calls whose
//! outcome becomes a message included, that pinned grains, pools and stateless
//! grains had accepted and not finished as the drain returned. They came after
//! the drain counted what it waits for, or it was cut short. A stateless grain
//! counts from when its activation started, whatever message it waits for. An
//! outcome of such a call counts too while a task of the silo carries it to its
//! grain.
//!
//! They still run while the process goes on, and are lost if it stops first.
//! The silo does not [hear](crate::silo::Silo::undelivered) of them. To have them
//! run, keep the process up, or drain again, which waits for them anew.
//!
//! A message accepted after the drain looked is not counted. Only this silo's
//! own grains can still send one by then, as it [takes
//! none](#messages-a-drain-refuses) from its peers any more. A pinned grain that
//! always has a message on its way to itself never lets a drain end cleanly,
//! and grains that keep sending to each other may not. The messages of a grain
//! this silo [shares](crate::host::Host::share) count, whichever silo they came from.
//!
//! ## Unwoken grains
//!
//! [`unwoken`](Drained::unwoken) counts the grains with
//! [reminders](crate::reminder) that were
//! [given up](#grains-with-reminders), losing every reminder of each, as their
//! table is in a store that
//! [ends with this silo](crate::store::Stores::outlives_silo). It counts grains,
//! not reminders.
//!
//! Not counted are:
//!
//! - those whose table outlives the silo, as nothing is lost: they fire once a
//!   silo that hosts them [looks through it](crate::reminder::Lookout), and
//!   they leave the drain clean;
//! - those that another silo took over without the table, which stayed in this
//!   silo's store, although their reminders are lost: a clean drain does not
//!   say that such reminders live on.
//!
//! A drain cut short by its window while grains were still being told of their
//! reminders leaves out those given up until then. The next drain waits for the
//! others, and counts both. Of drains that run at once, only those that wait
//! for the grains as the last is given up count them, so look at the `unwoken`
//! of all of them.
//!
//! ## Kept messages
//!
//! [`kept`](Drained::kept) counts the messages that the silo's
//! [persistent channel](crate::channel) still kept in its log as the drain
//! returned, at most: a grain may have settled some of them already without the
//! channel having heard of it. They are not lost, but they run only while this
//! silo's process goes on, or once this silo starts again on its log: no other
//! silo runs them meanwhile. A drain with some of them is clean all the same,
//! so look at it before you retire a silo for good.
//!
//! Those that are held for their grain count, until they are
//! [deleted](crate::silo::Client::delete_entry). Not counted are those still
//! waiting to be stored, whose sender did not hear `Ok` yet. Nor are those that
//! the channel did not tell of, as it had not read all of its log yet or did
//! not answer: the drain is then cut short. So a count of zero means that none
//! is left only in a drain that is not cut short.
//!
//! # What is promised
//!
//! Nothing is lost or repeated in silence, as far as the way a silo stops
//! serving allows. Whoever sent a message can learn that it was not delivered,
//! by the error of its call or from [`Silo::undelivered`], except for what a
//! crash took and what is said below.
//!
//! ## After a clean drain
//!
//! A drain that returns [clean](Drained::is_clean) lost no message and failed
//! none within its deadline, but for the [limits](#limits-of-a-drain): callers
//! saw a pause. It waited for the activations, the requests of other silos,
//! what pinned and stateless grains had accepted, and the one-way messages and
//! [`CallInto`](teatro::messaging::CallInto) outcomes on their way to other
//! silos. Only a clean drain says that the process may stop without losing
//! more. That goes for each of several drains that ran at once, except for
//! [unwoken grains](#unwoken-grains). A clean drain may still have
//! [kept messages](#kept-messages).
//!
//! ## After any other drain
//!
//! The fields of [`Drained`] say [what is left](#what-a-drain-reports). Turns
//! that outlast the window are [fenced](#as-the-window-passes).
//!
//! ## Limits of a drain
//!
//! - No drain covers a message that the silo itself sends to a pinned or
//!   stateless grain of its own after the drain's last look, or that such a
//!   grain sends to another silo once the drain found nothing on its way there.
//!   Peers add none by then, as the silo [refuses](#messages-a-drain-refuses)
//!   their one-way messages and outcomes for those grains.
//! - Where channels are bounded, as on embassy, a drain may not know of a burst
//!   of peers' one-way messages, or of the silo's own outcomes, that was lost.
//! - Where no other silo can stand in, senders see more than a pause. A
//!   standalone silo hands messages back, and senders to grains that cannot
//!   leave their silo wait until their deadline.
//! - A reminder's firing, and what the clock tells a reminder grain, is given
//!   up sooner, once no silo can host its grain. The reminder stays in its
//!   table and fires again.
//! - A message that a link took and could not deliver, with nobody having told
//!   of a drain, may fail before its deadline once the drained silo left.
//! - No drain waits for the attempts to deliver the items of a
//!   [topic](crate::topic#what-happens-to-an-item) that the cluster itself
//!   serves. Those still being made when the process stops are lost without a
//!   report. An item that an outside source handed out stays with the source.
//! - A drain does not count the reminders of a store that ends with its silo
//!   when another silo takes their grain without them, so it may still be
//!   [clean](Drained::is_clean): see
//!   [reminders](crate::reminder#drains-and-crashes).
//!
//! ## After a fence
//!
//! A silo is fenced when it could not renew its lease in time, when the window
//! of a drain passed with activations still running, or when a [`Fencer`] says
//! so: another silo may then claim its grains. Every activation of its virtual
//! grains stops serving at once:
//!
//! - It finishes the write turn it is running, which cannot be interrupted and,
//!   if it is saved or cleared, gets no reply.
//! - It finishes the reads it is running, whose requests went to the grain
//!   already, and saves the turns it deferred.
//! - It hands every request and one-way message still queued for it back to the
//!   silo, which sends each to the grain's next activation once the directory
//!   names it: on the silo that took the grain over, or here once this silo
//!   claimed it again.
//!
//! A message whose own deadline, or the response timeout, passes first is given
//! up: its caller gets no reply, and [`Silo::undelivered`] hears of a one-way
//! message. [`Fencer::fence_within`] lets the activations serve what they
//! queued, and finish the reads they run, until
//! [`fence_margin`](crate::cluster::ClusterConfig::fence_margin) before the
//! claims lapse.
//!
//! Until the silo's next confirmed renewal lifts the fence, it claims no grain:
//! what it is sent meanwhile waits, and silos sending to it are told to try
//! again once its claims lapsed. While the silo drains, this goes only for
//! grains whose activation still runs on it.
//!
//! A fence does as much as it can:
//!
//! - A write turn saved only after the claims lapsed gets no reply, though it
//!   may be stored.
//! - What a fenced silo still holds is lost if it stops for good.
//!
//! `fence_margin` must outlast slow turns, reads included.
//!
//! A silo that does not learn of its fence in time, as when its process
//! stalled, goes on serving. A store that checks the entity tag then keeps the
//! saves that callers heard succeed: it refuses the late save once the next
//! activation saved and has not cleared the grain since. A late save before
//! that is taken, and the next activation reads what it had loaded until its
//! own save or clear conflicts, which fails that turn and reloads the grain. A
//! conflict loses the turns either activation deferred. One case stays open: a
//! late save that expects nothing stored, and lands after a clear that
//! succeeded, undoes it, as a cleared grain has no tag, like one never stored.
//!
//! ## After a crash
//!
//! A crash hands nothing over: what the silo had queued and the turns it
//! deferred are lost. A message runs at most once, unless its sender asked for
//! it to be sent again. One-way messages that a [persistent
//! channel](crate::local::channel) keeps are the exception: they run once this
//! silo starts again on its log, [which may repeat
//! one](crate::channel#when-a-message-runs). A [panic in any
//! grain](#when-a-grain-panics) is a crash too.
//!
//! ## One activation at a time
//!
//! A virtual grain has one activation at a time in the cluster, while turns end
//! before their silo's claims lapse. A turn that runs longer, having outlasted
//! a drain's window or a fence's margin, or in a process that stalled, runs
//! beside the next activation. So may a grain whose silo's lease someone
//! revokes in the directory while its process runs, or whose silo another
//! replaces under its [`name`](crate::cluster::ClusterConfig::name) while the old
//! process still runs.
//!
//! # When a grain panics
//!
//! **A panic in any grain ends the process**, on every binding, whether it
//! comes in a turn or outside of one, such as from the grain's `Default` or
//! from a wake-up the silo's clock hands on while the silo drains. Other silos
//! in the process, and everything else in it, end with it. The panic hook runs
//! first, then the process aborts: what the panicking turn itself held is
//! dropped on the way, and nothing outside of it. Where panics do not unwind,
//! as on a microcontroller, the panic handler decides instead. The last message
//! of the process names what panicked.
//!
//! Nothing of the turn that panicked is saved or answered, and turns that were
//! answered but [deferred](teatro::persistence::Persistence::Defer) their save
//! are lost. Other silos see a crash: they may claim this silo's grains once
//! the directory let its claims go, a [`lease`](crate::ClusterConfig::lease) and
//! a [`renew_every`](crate::ClusterConfig::renew_every) after the last renewal.
//! So have:
//!
//! - Something that starts the process again, such as systemd, Kubernetes or a
//!   watchdog.
//! - A [`name`](crate::ClusterConfig::name), with which the grains are free as
//!   soon as the silo is back.
//! - An eye on what is delivered again, as a message that always panics ends
//!   each silo that runs it. No setting stops one that a periodic reminder
//!   delivers; stopping or replacing that does.
//!   [`attempts`](crate::FiringConfig::attempts) limits one-shot reminders
//!   only, and counts such a firing if the store of their reminder grains
//!   outlives the silo.
//!
//! These end the process too: a panic in [`Silo::undelivered`], and one in a
//! loop that runs under [`fatal`](crate::binding::fatal), such as the listener,
//! the upkeep and the presence publisher of teatro-nats, and the lease watch
//! and the presence publisher of teatro-etcd.
//!
//! These do not: a panic that the grain catches itself, a future dropped
//! halfway through a turn, and a panic in a task beside the grains, such as
//! those that decode what a peer sent, or one the application spawned. On tokio
//! that ends only the task.
//!
//! [`Silo::undelivered`]: crate::silo::Silo::undelivered

pub use crate::config::DrainConfig;
pub use crate::host::boot::Boot;
pub use crate::host::boot::NotStarted;
pub use crate::host::running::Drained;
pub use crate::host::running::Fencer;
pub use crate::host::running::Running;
