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
//! other, the fields of [`Drained`] say what stopping now loses: keep the
//! process up, or drain again.
//!
//! Without a [window](DrainConfig::window) a drain waits for every activation
//! to end. Give it one if something stops the process after a while, as
//! systemd and Kubernetes do: longer than your slowest turn, and shorter than
//! the time they leave you.
//!
//! # What a drain does
//!
//! - It retires every virtual activation the way an idle timeout does: each
//!   handles what was already queued, saves its deferred turns and ends. The
//!   silo starts no new ones.
//! - In a cluster, messages to virtual grains, including those that the last
//!   queued turns send, go to the silo holding each grain once known. Those for
//!   an activation still retiring are taken in and sent on, in order, once it
//!   ended, when they can cross to another silo. The senders of others, such as
//!   outcomes, wait for it to end and are told where the grain lives next.
//! - While the only silos that may have hosted a grain drain, its senders on
//!   every silo ask again for a host until their message's deadline, also once
//!   those silos left the directory. A silo that starts hosting the grain
//!   meanwhile, such as the same one restarted, gets the message. A message
//!   first sent after they left fails at once, as for any grain no silo hosts.
//! - A silo without a network hands messages back undelivered.
//! - Pinned and stateless grains keep running, so stores stay reachable for the
//!   last saves.
//!
//! [`Running::drain`] has each step in order. What becomes of a grain's state
//! on its next silo depends on its [`store`](crate::store).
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
//! more.
//!
//! That goes for each of several drains that ran at once, except for reminders.
//! A grain given up with them is told only to the drains that wait for the
//! silo's [clock](crate::Clock) right then, so look at the
//! [`unwoken`](Drained::unwoken) of all of them.
//!
//! A clean drain may still have [`kept`](Drained::kept) messages in the log of
//! a persistent channel. They run only once this silo starts again on that
//! log, so look at it before you retire a silo for good.
//!
//! ## After any other drain
//!
//! - [`cut_short`](Drained::cut_short): something was given up or is still
//!   under way. [`Silo::undelivered`] hears of the one-way messages given up
//!   while they waited for a retiring grain, and not of what may still be
//!   delivered while the process runs. Turns that outlast the window are fenced
//!   and their silo keeps their claims until its lease lapses, so no other silo
//!   runs those grains meanwhile.
//! - [`unfinished`](Drained::unfinished): the one-way messages, calls whose
//!   outcome becomes a message included, that pinned and stateless grains
//!   accepted and did not finish. The silo is not told of them, and they are
//!   lost if the process stops first.
//! - [`unsaved`](Drained::unsaved): activations that lost deferred turns,
//!   although their callers saw them succeed. The silo is not told of these
//!   either.
//! - [`unwoken`](Drained::unwoken): grains with [reminders](crate::Reminders)
//!   that no silo could take, as when the last one drains. Their reminders are
//!   lost with a store that ends with this silo. A store that outlives it keeps
//!   them until a silo that hosts them [looks through it](crate::Lookout), and
//!   leaves the drain clean.
//!
//! ## Limits of a drain
//!
//! - No drain covers a message that the silo itself sends to a pinned or
//!   stateless grain of its own after the drain's last look, or that such a
//!   grain sends to another silo once the drain found nothing on its way there.
//!   Peers add none by then, as the silo [declines](Running::drain) their
//!   one-way messages and outcomes for those grains.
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
//! - No drain waits for the attempts to deliver a
//!   [topic](crate::topic#what-happens-to-an-item)'s items. Those still being
//!   made when the process stops are lost without a report.
//!
//! ## After a fence
//!
//! A silo is fenced when it could not renew its lease in time, when the window
//! of a drain passed with activations still running, or when a
//! [`Fencer`] says so. A fence does as much as it can:
//!
//! - Queued messages go to the grain's next activation, but one may fail at its
//!   deadline or the response timeout.
//! - A write turn saved only after the claims lapsed gets no reply, though it
//!   may be stored.
//! - What a fenced silo still holds is lost if it stops for good.
//!
//! [`fence_margin`](crate::ClusterConfig::fence_margin) must outlast slow turns,
//! reads included.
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
//! replaces under its [`name`](crate::ClusterConfig::name) while the old process
//! still runs.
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
