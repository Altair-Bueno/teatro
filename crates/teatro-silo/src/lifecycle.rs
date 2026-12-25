//! Start a silo, stop it, and know what is safe when one fails.
//!
//! A [`Boot`] collects the grains of a silo while you build it,
//! [`Boot::start`] starts them, and [`Running::drain`] stops the silo and
//! tells, in a [`Drained`], what was lost.
//!
//! # Starting and stopping
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, LocalHandle, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! # use teatro::system::spawn::SpawnApi;
//! # use teatro_silo::binding::LocalTask;
//! # use teatro_silo::host::{Host, HostConfig, Stored, StoredConfig};
//! # use teatro_silo::silo::{Silo, SiloConfig};
//! # use teatro_silo::store::MemoryStores;
//! # use teatro_silo::{Standalone, local};
//! # use teatro_tokio::TokioLocal;
//! use core::time::Duration;
//! use teatro_silo::lifecycle::{Boot, DrainConfig};
//! use teatro_silo::silo::Client;
//! #
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # pub trait LampApi {
//! #     fn switch(on: bool);
//! # }
//! # #[derive(Clone, Default, LocalDispatch)]
//! # pub struct Lamp(bool);
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl Virtual for Lamp {}
//! # impl<C> LocalHandle<Switch, C> for Lamp {
//! #     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
//! #         self.0 = on;
//! #         Ok(())
//! #     }
//! # }
//! # struct Node {
//! #     binding: TokioLocal,
//! #     config: SiloConfig,
//! #     spawner: Host<SpawnApi<LocalTask>, Self>,
//! #     lamps: Stored<Lamp, Self>,
//! # }
//! # impl Silo for Node {
//! #     type Binding = TokioLocal;
//! #     type Flavor = teatro_silo::binding::Local;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &TokioLocal { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//! # teatro_silo::routes!(Node {
//! #     SpawnApi<LocalTask> => spawner,
//! #     stored LampApi = Lamp => lamps,
//! # });
//!
//! async fn serve(
//!     boot: Boot<Node>,
//!     node: &'static Node,
//!     stop: impl Future<Output = ()>,
//! ) -> Result<(), Box<dyn core::error::Error>> {
//!     let running = boot.start(node)?;
//!     Client::new(node).grain::<LampApi>(1_u8).switch(true).await?;
//!
//!     stop.await;
//!     let window = Some(Duration::from_secs(20));
//!     let drained = running.drain(DrainConfig { window }).await;
//!     if !drained.is_clean() {
//!         eprintln!("not safe to stop yet: {drained:?}");
//!         // Drain again, or keep the process up.
//!     }
//!     Ok(())
//! }
//! #
//! # fn main() -> Result<(), Box<dyn core::error::Error>> {
//! #     let runtime = tokio::runtime::Builder::new_current_thread()
//! #         .enable_time()
//! #         .build()?;
//! #     runtime.block_on(async {
//! #         let binding = TokioLocal::current()?;
//! #         let mut boot = Boot::new();
//! #         let node: &'static Node = Box::leak(Box::new(Node {
//! #             spawner: local::spawner(&mut boot, HostConfig::default()),
//! #             lamps: local::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
//! #             config: SiloConfig::default(),
//! #             binding: binding.clone(),
//! #         }));
//! #         binding.run_until(serve(boot, node, core::future::ready(()))).await
//! #     })
//! # }
//! ```
//!
//! Keep the executor running until the drain returns. After a clean drain, stop
//! the process; after any other, see [what it reports](#what-a-drain-reports).
//!
//! Without a [window](DrainConfig::window) a drain waits for every activation
//! to end, but only for a while for those that [outcomes](#outcomes-of-calls)
//! started. If something stops the process after a while, as systemd and
//! Kubernetes do, give a window longer than your slowest turn and shorter than
//! that.
//!
//! ## Settings
//!
//! | Setting | Default | What it bounds |
//! |---|---|---|
//! | [`window`](DrainConfig::window) | none | a whole drain |
//! | [`response_timeout`](crate::silo::SiloConfig::response_timeout) | 30 s | waits within a drain, such as for replies, and, without a window, how long a drain goes on for the grains that [outcomes](#outcomes-of-calls) started |
//! | [`lease`](crate::cluster::ClusterConfig::lease) | 30 s | how long the silo's claims hold without renewal |
//! | [`renew_every`](crate::cluster::ClusterConfig::renew_every) | 10 s | the time between renewals; claims outlast the lease by it |
//! | [`fence_margin`](crate::cluster::ClusterConfig::fence_margin) | 2 s | how long before its claims lapse a fenced silo stops serving |
//! | [`fenced_retry`](crate::cluster::ClusterConfig::fenced_retry) | 1 s | how soon a peer refused by a fenced silo asks again |
//!
//! # What a drain does
//!
//! It retires the virtual grains while the others keep running, so that the
//! last saves reach their stores.
//!
//! | Kind | What a drain does |
//! |---|---|
//! | Virtual | Each activation handles what was queued, saves its deferred turns and ends, and no new one starts, but for the [outcomes of calls](#outcomes-of-calls) when no other silo hosts the grain. In a cluster, its messages go on to the grain's next silo, so callers see a pause, not an error. |
//! | With [reminders](crate::reminder) | Where their store outlives the silo, the [silo's clock](crate::clock#drain) hands them to the silos that host them next. Otherwise they are [lost and counted](#unwoken-grains). |
//! | Stateless | Keep running. From the start of the drain on, requests of peers go to another silo that hosts the grain, and run here when the directory names none in time. The drain waits for the turns of one-way messages. |
//! | Pinned and pools | Keep running. The drain waits for what they had queued when it got to them, not for what comes later. |
//! | [Topics](crate::topic) | The drain waits for the items that this silo is offering, those not yet offered to every subscriber included. |
//! | [Persistent channels](crate::channel) | The drain waits while grains settle what was stored, for at most half of what is left of the window. The rest stays in the log. |
//!
//! It also waits for replies and requests of other silos to leave, a response
//! timeout at most once the activations ended, and for the messages, the
//! outcomes and the calls it sends on for them that are on their way. Last, it
//! asks the directory to end the silo's lease, so that other silos may take its
//! grains at once. While the directory does not answer, the silo keeps asking
//! for at most a `lease`, also after a drain whose window passed has returned.
//! A lease it never heard end lapses a `lease` and a `renew_every` after the
//! last renewal.
//!
//! Without a window it waits for pinned and stateless grains while something
//! of theirs finishes within each response timeout, so a drain awaited by one
//! of their own turns ends cut short. So does one with an item of a topic that
//! no subscriber takes, or whose next attempt is further away than that. A
//! directory that never answers holds up such a drain of a silo with reminders
//! in a store that outlives it.
//!
//! You may drain again, which waits anew. Dropping a drain's future undoes
//! nothing. Of several drains at once, the window of one ends only its wait.
//! Yet it may cut the others short, as [outcomes](#outcomes-of-calls) may start
//! no grain from then on.
//!
//! ## Outcomes of calls
//!
//! In a cluster, the outcome of a
//! [`LocalCallInto`](teatro::messaging::LocalCallInto) goes to the grain's next silo.
//! Where no other silo hosts the grain, as on the last one of a cluster or
//! without a network, it starts the grain here again when the grain retired
//! for the drain or was not active. The drain has it retire once
//! more, and waits for the calls it made and for their outcomes, until an
//! outcome starts no grain. That ends with the window, or without one a
//! [`response_timeout`](crate::silo::SiloConfig::response_timeout) after the
//! drain waited for all else. If outcomes still start calls by then, or a woken
//! grain is still in a turn or waits for an outcome, the drain is
//! [cut short](#cut-short). Once a drain gave up waiting for activations, and
//! until the silo drains again, outcomes start nothing: [`Silo::undelivered`]
//! hears of them. In a cluster, they start nothing for good once a drain is
//! about to end the lease, as the silo then holds no grain. The silo also hears
//! of outcomes that a grain had queued when its store refused a turn.
//!
//! A woken grain cannot reach a virtual grain of the silo that is not active,
//! nor start or stop a reminder. The turn that tries hears so at once: a send
//! or a `call_into` returns [`Undelivered`](teatro::messaging::Undelivered),
//! and no outcome follows. A send through a [persistent channel](crate::channel)
//! is [kept](#kept-messages) instead, and runs once the silo starts again.
//!
//! ## Tasks beside the silo
//!
//! A task registered with [`shared::accompany`](crate::shared::accompany), as
//! the listener and the upkeep of a
//! [`Membership`](crate::cluster::Membership) are, starts after the grains. The
//! drain asks it to end last of all, once grains, replies and the lease are
//! gone, and waits for it: until the window passes, or without a window for a
//! response timeout. One that still runs by then makes the drain
//! [cut short](#cut-short). The drain does not abort it: drain again to wait
//! for it once more, or [stop](#stopping-a-silo) the silo, which drops it.
//! Where the binding has no room for a task, it never runs, and
//! [`Boot::start`] says [`NotStarted::Refused`].
//!
//! - A drain that was cut short before that, or that left messages
//!   [unfinished](#unfinished-messages), leaves the tasks running, since turns
//!   that still run may await replies from peers. Drain again to end them, or
//!   [stop](#stopping-a-silo) the silo. A pinned grain that always sends to
//!   itself therefore keeps them running until a stop.
//! - They also run on while the silo is [fenced](#after-a-fence), and when
//!   [`Running`] is dropped.
//! - One that ends with an error before the drain is logged, as an error of the
//!   target `teatro::cluster` with the feature `tracing`, and the silo goes on
//!   without it. To handle the error yourself, run that part on your own, as
//!   [`Joining`](crate::cluster::Joining) lets you.
//! - A panic in one ends the process, as [one in a grain](#when-a-grain-panics)
//!   does.
//!
//! ## Messages a drain refuses
//!
//! Before it waits for pinned and stateless grains, the silo stops taking
//! one-way messages from its peers for them, a
//! [`LocalCallInto`](teatro::messaging::LocalCallInto) included, so that a busy peer
//! cannot hold up the drain. Just before it returns, it refuses outcomes of
//! calls too. Calls go on being served. Once the drain ended the
//! [tasks beside the silo](#tasks-beside-the-silo), a listener among them, peers
//! no longer reach the silo, and it hears no replies from them, so calls
//! between it and its peers fail, and [kept messages](#kept-messages) for grains
//! elsewhere stay in the log. A refused peer looks for another host, and its
//! silo [hears](crate::silo::Silo::undelivered) of the message as lost when it
//! finds none by the deadline.
//!
//! **A silo that goes on running after a drain keeps refusing those messages
//! for good**, also when the window passed, and when the future was dropped
//! once the silo had begun to.
//!
//! ## As the window passes
//!
//! The drain gives up what still waits for a retiring grain, leaves the rest to
//! the executor, ends the lease and returns cut short.
//!
//! When activations of a silo in a cluster still run by then, it does not end
//! the lease, but [fences](#after-a-fence) the silo and stops renewing. Their
//! grains are served nowhere else until the activation ends or the claims
//! lapse, a `lease` and a `renew_every` after the last renewal, also if the
//! process stops.
//!
//! # What a drain reports
//!
//! [`Drained`] is [clean](Drained::is_clean) when it was not cut short and
//! counts no unsaved turns, unfinished messages or unwoken grains.
//!
//! ## Cut short
//!
//! [`cut_short`](Drained::cut_short) says that something was given up or is
//! still under way: the window passed; a message, reply or outcome was given
//! up; or something did not finish, leave or answer in time. What was given up
//! is lost, and a call among it fails for its caller. [`Silo::undelivered`]
//! hears of the one-way messages given up while they waited for a retiring
//! grain, and of the items of topics. A task that offers an item to several
//! subscribers tells of one that missed it only as it ends, so a drain that
//! began after that loss may be cut short by it. Stopping now also loses what
//! is still under way, so keep the process up, or drain again. Peers that keep
//! sending this silo one-way messages or calls for grains elsewhere may hold a
//! drain until its window, and cut it short although nothing is lost.
//!
//! Activations may still run, in a cluster on a
//! [fenced](#as-the-window-passes) silo. Do not end its lease sooner, as by
//! revoking it in the directory, or other silos run those grains beside them.
//!
//! ## Unsaved turns
//!
//! [`unsaved`](Drained::unsaved) counts activations that ended during the drain
//! without saving the turns they deferred, as the store did not save or clear
//! them, or answered only after a fence's claims lapsed. Those turns are lost,
//! or may be, although their callers saw them succeed. Draining again brings
//! nothing back, and a later drain does not count them again, so it may be
//! clean. The silo is not told which they were: check the store, and repeat the
//! work from the callers' side. The count may be too low.
//!
//! ## Unfinished messages
//!
//! [`unfinished`](Drained::unfinished) counts the one-way messages, calls whose
//! outcome becomes a message included, that pinned grains, pools and stateless
//! grains had accepted and not finished. They still run while the process goes
//! on, and are lost if it stops first, without [`Silo::undelivered`] hearing of
//! them. It also counts each task that still offers an item of a topic, for one
//! subscriber or several. Keep the process up, or drain again. A pinned grain
//! that keeps sending to itself never lets a drain end clean.
//!
//! ## Unwoken grains
//!
//! [`unwoken`](Drained::unwoken) counts the grains, not the reminders, whose
//! table here still holds a reminder, in a store that
//! [ends with this silo](crate::store::Stores::outlives_silo), whether or not
//! another silo hosts them. Their reminders are lost: set them again. It may
//! count grains that lost nothing: after a one-shot ran whose acknowledgement
//! had not come back, a stop that another silo took, or a last reminder that
//! ended while the clock had no room to hear of it. A drain cut short before it
//! heard the count leaves the grains to the next one, which counts them. Of
//! several drains at once, some may count none and be clean, so look at the
//! `unwoken` of all of them. Reminders whose table outlives the silo are not
//! counted, as a [lookout](crate::reminder::Lookout) finds them.
//!
//! ## Kept messages
//!
//! [`kept`](Drained::kept) counts, at most, the messages that the
//! [persistent channel](crate::channel) still keeps in its log, held ones
//! included until [deleted](crate::silo::Client::delete_entry). They are not
//! lost, but run only while this process goes on, or once this silo starts
//! again on its log. They leave a drain clean, so look before you retire a silo
//! for good. After a drain cut short, zero does not mean that none is left.
//!
//! # Stopping a silo
//!
//! A drain leaves the silo running. To end it while the process goes on, as to
//! start another in its place, call [`Running::stop`] instead: it
//! [drains](#what-a-drain-does) the silo, drops everything the silo still runs,
//! and tells what that lost. The silo then polls nothing any more, and its
//! grains, their turns and its links to peers are dropped. The silo itself
//! stays in memory, as it is `&'static`.
//!
//! What was left when the drain ended is dropped, and its senders hear so:
//!
//! | Message | Who awaits it hears | One way |
//! |---|---|---|
//! | Sent once the silo stops, or waiting for room or for the directory | refused, or handed back | handed back |
//! | Taken, but its turn never began | [`Refused`](teatro::messaging::CallError::Refused) | [`Silo::undelivered`] hears of it |
//! | Its turn was cut off, or its reply was on its way | [`NoReply`](teatro::messaging::CallError::NoReply) | only [`Drained`] tells |
//! | Kept by a [persistent channel](crate::channel) | | runs once the silo starts again on its log |
//!
//! On a binding with several threads, a sender may have taken room in a mailbox
//! just before the stop and send only after: the stop waits for it, and refuses
//! its message like the others. A grain that did not say within the
//! [response timeout](crate::silo::SiloConfig::response_timeout) that none is left
//! makes the report cut short.
//!
//! Callers on other silos do not hear of any of this for certain, as the links
//! end with the silo: one whose turn was cut off, or whose call was refused as
//! the silo stopped, stops waiting at its own response timeout, as
//! [after a crash](#after-a-crash).
//!
//! The [tasks beside the silo](#tasks-beside-the-silo) go last. Those that the
//! drain asked to end are gone by then, unless they outlasted its window. One
//! that the drain left running goes on while the stop refuses what was left, so
//! a listener still brings frames in, and the silo declines those it cannot
//! hand on any more. Then the task is dropped at its next `await`. A frame that
//! a dropped listener held and had not answered fares as after a crash.
//!
//! A task that is dropped may never have been asked to end. So let go of what
//! it holds when its future is dropped, and not only once the silo
//! [drained](crate::cluster::Accompanied::drained). What it started outside the
//! silo's binding, as with `tokio::spawn`, goes on after the stop.
//!
//! A message on its way to another silo as the tasks end, on a link or about to
//! be handed to one, may have arrived there or not: its caller hears `NoReply`,
//! and [`Silo::undelivered`] hears nothing of one sent one way, unless its link
//! outlives the silo's tasks and still says how it fared. If it was sent, or
//! came from a peer, after the drain last looked at the links, the report may
//! be clean all the same. So let clients stop sending before you stop the silo.
//! A call that waits here because its grain on another silo is full hears
//! `NoReply` too.
//!
//! A message that comes back from another silo while this one stops is told to
//! [`Silo::undelivered`], but `unfinished` may not count it. One whose loss was
//! told before, or whose caller stopped waiting, may be told once more, and
//! counted if it was sent one way, when the silo stops before it let go of it.
//!
//! [`Drained`] then says what the stop lost rather than what still runs:
//! `unfinished` counts the one-way messages that will not run any more, or
//! whose turn was cut off. None of it can be waited for by draining again. A
//! call of this silo to a pinned, pooled or stateless grain may be cut off
//! although the report is clean, as [its caller hears so](#stopping-a-silo).
//! `kept` is as of the end of the drain: a message stored after that is in the
//! log, but not in the count.
//!
//! When activations outlasted the window, the stop ends neither the lease nor a
//! claim, as nobody can tell what the turns it cut off did. In a cluster their
//! grains are free once the [claims lapse](#as-the-window-passes). After a
//! drain that every activation ended in, they are free at once.
//!
//! Once the window passed, a stop does not wait for
//! [blocking work](crate::Binding::block) that began on another thread, as
//! nothing can cancel it. Whoever asked for it hears `NoReply`, and the work
//! runs on to its end, with nobody to take its value.
//!
//! - **Give a [window](DrainConfig::window).** `DrainConfig::default()` has
//!   none, and then a turn that never ends holds the stop for ever. A turn that
//!   blocks its thread does so with a window too, as nothing can drop it.
//! - **Await the stop to its end.** Dropping its future leaves the silo
//!   running, with nothing left to stop it.
//! - **Await it outside the silo's own tasks.** A grain that awaits the stop of
//!   its silo is dropped by it, and the stop with it.
//!
//! Silos that share an executor each have a [binding](crate::Binding) of their
//! own, or a clone of one: a stop ends the tasks of its own silo only.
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
//! It lost no message and failed none within its deadline, but for the
//! [limits](#limits-of-a-drain). Only a clean drain says that the process may
//! stop without losing more, [kept messages](#kept-messages) aside.
//!
//! ## After any other drain
//!
//! [What is left](#what-a-drain-reports) is in [`Drained`]; turns that outlast
//! the window are [fenced](#as-the-window-passes).
//!
//! ## Limits of a drain
//!
//! - A message that the silo sends to a pinned or stateless grain of its own,
//!   or that such a grain sends to another silo, after the drain's last look
//!   may be lost uncounted. So may a reply that leaves after it.
//! - Where channels are bounded, as on embassy, a drain may miss a lost burst
//!   of messages from peers, or of the silo's own outcomes. Of more drains
//!   begun at once than half of what a channel holds, some may miss a lost
//!   reply.
//! - A drain does not wait for a call that a [`Client`](crate::silo::Client) of
//!   the silo makes outside a grain's turn, unless the call waits for room in a
//!   full grain elsewhere. One that the other silo declines after the drain
//!   looked is kept here uncounted, and fails if the process stops.
//! - Where no other silo can stand in, senders see more than a pause. A
//!   standalone silo hands messages back, and senders to grains that cannot
//!   leave their silo wait until their deadline.
//! - A message that a link took and could not deliver, with nobody having told
//!   of a drain, may fail before its deadline once the drained silo left.
//! - Where silos that host a virtual grain drain at once, before the directory
//!   heard of it, they may pass a message for the grain back to each other. It
//!   then waits at one of them, which asks the directory again after each
//!   [`fenced_retry`](crate::cluster::ClusterConfig::fenced_retry), until
//!   another silo takes it or its deadline passes.
//! - When two silos drain at once and a message passes through both, the silo
//!   it reaches may give it up before its deadline as forwarded too often. That
//!   takes a claim which that silo made before the first of the two gave the
//!   grain back, and whose answer arrives only after the message.
//! - A [topic](crate::topic#what-happens-to-an-item) item that got no task, as
//!   the spawner had no room for
//!   [`spawn_timeout`](crate::silo::SiloConfig::spawn_timeout), is lost without
//!   the drain telling. [`Silo::undelivered`] hears of it.
//!
//! ## After a fence
//!
//! A silo is fenced when it could not renew its lease in time, when the window
//! of a drain passed with activations still running, or when a [`Fencer`] says
//! so: another silo may claim its grains once its claims lapse. Each activation
//! of its virtual grains serves what it has queued until
//! [`fence_margin`](crate::cluster::ClusterConfig::fence_margin) before then,
//! and nothing more when they lapsed already, as [`Fencer::fence`] says they
//! did. It then finishes the turns it is running, saves the deferred ones, and
//! hands what is still queued back to the silo, for the grain's next
//! activation. A confirmed renewal lifts the fence.
//!
//! A write turn saved only after the claims lapsed gets no reply, though it may
//! be stored. A message whose deadline, or the response timeout, passes first
//! is given up. What a fenced silo still holds is lost if it stops for good.
//! `fence_margin` must outlast slow turns, reads included.
//!
//! A silo that does not learn of its fence in time, as when its process
//! stalled, goes on serving. A store that checks the entity tag then keeps the
//! saves that callers heard succeed, but conflicts lose deferred turns. One
//! case stays open: a late save that expects nothing stored, and lands after a
//! clear that succeeded, undoes it.
//!
//! ## After a crash
//!
//! A crash hands nothing over: what the silo had queued and the turns it
//! deferred are lost. A message runs at most once, unless its sender asked for
//! it to be sent again. One-way messages that a [persistent
//! channel](crate::local::channel) keeps are the exception: they run once this
//! silo starts again on its log, [which may repeat
//! one](crate::channel#when-a-message-runs).
//!
//! ## One activation at a time
//!
//! A virtual grain has one activation at a time in the cluster, while turns end
//! before their silo's claims lapse. A longer turn runs beside the next
//! activation. So may a grain whose silo's lease someone revokes while its
//! process runs, or whose silo another replaces under its
//! [`name`](crate::cluster::ClusterConfig::name) while the old process runs.
//!
//! # When a grain panics
//!
//! **A panic in any grain ends the process**, on every binding, in a turn or
//! outside of one, such as in the grain's `Default`. Each silo in the process
//! [crashes](#after-a-crash): nothing of the turn is saved or answered. Where
//! panics do not unwind, as on a microcontroller, the panic handler decides
//! instead. So have:
//!
//! - Something that starts the process again, such as systemd, Kubernetes or a
//!   watchdog.
//! - A [`name`](crate::cluster::ClusterConfig::name), with which the grains are
//!   free as soon as the silo is back.
//! - An eye on what is delivered again, as a message that always panics ends
//!   each silo that runs it. [`attempts`](crate::FiringConfig::attempts) limits
//!   one-shot reminders whose store outlives the silo; a periodic one goes on
//!   until you stop or replace it.
//!
//! A panic in [`Silo::undelivered`], or in a loop run under
//! [`fatal`](crate::binding::fatal), ends the process too.
//! One that the grain catches itself does not, nor does one in a task that you
//! spawned yourself, which on tokio ends only that task.
//!
//! [`Running::stop`]: crate::host::running::Running::stop
//! [`Silo::undelivered`]: crate::silo::Silo::undelivered

pub use crate::config::DrainConfig;
pub use crate::host::boot::Boot;
pub use crate::host::boot::NotStarted;
pub use crate::host::running::Drained;
pub use crate::host::running::Fencer;
pub use crate::host::running::Running;
