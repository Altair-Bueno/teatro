//! Tasks that a silo runs outside grain turns.
//!
//! Read this to write a spawner grain or a runtime; to run `teatro-silo` on an
//! executor of your own, implement its `Binding` instead. A silo hands its
//! tasks to the pinned grain that serves [`SpawnApi`].
//!
//! # What a spawner must do
//!
//! - Run each future to completion, detached from the turn that spawned it. Run
//!   tasks side by side: one may live as long as the silo.
//! - Run it on the silo's executor: a work-stealing pool when the future is
//!   `Send`, the current thread otherwise.
//! - While the executor has no room, keep the task and take no other. Fail the
//!   turn, dropping the task, only once the executor will never take it.
//!
//! The interface has a [lane](teatro_core::grain::GrainInterface::LANE): a
//! second queue beside the mailbox, opened as unbounded (`teatro-embassy` caps
//! it like any unbounded channel), for tasks that carry the outcome of a call,
//! whose sender could not be told to try again.
//!
//! ```
//! use core::marker::PhantomData;
//!
//! use teatro::LocalDispatch;
//! use teatro::grain::{Grain, LocalHandle, Pinned};
//! use teatro::messaging::NoReply;
//! use teatro::system::spawn::{Spawn, SpawnApi};
//!
//! /// The silo's executor.
//! pub trait Executor<F>: 'static {
//!     /// Starts `task` beside the others, waiting while there is no room:
//!     /// `false` once it will never take it.
//!     fn start(&mut self, task: F) -> impl Future<Output = bool>;
//! }
//!
//! #[derive(LocalDispatch)]
//! pub struct Spawner<E, F>(E, PhantomData<fn(F)>);
//!
//! impl<E: Executor<F>, F: Future<Output = ()> + 'static> Grain for Spawner<E, F> {
//!     type Interface = SpawnApi<F>;
//!     type Error = NoReply;
//! }
//!
//! impl<E: Executor<F>, F: Future<Output = ()> + 'static> Pinned for Spawner<E, F> {}
//!
//! impl<E, F, C> LocalHandle<Spawn<F>, C> for Spawner<E, F>
//! where
//!     E: Executor<F>,
//!     F: Future<Output = ()> + 'static,
//! {
//!     async fn handle(&mut self, Spawn(task): Spawn<F>, _: &mut C) -> Result<(), NoReply> {
//!         if self.0.start(task).await { Ok(()) } else { Err(NoReply) }
//!     }
//! }
//! ```

use core::future::Future;

use derive_where::derive_where;
use teatro_core::Message;
use teatro_core::SiloOnly;

/// Runs detached tasks of type `F` on the silo's executor.
///
/// See [what a spawner must do](crate::spawn#what-a-spawner-must-do).
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.spawn",
    version = 1,
    key = (),
    placement = SiloOnly,
    lane,
)]
pub trait SpawnApi<F: Future<Output = ()> + 'static> {
    #[accepts]
    #[silo_only]
    fn spawn(_: Spawn<F>);
}

/// Run the future to completion, detached from the turn that spawned it.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct Spawn<F>(pub F);

impl<F: Future<Output = ()> + 'static> Message for Spawn<F> {
    const NAME: &'static str = "_teatro.spawn.spawn";
    type Reply = ();
}
