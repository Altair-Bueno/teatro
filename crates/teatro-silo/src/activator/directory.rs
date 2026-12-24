//! The activator's tasks that talk to the directory, stamped out for the
//! local and the `Send` dispatch traits.

use teatro::CallError;
use teatro::GrainInterface;
use teatro::NoReply;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Claimed;
use teatro::system::Locate;
use teatro::system::Located;

use super::Settlement;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::PeerOf;
use crate::cluster::encode;
use crate::context::downcast;
use crate::host::Reply;

/// Whether `peer` is this silo.
pub(super) fn is_me<S: Silo>(silo: &'static S, peer: &PeerOf<S>) -> bool {
    silo.network().is_some_and(|network| network.me == *peer)
}

/// What the directory's reply to a claim of this silo's means. A directory
/// that names this silo as the holder means a former run of it.
pub(super) fn claimed<S: Silo>(
    silo: &'static S,
    outcome: Result<Reply, NoReply>,
) -> Settlement<PeerOf<S>> {
    match outcome.and_then(downcast::<Result<(), Claimed<PeerOf<S>>>>) {
        Ok(Ok(())) => Settlement::Claimed,
        Ok(Err(Claimed(peer))) if is_me(silo, &peer) => Settlement::Failed,
        Ok(Err(Claimed(peer))) => Settlement::Held(peer),
        Err(NoReply) => Settlement::Failed,
    }
}

/// What the directory's reply to a lookup means for this silo.
pub(super) fn located<S: Silo>(
    silo: &'static S,
    outcome: Result<Reply, NoReply>,
) -> Settlement<PeerOf<S>> {
    match outcome.and_then(downcast::<Located<PeerOf<S>>>) {
        Ok(Located::At(peer)) if is_me(silo, &peer) => Settlement::Placed,
        Ok(Located::At(peer)) => Settlement::Held(peer),
        Ok(Located::Draining) => Settlement::Draining,
        Ok(Located::Nowhere) => Settlement::Nowhere,
        Err(NoReply) => Settlement::Failed,
    }
}

/// What `received` from the directory holds: no reply when it was gone, or
/// did not take the question.
fn answered(received: Option<Result<Reply, CallError>>) -> Result<Reply, NoReply> {
    received.map_or(Err(NoReply), |outcome| outcome.map_err(NoReply::from))
}

/// Asks the directory where the grain of `I` under the encoded `key` lives.
pub(super) const fn lookup<I: GrainInterface, S: Silo>(
    key: BufferOf<S>,
) -> Locate<BufferOf<S>, PeerOf<S>> {
    Locate::new(Fingerprint::interface::<I>(), I::VERSION, key)
}

/// The encoded key of `key`, as the directory knows it.
pub(super) fn encoded_key<I, S>(silo: &'static S, key: &I::Key) -> Option<BufferOf<S>>
where
    I: GrainInterface,
    S: Silo,
    CodecOf<S>: Encode<I::Key>,
{
    let network = silo.network()?;
    encode(&network.codec, key, network.frame(silo))
}

macro_rules! dispatch {
    ($handle:ident, $task:ty, $flavor:ident, $kind:ty, [$($send:tt)*], [$($bounds:tt)*], [$($key:tt)*], [$($mail:tt)*]) => {
        pub(in crate::activator) mod $flavor {
            use alloc::boxed::Box;
            use core::future::Future;
            use core::hash::Hash;
            use core::time::Duration;

            use teatro::Message;
            use teatro::NoReply;
            use teatro::runtime::Encode;
            use teatro::runtime::Fingerprint;
            use teatro::system::ClaimNumber;
            use teatro::system::Release;
            use teatro::system::Spawn as Run;

            use crate::activator::Question;
            use crate::activator::Settled;
            use crate::activator::Settlement;
            use crate::activator::directory::answered;
            use crate::activator::directory::encoded_key;
            use crate::activator::directory::located;
            use crate::activator::directory::lookup;
            use crate::activator::prelude::*;
            use crate::binding::Channels as _;
            use crate::binding::Route;
            use crate::cluster::CodecOf;
            use crate::host::Reply;
            use crate::host::Sink;

            /// `future` as a task of this flavor.
            pub(in crate::activator) fn boxed<W: Future<Output = ()> $($send)* + 'static>(future: core::pin::Pin<Box<W>>) -> $task {
                future
            }

            /// Hand `task` to the silo's spawner grain, waiting for room in its
            /// mailbox for as long as that takes. The spawner waits on no
            /// grain, only for the executor to have room, which needs no task
            /// to end, so room comes once it read the tasks queued before; no
            /// activator holds it up. `task` is dropped only when the spawner
            /// or the executor is gone.
            async fn spawn_waiting<S>(silo: &'static S, task: $task)
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                let mut task = task;
                loop {
                    let until = crate::delivery::until(silo, None);
                    let spawning = crate::delivery::Delivery::<$kind>::forward::<SpawnApi<$task>, S, _>(
                        silo,
                        (),
                        task,
                        None,
                        |key, task| Envelope::internal(key, Run(task).into()),
                    );
                    match spawning.await {
                        Ok(()) => return,
                        Err(waited) if crate::binding::Binding::now(silo.binding()) >= until => {
                            task = waited;
                        }
                        Err(_spawner_gone) => return,
                    }
                }
            }

            /// Send `msg` to the directory, waiting for room in its mailbox,
            /// and hand back where its reply comes: [`NoReply`] when it did not
            /// take `msg` by `by`, or within the response timeout.
            async fn to_directory<S, M>(silo: &'static S, msg: M, by: Option<Duration>) -> crate::host::ReplyReceiver<S>
            where
                S: Route<SpawnApi<$task>>,
                M: Message $($send)*,
                <teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
                $($bounds)*
            {
                let (sender, answer) = ChannelsOf::<S>::channel(crate::binding::Capacity::ONE);
                let _answered_on_drop = crate::delivery::Delivery::<$kind>::to_pinned(
                    silo,
                    crate::cluster::directory::<S>,
                    (),
                    (msg, Sink::awaiting(sender)),
                    by,
                    |key, (msg, sink)| Envelope::message(key, msg, sink, None),
                )
                .await;
                answer
            }

            /// Wait for the directory's reply on `answer`, and tell the
            /// activator of `I` what it means for `key`, as `settle` reads it,
            /// in a [`Settled`] message, naming the `question` it answers. A reply
            /// that is not there by `by`, if given, is waited for no more.
            async fn settle_answer<I, S, Q>(
                silo: &'static S,
                key: I::Key,
                mut answer: crate::host::ReplyReceiver<S>,
                settle: fn(&'static S, Result<Reply, NoReply>) -> Settlement<PeerOf<S>>,
                (question, by): (Question, Option<Duration>),
            ) where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                let reply = match by {
                    Some(by) => {
                        let wait = by.saturating_sub(crate::binding::Binding::now(silo.binding()));
                        crate::host::recv_within(silo, &mut answer, wait).await
                    }
                    None => ChannelsOf::<S>::recv(&mut answer).await,
                };
                let settlement = settle(silo, answered(reply));
                let settled = Settled::<I, S> { key, settlement, question };
                let Some(activator) = Route::<I>::host(silo).activator().cloned() else {
                    return;
                };
                let until = crate::delivery::until(silo, None);
                let _activator_gone = crate::delivery::Delivery::<$kind>::offer(
                    silo,
                    activator,
                    until,
                    settled,
                    |settled| Envelope::internal((), settled.into()),
                )
                .await;
            }

            /// Ask the directory with `msg`, its reply becoming a [`Settled`]
            /// message to the activator of `I` through `settle`, from a task
            /// handed to the silo's spawner once it has room for it.
            #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::cluster",
                level = "debug",
                name = "directory",
                skip_all,
                fields(grain = I::NAME, key = ?key, request = M::NAME),
            ))]
            pub(in crate::activator) async fn ask_directory<I, S, Q, M>(
                silo: &'static S,
                key: I::Key,
                msg: M,
                settle: fn(&'static S, Result<Reply, NoReply>) -> Settlement<PeerOf<S>>,
                (question, by): (Question, Option<Duration>),
            ) where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                M: Message $($send)*,
                <teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                if silo.network().is_none() {
                    return;
                }
                let answer = to_directory::<S, M>(silo, msg, by).await;
                let settling = settle_answer::<I, S, Q>(silo, key, answer, settle, (question, by));
                spawn_waiting::<S>(silo, boxed(Box::pin(settling))).await;
            }

            /// Tell the directory this silo no longer holds `key` under any claim
            /// up to `claim`.
            #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::cluster",
                level = "debug",
                name = "directory",
                skip_all,
                fields(grain = I::NAME, key = ?key, request = <Release<BufferOf<S>> as Message>::NAME),
            ))]
            pub(in crate::activator) async fn release<I, S>(silo: &'static S, key: I::Key, claim: ClaimNumber)
            where
                I: GrainInterface<Key: Hash>,
                S: Route<SpawnApi<$task>>,
                CodecOf<S>: Encode<I::Key>,
                $($bounds)*
                $($key)*
            {
                let Some(key) = encoded_key::<I, S>(silo, &key) else {
                    return;
                };
                let msg = Release { interface: Fingerprint::interface::<I>(), key, number: claim };
                let _directory_gone = crate::delivery::Delivery::<$kind>::to_pinned(
                    silo,
                    crate::cluster::directory::<S>,
                    (),
                    msg,
                    None,
                    |key, msg| Envelope::message(key, msg, Sink::nobody(), None),
                )
                .await;
            }

            /// Tell the directory this silo no longer holds `key`, encoded as
            /// `encoded`, under `claim`, and once it answered, ask it where the grain lives
            /// now, its reply becoming a [`Settled`] message to the activator
            /// of `I`, from a task handed to the silo's spawner once it has
            /// room for it.
            #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::cluster",
                level = "debug",
                name = "directory",
                skip_all,
                fields(grain = I::NAME, key = ?key, request = <Release<BufferOf<S>> as Message>::NAME),
            ))]
            pub(in crate::activator) async fn hand_over<I, S, Q>(
                silo: &'static S,
                key: I::Key,
                encoded: BufferOf<S>,
                (claim, question): (ClaimNumber, Question),
            ) where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                let interface = Fingerprint::interface::<I>();
                let locate = lookup::<I, S>(encoded.clone());
                let msg = Release { interface, key: encoded, number: claim };
                let mut released = to_directory::<S, _>(silo, msg, None).await;
                let handing = async move {
                    let _answered = ChannelsOf::<S>::recv(&mut released).await;
                    let answer = to_directory::<S, _>(silo, locate, None).await;
                    settle_answer::<I, S, Q>(silo, key, answer, located::<S>, (question, None)).await;
                };
                spawn_waiting::<S>(silo, boxed(Box::pin(handing))).await;
            }
        }
    };
}

each_flavor!(dispatch);
