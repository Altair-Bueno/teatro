//! What an activator tells and asks the directory, and the tasks that bring it
//! the answers.

use alloc::boxed::Box;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::time::Duration;

use duplicate::duplicate;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;

use super::ActivatorApi;
use super::Question;
use super::Settled;
use super::Settlement;
use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::PeerOf;
use crate::cluster::encode;
use crate::context::downcast;
use crate::delivery::Delivery;
use crate::delivery::until;
use crate::flavor::Carries;
use crate::flavor::Flavor;
use crate::flavor::Heard;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::SendSilo;
use crate::flavor::Shared;
use crate::flavor::Told;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::ReceiptSender;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Sink;
use crate::host::recv_until;

/// The silo's spawner, as grains of flavour `F` reach it.
pub(super) type SpawnerOf<F> = SpawnApi<<F as Flavor>::Boxed<()>>;

/// Whether `peer` is this silo.
pub(super) fn is_me<S: Silo>(silo: &SiloHandle<S>, peer: &PeerOf<S>) -> bool {
    silo.network().is_some_and(|network| network.me == *peer)
}

/// What the directory's reply to a claim of this silo's means. A directory
/// that names this silo as the holder means a former run of it.
pub(super) fn claimed<S: Silo>(
    silo: &SiloHandle<S>,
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
    silo: &SiloHandle<S>,
    outcome: Result<Reply, NoReply>,
) -> Settlement<PeerOf<S>> {
    match outcome.and_then(downcast::<Located<PeerOf<S>>>) {
        Ok(Located::At(peer)) if is_me(silo, &peer) => Settlement::Placed,
        Ok(Located::At(peer)) => Settlement::Held(peer),
        Ok(Located::Among(peers)) => Settlement::Among(peers),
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
pub(super) fn encoded_key<I, S>(silo: &SiloHandle<S>, key: &I::Key) -> Option<BufferOf<S>>
where
    I: GrainInterface,
    S: Silo,
    CodecOf<S>: Encode<I::Key>,
{
    let network = silo.network()?;
    encode(&network.codec, key, silo.config().into())
}

/// Send `msg` to the directory, waiting for room in its mailbox, and hand back
/// where its reply comes: [`NoReply`] when it did not take `msg` by `by`, or
/// within the response timeout.
async fn to_directory<F, S, M>(
    silo: &SiloHandle<S>,
    msg: M,
    by: Option<Duration>,
) -> ReplyReceiver<S>
where
    F: Carries<Told<S>, ChannelsOf<S>>,
    S: Silo,
    M: Message,
    <DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
{
    let (sender, answer) = ChannelsOf::<S>::channel(Capacity::ONE);
    let _answered_on_drop = Delivery::<F>::to_pinned(
        silo,
        cluster::directory::<S>,
        (),
        (msg, Sink::awaiting(sender)),
        by,
        |key, (msg, sink)| Envelope::message(key, msg, sink, None),
    )
    .await;
    answer
}

/// Reads the directory's reply, or that none came.
type Settle<S> = fn(&SiloHandle<S>, Result<Reply, NoReply>) -> Settlement<PeerOf<S>>;

/// Waits for the directory's reply on `answer`, and tells the activator of `I`
/// what it means for `key`, as `settle` reads it, in a [`Settled`] message,
/// naming the `question` it answers. A reply that is not there by `by`, if
/// given, is waited for no more.
pub(super) struct Settling<I: GrainInterface, S: Silo> {
    silo: Waiting<S>,
    key: I::Key,
    answer: ReplyReceiver<S>,
    settle: Settle<S>,
    question: Question,
    by: Option<Duration>,
}

impl<F, I, S> Job<F> for Settling<I, S>
where
    F: Flavor + Carries<Heard<I, S>, ChannelsOf<S>>,
    I: GrainInterface<Key: Hash>,
    S: Route<I>,
{
    type Output = ();

    async fn run(self) {
        let Self {
            silo,
            key,
            mut answer,
            settle,
            question,
            by,
        } = self;
        // The activator that asked is gone with its silo.
        let Some(silo) = &silo.hold() else { return };
        let reply = match by {
            Some(by) => recv_until(silo, &mut answer, by).await,
            None => ChannelsOf::<S>::recv(&mut answer).await,
        };
        let settlement = settle(silo, answered(reply));
        let settled = Settled::<I, S> {
            key,
            settlement,
            question,
        };
        let Some(activator) = <S as Route<I>>::host(silo).activator().cloned() else {
            return;
        };
        let until = until(silo, None);
        let _activator_gone = Delivery::<F>::offer(silo, activator, until, settled, |settled| {
            Envelope::internal((), settled.into())
        })
        .await;
    }
}

/// Asks the directory with `locate` where the grain `key` lives once it
/// answered on `released`, for the activator of `I` to be told as
/// [`Settling`] says.
pub(super) struct HandingOver<I: GrainInterface, S: Silo> {
    silo: Waiting<S>,
    key: I::Key,
    released: ReplyReceiver<S>,
    locate: Locate<BufferOf<S>, PeerOf<S>>,
    question: Question,
}

impl<F, I, S> Job<F> for HandingOver<I, S>
where
    F: Flavor + Carries<Told<S>, ChannelsOf<S>> + Carries<Heard<I, S>, ChannelsOf<S>>,
    I: GrainInterface<Key: Hash>,
    S: Route<I>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            silo,
            key,
            mut released,
            locate,
            question,
        } = self;
        async move {
            let Some(held) = silo.hold() else { return };
            let _answered = ChannelsOf::<S>::recv(&mut released).await;
            let settling = Settling::<I, S> {
                silo,
                key,
                answer: to_directory::<F, S, _>(&held, locate, None).await,
                settle: located::<S>,
                question,
                by: None,
            };
            Job::<F>::run(settling).await;
        }
    }
}

duplicate! {
    [
        job;
        [Settling];
        [HandingOver];
    ]
    impl<I, S> Makes<job<I, S>> for Shared
    where
        I: GrainInterface<Key: Hash + Send>,
        S: SendSilo + Route<I>,
        S::Binding: Binding<Sleep: Send>,
        ChannelsOf<S>: SendChannels,
        ReplySender<S>: Send,
        ReceiptSender<S>: Send,
        ReplyReceiver<S>: Send,
        Told<S>: Send,
        Mailbox<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Heard<I, S>: Send,
        Mailbox<ActivatorApi<I, S, Mail<I, S>>, S>: Send,
    {
        fn task(task: job<I, S>) -> SendTask {
            Box::pin(Job::<Self>::run(task))
        }
    }
}

/// What the activator of `I` on silos `S` has the directory do, waiting only
/// for room. Its futures stay on the current thread when `F` is
/// [`Local`](crate::flavor::Local), or may move between threads when it is
/// [`Shared`].
pub(super) struct Directory<F, I, S>(PhantomData<(F, I, S)>);

impl<F, I, S> Directory<F, I, S>
where
    F: Makes<Settling<I, S>>
        + Makes<HandingOver<I, S>>
        + Carries<Told<S>, ChannelsOf<S>>
        + Reaches<SpawnerOf<F>, S, Mail<SpawnerOf<F>, S>>,
    I: GrainInterface<Key: Hash>,
    S: Route<I> + Route<SpawnerOf<F>>,
{
    /// Hand `task` to the silo's spawner grain, waiting for room in its
    /// mailbox for as long as that takes. The spawner waits on no grain, only
    /// for the executor to have room, which needs no task to end, so room
    /// comes once it read the tasks queued before; no activator holds it up.
    /// `task` is dropped only when the spawner or the executor is gone.
    async fn spawn_waiting(silo: &SiloHandle<S>, mut task: F::Boxed<()>) {
        loop {
            let until = until(silo, None);
            let spawning =
                Delivery::<F>::deliver::<SpawnerOf<F>, S, _>(silo, (), task, None, |key, task| {
                    Envelope::internal(key, Run(task).into())
                });
            match spawning.await {
                Ok(()) => return,
                Err(waited) if silo.binding().now() >= until => task = waited.into_value(),
                Err(_spawner_gone) => return,
            }
        }
    }

    /// Ask the directory with `msg`, its reply becoming a [`Settled`] message
    /// to the activator of `I` through `settle`, from a task handed to the
    /// silo's spawner once it has room for it.
    #[cfg_attr(feature = "tracing", tracing::instrument(
        target = "teatro::cluster",
        level = "debug",
        name = "directory",
        skip_all,
        fields(grain = I::NAME, key = ?key, request = M::NAME),
    ))]
    pub(super) async fn ask<M>(
        silo: &SiloHandle<S>,
        key: I::Key,
        msg: M,
        settle: Settle<S>,
        (question, by): (Question, Option<Duration>),
    ) where
        M: Message,
        <DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
    {
        if silo.network().is_none() {
            return;
        }
        let settling = Settling {
            silo: silo.waiting(),
            key,
            answer: to_directory::<F, S, M>(silo, msg, by).await,
            settle,
            question,
            by,
        };
        Self::spawn_waiting(silo, F::task(settling)).await;
    }

    /// Tell the directory this silo no longer holds `key` under any claim up
    /// to `claim`.
    #[cfg_attr(feature = "tracing", tracing::instrument(
        target = "teatro::cluster",
        level = "debug",
        name = "directory",
        skip_all,
        fields(grain = I::NAME, key = ?key, request = <Release<BufferOf<S>> as Message>::NAME),
    ))]
    pub(super) async fn release(silo: &SiloHandle<S>, key: I::Key, claim: ClaimNumber)
    where
        CodecOf<S>: Encode<I::Key>,
    {
        let Some(key) = encoded_key::<I, S>(silo, &key) else {
            return;
        };
        let msg = Release {
            interface: Fingerprint::interface::<I>(),
            key,
            number: claim,
        };
        let _directory_gone =
            Delivery::<F>::to_pinned(silo, cluster::directory::<S>, (), msg, None, |key, msg| {
                Envelope::message(key, msg, Sink::nobody(), None)
            })
            .await;
    }

    /// Tell the directory this silo no longer holds `key`, encoded as
    /// `encoded`, under `claim`, and once it answered, ask it where the grain
    /// lives now, its reply becoming a [`Settled`] message to the activator of
    /// `I`, from a task handed to the silo's spawner once it has room for it.
    #[cfg_attr(feature = "tracing", tracing::instrument(
        target = "teatro::cluster",
        level = "debug",
        name = "directory",
        skip_all,
        fields(grain = I::NAME, key = ?key, request = <Release<BufferOf<S>> as Message>::NAME),
    ))]
    pub(super) async fn hand_over(
        silo: &SiloHandle<S>,
        key: I::Key,
        encoded: BufferOf<S>,
        (claim, question): (ClaimNumber, Question),
    ) {
        let locate = lookup::<I, S>(encoded.clone());
        let msg = Release {
            interface: Fingerprint::interface::<I>(),
            key: encoded,
            number: claim,
        };
        let handing = HandingOver {
            silo: silo.waiting(),
            key,
            released: to_directory::<F, S, _>(silo, msg, None).await,
            locate,
            question,
        };
        Self::spawn_waiting(silo, F::task(handing)).await;
    }
}
