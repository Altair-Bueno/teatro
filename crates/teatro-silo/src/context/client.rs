//! The sending methods of [`Client`].

use core::future::Future;
use core::hash::Hash;
use core::time::Duration;

use futures_util::TryFutureExt as _;
use teatro::Accepts;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Outcome;
use teatro::Receives;
use teatro::Remote;
use teatro::Undelivered;
use teatro::runtime::Encode;
use teatro::system::BlockingApi;
use teatro::system::SpawnApi;
use teatro::system::Work;

use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::Awaits;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::Replies;
use crate::cluster::Sends;
use crate::context::Awaiting;
use crate::context::Called;
use crate::context::Client;
use crate::context::deadline_of;
use crate::context::outcome::EncodeReply;
use crate::context::outcome::reply_into;
use crate::delivery;
use crate::delivery::Delivery;
use crate::flavor::Local;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::handle::SiloHandle;
use crate::held_back::HeldBack;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Sink;

/// Queue `msg` with `sink` for the grain `key` of `J`, only if it lives on
/// this silo, waiting while its mailbox is full and `deadline` allows.
macro_rules! to_this_silo {
    ($kind:ty, $grains:ty, $silo:ident, $key:ident, $msg:ident, $sink:expr, $deadline:ident) => {
        Delivery::<$kind>::deliver::<$grains, S, _>(
            $silo,
            $key,
            ($msg, $sink),
            $deadline,
            |key, (msg, sink)| Envelope::message(key, msg, sink, $deadline),
        )
        .await
        .map_err(|refusal| {
            let error = CallError::from(refusal.loss(HeldBack::default()));
            let (msg, _sink) = refusal.into_value();
            Undelivered::new(msg, error)
        })
    };
}

impl<S: Silo> Client<S> {
    /// Send `msg` one way to `to`, waiting while its mailbox is full, as a
    /// future that stays on the current thread.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it: no grain serves `to`
    /// here, or its mailbox closed or stayed full until the response
    /// timeout; and when the link to another silo never confirmed taking
    /// it, although `msg` may then still arrive, which
    /// [`Undelivered::error`] tells.
    pub fn post_local<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + use<'_, S, J, M>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M>>,
        M: Message,
    {
        Delivery::<Local>::send::<S, J, M>(&self.silo, None, to.key().clone(), msg)
    }

    /// Delete the message for `to` that the [persistent
    /// channel](crate::local::channel) of its interface keeps at `position`, which
    /// [`Undeliverable::position`](teatro::system::Undeliverable::position)
    /// names, as a future that stays on the current thread. The messages after
    /// it go on.
    ///
    /// `true` means that the log forgot the message, so that no new attempt
    /// carries it; `false` that the channel has none for `to` there: it took
    /// effect, or was deleted before, or is another grain's, or another silo's
    /// log keeps it.
    /// An attempt sent before the deletion may still reach the grain and run
    /// the message after this returned `true`.
    ///
    /// # Errors
    ///
    /// [`CallError::Refused`] when nothing was deleted: this silo routes `J`
    /// through no persistent channel, or the channel had no room for the
    /// request, has not read yet what its log holds, waits for the log to say
    /// which it is after it failed at something, got no answer from the log, or
    /// knows of no message as new as `position`. Another error when it was not
    /// known in time what the log did: the message may be gone or not, and
    /// asking again is safe.
    pub fn delete_entry_local<J>(
        &self,
        to: &GrainId<J>,
        position: u64,
    ) -> impl Future<Output = Result<bool, CallError>> + use<'_, S, J>
    where
        S: Route<J>,
        J: GrainInterface<Key: Hash>,
        CodecOf<S>: Encode<J::Key>,
    {
        Delivery::<Local>::delete_entry::<S, J>(&self.silo, to.key().clone(), position)
    }

    /// [`delete_entry_local`](Self::delete_entry_local), as a future that moves
    /// between threads.
    ///
    /// # Errors
    ///
    /// As [`delete_entry_local`](Self::delete_entry_local).
    pub fn delete_entry<J>(
        &self,
        to: &GrainId<J>,
        position: u64,
    ) -> impl Future<Output = Result<bool, CallError>> + Send + use<'_, S, J>
    where
        S: SharedRoute<J>,
        J: GrainInterface<Key: Hash + Send>,
        CodecOf<S>: Encode<J::Key>,
        BufferOf<S>: Send,
    {
        Delivery::<Shared>::delete_entry::<S, J>(&self.silo, to.key().clone(), position)
    }

    /// Queue an already built request for `to`, waiting while its mailbox
    /// is full, as a future that stays on the current thread.
    ///
    /// It goes past the [persistent channel](crate::local::channel) of `J`, if
    /// it has one: nothing keeps it for after a crash or a refused save.
    ///
    /// # Errors
    ///
    /// Hands `request` back when the silo cannot take it.
    pub fn deliver_local<J>(
        &self,
        to: &GrainId<J>,
        request: J::Request,
    ) -> impl Future<Output = Result<(), J::Request>> + use<'_, S, J>
    where
        S: Route<J>,
        J: GrainInterface<Key: Hash>,
    {
        Delivery::<Local>::deliver::<J, S, _>(&self.silo, to.key().clone(), request, None, ignored)
            .map_err(delivery::Refusal::into_value)
    }

    /// [`deliver_local`](Self::deliver_local), for a call: hand `msg` to `to`
    /// only if the grain lives on this silo, and never to another one. One
    /// response timeout from when the future is first polled covers the wait
    /// for room and the reply.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it, as when another silo
    /// holds the grain: the call never runs.
    pub fn deliver_call_local<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<Awaiting<S, M::Reply>, Undelivered<M>>> + use<'_, S, J, M>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Awaits<S, J, M>>,
        M: Message<Reply: Send>,
    {
        let (silo, key) = (&self.silo, to.key().clone());
        async move {
            let (sink, awaiting, deadline) = calling::<S, J, M>(silo);
            to_this_silo!(Local, J, silo, key, msg, sink, deadline)?;
            Ok(awaiting)
        }
    }

    /// [`deliver_call_local`](Self::deliver_call_local), one way: it too
    /// reaches only a grain on this silo. `msg` expires after its
    /// [`TTL`](Message::TTL), which also bounds the wait for room. It goes past
    /// the persistent channel of `J`, as [`deliver_local`](Self::deliver_local)
    /// does.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it, as when another silo
    /// holds the grain.
    pub fn deliver_post_local<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + use<'_, S, J, M>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash>,
        M: Message,
    {
        let (silo, key) = (&self.silo, to.key().clone());
        async move {
            let deadline = deadline_of::<S, M>(silo, None);
            to_this_silo!(Local, J, silo, key, msg, Sink::ignore(), deadline)
        }
    }

    /// [`deliver_local`](Self::deliver_local), for a request already in
    /// what grains of `J` take on this silo, such as a message of another
    /// interface the grain implements.
    ///
    /// # Errors
    ///
    /// Hands `request` back when the silo cannot take it.
    pub fn deliver_mail_local<J>(
        &self,
        to: &GrainId<J>,
        request: Mail<J, S>,
    ) -> impl Future<Output = Result<(), Mail<J, S>>> + use<'_, S, J>
    where
        S: Route<J>,
        J: GrainInterface<Key: Hash>,
    {
        Delivery::<Local>::deliver_mail::<J, S>(&self.silo, to.key().clone(), request, None)
    }

    /// Call `to` with `msg`, also reaching capabilities and other interfaces
    /// grains cannot message directly, waiting while its mailbox is full, as
    /// a future that stays on the current thread. The call is made when the
    /// future is first polled, and from then on one response timeout covers
    /// that wait and the reply.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it: the call never runs.
    /// One that may have left resolves to [`CallError::NoReply`] instead.
    pub fn request_local<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<Awaiting<S, M::Reply>, Undelivered<M>>> + use<'_, S, J, M>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
        M: Message<Reply: Send>,
    {
        let silo = &self.silo;
        Delivery::<Local>::call::<S, J, M>(silo, None, to.key().clone(), msg)
            .map_ok(|called| Awaiting::on(silo.clone(), called))
    }

    /// [`post_local`](Self::post_local), as a future that moves between
    /// threads.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn post<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send + use<'_, S, J, M>
    where
        J: Receives<M>,
        M: Message + Send,
        S: SharedRoute<J>,
        J: GrainInterface<Key: Hash + Send, Placement: Sends<S, J, M>>,
    {
        Delivery::<Shared>::send::<S, J, M>(&self.silo, None, to.key().clone(), msg)
    }

    /// [`deliver_local`](Self::deliver_local), as a future that moves
    /// between threads.
    ///
    /// # Errors
    ///
    /// Hands `request` back when the silo cannot take it.
    pub fn deliver<J>(
        &self,
        to: &GrainId<J>,
        request: J::Request,
    ) -> impl Future<Output = Result<(), J::Request>> + Send + use<'_, S, J>
    where
        J::Request: Send,
        S: SharedRoute<J>,
        J: GrainInterface<Key: Hash + Send>,
    {
        Delivery::<Shared>::deliver::<J, S, _>(&self.silo, to.key().clone(), request, None, ignored)
            .map_err(delivery::Refusal::into_value)
    }

    /// [`deliver_call_local`](Self::deliver_call_local), as a future that
    /// moves between threads.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn deliver_call<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<Awaiting<S, M::Reply>, Undelivered<M>>> + Send + use<'_, S, J, M>
    where
        J: Receives<M>,
        M: Message<Reply: Send> + Send,
        S: SharedRoute<J>,
        J: GrainInterface<Key: Hash + Send, Placement: Awaits<S, J, M>>,
    {
        let (silo, key) = (&self.silo, to.key().clone());
        async move {
            let (sink, awaiting, deadline) = calling::<S, J, M>(silo);
            to_this_silo!(Shared, J, silo, key, msg, sink, deadline)?;
            Ok(awaiting)
        }
    }

    /// [`deliver_post_local`](Self::deliver_post_local), as a future that
    /// moves between threads.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn deliver_post<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send + use<'_, S, J, M>
    where
        J: Receives<M>,
        M: Message + Send,
        S: SharedRoute<J>,
        J: GrainInterface<Key: Hash + Send>,
    {
        let (silo, key) = (&self.silo, to.key().clone());
        async move {
            let deadline = deadline_of::<S, M>(silo, None);
            to_this_silo!(Shared, J, silo, key, msg, Sink::ignore(), deadline)
        }
    }

    /// [`deliver_mail_local`](Self::deliver_mail_local), as a future that
    /// moves between threads.
    ///
    /// # Errors
    ///
    /// Hands `request` back when the silo cannot take it.
    pub fn deliver_mail<J>(
        &self,
        to: &GrainId<J>,
        request: Mail<J, S>,
    ) -> impl Future<Output = Result<(), Mail<J, S>>> + Send + use<'_, S, J>
    where
        S: SharedRoute<J>,
        J: GrainInterface<Key: Hash + Send>,
    {
        Delivery::<Shared>::deliver_mail::<J, S>(&self.silo, to.key().clone(), request, None)
    }

    /// [`request_local`](Self::request_local), as a future that moves
    /// between threads.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn request<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<Awaiting<S, M::Reply>, Undelivered<M>>> + Send + use<'_, S, J, M>
    where
        J: Receives<M>,
        M: Message<Reply: Send> + Send,
        S: SharedRoute<J>,
        J: GrainInterface<Key: Hash + Send, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
    {
        let silo = &self.silo;
        Delivery::<Shared>::call::<S, J, M>(silo, None, to.key().clone(), msg)
            .map_ok(|called| Awaiting::on(silo.clone(), called))
    }

    /// Send `msg` to `to`, and its outcome to `reply_to` as message `R` built
    /// with `context`, as a future that moves between threads.
    ///
    /// This is [`call_into`](teatro::messaging::CallInto::call_into), for
    /// code generic over the silo that spawns the future.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when teatro cannot take charge of the call: an outcome
    /// then follows only if [`Undelivered::error`] is [`CallError::NoReply`],
    /// and perhaps not even then.
    pub fn request_into<J, M, K, R>(
        &self,
        to: &GrainId<J>,
        msg: M,
        reply_to: &GrainId<K>,
        context: R::Context,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send + use<'_, S, J, M, K, R>
    where
        S: SharedRoute<J> + SharedRoute<K> + Route<SpawnApi<SendTask>>,
        J: Accepts<M>
            + GrainInterface<Placement: Remote + Sends<S, J, M> + Replies<S, J, M>, Key: Hash + Send>,
        K: Receives<R> + GrainInterface<Placement: Remote, Key: Hash + Send>,
        M: Message<Reply: Send> + Send,
        R: Outcome<M, Context: Send> + Send,
        CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
    {
        let then = reply_into::<S, M, K, R, Shared>(
            reply_to.key().clone(),
            context,
            EncodeReply::replied::<J>(),
        );
        Delivery::<Shared>::call_then::<S, J, M>(&self.silo, None, to.key().clone(), msg, then)
    }

    /// Run `work` in the silo's pool for blocking work, as a future that moves
    /// between threads.
    ///
    /// This is [`blocking`](teatro::messaging::Blocking::blocking), for
    /// code generic over the silo that spawns the future.
    ///
    /// # Errors
    ///
    /// As [`blocking`](teatro::messaging::Blocking::blocking).
    pub fn request_blocking<T, W>(
        &self,
        work: W,
    ) -> impl Future<Output = Result<T, CallError>> + Send + use<'_, S, T, W>
    where
        T: Send + 'static,
        W: FnOnce() -> T + Send + 'static,
        S: SharedRoute<BlockingApi>,
    {
        let worked = Delivery::<Shared>::block::<S>(&self.silo, None, Work::new(work));
        async move {
            worked
                .await?
                .downcast()
                .map_err(|_mismatch| CallError::NoReply)
        }
    }
}

/// Where the outcome of a call of `J` with `M` made now goes, its reply to
/// await, and the instant the call expires, if it does.
fn calling<S, J, M>(silo: &SiloHandle<S>) -> (Sink<S>, Awaiting<S, M::Reply>, Option<Duration>)
where
    S: Silo,
    J: GrainInterface<Placement: Awaits<S, J, M>>,
    M: Message<Reply: Send>,
{
    let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
    let ends = delivery::until::<S>(silo, None);
    let sink = Sink::calling(sender, crate::cluster::decoder::<S, J, M>(), ends, false);
    let awaiting = Awaiting::on(silo.clone(), Called::ending(receiver, ends));
    (sink, awaiting, deadline_of::<S, M>(silo, None))
}

/// A request nobody awaits the outcome of.
fn ignored<I: GrainInterface, S: Silo>(key: I::Key, request: I::Request) -> Envelope<I, S> {
    Envelope::request(key, request, None)
}
