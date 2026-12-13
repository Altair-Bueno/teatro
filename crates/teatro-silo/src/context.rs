use alloc::boxed::Box;
use core::fmt;
use core::future::{Future, poll_fn, ready};
use core::hash::Hash;
use core::pin::{Pin, pin};
use core::time::Duration;

use futures_util::future::{Either, select};
use teatro::runtime::Respond;
use teatro::{
    Accepts, Activation, CallInto, Caller, Capability, Clock, ForKey, GrainId, GrainInterface,
    LocalCallInto, LocalCaller, LocalForKey, LocalMessenger, LocalOnSilo, Message, Messenger,
    NextTo, NoReply, OnSilo, Outcome, Remote, Undelivered,
};

use crate::binding::{Binding, Capacity, Channels as _, Route, Silo};
use crate::config::SiloSettings as _;
use crate::host::{ChannelsOf, Envelope, Reply, ReplyReceiver, Sink};

/// Collects the reply of a turn, holding it until the turn is saved.
#[derive(Default)]
pub struct Responder(Option<Reply>);

impl fmt::Debug for Responder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Responder").field(&self.0.is_some()).finish()
    }
}

impl Responder {
    pub(crate) fn take(self) -> Result<Reply, NoReply> {
        self.0.ok_or(NoReply)
    }
}

impl<M: Message<Reply: Send>> Respond<M> for Responder {
    fn respond(&mut self, reply: M::Reply) {
        self.0 = Some(Reply(Box::new(reply)));
    }
}

/// The context of a turn of a grain of interface `I` on silo `S`.
///
/// It offers every capability and messaging trait for which `S` routes the
/// target interface, in both their local and `Send` variants.
pub struct Cx<S: Silo, I: GrainInterface> {
    silo: &'static S,
    id: GrainId<I>,
    deadline: Option<Duration>,
}

impl<S: Silo, I: GrainInterface> fmt::Debug for Cx<S, I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cx")
            .field("id", &self.id)
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl<S: Silo, I: GrainInterface> Cx<S, I> {
    pub(crate) const fn new(silo: &'static S, id: GrainId<I>, deadline: Option<Duration>) -> Self {
        Self { silo, id, deadline }
    }

    /// The silo running the turn.
    #[must_use]
    pub const fn silo(&self) -> &'static S {
        self.silo
    }
}

impl<S: Silo, I: GrainInterface> Activation for Cx<S, I> {
    type Interface = I;

    fn id(&self) -> &GrainId<I> {
        &self.id
    }
}

impl<S: Silo + Clock, I: GrainInterface> Clock for Cx<S, I> {
    type Instant = S::Instant;

    fn now(&self) -> S::Instant {
        self.silo.now()
    }
}

/// Code outside any grain calling into the silo, such as an HTTP handler or
/// a test. It implements the messaging traits but not
/// [`Activation`](teatro::Activation).
pub struct Client<S: Silo> {
    silo: &'static S,
}

impl<S: Silo> fmt::Debug for Client<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Client")
    }
}

impl<S: Silo> Clone for Client<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: Silo> Copy for Client<S> {}

impl<S: Silo> Client<S> {
    /// A client of `silo`.
    #[must_use]
    pub const fn new(silo: &'static S) -> Self {
        Self { silo }
    }
}

/// The earlier of `inherited` and the expiry of a message of type `M` sent
/// now.
fn deadline_of<S: Silo, M: Message>(silo: &S, inherited: Option<Duration>) -> Option<Duration> {
    let own = M::TTL.map(|ttl| silo.binding().now().saturating_add(ttl));
    match (own, inherited) {
        (Some(own), Some(inherited)) => Some(own.min(inherited)),
        (own, inherited) => own.or(inherited),
    }
}

fn post<S, J, M>(
    silo: &'static S,
    deadline: Option<Duration>,
    to: &GrainId<J>,
    msg: M,
    sink: Sink<S>,
) -> Result<(), (M, Sink<S>)>
where
    S: Route<J>,
    J: Accepts<M> + GrainInterface<Key: Hash>,
    M: Message,
{
    let deadline = deadline_of::<S, M>(silo, deadline);
    silo.host()
        .deliver(silo, to.key().clone(), (msg, sink), |key, (msg, sink)| {
            Envelope {
                key,
                request: msg.into(),
                sink,
                deadline,
            }
        })
}

pub(crate) fn send<S, J, M>(
    silo: &'static S,
    deadline: Option<Duration>,
    to: &GrainId<J>,
    msg: M,
) -> Result<(), Undelivered<M>>
where
    S: Route<J>,
    J: Accepts<M> + GrainInterface<Key: Hash>,
    M: Message,
{
    post(silo, deadline, to, msg, Sink::ignore()).map_err(|(msg, _)| Undelivered::new(msg))
}

fn call<S, J, M>(
    silo: &'static S,
    deadline: Option<Duration>,
    to: &GrainId<J>,
    msg: M,
) -> Result<Awaiting<S, M::Reply>, Undelivered<M>>
where
    S: Route<J>,
    J: Accepts<M> + GrainInterface<Key: Hash>,
    M: Message,
{
    let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
    post(silo, deadline, to, msg, Sink::awaiting(sender))
        .map(|()| Awaiting::new(silo, receiver))
        .map_err(|(msg, _)| Undelivered::new(msg))
}

fn call_into<S, J, M, K, R>(
    silo: &'static S,
    deadline: Option<Duration>,
    to: &GrainId<J>,
    msg: M,
    reply_to: &GrainId<K>,
    context: R::Context,
) -> Result<(), Undelivered<M>>
where
    S: Route<J> + Route<K>,
    J: Accepts<M> + GrainInterface<Key: Hash>,
    K: Accepts<R> + GrainInterface<Key: Hash + Send>,
    M: Message,
    R: Outcome<M, Context: Send>,
{
    let reply_to = reply_to.clone();
    let next = Box::new(move |silo: &'static S, outcome: Result<Reply, NoReply>| {
        let outcome = outcome.and_then(downcast::<M::Reply>);
        let _undelivered = send::<S, K, R>(silo, None, &reply_to, R::from((context, outcome)));
    });
    post(silo, deadline, to, msg, Sink::then(silo, next)).map_err(|(msg, _)| Undelivered::new(msg))
}

pub(crate) fn downcast<T: 'static>(reply: Reply) -> Result<T, NoReply> {
    reply
        .0
        .downcast::<T>()
        .map(|reply| *reply)
        .map_err(|_mismatch| NoReply)
}

/// A reply being awaited, resolving to [`NoReply`] after the silo's
/// response timeout.
pub struct Awaiting<S: Silo, T> {
    silo: &'static S,
    receiver: ReplyReceiver<S>,
    reply: core::marker::PhantomData<fn() -> T>,
}

impl<S: Silo, T> fmt::Debug for Awaiting<S, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Awaiting")
    }
}

impl<S: Silo, T: 'static> Awaiting<S, T> {
    pub(crate) const fn new(silo: &'static S, receiver: ReplyReceiver<S>) -> Self {
        Self {
            silo,
            receiver,
            reply: core::marker::PhantomData,
        }
    }

    /// Wait for the reply.
    ///
    /// # Errors
    ///
    /// [`NoReply`] when the turn failed, the reply was lost or the response
    /// timeout elapsed first.
    pub async fn reply(mut self) -> Result<T, NoReply> {
        let timeout = self
            .silo
            .binding()
            .sleep(self.silo.config().response_timeout());
        let receiver = &mut self.receiver;
        let recv = poll_fn(|cx| ChannelsOf::<S>::poll_recv(receiver, cx));
        match select(pin!(recv), pin!(timeout)).await {
            Either::Left((Some(outcome), _)) => outcome.and_then(downcast::<T>),
            Either::Left((None, _)) | Either::Right(((), _)) => Err(NoReply),
        }
    }
}

async fn ask<S: Silo, T: 'static, M>(
    awaiting: Result<Awaiting<S, T>, Undelivered<M>>,
) -> Result<T, NoReply> {
    match awaiting {
        Ok(awaiting) => awaiting.reply().await,
        Err(_undelivered) => Err(NoReply),
    }
}

/// Future of a reply awaited through [`LocalCaller`].
pub type LocalPending<T> = Pin<Box<dyn Future<Output = Result<T, NoReply>>>>;

/// Future of a reply awaited through [`Caller`].
pub type SendPending<T> = Pin<Box<dyn Future<Output = Result<T, NoReply>> + Send>>;

macro_rules! messaging {
    ($ty:ident [$($param:ident),*], $deadline:expr) => {
        impl<S, $($param,)* J, M> LocalMessenger<J, M> for $ty<S, $($param),*>
        where
            S: Route<J>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote, Key: Hash>,
            M: Message,
        {
            fn send(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> {
                ready(send(self.silo, $deadline(&*self), to, msg))
            }
        }

        impl<S, $($param,)* J, M> Messenger<J, M> for $ty<S, $($param),*>
        where
            S: Route<J>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote, Key: Hash>,
            M: Message + Send,
        {
            fn send(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send {
                ready(send(self.silo, $deadline(&*self), to, msg))
            }
        }

        impl<S, $($param,)* J, M> LocalCaller<J, M> for $ty<S, $($param),*>
        where
            S: Route<J>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote, Key: Hash>,
            M: Message,
        {
            type Pending = LocalPending<M::Reply>;

            fn call(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> {
                ready(
                    call(self.silo, $deadline(&*self), to, msg)
                        .map(|awaiting| -> Self::Pending { Box::pin(awaiting.reply()) }),
                )
            }
        }

        impl<S, $($param,)* J, M> Caller<J, M> for $ty<S, $($param),*>
        where
            S: Route<J> + Sync,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote, Key: Hash>,
            M: Message<Reply: Send> + Send,
            ReplyReceiver<S>: Send,
            <S::Binding as Binding>::Sleep: Send,
        {
            type Pending = SendPending<M::Reply>;

            fn call(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> + Send {
                ready(
                    call(self.silo, $deadline(&*self), to, msg)
                        .map(|awaiting| -> Self::Pending { Box::pin(awaiting.reply()) }),
                )
            }
        }

        impl<S, $($param,)* J, M, K, R> LocalCallInto<J, M, K, R> for $ty<S, $($param),*>
        where
            S: Route<J> + Route<K>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote, Key: Hash>,
            K: Accepts<R> + GrainInterface<Placement: Remote, Key: Hash + Send>,
            M: Message,
            R: Outcome<M, Context: Send>,
        {
            fn call_into(
                &mut self,
                to: &GrainId<J>,
                msg: M,
                reply_to: &GrainId<K>,
                context: R::Context,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> {
                ready(call_into::<S, J, M, K, R>(
                    self.silo,
                    $deadline(&*self),
                    to,
                    msg,
                    reply_to,
                    context,
                ))
            }
        }

        impl<S, $($param,)* J, M, K, R> CallInto<J, M, K, R> for $ty<S, $($param),*>
        where
            S: Route<J> + Route<K>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote, Key: Hash>,
            K: Accepts<R> + GrainInterface<Placement: Remote, Key: Hash + Send>,
            M: Message + Send,
            R: Outcome<M, Context: Send>,
        {
            fn call_into(
                &mut self,
                to: &GrainId<J>,
                msg: M,
                reply_to: &GrainId<K>,
                context: R::Context,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send {
                ready(call_into::<S, J, M, K, R>(
                    self.silo,
                    $deadline(&*self),
                    to,
                    msg,
                    reply_to,
                    context,
                ))
            }
        }
    };
}

messaging!(Cx[I], |cx: &Self| cx.deadline);
messaging!(Client [], |_: &Self| None);

impl<S, I, C, M> LocalOnSilo<C, M> for Cx<S, I>
where
    S: Route<C>,
    I: GrainInterface,
    C: Capability<Key: Hash> + Accepts<M>,
    M: Message,
{
    fn call_local(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, NoReply>> {
        ask(call(
            self.silo,
            self.deadline,
            &GrainId::<C>::new(key.clone()),
            msg,
        ))
    }
}

impl<S, I, C, M> OnSilo<C, M> for Cx<S, I>
where
    S: Route<C> + Sync,
    I: GrainInterface,
    C: Capability<Key: Hash> + Accepts<M>,
    M: Message<Reply: Send> + Send,
    ReplyReceiver<S>: Send,
    <S::Binding as Binding>::Sleep: Send,
    Self: Send,
{
    fn call_local(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, NoReply>> + Send {
        ask(call(
            self.silo,
            self.deadline,
            &GrainId::<C>::new(key.clone()),
            msg,
        ))
    }
}

impl<S, I, C, M> LocalForKey<C, M> for Cx<S, I>
where
    S: Route<C>,
    I: GrainInterface<Placement = NextTo<C>>,
    C: Capability<Key = I::Key> + Accepts<M>,
    C::Key: Hash,
    M: Message,
{
    fn call_colocated(&mut self, msg: M) -> impl Future<Output = Result<M::Reply, NoReply>> {
        let to = GrainId::<C>::new(self.id.key().clone());
        ask(call(self.silo, self.deadline, &to, msg))
    }
}

impl<S, I, C, M> ForKey<C, M> for Cx<S, I>
where
    S: Route<C> + Sync,
    I: GrainInterface<Placement = NextTo<C>>,
    C: Capability<Key = I::Key> + Accepts<M>,
    C::Key: Hash,
    M: Message<Reply: Send> + Send,
    ReplyReceiver<S>: Send,
    <S::Binding as Binding>::Sleep: Send,
    Self: Send,
{
    fn call_colocated(&mut self, msg: M) -> impl Future<Output = Result<M::Reply, NoReply>> + Send {
        let to = GrainId::<C>::new(self.id.key().clone());
        ask(call(self.silo, self.deadline, &to, msg))
    }
}

impl<S: Silo> Client<S> {
    /// Send `msg` one way to `to`.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn post<J, M>(&self, to: &GrainId<J>, msg: M) -> Result<(), Undelivered<M>>
    where
        S: Route<J>,
        J: Accepts<M> + GrainInterface<Key: Hash>,
        M: Message,
    {
        send(self.silo, None, to, msg)
    }

    /// Queue an already built request for `to`, as timers and reminders
    /// do.
    ///
    /// # Errors
    ///
    /// Hands `request` back when the silo cannot take it.
    pub fn deliver<J>(&self, to: &GrainId<J>, request: J::Request) -> Result<(), J::Request>
    where
        S: Route<J>,
        J: GrainInterface<Key: Hash>,
    {
        self.silo
            .host()
            .deliver(self.silo, to.key().clone(), request, |key, request| {
                Envelope {
                    key,
                    request,
                    sink: Sink::ignore(),
                    deadline: None,
                }
            })
    }

    /// Call `to` with `msg`, also reaching capabilities and other interfaces
    /// grains cannot message directly.
    ///
    /// # Errors
    ///
    /// Hands `msg` back when the silo cannot take it.
    pub fn request<J, M>(
        &self,
        to: &GrainId<J>,
        msg: M,
    ) -> Result<Awaiting<S, M::Reply>, Undelivered<M>>
    where
        S: Route<J>,
        J: Accepts<M> + GrainInterface<Key: Hash>,
        M: Message,
    {
        call(self.silo, None, to, msg)
    }
}
