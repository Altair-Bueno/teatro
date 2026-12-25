//! The messaging traits of [`Cx`] and [`Client`].

use core::future::Future;
use core::hash::Hash;

use teatro::Accepts;
use teatro::Blocking;
use teatro::CallError;
use teatro::CallInto;
use teatro::Caller;
use teatro::Capability;
use teatro::ForKey;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::LocalBlocking;
use teatro::LocalCallInto;
use teatro::LocalCaller;
use teatro::LocalForKey;
use teatro::LocalMessenger;
use teatro::LocalOnSilo;
use teatro::Message;
use teatro::Messenger;
use teatro::NextTo;
use teatro::OnSilo;
use teatro::Outcome;
use teatro::Receives;
use teatro::Remote;
use teatro::Undelivered;
use teatro::runtime::Encode;
use teatro::system::BlockingApi;
use teatro::system::SpawnApi;
use teatro::system::Work;

use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::Awaits;
use crate::cluster::CodecOf;
use crate::cluster::Replies;
use crate::cluster::Sends;
use crate::context::Awaiting;
use crate::context::Client;
use crate::context::Cx;
use crate::context::Pending;
use crate::context::awaiting::ask;
use crate::context::outcome::Bringing;
use crate::context::outcome::EncodeReply;
use crate::context::outcome::reply_into;
use crate::delivery::Delivery;
use crate::flavor::Flavor;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;

/// The tasks that the spawner of `S` runs.
type TaskOf<S> = <<S as Silo>::Flavor as Flavor>::Boxed<()>;

macro_rules! messaging {
    ($ty:ident [$($param:ident),*], $deadline:expr) => {
        impl<S, $($param,)* J, M> LocalMessenger<J, M> for $ty<S, $($param),*>
        where
            S: Route<J>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M>, Key: Hash>,
            M: Message,
        {
            fn send(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> {
                Delivery::<Local>::send::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg)
            }
        }

        impl<S, $($param,)* J, M> Messenger<J, M> for $ty<S, $($param),*>
        where
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M>, Key: Hash>,
            M: Message + Send,
            S: SharedRoute<J>,
            J::Key: Send,
        {
            fn send(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send {
                Delivery::<Shared>::send::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg)
            }
        }

        impl<S, $($param,)* J, M> LocalCaller<J, M> for $ty<S, $($param),*>
        where
            S: Route<J>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M> + Awaits<S, J, M>, Key: Hash>,
            M: Message<Reply: Send>,
        {
            type Pending = Pending<S, M::Reply>;

            fn call(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> {
                let called = Delivery::<Local>::call::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg);
                async move { called.await.map(Awaiting::reply) }
            }
        }

        impl<S, $($param,)* J, M> Caller<J, M> for $ty<S, $($param),*>
        where
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M> + Awaits<S, J, M>, Key: Hash>,
            M: Message<Reply: Send> + Send,
            S: SharedRoute<J>,
            J::Key: Send,
        {
            type Pending = Pending<S, M::Reply>;

            fn call(
                &mut self,
                to: &GrainId<J>,
                msg: M,
            ) -> impl Future<Output = Result<Self::Pending, Undelivered<M>>> + Send {
                let called = Delivery::<Shared>::call::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg);
                async move { called.await.map(Awaiting::reply) }
            }
        }

        impl<S, $($param,)* J, M, K, R> LocalCallInto<J, M, K, R> for $ty<S, $($param),*>
        where
            S: Route<J> + Route<K> + Route<SpawnApi<TaskOf<S>>>,
            S::Flavor: Makes<Bringing<S, K>>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M> + Replies<S, J, M>, Key: Hash>,
            K: Receives<R> + GrainInterface<Placement: Remote, Key: Hash + Send>,
            M: Message<Reply: Send>,
            R: Outcome<M, Context: Send>,
            CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
        {
            fn call_into(
                &mut self,
                to: &GrainId<J>,
                msg: M,
                reply_to: &GrainId<K>,
                context: R::Context,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> {
                let then = reply_into::<S, M, K, R, S::Flavor>(
                    reply_to.key().clone(),
                    context,
                    EncodeReply::replied::<J>(),
                );
                Delivery::<Local>::call_then::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg, then)
            }
        }

        impl<S, $($param,)* J, M, K, R> CallInto<J, M, K, R> for $ty<S, $($param),*>
        where
            S: SharedRoute<K> + Route<SpawnApi<SendTask>>,
            $($param: GrainInterface,)*
            J: Accepts<M> + GrainInterface<Placement: Remote + Sends<S, J, M> + Replies<S, J, M>, Key: Hash>,
            K: Receives<R> + GrainInterface<Placement: Remote, Key: Hash + Send>,
            M: Message<Reply: Send> + Send,
            R: Outcome<M, Context: Send> + Send,
            CodecOf<S>: Encode<K::Key> + Encode<R::Context>,
            S: SharedRoute<J>,
            J::Key: Send,
        {
            fn call_into(
                &mut self,
                to: &GrainId<J>,
                msg: M,
                reply_to: &GrainId<K>,
                context: R::Context,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send {
                let then = reply_into::<S, M, K, R, Shared>(
                    reply_to.key().clone(),
                    context,
                    EncodeReply::replied::<J>(),
                );
                Delivery::<Shared>::call_then::<S, J, M>(self.silo, $deadline(&*self), to.key().clone(), msg, then)
            }
        }

        impl<S, $($param,)*> LocalBlocking for $ty<S, $($param),*>
        where
            S: Route<BlockingApi>,
            $($param: GrainInterface,)*
        {
            fn blocking<T, W>(&mut self, work: W) -> impl Future<Output = Result<T, CallError>>
            where
                T: Send + 'static,
                W: FnOnce() -> T + Send + 'static,
            {
                let worked = Delivery::<Local>::block::<S>(self.silo, $deadline(&*self), Work::new(work));
                async move { worked.await?.downcast().map_err(|_mismatch| CallError::NoReply) }
            }
        }

        impl<S, $($param,)*> Blocking for $ty<S, $($param),*>
        where
            S: SharedRoute<BlockingApi>,
            $($param: GrainInterface,)*
        {
            fn blocking<T, W>(&mut self, work: W) -> impl Future<Output = Result<T, CallError>> + Send
            where
                T: Send + 'static,
                W: FnOnce() -> T + Send + 'static,
            {
                let worked = Delivery::<Shared>::block::<S>(self.silo, $deadline(&*self), Work::new(work));
                async move { worked.await?.downcast().map_err(|_mismatch| CallError::NoReply) }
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
    M: Message<Reply: Send>,
{
    fn call_on_silo(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> {
        ask(Delivery::<Local>::call::<S, C, M>(
            self.silo,
            self.deadline,
            key.clone(),
            msg,
        ))
    }
}

impl<S, I, C, M> OnSilo<C, M> for Cx<S, I>
where
    I: GrainInterface,
    C: Capability<Key: Hash> + Accepts<M>,
    M: Message<Reply: Send> + Send,
    S: SharedRoute<C>,
    C::Key: Send,
{
    fn call_on_silo(
        &mut self,
        key: &C::Key,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send {
        ask(Delivery::<Shared>::call::<S, C, M>(
            self.silo,
            self.deadline,
            key.clone(),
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
    M: Message<Reply: Send>,
{
    fn call_colocated(&mut self, msg: M) -> impl Future<Output = Result<M::Reply, CallError>> {
        ask(Delivery::<Local>::call::<S, C, M>(
            self.silo,
            self.deadline,
            self.id.key().clone(),
            msg,
        ))
    }
}

impl<S, I, C, M> ForKey<C, M> for Cx<S, I>
where
    I: GrainInterface<Placement = NextTo<C>>,
    C: Capability<Key = I::Key> + Accepts<M>,
    C::Key: Hash,
    M: Message<Reply: Send> + Send,
    S: SharedRoute<C>,
    C::Key: Send,
{
    fn call_colocated(
        &mut self,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send {
        ask(Delivery::<Shared>::call::<S, C, M>(
            self.silo,
            self.deadline,
            self.id.key().clone(),
            msg,
        ))
    }
}
