use core::fmt;
use core::future::Future;
use core::future::Ready;
use core::future::ready;
use core::marker::PhantomData;

use duplicate::duplicate;
use teatro_core::Accepts;
use teatro_core::Activation;
use teatro_core::CallInto;
use teatro_core::Caller;
use teatro_core::Clock;
use teatro_core::Grain;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::LocalCallInto;
use teatro_core::LocalCaller;
use teatro_core::LocalMessenger;
use teatro_core::Message;
use teatro_core::Messenger;
use teatro_core::NoReply;
use teatro_core::Outcome;
use teatro_core::Persist;
use teatro_core::Persistence;
use teatro_core::Receives;
use teatro_core::Remote;
use teatro_core::SingleActivation;
use teatro_core::Undelivered;
use teatro_system::Delivery;
use teatro_system::LocalSubscriptions;
use teatro_system::Subscriptions;
use teatro_system::Topic;

use crate::script::Effect;
use crate::script::Kind;
use crate::script::Script;
use crate::script::unit;

/// The context a [`Stage`](crate::Stage) hands its grain: every capability
/// a grain may ask for, answered by the turn's expectations.
///
/// `T` is the instant its [`Clock`] reads, `()` until the stage sets one.
pub struct StageCx<G: Grain, T = ()> {
    id: GrainId<G::Interface>,
    now: T,
    pub(crate) script: Script,
    pub(crate) persistence: Option<Persistence>,
}

impl<G: Grain, T: fmt::Debug> fmt::Debug for StageCx<G, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StageCx")
            .field("id", &self.id)
            .field("now", &self.now)
            .field("script", &self.script)
            .field("persistence", &self.persistence)
            .finish()
    }
}

impl<G: Grain, T> StageCx<G, T> {
    pub(crate) fn new(key: <G::Interface as GrainInterface>::Key, now: T) -> Self {
        Self {
            id: GrainId::new(key),
            now,
            script: Script::default(),
            persistence: None,
        }
    }

    pub(crate) fn at<U>(self, now: U) -> StageCx<G, U> {
        StageCx {
            id: self.id,
            now,
            script: self.script,
            persistence: self.persistence,
        }
    }

    pub(crate) fn set_now(&mut self, now: T) {
        self.now = now;
    }
}

impl<G: Grain, T> Activation for StageCx<G, T> {
    type Interface = G::Interface;

    fn id(&self) -> &GrainId<G::Interface> {
        &self.id
    }
}

impl<G: Grain, T: Copy + Ord> Clock for StageCx<G, T> {
    type Instant = T;

    fn now(&self) -> T {
        self.now
    }
}

impl<G, T> Persist for StageCx<G, T>
where
    G: Grain<Interface: GrainInterface<Placement: SingleActivation>>,
{
    fn persist(&mut self, persistence: Persistence) {
        self.persistence = Some(persistence);
    }
}

/// What a send passes: the target and the message.
pub(crate) type Sent<I, M> = (GrainId<I>, M);

/// What a send gets back.
pub(crate) type SendAnswer<M> = Result<(), Undelivered<M>>;

/// What a call gets back: the pending reply, or the message undelivered.
pub(crate) type CallAnswer<M> =
    Result<Ready<Result<<M as Message>::Reply, NoReply>>, Undelivered<M>>;

/// What a call into passes: the target, the message, where the outcome goes
/// and the context it carries.
pub(crate) type CalledInto<I, M, J, R> = (GrainId<I>, M, GrainId<J>, <R as Outcome<M>>::Context);

/// What a subscription passes: the stream, the subscriber and its context,
/// tagged with the topic and the delivery so that subscriptions of other
/// topics never match.
pub(crate) type Subscribed<T, J, R> = (
    <T as Topic>::Key,
    GrainId<J>,
    <R as Delivery<T>>::Context,
    PhantomData<fn() -> (T, R)>,
);

/// What an unsubscription passes: the stream and the subscriber.
pub(crate) type Unsubscribed<T, J, R> =
    (<T as Topic>::Key, GrainId<J>, PhantomData<fn() -> (T, R)>);

pub(crate) fn send_effect<I: GrainInterface, M: Message>(to: &GrainId<I>) -> Effect {
    Effect::new(Kind::Send, I::NAME, M::NAME, to.key())
}

pub(crate) fn call_effect<I: GrainInterface, M: Message>(to: &GrainId<I>) -> Effect {
    Effect::new(Kind::Call, I::NAME, M::NAME, to.key())
}

pub(crate) fn call_into_effect<I: GrainInterface, M: Message>(to: &GrainId<I>) -> Effect {
    Effect::new(Kind::CallInto, I::NAME, M::NAME, to.key())
}

pub(crate) fn subscribe_effect<T: Topic, R: Message>(stream: &T::Key) -> Effect {
    Effect::new(Kind::Subscribe, T::NAMESPACE, R::NAME, stream)
}

pub(crate) fn unsubscribe_effect<T: Topic, R: Message>(stream: &T::Key) -> Effect {
    Effect::new(Kind::Unsubscribe, T::NAMESPACE, R::NAME, stream)
}

duplicate! {
    [
        messenger caller call_into_trait subscriptions maybe_send;
        [LocalMessenger] [LocalCaller] [LocalCallInto] [LocalSubscriptions] [];
        [Messenger] [Caller] [CallInto] [Subscriptions] [+ Send];
    ]
    impl<G, T, I, M> messenger<I, M> for StageCx<G, T>
    where
        G: Grain,
        I: Accepts<M> + GrainInterface<Placement: Remote>,
        M: Message maybe_send,
    {
        fn send(
            &mut self,
            to: &GrainId<I>,
            msg: M,
        ) -> impl Future<Output = SendAnswer<M>> maybe_send {
            let effect = send_effect::<I, M>(to);
            ready(self.script.answer::<Sent<I, M>, SendAnswer<M>>(
                &effect,
                (to.clone(), msg),
                |_| Ok(()),
                |(_, msg)| Err(Undelivered::new(msg)),
            ))
        }
    }

    impl<G, T, I, M> caller<I, M> for StageCx<G, T>
    where
        G: Grain,
        I: Accepts<M> + GrainInterface<Placement: Remote>,
        M: Message<Reply: 'static maybe_send> maybe_send,
    {
        type Pending = Ready<Result<M::Reply, NoReply>>;

        fn call(
            &mut self,
            to: &GrainId<I>,
            msg: M,
        ) -> impl Future<Output = CallAnswer<M>> maybe_send {
            let effect = call_effect::<I, M>(to);
            ready(self.script.answer::<Sent<I, M>, CallAnswer<M>>(
                &effect,
                (to.clone(), msg),
                |_| Ok(ready(unit().ok_or(NoReply))),
                |(_, msg)| Err(Undelivered::new(msg)),
            ))
        }
    }

    impl<G, T, I, M, J, R> call_into_trait<I, M, J, R> for StageCx<G, T>
    where
        G: Grain,
        I: Accepts<M> + GrainInterface<Placement: Remote>,
        M: Message maybe_send,
        J: Receives<R> + GrainInterface<Placement: Remote>,
        R: Outcome<M, Context: 'static>,
    {
        fn call_into(
            &mut self,
            to: &GrainId<I>,
            msg: M,
            reply_to: &GrainId<J>,
            context: R::Context,
        ) -> impl Future<Output = SendAnswer<M>> maybe_send {
            let effect = call_into_effect::<I, M>(to);
            ready(self.script.answer::<CalledInto<I, M, J, R>, SendAnswer<M>>(
                &effect,
                (to.clone(), msg, reply_to.clone(), context),
                |_| Ok(()),
                |(_, msg, _, _)| Err(Undelivered::new(msg)),
            ))
        }
    }

    impl<G, T, Q, J, R> subscriptions<Q, J, R> for StageCx<G, T>
    where
        G: Grain,
        Q: Topic,
        J: Receives<R> + GrainInterface<Placement: Remote>,
        R: Delivery<Q, Context: 'static maybe_send>,
    {
        fn subscribe(
            &mut self,
            stream: &Q::Key,
            subscriber: &GrainId<J>,
            context: R::Context,
        ) -> impl Future<Output = Result<(), Undelivered<R::Context>>> maybe_send {
            let effect = subscribe_effect::<Q, R>(stream);
            ready(self.script.answer::<Subscribed<Q, J, R>, Result<(), Undelivered<R::Context>>>(
                &effect,
                (stream.clone(), subscriber.clone(), context, PhantomData),
                |_| Ok(()),
                |(_, _, context, _)| Err(Undelivered::new(context)),
            ))
        }

        fn unsubscribe(
            &mut self,
            stream: &Q::Key,
            subscriber: &GrainId<J>,
        ) -> impl Future<Output = Result<(), Undelivered<()>>> maybe_send {
            let effect = unsubscribe_effect::<Q, R>(stream);
            ready(self.script.answer::<Unsubscribed<Q, J, R>, Result<(), Undelivered<()>>>(
                &effect,
                (stream.clone(), subscriber.clone(), PhantomData),
                |_| Ok(()),
                |_| Err(Undelivered::new(())),
            ))
        }
    }
}
