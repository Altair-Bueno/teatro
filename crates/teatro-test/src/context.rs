use core::any::Any;
use core::any::TypeId;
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
use teatro_core::Capability;
use teatro_core::Clock;
use teatro_core::ForKey;
use teatro_core::Grain;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::Interfaces;
use teatro_core::LocalCallInto;
use teatro_core::LocalCaller;
use teatro_core::LocalForKey;
use teatro_core::LocalMessenger;
use teatro_core::LocalOnSilo;
use teatro_core::Message;
use teatro_core::Messenger;
use teatro_core::NextTo;
use teatro_core::NoReply;
use teatro_core::OnSilo;
use teatro_core::Outcome;
use teatro_core::Persist;
use teatro_core::Persistence;
use teatro_core::Receives;
use teatro_core::Remote;
use teatro_core::SingleActivation;
use teatro_core::Undelivered;
use teatro_core::runtime::Decodes;
use teatro_core::runtime::Embed;
use teatro_core::runtime::Pick;
use teatro_system::Delivery;
use teatro_system::Forget;
use teatro_system::LocalForget;
use teatro_system::LocalSetReminder;
use teatro_system::LocalSubscriptions;
use teatro_system::ReminderName;
use teatro_system::Schedule;
use teatro_system::SetReminder;
use teatro_system::Stop;
use teatro_system::Subscriptions;
use teatro_system::TimerApi;
use teatro_system::Topic;

use crate::host::Hosts;
use crate::script::Due;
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
    pub(crate) hosts: Hosts,
}

impl<G: Grain, T: fmt::Debug> fmt::Debug for StageCx<G, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StageCx")
            .field("id", &self.id)
            .field("now", &self.now)
            .field("script", &self.script)
            .field("persistence", &self.persistence)
            .field("hosts", &self.hosts)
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
            hosts: Hosts::default(),
        }
    }

    pub(crate) fn at<U>(self, now: U) -> StageCx<G, U> {
        StageCx {
            id: self.id,
            now,
            script: self.script,
            persistence: self.persistence,
            hosts: self.hosts,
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

/// What a call to a capability on the silo passes: the capability's key
/// and the message, tagged with the capability.
pub(crate) type CalledLocal<C, M> = (<C as GrainInterface>::Key, M, PhantomData<fn() -> C>);

/// What a call to the colocated capability passes: the message, tagged
/// with the capability.
pub(crate) type CalledColocated<C, M> = (M, PhantomData<fn() -> C>);

/// What a call to a capability gets back.
pub(crate) type LocalAnswer<M> = Result<<M as Message>::Reply, NoReply>;

pub(crate) fn call_local_effect<C: GrainInterface, M: Message>(key: &C::Key) -> Effect {
    Effect::new(Kind::CallLocal, C::NAME, M::NAME, key)
}

pub(crate) fn call_colocated_effect<C: GrainInterface, M: Message>(key: &C::Key) -> Effect {
    Effect::new(Kind::CallColocated, C::NAME, M::NAME, key)
}

impl<G: Grain, T> StageCx<G, T> {
    /// Answer a call to capability `C` with key `key`: with the next
    /// expected request if it matches, or else with the grain the stage
    /// hosts for `C`, or else as the script says.
    fn call_capability<C, M, A>(
        &mut self,
        effect: &Effect,
        key: &C::Key,
        args: A,
        msg: impl FnOnce(A) -> M,
    ) -> LocalAnswer<M>
    where
        C: Capability<Request: From<M>>,
        M: Message,
        A: 'static,
    {
        let stopped = self.stopped_timer::<C, M>(key);
        let answer = self.answer_capability::<C, M, A>(effect, key, args, msg);
        if let (Some(name), Ok(_)) = (stopped, &answer) {
            self.script.timers.forget(Due::Timer(name));
        }
        answer
    }

    fn answer_capability<C, M, A>(
        &mut self,
        effect: &Effect,
        key: &C::Key,
        args: A,
        msg: impl FnOnce(A) -> M,
    ) -> LocalAnswer<M>
    where
        C: Capability<Request: From<M>>,
        M: Message,
        A: 'static,
    {
        if !self.script.next_matches::<A, LocalAnswer<M>>(&args) && self.hosts.hosts::<C>(key) {
            if let Some(reply) = self.hosts.ask::<C, M>(key, msg(args)) {
                return reply;
            }
            unreachable!("the stage hosts the capability");
        }
        self.script
            .answer(effect, args, |_| unit().ok_or(NoReply), |_| Err(NoReply))
    }

    /// The name of the grain's own timer that message `M` to capability
    /// `C` with key `key` stops, whatever requests the timer delivers.
    fn stopped_timer<C: Capability, M: Message>(&self, key: &C::Key) -> Option<&'static str> {
        let key: &dyn Any = key;
        let (grain, name) = key.downcast_ref::<(GrainId<G::Interface>, &'static str)>()?;
        let stops = TypeId::of::<M>() == TypeId::of::<Stop>()
            && C::NAME == TimerApi::<G::Interface>::NAME
            && C::PARAMS == TimerApi::<G::Interface>::PARAMS;
        (stops && *grain == self.id).then_some(*name)
    }
}

/// What setting a reminder passes: its name, its schedule and the request
/// it delivers.
pub(crate) type Reminded<Q> = (ReminderName, Schedule, Q);

/// What removing a reminder passes: its name.
pub(crate) type Forgotten = (ReminderName, PhantomData<fn() -> Schedule>);

pub(crate) fn remind_effect<I: GrainInterface>(name: ReminderName) -> Effect {
    Effect::new(Kind::Remind, I::NAME, "", &name)
}

pub(crate) fn forget_effect<I: GrainInterface>(name: ReminderName) -> Effect {
    Effect::new(Kind::Forget, I::NAME, "", &name)
}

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
        messenger caller call_into_trait subscriptions on_silo for_key set_reminder forget_trait maybe_send;
        [LocalMessenger] [LocalCaller] [LocalCallInto] [LocalSubscriptions] [LocalOnSilo] [LocalForKey] [LocalSetReminder] [LocalForget] [];
        [Messenger] [Caller] [CallInto] [Subscriptions] [OnSilo] [ForKey] [SetReminder] [Forget] [+ Send];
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

    impl<G, T, C, M> on_silo<C, M> for StageCx<G, T>
    where
        G: Grain,
        C: Capability<Key: 'static> + Accepts<M>,
        M: Message<Reply: 'static maybe_send> maybe_send,
    {
        fn call_local(
            &mut self,
            key: &C::Key,
            msg: M,
        ) -> impl Future<Output = LocalAnswer<M>> maybe_send {
            let effect = call_local_effect::<C, M>(key);
            ready(self.call_capability::<C, M, CalledLocal<C, M>>(
                &effect,
                key,
                (key.clone(), msg, PhantomData),
                |(_, msg, _)| msg,
            ))
        }
    }

    impl<G, T, C, M> for_key<C, M> for StageCx<G, T>
    where
        G: Grain<Interface: GrainInterface<Placement = NextTo<C>>>,
        C: Capability<Key = <G::Interface as GrainInterface>::Key> + Accepts<M>,
        M: Message<Reply: 'static maybe_send> maybe_send,
    {
        fn call_colocated(&mut self, msg: M) -> impl Future<Output = LocalAnswer<M>> maybe_send {
            let key = self.id().key().clone();
            let effect = call_colocated_effect::<C, M>(&key);
            ready(self.call_capability::<C, M, CalledColocated<C, M>>(
                &effect,
                &key,
                (msg, PhantomData),
                |(msg, _)| msg,
            ))
        }
    }

    impl<G, T> set_reminder<G> for StageCx<G, T>
    where
        G: Interfaces,
    {
        fn remind<M, N>(
            &mut self,
            name: ReminderName,
            schedule: Schedule,
            msg: M,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send
        where
            M: Message,
            G::Implements: Pick<M, N, Interface: Decodes<M>>,
            G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
        {
            let mut effect = remind_effect::<G::Interface>(name);
            effect.set_message(M::NAME);
            ready(self.script.answer::<Reminded<G::Mailbox>, Result<(), NoReply>>(
                &effect,
                (name, schedule, G::mail(msg)),
                |_| Ok(()),
                |_| Err(NoReply),
            ))
        }
    }

    impl<G: Grain, T> forget_trait for StageCx<G, T> {
        fn forget(&mut self, name: ReminderName) -> impl Future<Output = Result<(), Undelivered<()>>> maybe_send {
            let effect = forget_effect::<G::Interface>(name);
            ready(self.script.answer::<Forgotten, Result<(), Undelivered<()>>>(
                &effect,
                (name, PhantomData),
                |_| Ok(()),
                |_| Err(Undelivered::new(())),
            ))
        }
    }
}
