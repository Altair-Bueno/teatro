use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::string::ToString as _;
use core::fmt;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::Accepts;
use teatro_core::Activation as _;
use teatro_core::CallError;
use teatro_core::Capability;
use teatro_core::Grain;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::Interfaces;
use teatro_core::Message;
use teatro_core::Outcome;
use teatro_core::Receives;
use teatro_core::Remote;
use teatro_core::Undelivered;
use teatro_system::Delivery;
use teatro_system::ReminderName;
use teatro_system::Schedule;
use teatro_system::Start;
use teatro_system::TimerApi;
use teatro_system::Topic;

use crate::context::CallAnswer;
use crate::context::CalledColocated;
use crate::context::CalledInto;
use crate::context::CalledLocal;
use crate::context::Forgotten;
use crate::context::LocalAnswer;
use crate::context::Reminded;
use crate::context::SendAnswer;
use crate::context::Sent;
use crate::context::Subscribed;
use crate::context::Unsubscribed;
use crate::context::call_colocated_effect;
use crate::context::call_effect;
use crate::context::call_into_effect;
use crate::context::call_local_effect;
use crate::context::forget_effect;
use crate::context::remind_effect;
use crate::context::send_effect;
use crate::context::subscribe_effect;
use crate::context::unsubscribe_effect;
use crate::script::Due;
use crate::script::Effect;
use crate::script::equal;
use crate::stage::Turn;

/// A test on a message a grain passed, saying what is wrong with it.
fn exactly<M: PartialEq + fmt::Debug>(expected: M) -> impl Fn(&M) -> Result<(), String> {
    move |got| equal("the message", got, &expected)
}

fn satisfying<M>(predicate: impl Fn(&M) -> bool) -> impl Fn(&M) -> Result<(), String> {
    move |got| {
        if predicate(got) {
            Ok(())
        } else {
            Err(String::from("the message did not satisfy the test"))
        }
    }
}

impl<G: Grain, T, M: Message, Req, W> Turn<'_, G, T, M, Req, W> {
    /// Answer every request `filter` accepts that no expectation matches:
    /// sends and subscriptions are taken, calls whose reply is `()` succeed
    /// and other calls get [`CallError::NoReply`]. `|_| true` accepts
    /// everything.
    pub fn accepts(mut self, filter: impl Fn(&Effect) -> bool + Send + 'static) -> Self {
        self.cx().script.accept(filter);
        self
    }

    fn expect_send<I, N>(
        mut self,
        description: String,
        matches: impl Fn(&Sent<I, N>) -> Result<(), String> + Send + 'static,
        answer: Result<(), CallError>,
    ) -> Self
    where
        I: Accepts<N> + GrainInterface<Placement: Remote>,
        N: Message,
    {
        self.cx().script.expect::<Sent<I, N>, SendAnswer<N>>(
            description,
            matches,
            move |(_, msg)| answer.map_err(|error| Undelivered::new(msg, error)),
        );
        self
    }

    /// The grain sends `msg` to `target`, which takes it.
    pub fn sends<I, N>(self, target: &GrainId<I>, msg: N) -> Self
    where
        I: Accepts<N> + GrainInterface<Placement: Remote, Key: Send>,
        N: Message + PartialEq + fmt::Debug + Send,
    {
        let description = format!("{} {msg:?}", send_effect::<I, N>(target));
        let target = target.clone();
        let msg = exactly(msg);
        self.expect_send(
            description,
            move |(got, sent)| {
                equal("the target", got, &target)?;
                msg(sent)
            },
            Ok(()),
        )
    }

    /// The grain sends to `target` a message `predicate` accepts, which
    /// `target` takes.
    pub fn sends_where<I, N>(
        self,
        target: &GrainId<I>,
        predicate: impl Fn(&N) -> bool + Send + 'static,
    ) -> Self
    where
        I: Accepts<N> + GrainInterface<Placement: Remote, Key: Send>,
        N: Message,
    {
        let description = send_effect::<I, N>(target).to_string();
        let target = target.clone();
        let msg = satisfying(predicate);
        self.expect_send(
            description,
            move |(got, sent)| {
                equal("the target", got, &target)?;
                msg(sent)
            },
            Ok(()),
        )
    }

    /// The grain sends `msg` to `target`, and the framework hands it back
    /// undelivered, `error` [telling](Undelivered::error) whether it may
    /// have run.
    pub fn sends_undelivered<I, N>(self, target: &GrainId<I>, msg: N, error: CallError) -> Self
    where
        I: Accepts<N> + GrainInterface<Placement: Remote, Key: Send>,
        N: Message + PartialEq + fmt::Debug + Send,
    {
        let description = format!("undelivered {} {msg:?}", send_effect::<I, N>(target));
        let target = target.clone();
        let msg = exactly(msg);
        self.expect_send(
            description,
            move |(got, sent)| {
                equal("the target", got, &target)?;
                msg(sent)
            },
            Err(error),
        )
    }

    /// The grain calls `target` with `msg`, and gets `reply`.
    pub fn calls<I, N>(
        mut self,
        target: &GrainId<I>,
        msg: N,
        reply: Result<N::Reply, CallError>,
    ) -> Self
    where
        I: Accepts<N> + GrainInterface<Placement: Remote, Key: Send>,
        N: Message<Reply: Send> + PartialEq + fmt::Debug + Send,
    {
        let description = format!("{} {msg:?}", call_effect::<I, N>(target));
        let target = target.clone();
        let msg = exactly(msg);
        self.cx().script.expect::<Sent<I, N>, CallAnswer<N>>(
            description,
            move |(got, sent)| {
                equal("the target", got, &target)?;
                msg(sent)
            },
            move |_| Ok(ready(reply)),
        );
        self
    }

    /// The grain calls `target` with `msg`, asking for the outcome to reach
    /// `reply_to` with `context`.
    pub fn calls_into<I, N, J, R>(
        mut self,
        target: &GrainId<I>,
        msg: N,
        reply_to: &GrainId<J>,
        context: R::Context,
    ) -> Self
    where
        I: Accepts<N> + GrainInterface<Placement: Remote, Key: Send>,
        N: Message + PartialEq + fmt::Debug + Send,
        J: Receives<R> + GrainInterface<Placement: Remote, Key: Send>,
        R: Outcome<N, Context: PartialEq + fmt::Debug + Send + 'static>,
    {
        let description = format!(
            "{} {msg:?}, its outcome to {reply_to:?} with {context:?}",
            call_into_effect::<I, N>(target)
        );
        let expected = (target.clone(), msg, reply_to.clone(), context);
        self.cx()
            .script
            .expect::<CalledInto<I, N, J, R>, SendAnswer<N>>(
                description,
                move |got| equal("the call", got, &expected),
                |_| Ok(()),
            );
        self
    }

    /// The grain subscribes `subscriber` to `stream` of topic `Q`, to
    /// receive its items as `R` with `context`.
    pub fn subscribes<Q, R, J>(
        mut self,
        stream: Q::Key,
        subscriber: &GrainId<J>,
        context: R::Context,
    ) -> Self
    where
        Q: Topic<Key: Send>,
        J: Receives<R> + GrainInterface<Placement: Remote, Key: Send>,
        R: Delivery<Q, Context: PartialEq + fmt::Debug + Send>,
    {
        let description = format!(
            "{} for {subscriber:?} with {context:?}",
            subscribe_effect::<Q, R>(&stream)
        );
        let expected = (stream, subscriber.clone(), context);
        self.cx()
            .script
            .expect::<Subscribed<Q, J, R>, Result<(), Undelivered<R::Context>>>(
                description,
                move |(stream, subscriber, context, PhantomData)| {
                    equal(
                        "the subscription",
                        &(stream.clone(), subscriber.clone(), context.clone()),
                        &expected,
                    )
                },
                |_| Ok(()),
            );
        self
    }

    /// The grain unsubscribes `subscriber` from `stream` of topic `Q`, where
    /// it received items as `R`.
    pub fn unsubscribes<Q, R, J>(mut self, stream: Q::Key, subscriber: &GrainId<J>) -> Self
    where
        Q: Topic<Key: Send>,
        J: Receives<R> + GrainInterface<Placement: Remote, Key: Send>,
        R: Delivery<Q>,
    {
        let description = format!("{} for {subscriber:?}", unsubscribe_effect::<Q, R>(&stream));
        let expected = (stream, subscriber.clone());
        self.cx()
            .script
            .expect::<Unsubscribed<Q, J, R>, Result<(), Undelivered<()>>>(
                description,
                move |(stream, subscriber, PhantomData)| {
                    equal(
                        "the unsubscription",
                        &(stream.clone(), subscriber.clone()),
                        &expected,
                    )
                },
                |_| Ok(()),
            );
        self
    }

    /// The grain calls capability `C` with key `key` on its silo with
    /// `msg`, and gets `reply`.
    pub fn calls_local<C, N>(
        mut self,
        key: &C::Key,
        msg: N,
        reply: Result<N::Reply, CallError>,
    ) -> Self
    where
        C: Capability<Key: Send> + Accepts<N>,
        N: Message<Reply: Send> + PartialEq + fmt::Debug + Send,
    {
        let description = format!("{} {msg:?}", call_local_effect::<C, N>(key));
        let expected = (key.clone(), msg);
        self.cx()
            .script
            .expect::<CalledLocal<C, N>, LocalAnswer<N>>(
                description,
                move |(key, msg, PhantomData)| {
                    equal("the key", key, &expected.0)?;
                    equal("the message", msg, &expected.1)
                },
                move |_| reply,
            );
        self
    }

    /// The grain calls capability `C` with key `key` on its silo with a
    /// message `predicate` accepts, and gets `reply`.
    pub fn calls_local_where<C, N>(
        mut self,
        key: &C::Key,
        predicate: impl Fn(&N) -> bool + Send + 'static,
        reply: Result<N::Reply, CallError>,
    ) -> Self
    where
        C: Capability<Key: Send> + Accepts<N>,
        N: Message<Reply: Send>,
    {
        let description = call_local_effect::<C, N>(key).to_string();
        let expected = key.clone();
        let msg = satisfying(predicate);
        self.cx()
            .script
            .expect::<CalledLocal<C, N>, LocalAnswer<N>>(
                description,
                move |(key, sent, PhantomData)| {
                    equal("the key", key, &expected)?;
                    msg(sent)
                },
                move |_| reply,
            );
        self
    }

    /// The grain calls the capability `C` that shares its key with `msg`,
    /// and gets `reply`.
    pub fn calls_colocated<C, N>(mut self, msg: N, reply: Result<N::Reply, CallError>) -> Self
    where
        C: Capability<Key = <G::Interface as GrainInterface>::Key> + Accepts<N>,
        N: Message<Reply: Send> + PartialEq + fmt::Debug + Send,
    {
        let description = format!(
            "{} {msg:?}",
            call_colocated_effect::<C, N>(self.cx().id().key())
        );
        let msg = exactly(msg);
        self.cx()
            .script
            .expect::<CalledColocated<C, N>, LocalAnswer<N>>(
                description,
                move |(sent, PhantomData)| msg(sent),
                move |_| reply,
            );
        self
    }

    /// The grain starts its timer `name` with a [`Start`] of its
    /// interface's requests, due after `due` and then every `period`.
    pub fn starts_timer(self, name: &'static str, due: Duration, period: Option<Duration>) -> Self
    where
        <G::Interface as GrainInterface>::Key: Send,
        <G::Interface as GrainInterface>::Request: Send,
    {
        self.timer::<<G::Interface as GrainInterface>::Request>(name, due, period)
    }

    /// The grain sets its timer `name` through
    /// [`SetTimer`](teatro_system::SetTimer), due after `due` and then every
    /// `period`.
    pub fn sets_timer(self, name: &'static str, due: Duration, period: Option<Duration>) -> Self
    where
        G: Interfaces<Mailbox: Send>,
        <G::Interface as GrainInterface>::Key: Send,
    {
        self.timer::<G::Mailbox>(name, due, period)
    }

    fn timer<Q: Send + 'static>(
        mut self,
        name: &'static str,
        due: Duration,
        period: Option<Duration>,
    ) -> Self
    where
        <G::Interface as GrainInterface>::Key: Send,
    {
        let key = (self.stage.grain_id().clone(), name);
        let description = format!(
            "{} {name} due after {due:?}, then every {period:?}",
            call_local_effect::<TimerApi<G::Interface, Q>, Start<G::Interface, Q>>(&key)
        );
        self.cx().script.expect_with_timers::<
            CalledLocal<TimerApi<G::Interface, Q>, Start<G::Interface, Q>>,
            LocalAnswer<Start<G::Interface, Q>>,
        >(
            description,
            move |(timer, start, PhantomData)| {
                equal("the timer", timer, &key)?;
                equal("the delay", &start.due, &due)?;
                equal("the period", &start.period, &period)
            },
            move |(_, start, PhantomData), timers| {
                timers.start(Due::Timer(name), Box::new(start.request));
                Ok(())
            },
        );
        self
    }

    /// The grain sets its reminder `name` on `schedule`, through
    /// [`SetReminder`](teatro_system::SetReminder).
    pub fn sets_reminder(mut self, name: ReminderName, schedule: Schedule) -> Self
    where
        G: Interfaces<Mailbox: Send>,
    {
        let description = format!("{} on {schedule:?}", remind_effect::<G::Interface>(name));
        self.cx()
            .script
            .expect_with_timers::<Reminded<G::Mailbox>, Result<(), CallError>>(
                description,
                move |(got, when, _)| {
                    equal("the reminder", got, &name)?;
                    equal("the schedule", when, &schedule)
                },
                move |(_, _, request), timers| {
                    timers.start(Due::Reminder(name), Box::new(request));
                    Ok(())
                },
            );
        self
    }

    /// The grain removes its reminder `name`, through
    /// [`Forget`](teatro_system::Forget).
    pub fn forgets(mut self, name: ReminderName) -> Self {
        let description = forget_effect::<G::Interface>(name).to_string();
        self.cx()
            .script
            .expect_with_timers::<Forgotten, Result<(), Undelivered<()>>>(
                description,
                move |(got, PhantomData)| equal("the reminder", got, &name),
                move |_, timers| {
                    timers.forget(Due::Reminder(name));
                    Ok(())
                },
            );
        self
    }
}
