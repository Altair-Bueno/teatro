use alloc::format;
use alloc::string::String;
use alloc::string::ToString as _;
use core::fmt;
use core::future::ready;
use core::marker::PhantomData;

use teatro_core::Accepts;
use teatro_core::Grain;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::Message;
use teatro_core::NoReply;
use teatro_core::Outcome;
use teatro_core::Receives;
use teatro_core::Remote;
use teatro_core::Undelivered;
use teatro_system::Delivery;
use teatro_system::Topic;

use crate::context::CallAnswer;
use crate::context::CalledInto;
use crate::context::SendAnswer;
use crate::context::Sent;
use crate::context::Subscribed;
use crate::context::Unsubscribed;
use crate::context::call_effect;
use crate::context::call_into_effect;
use crate::context::send_effect;
use crate::context::subscribe_effect;
use crate::context::unsubscribe_effect;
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

impl<G: Grain, T, M: Message> Turn<'_, G, T, M> {
    /// Answer every request `filter` accepts that no expectation matches:
    /// sends and subscriptions are taken, calls whose reply is `()` succeed
    /// and other calls get [`NoReply`]. `|_| true` accepts everything.
    pub fn accepts(mut self, filter: impl Fn(&Effect) -> bool + Send + 'static) -> Self {
        self.cx().script.accept(filter);
        self
    }

    fn expect_send<I, N>(
        mut self,
        description: String,
        matches: impl Fn(&Sent<I, N>) -> Result<(), String> + Send + 'static,
        delivered: bool,
    ) -> Self
    where
        I: Accepts<N> + GrainInterface<Placement: Remote>,
        N: Message,
    {
        self.cx().script.expect::<Sent<I, N>, SendAnswer<N>>(
            description,
            matches,
            move |(_, msg)| {
                if delivered {
                    Ok(())
                } else {
                    Err(Undelivered::new(msg))
                }
            },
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
            true,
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
            true,
        )
    }

    /// The grain sends `msg` to `target`, and the framework hands it back
    /// undelivered.
    pub fn sends_undelivered<I, N>(self, target: &GrainId<I>, msg: N) -> Self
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
            false,
        )
    }

    /// The grain calls `target` with `msg`, and gets `reply`.
    pub fn calls<I, N>(
        mut self,
        target: &GrainId<I>,
        msg: N,
        reply: Result<N::Reply, NoReply>,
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
}
