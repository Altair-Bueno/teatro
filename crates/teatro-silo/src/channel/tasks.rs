//! The runner of a persistent channel, which asks the log and the grains what
//! the channel's grain decided, and how a silo hosts both, once per flavour.

use alloc::vec::Vec;
use core::future::pending;
use core::time::Duration;

use teatro::runtime::Fingerprint;
use teatro::system::Attempt;

use crate::binding::Binding as _;
use crate::binding::Silo;
use crate::host::NotStarted;
use crate::host::ReplySender;

/// Hands an attempt to the grain with the encoded key given, from a task of
/// its own, which answers with a [`Progress`](teatro::system::Progress) or
/// drops its end; `false` when the spawner had no room for the task.
pub(crate) type Carry<S> = fn(&'static S, Vec<u8>, Attempt<Vec<u8>>, ReplySender<S>) -> bool;

/// An interface whose one-way messages a silo sends through its channel.
pub(crate) struct Routed<S: Silo> {
    pub(crate) interface: Fingerprint,
    pub(crate) name: &'static str,
    pub(crate) version: u16,
    pub(crate) carry: Carry<S>,
}

/// How a host has the attempts of its interface reach their grains, asked as
/// the silo starts: `None` when the silo sends to them without a channel, or
/// when another host of the interface tells.
pub(crate) type Routing<S> = fn(&'static S) -> Result<Option<Routed<S>>, NotStarted>;

/// Wait until `at`, or for ever.
async fn sleep_until<S: Silo>(silo: &'static S, at: Option<Duration>) {
    let Some(at) = at else {
        return pending().await;
    };
    let binding = silo.binding();
    binding.sleep(at.saturating_sub(binding.now())).await;
}

duplicate::duplicate! {
    [
        flavor delivered_as route_trait spawn_name method task_name maybe_send runner_bounds;
        [local] [crate::flavor::Local] [crate::binding::Route] [SpawnLocal] [spawn_local] [LocalTask] [] [];
        [shared] [crate::flavor::Shared] [crate::SharedRoute] [Spawn] [spawn] [SendTask] [+ Send] [
            S: crate::SharedSilo,
            Envelope<ChannelApi<S>, S>: Send,
            Mailbox<ChannelApi<S>, S>: Send + Sync,
            crate::host::Inbox<ChannelApi<S>, S>: Send,
            crate::host::ReplySender<S>: Sync,
            Host<ChannelApi<S>, S>: Sync,
        ];
    ]
    pub(crate) mod flavor {
        use alloc::boxed::Box;
        use alloc::collections::VecDeque;
        use alloc::vec::Vec;
        use core::future::Future;
        use core::future::poll_fn;
        use core::future::ready;
        use core::mem;
        use core::pin::Pin;
        use core::pin::pin;
        use core::task::Context;
        use core::task::Poll;

        use futures_util::stream::FuturesUnordered;
        use futures_util::stream::StreamExt as _;
        use hashbrown::HashMap;
        use teatro::Message;
        use teatro::GrainInterface;
        use teatro::Receives;
        use teatro::system::Attempt;
        use teatro::system::ForgetEntries;
        use teatro::system::Append;
        use teatro::system::Identify;
        use teatro::system::LogApi;
        use teatro::system::Progress;
        use teatro::system::Unrunnable;

        use super::Routed;
        use super::sleep_until;
        use crate::activation::flavor::pinned_task;
        use crate::attempt::held;
        use crate::backlog::Backlog;
        use crate::binding::Capacity;
        use crate::binding::Channels as _;
        use crate::binding::Silo;
        use crate::binding::spawn_name;
        use crate::binding::task_name;
        use crate::channel::grain::Channel;
        use crate::channel::machine::Ticket;
        use crate::channel::messages::ChannelApi;
        use crate::channel::messages::Heard;
        use crate::channel::machine::Order;
        use crate::channel::machine::Stored;
        use crate::channel::messages::Todo;
        use crate::channel::messages::Turn;
        use crate::channel::kept;
        use crate::channel::settle;
        use crate::cluster::Awaits;
        use crate::cluster::Sends;
        use crate::config::ReplayConfig;
        use crate::context::downcast;
        use crate::crash::fatal;
        use crate::delivery::Delivery;
        use crate::host::Boot;
        use crate::host::ChannelsOf;
        use crate::host::Envelope;
        use crate::host::Host;
        use crate::host::Mailbox;
        use crate::host::ReplyReceiver;
        use crate::host::recv_within;
        use crate::spawner::Refused;

        /// Something asked for, until it is answered or given up.
        type Working = Pin<Box<dyn Future<Output = Heard> maybe_send>>;

        /// A request on its way into the log's mailbox: what then answers it,
        /// or how it went when the mailbox did not take it.
        type Placing = Pin<Box<dyn Future<Output = Result<Working, Heard>> maybe_send>>;

        /// Ask the log for `msg`, and tell `hear` its answer.
        fn ask<S, M>(
            silo: &'static S,
            msg: M,
            hear: impl FnOnce(Option<M::Reply>) -> Heard maybe_send + 'static,
        ) -> Placing
        where
            S: route_trait<LogApi>,
            LogApi: Receives<M> + GrainInterface<Key = (), Placement: Sends<S, LogApi, M> + Awaits<S, LogApi, M>>,
            M: Message<Reply: Send> maybe_send,
        {
            Box::pin(async move {
                match Delivery::<delivered_as>::attempt::<S, LogApi, M>(silo, None, (), msg).await {
                    Ok(answer) => {
                        let working: Working =
                            Box::pin(async move { hear(answer.reply().await.ok()) });
                        Ok(working)
                    }
                    Err(_never_taken) => Err(hear(None)),
                }
            })
        }

        /// What the runner has under way.
        pub(super) struct Work<S: Silo> {
            silo: &'static S,
            routed: Vec<Routed<S>>,
            /// The requests the log did not get yet, oldest first. Only the
            /// first is on its way into the log's mailbox, so the log hears
            /// them in the order the grain asked for them, and none enters its
            /// mailbox after the grain was told that it had no answer.
            unsent: VecDeque<Placing>,
            /// What waits for an answer.
            working: FuturesUnordered<Working>,
        }

        impl<S> Work<S>
        where
            S: route_trait<LogApi>,
        {
            pub(super) fn new(silo: &'static S, routed: Vec<Routed<S>>) -> Self {
                Self {
                    silo,
                    routed,
                    unsent: VecDeque::new(),
                    working: FuturesUnordered::new(),
                }
            }

            fn attempt(&self, ticket: Ticket, attempt: Attempt<Vec<u8>>) -> Working {
                let silo = self.silo;
                let sent = attempt.entries.iter().map(|entry| (entry.position, entry.message));
                let sent: Vec<_> = sent.collect();
                let mut routed = self.routed.iter();
                let Some(routed) = routed.find(|it| it.interface == ticket.line.interface) else {
                    // The interface is not routed through the channel any more.
                    let first = sent.first().map_or(0, |&(position, _)| position);
                    let progress = held(first, Unrunnable::Undecodable);
                    return Box::pin(ready(Heard::Attempted(ticket, sent, Some(progress))));
                };
                let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
                let timeout = attempt.limit.saturating_add(silo.config().response_timeout);
                if !(routed.carry)(silo, ticket.line.key.clone(), attempt, answer) {
                    return Box::pin(ready(Heard::Attempted(ticket, sent, None)));
                }
                Box::pin(async move {
                    let answer = recv_within::<S, _>(silo, &mut answered, timeout).await;
                    let progress = answer.and_then(Result::ok);
                    let progress = progress.and_then(|it| downcast::<Progress>(it).ok());
                    Heard::Attempted(ticket, sent, progress)
                })
            }

            pub(super) fn take(&mut self, order: Order) {
                let silo = self.silo;
                let placing = match order {
                    Order::Identify(number) => {
                        ask(silo, Identify, move |it| Heard::Identified(number, it))
                    }
                    Order::List(number, lines) => {
                        ask(silo, lines, move |it| Heard::Listed(number, it))
                    }
                    Order::Append(number, messages) => {
                        ask(silo, Append { messages }, move |it| {
                            let first = |first: Option<u64>| first.map_or(Stored::Nothing, Stored::From);
                            Heard::Appended(number, it.map_or(Stored::Unknown, first))
                        })
                    }
                    Order::Read(ticket, read) => ask(silo, read, move |it| Heard::Read(ticket, it)),
                    Order::Forget(ticket, positions) => {
                        let line = ticket.line.clone();
                        let forget = ForgetEntries { line, positions };
                        ask(silo, forget, move |it| Heard::Forgotten(ticket, it.is_some()))
                    }
                    Order::Find(deletion) => {
                        let read = deletion.read();
                        ask(silo, read, move |it| Heard::Found(deletion, it))
                    }
                    Order::Attempt(ticket, attempt) => {
                        let working = self.attempt(ticket, attempt);
                        return self.working.push(working);
                    }
                };
                self.unsent.push_back(placing);
            }

            /// Go on with everything, and add what came of it to `heard`.
            pub(super) fn poll(&mut self, cx: &mut Context<'_>, heard: &mut Vec<Heard>) {
                while let Some(placing) = self.unsent.front_mut() {
                    match placing.as_mut().poll(cx) {
                        Poll::Ready(Ok(working)) => self.working.push(working),
                        Poll::Ready(Err(unasked)) => heard.push(unasked),
                        Poll::Pending => break,
                    }
                    self.unsent.pop_front();
                }
                while let Poll::Ready(Some(answer)) = self.working.poll_next_unpin(cx) {
                    heard.push(answer);
                }
            }
        }

        /// Do what the grain behind `channel` decides, until it is gone.
        /// `poked` tells when to ask it before anything else happened.
        pub(super) async fn run<S>(
            silo: &'static S,
            channel: Mailbox<ChannelApi<S>, S>,
            mut poked: ReplyReceiver<S>,
            routed: Vec<Routed<S>>,
        ) where
            S: route_trait<LogApi>,
            runner_bounds
        {
            let mut work = Work::new(silo, routed);
            let mut heard = Vec::new();
            loop {
                let (answer, mut todo) = ChannelsOf::<S>::channel(Capacity::ONE);
                let turn = Turn { heard: mem::take(&mut heard), answer };
                let mailbox = channel.clone();
                let told = Delivery::<delivered_as>::offer_for(silo, mailbox, None, turn, |turn| {
                    Envelope::internal((), turn.into())
                });
                if told.await.is_err() {
                    return;
                }
                let Some(Ok(todo)) = ChannelsOf::<S>::recv(&mut todo).await else {
                    return;
                };
                let Ok(Todo { orders, wake_at }) = downcast::<Todo>(todo) else {
                    return;
                };
                for order in orders {
                    work.take(order);
                }
                let mut due = pin!(sleep_until(silo, wake_at));
                let gone = poll_fn(|cx| {
                    work.poll(cx, &mut heard);
                    let poked = ChannelsOf::<S>::poll_recv(&mut poked, cx);
                    let due = due.as_mut().poll(cx).is_ready();
                    match poked {
                        Poll::Ready(poke) => Poll::Ready(poke.is_none()),
                        Poll::Pending if due || !heard.is_empty() => Poll::Ready(false),
                        Poll::Pending => Poll::Pending,
                    }
                });
                if gone.await {
                    return;
                }
            }
        }

        /// Host the persistent channel of the silo, as `config` says.
        ///
        /// One-way messages for grains of an interface that the silo routes
        /// through the host returned, `through outbox: OrderApi => orders` in
        /// [`routes!`](crate::routes), are stored in the silo's
        /// [`LogApi`] grain before their sender hears `Ok`,
        /// and then run once in effect, in order for each grain: a turn that
        /// was not saved, for a refused save or a crash, runs again. After a
        /// restart the silo goes on with what its log still holds. Calls, and
        /// outcomes of calls that go on with a message, never go through it.
        ///
        /// The grains of such an interface keep what they settled, as
        /// [`Virtual::settled`](teatro::Virtual::settled) says, and a silo
        /// that hosts one that does not is [not started](crate::NotStarted).
        /// The silo needs a network, whose codec encodes the messages: one that
        /// is alone joins a cluster of one.
        ///
        /// What a turn did outside its grain before its save failed or its
        /// silo crashed is repeated, such as the messages it sent and the
        /// requests to other services. A receiver does not recognise the
        /// repeat, even behind a channel of its own, so one that must not
        /// count it twice needs an id in the message. With
        /// [`Defer`](teatro::Persistence::Defer) a crash repeats the whole
        /// attempt. Restoring the database of the grains from a backup loses
        /// what they settled since.
        ///
        /// A message with a time to live needs
        /// [`Binding::since_epoch`](crate::Binding::since_epoch), and is
        /// refused without it. Its time goes on in the log, also while the
        /// silo is down, and once it is over the message does not run. That
        /// holds only while the wall clock does not go back, from one start of
        /// the silo to the next either.
        ///
        /// Only this silo hands out what its log holds: if it never starts
        /// again, those messages wait for good. A message that its grain can
        /// never run is [held](crate::Loss::Held), and one that always panics
        /// takes down each silo that runs it, until a version that can run it
        /// is deployed or it is
        /// [deleted](crate::Client::delete_entry).
        ///
        /// These do not go through the channel: messages that are `#[silo_only]`,
        /// interfaces placed [`SiloOnly`](teatro::SiloOnly), topic items,
        /// firings of reminders, and what [`Client::deliver`](crate::Client::deliver),
        /// [`Client::deliver_post`](crate::Client::deliver_post) and
        /// [`Client::deliver_mail`](crate::Client::deliver_mail) are given.
        pub fn channel<S>(boot: &mut Boot<S>, config: ReplayConfig) -> Host<ChannelApi<S>, S>
        where
            S: route_trait<LogApi>,
            S::Binding: spawn_name,
            runner_bounds
        {
            let (mailbox, inbox) = ChannelsOf::<S>::channel(config.mailbox);
            let channel = mailbox.clone();
            boot.on_settled({
                let channel = mailbox.clone();
                move |silo, until| settle(silo, channel.clone(), until)
            });
            boot.on_drained({
                let channel = mailbox.clone();
                move |silo, _| kept(silo, channel.clone())
            });
            boot.channel(move |silo, routed| {
                let network = silo.network().ok_or(Refused)?;
                let mut config = config;
                let added = Attempt::<Vec<u8>>::added(config.entries.get());
                config.bytes = config.bytes.min(network.frame_limit.saturating_sub(added));
                // Drains ask the channel in turns of its own.
                let (_, asks) = ChannelsOf::<S>::channel(Capacity::ONE);
                let backlog = Backlog::new(inbox, asks, config.mailbox);
                let (poke, poked) = ChannelsOf::<S>::channel(Capacity::ONE);
                let grain = Channel::new(config, network.seed, &routed, poke);
                let grain: task_name = pinned_task::<Channel<S>, S>(silo, grain, backlog);
                let runner = run::<S>(silo, channel, poked, routed);
                let runner: task_name = Box::pin(fatal("the runner of a persistent channel", runner));
                for started in [grain, runner] {
                    silo.binding().method(started).map_err(|_task| Refused)?;
                }
                Ok(())
            });
            Host::pinned(HashMap::new(), Some(mailbox))
        }
    }
}

#[cfg(test)]
mod tests {
    extern crate std;

    use alloc::boxed::Box;
    use alloc::vec::Vec;
    use core::future::Future;
    use core::pin::Pin;
    use core::pin::pin;
    use core::task::Context;
    use core::task::Poll;
    use core::time::Duration;

    use futures_util::task::noop_waker;
    use hashbrown::HashMap;
    use teatro::GrainInterface;
    use teatro::system::Append;
    use teatro::system::Identify;
    use teatro::system::LogApi;

    use super::local::Work;
    use crate::binding::Binding;
    use crate::binding::Capacity;
    use crate::binding::Channels as _;
    use crate::binding::Silo;
    use crate::channel::kept;
    use crate::channel::machine::Order;
    use crate::channel::machine::Stored;
    use crate::channel::messages::ChannelApi;
    use crate::channel::messages::Heard;
    use crate::channel::messages::Turn;
    use crate::cluster::Standalone;
    use crate::config::SiloConfig;
    use crate::host::Drained;
    use crate::host::Envelope;
    use crate::host::Host;
    use crate::still::Wires;

    /// A sleep that is over when it is polled a second time.
    struct Nap(bool);

    impl Future for Nap {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
            if core::mem::replace(&mut self.0, true) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }
    }

    struct Napping;

    impl Binding for Napping {
        type Channels = Wires;
        type Sleep = Nap;

        fn now(&self) -> Duration {
            Duration::ZERO
        }

        fn sleep(&self, _: Duration) -> Nap {
            Nap(false)
        }
    }

    struct Probe {
        config: SiloConfig,
        log: Host<LogApi, Self>,
        outbox: Host<ChannelApi<Self>, Self>,
    }

    impl Silo for Probe {
        type Binding = Napping;
        type Cluster = Standalone;

        fn binding(&self) -> &Napping {
            &Napping
        }

        fn config(&self) -> &SiloConfig {
            &self.config
        }
    }

    crate::routes!(Probe {
        LogApi => log,
        ChannelApi<Probe> => outbox,
    });

    type Request = <LogApi as GrainInterface>::Request;
    type ChannelRequest = <ChannelApi<Probe> as GrainInterface>::Request;

    fn probe(log: Host<LogApi, Probe>) -> &'static Probe {
        Box::leak(Box::new(Probe {
            config: SiloConfig::default(),
            log,
            outbox: Host::nothing(),
        }))
    }

    /// The grain learns that the log did not answer an `Append` and then asks
    /// for the newest position. Were the `Append` to enter the log's mailbox
    /// after that, messages whose senders were told `Refused` would be stored.
    #[test]
    fn an_append_told_unanswered_never_reaches_the_log_afterwards() {
        let (mailbox, mut inbox) = Wires::channel(Capacity::ONE);
        let full = Envelope::internal((), Request::from(Identify));
        assert!(Wires::try_send(&mailbox, full).is_ok());
        let silo = probe(Host::pinned(HashMap::new(), Some(mailbox)));
        let mut work = Work::new(silo, Vec::new());
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut heard = Vec::new();

        work.take(Order::Append(1, Vec::new()));
        work.poll(&mut cx, &mut heard);
        assert!(heard.is_empty(), "it waits for room: {heard:?}");
        work.poll(&mut cx, &mut heard);
        assert!(
            matches!(heard[..], [Heard::Appended(1, Stored::Unknown)]),
            "{heard:?}"
        );

        work.take(Order::Identify(2));
        work.poll(&mut cx, &mut heard);
        assert!(Wires::try_recv(&mut inbox).is_some());
        work.poll(&mut cx, &mut heard);
        let next = Wires::try_recv(&mut inbox).map(|envelope| envelope.request);
        assert!(matches!(next, Some(Request::Identify(_))));
        work.poll(&mut cx, &mut heard);
        assert!(Wires::try_recv(&mut inbox).is_none());
    }

    /// An `Append` that waits for room holds up the request made after it.
    #[test]
    fn the_log_hears_requests_in_the_order_they_were_made_in() {
        let (mailbox, mut inbox) = Wires::channel(Capacity::ONE);
        let silo = probe(Host::pinned(HashMap::new(), Some(mailbox)));
        let mut work = Work::new(silo, Vec::new());
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut heard = Vec::new();
        let append = Append {
            messages: Vec::new(),
        };
        work.take(Order::Append(1, append.messages));
        work.take(Order::Identify(2));
        work.poll(&mut cx, &mut heard);
        let first = Wires::try_recv(&mut inbox).map(|envelope| envelope.request);
        assert!(matches!(first, Some(Request::Append(_))));
        work.poll(&mut cx, &mut heard);
        let second = Wires::try_recv(&mut inbox).map(|envelope| envelope.request);
        assert!(matches!(second, Some(Request::Identify(_))));
    }

    /// Neither a channel without room for the question nor one that took it
    /// ever answers here.
    #[test]
    fn a_drain_is_cut_short_by_a_channel_that_does_not_answer() {
        let silo = probe(Host::nothing());
        let unknown = Drained {
            cut_short: true,
            ..Drained::default()
        };
        for room in [false, true] {
            let (mailbox, _inbox) = Wires::channel(Capacity::ONE);
            if !room {
                let turn = Turn {
                    heard: Vec::new(),
                    answer: Wires::channel(Capacity::ONE).0,
                };
                let full = Envelope::internal((), ChannelRequest::from(turn));
                assert!(Wires::try_send(&mailbox, full).is_ok());
            }
            let waker = noop_waker();
            let mut cx = Context::from_waker(&waker);
            let mut drained = pin!(kept(silo, mailbox));
            let drained = (0..9).find_map(|_| match drained.as_mut().poll(&mut cx) {
                Poll::Ready(drained) => Some(drained),
                Poll::Pending => None,
            });
            assert_eq!(drained, Some(unknown), "with room: {room}");
        }
    }
}
