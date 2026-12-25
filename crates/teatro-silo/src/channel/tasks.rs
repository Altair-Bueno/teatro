//! The runner of a persistent channel, which asks the log and the grains what
//! the channel's grain decided, and how a silo hosts both, for a flavour `F`.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::future::Future;
use core::future::pending;
use core::future::poll_fn;
use core::future::ready;
use core::mem;
use core::pin::Pin;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;
use hashbrown::HashMap;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Receives;
use teatro::runtime::Fingerprint;
use teatro::system::Append;
use teatro::system::Attempt;
use teatro::system::ForgetEntries;
use teatro::system::Identify;
use teatro::system::LogApi;
use teatro::system::Progress;
use teatro::system::Unrunnable;

use crate::activation::pinned_task;
use crate::attempt::held;
use crate::backlog::Backlog;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::binding::SpawnLocal;
use crate::channel::grain::Channel;
use crate::channel::kept;
use crate::channel::machine::Order;
use crate::channel::machine::Stored;
use crate::channel::machine::Ticket;
use crate::channel::messages::ChannelApi;
use crate::channel::messages::Heard;
use crate::channel::messages::Todo;
use crate::channel::messages::Turn;
use crate::channel::settle;
use crate::cluster::Awaits;
use crate::cluster::Sends;
use crate::config::ReplayConfig;
use crate::context::Called;
use crate::context::downcast;
use crate::crash::fatal;
use crate::delivery::Delivery;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::flavor::SharedSilo;
use crate::flavor::Spawns;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Host;
use crate::host::Inbox;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::NotStarted;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::recv_within;
use crate::seed::Seed;
use crate::spawner::Refused;

/// Hands an attempt to the grain with the encoded key given, from a task of
/// its own, which answers with a [`Progress`](teatro::system::Progress) or
/// drops its end; `false` when the spawner had no room for the task.
pub(crate) type Carry<S> = fn(&SiloHandle<S>, Vec<u8>, Attempt<Vec<u8>>, ReplySender<S>) -> bool;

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
pub(crate) type Routing<S> = fn(&SiloHandle<S>) -> Result<Option<Routed<S>>, NotStarted>;

/// Wait until `at`, or for ever.
async fn sleep_until<S: Silo>(silo: &SiloHandle<S>, at: Option<Duration>) {
    match at {
        Some(at) => silo.binding().sleep_until(at).await,
        None => pending().await,
    }
}

/// Something asked for, until it is answered or given up.
type Working<F> = <F as Flavor>::Boxed<Heard>;

/// A request on its way into the log's mailbox: what then answers it, or how
/// it went when the mailbox did not take it.
type Placing<F> = <F as Flavor>::Boxed<Result<Working<F>, Heard>>;

/// A flavour that asks the log of silo `S`.
trait Asks<S: Route<LogApi>>: Flavor {
    /// Ask the log for `msg`, and tell `hear` its answer.
    fn ask<M>(
        silo: &SiloHandle<S>,
        msg: M,
        hear: impl FnOnce(Option<M::Reply>) -> Heard + Send + 'static,
    ) -> Placing<Self>
    where
        LogApi: Receives<M>
            + GrainInterface<Key = (), Placement: Sends<S, LogApi, M> + Awaits<S, LogApi, M>>,
        M: Message<Reply: Send> + Send;
}

impl<S: Route<LogApi>> Asks<S> for Local {
    fn ask<M>(
        silo: &SiloHandle<S>,
        msg: M,
        hear: impl FnOnce(Option<M::Reply>) -> Heard + Send + 'static,
    ) -> Placing<Self>
    where
        LogApi: Receives<M>
            + GrainInterface<Key = (), Placement: Sends<S, LogApi, M> + Awaits<S, LogApi, M>>,
        M: Message<Reply: Send> + Send,
    {
        let kept = silo.waiting();
        Box::pin(async move {
            let Some(silo) = kept.hold() else {
                return Err(hear(None));
            };
            let asked = asked::<Self, S, M, _>(&silo, msg, hear).await;
            asked.map(|(answer, hear)| -> Working<Self> { Box::pin(answering(kept, answer, hear)) })
        })
    }
}

impl<S: SharedRoute<LogApi>> Asks<S> for Shared {
    fn ask<M>(
        silo: &SiloHandle<S>,
        msg: M,
        hear: impl FnOnce(Option<M::Reply>) -> Heard + Send + 'static,
    ) -> Placing<Self>
    where
        LogApi: Receives<M>
            + GrainInterface<Key = (), Placement: Sends<S, LogApi, M> + Awaits<S, LogApi, M>>,
        M: Message<Reply: Send> + Send,
    {
        let kept = silo.waiting();
        Box::pin(async move {
            let Some(silo) = kept.hold() else {
                return Err(hear(None));
            };
            let asked = asked::<Self, S, M, _>(&silo, msg, hear).await;
            asked.map(|(answer, hear)| -> Working<Self> { Box::pin(answering(kept, answer, hear)) })
        })
    }
}

/// Hand `msg` to the log: what answers it, with `hear` to tell, or what `hear`
/// makes of no answer for a request the log never took.
async fn asked<F, S, M, H>(
    silo: &SiloHandle<S>,
    msg: M,
    hear: H,
) -> Result<(Called<S, M::Reply>, H), Heard>
where
    F: Reaches<LogApi, S, Mail<LogApi, S>> + Crosses<S>,
    S: Route<LogApi>,
    LogApi: Receives<M>
        + GrainInterface<Key = (), Placement: Sends<S, LogApi, M> + Awaits<S, LogApi, M>>,
    M: Message<Reply: Send>,
    H: FnOnce(Option<M::Reply>) -> Heard,
{
    match Delivery::<F>::attempt::<S, LogApi, M>(silo, None, (), msg).await {
        Ok(answer) => Ok((answer, hear)),
        Err(_never_taken) => Err(hear(None)),
    }
}

/// Tell `hear` the answer of the log.
async fn answering<S: Silo, R: Send + 'static>(
    silo: Waiting<S>,
    answer: Called<S, R>,
    hear: impl FnOnce(Option<R>) -> Heard,
) -> Heard {
    let Some(silo) = silo.hold() else {
        return hear(None);
    };
    hear(answer.reply(&silo).await.ok())
}

/// What an attempt that was not handed to a grain came to.
struct Known(Heard);

impl<F> Job<F> for Known {
    type Output = Heard;

    fn run(self) -> impl Future<Output = Heard> + 'static {
        ready(self.0)
    }
}

/// What the grain made of an attempt, once it says, or once `timeout` passed.
struct Awaited<S: Silo> {
    ticket: Ticket,
    sent: Vec<(u64, Fingerprint)>,
    answered: ReplyReceiver<S>,
    timeout: Duration,
    silo: Waiting<S>,
}

impl<F, S: Silo> Job<F> for Awaited<S> {
    type Output = Heard;

    fn run(self) -> impl Future<Output = Heard> + 'static {
        let Self {
            ticket,
            sent,
            mut answered,
            timeout,
            silo,
        } = self;
        async move {
            let Some(silo) = silo.hold() else {
                return Heard::Attempted(ticket, sent, None);
            };
            let answer = recv_within::<S, _>(&silo, &mut answered, timeout).await;
            let progress = answer.and_then(Result::ok);
            let progress = progress.and_then(|it| downcast::<Progress>(it).ok());
            Heard::Attempted(ticket, sent, progress)
        }
    }
}

impl Makes<Known, Heard> for Shared {
    fn task(job: Known) -> Working<Self> {
        Box::pin(Job::<Self>::run(job))
    }
}

impl<S: SharedSilo> Makes<Awaited<S>, Heard> for Shared {
    fn task(job: Awaited<S>) -> Working<Self> {
        Box::pin(Job::<Self>::run(job))
    }
}

/// What the runner has under way.
struct Work<F: Flavor, S: Silo> {
    routed: Vec<Routed<S>>,
    /// The requests the log did not get yet, oldest first. Only the first is
    /// on its way into the log's mailbox, so the log hears them in the order
    /// the grain asked for them, and none enters its mailbox after the grain
    /// was told that it had no answer.
    unsent: VecDeque<Placing<F>>,
    /// What waits for an answer.
    working: FuturesUnordered<Working<F>>,
    silo: SiloHandle<S>,
}

impl<F, S> Work<F, S>
where
    S: Route<LogApi>,
    F: Asks<S> + Makes<Known, Heard> + Makes<Awaited<S>, Heard>,
{
    fn new(silo: SiloHandle<S>, routed: Vec<Routed<S>>) -> Self {
        Self {
            routed,
            unsent: VecDeque::new(),
            working: FuturesUnordered::new(),
            silo,
        }
    }

    fn attempt(&self, ticket: Ticket, attempt: Attempt<Vec<u8>>) -> Working<F> {
        let silo = &self.silo;
        let sent = attempt
            .entries
            .iter()
            .map(|entry| (entry.position, entry.message));
        let sent: Vec<_> = sent.collect();
        let mut routed = self.routed.iter();
        let Some(routed) = routed.find(|it| it.interface == ticket.line.interface) else {
            // The interface is not routed through the channel any more.
            let first = sent.first().map_or(0, |&(position, _)| position);
            let progress = held(first, Unrunnable::Undecodable);
            return F::task(Known(Heard::Attempted(ticket, sent, Some(progress))));
        };
        let (answer, answered) = ChannelsOf::<S>::channel(Capacity::ONE);
        let timeout = attempt.limit.saturating_add(silo.config().response_timeout);
        if !(routed.carry)(silo, ticket.line.key.clone(), attempt, answer) {
            return F::task(Known(Heard::Attempted(ticket, sent, None)));
        }
        F::task(Awaited {
            ticket,
            sent,
            answered,
            timeout,
            silo: silo.waiting(),
        })
    }

    fn take(&mut self, order: Order) {
        let silo = &self.silo;
        let placing = match order {
            Order::Identify(number) => {
                F::ask(silo, Identify, move |it| Heard::Identified(number, it))
            }
            Order::List(number, lines) => F::ask(silo, lines, move |it| Heard::Listed(number, it)),
            Order::Append(number, messages) => F::ask(silo, Append { messages }, move |it| {
                let first = |first: Option<u64>| first.map_or(Stored::Nothing, Stored::From);
                Heard::Appended(number, it.map_or(Stored::Unknown, first))
            }),
            Order::Read(ticket, read) => F::ask(silo, read, move |it| Heard::Read(ticket, it)),
            Order::Forget(ticket, positions) => {
                let line = ticket.line.clone();
                let forget = ForgetEntries { line, positions };
                F::ask(silo, forget, move |it| {
                    Heard::Forgotten(ticket, it.is_some())
                })
            }
            Order::Find(deletion) => {
                let read = deletion.read();
                F::ask(silo, read, move |it| Heard::Found(deletion, it))
            }
            Order::Attempt(ticket, attempt) => {
                let working = self.attempt(ticket, attempt);
                return self.working.push(working);
            }
        };
        self.unsent.push_back(placing);
    }

    /// Go on with everything, and add what came of it to `heard`.
    fn poll(&mut self, cx: &mut Context<'_>, heard: &mut Vec<Heard>) {
        while let Some(placing) = self.unsent.front_mut() {
            match Pin::new(placing).poll(cx) {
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

/// Does what the grain behind `channel` decides, until it is gone. `poked`
/// tells when to ask it before anything else happened.
struct Runner<S: Silo> {
    channel: Mailbox<ChannelApi<S>, S>,
    poked: ReplyReceiver<S>,
    routed: Vec<Routed<S>>,
    silo: Waiting<S>,
}

impl<F, S> Job<F> for Runner<S>
where
    S: Route<LogApi>,
    F: Asks<S>
        + Makes<Known, Heard>
        + Makes<Awaited<S>, Heard>
        + Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            channel,
            mut poked,
            routed,
            silo,
        } = self;
        fatal("the runner of a persistent channel", async move {
            let Some(silo) = silo.hold() else { return };
            let mut work = Work::<F, S>::new(silo.clone(), routed);
            let silo = &silo;
            let mut heard = Vec::new();
            loop {
                let (answer, mut todo) = ChannelsOf::<S>::channel(Capacity::ONE);
                let turn = Turn {
                    heard: mem::take(&mut heard),
                    answer,
                };
                let mailbox = channel.clone();
                let told = Delivery::<F>::offer_for(silo, mailbox, None, turn, |turn| {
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
        })
    }
}

impl<S> Makes<Runner<S>> for Shared
where
    S: SharedRoute<LogApi>,
    Envelope<ChannelApi<S>, S>: Send,
    Mailbox<ChannelApi<S>, S>: Send + Sync,
    Inbox<ChannelApi<S>, S>: Send,
    ReplySender<S>: Sync,
    Host<ChannelApi<S>, S>: Sync,
{
    fn task(job: Runner<S>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

/// Host the channel whose runner is a task of flavour `F`, and whose grain
/// `pinned` makes a task of.
fn hosted<F, S>(
    boot: &mut Boot<S>,
    config: ReplayConfig,
    pinned: impl FnOnce(
        &SiloHandle<S>,
        &'static str,
        Channel<S>,
        Backlog<ChannelApi<S>, S, <ChannelApi<S> as GrainInterface>::Request>,
    ) -> F::Boxed<()>
    + 'static,
) -> Host<ChannelApi<S>, S>
where
    F: Spawns<S::Binding> + Makes<Runner<S>>,
    S: Route<LogApi>,
{
    let (mailbox, inbox) = ChannelsOf::<S>::channel(config.mailbox);
    let channel = mailbox.clone();
    boot.on_settled({
        let channel = mailbox.clone();
        move |silo, until| {
            let (silo, channel) = (silo.clone(), channel.clone());
            async move { settle(&silo, channel, until).await }
        }
    });
    boot.on_drained({
        let channel = mailbox.clone();
        move |silo, _| {
            let (silo, channel) = (silo.clone(), channel.clone());
            async move { kept(&silo, channel).await }
        }
    });
    // Drains ask the channel in turns of its own.
    let asks = boot.last_asks();
    boot.channel(move |silo, routed| {
        let mut config = config;
        let added = Attempt::<Vec<u8>>::added(config.entries.get());
        config.bytes = config
            .bytes
            .min(silo.config().frame_limit.saturating_sub(added));
        let backlog = Backlog::new(inbox, asks, config.mailbox);
        let (poke, poked) = ChannelsOf::<S>::channel(Capacity::ONE);
        // The seed only spreads the retries of silos that share a store or a
        // peer. A silo that is alone shares them with nobody.
        let seed = silo
            .network()
            .map_or(Seed::from_bytes([0; 16]), |network| network.seed);
        let grain = Channel::new(config, seed, &routed, poke);
        let grain = pinned(silo, ChannelApi::<S>::NAME, grain, backlog);
        let runner = F::task(Runner {
            channel,
            poked,
            routed,
            silo: silo.waiting(),
        });
        for started in [grain, runner] {
            F::spawn(silo.binding(), started).map_err(|_task| Refused)?;
        }
        Ok(())
    });
    Host::pinned(HashMap::new(), Some(mailbox))
}

pub(crate) mod shared {
    use super::*;

    /// Host the persistent channel of the silo, as `config` says. Route the
    /// one-way messages of an interface `through` the host returned. A silo
    /// without a [codec](Silo::codec), or with a second channel, is
    /// [not started](crate::lifecycle::NotStarted). See
    /// [host a channel](crate::channel#host-a-channel).
    pub fn channel<S>(boot: &mut Boot<S>, config: ReplayConfig) -> Host<ChannelApi<S>, S>
    where
        S: SharedRoute<LogApi>,
        S::Binding: Spawn,
        Envelope<ChannelApi<S>, S>: Send,
        Mailbox<ChannelApi<S>, S>: Send + Sync,
        Inbox<ChannelApi<S>, S>: Send,
        ReplySender<S>: Sync,
        Host<ChannelApi<S>, S>: Sync,
    {
        hosted::<Shared, S>(boot, config, pinned_task::<Shared, Channel<S>, S>)
    }
}

pub(crate) mod local {
    use super::*;

    /// [`shared::channel`](crate::shared::channel), for grains that stay on
    /// the current thread. See [host a channel](crate::channel#host-a-channel).
    pub fn channel<S>(boot: &mut Boot<S>, config: ReplayConfig) -> Host<ChannelApi<S>, S>
    where
        S: Route<LogApi>,
        S::Binding: SpawnLocal,
    {
        hosted::<Local, S>(boot, config, pinned_task::<Local, Channel<S>, S>)
    }
}

#[cfg(test)]
mod tests {
    extern crate std;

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

    use super::Work;
    use crate::binding::Binding;
    use crate::binding::Capacity;
    use crate::binding::Channels as _;
    use crate::binding::CountedLocal;
    use crate::binding::Silo;
    use crate::channel::kept;
    use crate::channel::machine::Order;
    use crate::channel::machine::Stored;
    use crate::channel::messages::ChannelApi;
    use crate::channel::messages::Heard;
    use crate::channel::messages::Turn;
    use crate::cluster::Standalone;
    use crate::config::SiloConfig;
    use crate::flavor::Local;
    use crate::handle::SiloHandle;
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
        type Handles = CountedLocal;
        type Sleep = Nap;

        fn now(&self) -> Duration {
            Duration::ZERO
        }

        fn sleep(&self, _: Duration) -> Nap {
            Nap(false)
        }

        /// It runs no tasks.
        fn end(&self) -> impl Future<Output = ()> {
            core::future::ready(())
        }
    }

    struct Probe {
        config: SiloConfig,
        log: Host<LogApi, Self>,
        outbox: Host<ChannelApi<Self>, Self>,
    }

    impl Silo for Probe {
        type Binding = Napping;
        type Flavor = Local;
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

    fn probe(log: Host<LogApi, Probe>) -> SiloHandle<Probe> {
        SiloHandle::share(Probe {
            config: SiloConfig::default(),
            log,
            outbox: Host::nothing(),
        })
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
        let mut work = Work::<Local, _>::new(silo, Vec::new());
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
        let mut work = Work::<Local, _>::new(silo, Vec::new());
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
            let mut drained = pin!(kept(&silo, mailbox));
            let drained = (0..9).find_map(|_| match drained.as_mut().poll(&mut cx) {
                Poll::Ready(drained) => Some(drained),
                Poll::Pending => None,
            });
            assert_eq!(drained, Some(unknown), "with room: {room}");
        }
    }
}
