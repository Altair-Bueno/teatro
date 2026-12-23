//! The grain of a persistent channel: it tells its machine what happened, and
//! passes on what that decides.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::mem;
use core::time::Duration;

use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Pinned;
use teatro::runtime::Fingerprint;
use teatro::system::Line;
use teatro::system::Loss;

use super::machine::Machine;
use super::machine::Step;
use super::messages::ChannelApi;
use super::messages::Delete;
use super::messages::Heard;
use super::messages::Keep;
use super::messages::Order;
use super::messages::Todo;
use super::messages::Turn;
use super::messages::Watch;
use super::tasks::Routed;
use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::config::ReplayConfig;
use crate::context::Cx;
use crate::host::ChannelsOf;
use crate::host::Reply;
use crate::host::ReplySender;
use crate::seed::Seed;

/// The grain behind [`ChannelApi`].
#[derive(LocalDispatch, Dispatch)]
pub struct Channel<S: Silo> {
    machine: Machine<ReplySender<S>, ReplySender<S>>,
    /// The name and version of each interface routed through the channel.
    names: Vec<(Fingerprint, &'static str, u16)>,
    /// What the runner did not fetch yet.
    orders: Vec<Order>,
    /// When the runner comes back by itself, as far as it knows.
    wake_at: Option<Duration>,
    /// Has the runner come before that.
    poke: ReplySender<S>,
    /// The drains that wait, by the number the machine knows each by.
    watches: Vec<(u64, ReplySender<S>)>,
    /// The number of the next one.
    next: u64,
}

impl<S: Silo> fmt::Debug for Channel<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channel")
            .field("kept", &self.machine.kept())
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Grain for Channel<S> {
    type Interface = ChannelApi<S>;
    type Error = Infallible;
}

impl<S: Silo> Pinned for Channel<S> {}

/// Tell `waiting`, unless it stopped waiting.
fn answer<S: Silo>(waiting: &ReplySender<S>, answer: impl Send + 'static) {
    let _stopped_waiting = ChannelsOf::<S>::try_send(waiting, Ok(Reply(Box::new(answer))));
}

impl<S: Silo> Channel<S> {
    /// A channel for the interfaces of `routed`, whose runner hears `poke`.
    pub(super) fn new(
        config: ReplayConfig,
        seed: Seed,
        routed: &[Routed<S>],
        poke: ReplySender<S>,
    ) -> Self {
        let names = routed.iter().map(|it| (it.interface, it.name, it.version));
        Self {
            machine: Machine::new(config, seed),
            names: names.collect(),
            orders: Vec::new(),
            wake_at: None,
            poke,
            watches: Vec::new(),
            next: 0,
        }
    }

    /// Let go of the drains that stopped waiting, which no answer of the log
    /// may ever end.
    fn forget_watches(&mut self) {
        let gone = |(_, told): &mut (u64, ReplySender<S>)| ChannelsOf::<S>::room(told).is_none();
        for (id, _) in self.watches.extract_if(.., gone) {
            self.machine.unwatch(id);
        }
    }

    /// Have everything done that is to be done now.
    fn advance(&mut self, silo: &'static S) {
        self.forget_watches();
        let now = silo.binding().now();
        while let Some(step) = self.machine.next(now) {
            let order = match step {
                Step::Identify(number) => Order::Identify(number),
                Step::List(number, lines) => Order::List(number, lines),
                Step::Append(number, messages) => Order::Append(number, messages),
                Step::Read(ticket, read) => Order::Read(ticket, read),
                Step::Forget(ticket, positions) => Order::Forget(ticket, positions),
                Step::Find(deletion) => Order::Find(deletion),
                Step::Attempt(ticket, attempt) => Order::Attempt(ticket, attempt),
                Step::Answer(sender, stored) => {
                    answer::<S>(&sender, stored);
                    continue;
                }
                Step::Deleted(asker, deleted) => {
                    answer::<S>(&asker, deleted);
                    continue;
                }
                Step::Replaced(log) => {
                    replaced(log);
                    continue;
                }
                Step::Lost {
                    line,
                    message,
                    loss,
                } => {
                    self.report(silo, &line, message, loss);
                    continue;
                }
                Step::Settled(id) => {
                    if let Some((_, told)) = self.watches.iter().find(|(it, _)| *it == id) {
                        answer::<S>(told, self.machine.kept());
                    }
                    continue;
                }
                Step::Over(id) => {
                    self.watches.retain(|(it, _)| *it != id);
                    continue;
                }
            };
            self.orders.push(order);
        }
    }

    /// [`advance`](Self::advance), and have the runner come if it is to do
    /// anything before it would by itself.
    fn advance_and_poke(&mut self, silo: &'static S) {
        self.advance(silo);
        if !self.orders.is_empty() || self.machine.wake_at() != self.wake_at {
            let _poked_already =
                ChannelsOf::<S>::try_send(&self.poke, Ok(Reply(Box::new(())))).is_err();
        }
    }

    fn report(&self, silo: &'static S, line: &Line, message: Fingerprint, loss: Loss) {
        let mut names = self.names.iter();
        let named = names.find(|(interface, ..)| *interface == line.interface);
        let version = named.map_or(0, |(.., version)| *version);
        let key: &dyn fmt::Debug = &line.key;
        let grain = named.map(|(_, name, _)| (*name, key));
        crate::delivery::report(silo, (line.interface, version, message), loss, grain);
    }

    /// Tell the operator that nobody knows how an attempt of `entries` fared,
    /// which the channel therefore makes again.
    fn unanswered(&self, line: &Line, entries: &[(u64, Fingerprint)]) {
        #[cfg(feature = "tracing")]
        {
            let named = self
                .names
                .iter()
                .find(|(interface, ..)| *interface == line.interface);
            tracing::warn!(
                target: crate::trace::GRAIN,
                interface = named.map(|(_, name, _)| *name),
                key = ?line.key,
                position = entries.first().map(|(position, _)| position),
                "an attempt of a persistent channel had no answer, and is made again"
            );
        }
        #[cfg(not(feature = "tracing"))]
        let _ = (self, line, entries);
    }

    fn hear(&mut self, silo: &'static S, heard: Heard) {
        let now = silo.binding().now();
        match heard {
            Heard::Identified(number, identity) => self.machine.identified(number, identity, now),
            Heard::Listed(number, page) => self.machine.listed(number, page, now),
            Heard::Appended(number, first) => self.machine.appended(number, first, now),
            Heard::Read(ticket, entries) => {
                let wall = silo.binding().since_epoch();
                self.machine.read(ticket, entries, wall, now);
            }
            Heard::Forgotten(ticket, done) => self.machine.forgotten(&ticket, done, now),
            Heard::Found(deletion, entries) => {
                self.machine.found(deletion, entries.as_deref(), now);
            }
            Heard::Attempted(ticket, entries, progress) => {
                if progress.is_none() {
                    self.unanswered(&ticket.line, &entries);
                }
                let progress = progress.as_ref();
                self.machine.attempted(&ticket, &entries, progress, now);
            }
        }
    }
}

/// Tell the operator that the channel has another log than before, `log`.
fn replaced(log: teatro::ChannelId) {
    #[cfg(feature = "tracing")]
    tracing::error!(
        target: crate::trace::GRAIN,
        ?log,
        "the persistent channel found another log than before: what that one still kept may be lost"
    );
    #[cfg(not(feature = "tracing"))]
    let _ = log;
}

duplicate::duplicate! {
    [
        handle_trait maybe_send send_bounds;
        [LocalHandle] [] [];
        [Handle] [+ Send] [ReplySender<S>: Send,];
    ]
    impl<S: Silo> handle_trait<Keep<S>, Cx<S, ChannelApi<S>>> for Channel<S>
    where
        send_bounds
    {
        fn handle(
            &mut self,
            Keep { message, until, answer }: Keep<S>,
            cx: &mut Cx<S, ChannelApi<S>>,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            let mut names = self.names.iter();
            if names.any(|(interface, ..)| *interface == message.line.interface) {
                self.machine.send(message, until, answer);
            } else {
                // No host of the interface said how an attempt would reach its
                // grains, so nothing would ever run what is stored.
                self::answer::<S>(&answer, Err::<(), _>(Loss::Refused));
            }
            self.advance_and_poke(cx.silo());
            ready(Ok(()))
        }
    }

    impl<S: Silo> handle_trait<Delete<S>, Cx<S, ChannelApi<S>>> for Channel<S>
    where
        send_bounds
    {
        fn handle(
            &mut self,
            Delete { line, position, until, answer }: Delete<S>,
            cx: &mut Cx<S, ChannelApi<S>>,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            self.machine.delete(line, position, until, answer);
            self.advance_and_poke(cx.silo());
            ready(Ok(()))
        }
    }

    impl<S: Silo> handle_trait<Watch<S>, Cx<S, ChannelApi<S>>> for Channel<S>
    where
        send_bounds
    {
        fn handle(
            &mut self,
            Watch { told }: Watch<S>,
            cx: &mut Cx<S, ChannelApi<S>>,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            answer::<S>(&told, self.machine.kept());
            let id = self.next;
            self.next += 1;
            self.watches.push((id, told));
            self.machine.watch(id);
            self.advance_and_poke(cx.silo());
            ready(Ok(()))
        }
    }

    impl<S: Silo> handle_trait<Turn<S>, Cx<S, ChannelApi<S>>> for Channel<S>
    where
        send_bounds
    {
        fn handle(
            &mut self,
            Turn { heard, answer: runner }: Turn<S>,
            cx: &mut Cx<S, ChannelApi<S>>,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            for heard in heard {
                self.hear(cx.silo(), heard);
            }
            self.advance(cx.silo());
            self.wake_at = self.machine.wake_at();
            let todo = Todo {
                orders: mem::take(&mut self.orders),
                wake_at: self.wake_at,
            };
            answer::<S>(&runner, todo);
            ready(Ok(()))
        }
    }
}
