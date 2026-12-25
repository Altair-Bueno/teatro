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
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::Pinned;
use teatro::runtime::Fingerprint;
use teatro::system::Line;
use teatro::system::Loss;
use teatro::system::Undeliverable;

use super::machine::Machine;
use super::machine::Order;
use super::machine::Step;
use super::messages::ChannelApi;
use super::messages::Delete;
use super::messages::Heard;
use super::messages::Keep;
use super::messages::Kept;
use super::messages::Todo;
use super::messages::Turn;
use super::messages::Watch;
use super::tasks::Routed;
use crate::activation::PinnedLoop;
use crate::activation::Requests;
use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::config::ReplayConfig;
use crate::context::Cx;
use crate::delivery::Need;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::SendSilo;
use crate::flavor::Shared;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::ReceiptSender;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::seed::Seed;

/// The grain behind [`ChannelApi`].
#[derive(Dispatch)]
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

    fn kept(&self) -> Kept {
        Kept {
            entries: self.machine.kept(),
            all: self.machine.is_open(),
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
    fn advance(&mut self, silo: &SiloHandle<S>) {
        self.forget_watches();
        let now = silo.binding().now();
        while let Some(step) = self.machine.next(now) {
            match step {
                Step::Do(order) => self.orders.push(order),
                Step::Answer(sender, stored) => {
                    answer::<S>(&sender, stored);
                }
                Step::Deleted(asker, deleted) => {
                    answer::<S>(&asker, deleted);
                }
                Step::Replaced(log) => {
                    replaced(log);
                }
                Step::Lost {
                    line,
                    position,
                    message,
                    loss,
                } => {
                    self.report(silo, &line, position, message, loss);
                }
                Step::Settled(id) => {
                    if let Some((_, told)) = self.watches.iter().find(|(it, _)| *it == id) {
                        answer::<S>(told, self.kept());
                    }
                }
                Step::Over(id) => {
                    self.watches.retain(|(it, _)| *it != id);
                }
            }
        }
    }

    /// [`advance`](Self::advance), and have the runner come if it is to do
    /// anything before it would by itself.
    fn advance_and_poke(&mut self, silo: &SiloHandle<S>) {
        self.advance(silo);
        if !self.orders.is_empty() || self.machine.wake_at() != self.wake_at {
            answer::<S>(&self.poke, ());
        }
    }

    /// The name and version of `interface`, if it is routed through the
    /// channel.
    fn named(&self, interface: Fingerprint) -> Option<(&'static str, u16)> {
        let mut routed = self.names.iter();
        let found = routed.find(|(fingerprint, ..)| *fingerprint == interface);
        found.map(|&(_, name, version)| (name, version))
    }

    fn report(
        &self,
        silo: &SiloHandle<S>,
        line: &Line,
        position: u64,
        message: Fingerprint,
        loss: Loss,
    ) {
        let named = self.named(line.interface);
        let version = named.map_or(0, |(_, version)| version);
        let key: &dyn fmt::Debug = &line.key;
        let grain = named.map(|(name, _)| (name, key));
        let to = (line.interface, version, message);
        let given_up = Undeliverable {
            position: Some(position),
            ..crate::delivery::given_up::<S>(silo, to, loss)
        };
        crate::cluster::undelivered(silo, Need::Needed, &given_up, grain);
    }

    /// Tell the operator that nobody knows how an attempt of `entries` fared,
    /// which the channel therefore makes again.
    fn unanswered(&self, line: &Line, entries: &[(u64, Fingerprint)]) {
        #[cfg(feature = "tracing")]
        {
            tracing::warn!(
                target: crate::trace::GRAIN,
                interface = self.named(line.interface).map(|(name, _)| name),
                key = ?line.key,
                position = entries.first().map(|(position, _)| position),
                "an attempt of a persistent channel had no answer, and is made again"
            );
        }
        #[cfg(not(feature = "tracing"))]
        let _ = (self, line, entries);
    }

    fn hear(&mut self, silo: &SiloHandle<S>, heard: Heard) {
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

/// How the channel takes `M`, within its turn. Every message of
/// [`ChannelApi`] is one of these.
trait Takes<M, S: Silo> {
    fn take(&mut self, msg: M, silo: &SiloHandle<S>);
}

impl<S: Silo> Takes<Keep<S>, S> for Channel<S> {
    fn take(&mut self, keep: Keep<S>, silo: &SiloHandle<S>) {
        if self.named(keep.message.line.interface).is_some() {
            self.machine.send(keep.message, keep.until, keep.answer);
        } else {
            // No host of the interface said how an attempt would reach its
            // grains, so nothing would ever run what is stored.
            answer::<S>(&keep.answer, Err::<(), _>(Loss::Refused));
        }
        self.advance_and_poke(silo);
    }
}

impl<S: Silo> Takes<Delete<S>, S> for Channel<S> {
    fn take(&mut self, delete: Delete<S>, silo: &SiloHandle<S>) {
        let Delete {
            line,
            position,
            until,
            answer,
        } = delete;
        self.machine.delete(line, position, until, answer);
        self.advance_and_poke(silo);
    }
}

impl<S: Silo> Takes<Watch<S>, S> for Channel<S> {
    fn take(&mut self, Watch { told }: Watch<S>, silo: &SiloHandle<S>) {
        answer::<S>(&told, self.kept());
        let id = self.next;
        self.next += 1;
        self.watches.push((id, told));
        self.machine.watch(id);
        self.advance_and_poke(silo);
    }
}

impl<S: Silo> Takes<Turn<S>, S> for Channel<S> {
    fn take(&mut self, turn: Turn<S>, silo: &SiloHandle<S>) {
        for heard in turn.heard {
            self.hear(silo, heard);
        }
        self.advance(silo);
        self.wake_at = self.machine.wake_at();
        let todo = Todo {
            orders: mem::take(&mut self.orders),
            wake_at: self.wake_at,
        };
        answer::<S>(&turn.answer, todo);
    }
}

impl<S: Silo, M: Message<Reply = ()>> Handle<M, Cx<S, ChannelApi<S>>> for Channel<S>
where
    Self: Takes<M, S>,
{
    fn handle(
        &mut self,
        msg: M,
        cx: &mut Cx<S, ChannelApi<S>>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        self.take(msg, cx.held());
        ready(Ok(()))
    }
}

impl<S> Makes<PinnedLoop<Channel<S>, S>> for Shared
where
    Channel<S>: Send + Sync,
    S: SendSilo,
    ReplySender<S>: Send,
    ReceiptSender<S>: Send,
    ReplyReceiver<S>: Send,
    Requests<Channel<S>, S>: Send,
    <ChannelApi<S> as GrainInterface>::Request: Send,
{
    fn task(job: PinnedLoop<Channel<S>, S>) -> SendTask {
        Box::pin(Job::<Local>::run(job))
    }
}
