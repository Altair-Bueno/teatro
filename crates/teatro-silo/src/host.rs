use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::hash::Hash;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::{GrainInterface, NoReply};

use crate::activator::{ActivatorApi, Deliver};
use crate::binding::{Binding, Channels, Silo};
use crate::spawner::Refused;

/// A reply on its way back to its caller, before it is downcast to the
/// reply type of its message.
pub struct Reply(pub(crate) Box<dyn Any + Send>);

impl fmt::Debug for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Reply")
    }
}

pub(crate) type ChannelsOf<S> = <<S as Silo>::Binding as Binding>::Channels;
/// Sending end of the channel carrying a reply back to its caller.
pub type ReplySender<S> = <ChannelsOf<S> as Channels>::Sender<Result<Reply, NoReply>>;

/// Receiving end of the channel carrying a reply back to its caller.
pub type ReplyReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Result<Reply, NoReply>>;

/// Sending end of a grain's mailbox.
pub type Mailbox<I, S> = <ChannelsOf<S> as Channels>::Sender<Envelope<I, S>>;

/// Receiving end of a grain's mailbox.
pub type Inbox<I, S> = <ChannelsOf<S> as Channels>::Receiver<Envelope<I, S>>;

pub(crate) type Continue<S> = Box<dyn FnOnce(&'static S, Result<Reply, NoReply>) + Send>;

enum Outcome<S: Silo> {
    Ignore,
    Await(ReplySender<S>),
    Continue(&'static S, Continue<S>),
}

impl<S: Silo> Outcome<S> {
    fn deliver(self, outcome: Result<Reply, NoReply>) {
        match self {
            Self::Ignore => {}
            Self::Await(sender) => {
                let _gone = ChannelsOf::<S>::try_send(&sender, outcome);
            }
            Self::Continue(silo, next) => next(silo, outcome),
        }
    }
}

/// Where the outcome of a request goes once its turn is saved.
///
/// A sink dropped without an outcome answers [`NoReply`], so a request lost
/// anywhere in the silo, such as in a full or closed mailbox, still answers
/// its caller.
pub(crate) struct Sink<S: Silo>(Option<Outcome<S>>);

impl<S: Silo> Sink<S> {
    /// A one-way message: nobody waits.
    pub(crate) const fn ignore() -> Self {
        Self(Some(Outcome::Ignore))
    }

    /// A caller awaits the reply.
    pub(crate) const fn awaiting(sender: ReplySender<S>) -> Self {
        Self(Some(Outcome::Await(sender)))
    }

    /// The outcome becomes a message to another grain.
    pub(crate) fn then(silo: &'static S, next: Continue<S>) -> Self {
        Self(Some(Outcome::Continue(silo, next)))
    }

    pub(crate) fn complete(mut self, outcome: Result<Reply, NoReply>) {
        if let Some(sink) = self.0.take() {
            sink.deliver(outcome);
        }
    }

    pub(crate) fn fail(self) {
        self.complete(Err(NoReply));
    }
}

impl<S: Silo> Drop for Sink<S> {
    fn drop(&mut self) {
        if let Some(sink) = self.0.take() {
            sink.deliver(Err(NoReply));
        }
    }
}

/// One request queued for a grain.
pub struct Envelope<I: GrainInterface, S: Silo> {
    pub(crate) key: I::Key,
    pub(crate) request: I::Request,
    pub(crate) sink: Sink<S>,
    pub(crate) deadline: Option<Duration>,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for Envelope<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Envelope")
            .field("key", &self.key)
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo> Envelope<I, S> {
    pub(crate) fn expired(&self, silo: &S) -> bool {
        self.deadline
            .is_some_and(|deadline| silo.binding().now() >= deadline)
    }
}

/// A mailbox being read, counting the requests taken from it and noticing
/// when taking one freed a full mailbox.
pub(crate) struct Mail<I: GrainInterface, S: Silo> {
    inbox: Inbox<I, S>,
    own: Option<Mailbox<I, S>>,
    pub(crate) taken: u64,
    drained: bool,
}

impl<I: GrainInterface, S: Silo> Mail<I, S> {
    /// Read `inbox`, watching how full it is through `own`, a sender of the
    /// same mailbox, when its writer keeps a backlog.
    pub(crate) const fn new(inbox: Inbox<I, S>, own: Option<Mailbox<I, S>>) -> Self {
        Self {
            inbox,
            own,
            taken: 0,
            drained: false,
        }
    }

    fn took(&mut self) {
        self.taken += 1;
        if let Some(own) = &self.own
            && ChannelsOf::<S>::room(own) == Some(1)
        {
            self.drained = true;
        }
    }

    /// Whether a request taken since the last call freed a full mailbox.
    pub(crate) const fn drained(&mut self) -> bool {
        core::mem::replace(&mut self.drained, false)
    }

    pub(crate) fn poll_recv(
        &mut self,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Option<Envelope<I, S>>> {
        let polled = ChannelsOf::<S>::poll_recv(&mut self.inbox, cx);
        if let core::task::Poll::Ready(Some(_)) = &polled {
            self.took();
        }
        polled
    }

    pub(crate) fn try_recv(&mut self) -> Option<Envelope<I, S>> {
        let next = ChannelsOf::<S>::try_recv(&mut self.inbox);
        if next.is_some() {
            self.took();
        }
        next
    }
}

/// Whether the silo may host the grain `key`, as its placement decides.
pub(crate) type Allows<I, S> = fn(&'static S, &<I as GrainInterface>::Key) -> bool;

/// Starts an activation of the grain `key` reading `inbox`, given a sender
/// of the same mailbox to watch its fill level. Returns whether the
/// activation was started.
pub(crate) type Activate<I, S> =
    fn(&'static S, <I as GrainInterface>::Key, Inbox<I, S>, Mailbox<I, S>) -> bool;

/// Work deferred until the silo is shared: starting the loops of its pinned
/// grains, activators included.
pub struct Boot<S: Silo> {
    starts: Vec<Start<S>>,
}

/// Starts one deferred grain.
type Start<S> = Box<dyn FnOnce(&'static S) -> Result<(), Refused>>;

impl<S: Silo> fmt::Debug for Boot<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Boot")
            .field("pending", &self.starts.len())
            .finish()
    }
}

impl<S: Silo> Default for Boot<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: Silo> Boot<S> {
    /// Nothing to start yet.
    #[must_use]
    pub const fn new() -> Self {
        Self { starts: Vec::new() }
    }

    pub(crate) fn defer(
        &mut self,
        start: impl FnOnce(&'static S) -> Result<(), Refused> + 'static,
    ) {
        self.starts.push(Box::new(start));
    }

    /// Start every grain registered while building `silo`.
    ///
    /// # Errors
    ///
    /// [`Refused`] when the binding could not take one of their tasks; the
    /// grains started before it keep running.
    pub fn start(self, silo: &'static S) -> Result<(), Refused> {
        for start in self.starts {
            start(silo)?;
        }
        Ok(())
    }
}

enum Hosting<I: GrainInterface, S: Silo> {
    Nothing,
    Pinned {
        keys: HashMap<I::Key, Mailbox<I, S>>,
        any: Option<Mailbox<I, S>>,
    },
    Activated {
        activator: Mailbox<ActivatorApi<I, S>, S>,
        allows: Allows<I, S>,
        idle: Option<Duration>,
    },
}

/// How silo `S` serves grains of interface `I`: through the fixed mailboxes
/// of pinned grains, or through the activator grain that starts activations
/// on demand. A host never changes once built.
pub struct Host<I: GrainInterface, S: Silo> {
    hosting: Hosting<I, S>,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for Host<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match &self.hosting {
            Hosting::Nothing => "nothing",
            Hosting::Pinned { .. } => "pinned",
            Hosting::Activated { .. } => "activated",
        };
        f.debug_struct("Host")
            .field("interface", &I::NAME)
            .field("hosting", &kind)
            .finish()
    }
}

impl<I: GrainInterface, S: Silo> Default for Host<I, S> {
    fn default() -> Self {
        Self::nothing()
    }
}

impl<I: GrainInterface, S: Silo> Host<I, S> {
    /// A host serving no grain: every message is handed back.
    #[must_use]
    pub const fn nothing() -> Self {
        Self {
            hosting: Hosting::Nothing,
        }
    }

    pub(crate) const fn pinned(
        keys: HashMap<I::Key, Mailbox<I, S>>,
        any: Option<Mailbox<I, S>>,
    ) -> Self {
        Self {
            hosting: Hosting::Pinned { keys, any },
        }
    }

    pub(crate) const fn activated(
        activator: Mailbox<ActivatorApi<I, S>, S>,
        allows: Allows<I, S>,
        idle: Option<Duration>,
    ) -> Self {
        Self {
            hosting: Hosting::Activated {
                activator,
                allows,
                idle,
            },
        }
    }

    pub(crate) const fn idle(&self) -> Option<Duration> {
        match &self.hosting {
            Hosting::Activated { idle, .. } => *idle,
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }

    pub(crate) const fn activator(&self) -> Option<&Mailbox<ActivatorApi<I, S>, S>> {
        match &self.hosting {
            Hosting::Activated { activator, .. } => Some(activator),
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo> Host<I, S> {
    /// Whether a pinned grain serves `key`.
    pub(crate) fn pins(&self, key: &I::Key) -> bool {
        match &self.hosting {
            Hosting::Pinned { keys, any } => any.is_some() || keys.contains_key(key),
            Hosting::Nothing | Hosting::Activated { .. } => false,
        }
    }

    /// Where a request for the grain `key` goes, as decided without
    /// waiting.
    pub(crate) fn target(&self, silo: &'static S, key: &I::Key) -> Target<'_, I, S> {
        match &self.hosting {
            Hosting::Nothing => Target::Refused,
            Hosting::Pinned { keys, any } => keys
                .get(key)
                .or(any.as_ref())
                .map_or(Target::Refused, Target::Grain),
            Hosting::Activated {
                activator, allows, ..
            } => {
                if allows(silo, key) {
                    Target::Activator(activator)
                } else {
                    Target::Refused
                }
            }
        }
    }

    /// Queue `value`, wrapped into an envelope, for the grain `key` without
    /// waiting. Hands `value` back when the silo cannot take it now: no
    /// grain serves the key, its placement forbids it here, or the mailbox
    /// is full or closed.
    pub(crate) fn try_deliver<T>(
        &self,
        silo: &'static S,
        key: I::Key,
        value: T,
        wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
    ) -> Result<(), T> {
        match self.target(silo, &key) {
            Target::Refused => Err(value),
            Target::Grain(mailbox) => {
                if matches!(ChannelsOf::<S>::room(mailbox), None | Some(0)) {
                    return Err(value);
                }
                let _answered_on_drop = ChannelsOf::<S>::try_send(mailbox, wrap(key, value));
                Ok(())
            }
            Target::Activator(activator) => {
                if matches!(ChannelsOf::<S>::room(activator), None | Some(0)) {
                    return Err(value);
                }
                let envelope = Envelope {
                    key: (),
                    request: Deliver(wrap(key, value)).into(),
                    sink: Sink::ignore(),
                    deadline: None,
                };
                let _answered_on_drop = ChannelsOf::<S>::try_send(activator, envelope);
                Ok(())
            }
        }
    }
}

/// Where a request goes: nowhere, straight into a grain's mailbox, or
/// through the activator of its interface.
pub(crate) enum Target<'a, I: GrainInterface, S: Silo> {
    Refused,
    Grain(&'a Mailbox<I, S>),
    Activator(&'a Mailbox<ActivatorApi<I, S>, S>),
}
