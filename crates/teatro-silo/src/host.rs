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

/// A reply on its way back to its caller, before it is downcast to the
/// reply type of its message.
pub struct Reply(pub(crate) Box<dyn Any + Send>);

impl fmt::Debug for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Reply")
    }
}

pub(crate) type ChannelsOf<S> = <<S as Silo>::Binding as Binding>::Channels;
pub(crate) type ReplySender<S> = <ChannelsOf<S> as Channels>::Sender<Result<Reply, NoReply>>;
pub(crate) type ReplyReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Result<Reply, NoReply>>;

/// Sending end of a grain's mailbox.
pub type Mailbox<I, S> = <ChannelsOf<S> as Channels>::Sender<Envelope<I, S>>;

/// Receiving end of a grain's mailbox.
pub type Inbox<I, S> = <ChannelsOf<S> as Channels>::Receiver<Envelope<I, S>>;

pub(crate) type Continue<S> = Box<dyn FnOnce(&'static S, Result<Reply, NoReply>) + Send>;

/// Where the outcome of a request goes once its turn is saved.
pub(crate) enum Sink<S: Silo> {
    /// A one-way message: nobody waits.
    Ignore,
    /// A caller awaits the reply.
    Await(ReplySender<S>),
    /// The outcome becomes a message to another grain.
    Continue(Continue<S>),
}

impl<S: Silo> Sink<S> {
    pub(crate) fn complete(self, silo: &'static S, outcome: Result<Reply, NoReply>) {
        match self {
            Self::Ignore => {}
            Self::Await(sender) => {
                let _gone = ChannelsOf::<S>::try_send(&sender, outcome);
            }
            Self::Continue(next) => next(silo, outcome),
        }
    }

    pub(crate) fn fail(self, silo: &'static S) {
        self.complete(silo, Err(NoReply));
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

/// A mailbox being read, counting the requests taken from it.
pub(crate) struct Mail<I: GrainInterface, S: Silo> {
    pub(crate) inbox: Inbox<I, S>,
    pub(crate) taken: u64,
}

impl<I: GrainInterface, S: Silo> Mail<I, S> {
    pub(crate) const fn new(inbox: Inbox<I, S>) -> Self {
        Self { inbox, taken: 0 }
    }

    pub(crate) fn poll_recv(
        &mut self,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Option<Envelope<I, S>>> {
        let polled = ChannelsOf::<S>::poll_recv(&mut self.inbox, cx);
        if let core::task::Poll::Ready(Some(_)) = &polled {
            self.taken += 1;
        }
        polled
    }

    pub(crate) fn try_recv(&mut self) -> Option<Envelope<I, S>> {
        let next = ChannelsOf::<S>::try_recv(&mut self.inbox);
        if next.is_some() {
            self.taken += 1;
        }
        next
    }
}

/// Whether the silo may host the grain `key`, as its placement decides.
pub(crate) type Allows<I, S> = fn(&'static S, &<I as GrainInterface>::Key) -> bool;

/// Starts an activation of the grain `key`, reading the given inbox.
pub(crate) type Activate<I, S> = fn(&'static S, <I as GrainInterface>::Key, Inbox<I, S>);

/// Work deferred until the silo is shared: starting the loops of its pinned
/// grains, activators included.
pub struct Boot<S: Silo> {
    starts: Vec<Box<dyn FnOnce(&'static S)>>,
}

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

    pub(crate) fn defer(&mut self, start: impl FnOnce(&'static S) + 'static) {
        self.starts.push(Box::new(start));
    }

    /// Start every grain registered while building `silo`.
    pub fn start(self, silo: &'static S) {
        for start in self.starts {
            start(silo);
        }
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

    /// Queue `value`, wrapped into an envelope, for the grain `key`. Hands
    /// `value` back when the silo cannot take it: no grain serves the key,
    /// its placement forbids it here, or the mailbox is full or closed.
    pub(crate) fn deliver<T>(
        &self,
        silo: &'static S,
        key: I::Key,
        value: T,
        wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
    ) -> Result<(), T> {
        match &self.hosting {
            Hosting::Nothing => Err(value),
            Hosting::Pinned { keys, any } => {
                let Some(mailbox) = keys.get(&key).or(any.as_ref()) else {
                    return Err(value);
                };
                if matches!(ChannelsOf::<S>::room(mailbox), None | Some(0)) {
                    return Err(value);
                }
                if let Err(lost) = ChannelsOf::<S>::try_send(mailbox, wrap(key, value)) {
                    lost.sink.fail(silo);
                }
                Ok(())
            }
            Hosting::Activated {
                activator, allows, ..
            } => {
                if !allows(silo, &key) || matches!(ChannelsOf::<S>::room(activator), None | Some(0))
                {
                    return Err(value);
                }
                let envelope = Envelope {
                    key: (),
                    request: Deliver(wrap(key, value)).into(),
                    sink: Sink::Ignore,
                    deadline: None,
                };
                if let Err(lost) = ChannelsOf::<S>::try_send(activator, envelope) {
                    let crate::activator::ActivatorRequest::Deliver(Deliver(lost)) = lost.request
                    else {
                        return Ok(());
                    };
                    lost.sink.fail(silo);
                }
                Ok(())
            }
        }
    }
}
