use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::hash::Hash;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::{GrainInterface, NoReply};

use crate::activator::ActivatorApi;
use crate::binding::{Binding, Channels, Silo};
use crate::config::Deferral;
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

/// Sending end of the channel on which the activator answers a sender
/// with the mailbox of an activation.
pub type Resolver<I, S> = <ChannelsOf<S> as Channels>::Sender<Mailbox<I, S>>;

/// Receiving end of the channel on which a sender awaits the mailbox of an
/// activation.
pub type Resolution<I, S> = <ChannelsOf<S> as Channels>::Receiver<Mailbox<I, S>>;

/// Held by an activation until it ends.
pub type Done<S> = <ChannelsOf<S> as Channels>::Sender<()>;

/// Ends once the activation holding its [`Done`] ended.
pub type Finished<S> = <ChannelsOf<S> as Channels>::Receiver<()>;

/// Where an activation stands among the activations of its grain: the one
/// it must wait for, the signal it gives when it ends, and its number.
pub(crate) struct Lineage<S: Silo> {
    pub(crate) after: Option<Finished<S>>,
    pub(crate) done: Done<S>,
    pub(crate) generation: u64,
}

/// Whether the silo may host the grain `key`, as its placement decides.
pub(crate) type Allows<I, S> = fn(&'static S, &<I as GrainInterface>::Key) -> bool;

/// Builds the task of an activation of the grain `key` reading `inbox`.
pub(crate) type Activate<I, S, F> =
    fn(&'static S, <I as GrainInterface>::Key, Inbox<I, S>, Lineage<S>) -> F;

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
        deferral: Deferral,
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
        deferral: Deferral,
    ) -> Self {
        Self {
            hosting: Hosting::Activated {
                activator,
                allows,
                idle,
                deferral,
            },
        }
    }

    pub(crate) const fn idle(&self) -> Option<Duration> {
        match &self.hosting {
            Hosting::Activated { idle, .. } => *idle,
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }

    pub(crate) const fn deferral(&self) -> Deferral {
        match &self.hosting {
            Hosting::Activated { deferral, .. } => *deferral,
            Hosting::Nothing | Hosting::Pinned { .. } => Deferral::NEVER,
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

    /// Queue `value`, wrapped into an envelope, for the pinned grain `key`
    /// without waiting. Hands `value` back when the silo cannot take it now:
    /// no pinned grain serves the key, or its mailbox is full or closed.
    pub(crate) fn try_deliver<T>(
        &self,
        silo: &'static S,
        key: I::Key,
        value: T,
        wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
    ) -> Result<(), T> {
        match self.target(silo, &key) {
            Target::Refused | Target::Activator(_) => Err(value),
            Target::Grain(mailbox) => {
                if matches!(ChannelsOf::<S>::room(mailbox), None | Some(0)) {
                    return Err(value);
                }
                let _answered_on_drop = ChannelsOf::<S>::try_send(mailbox, wrap(key, value));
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
