use alloc::boxed::Box;
use core::any::Any;
use core::fmt;
use core::hash::Hash;
use core::time::Duration;

use hashbrown::HashMap;
use lock_api::Mutex;
use teatro::{GrainInterface, NoReply};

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
pub(crate) type RawMutexOf<S> = <<S as Silo>::Binding as Binding>::RawMutex;
pub(crate) type ReplySender<S> = <ChannelsOf<S> as Channels>::Sender<Result<Reply, NoReply>>;
pub(crate) type ReplyReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Result<Reply, NoReply>>;
pub(crate) type Mailbox<I, S> = <ChannelsOf<S> as Channels>::Sender<Envelope<I, S>>;

/// Receiving end of an activation's mailbox.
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

/// One request queued for an activation.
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

/// Starts an activation for `key`, reading requests from the inbox.
pub(crate) type Activate<I, S> = fn(&'static S, <I as GrainInterface>::Key, Inbox<I, S>);

/// Whether the silo may host the grain `key`, as its placement decides.
pub(crate) type Allows<I, S> = fn(&'static S, &<I as GrainInterface>::Key) -> bool;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// One activation per key, kept until it retires.
    PerKey,
    /// A fresh activation for every request.
    PerRequest,
}

struct Table<I: GrainInterface, S: Silo> {
    active: HashMap<I::Key, Mailbox<I, S>>,
    any: Option<Mailbox<I, S>>,
    registered: Option<Registered<I, S>>,
}

/// How a host starts activations of its registered grain.
struct Registered<I: GrainInterface, S: Silo> {
    activate: Activate<I, S>,
    mode: Mode,
    allows: Allows<I, S>,
}

impl<I: GrainInterface, S: Silo> Clone for Registered<I, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<I: GrainInterface, S: Silo> Copy for Registered<I, S> {}

/// The grains of interface `I` hosted by silo `S`: which activations are
/// running and how to start new ones.
///
/// A silo declares one host per interface it serves, and grains are
/// registered on it with the functions of this crate.
pub struct Host<I: GrainInterface, S: Silo> {
    table: Mutex<RawMutexOf<S>, Table<I, S>>,
    idle: Option<Duration>,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for Host<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Host")
            .field("interface", &I::NAME)
            .field("idle", &self.idle)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo> Default for Host<I, S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<I: GrainInterface, S: Silo> Host<I, S> {
    /// A host with no grain registered, whose activations never retire.
    #[must_use]
    pub fn new() -> Self {
        Self {
            table: Mutex::new(Table {
                active: HashMap::new(),
                any: None,
                registered: None,
            }),
            idle: None,
        }
    }

    /// Retire virtual activations that received nothing for `idle`.
    #[must_use]
    pub const fn with_idle_timeout(mut self, idle: Duration) -> Self {
        self.idle = Some(idle);
        self
    }

    pub(crate) const fn idle(&self) -> Option<Duration> {
        self.idle
    }

    pub(crate) fn register(&self, activate: Activate<I, S>, mode: Mode, allows: Allows<I, S>) {
        self.table.lock().registered = Some(Registered {
            activate,
            mode,
            allows,
        });
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo> Host<I, S> {
    pub(crate) fn pin(&self, key: Option<I::Key>, mailbox: Mailbox<I, S>) {
        let mut table = self.table.lock();
        match key {
            Some(key) => {
                table.active.insert(key, mailbox);
            }
            None => table.any = Some(mailbox),
        }
    }

    /// Whether a pinned grain serves `key`.
    pub(crate) fn pins(&self, key: &I::Key) -> bool {
        let table = self.table.lock();
        table.any.is_some() || table.active.contains_key(key)
    }

    /// Queue `value`, wrapped into an envelope, for the activation of `key`,
    /// starting one if needed. Hands `value` back when no activation can
    /// take it.
    pub(crate) fn deliver<T>(
        &self,
        silo: &'static S,
        key: I::Key,
        value: T,
        wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
    ) -> Result<(), T> {
        let lost = {
            let mut table = self.table.lock();
            let open = table
                .active
                .get(&key)
                .or(table.any.as_ref())
                .map(|mailbox| (ChannelsOf::<S>::room(mailbox), mailbox));
            match open {
                Some((Some(0), _)) => return Err(value),
                Some((Some(_), mailbox)) => {
                    ChannelsOf::<S>::try_send(mailbox, wrap(key, value)).err()
                }
                Some((None, _)) | None => {
                    table.active.remove(&key);
                    let Some(Registered {
                        activate,
                        mode,
                        allows,
                    }) = table.registered
                    else {
                        return Err(value);
                    };
                    if !allows(silo, &key) {
                        return Err(value);
                    }
                    let (mailbox, inbox) = ChannelsOf::<S>::channel();
                    let lost = ChannelsOf::<S>::try_send(&mailbox, wrap(key.clone(), value)).err();
                    if mode == Mode::PerKey {
                        table.active.insert(key.clone(), mailbox);
                    }
                    drop(table);
                    activate(silo, key, inbox);
                    lost
                }
            }
        };
        if let Some(envelope) = lost {
            envelope.sink.fail(silo);
        }
        Ok(())
    }

    /// End the activation of `key` unless a request arrived meanwhile, which
    /// is handed back.
    pub(crate) fn retire(&self, key: &I::Key, inbox: &mut Inbox<I, S>) -> Option<Envelope<I, S>> {
        let mut table = self.table.lock();
        let next = ChannelsOf::<S>::try_recv(inbox);
        if next.is_none() {
            table.active.remove(key);
        }
        next
    }

    /// End the activation of `key` now, answering everything still queued
    /// with [`NoReply`].
    pub(crate) fn abandon(&self, silo: &'static S, key: &I::Key, inbox: &mut Inbox<I, S>) {
        let removed = self.table.lock().active.remove(key);
        drop(removed);
        while let Some(envelope) = ChannelsOf::<S>::try_recv(inbox) {
            envelope.sink.fail(silo);
        }
    }
}
