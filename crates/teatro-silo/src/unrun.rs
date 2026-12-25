//! What a silo accepted and gave no turn yet, refused when the task that holds
//! it is dropped, as those of a silo are when it [stops](crate::Running::stop).

use teatro::GrainInterface;

use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::delivery::refuse;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Inbox;

/// Refuse `envelope`, whose turn never began. An attempt goes unanswered, as
/// whoever keeps its messages tries again.
pub(crate) fn forgo<I: GrainInterface, S: Silo, R>(
    silo: &SiloHandle<S>,
    envelope: Envelope<I, S, R>,
) {
    if !envelope.is_attempt() {
        refuse(silo, envelope);
    }
}

/// Close `inbox`, and [`forgo`] what it holds. What a sender on another thread
/// has room for, and did not send yet, is not among that: it stays in the
/// channel, unheard of, for as long as any sender of it lives.
pub(crate) fn forgo_all<I: GrainInterface, S: Silo, R: 'static>(
    silo: &SiloHandle<S>,
    inbox: &mut Inbox<I, S, R>,
) {
    ChannelsOf::<S>::close(inbox);
    while let Some(envelope) = ChannelsOf::<S>::try_recv(inbox) {
        forgo(silo, envelope);
    }
}

/// The inbox of an activation. What it still holds as it is dropped is
/// refused.
///
/// It does not wait for senders that have room and did not send yet, as those
/// of a pinned grain are [waited for](crate::backlog::Closing). Only the activator and those
/// who send right now hold its senders. Both let go of them, and the channel
/// then drops what came late, whose caller hears
/// [`NoReply`](teatro::CallError::NoReply).
pub(crate) struct Unread<I: GrainInterface, S: Silo, R: 'static> {
    silo: Waiting<S>,
    pub(crate) inbox: Inbox<I, S, R>,
}

impl<I: GrainInterface, S: Silo, R: 'static> Unread<I, S, R> {
    pub(crate) fn new(silo: &SiloHandle<S>, inbox: Inbox<I, S, R>) -> Self {
        Self {
            silo: silo.waiting(),
            inbox,
        }
    }
}

impl<I: GrainInterface, S: Silo, R: 'static> Drop for Unread<I, S, R> {
    fn drop(&mut self) {
        // Without the silo the channel drops them, whose callers hear
        // `NoReply`, and nobody is told of the one-way ones.
        if let Some(silo) = self.silo.hold() {
            forgo_all(&silo, &mut self.inbox);
        }
    }
}

/// A request that was taken from its inbox, and waits for its turn or to be
/// handed on. It is refused when this is dropped. It borrows the silo of the
/// running task that holds it.
pub(crate) struct Unrun<'a, I: GrainInterface, S: Silo, R> {
    silo: &'a SiloHandle<S>,
    /// `None` once it was [taken](Self::take).
    envelope: Option<Envelope<I, S, R>>,
}

impl<'a, I: GrainInterface, S: Silo, R> Unrun<'a, I, S, R> {
    pub(crate) const fn new(silo: &'a SiloHandle<S>, envelope: Envelope<I, S, R>) -> Self {
        Self {
            silo,
            envelope: Some(envelope),
        }
    }

    /// The request, to run it, hand it on or give it up now.
    pub(crate) fn take(mut self) -> Envelope<I, S, R> {
        match self.envelope.take() {
            Some(envelope) => envelope,
            None => unreachable!("taking the request consumes what holds it"),
        }
    }

    /// Whether it is an attempt to run messages of a persistent channel.
    pub(crate) fn is_attempt(&self) -> bool {
        self.envelope.as_ref().is_some_and(Envelope::is_attempt)
    }

    /// Whether losing the request is
    /// [no loss](crate::host::Sink::expendable).
    pub(crate) fn expendable(&self) -> bool {
        let envelope = self.envelope.as_ref();
        envelope.is_none_or(|envelope| envelope.sink.expendable())
    }
}

impl<I: GrainInterface, S: Silo, R> Drop for Unrun<'_, I, S, R> {
    fn drop(&mut self) {
        if let Some(envelope) = self.envelope.take() {
            forgo(self.silo, envelope);
        }
    }
}
