//! A message on its way into a mailbox, with its cause and its attempts.

use alloc::boxed::Box;
use core::fmt;
use core::mem;
use core::time::Duration;

use teatro::GrainInterface;
use teatro::Message;
use teatro::system::Unrunnable;

use crate::attempt::Attempted;
use crate::attempt::held;
use crate::binding::Binding as _;
use crate::binding::Silo;
use crate::cluster::Counted;
use crate::host::Released;
use crate::host::Reply;
use crate::host::Sink;
#[cfg(feature = "tracing")]
use crate::trace::Cause;

/// Until when a turn may begin on an envelope. An attempt never expires,
/// only its entries do, so it shares the room of a deadline.
pub(super) enum Term<R> {
    Never,
    At(Duration),
    /// The messages of a persistent channel that the request is one of: the
    /// envelope is an attempt to run them.
    Attempt(Box<Attempted<R>>),
}

/// One request queued for a grain.
pub struct Envelope<I: GrainInterface, S: Silo, R = <I as GrainInterface>::Request> {
    pub(crate) key: I::Key,
    pub(crate) request: R,
    pub(crate) sink: Sink<S>,
    term: Term<R>,
    /// Ends once the task ended that this request asks its grain to start,
    /// when the silo's drains wait for that task.
    pub(crate) outlasted: Option<Released<S>>,
    #[cfg(feature = "tracing")]
    cause: Option<Cause>,
}

impl<I: GrainInterface, S: Silo, R> fmt::Debug for Envelope<I, S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Envelope")
            .field("key", &self.key)
            .field("deadline", &self.deadline())
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo> Envelope<I, S> {
    /// Message `M`, whose turn descends from the span that is current now:
    /// as its child when the sender awaits the reply, and following from it
    /// otherwise.
    pub(crate) fn message<M: Message>(
        key: I::Key,
        msg: M,
        sink: Sink<S>,
        deadline: Option<Duration>,
    ) -> Self
    where
        I::Request: From<M>,
    {
        Self::new(key, msg.into(), sink, deadline).caused(Some(M::NAME))
    }
}

impl<I: GrainInterface, S: Silo, R> Envelope<I, S, R> {
    /// A request the engine sends for its own sake, whose turn no span
    /// records.
    pub(crate) const fn new(
        key: I::Key,
        request: R,
        sink: Sink<S>,
        deadline: Option<Duration>,
    ) -> Self {
        Self {
            key,
            request,
            sink,
            term: match deadline {
                Some(deadline) => Term::At(deadline),
                None => Term::Never,
            },
            outlasted: None,
            #[cfg(feature = "tracing")]
            cause: None,
        }
    }

    /// [`new`](Self::new), for a request the engine sends for its own sake,
    /// which nobody misses, and which never expires.
    pub(crate) const fn internal(key: I::Key, request: R) -> Self {
        Self::new(key, request, Sink::nobody(), None)
    }

    /// This request, which asks its grain to start a task that the silo's
    /// drains wait for until `ended` ends.
    pub(crate) fn outlasted_by(mut self, ended: Released<S>) -> Self {
        self.outlasted = Some(ended);
        self
    }

    /// This request, one of those of `attempt`.
    pub(crate) fn attempting(mut self, attempt: Box<Attempted<R>>) -> Self {
        self.term = Term::Attempt(attempt);
        self
    }

    /// The request with `place` among those that the ingress holds, if it is
    /// counted.
    pub(crate) fn counted(mut self, place: Option<Counted<S>>) -> Self {
        if let Some(place) = place {
            self.sink.count(place);
        }
        self
    }

    /// The request, which expires at `deadline`.
    pub(crate) fn expiring(mut self, deadline: Duration) -> Self {
        self.term = Term::At(deadline);
        self
    }

    /// When this request expires, if it does.
    pub(crate) const fn deadline(&self) -> Option<Duration> {
        match self.term {
            Term::At(deadline) => Some(deadline),
            Term::Never | Term::Attempt(_) => None,
        }
    }

    pub(crate) const fn is_attempt(&self) -> bool {
        matches!(self.term, Term::Attempt(_))
    }

    /// Take the messages out that this is an attempt to run, if it is one.
    pub(crate) fn take_attempt(&mut self) -> Option<Box<Attempted<R>>> {
        match mem::replace(&mut self.term, Term::Never) {
            Term::Attempt(attempt) => Some(attempt),
            term @ (Term::Never | Term::At(_)) => {
                self.term = term;
                None
            }
        }
    }

    /// Answer an attempt that its grain can never run, for `why`. A request
    /// that is none is dropped.
    pub(crate) fn decline_attempt(self, why: Unrunnable) {
        if let Term::Attempt(attempt) = self.term {
            let progress = held(attempt.first, why);
            self.sink.complete(Ok(Reply(Box::new(progress))));
        }
    }

    /// A request already built that nobody awaits, whose turn descends from
    /// the span that is current now, like [`message`](Self::message). `name`
    /// is its message, if known.
    pub(crate) fn request(key: I::Key, request: R, name: Option<&'static str>) -> Self {
        Self::new(key, request, Sink::ignore(), None).caused(name)
    }

    /// This envelope with its request in the mailbox of the grain that
    /// takes it.
    pub(crate) fn into_mailbox<T: From<R>>(self) -> Envelope<I, S, T> {
        Envelope {
            key: self.key,
            request: self.request.into(),
            sink: self.sink,
            term: match self.term {
                Term::Never => Term::Never,
                Term::At(deadline) => Term::At(deadline),
                Term::Attempt(attempt) => Term::Attempt(Box::new(attempt.into_mailbox())),
            },
            outlasted: self.outlasted,
            #[cfg(feature = "tracing")]
            cause: self.cause,
        }
    }

    /// This request, sent for message `message` by the span that is current
    /// now.
    #[cfg(not(feature = "tracing"))]
    pub(crate) const fn caused(self, _: Option<&'static str>) -> Self {
        self
    }

    /// This request, sent for message `message` by the span that is current
    /// now.
    #[cfg(feature = "tracing")]
    pub(crate) fn caused(self, message: Option<&'static str>) -> Self {
        let cause = Cause::here(self.sink.awaits(), message);
        self.because(cause)
    }

    /// This request, sent for `cause`.
    #[cfg(feature = "tracing")]
    pub(crate) fn because(mut self, cause: Cause) -> Self {
        self.cause = Some(cause);
        self
    }

    /// The span of the turn handling this request on `silo`.
    #[cfg(feature = "tracing")]
    pub(crate) fn turn(&mut self, silo: &S) -> tracing::Span {
        self.cause.take().map_or_else(tracing::Span::none, |cause| {
            cause.turn::<I, S>(silo, &self.key)
        })
    }

    pub(crate) fn expired(&self, silo: &S) -> bool {
        let expired = self
            .deadline()
            .is_some_and(|deadline| silo.binding().now() >= deadline);
        #[cfg(feature = "tracing")]
        if expired {
            tracing::warn!(
                target: crate::trace::MESSAGE,
                grain = I::NAME,
                key = ?self.key,
                cause = self.cause.as_ref().map(tracing::field::debug),
                "message expired"
            );
        }
        expired
    }
}
