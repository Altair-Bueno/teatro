//! Attempts: messages of a persistent channel on their way to a grain, as one
//! envelope of its mailbox, and how a silo hands one over.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::hash::Hash;
use core::mem;
use core::time::Duration;

use teatro::ChannelId;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::runtime::DecodeMail;
use teatro::system::Attempt;
use teatro::system::Held;
use teatro::system::Progress;
use teatro::system::Unrunnable;

use crate::activator::ActivatorApi;
use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::context::Client;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Resolution;
use crate::host::Resolver;
use crate::host::Sink;
use crate::host::Target;

/// The request of an [`Entry`](teatro::system::Entry).
pub(crate) enum Work<R> {
    /// The envelope carries it, as an envelope always has one.
    Carried,
    Here(R),
    Undecodable,
}

/// An [`Entry`](teatro::system::Entry) this silo decoded, or could not.
pub(crate) struct Decoded<R> {
    pub(crate) position: u64,
    /// The name of its message, for the trace.
    pub(crate) message: Option<&'static str>,
    /// When it expires, by the clock of this silo.
    pub(crate) deadline: Option<Duration>,
    pub(crate) work: Work<R>,
}

/// An [`Attempt`] in a mailbox, but for the request its envelope carries: that
/// of the first entry this silo could decode.
pub(crate) struct Attempted<R> {
    pub(crate) channel: ChannelId,
    pub(crate) limit: Duration,
    /// The position of the first entry.
    pub(crate) first: u64,
    pub(crate) entries: Vec<Decoded<R>>,
}

impl<R> Attempted<R> {
    /// Take the request the envelope is to carry, unless no entry could be
    /// decoded.
    fn carry(&mut self) -> Option<R> {
        let mut decoded = self.entries.iter_mut().map(|entry| &mut entry.work);
        let first = decoded.find(|work| matches!(work, Work::Here(_)))?;
        match mem::replace(first, Work::Carried) {
            Work::Here(request) => Some(request),
            Work::Carried | Work::Undecodable => None,
        }
    }

    /// This attempt with its requests in the mailbox of the grain that takes
    /// them.
    pub(crate) fn into_mailbox<T: From<R>>(self) -> Attempted<T> {
        let entries = self.entries.into_iter().map(|entry| Decoded {
            position: entry.position,
            message: entry.message,
            deadline: entry.deadline,
            work: match entry.work {
                Work::Carried => Work::Carried,
                Work::Here(request) => Work::Here(request.into()),
                Work::Undecodable => Work::Undecodable,
            },
        });
        Attempted {
            channel: self.channel,
            limit: self.limit,
            first: self.first,
            entries: entries.collect(),
        }
    }
}

/// What a grain answers that can never run the entry at `position`, for
/// `why`, nor any before it.
pub(crate) const fn held(position: u64, why: Unrunnable) -> Progress {
    Progress {
        settled: None,
        expired: Vec::new(),
        held: Some(Held { position, why }),
    }
}

/// Decode `attempt`, whose first entry is at `first`, into what grains of `J`
/// take on this silo.
fn decode<J, S>(
    silo: &'static S,
    first: u64,
    attempt: Attempt<BufferOf<S>>,
) -> Attempted<Mail<J, S>>
where
    J: GrainInterface,
    S: Route<J, Implements: DecodeMail<CodecOf<S>>>,
{
    let now = silo.binding().now();
    let entries = attempt.entries.into_iter().map(|entry| {
        let decoded = silo.network().and_then(|network| {
            S::Implements::decode_mail(&network.codec, entry.message, entry.payload.as_ref()).ok()
        });
        Decoded {
            position: entry.position,
            message: S::Implements::message_name(entry.message),
            deadline: entry.ttl.map(|ttl| now.saturating_add(ttl)),
            work: decoded.map_or(Work::Undecodable, |decoded| Work::Here(S::mail(decoded))),
        }
    });
    Attempted {
        channel: attempt.channel,
        limit: attempt.limit,
        first,
        entries: entries.collect(),
    }
}

macro_rules! attempts {
    (
        $flavor:ident, $attempt:ident, [$($send:tt)*], [$($bounds:tt)*],
        $(#[$doc:meta])*
    ) => {
        mod $flavor {
            use super::*;
            use crate::cluster::routed;
            use crate::delivery::Patience;
            use crate::delivery::$flavor as delivery;
            use crate::host::Resolved;

            /// Whether the grain `key` lives on this silo, or would once it
            /// got a message.
            async fn lives_here<J, S>(silo: &'static S, key: J::Key) -> bool
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J>,
                $($bounds)*
            {
                let activator = match Route::<J>::host(silo).target(silo, &key) {
                    Target::Refused => return false,
                    Target::Grain(_) => return true,
                    Target::Activator(activator) => activator.clone(),
                };
                let until = delivery::until(silo, None);
                let resolved = delivery::resolve(silo, activator, key, until, (false, false));
                matches!(resolved.await, Some(Resolved::Local(..)))
            }

            /// See [`Client::attempt_local`].
            pub(super) async fn hand<J, S>(
                silo: &'static S,
                key: J::Key,
                attempt: Attempt<BufferOf<S>>,
            ) -> Option<Progress>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J, Implements: DecodeMail<CodecOf<S>>>,
                $($bounds)*
            {
                let Some(first) = attempt.entries.first().map(|entry| entry.position) else {
                    return Some(Progress::default());
                };
                let mut attempted = decode::<J, S>(silo, first, attempt);
                let Some(request) = attempted.carry() else {
                    drop(attempted);
                    let here = lives_here::<J, S>(silo, key).await;
                    return here.then(|| held(first, Unrunnable::Undecodable));
                };
                let (sender, mut answer) = ChannelsOf::<S>::channel(Capacity::ONE);
                let delivered = delivery::deliver_to::<J, S, _, _>(
                    silo,
                    routed::<J, S>,
                    key,
                    (request, Box::new(attempted), Sink::awaiting(sender)),
                    None,
                    false,
                    false,
                    Patience::Wait,
                    &mut false,
                    |key, (request, attempted, sink)| {
                        Envelope::new(key, request, sink, None).attempting(attempted).caused(None)
                    },
                )
                .await;
                delivered.ok()?;
                let answer = ChannelsOf::<S>::recv(&mut answer).await?.ok()?;
                answer.0.downcast::<Progress>().ok().map(|progress| *progress)
            }
        }

        impl<S: Silo> Client<S> {
            $(#[$doc])*
            pub fn $attempt<J>(
                &self,
                to: &GrainId<J>,
                attempt: Attempt<BufferOf<S>>,
            ) -> impl Future<Output = Option<Progress>> $($send)* + use<S, J>
            where
                J: GrainInterface<Key: Hash>,
                S: Route<J, Implements: DecodeMail<CodecOf<S>>>,
                $($bounds)*
            {
                $flavor::hand::<J, S>(self.silo(), to.key().clone(), attempt)
            }
        }
    };
}

attempts!(
    local, attempt_local, [], [],
    /// Have the grain `to` run the messages of `attempt`, which a persistent
    /// channel keeps, and resolve to how far they are settled, as a future
    /// that stays on the current thread.
    ///
    /// The grain runs them one after the other, with nothing in between, and
    /// they are settled once a save holds both what their turns did and their
    /// position, which the grain keeps in
    /// [`Virtual::settled`](teatro::Virtual::settled). One that is settled
    /// already does not run again. A turn that asks for
    /// [`Defer`](teatro::Persistence::Defer) or
    /// [`Skip`](teatro::Persistence::Skip), and a read, waits for the save at
    /// the end of the attempt, whatever
    /// [`defer_turns`](crate::HostConfig::defer_turns) and
    /// [`defer_for`](crate::HostConfig::defer_for) say, or for an earlier one:
    /// that of a turn that asks for its own or fails, or of ordinary turns
    /// deferred before the attempt whose time is up. A turn that fails is
    /// settled like any other.
    ///
    /// The attempt ends before its last entry once it ran for its
    /// [`limit`](Attempt::limit), as the silo is fenced, at an entry that can
    /// never run, or as the store refuses a save, which ends the activation.
    /// What was not settled then left no trace in the stored grain, and is to
    /// be tried again.
    ///
    /// Resolves to `None` when nobody can tell: the grain lives on another
    /// silo, which attempts do not reach yet, or could not be reached or
    /// loaded, or its activation ended before the attempt began. An attempt
    /// that waits in a mailbox is never handed on to the grain's next
    /// activation, and neither it nor an entry that expired is told to
    /// [`Silo::undelivered`]: whoever keeps the messages tries again.
    ///
    /// It waits for room in the grain's mailbox for a response timeout at
    /// most, but for the answer for as long as the grain takes, so whoever
    /// wants to try again sooner sets a limit of their own. Dropping the
    /// future does not stop the attempt.
);

attempts!(
    shared, attempt, [+ Send],
    [
        S: Sync,
        J::Key: Send,
        Mail<J, S>: Send,
        BufferOf<S>: Send,
        ReplyReceiver<S>: Send,
        ReplySender<S>: Send,
        ChannelsOf<S>: SendChannels,
        Envelope<J, S, Mail<J, S>>: Send,
        Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Mailbox<J, S, Mail<J, S>>: Send,
        Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
        Resolution<J, S, Mail<J, S>>: Send,
        Resolver<J, S, Mail<J, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
    ],
    /// [`attempt_local`](Self::attempt_local), as a future that moves between
    /// threads.
);
