use alloc::boxed::Box;
use alloc::collections::VecDeque;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::SiloOnly;

use super::BufferOf;
use super::Decoder;
use super::PeerOf;
use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::context::Cx;
use crate::host::ChannelsOf;
use crate::host::Reply;
use crate::host::ReplySender;

/// The calls a silo awaits from other silos, and the requests on their way
/// to each peer: callers register each call before its frame leaves, and
/// the silo's ingress files each reply here; senders take a place among
/// the requests in flight to a peer before their frame leaves, and links
/// give it back once the peer took the frame or did not.
///
/// Calls and their replies go through the same mailbox, so a call is always
/// registered before its reply arrives.
#[teatro::interface(name = "_teatro.calls", version = 1, key = (), placement = SiloOnly)]
pub trait CallsApi<S: Silo> {
    #[accepts]
    #[local]
    fn expect(_: Expect<S>);
    #[accepts]
    #[local]
    fn answer(_: Answer<BufferOf<S>>);
    #[accepts]
    #[local]
    fn forget(_: Forget);
    #[accepts]
    #[local]
    fn board(_: Board<S>);
    #[accepts]
    #[local]
    fn land(_: Land<PeerOf<S>>);
}

/// A call `id` is about to leave: its reply, decoded with `decode`, goes to
/// `reply`, unless it arrives after `until`. `grant` hears once the silo
/// awaits the call and, when the call boards for `peer`, once it also took
/// a place among the requests on their way there, as [`Board`] would; it
/// closes unheard when the silo awaits too many calls already: that call
/// must not leave.
#[derive(Message)]
#[message(name = "_teatro.calls.expect", reply = ())]
pub struct Expect<S: Silo> {
    /// Correlation id of the call.
    pub id: u64,
    /// Where the reply goes.
    pub reply: ReplySender<S>,
    /// Reads the reply.
    pub decode: Decoder<S>,
    /// When the caller stops waiting.
    pub until: Duration,
    /// The peer the call goes to, when it takes a place among the requests
    /// on their way there.
    pub peer: Option<PeerOf<S>>,
    /// Where the caller hears that the call is awaited, and boarded.
    pub grant: ReplySender<S>,
}

impl<S: Silo> fmt::Debug for Expect<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Expect")
            .field("id", &self.id)
            .field("until", &self.until)
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

/// The reply to call `id` arrived: its encoding, or `None` when the call
/// produced none.
#[derive(Debug, Message)]
#[message(name = "_teatro.calls.answer", reply = (), bounds(B: 'static))]
pub struct Answer<B> {
    /// Correlation id of the call.
    pub id: u64,
    /// The encoded reply.
    pub reply: Option<B>,
}

/// Call `id` never left: stop waiting for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Message)]
#[message(name = "_teatro.calls.forget", reply = ())]
pub struct Forget {
    /// Correlation id of the call.
    pub id: u64,
}

/// A request is about to leave for `peer`: once fewer than the silo allows
/// are on their way there, `grant` hears so, and the request takes a place
/// among them until a [`Land`] for `peer` gives it back. A sender that stops
/// waiting closes `grant`, and one that was granted a place it does not use
/// lands it.
#[derive(Message)]
#[message(name = "_teatro.calls.board", reply = ())]
pub struct Board<S: Silo> {
    /// The peer the request goes to.
    pub peer: PeerOf<S>,
    /// Where the place is granted.
    pub grant: ReplySender<S>,
}

impl<S: Silo> fmt::Debug for Board<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Board")
            .field("peer", &self.peer)
            .finish_non_exhaustive()
    }
}

/// A request that took a place on its way to `peer` arrived there, or
/// never will: the next request waiting for `peer` takes its place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Message)]
#[message(name = "_teatro.calls.land", reply = (), bounds(P: 'static))]
pub struct Land<P> {
    /// The peer the request went to.
    pub peer: P,
}

/// The requests on their way to one peer, and the senders waiting for a
/// place among them.
struct Lane<S: Silo> {
    flying: usize,
    waiting: VecDeque<ReplySender<S>>,
}

struct Pending<S: Silo> {
    reply: ReplySender<S>,
    decode: Decoder<S>,
    until: Duration,
}

/// The grain behind [`CallsApi`].
#[derive(LocalDispatch, Dispatch)]
pub struct Calls<S: Silo> {
    pending: HashMap<u64, Pending<S>>,
    capacity: Option<usize>,
    lanes: HashMap<PeerOf<S>, Lane<S>>,
    in_flight: Option<usize>,
}

impl<S: Silo> fmt::Debug for Calls<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Calls")
            .field("pending", &self.pending.len())
            .field("lanes", &self.lanes.len())
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Grain for Calls<S> {
    type Interface = CallsApi<S>;
    type Error = Infallible;
}

impl<S: Silo> Pinned for Calls<S> {}

impl<S: Silo> Calls<S> {
    /// No call awaited yet, and at most `capacity` at once; nothing on its
    /// way to a peer yet, and at most `in_flight` requests to each at once.
    pub(crate) fn new(capacity: Option<usize>, in_flight: Option<usize>) -> Self {
        Self {
            pending: HashMap::new(),
            capacity,
            lanes: HashMap::new(),
            in_flight,
        }
    }

    /// Give a place to `grant`, unless its sender stopped waiting.
    fn granted(grant: &ReplySender<S>) -> bool {
        ChannelsOf::<S>::try_send(grant, Ok(Reply(Box::new(())))).is_ok()
    }

    /// Give `grant` a place among the requests on their way to `peer`, or
    /// queue it for one. `false` when its sender stopped waiting.
    fn board(&mut self, Board { peer, grant }: Board<S>) -> bool {
        let lane = self.lanes.entry(peer).or_insert_with(|| Lane {
            flying: 0,
            waiting: VecDeque::new(),
        });
        if self.in_flight.is_some_and(|most| lane.flying >= most) {
            lane.waiting.push_back(grant);
            true
        } else if Self::granted(&grant) {
            lane.flying += 1;
            true
        } else {
            false
        }
    }

    fn land(&mut self, Land { peer }: Land<PeerOf<S>>) {
        let Some(lane) = self.lanes.get_mut(&peer) else {
            return;
        };
        while let Some(grant) = lane.waiting.pop_front() {
            if Self::granted(&grant) {
                return;
            }
        }
        lane.flying = lane.flying.saturating_sub(1);
        if lane.flying == 0 {
            self.lanes.remove(&peer);
        }
    }

    fn expire(&mut self, silo: &'static S) {
        let now = silo.binding().now();
        self.pending.retain(|_, pending| pending.until > now);
    }

    fn expect(
        &mut self,
        silo: &'static S,
        Expect {
            id,
            reply,
            decode,
            until,
            peer,
            grant,
        }: Expect<S>,
    ) {
        self.expire(silo);
        if self
            .capacity
            .is_some_and(|capacity| self.pending.len() >= capacity)
        {
            #[cfg(feature = "tracing")]
            tracing::warn!(
                target: crate::trace::CLUSTER,
                pending = self.pending.len(),
                "too many calls awaited from other silos: this one does not leave"
            );
            return;
        }
        let waiting = match peer {
            Some(peer) => self.board(Board { peer, grant }),
            None => Self::granted(&grant),
        };
        if waiting {
            self.pending.insert(
                id,
                Pending {
                    reply,
                    decode,
                    until,
                },
            );
        }
    }

    fn answer(&mut self, silo: &'static S, Answer { id, reply }: Answer<BufferOf<S>>) {
        self.expire(silo);
        let Some(pending) = self.pending.remove(&id) else {
            return;
        };
        let outcome = silo
            .network()
            .zip(reply)
            .and_then(|(network, reply)| (pending.decode)(&network.codec, reply.as_ref()))
            .ok_or(NoReply);
        let _caller_gone = ChannelsOf::<S>::try_send(&pending.reply, outcome);
    }

    fn forget(&mut self, silo: &'static S, Forget { id }: Forget) {
        self.expire(silo);
        self.pending.remove(&id);
    }
}

macro_rules! handlers {
    ($handle:ident, [$($send:tt)*], [$($bounds:tt)*]) => {
        impl<S: Silo> $handle<Expect<S>, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: Expect<S>,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.expect(cx.silo(), msg);
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<Answer<BufferOf<S>>, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: Answer<BufferOf<S>>,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.answer(cx.silo(), msg);
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<Board<S>, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: Board<S>,
                _: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                let _waiting = self.board(msg);
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<Land<PeerOf<S>>, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: Land<PeerOf<S>>,
                _: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.land(msg);
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<Forget, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: Forget,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.forget(cx.silo(), msg);
                ready(Ok(()))
            }
        }
    };
}

handlers!(LocalHandle, [], []);
handlers!(Handle, [+ Send], [Self: Send,]);
