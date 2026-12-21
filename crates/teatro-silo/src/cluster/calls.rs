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
use crate::binding::Channels;
use crate::binding::Silo;
use crate::context::Cx;
use crate::host::ChannelsOf;
use crate::host::IdSender;
use crate::host::Reply;
use crate::host::ReplySender;
use crate::seed::Draws;

/// The calls a silo awaits from other silos, and the requests on their way
/// to each peer: callers register each call before its frame leaves, and
/// the silo's ingress files each reply here; senders take a place among
/// the requests in flight to a peer before their frame leaves, and links
/// give it back once the peer took the frame or did not.
///
/// Places come back through a channel of their own, which the grain reads
/// before every turn and which holds every place the grain hands out, so
/// that no full mailbox drops one; a [`Landed`] wakes the grain to read it.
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
    fn landed(_: Landed);
}

/// A call is about to leave: its reply, decoded with `decode`, goes to
/// `reply`, unless it arrives after `until`. `grant` hears the call's
/// correlation id, drawn from the silo's seed and awaited by no other call,
/// once the silo awaits the call and, when the call boards for `peer`, once
/// it also took a place among the requests on their way there, as
/// [`Board`] would; it closes unheard when the silo awaits too many calls
/// already: that call must not leave. A caller that stops waiting closes
/// `grant`, and the silo stops awaiting its call once it finds it closed.
#[derive(Message)]
#[message(name = "_teatro.calls.expect", reply = ())]
pub struct Expect<S: Silo> {
    /// Where the reply goes.
    pub reply: ReplySender<S>,
    /// Reads the reply.
    pub decode: Decoder<S>,
    /// When the caller stops waiting.
    pub until: Duration,
    /// The peer the call goes to, when it takes a place among the requests
    /// on their way there.
    pub peer: Option<PeerOf<S>>,
    /// Where the caller hears the call's correlation id once it is awaited,
    /// and boarded.
    pub grant: IdSender<S>,
}

impl<S: Silo> fmt::Debug for Expect<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Expect")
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
/// among them until it is given back. A sender that stops waiting closes
/// `grant`, and one that was granted a place it does not use gives it back.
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

/// Places came back: requests that took them arrived at their peer, or
/// never will. Wakes the grain, which reads every place given back before
/// each turn, and gives each to the next request waiting for its peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Message)]
#[message(name = "_teatro.calls.landed", reply = ())]
pub struct Landed;

/// Where places come back to the calls grain, each as the peer its request
/// went to.
pub(crate) type Landing<S> = <ChannelsOf<S> as Channels>::Sender<PeerOf<S>>;

/// Where the calls grain reads the places given back.
pub(crate) type Landings<S> = <ChannelsOf<S> as Channels>::Receiver<PeerOf<S>>;

/// The requests on their way to one peer, and the senders waiting for a
/// place among them.
struct Lane<S: Silo> {
    flying: usize,
    waiting: VecDeque<Waiting<S>>,
}

/// A sender waiting for a place: one of a request, or one of a call the
/// silo awaits as `id`.
enum Waiting<S: Silo> {
    Request(ReplySender<S>),
    Call(u64, IdSender<S>),
}

impl<S: Silo> Waiting<S> {
    /// Give the sender its place, and a call its id, unless the sender
    /// stopped waiting.
    fn granted(&self) -> bool {
        match self {
            Self::Request(grant) => {
                ChannelsOf::<S>::try_send(grant, Ok(Reply(Box::new(())))).is_ok()
            }
            Self::Call(id, grant) => ChannelsOf::<S>::try_send(grant, *id).is_ok(),
        }
    }

    /// The call the silo awaits for the sender, if it sends one.
    const fn call(&self) -> Option<u64> {
        match self {
            Self::Request(_) => None,
            Self::Call(id, _) => Some(*id),
        }
    }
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
    draws: Draws,
    capacity: Option<usize>,
    lanes: HashMap<PeerOf<S>, Lane<S>>,
    in_flight: Option<usize>,
    landings: Landings<S>,
    flying: usize,
    room: usize,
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
    /// Places come back on `landings`, which `landing` sends to: no more
    /// places are out at once, to all peers together, than `landing` has
    /// room for, so that giving one back never finds it full. Correlation
    /// ids are taken from `draws`.
    pub(crate) fn new(
        capacity: Option<usize>,
        in_flight: Option<usize>,
        (landing, landings): (&Landing<S>, Landings<S>),
        draws: Draws,
    ) -> Self {
        Self {
            pending: HashMap::new(),
            draws,
            capacity,
            lanes: HashMap::new(),
            in_flight,
            landings,
            flying: 0,
            room: ChannelsOf::<S>::room(landing).unwrap_or(0),
        }
    }

    /// Give `waiting` a place among the requests on their way to `peer`, or
    /// queue it for one. `false` when its sender stopped waiting.
    fn board(&mut self, peer: PeerOf<S>, waiting: Waiting<S>) -> bool {
        let lane = self.lanes.entry(peer).or_insert_with(|| Lane {
            flying: 0,
            waiting: VecDeque::new(),
        });
        if self.flying >= self.room || self.in_flight.is_some_and(|most| lane.flying >= most) {
            lane.waiting.push_back(waiting);
            true
        } else if waiting.granted() {
            lane.flying += 1;
            self.flying += 1;
            true
        } else {
            false
        }
    }

    /// Give every place given back since the last turn to the next request
    /// waiting for it.
    fn absorb(&mut self) {
        while let Some(peer) = ChannelsOf::<S>::try_recv(&mut self.landings) {
            self.land(&peer);
        }
    }

    fn land(&mut self, peer: &PeerOf<S>) {
        let Some(lane) = self.lanes.get_mut(peer) else {
            return;
        };
        while let Some(waiting) = lane.waiting.pop_front() {
            if waiting.granted() {
                return;
            }
            if let Some(id) = waiting.call() {
                self.pending.remove(&id);
            }
        }
        lane.flying = lane.flying.saturating_sub(1);
        if lane.flying == 0 {
            self.lanes.remove(peer);
        }
        let full = self.flying == self.room;
        self.flying = self.flying.saturating_sub(1);
        if full {
            self.seat_elsewhere();
        }
    }

    /// Give a place that came back to a request waiting for another peer,
    /// held up only because every place was out.
    fn seat_elsewhere(&mut self) {
        let in_flight = self.in_flight;
        for lane in self.lanes.values_mut() {
            if in_flight.is_some_and(|most| lane.flying >= most) {
                continue;
            }
            while let Some(waiting) = lane.waiting.pop_front() {
                if waiting.granted() {
                    lane.flying += 1;
                    self.flying += 1;
                    return;
                }
                if let Some(id) = waiting.call() {
                    self.pending.remove(&id);
                }
            }
        }
        self.lanes
            .retain(|_, lane| lane.flying > 0 || !lane.waiting.is_empty());
    }

    /// A correlation id no awaited call has: the next draw, drawn again
    /// while it is taken, since distinct draws may still hash alike.
    fn mint(&mut self) -> u64 {
        loop {
            let id = self.draws.draw();
            if !self.pending.contains_key(&id) {
                return id;
            }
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
        let id = self.mint();
        let waiting = Waiting::Call(id, grant);
        let awaited = match peer {
            Some(peer) => self.board(peer, waiting),
            None => waiting.granted(),
        };
        if awaited {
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
                self.absorb();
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
                self.absorb();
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
                Board { peer, grant }: Board<S>,
                _: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb();
                let _waiting = self.board(peer, Waiting::Request(grant));
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<Landed, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                Landed: Landed,
                _: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb();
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
                self.absorb();
                self.forget(cx.silo(), msg);
                ready(Ok(()))
            }
        }
    };
}

handlers!(LocalHandle, [], []);
handlers!(Handle, [+ Send], [Self: Send,]);

#[cfg(test)]
mod tests {
    use alloc::boxed::Box;
    use alloc::vec::Vec;
    use core::future::Future;
    use core::future::Pending;
    use core::future::pending;
    use core::task::Context;
    use core::task::Poll;
    use core::time::Duration;

    use tokio::sync::mpsc;

    use super::Calls;
    use super::Expect;
    use crate::binding::Binding;
    use crate::binding::Capacity;
    use crate::binding::Channels;
    use crate::binding::Silo;
    use crate::cluster::Cluster;
    use crate::cluster::Standalone;
    use crate::config::SiloConfig;
    use crate::host::ChannelsOf;
    use crate::seed::Domain;
    use crate::seed::Seed;

    const SEED: Seed = Seed::from_bytes([7; 16]);
    const PEER: u8 = 2;

    /// Channels over tokio's, which need no runtime.
    struct Wires;

    async fn reserve<T>(sender: &mpsc::Sender<T>) -> Option<mpsc::Permit<'_, T>> {
        sender.reserve().await.ok()
    }

    impl Channels for Wires {
        type Sender<T: 'static> = mpsc::Sender<T>;
        type Receiver<T: 'static> = mpsc::Receiver<T>;
        type Permit<'a, T: 'static> = mpsc::Permit<'a, T>;

        fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
            mpsc::channel(capacity.limit().unwrap_or(1 << 16))
        }

        fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
            sender.try_send(value).map_err(|error| match error {
                mpsc::error::TrySendError::Full(value)
                | mpsc::error::TrySendError::Closed(value) => value,
            })
        }

        fn reserve<T: 'static>(
            sender: &Self::Sender<T>,
        ) -> impl Future<Output = Option<Self::Permit<'_, T>>> {
            reserve(sender)
        }

        fn try_reserve<T: 'static>(sender: &Self::Sender<T>) -> Option<Self::Permit<'_, T>> {
            sender.try_reserve().ok()
        }

        fn send<T: 'static>(permit: Self::Permit<'_, T>, value: T) {
            permit.send(value);
        }

        fn close<T: 'static>(receiver: &mut Self::Receiver<T>) {
            receiver.close();
        }

        fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
            (!sender.is_closed()).then(|| sender.capacity())
        }

        fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
            receiver.try_recv().ok()
        }

        fn poll_recv<T: 'static>(
            receiver: &mut Self::Receiver<T>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<T>> {
            receiver.poll_recv(cx)
        }
    }

    /// A binding whose clock stands still at its origin.
    struct Still;

    impl Binding for Still {
        type Channels = Wires;
        type Sleep = Pending<()>;

        fn now(&self) -> Duration {
            Duration::ZERO
        }

        fn sleep(&self, _: Duration) -> Pending<()> {
            pending()
        }
    }

    struct Wire;

    impl Cluster for Wire {
        type Codec = Standalone;
        type Buffer = Vec<u8>;
        type Peer = u8;
    }

    struct Probe {
        binding: Still,
        config: SiloConfig,
    }

    impl Silo for Probe {
        type Binding = Still;
        type Cluster = Wire;

        fn binding(&self) -> &Still {
            &self.binding
        }

        fn config(&self) -> &SiloConfig {
            &self.config
        }
    }

    type Granted = <ChannelsOf<Probe> as Channels>::Receiver<u64>;

    /// A silo to run the calls grain's turns on, and the grain, which lets
    /// one call at a time travel to each peer.
    fn calls() -> (&'static Probe, Calls<Probe>) {
        let silo = Box::leak(Box::new(Probe {
            binding: Still,
            config: SiloConfig::default(),
        }));
        let (landing, landings) = ChannelsOf::<Probe>::channel(Capacity::Unbounded);
        let calls = Calls::new(
            None,
            Some(1),
            (&landing, landings),
            SEED.draws(Domain::CallId),
        );
        (silo, calls)
    }

    /// Register a call to `peer`, or to no peer in particular, and hand
    /// back where its grant arrives.
    fn expect(calls: &mut Calls<Probe>, silo: &'static Probe, peer: Option<u8>) -> Granted {
        let (reply, _replies) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        calls.expect(
            silo,
            Expect {
                reply,
                decode: |_, _| None,
                until: Duration::MAX,
                peer,
                grant,
            },
        );
        granted
    }

    fn granted(granted: &mut Granted) -> Option<u64> {
        ChannelsOf::<Probe>::try_recv(granted)
    }

    #[test]
    fn call_ids_are_the_seeds_draws_in_order() {
        let (silo, mut calls) = calls();
        let ids: Vec<u64> = (0..3)
            .map(|_| granted(&mut expect(&mut calls, silo, None)).unwrap())
            .collect();
        let mut draws = SEED.draws(Domain::CallId);
        let expected: Vec<u64> = (0..3).map(|_| draws.draw()).collect();
        assert_eq!(ids, expected);
        assert!(ids.iter().all(|id| calls.pending.contains_key(id)));
    }

    #[test]
    fn an_id_already_awaited_is_drawn_again() {
        let (silo, mut calls) = calls();
        let first = granted(&mut expect(&mut calls, silo, None)).unwrap();
        calls.draws = SEED.draws(Domain::CallId);
        let second = granted(&mut expect(&mut calls, silo, None)).unwrap();
        assert_ne!(first, second);
        assert_eq!(calls.pending.len(), 2);
    }

    #[test]
    fn a_caller_gone_before_its_grant_is_not_awaited() {
        let (silo, mut calls) = calls();
        let (reply, _replies) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        drop(granted);
        calls.expect(
            silo,
            Expect {
                reply,
                decode: |_, _| None,
                until: Duration::MAX,
                peer: None,
                grant,
            },
        );
        assert!(calls.pending.is_empty());
    }

    #[test]
    fn a_caller_that_gave_up_waiting_for_a_place_is_no_longer_awaited() {
        let (silo, mut calls) = calls();
        let first = granted(&mut expect(&mut calls, silo, Some(PEER))).unwrap();
        let mut queued = expect(&mut calls, silo, Some(PEER));
        assert_eq!(granted(&mut queued), None, "one call at a time travels");
        assert_eq!(calls.pending.len(), 2);
        drop(queued);
        calls.land(&PEER);
        assert_eq!(calls.pending.keys().copied().collect::<Vec<_>>(), [first]);
    }
}
