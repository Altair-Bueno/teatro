use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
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
use crate::host::Reply;
use crate::host::ReplySender;
use crate::host::Teller;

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
    #[accepts]
    #[local]
    fn sound(_: Sound<S>);
}

/// A call is about to leave: its reply, decoded with `decode`, goes to
/// `reply`, unless it arrives after `until`. Answered with the call's
/// correlation id, the next value of the silo's counter that no awaited
/// call has, once the silo awaits the call; with `None` when the silo
/// awaits too many calls already: that call must not leave. Calls take no
/// place among the requests on their way to their peer.
///
/// A correlation id is unique among the calls its silo awaits, and only
/// there: peers echo it back to the incarnation of the silo that sent the
/// call, and links never hand a frame for an earlier incarnation to a
/// later one.
#[derive(Message)]
#[message(name = "_teatro.calls.expect", reply = Option<u64>)]
pub struct Expect<S: Silo> {
    /// Where the reply goes.
    pub reply: ReplySender<S>,
    /// Reads the reply.
    pub decode: Decoder<S>,
    /// When the caller stops waiting.
    pub until: Duration,
}

impl<S: Silo> fmt::Debug for Expect<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Expect")
            .field("until", &self.until)
            .finish_non_exhaustive()
    }
}

/// What became of call `id`: the encoding of its reply, or why it has
/// none.
#[derive(Debug, Message)]
#[message(name = "_teatro.calls.answer", reply = (), bounds(B: 'static))]
pub struct Answer<B> {
    /// Correlation id of the call.
    pub id: u64,
    /// The encoded reply, or why there is none.
    pub reply: Result<B, CallError>,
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

/// A drain asks what is still on its way: once every peer that requests are
/// on their way to now had none for a moment, `told` hears how many requests
/// ever came back to the silo's ingress, to be sent again or reported lost.
/// When that is no more than before, and the ingress has handed on what it
/// had in between, nothing the drain asked about is on its way any more.
#[derive(Message)]
#[message(name = "_teatro.calls.sound", reply = ())]
pub struct Sound<S: Silo> {
    /// Where the count goes.
    pub told: Teller<S>,
}

impl<S: Silo> fmt::Debug for Sound<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sound")
    }
}

/// Where places come back to the calls grain, each as the peer its request
/// went to, and whether that request came back to the silo's ingress.
pub(crate) type Landing<S> = <ChannelsOf<S> as Channels>::Sender<(PeerOf<S>, bool)>;

/// Where the calls grain reads the places given back.
pub(crate) type Landings<S> = <ChannelsOf<S> as Channels>::Receiver<(PeerOf<S>, bool)>;

/// A drain waiting for the requests on their way to `peers`.
struct Sounding<S: Silo> {
    peers: Vec<PeerOf<S>>,
    told: Teller<S>,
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
    next: u64,
    capacity: Option<usize>,
    lanes: HashMap<PeerOf<S>, Lane<S>>,
    in_flight: Option<usize>,
    landings: Landings<S>,
    flying: usize,
    room: usize,
    /// How many requests came back to the silo's ingress so far.
    returned: usize,
    soundings: Vec<Sounding<S>>,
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
    /// ids count up from 0.
    pub(crate) fn new(
        capacity: Option<usize>,
        in_flight: Option<usize>,
        (landing, landings): (&Landing<S>, Landings<S>),
    ) -> Self {
        Self {
            pending: HashMap::new(),
            next: 0,
            capacity,
            lanes: HashMap::new(),
            in_flight,
            landings,
            flying: 0,
            room: ChannelsOf::<S>::room(landing).unwrap_or(0),
            returned: 0,
            soundings: Vec::new(),
        }
    }

    /// Give a place to `grant`, unless its sender stopped waiting.
    fn granted(grant: &ReplySender<S>) -> bool {
        ChannelsOf::<S>::try_send(grant, Ok(Reply(Box::new(())))).is_ok()
    }

    /// Give `grant` a place among the requests on their way to `peer`, or
    /// queue it for one.
    fn board(&mut self, Board { peer, grant }: Board<S>) {
        let lane = self.lanes.entry(peer).or_insert_with(|| Lane {
            flying: 0,
            waiting: VecDeque::new(),
        });
        if self.flying >= self.room || self.in_flight.is_some_and(|most| lane.flying >= most) {
            lane.waiting.push_back(grant);
        } else if Self::granted(&grant) {
            lane.flying += 1;
            self.flying += 1;
        }
    }

    /// Give every place given back since the last turn to the next request
    /// waiting for it.
    fn absorb(&mut self) {
        while let Some((peer, returned)) = ChannelsOf::<S>::try_recv(&mut self.landings) {
            self.returned = self.returned.wrapping_add(usize::from(returned));
            self.land(&peer);
        }
    }

    /// Answer a drain once every peer with requests on their way had none.
    fn sound(&mut self, Sound { told }: Sound<S>) {
        let flying = |(_, lane): &(&PeerOf<S>, &Lane<S>)| lane.flying > 0;
        let peers = self.lanes.iter().filter(flying);
        let peers = peers.map(|(peer, _)| peer.clone()).collect();
        self.soundings.push(Sounding { peers, told });
        self.answer_soundings();
    }

    /// Nothing is on its way to `peer` right now: let the drains know.
    fn calm(&mut self, peer: &PeerOf<S>) {
        for sounding in &mut self.soundings {
            sounding.peers.retain(|other| other != peer);
        }
        self.answer_soundings();
    }

    fn answer_soundings(&mut self) {
        let returned = self.returned;
        self.soundings.retain(|sounding| {
            let waits = !sounding.peers.is_empty();
            if !waits {
                let _drain_gone = ChannelsOf::<S>::try_send(&sounding.told, returned);
            }
            waits
        });
    }

    fn land(&mut self, peer: &PeerOf<S>) {
        let Some(lane) = self.lanes.get_mut(peer) else {
            return;
        };
        while let Some(grant) = lane.waiting.pop_front() {
            if Self::granted(&grant) {
                return;
            }
        }
        lane.flying = lane.flying.saturating_sub(1);
        if lane.flying == 0 {
            self.lanes.remove(peer);
            self.calm(peer);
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
            while let Some(grant) = lane.waiting.pop_front() {
                if Self::granted(&grant) {
                    lane.flying += 1;
                    self.flying += 1;
                    return;
                }
            }
        }
        self.lanes
            .retain(|_, lane| lane.flying > 0 || !lane.waiting.is_empty());
    }

    /// A correlation id no awaited call has: the next value of the counter,
    /// which wraps around, skipping any still awaited. Fewer calls than
    /// there are values are ever awaited, so one is always free.
    fn mint(&mut self) -> u64 {
        loop {
            let id = self.next;
            self.next = self.next.wrapping_add(1);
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
        }: Expect<S>,
    ) -> Option<u64> {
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
            return None;
        }
        let id = self.mint();
        self.pending.insert(
            id,
            Pending {
                reply,
                decode,
                until,
            },
        );
        Some(id)
    }

    fn answer(&mut self, silo: &'static S, Answer { id, reply }: Answer<BufferOf<S>>) {
        self.expire(silo);
        let Some(pending) = self.pending.remove(&id) else {
            return;
        };
        let outcome = reply.and_then(|reply| {
            silo.network()
                .and_then(|network| (pending.decode)(&network.codec, reply.as_ref()))
                .ok_or(CallError::NoReply)
        });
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
            ) -> impl Future<Output = Result<Option<u64>, Infallible>> $($send)* {
                self.absorb();
                ready(Ok(self.expect(cx.silo(), msg)))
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
                msg: Board<S>,
                _: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb();
                self.board(msg);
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

        impl<S: Silo> $handle<Sound<S>, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: Sound<S>,
                _: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb();
                self.sound(msg);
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

    /// A silo to run the calls grain's turns on, and the grain, which
    /// awaits at most `capacity` calls at once.
    fn calls(capacity: Option<usize>) -> (&'static Probe, Calls<Probe>) {
        let silo = Box::leak(Box::new(Probe {
            binding: Still,
            config: SiloConfig::default(),
        }));
        let (landing, landings) = ChannelsOf::<Probe>::channel(Capacity::Unbounded);
        let calls = Calls::new(capacity, Some(1), (&landing, landings));
        (silo, calls)
    }

    /// Register a call, and hand back its correlation id, if the grain
    /// awaits it.
    fn expect(calls: &mut Calls<Probe>, silo: &'static Probe) -> Option<u64> {
        let (reply, _replies) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        calls.expect(
            silo,
            Expect {
                reply,
                decode: |_, _| None,
                until: Duration::MAX,
            },
        )
    }

    #[test]
    fn call_ids_count_up() {
        let (silo, mut calls) = calls(None);
        let ids: Vec<Option<u64>> = (0..3).map(|_| expect(&mut calls, silo)).collect();
        assert_eq!(ids, [Some(0), Some(1), Some(2)]);
        assert!(
            ids.iter()
                .flatten()
                .all(|id| calls.pending.contains_key(id))
        );
    }

    #[test]
    fn an_id_still_awaited_is_skipped() {
        let (silo, mut calls) = calls(None);
        assert_eq!(expect(&mut calls, silo), Some(0));
        calls.next = 0;
        assert_eq!(expect(&mut calls, silo), Some(1));
        assert_eq!(calls.pending.len(), 2);
    }

    #[test]
    fn the_counter_wraps_around_past_ids_still_awaited() {
        let (silo, mut calls) = calls(None);
        assert_eq!(expect(&mut calls, silo), Some(0));
        calls.next = u64::MAX;
        assert_eq!(expect(&mut calls, silo), Some(u64::MAX));
        assert_eq!(expect(&mut calls, silo), Some(1));
        assert_eq!(calls.pending.len(), 3);
    }

    #[test]
    fn calls_beyond_the_capacity_get_no_id() {
        let (silo, mut calls) = calls(Some(1));
        assert_eq!(expect(&mut calls, silo), Some(0));
        assert_eq!(expect(&mut calls, silo), None);
        assert_eq!(calls.pending.len(), 1);
    }
}
