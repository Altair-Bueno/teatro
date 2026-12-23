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
use teatro::system::SpawnApi;

use super::BufferOf;
use super::Decoder;
use super::PeerOf;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::binding::SpawnLocal;
use crate::context::Cx;
use crate::host::ChannelsOf;
use crate::host::Reply;
use crate::host::ReplySender;
use crate::host::Teller;
use crate::spawner::try_spawn_detached;

/// The calls a silo awaits from other silos, and the requests on their way
/// to each peer: callers register each call before its frame leaves, and
/// the silo's ingress files each reply here; senders of one-way requests and
/// of outcomes take a place among the requests in flight to a peer before
/// their frame leaves, and links give it back once the peer took the frame or
/// did not.
///
/// Places come back through two channels, one for those of requests and one for
/// those of outcomes, so that neither takes room from the other. The grain
/// reads both before every turn, and each holds every place of its kind the
/// grain hands out, so that no full mailbox drops one; a [`Landed`] wakes the
/// grain to read them.
///
/// Calls and their replies go through the same mailbox, so a call is always
/// registered before its reply arrives. A peer wrote the reply, so a task of
/// its own decodes it: a codec that panics there costs one caller its reply,
/// not the silo this grain. Only when neither the executor nor the silo's
/// spawner has room for that task does the grain decode it in its turn.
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

/// A request, or the outcome of one, asks for a place among those on their
/// way to `peer`, as `load` says, which it keeps until that is given back:
/// `grant` hears once it has it. A sender that stops waiting closes `grant`,
/// and one that was granted a place it does not use gives it back.
#[derive(Message)]
#[message(name = "_teatro.calls.board", reply = ())]
pub struct Board<S: Silo> {
    /// The peer it goes to.
    pub peer: PeerOf<S>,
    /// What takes the place.
    pub load: Load,
    /// Where the place is granted.
    pub grant: ReplySender<S>,
}

/// What takes a place on the way to a peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Load {
    /// A one-way request, which waits until fewer than the silo allows are on
    /// their way to its peer.
    Request,
    /// The outcome of a request, which counts apart from requests. It waits
    /// only while as many places of outcomes are out as can come back.
    Outcome,
    /// The outcome that the peer's answer to a request brought. It takes over
    /// the place of that request, which then counts as an outcome's. While it
    /// waits as any [`Outcome`](Self::Outcome) does, the request keeps its
    /// place.
    Brought,
}

impl<S: Silo> fmt::Debug for Board<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Board")
            .field("peer", &self.peer)
            .field("load", &self.load)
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

/// A place that is out.
#[derive(Debug, Clone)]
pub(crate) struct Berth<P> {
    /// The peer what holds it goes to, or came from.
    pub(crate) peer: P,
    /// Whether an outcome holds it, rather than a request.
    pub(crate) outcome: bool,
}

/// A place given back, with whether what held it came back to the silo's
/// ingress.
type Returned<S> = (Berth<PeerOf<S>>, bool);

/// Where places come back to the calls grain.
pub(crate) struct Landing<S: Silo> {
    requests: <ChannelsOf<S> as Channels>::Sender<Returned<S>>,
    outcomes: <ChannelsOf<S> as Channels>::Sender<Returned<S>>,
}

impl<S: Silo> Landing<S> {
    /// A channel of `capacity` for the places of requests and another for those
    /// of outcomes, and what the calls grain needs of each, in that order.
    pub(crate) fn open(capacity: Capacity) -> (Self, [Places<S>; 2]) {
        let (requests, for_requests) = Places::open(capacity);
        let (outcomes, for_outcomes) = Places::open(capacity);
        (Self { requests, outcomes }, [for_requests, for_outcomes])
    }

    /// Give back the place `berth`; whether the calls grain is there to take
    /// it.
    pub(crate) fn give_back(&self, berth: Berth<PeerOf<S>>, returned: bool) -> bool {
        let landing = if berth.outcome {
            &self.outcomes
        } else {
            &self.requests
        };
        ChannelsOf::<S>::try_send(landing, (berth, returned)).is_ok()
    }
}

/// The places of requests, or those of outcomes, to all peers together. No
/// more are out than their channel has room for, so that giving one back never
/// finds it full.
pub(crate) struct Places<S: Silo> {
    landings: <ChannelsOf<S> as Channels>::Receiver<Returned<S>>,
    out: usize,
    room: usize,
}

impl<S: Silo> Places<S> {
    fn open(capacity: Capacity) -> (<ChannelsOf<S> as Channels>::Sender<Returned<S>>, Self) {
        let (landing, landings) = ChannelsOf::<S>::channel(capacity);
        let room = ChannelsOf::<S>::room(&landing).unwrap_or(0);
        let places = Self {
            landings,
            out: 0,
            room,
        };
        (landing, places)
    }

    const fn all_out(&self) -> bool {
        self.out >= self.room
    }
}

/// A drain waiting for the requests on their way to `peers`.
struct Sounding<S: Silo> {
    peers: Vec<PeerOf<S>>,
    told: Teller<S>,
}

/// The requests on their way to one peer, and the senders waiting for a
/// place among them.
struct Lane<S: Silo> {
    /// How many places requests hold, which the silo bounds.
    requests: usize,
    /// How many places outcomes hold.
    outcomes: usize,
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
    /// The outcomes waiting for a place, as every one is out: the peer each
    /// goes to or came from, whether it was brought, and where its place is
    /// granted.
    waiting: VecDeque<(PeerOf<S>, bool, ReplySender<S>)>,
    in_flight: Option<usize>,
    requests: Places<S>,
    outcomes: Places<S>,
    /// How many requests came back to the silo's ingress so far.
    returned: usize,
    soundings: Vec<Sounding<S>>,
}

impl<S: Silo> Lane<S> {
    const fn new() -> Self {
        Self {
            requests: 0,
            outcomes: 0,
            waiting: VecDeque::new(),
        }
    }

    /// How many places are out, which drains wait for.
    const fn flying(&self) -> usize {
        self.requests + self.outcomes
    }

    /// Give a place to the next request waiting, unless requests hold `most`
    /// already; whether one took it.
    fn seat(&mut self, most: Option<usize>) -> bool {
        if most.is_some_and(|most| self.requests >= most) {
            return false;
        }
        while let Some(grant) = self.waiting.pop_front() {
            if Calls::<S>::granted(&grant) {
                self.requests += 1;
                return true;
            }
        }
        false
    }

    fn is_empty(&self) -> bool {
        self.flying() == 0 && self.waiting.is_empty()
    }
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
    /// `requests` and `outcomes` are the places of each kind. Correlation ids
    /// count up from 0.
    pub(crate) fn new(
        capacity: Option<usize>,
        in_flight: Option<usize>,
        [requests, outcomes]: [Places<S>; 2],
    ) -> Self {
        Self {
            pending: HashMap::new(),
            next: 0,
            capacity,
            lanes: HashMap::new(),
            waiting: VecDeque::new(),
            in_flight,
            requests,
            outcomes,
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
    fn board(&mut self, Board { peer, load, grant }: Board<S>) {
        if load != Load::Request {
            self.waiting.push_back((peer, load == Load::Brought, grant));
            self.seat_outcomes();
            return;
        }
        let lane = self.lanes.entry(peer).or_insert_with(Lane::new);
        if self.requests.all_out() || self.in_flight.is_some_and(|most| lane.requests >= most) {
            lane.waiting.push_back(grant);
        } else if Self::granted(&grant) {
            lane.requests += 1;
            self.requests.out += 1;
        }
    }

    /// Give the outcomes waiting a place, while not all of theirs are out. One
    /// that was brought takes over the place of its request in the same step,
    /// so that a drain sees one of the two all the while, and lets the next
    /// request leave.
    fn seat_outcomes(&mut self) {
        while !self.outcomes.all_out()
            && let Some((peer, brought, grant)) = self.waiting.pop_front()
        {
            let held = self.lanes.get(&peer).map_or(0, |lane| lane.requests);
            if (brought && held == 0) || !Self::granted(&grant) {
                continue;
            }
            self.outcomes.out += 1;
            if !brought {
                self.lanes.entry(peer).or_insert_with(Lane::new).outcomes += 1;
            } else if let Some(lane) = self.lanes.get_mut(&peer) {
                lane.requests -= 1;
                lane.outcomes += 1;
                self.seat_request(&peer);
            }
        }
    }

    /// A request to `peer` no longer holds its place: give it to the next
    /// request waiting for `peer`, or for another when it was held up only
    /// because every place was out.
    fn seat_request(&mut self, peer: &PeerOf<S>) {
        let (full, most) = (self.requests.all_out(), self.in_flight);
        let next = self.lanes.get_mut(peer);
        let seated = next.is_some_and(|lane| lane.seat(most))
            || (full && self.lanes.values_mut().any(|lane| lane.seat(most)));
        if !seated {
            self.requests.out = self.requests.out.saturating_sub(1);
        }
        if full {
            self.lanes.retain(|_, lane| !lane.is_empty());
        }
    }

    /// Give every place given back since the last turn to the next request
    /// waiting for it.
    fn absorb(&mut self) {
        while let Some((berth, returned)) = ChannelsOf::<S>::try_recv(&mut self.requests.landings)
            .or_else(|| ChannelsOf::<S>::try_recv(&mut self.outcomes.landings))
        {
            self.returned = self.returned.wrapping_add(usize::from(returned));
            self.land(&berth);
        }
    }

    /// Answer a drain once every peer with requests on their way had none.
    fn sound(&mut self, Sound { told }: Sound<S>) {
        let flying = |(_, lane): &(&PeerOf<S>, &Lane<S>)| lane.flying() > 0;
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

    /// A place among those to `peer` came back: give it to the next of its kind
    /// that waits for one.
    fn land(&mut self, Berth { peer, outcome }: &Berth<PeerOf<S>>) {
        let Some(lane) = self.lanes.get_mut(peer) else {
            return;
        };
        let held = if *outcome {
            &mut lane.outcomes
        } else {
            &mut lane.requests
        };
        if *held == 0 {
            return;
        }
        *held -= 1;
        if *outcome {
            self.outcomes.out = self.outcomes.out.saturating_sub(1);
            self.seat_outcomes();
        } else {
            self.seat_request(peer);
        }
        if self.lanes.get(peer).is_some_and(Lane::is_empty) {
            self.lanes.remove(peer);
        }
        if self.lanes.get(peer).is_none_or(|lane| lane.flying() == 0) {
            self.calm(peer);
        }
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

    /// Take the call out of those awaited. Its caller hears at once why it
    /// has no reply; an encoded reply is left for the future returned to
    /// decode and hand on. When that future panics or never runs, the way to
    /// the caller is dropped with it, which the caller hears as
    /// [`CallError::NoReply`].
    fn answer(
        &mut self,
        silo: &'static S,
        Answer { id, reply }: Answer<BufferOf<S>>,
    ) -> Option<impl Future<Output = ()> + use<S>> {
        self.expire(silo);
        let Pending {
            reply: to, decode, ..
        } = self.pending.remove(&id)?;
        match reply {
            Ok(encoded) => Some(async move {
                let outcome = silo
                    .network()
                    .and_then(|network| decode(&network.codec, encoded.as_ref()))
                    .ok_or(CallError::NoReply);
                let _caller_gone = ChannelsOf::<S>::try_send(&to, outcome);
            }),
            Err(error) => {
                let _caller_gone = ChannelsOf::<S>::try_send(&to, Err(error));
                None
            }
        }
    }

    fn forget(&mut self, silo: &'static S, Forget { id }: Forget) {
        self.expire(silo);
        self.pending.remove(&id);
    }
}

macro_rules! handlers {
    ($handle:ident, $spawn:ident :: $method:ident, $task:ty, [$($send:tt)*], [$($bounds:tt)*], [$($decoding:tt)*]) => {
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
            S: Route<SpawnApi<$task>>,
            S::Binding: $spawn,
            $($bounds)*
            $($decoding)*
        {
            fn handle(
                &mut self,
                msg: Answer<BufferOf<S>>,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb();
                let silo = cx.silo();
                let unplaced = self.answer(silo, msg).and_then(|decoding| {
                    let decoding: $task = Box::pin(decoding);
                    let refused = silo.binding().$method(decoding).err()?;
                    try_spawn_detached(silo, refused).err()
                });
                async move {
                    // Nobody has room for the task, which happens only on
                    // executors with a bounded queue, such as embassy's. The
                    // reply is decoded here rather than lost: there a panic
                    // ends everything in whichever task it happens. This
                    // waits for nothing, as decoding never does.
                    if let Some(decoding) = unplaced {
                        decoding.await;
                    }
                    Ok(())
                }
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

handlers!(LocalHandle, SpawnLocal::spawn_local, LocalTask, [], [], []);
handlers!(
    Handle,
    Spawn::spawn,
    SendTask,
    [+ Send],
    [Self: Send,],
    [S: Sync, ReplySender<S>: Send,]
);

#[cfg(test)]
mod tests {
    use alloc::boxed::Box;
    use alloc::vec::Vec;
    use core::time::Duration;

    use super::Berth;
    use super::Board;
    use super::Calls;
    use super::Expect;
    use super::Landing;
    use super::Lane;
    use super::Load;
    use super::Sound;
    use crate::binding::Capacity;
    use crate::binding::Channels as _;
    use crate::binding::Silo;
    use crate::cluster::Cluster;
    use crate::cluster::Standalone;
    use crate::config::SiloConfig;
    use crate::host::ChannelsOf;
    use crate::host::ReplyReceiver;
    use crate::still::Still;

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
            binding: Still(Duration::ZERO),
            config: SiloConfig::default(),
        }));
        let (_, places) = Landing::open(Capacity::Unbounded);
        let calls = Calls::new(capacity, Some(1), places);
        (silo, calls)
    }

    /// A calls grain with `room` places for requests, one of them for each
    /// peer, and as many for outcomes.
    fn places(room: usize) -> Calls<Probe> {
        let (_, places) = Landing::open(Capacity::from_const(room));
        Calls::new(None, Some(1), places)
    }

    /// Ask for a place on the way to `peer`, and hand back where it is
    /// granted.
    fn board(calls: &mut Calls<Probe>, peer: u8, load: Load) -> ReplyReceiver<Probe> {
        let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        calls.board(Board { peer, load, grant });
        granted
    }

    fn granted(place: &mut ReplyReceiver<Probe>) -> bool {
        ChannelsOf::<Probe>::try_recv(place).is_some()
    }

    /// Give back the place of a request to `peer`.
    fn land(calls: &mut Calls<Probe>, peer: u8) {
        let outcome = false;
        calls.land(&Berth { peer, outcome });
    }

    /// Give back the place of an outcome on its way to `peer`.
    fn land_outcome(calls: &mut Calls<Probe>, peer: u8) {
        let outcome = true;
        calls.land(&Berth { peer, outcome });
    }

    /// How many places are out, to all peers together.
    fn flying(calls: &Calls<Probe>) -> usize {
        calls.lanes.values().map(Lane::flying).sum()
    }

    #[test]
    fn outcomes_count_apart_from_requests() {
        let mut calls = places(8);
        for _ in 0..2 {
            assert!(granted(&mut board(&mut calls, 1, Load::Outcome)));
        }
        assert!(granted(&mut board(&mut calls, 1, Load::Request)));
        let mut waiting = board(&mut calls, 1, Load::Request);
        land_outcome(&mut calls, 1);
        assert!(!granted(&mut waiting), "a request is still out");
        land(&mut calls, 1);
        assert!(granted(&mut waiting));
        land(&mut calls, 1);
        assert_eq!(flying(&calls), 1, "an outcome is still out");
        land_outcome(&mut calls, 1);
        assert_eq!((flying(&calls), calls.lanes.len()), (0, 0));
    }

    #[test]
    fn an_outcome_that_was_brought_lets_the_next_request_leave() {
        let mut calls = places(8);
        assert!(granted(&mut board(&mut calls, 1, Load::Request)));
        let mut waiting = board(&mut calls, 1, Load::Request);
        assert!(granted(&mut board(&mut calls, 1, Load::Brought)));
        assert!(granted(&mut waiting));
        assert_eq!(flying(&calls), 2, "the outcome holds a place");
        land(&mut calls, 1);
        land_outcome(&mut calls, 1);
        assert_eq!((flying(&calls), calls.lanes.len()), (0, 0));
    }

    #[test]
    fn requests_that_hold_every_place_hold_up_no_outcome() {
        let mut calls = places(2);
        for peer in [1, 2] {
            assert!(granted(&mut board(&mut calls, peer, Load::Request)));
        }
        let mut request = board(&mut calls, 3, Load::Request);
        assert!(!granted(&mut request), "every place of a request is out");
        assert!(granted(&mut board(&mut calls, 1, Load::Outcome)));
        land_outcome(&mut calls, 1);
        assert!(!granted(&mut request), "it took the place of an outcome");
        land(&mut calls, 1);
        assert!(granted(&mut request));
        for peer in [2, 3] {
            land(&mut calls, peer);
        }
        assert_eq!((flying(&calls), calls.lanes.len()), (0, 0));
    }

    #[test]
    fn outcomes_that_hold_every_place_hold_up_no_request() {
        let mut calls = places(2);
        for peer in [1, 2] {
            assert!(granted(&mut board(&mut calls, peer, Load::Outcome)));
        }
        let mut outcome = board(&mut calls, 3, Load::Outcome);
        assert!(!granted(&mut outcome), "every place of an outcome is out");
        assert!(granted(&mut board(&mut calls, 1, Load::Request)));
        land(&mut calls, 1);
        assert!(!granted(&mut outcome), "it took the place of a request");
        land_outcome(&mut calls, 1);
        assert!(granted(&mut outcome));
        for peer in [2, 3] {
            land_outcome(&mut calls, peer);
        }
        assert_eq!((flying(&calls), calls.lanes.len()), (0, 0));
    }

    #[test]
    fn a_single_place_of_each_kind_serves_all_peers() {
        let mut calls = places(1);
        for load in [Load::Request, Load::Outcome] {
            assert!(granted(&mut board(&mut calls, 1, load)));
        }
        let mut request = board(&mut calls, 2, Load::Request);
        let mut outcome = board(&mut calls, 2, Load::Outcome);
        land(&mut calls, 1);
        assert_eq!(
            (granted(&mut request), granted(&mut outcome)),
            (true, false)
        );
        land_outcome(&mut calls, 1);
        assert!(granted(&mut outcome));
    }

    /// Until an outcome has a place, the request that brought it keeps its
    /// own, so that a drain sees one of the two all the while.
    #[test]
    fn an_outcome_that_was_brought_waits_for_a_place_on_that_of_its_request() {
        let mut calls = places(1);
        assert!(granted(&mut board(&mut calls, 1, Load::Request)));
        assert!(granted(&mut board(&mut calls, 2, Load::Outcome)));
        let mut brought = board(&mut calls, 1, Load::Brought);
        let mut request = board(&mut calls, 3, Load::Request);
        let (told, mut tells) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        calls.sound(Sound { told });
        assert_eq!(
            (granted(&mut brought), granted(&mut request)),
            (false, false)
        );
        land_outcome(&mut calls, 2);
        assert_eq!((granted(&mut brought), granted(&mut request)), (true, true));
        assert_eq!(ChannelsOf::<Probe>::try_recv(&mut tells), None);
        land_outcome(&mut calls, 1);
        assert_eq!(ChannelsOf::<Probe>::try_recv(&mut tells), Some(0));
        land(&mut calls, 3);
        assert_eq!((flying(&calls), calls.lanes.len()), (0, 0));
    }

    #[test]
    fn a_request_whose_outcome_stopped_waiting_gives_its_own_place_back() {
        let mut calls = places(1);
        assert!(granted(&mut board(&mut calls, 1, Load::Request)));
        assert!(granted(&mut board(&mut calls, 2, Load::Outcome)));
        drop(board(&mut calls, 1, Load::Brought));
        land(&mut calls, 1);
        land_outcome(&mut calls, 2);
        assert_eq!((flying(&calls), calls.lanes.len()), (0, 0));
        for load in [Load::Request, Load::Outcome] {
            assert!(granted(&mut board(&mut calls, 1, load)));
        }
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
