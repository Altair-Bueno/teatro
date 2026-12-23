mod messages;
mod places;
mod queues;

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
use teatro::Pinned;
use teatro::system::CallId;
use teatro::system::SpawnApi;

pub use self::messages::Abandoned;
pub use self::messages::Answer;
pub use self::messages::Board;
pub use self::messages::CallsApi;
pub use self::messages::Expect;
pub use self::messages::Forget;
pub use self::messages::GivenBack;
pub use self::messages::Landed;
pub use self::messages::Load;
pub use self::messages::Sort;
pub use self::messages::Sound;
pub use self::messages::TimeOut;
pub(crate) use self::places::Berth;
pub(crate) use self::places::Landing;
use self::places::Places;
use self::places::Turns;
pub use self::queues::Callee;
pub(crate) use self::queues::Departure;
pub(crate) use self::queues::Freed;
pub(crate) use self::queues::Queues;
pub(crate) use self::queues::Waits;
use super::BufferOf;
use super::Decoder;
use super::PeerOf;
use crate::binding::Binding as _;
use crate::binding::Channels as _;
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

/// A drain waiting for the requests on their way to `peers`, and for the
/// calls `offered` to full grains.
struct Sounding<S: Silo> {
    peers: Vec<PeerOf<S>>,
    offered: Vec<CallId<PeerOf<S>>>,
    told: Teller<S>,
}

/// The requests on their way to one peer, and the one-way messages waiting for
/// a place among them, each with its place in the order of all.
struct Lane<S: Silo> {
    /// How many places requests hold, which the silo bounds.
    requests: usize,
    /// How many places outcomes hold.
    outcomes: usize,
    waiting: VecDeque<(u64, Expect<S>)>,
}

struct Pending<S: Silo> {
    reply: ReplySender<S>,
    decode: Decoder<S>,
    until: Duration,
    /// Its place in the order in which the queues serve calls.
    order: u64,
    /// Whether nothing but this silo has the call, as it came back and did not
    /// leave again.
    waiting: bool,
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
    /// How many requests came back to the silo so far.
    returned: usize,
    soundings: Vec<Sounding<S>>,
    queues: Queues<S>,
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

    /// Whether requests hold as many places as they may, which is `most`.
    fn is_full(&self, most: Option<usize>) -> bool {
        most.is_some_and(|most| self.requests >= most)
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
        queues: Queues<S>,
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
            queues,
        }
    }

    /// Give a place to the outcome behind `grant`, unless it stopped waiting.
    fn granted(grant: &ReplySender<S>) -> bool {
        ChannelsOf::<S>::try_send(grant, Ok(Reply(Box::new(())))).is_ok()
    }

    /// Give an outcome a place, or queue it for one.
    fn board(&mut self, now: Duration, Board { peer, load, grant }: Board<S>) {
        self.waiting.push_back((peer, load == Load::Brought, grant));
        self.seat_outcomes(now);
    }

    /// Give a one-way message without a turn a place among the requests on
    /// their way to `peer`, or have it wait for one, with its place in the
    /// `order` of all.
    fn embark(&mut self, expect: Expect<S>, peer: &PeerOf<S>, order: u64) {
        let (all_out, most) = (self.requests.all_out(), self.in_flight);
        let lane = self.lanes.entry(peer.clone()).or_insert_with(Lane::new);
        if all_out || lane.is_full(most) {
            if Self::must_wait(&expect.grant) {
                let at = lane.waiting.partition_point(|(other, _)| *other < order);
                lane.waiting.insert(at, (order, expect));
            }
        } else if self.register(expect, order, None, false).is_some() {
            self.requests.out += 1;
            if let Some(lane) = self.lanes.get_mut(peer) {
                lane.requests += 1;
            }
        } else if self.lanes.get(peer).is_some_and(Lane::is_empty) {
            self.lanes.remove(peer);
        }
    }

    /// Tell a sender that it has to wait; whether it is still there.
    fn must_wait(grant: &ReplySender<S>) -> bool {
        ChannelsOf::<S>::try_send(grant, Ok(Reply(Box::new(Waits)))).is_ok()
    }

    /// Give the outcomes waiting a place, while not all of theirs are out. One
    /// that was brought takes over the place of its request in the same step,
    /// so that a drain sees one of the two all the while, and lets the next
    /// request leave.
    fn seat_outcomes(&mut self, now: Duration) {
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
                self.seat_request(now, &peer);
            }
        }
    }

    /// A request to `peer` no longer holds its place: give it to the next
    /// request waiting for `peer`, or for another when it was held up only
    /// because every place was out.
    fn seat_request(&mut self, now: Duration, peer: &PeerOf<S>) {
        let (full, most) = (self.requests.all_out(), self.in_flight);
        let mut seated = self.seat(now, peer);
        while full && !seated {
            let waits = |(_, lane): &(_, &Lane<S>)| !lane.waiting.is_empty() && !lane.is_full(most);
            let Some((other, _)) = self.lanes.iter().find(waits) else {
                break;
            };
            seated = self.seat(now, &other.clone());
        }
        if !seated {
            self.requests.out = self.requests.out.saturating_sub(1);
        }
        if full {
            self.lanes.retain(|_, lane| !lane.is_empty());
        }
    }

    /// Give a place to the next request waiting for `peer`, unless requests
    /// hold as many as they may; whether one took it. One whose grain has a
    /// queue by now waits there instead, at its place in the order.
    fn seat(&mut self, now: Duration, peer: &PeerOf<S>) -> bool {
        let most = self.in_flight;
        while let Some(lane) = self.lanes.get_mut(peer).filter(|lane| !lane.is_full(most))
            && let Some((order, expect)) = lane.waiting.pop_front()
        {
            if expect.queues && self.queues.has(&expect.to) {
                self.wait_in_line(now, expect, order, true);
            } else if self.register(expect, order, None, false).is_some() {
                if let Some(lane) = self.lanes.get_mut(peer) {
                    lane.requests += 1;
                }
                return true;
            }
        }
        false
    }

    /// Give every place given back since the last turn to the next request
    /// waiting for it, and go on with the queues.
    fn absorb(&mut self, silo: &'static S) {
        let now = silo.binding().now();
        self.absorb_places(now);
        self.catch_up(now);
    }

    fn absorb_places(&mut self, now: Duration) {
        while let Some((berth, returned)) = ChannelsOf::<S>::try_recv(&mut self.requests.landings)
            .or_else(|| ChannelsOf::<S>::try_recv(&mut self.outcomes.landings))
        {
            self.returned = self.returned.wrapping_add(usize::from(returned));
            self.land(now, &berth);
        }
    }

    /// Answer a drain once every peer with requests on their way had none.
    fn sound(&mut self, Sound { told }: Sound<S>) {
        let flying = |(_, lane): &(&PeerOf<S>, &Lane<S>)| lane.flying() > 0;
        let peers = self.lanes.iter().filter(flying);
        let peers = peers.map(|(peer, _)| peer.clone()).collect();
        let offered = self.queues.offered().cloned().collect();
        self.soundings.push(Sounding {
            peers,
            offered,
            told,
        });
        self.answer_soundings();
    }

    /// Nothing is on its way to `peer` right now: let the drains know.
    fn calm(&mut self, peer: &PeerOf<S>) {
        for sounding in &mut self.soundings {
            sounding.peers.retain(|other| other != peer);
        }
        self.answer_soundings();
    }

    /// The call `call` that was offered came back, arrived or was lost: let
    /// the drains know.
    fn calm_turn(&mut self, call: &CallId<PeerOf<S>>) {
        for sounding in &mut self.soundings {
            sounding.offered.retain(|other| other != call);
        }
        self.answer_soundings();
    }

    /// No word came of the call `call` that was offered, and none is awaited
    /// any more: the drains that wait for it get no answer.
    fn forsake(&mut self, call: &CallId<PeerOf<S>>) {
        self.soundings
            .retain(|sounding| !sounding.offered.contains(call));
    }

    fn answer_soundings(&mut self) {
        let returned = self.returned;
        self.soundings.retain(|sounding| {
            let waits = !(sounding.peers.is_empty() && sounding.offered.is_empty());
            if !waits {
                let _drain_gone = ChannelsOf::<S>::try_send(&sounding.told, returned);
            }
            waits
        });
    }

    /// A place among those to `peer` came back: give it to the next of its kind
    /// that waits for one.
    fn land(&mut self, now: Duration, Berth { peer, outcome }: &Berth<PeerOf<S>>) {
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
            self.seat_outcomes(now);
        } else {
            self.seat_request(now, peer);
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

    /// Await no more what was to end by `now`: the caller of a call that is
    /// waiting hears that it was refused, and that of any other nothing.
    fn expire(&mut self, now: Duration) {
        let queues = &mut self.queues;
        self.pending.retain(|&id, pending| {
            if pending.until > now {
                return true;
            }
            if pending.waiting {
                let refused = Err(CallError::Refused);
                let _caller_gone = ChannelsOf::<S>::try_send(&pending.reply, refused);
                queues.expire(id);
            }
            false
        });
    }

    fn expect(&mut self, now: Duration, expect: Expect<S>) {
        self.expire(now);
        let order = expect.place.unwrap_or_else(|| self.queues.place());
        if expect.queues && self.queues.has(&expect.to) {
            self.wait_in_line(now, expect, order, false);
            return;
        }
        match &expect.sort {
            Sort::Call { .. } => {
                self.register(expect, order, None, false);
            }
            Sort::OneWay { peer } => {
                let peer = peer.clone();
                self.embark(expect, &peer, order);
            }
        }
    }

    /// Await the reply of what is about to leave, if it is a call, unless the
    /// silo awaits too many already, and tell its sender that it may leave, on
    /// a turn of its grain's queue until `turn` if it has one, and whether it
    /// `waited` for that: how this silo knows it, unless it does not leave. It
    /// keeps its place in the `order` of all.
    fn register(
        &mut self,
        Expect {
            to,
            sort,
            until,
            grant,
            ..
        }: Expect<S>,
        order: u64,
        turn: Option<Duration>,
        waited: bool,
    ) -> Option<CallId<PeerOf<S>>> {
        let call = match sort {
            Sort::Call { reply, decode } => {
                let pending = Pending {
                    reply,
                    decode,
                    until,
                    order,
                    waiting: false,
                };
                let id = self.await_reply(pending);
                id.map(|id| CallId { origin: None, id })
            }
            Sort::OneWay { .. } => Some(self.queues.one_way(order)),
        };
        let departure = Departure {
            id: call.as_ref().map(|call| call.id),
            to,
            place: order,
            turn: turn.filter(|_| call.is_some()),
            waited,
        };
        let granted = ChannelsOf::<S>::try_send(&grant, Ok(Reply(Box::new(departure))));
        if granted.is_err() {
            if let Some(CallId { origin: None, id }) = call {
                self.pending.remove(&id);
            }
            return None;
        }
        call
    }

    fn await_reply(&mut self, pending: Pending<S>) -> Option<u64> {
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
        self.pending.insert(id, pending);
        Some(id)
    }

    /// Take the call out of those awaited. Its caller hears at once why it
    /// has no reply; an encoded reply is left for the future returned to
    /// decode and hand on. When that future panics or never runs, the way to
    /// the caller is dropped with it, which the caller hears as
    /// [`CallError::NoReply`]. A call answered while it was waiting never
    /// leaves again.
    fn answer(
        &mut self,
        silo: &'static S,
        Answer { id, reply }: Answer<BufferOf<S>>,
    ) -> Option<impl Future<Output = ()> + use<S>> {
        self.expire(silo.binding().now());
        let Pending {
            reply: to,
            decode,
            waiting,
            ..
        } = self.pending.remove(&id)?;
        if waiting {
            self.let_go(id);
        }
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

    fn forget(&mut self, now: Duration, Forget { id }: Forget) {
        self.expire(now);
        if self.pending.remove(&id).is_some_and(|call| call.waiting) {
            self.let_go(id);
        }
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
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb(cx.silo());
                self.expect(cx.silo().binding().now(), msg);
                self.plan_ahead();
                ready(Ok(()))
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
                let silo = cx.silo();
                self.absorb(silo);
                let unplaced = self.answer(silo, msg).and_then(|decoding| {
                    let decoding: $task = Box::pin(decoding);
                    let refused = silo.binding().$method(decoding).err()?;
                    try_spawn_detached(silo, refused).err()
                });
                self.plan_ahead();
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
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb(cx.silo());
                self.board(cx.silo().binding().now(), msg);
                self.plan_ahead();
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
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb(cx.silo());
                self.plan_ahead();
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
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb(cx.silo());
                self.sound(msg);
                self.plan_ahead();
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<Abandoned<S>, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                Abandoned { call }: Abandoned<S>,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb(cx.silo());
                self.abandon(&call);
                self.plan_ahead();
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
                self.absorb(cx.silo());
                self.forget(cx.silo().binding().now(), msg);
                self.plan_ahead();
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<GivenBack<S>, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: GivenBack<S>,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb(cx.silo());
                self.take_back(cx.silo().binding().now(), msg);
                self.plan_ahead();
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<TimeOut, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                TimeOut { at }: TimeOut,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.absorb(cx.silo());
                self.expire(at.max(cx.silo().binding().now()));
                self.plan_ahead();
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
pub(crate) mod tests {
    use alloc::boxed::Box;
    use alloc::vec::Vec;
    use core::num::NonZeroUsize;
    use core::time::Duration;

    use teatro::runtime::Fingerprint;

    use super::Berth;
    use super::Board;
    use super::Callee;
    use super::Calls;
    use super::Departure;
    use super::Expect;
    use super::Landing;
    use super::Lane;
    use super::Load;
    use super::Queues;
    use super::Sort;
    use super::Sound;
    use super::Waits;
    use crate::binding::Binding as _;
    use crate::binding::Capacity;
    use crate::binding::Channels as _;
    use crate::binding::Silo;
    use crate::cluster::Cluster;
    use crate::cluster::Standalone;
    use crate::config::SiloConfig;
    use crate::host::ChannelsOf;
    use crate::host::ReplyReceiver;
    use crate::still::Still;

    pub(crate) struct Wire;

    impl Cluster for Wire {
        type Codec = Standalone;
        type Buffer = Vec<u8>;
        type Peer = u8;
    }

    pub(crate) struct Probe {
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
        let calls = calls_with(capacity, Capacity::Unbounded);
        (silo, calls)
    }

    /// A calls grain with `room` places for requests, one of them for each
    /// peer, and as many for outcomes.
    fn places(room: usize) -> Calls<Probe> {
        calls_with(None, Capacity::from_const(room))
    }

    /// A calls grain that awaits at most `capacity` calls at once, its channels
    /// having `room`, and one place for each peer.
    fn calls_with(capacity: Option<usize>, room: Capacity) -> Calls<Probe> {
        let (landing, places, freed) = Landing::open(room);
        let (words, _ingress) = ChannelsOf::<Probe>::channel(room);
        let freeing = landing.turns();
        let queues = Queues::new(0, NonZeroUsize::MIN, Duration::ZERO, words, freeing, freed);
        Calls::new(capacity, Some(1), places, queues)
    }

    /// Ask for the place of an outcome on the way to `peer`, and hand back
    /// where it is granted.
    fn board(calls: &mut Calls<Probe>, peer: u8, load: Load) -> ReplyReceiver<Probe> {
        let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        calls.board(Duration::ZERO, Board { peer, load, grant });
        granted
    }

    /// Ask for the place of a one-way message to a grain on `peer`, and hand
    /// back where it is granted.
    fn request(calls: &mut Calls<Probe>, peer: u8) -> ReplyReceiver<Probe> {
        let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::from_const(2));
        let expect = Expect {
            to: grain(peer),
            queues: true,
            place: None,
            sort: Sort::OneWay { peer },
            until: Duration::MAX,
            grant,
        };
        calls.expect(Duration::ZERO, expect);
        granted
    }

    fn grain(key: u8) -> Callee<Vec<u8>> {
        Callee {
            interface: Fingerprint::from(1),
            key: Vec::from([key]),
        }
    }

    fn granted(place: &mut ReplyReceiver<Probe>) -> bool {
        core::iter::from_fn(|| ChannelsOf::<Probe>::try_recv(place))
            .flatten()
            .any(|reply| !reply.0.is::<Waits>())
    }

    /// Give back the place of a request to `peer`.
    fn land(calls: &mut Calls<Probe>, peer: u8) {
        let outcome = false;
        calls.land(Duration::ZERO, &Berth { peer, outcome });
    }

    /// Give back the place of an outcome on its way to `peer`.
    fn land_outcome(calls: &mut Calls<Probe>, peer: u8) {
        let outcome = true;
        calls.land(Duration::ZERO, &Berth { peer, outcome });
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
        assert!(granted(&mut request(&mut calls, 1)));
        let mut waiting = request(&mut calls, 1);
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
        assert!(granted(&mut request(&mut calls, 1)));
        let mut waiting = request(&mut calls, 1);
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
            assert!(granted(&mut request(&mut calls, peer)));
        }
        let mut request = request(&mut calls, 3);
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
        assert!(granted(&mut request(&mut calls, 1)));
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
        assert!(granted(&mut request(&mut calls, 1)));
        assert!(granted(&mut board(&mut calls, 1, Load::Outcome)));
        let mut request = request(&mut calls, 2);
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
        assert!(granted(&mut request(&mut calls, 1)));
        assert!(granted(&mut board(&mut calls, 2, Load::Outcome)));
        let mut brought = board(&mut calls, 1, Load::Brought);
        let mut request = request(&mut calls, 3);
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
        assert!(granted(&mut request(&mut calls, 1)));
        assert!(granted(&mut board(&mut calls, 2, Load::Outcome)));
        drop(board(&mut calls, 1, Load::Brought));
        land(&mut calls, 1);
        land_outcome(&mut calls, 2);
        assert_eq!((flying(&calls), calls.lanes.len()), (0, 0));
        assert!(granted(&mut request(&mut calls, 1)));
        assert!(granted(&mut board(&mut calls, 1, Load::Outcome)));
    }

    /// Register a call, and hand back its correlation id, if the grain
    /// awaits it.
    fn expect(calls: &mut Calls<Probe>, silo: &'static Probe) -> Option<u64> {
        let (reply, _replies) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        let (grant, mut granted) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        let expect = Expect {
            to: grain(0),
            queues: true,
            place: None,
            sort: Sort::Call {
                reply,
                decode: |_, _| None,
            },
            until: Duration::MAX,
            grant,
        };
        calls.expect(silo.binding().now(), expect);
        let departure = ChannelsOf::<Probe>::try_recv(&mut granted)?.ok()?;
        departure.0.downcast::<Departure<Vec<u8>>>().ok()?.id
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
