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
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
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
pub use self::places::InterfaceKey;
pub(crate) use self::places::Landing;
use self::places::Places;
pub(crate) use self::places::Rider;
pub use self::places::Toward;
use self::places::Turns;
pub use self::queues::Callee;
pub(crate) use self::queues::Departure;
pub(crate) use self::queues::Freed;
pub(crate) use self::queues::InLine;
pub(crate) use self::queues::Queues;
pub(crate) use self::queues::Waits;
use super::BufferOf;
use super::Decoder;
use super::PeerOf;
use crate::activation::PinnedJob;
use crate::activation::Requests;
use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::context::Cx;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::SendSilo;
use crate::flavor::Shared;
use crate::flavor::Spawns;
use crate::flavor::TaskOf;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::ChannelsOf;
use crate::host::ReceiptSender;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Teller;
use crate::part::MakesTask;
use crate::spawner::try_spawn_detached;

/// A drain waiting for the requests on their way `toward` peers, and for the
/// calls `offered` to full grains.
struct Sounding<S: Silo> {
    toward: Vec<Toward<PeerOf<S>>>,
    offered: Vec<CallId<PeerOf<S>>>,
    told: Teller<S>,
}

/// What is on its way to one peer, or by name to the grains of one interface,
/// and the one-way messages waiting for a place among the requests, each with
/// its place in the order of all.
struct Lane<S: Silo> {
    /// How many places requests hold, which the silo bounds.
    requests: usize,
    /// How many places outcomes hold.
    outcomes: usize,
    /// How many places calls sent on hold.
    sent_on: usize,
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

/// Decodes the reply to a call from another silo, and hands it on.
struct Decoding<S: Silo> {
    encoded: BufferOf<S>,
    decode: Decoder<S>,
    to: ReplySender<S>,
    silo: Waiting<S>,
}

impl<F, S: Silo> Job<F> for Decoding<S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            encoded,
            decode,
            to,
            silo,
        } = self;
        async move {
            let Some(silo) = silo.hold() else { return };
            let outcome = silo
                .network()
                .and_then(|network| decode(&network.codec, encoded.as_ref()))
                .ok_or(CallError::NoReply);
            let _caller_gone = ChannelsOf::<S>::try_send(&to, outcome);
        }
    }
}

impl<S> Makes<Decoding<S>> for Shared
where
    S: SendSilo,
    ReplySender<S>: Send,
{
    fn task(job: Decoding<S>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

/// The grain behind [`CallsApi`].
#[derive(Dispatch)]
pub struct Calls<S: Silo> {
    pending: HashMap<u64, Pending<S>>,
    next: u64,
    capacity: Option<usize>,
    lanes: HashMap<Toward<PeerOf<S>>, Lane<S>>,
    /// The outcomes waiting for a place, as every one is out: where each
    /// goes to or came from, whether it was brought, and where its place is
    /// granted.
    waiting: VecDeque<(Toward<PeerOf<S>>, bool, ReplySender<S>)>,
    /// The calls sent on that wait for a place, as every one is out.
    stranded: VecDeque<(Toward<PeerOf<S>>, ReplySender<S>)>,
    in_flight: Option<usize>,
    requests: Places<S>,
    outcomes: Places<S>,
    sent_on: Places<S>,
    /// How often something came back to the silo so far.
    returned: usize,
    soundings: Vec<Sounding<S>>,
    queues: Queues<S>,
}

impl<S: Silo> Lane<S> {
    const fn new() -> Self {
        Self {
            requests: 0,
            outcomes: 0,
            sent_on: 0,
            waiting: VecDeque::new(),
        }
    }

    /// How many places are out, which drains wait for.
    const fn flying(&self) -> usize {
        self.requests + self.outcomes + self.sent_on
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
    /// `requests`, `outcomes` and `sent_on` are the places of each kind.
    /// Correlation ids count up from 0.
    pub(crate) fn new(
        capacity: Option<usize>,
        in_flight: Option<usize>,
        [requests, outcomes, sent_on]: [Places<S>; 3],
        queues: Queues<S>,
    ) -> Self {
        Self {
            pending: HashMap::new(),
            next: 0,
            capacity,
            lanes: HashMap::new(),
            waiting: VecDeque::new(),
            stranded: VecDeque::new(),
            in_flight,
            requests,
            outcomes,
            sent_on,
            returned: 0,
            soundings: Vec::new(),
            queues,
        }
    }

    /// Give a place to what is behind `grant`, unless it stopped waiting.
    fn granted(grant: &ReplySender<S>) -> bool {
        ChannelsOf::<S>::try_send(grant, Ok(Reply(Box::new(())))).is_ok()
    }

    /// Give an outcome or a call sent on a place, or queue it for one.
    fn board(
        &mut self,
        now: Duration,
        Board {
            toward,
            load,
            grant,
        }: Board<S>,
    ) {
        match load {
            Load::Outcome | Load::Brought => {
                self.waiting
                    .push_back((toward, load == Load::Brought, grant));
                self.seat_outcomes(now);
            }
            Load::SentOn => {
                self.stranded.push_back((toward, grant));
                self.seat_sent_on();
            }
        }
    }

    /// Give the calls sent on that wait a place, while not all of theirs are
    /// out.
    fn seat_sent_on(&mut self) {
        while !self.sent_on.all_out()
            && let Some((toward, grant)) = self.stranded.pop_front()
        {
            if Self::granted(&grant) {
                self.sent_on.out += 1;
                self.lanes.entry(toward).or_insert_with(Lane::new).sent_on += 1;
            }
        }
    }

    /// Give a one-way message without a turn a place among the requests on
    /// their way to `peer`, or have it wait for one, with its place in the
    /// `order` of all. None waits to go by name: a silo that hangs may hold
    /// every place of an interface, whose other grains the directory finds.
    fn embark(&mut self, expect: Expect<S>, peer: &Toward<PeerOf<S>>, order: u64) {
        let (all_out, most) = (self.requests.all_out(), self.in_flight);
        let full = all_out || self.lanes.get(peer).is_some_and(|lane| lane.is_full(most));
        if full && matches!(peer, Toward::Name(_)) {
            return Self::turn_away(expect, order);
        }
        let lane = self.lanes.entry(peer.clone()).or_insert_with(Lane::new);
        if full {
            if Self::must_wait(&expect.grant, Waits) {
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

    /// Tell the sender of a one-way message that it cannot go by name now. The
    /// message keeps its place in the `order` of all.
    fn turn_away(Expect { to, grant, .. }: Expect<S>, order: u64) {
        let departure = Departure {
            id: Some(order),
            to,
            place: order,
            turn: None,
            waited: false,
            crowded: true,
        };
        let _sender_gone = ChannelsOf::<S>::try_send(&grant, Ok(Reply(Box::new(departure))));
    }

    /// Tell a sender that it has to wait, [`InLine`] or [for a place](Waits);
    /// whether it is still there.
    fn must_wait(grant: &ReplySender<S>, word: impl Send + 'static) -> bool {
        ChannelsOf::<S>::try_send(grant, Ok(Reply(Box::new(word)))).is_ok()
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
    fn seat_request(&mut self, now: Duration, peer: &Toward<PeerOf<S>>) {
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
    fn seat(&mut self, now: Duration, peer: &Toward<PeerOf<S>>) -> bool {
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
    fn absorb(&mut self, silo: &SiloHandle<S>) {
        let now = silo.binding().now();
        self.absorb_places(now);
        self.catch_up(now);
    }

    fn absorb_places(&mut self, now: Duration) {
        while let Some((berth, returned)) = ChannelsOf::<S>::try_recv(&mut self.requests.landings)
            .or_else(|| ChannelsOf::<S>::try_recv(&mut self.outcomes.landings))
            .or_else(|| ChannelsOf::<S>::try_recv(&mut self.sent_on.landings))
        {
            self.returned = self.returned.wrapping_add(usize::from(returned));
            self.land(now, &berth);
        }
    }

    /// Answer a drain once every peer with places out had none.
    fn sound(&mut self, Sound { told }: Sound<S>) {
        let flying = |(_, lane): &(&Toward<PeerOf<S>>, &Lane<S>)| lane.flying() > 0;
        let lanes = self.lanes.iter().filter(flying);
        let toward = lanes.map(|(toward, _)| toward.clone()).collect();
        let offered = self.queues.offered().cloned().collect();
        self.soundings.push(Sounding {
            toward,
            offered,
            told,
        });
        self.answer_soundings();
    }

    /// Nothing is on its way to `peer` right now: let the drains know.
    fn calm(&mut self, peer: &Toward<PeerOf<S>>) {
        for sounding in &mut self.soundings {
            sounding.toward.retain(|other| other != peer);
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
            let waits = !(sounding.toward.is_empty() && sounding.offered.is_empty());
            if !waits {
                let _drain_gone = ChannelsOf::<S>::try_send(&sounding.told, returned);
            }
            waits
        });
    }

    /// A place among those to `peer` came back: give it to the next of its kind
    /// that waits for one.
    fn land(
        &mut self,
        now: Duration,
        Berth {
            toward: peer,
            rider,
        }: &Berth<PeerOf<S>>,
    ) {
        let Some(lane) = self.lanes.get_mut(peer) else {
            return;
        };
        let held = match rider {
            Rider::Request => &mut lane.requests,
            Rider::Outcome => &mut lane.outcomes,
            Rider::SentOn => &mut lane.sent_on,
        };
        if *held == 0 {
            return;
        }
        *held -= 1;
        match rider {
            Rider::Request => self.seat_request(now, peer),
            Rider::Outcome => {
                self.outcomes.out = self.outcomes.out.saturating_sub(1);
                self.seat_outcomes(now);
            }
            Rider::SentOn => {
                self.sent_on.out = self.sent_on.out.saturating_sub(1);
                self.seat_sent_on();
            }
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
    /// waiting hears that it was refused, and why, and that of any other
    /// nothing.
    fn expire(&mut self, now: Duration) {
        let queues = &mut self.queues;
        self.pending.retain(|&id, pending| {
            if pending.until > now {
                return true;
            }
            if pending.waiting {
                queues.expire(id, |refusal| {
                    let refused = Err(CallError::Refused(refusal));
                    let _caller_gone = ChannelsOf::<S>::try_send(&pending.reply, refused);
                });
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
            Sort::OneWay { toward } => {
                let toward = toward.clone();
                self.embark(expect, &toward, order);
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
            crowded: false,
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
    /// has no reply; an encoded reply is left for the job returned to
    /// decode and hand on. When its task panics or never runs, the way to
    /// the caller is dropped with it, which the caller hears as
    /// [`CallError::NoReply`]. A call answered while it was waiting never
    /// leaves again.
    fn answer(
        &mut self,
        silo: &SiloHandle<S>,
        Answer { id, reply }: Answer<BufferOf<S>>,
    ) -> Option<Decoding<S>> {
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
            Ok(encoded) => Some(Decoding {
                encoded,
                decode,
                to,
                silo: silo.waiting(),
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

    fn turn<M: Message<Reply = ()>>(&mut self, silo: &SiloHandle<S>, msg: M)
    where
        Self: Takes<M>,
    {
        self.absorb(silo);
        self.take(msg, || silo.binding().now());
        self.plan_ahead();
    }
}

/// Takes messages `M`, whose turns wait for nothing.
///
/// It is a trait of the grain and not of the message, as only so can the
/// compiler tell that it leaves out [`Answer`], which has handlers of its own.
trait Takes<M: Message<Reply = ()>> {
    /// Do what `msg` asks, once the grain took in what was given back and
    /// before it plans ahead. `now` reads the silo's clock.
    fn take(&mut self, msg: M, now: impl FnOnce() -> Duration);
}

impl<S: Silo> Takes<Expect<S>> for Calls<S> {
    fn take(&mut self, msg: Expect<S>, now: impl FnOnce() -> Duration) {
        self.expect(now(), msg);
    }
}

impl<S: Silo> Takes<Board<S>> for Calls<S> {
    fn take(&mut self, msg: Board<S>, now: impl FnOnce() -> Duration) {
        self.board(now(), msg);
    }
}

impl<S: Silo> Takes<Landed> for Calls<S> {
    fn take(&mut self, Landed: Landed, _: impl FnOnce() -> Duration) {}
}

impl<S: Silo> Takes<Sound<S>> for Calls<S> {
    fn take(&mut self, msg: Sound<S>, _: impl FnOnce() -> Duration) {
        self.sound(msg);
    }
}

impl<S: Silo> Takes<Abandoned<S>> for Calls<S> {
    fn take(&mut self, Abandoned { call }: Abandoned<S>, _: impl FnOnce() -> Duration) {
        self.abandon(&call);
    }
}

impl<S: Silo> Takes<Forget> for Calls<S> {
    fn take(&mut self, msg: Forget, now: impl FnOnce() -> Duration) {
        self.forget(now(), msg);
    }
}

impl<S: Silo> Takes<GivenBack<S>> for Calls<S> {
    fn take(&mut self, msg: GivenBack<S>, now: impl FnOnce() -> Duration) {
        self.take_back(now(), msg);
    }
}

impl<S: Silo> Takes<TimeOut> for Calls<S> {
    fn take(&mut self, TimeOut { at }: TimeOut, now: impl FnOnce() -> Duration) {
        self.expire(at.max(now()));
    }
}

impl<S: Silo, M: Message<Reply = ()>> Handle<M, Cx<S, CallsApi<S>>> for Calls<S>
where
    Self: Takes<M>,
{
    fn handle(
        &mut self,
        msg: M,
        cx: &mut Cx<S, CallsApi<S>>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        self.turn(cx.held(), msg);
        ready(Ok(()))
    }
}

impl<S> Handle<Answer<BufferOf<S>>, Cx<S, CallsApi<S>>> for Calls<S>
where
    S: Route<SpawnApi<TaskOf<S>>>,
    S::Flavor: Spawns<S::Binding> + Makes<Decoding<S>>,
{
    fn handle(
        &mut self,
        msg: Answer<BufferOf<S>>,
        cx: &mut Cx<S, CallsApi<S>>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        let silo = cx.held();
        self.absorb(silo);
        let unplaced = self.answer(silo, msg).and_then(|decoding| {
            let decoding = <S::Flavor as Makes<Decoding<S>>>::task(decoding);
            let refused = <S::Flavor as Spawns<S::Binding>>::spawn(silo.binding(), decoding);
            try_spawn_detached(silo, refused.err()?).err()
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

impl<S> MakesTask<PinnedJob<Calls<S>, S>, Shared> for S
where
    Calls<S>: Send + Sync,
    S: SendSilo + Silo<Flavor = Shared> + Route<SpawnApi<SendTask>, Binding: Spawn>,
    ReplySender<S>: Send,
    ReceiptSender<S>: Send,
    ReplyReceiver<S>: Send,
    Requests<Calls<S>, S>: Send,
    <CallsApi<S> as GrainInterface>::Request: Send,
{
    fn task(job: PinnedJob<Calls<S>, S>) -> SendTask {
        Box::pin(job.run())
    }
}

#[cfg(test)]
pub(crate) mod tests {

    use alloc::vec::Vec;
    use core::num::NonZeroUsize;
    use core::time::Duration;

    use teatro::runtime::Fingerprint;
    use teatro::system::CallId;

    use super::Berth;
    use super::Board;
    use super::Callee;
    use super::Calls;
    use super::Departure;
    use super::Expect;
    use super::GivenBack;
    use super::InLine;
    use super::Landing;
    use super::Lane;
    use super::Load;
    use super::Queues;
    use super::Rider;
    use super::Sort;
    use super::Sound;
    use super::Toward;
    use super::Waits;
    use crate::binding::Binding as _;
    use crate::binding::Capacity;
    use crate::binding::Channels as _;
    use crate::binding::Silo;
    use crate::cluster::Cluster;
    use crate::cluster::Unencoded;
    use crate::config::SiloConfig;
    use crate::handle::SiloHandle;
    use crate::host::ChannelsOf;
    use crate::host::Reply;
    use crate::host::ReplyReceiver;
    use crate::still::Still;

    pub(crate) struct Wire;

    impl Cluster for Wire {
        type Codec = Unencoded;
        type Buffer = Vec<u8>;
        type Peer = u8;
    }

    pub(crate) struct Probe {
        binding: Still,
        config: SiloConfig,
    }

    impl Silo for Probe {
        type Binding = Still;
        type Flavor = crate::binding::Local;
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
    fn calls(capacity: Option<usize>) -> (SiloHandle<Probe>, Calls<Probe>) {
        let silo = SiloHandle::share(Probe {
            binding: Still(Duration::ZERO),
            config: SiloConfig::default(),
        });
        let calls = calls_with(capacity, Capacity::Unbounded);
        (silo, calls)
    }

    /// A calls grain with `room` places for requests, one of them for each
    /// peer, and as many for each other kind.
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
        let toward = Toward::Peer(peer);
        calls.board(
            Duration::ZERO,
            Board {
                toward,
                load,
                grant,
            },
        );
        granted
    }

    /// Ask for the place of a one-way message to a grain on `peer`, and hand
    /// back where it is granted.
    fn request(calls: &mut Calls<Probe>, peer: u8) -> ReplyReceiver<Probe> {
        request_toward(calls, peer, Toward::Peer(peer))
    }

    /// Ask for the place of a one-way message to the grain `key` that goes
    /// `toward` a peer, and hand back where it is granted.
    fn request_toward(
        calls: &mut Calls<Probe>,
        key: u8,
        toward: Toward<u8>,
    ) -> ReplyReceiver<Probe> {
        let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::from_const(3));
        let expect = Expect {
            to: grain(key),
            queues: true,
            place: None,
            sort: Sort::OneWay { toward },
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
            .any(|reply| !reply.0.is::<Waits>() && !reply.0.is::<InLine>() && !is_crowded(&reply))
    }

    /// Whether `reply` turns a message away that was to go by name.
    fn is_crowded(reply: &Reply) -> bool {
        let departure = reply.0.downcast_ref::<Departure<Vec<u8>>>();
        departure.is_some_and(|departure| departure.crowded)
    }

    /// Whether the first answer turns a message away that was to go by name.
    fn turned_away(place: &mut ReplyReceiver<Probe>) -> bool {
        let answer = ChannelsOf::<Probe>::try_recv(place);
        answer.is_some_and(|reply| reply.is_ok_and(|reply| is_crowded(&reply)))
    }

    /// Give back the place of a request to `peer`.
    fn land(calls: &mut Calls<Probe>, peer: u8) {
        land_toward(calls, Toward::Peer(peer));
    }

    /// Give back the place of a request that went `toward` a peer.
    fn land_toward(calls: &mut Calls<Probe>, toward: Toward<u8>) {
        let rider = Rider::Request;
        calls.land(Duration::ZERO, &Berth { toward, rider });
    }

    /// Give back the place of an outcome on its way to `peer`.
    fn land_outcome(calls: &mut Calls<Probe>, peer: u8) {
        let toward = Toward::Peer(peer);
        let rider = Rider::Outcome;
        calls.land(Duration::ZERO, &Berth { toward, rider });
    }

    /// Give back the place of a call sent on to `peer`.
    fn land_sent_on(calls: &mut Calls<Probe>, peer: u8) {
        let toward = Toward::Peer(peer);
        let rider = Rider::SentOn;
        calls.land(Duration::ZERO, &Berth { toward, rider });
    }

    /// How many places are out, to all peers together.
    fn flying(calls: &Calls<Probe>) -> usize {
        calls.lanes.values().map(Lane::flying).sum()
    }

    /// Whether the next answer to a sender is the word `T`.
    fn heard<T: 'static>(place: &mut ReplyReceiver<Probe>) -> bool {
        let answer = ChannelsOf::<Probe>::try_recv(place);
        answer.is_some_and(|answer| answer.is_ok_and(|reply| reply.0.is::<T>()))
    }

    /// A message that waited for a place hears that it waits for its grain
    /// from then on, as one does that has to wait there at once.
    #[test]
    fn senders_hear_that_they_wait_in_the_queue_of_their_grain() {
        let mut calls = places(8);
        assert!(granted(&mut request(&mut calls, 1)));
        let mut waiting = request(&mut calls, 1);
        assert!(heard::<Waits>(&mut waiting));
        let back = GivenBack {
            call: CallId {
                origin: Some(2),
                id: 1,
            },
            to: grain(1),
            until: Duration::MAX,
            rests: Duration::ZERO,
            full: true,
            offered: false,
        };
        calls.take_back(Duration::ZERO, back);
        assert!(heard::<InLine>(&mut request(&mut calls, 1)));
        assert!(!heard::<InLine>(&mut waiting), "it waits for its place");
        land(&mut calls, 1);
        assert!(heard::<InLine>(&mut waiting));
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

    /// Nobody knows which peer they go to, so they count together, and apart
    /// from those to a peer and from those to grains of another interface.
    #[test]
    fn requests_that_go_by_name_count_together_for_each_interface() {
        let [one, other] = [1, 2].map(|name| Toward::Name(Fingerprint::from(name).into()));
        let mut calls = places(8);
        assert!(granted(&mut request_toward(&mut calls, 1, one.clone())));
        let mut crowded = request_toward(&mut calls, 2, one.clone());
        assert!(turned_away(&mut crowded), "the interface has one place");
        assert!(granted(&mut request_toward(&mut calls, 1, other.clone())));
        assert!(granted(&mut request(&mut calls, 1)));
        let (told, mut tells) = ChannelsOf::<Probe>::channel(Capacity::ONE);
        calls.sound(Sound { told });
        land(&mut calls, 1);
        land_toward(&mut calls, other);
        let mut crowded = request_toward(&mut calls, 2, one.clone());
        assert!(
            turned_away(&mut crowded),
            "another interface's place came back"
        );
        assert_eq!(
            ChannelsOf::<Probe>::try_recv(&mut tells),
            None,
            "a drain waits for what goes by name"
        );
        land_toward(&mut calls, one.clone());
        assert_eq!(ChannelsOf::<Probe>::try_recv(&mut tells), Some(0));
        assert_eq!((flying(&calls), calls.lanes.len()), (0, 0));
        assert!(granted(&mut request_toward(&mut calls, 2, one)));
    }

    #[test]
    fn requests_by_name_do_not_wait_while_every_place_is_out() {
        let name = Toward::Name(Fingerprint::from(1).into());
        let mut calls = places(1);
        assert!(granted(&mut request(&mut calls, 1)));
        assert!(turned_away(&mut request_toward(&mut calls, 2, name)));
        assert_eq!(calls.lanes.len(), 1, "it left a lane behind");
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

    /// A grain whose mailbox holds up every outcome may be waiting for such a
    /// call.
    #[test]
    fn calls_sent_on_wait_for_no_other_kind_and_hold_up_none() {
        let mut calls = places(1);
        assert!(granted(&mut request(&mut calls, 1)));
        assert!(granted(&mut board(&mut calls, 1, Load::Outcome)));
        assert!(granted(&mut board(&mut calls, 1, Load::SentOn)));
        let mut request = request(&mut calls, 2);
        let mut outcome = board(&mut calls, 2, Load::Outcome);
        let mut sent_on = board(&mut calls, 2, Load::SentOn);
        let mut heard = || [&mut request, &mut outcome, &mut sent_on].map(granted);
        assert_eq!(heard(), [false, false, false]);
        land_sent_on(&mut calls, 1);
        assert_eq!(heard(), [false, false, true]);
        land_outcome(&mut calls, 1);
        assert_eq!(heard(), [false, true, false]);
        land(&mut calls, 1);
        assert_eq!(heard(), [true, false, false]);
        land(&mut calls, 2);
        land_outcome(&mut calls, 2);
        land_sent_on(&mut calls, 2);
        assert_eq!((flying(&calls), calls.lanes.len()), (0, 0));
    }

    /// `in_flight` allows one request to each peer.
    #[test]
    fn calls_sent_on_are_not_bounded_as_requests_are() {
        let mut calls = places(8);
        for _ in 0..3 {
            assert!(granted(&mut board(&mut calls, 1, Load::SentOn)));
        }
        assert!(granted(&mut request(&mut calls, 1)));
        assert_eq!(flying(&calls), 4);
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
    fn expect(calls: &mut Calls<Probe>, silo: &SiloHandle<Probe>) -> Option<u64> {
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
        let ids: Vec<Option<u64>> = (0..3).map(|_| expect(&mut calls, &silo)).collect();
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
        assert_eq!(expect(&mut calls, &silo), Some(0));
        calls.next = 0;
        assert_eq!(expect(&mut calls, &silo), Some(1));
        assert_eq!(calls.pending.len(), 2);
    }

    #[test]
    fn the_counter_wraps_around_past_ids_still_awaited() {
        let (silo, mut calls) = calls(None);
        assert_eq!(expect(&mut calls, &silo), Some(0));
        calls.next = u64::MAX;
        assert_eq!(expect(&mut calls, &silo), Some(u64::MAX));
        assert_eq!(expect(&mut calls, &silo), Some(1));
        assert_eq!(calls.pending.len(), 3);
    }

    #[test]
    fn calls_beyond_the_capacity_get_no_id() {
        let (silo, mut calls) = calls(Some(1));
        assert_eq!(expect(&mut calls, &silo), Some(0));
        assert_eq!(expect(&mut calls, &silo), None);
        assert_eq!(calls.pending.len(), 1);
    }
}
