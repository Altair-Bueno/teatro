//! Messages against the stop of their silo, in every order of a few events:
//! each ends in one way, its sender hears which, and the silo's report counts
//! the one-way messages that the stop cut off.
//!
//! The [`Backlog`] and the [`Sink`]s are the real ones. The loop of the grain
//! is written out here: it takes a request when a member of its pool is idle,
//! and drops the request's sink as its turn is dropped. It is polled as its
//! channels wake it. The silo's tasks are dropped at any time: without a stop,
//! once it heard what the grain had left, or before that, as it waits for no
//! longer than the response timeout.
//!
//! A sender on another thread may take room, and use it or give it back at any
//! later time. The mailboxes outlive the grain, as the hosts of a silo do, so
//! nobody hears of what is sent into room after the tasks were dropped. A stop
//! that goes on before is [cut
//! short](a_stop_is_cut_short_when_a_sender_keeps_its_room).
//!
//! Left out:
//!
//! - an attempt to run the messages of a persistent channel, which goes
//!   unanswered, as whoever keeps them tries again;
//! - what is held outside the backlog, as by an activation: [`Unread`] and
//!   [`Unrun`] tell of that as the backlog does.
//!
//! [`Unread`]: crate::unrun::Unread
//! [`Unrun`]: crate::unrun::Unrun

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::task::Wake;
use alloc::vec;
use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::LocalBoxFuture;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Refusal;
use teatro::system::Spawn;
use teatro::system::SpawnApi;

use super::*;
use crate::activation::pinned_task;
use crate::backlog::close;
use crate::binding::Binding;
use crate::binding::CountedLocal;
use crate::binding::LocalTask;
use crate::binding::Silo;
use crate::cluster::Standalone;
use crate::cluster::Undeliverable;
use crate::config::DrainConfig;
use crate::config::SiloConfig;
use crate::flavor::Local;
use crate::host::Boot;
use crate::host::Drained;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::Sight;
use crate::host::Sink;
use crate::host::Viewer;

type Ends<T> = (
    <Wires as Channels>::Sender<T>,
    <Wires as Channels>::Receiver<T>,
);

/// What the silo and its messages tell the model, in the order it happened.
enum Told {
    /// The silo gave a one-way message up, which is dropped next.
    Lost,
    Dropped(usize),
}

/// A binding whose clock stands still, and whose sleeps end once the other end
/// of its channel is dropped, or never without one.
struct Sleepy(Option<<Wires as Channels>::Sender<()>>);

impl Binding for Sleepy {
    type Channels = Wires;
    type Handles = CountedLocal;
    type Sleep = LocalBoxFuture<'static, ()>;

    fn now(&self) -> Duration {
        Duration::from_secs(1)
    }

    fn sleep(&self, _: Duration) -> Self::Sleep {
        let asleep = self.0.clone();
        Box::pin(async move {
            match asleep {
                Some(asleep) => asleep.closed().await,
                None => pending().await,
            }
        })
    }

    /// It runs no tasks.
    fn end(&self) -> impl Future<Output = ()> {
        ready(())
    }
}

/// A silo that tells of the messages it gave up.
struct Hearing {
    binding: Sleepy,
    config: SiloConfig,
    told: <Wires as Channels>::Sender<Told>,
}

impl Hearing {
    fn new(told: &<Wires as Channels>::Sender<Told>) -> SiloHandle<Self> {
        Self::on(Sleepy(None), told)
    }

    /// Such a silo, whose sleeps end once what comes with it is dropped.
    fn timed(
        told: &<Wires as Channels>::Sender<Told>,
    ) -> (SiloHandle<Self>, <Wires as Channels>::Receiver<()>) {
        let (asleep, sleeping) = Wires::channel(Capacity::ONE);
        (Self::on(Sleepy(Some(asleep)), told), sleeping)
    }

    fn on(binding: Sleepy, told: &<Wires as Channels>::Sender<Told>) -> SiloHandle<Self> {
        SiloHandle::share(Self::unshared(binding, told))
    }

    fn unshared(binding: Sleepy, told: &<Wires as Channels>::Sender<Told>) -> Self {
        Self {
            binding,
            config: SiloConfig::default(),
            told: told.clone(),
        }
    }
}

impl Silo for Hearing {
    type Binding = Sleepy;
    type Flavor = Local;
    type Cluster = Standalone;

    fn binding(&self) -> &Sleepy {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn undelivered(silo: &SiloHandle<Self>, _: &Undeliverable<crate::cluster::PeerOf<Self>>) {
        let _model_gone = Wires::try_send(&silo.told, Told::Lost);
    }
}

#[teatro::interface(
    name = "model.closing",
    version = 1,
    key = (),
    placement = SiloOnly,
    lane,
)]
trait MailApi {
    #[accepts]
    #[silo_only]
    fn note(_: Note);
}

struct Note {
    id: usize,
    told: <Wires as Channels>::Sender<Told>,
}

impl Message for Note {
    const NAME: &'static str = "model.closing.note";
    type Reply = ();
}

impl Drop for Note {
    fn drop(&mut self) {
        let _model_gone = Wires::try_send(&self.told, Told::Dropped(self.id));
    }
}

type Mail = Envelope<MailApi, Hearing>;

/// Tells that the grain was woken.
struct Rings(<Wires as Channels>::Sender<()>);

impl Wake for Rings {
    fn wake(self: Arc<Self>) {
        let _model_gone = Wires::try_send(&self.0, ());
    }
}

#[derive(Debug, Clone, Copy)]
enum Happens {
    /// A caller sends a request, or somebody a one-way message.
    Sends { call: bool, way: usize },
    /// A sender on another thread takes room, to send later.
    Reserves { way: usize },
    /// The one with the room at this place sends.
    Uses { at: usize, call: bool },
    /// It gives the room back instead.
    GivesBack(usize),
    /// The grain, or an idle member of the pool, takes the next request.
    Takes,
    /// The turn at this place among those that run ends.
    Ends(usize),
    /// A drain looks at what is left.
    Looks,
    /// The silo stops: the grain takes no more.
    Closes,
    /// The tasks of the silo are dropped.
    Drops,
}

/// What became of a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Queued,
    Running,
    Ran,
    /// Its turn was cut off.
    Cut,
    /// It was refused after the grain's mailbox had taken it.
    Refused,
    /// Its sender kept it.
    HandedBack,
    /// It was sent into room after the tasks were dropped, where it stays:
    /// nobody hears of it.
    Unheard,
}

type Room<'a> = (usize, <Wires as Channels>::Permit<'a, Mail>);

struct Sent {
    fate: Fate,
    way: usize,
    /// Where the caller hears of it, unless it is one way.
    reply: Option<ReplyReceiver<Hearing>>,
}

#[derive(Debug, Clone, Copy)]
struct Bounds {
    /// How many turns run at once.
    members: usize,
    mailbox: usize,
    calls: usize,
    one_way: usize,
    /// How often a sender takes room that it uses later.
    rooms: usize,
    looks: usize,
}

struct Stopping<'a> {
    told: &'a mut Ends<Told>,
    ways: &'a [Mailbox<MailApi, Hearing>; 2],
    /// The room that senders took and did not use yet, each with its way.
    rooms: Vec<Room<'a>>,
    waker: Waker,
    woken: <Wires as Channels>::Receiver<()>,
    asker: Asker<Hearing>,
    /// `None` once the tasks were dropped.
    grain: Option<Backlog<MailApi, Hearing, MailApiRequest>>,
    turns: Vec<(Ticket, Mail)>,
    sent: Vec<Sent>,
    closed: bool,
    /// Where the stop hears what the grain had left, until it did.
    answer: Option<<Wires as Channels>::Receiver<Sight>>,
    /// Whether it did.
    answered: bool,
    bounds: Bounds,
    wrong: Option<&'static str>,
}

impl<'a> Stopping<'a> {
    fn new(
        told: &'a mut Ends<Told>,
        ways: &'a [Mailbox<MailApi, Hearing>; 2],
        (asker, grain): (Asker<Hearing>, Backlog<MailApi, Hearing, MailApiRequest>),
        bounds: Bounds,
    ) -> Self {
        // What the last order dropped at its end.
        while Wires::try_recv(&mut told.1).is_some() {}
        let (rings, woken) = Wires::channel(Capacity::ONE);
        Self {
            told,
            ways,
            rooms: Vec::new(),
            waker: Waker::from(Arc::new(Rings(rings))),
            woken,
            asker,
            grain: Some(grain),
            turns: Vec::new(),
            sent: Vec::new(),
            closed: false,
            answer: None,
            answered: false,
            bounds,
            wrong: None,
        }
    }

    /// The next message, which goes by `way`, and whose fate is that it is
    /// queued.
    fn message(&mut self, call: bool, way: usize) -> Mail {
        let note = Note {
            id: self.sent.len(),
            told: self.told.0.clone(),
        };
        let (sink, reply) = if call {
            // Room for a second answer, which would be wrong.
            let (sender, reply) = Wires::channel(Capacity::Unbounded);
            (Sink::awaiting(sender), Some(reply))
        } else {
            (Sink::ignore(), None)
        };
        let fate = Fate::Queued;
        self.sent.push(Sent { fate, way, reply });
        Mail::new((), note.into(), sink, None)
    }

    fn sends(&mut self, call: bool, way: usize) {
        let id = self.sent.len();
        let envelope = self.message(call, way);
        match Wires::try_send(&self.ways[way], envelope) {
            Ok(()) if self.closed => {
                self.wrong = Some("a grain took a message although its silo stops");
            }
            Ok(()) => {}
            Err(envelope) => {
                envelope.sink.release();
                self.sent[id].fate = Fate::HandedBack;
            }
        }
    }

    fn takes(&mut self) {
        let Some(grain) = &mut self.grain else {
            return;
        };
        match grain.poll_next(&mut Context::from_waker(&self.waker)) {
            Poll::Ready(Some((ticket, envelope))) => {
                if self.closed {
                    self.wrong = Some("a turn began although the silo stops");
                }
                let MailApiRequest::Note(note) = &envelope.request;
                self.sent[note.id].fate = Fate::Running;
                self.turns.push((ticket, envelope));
            }
            Poll::Ready(None) if !self.closed => {
                self.wrong = Some("a grain ended although its silo runs");
            }
            Poll::Ready(None) if !self.rooms.is_empty() => {
                self.wrong = Some("a grain ended although a sender has room");
            }
            Poll::Pending if self.closed && self.rooms.is_empty() => {
                self.wrong = Some("a grain waits for more although its silo stops");
            }
            Poll::Ready(None) | Poll::Pending => {}
        }
    }

    /// How many one-way messages the grain has and did not finish, or refused.
    fn unfinished(&self) -> usize {
        let open = |sent: &&Sent| {
            let fates = [Fate::Queued, Fate::Running, Fate::Refused];
            sent.reply.is_none() && fates.contains(&sent.fate)
        };
        self.sent.iter().filter(open).count()
    }

    fn asks(
        &mut self,
        ask: fn(Viewer<Hearing>) -> Ask<Hearing>,
    ) -> <Wires as Channels>::Receiver<Sight> {
        let (told, answer) = Wires::channel(Capacity::ONE);
        let _heard = Wires::try_send(&self.asker, ask(told));
        self.polls();
        answer
    }

    fn polls(&mut self) {
        if let Some(grain) = &mut self.grain {
            grain.hear(&mut Context::from_waker(&self.waker));
        }
    }

    /// What the grain said it has left is what it has.
    fn counts(&mut self, sight: Sight) {
        if sight.unfinished != self.unfinished() {
            self.wrong = Some("the report does not count what is left");
        }
    }

    /// The stop hears what the grain had left as soon as no sender has room.
    fn answers(&mut self) {
        let Some(answer) = &mut self.answer else {
            return;
        };
        let sight = Wires::try_recv(answer);
        if sight.is_some() != self.rooms.is_empty() {
            self.wrong = Some(if sight.is_some() {
                "the stop goes on although a sender has room"
            } else {
                "the grain did not say what it had left"
            });
        }
        if let Some(sight) = sight {
            self.answer = None;
            self.answered = true;
            self.counts(sight);
            if self.sent.iter().any(|sent| sent.fate == Fate::Queued) {
                self.wrong = Some("the stop goes on although a message is queued");
            }
        }
    }

    fn step(&mut self, event: Happens) {
        match event {
            Happens::Sends { call, way } => {
                if call {
                    self.bounds.calls -= 1;
                } else {
                    self.bounds.one_way -= 1;
                }
                self.sends(call, way);
            }
            Happens::Reserves { way } => {
                self.bounds.rooms -= 1;
                let room = Wires::try_reserve(&self.ways[way]);
                self.rooms.extend(room.map(|room| (way, room)));
            }
            Happens::Uses { at, call } => {
                let (way, room) = self.rooms.remove(at);
                let id = self.sent.len();
                let envelope = self.message(call, way);
                Wires::send(room, envelope);
                if self.grain.is_none() {
                    self.sent[id].fate = Fate::Unheard;
                    if self.answered {
                        self.wrong =
                            Some("nobody hears of a message after a stop that was told all");
                    }
                }
            }
            Happens::GivesBack(at) => drop(self.rooms.remove(at)),
            Happens::Takes => self.takes(),
            Happens::Ends(at) => {
                let (ticket, envelope) = self.turns.remove(at);
                let MailApiRequest::Note(note) = &envelope.request;
                self.sent[note.id].fate = Fate::Ran;
                envelope.sink.complete(Ok(Reply(Box::new(()))));
                if let Some(grain) = &mut self.grain {
                    grain.finish(ticket);
                }
            }
            Happens::Looks => {
                self.bounds.looks -= 1;
                match Wires::try_recv(&mut self.asks(Ask::Look)) {
                    Some(sight) => self.counts(sight),
                    None => self.wrong = Some("the grain did not say what it has left"),
                }
            }
            Happens::Closes => {
                self.answer = Some(self.asks(Ask::Close));
                self.closed = true;
            }
            Happens::Drops => {
                for (_, envelope) in &self.turns {
                    let MailApiRequest::Note(note) = &envelope.request;
                    self.sent[note.id].fate = Fate::Cut;
                }
                self.turns.clear();
                self.grain = None;
                self.answer = None;
            }
        }
        if self.closed && Wires::try_recv(&mut self.woken).is_some() {
            self.polls();
        }
        self.hears();
        self.answers();
    }

    /// Note the messages that were dropped before their turn, and whether
    /// the silo told of those that nobody waits for, and of no other.
    fn hears(&mut self) {
        let mut lost = false;
        while let Some(told) = Wires::try_recv(&mut self.told.1) {
            let Told::Dropped(id) = told else {
                if lost {
                    self.wrong = Some("a message was given up twice");
                }
                lost = true;
                continue;
            };
            let sent = &mut self.sent[id];
            if sent.fate == Fate::Queued {
                sent.fate = Fate::Refused;
            }
            let refused = sent.fate == Fate::Refused && sent.reply.is_none();
            if lost != refused {
                self.wrong = Some(if lost {
                    "the silo gave up a message that ran, or that a caller awaits"
                } else {
                    "a one-way message vanished"
                });
            }
            lost = false;
        }
    }

    fn events(&self) -> Vec<Happens> {
        let mut events = Vec::new();
        for way in [MAILBOX, LANE] {
            if self.bounds.calls > 0 {
                events.push(Happens::Sends { call: true, way });
            }
            if self.bounds.one_way > 0 {
                events.push(Happens::Sends { call: false, way });
            }
        }
        for at in 0..self.rooms.len() {
            events.extend([true, false].map(|call| Happens::Uses { at, call }));
            events.push(Happens::GivesBack(at));
        }
        if self.grain.is_none() {
            return events;
        }
        if self.bounds.rooms > 0 {
            events.extend([MAILBOX, LANE].map(|way| Happens::Reserves { way }));
        }
        if self.turns.len() < self.bounds.members {
            events.push(Happens::Takes);
        }
        events.extend((0..self.turns.len()).map(Happens::Ends));
        if self.bounds.looks > 0 && !self.closed {
            events.push(Happens::Looks);
        }
        if !self.closed {
            events.push(Happens::Closes);
        }
        events.push(Happens::Drops);
        events
    }

    /// What is wrong now: what each caller hears, which may be told once,
    /// is what became of its call.
    fn wrong(&mut self) -> Option<&'static str> {
        for sent in &mut self.sent {
            let Some(reply) = &mut sent.reply else {
                continue;
            };
            let heard = match Wires::try_recv(reply) {
                None => None,
                Some(Ok(_)) => Some(Ok(())),
                Some(Err(error)) => Some(Err(error)),
            };
            let expected = match sent.fate {
                Fate::Queued | Fate::Running | Fate::HandedBack | Fate::Unheard => None,
                Fate::Ran => Some(Ok(())),
                Fate::Cut => Some(Err(CallError::NoReply)),
                Fate::Refused => Some(Err(CallError::Refused(Refusal::Other))),
            };
            if heard != expected {
                return Some("a caller did not hear what became of its call");
            }
            if Wires::try_recv(reply).is_some() {
                return Some("a caller was answered twice");
            }
        }
        self.wrong
    }

    /// Everything the rest of an order depends on. What an inbox holds is not
    /// seen in the grain, but it is what is queued by its way and not listed
    /// there, in the order of the numbers.
    fn state(&self) -> String {
        let sent: Vec<_> = self
            .sent
            .iter()
            .map(|sent| {
                let way = (sent.fate == Fate::Queued).then_some(sent.way);
                (sent.fate, way, sent.reply.is_some())
            })
            .collect();
        let turns: Vec<_> = self
            .turns
            .iter()
            .map(|(_, envelope)| {
                let MailApiRequest::Note(note) = &envelope.request;
                note.id
            })
            .collect();
        let grain = self.grain.as_ref().map(|grain| {
            let queued = [Some(&grain.mailbox), grain.lane.as_ref()].map(|queue| {
                let ids = |queue: &Queue<MailApi, Hearing, MailApiRequest>| {
                    let id = |(_, envelope): &(Ticket, Mail)| {
                        let MailApiRequest::Note(note) = &envelope.request;
                        note.id
                    };
                    queue.queued.iter().map(id).collect::<Vec<_>>()
                };
                queue.map(ids)
            });
            (grain.first, queued)
        });
        let rooms: Vec<_> = self.ways.iter().map(Wires::room).collect();
        let taken: Vec<_> = self.rooms.iter().map(|(way, _)| way).collect();
        format!(
            "{sent:?}{turns:?}{grain:?}{rooms:?}{taken:?}{:?}{:?}{:?}",
            self.closed, self.answered, self.bounds
        )
    }
}

#[rstest]
#[case::one_turn_at_a_time(Bounds { members: 1, mailbox: 2, calls: 2, one_way: 2, rooms: 0, looks: 1 })]
#[case::a_pool(Bounds { members: 2, mailbox: 1, calls: 2, one_way: 2, rooms: 0, looks: 1 })]
#[case::one_way_alone(Bounds { members: 2, mailbox: 2, calls: 0, one_way: 4, rooms: 0, looks: 1 })]
#[case::room_used_late(Bounds { members: 1, mailbox: 2, calls: 1, one_way: 1, rooms: 2, looks: 1 })]
#[case::room_used_late_by_a_pool(Bounds { members: 2, mailbox: 1, calls: 0, one_way: 2, rooms: 2, looks: 0 })]
fn every_message_ends_once_and_its_sender_hears_how(#[case] bounds: Bounds) {
    let mut told = Wires::channel(Capacity::Unbounded);
    let silo = &Hearing::new(&told.0);
    let mut seen = HashSet::new();
    let mut orders = vec![Vec::new()];
    while let Some(order) = orders.pop() {
        let (asker, asks) = Wires::channel(Capacity::Unbounded);
        let room = Capacity::from_const(bounds.mailbox);
        let (mailbox, lane, grain) = Backlog::open(room, asks);
        let Some(lane) = lane else {
            unreachable!("the interface has a lane");
        };
        let ways = [mailbox, lane];
        let grain = (asker, grain.serving(silo));
        let mut world = Stopping::new(&mut told, &ways, grain, bounds);
        let mut wrong = None;
        for event in &order {
            world.step(*event);
            wrong = wrong.or(world.wrong);
        }
        let next = world.events();
        if let Some(wrong) = wrong.or_else(|| world.wrong()) {
            let lines: Vec<_> = order.iter().map(|it| format!("\n  {it:?}")).collect();
            panic!("{wrong} after{}", lines.concat());
        }
        if seen.insert(world.state()) {
            for event in next {
                let mut longer = order.clone();
                longer.push(event);
                orders.push(longer);
            }
        }
    }
}

#[derive(Dispatch)]
struct Keeper;

impl Grain for Keeper {
    type Interface = MailApi;
    type Error = NoReply;
}

impl Pinned for Keeper {}

impl<C> Handle<Note, C> for Keeper {
    fn handle(&mut self, _: Note, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

#[test]
fn a_stop_waits_for_a_call_that_has_room_at_a_pinned_grain() {
    let mut told = Wires::channel(Capacity::Unbounded);
    let silo = &Hearing::new(&told.0);
    let (asker, asks) = Wires::channel(Capacity::Unbounded);
    let (mailbox, _lane, backlog) = Backlog::open(Capacity::ONE, asks);
    let mut grain = pinned_task::<Local, Keeper, Hearing>(silo, "a keeper", Keeper, backlog);
    let mut stop = pin!(close(silo, [&asker], Duration::ZERO));
    let cx = &mut Context::from_waker(Waker::noop());
    let Some(room) = Wires::try_reserve(&mailbox) else {
        panic!("the mailbox has no room");
    };
    assert!(stop.as_mut().poll(cx).is_pending());
    assert!(grain.as_mut().poll(cx).is_pending());
    assert!(stop.as_mut().poll(cx).is_pending());

    let (sender, mut reply) = Wires::channel(Capacity::ONE);
    let note = Note {
        id: 0,
        told: told.0.clone(),
    };
    Wires::send(
        room,
        Mail::new((), note.into(), Sink::awaiting(sender), None),
    );
    assert!(stop.as_mut().poll(cx).is_pending());
    assert!(Wires::try_recv(&mut told.1).is_none());

    assert!(grain.as_mut().poll(cx).is_ready());
    assert!(matches!(
        Wires::try_recv(&mut told.1),
        Some(Told::Dropped(0))
    ));
    let heard = Wires::try_recv(&mut reply);
    assert!(matches!(
        heard,
        Some(Err(CallError::Refused(Refusal::Other)))
    ));
    assert_eq!(stop.as_mut().poll(cx), Poll::Ready(Drained::default()));
}

/// Only the report tells of the message that is sent once the tasks were
/// dropped.
#[test]
fn a_stop_is_cut_short_when_a_sender_keeps_its_room() {
    let mut told = Wires::channel(Capacity::Unbounded);
    let (silo, sleeping) = Hearing::timed(&told.0);
    let silo = &silo;
    let (asker, asks) = Wires::channel(Capacity::Unbounded);
    let (mailbox, _lane, backlog) = Backlog::open(Capacity::ONE, asks);
    let mut grain = pinned_task::<Local, Keeper, Hearing>(silo, "a keeper", Keeper, backlog);
    let mut stop = pin!(close(silo, [&asker], Duration::ZERO));
    let cx = &mut Context::from_waker(Waker::noop());
    let Some(room) = Wires::try_reserve(&mailbox) else {
        panic!("the mailbox has no room");
    };
    assert!(stop.as_mut().poll(cx).is_pending());
    assert!(grain.as_mut().poll(cx).is_pending());
    assert!(stop.as_mut().poll(cx).is_pending());

    drop(sleeping);
    let cut_short = Drained {
        cut_short: true,
        ..Drained::default()
    };
    assert_eq!(stop.as_mut().poll(cx), Poll::Ready(cut_short));

    drop(grain);
    let (sender, mut reply) = Wires::channel(Capacity::ONE);
    let note = Note {
        id: 0,
        told: told.0.clone(),
    };
    Wires::send(
        room,
        Mail::new((), note.into(), Sink::awaiting(sender), None),
    );
    assert!(Wires::try_recv(&mut told.1).is_none());
    assert!(Wires::try_recv(&mut reply).is_none());
}

/// As a persistent channel does.
#[test]
fn a_stop_closes_the_grains_that_drains_wait_for_in_their_own_ways() {
    let told = Wires::channel(Capacity::Unbounded);
    let mut boot = Boot::new();
    let (_mailbox, _lane, backlog) = Backlog::open(Capacity::ONE, boot.last_asks());
    let Ok(running) = boot.start(Hearing::unshared(Sleepy(None), &told.0)) else {
        panic!("the silo did not start");
    };
    let silo = &running.handle();
    let mut grain = pinned_task::<Local, Keeper, Hearing>(silo, "a keeper", Keeper, backlog);
    let mut stop = pin!(running.stop(DrainConfig::default()));
    let cx = &mut Context::from_waker(Waker::noop());
    assert!(stop.as_mut().poll(cx).is_pending());
    assert!(grain.as_mut().poll(cx).is_ready());
    assert_eq!(stop.as_mut().poll(cx), Poll::Ready(Drained::default()));
}

#[test]
fn a_stop_waits_for_a_task_that_has_room_at_the_spawner() {
    let mut told = Wires::channel(Capacity::Unbounded);
    let silo = &Hearing::new(&told.0);
    let (asker, asks) = Wires::channel(Capacity::Unbounded);
    let (mailbox, _lane, backlog) = Backlog::open(Capacity::ONE, asks);
    let mut spawner = backlog.serving(silo);
    let mut stop = pin!(close(silo, [&asker], Duration::ZERO));
    let cx = &mut Context::from_waker(Waker::noop());
    let Some(room) = Wires::try_reserve(&mailbox) else {
        panic!("the mailbox has no room");
    };
    assert!(stop.as_mut().poll(cx).is_pending());
    assert!(spawner.poll_next(cx).is_pending());
    assert!(stop.as_mut().poll(cx).is_pending());

    let note = Note {
        id: 0,
        told: told.0.clone(),
    };
    let (underway, ended) = Underway::new(silo, Wanted::Reply);
    let task: LocalTask = Box::pin(async move {
        let _never_runs = (note, underway);
    });
    let request: Envelope<SpawnApi<LocalTask>, Hearing> =
        Envelope::internal((), Spawn(task).into()).outlasted_by(ended);
    Wires::send(room, request);
    assert!(stop.as_mut().poll(cx).is_pending());
    assert!(Wires::try_recv(&mut told.1).is_none());

    assert!(matches!(spawner.poll_next(cx), Poll::Ready(None)));
    assert!(matches!(
        Wires::try_recv(&mut told.1),
        Some(Told::Dropped(0))
    ));
    let lost = Drained {
        cut_short: true,
        unfinished: 1,
        ..Drained::default()
    };
    assert_eq!(stop.as_mut().poll(cx), Poll::Ready(lost));
}

#[test]
fn a_stop_tells_of_activations_that_started_after_the_last_look() {
    for (before, after) in [(1, 0), (0, 1), (2, 1)] {
        let told = Wires::channel(Capacity::Unbounded);
        let silo = &Hearing::new(&told.0);
        let (asker, asks) = Wires::channel(Capacity::Unbounded);
        let (own, heard) = Wires::channel(Capacity::Unbounded);
        let (_mailbox, _lane, backlog) =
            Backlog::<MailApi, Hearing, MailApiRequest>::open(Capacity::ONE, asks);
        let mut activator = backlog.hearing(Some(heard)).serving(silo);
        let cx = &mut Context::from_waker(Waker::noop());
        for _ in 0..before {
            assert!(Wires::try_send(&own, Ask::Woke).is_ok());
        }
        let (look, _looked) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&asker, Ask::Look(look)).is_ok());
        assert!(activator.poll_next(cx).is_pending());
        for _ in 0..after {
            assert!(Wires::try_send(&own, Ask::Woke).is_ok());
        }
        let mut stop = pin!(close(silo, [&asker], Duration::ZERO));
        assert!(stop.as_mut().poll(cx).is_pending());
        assert!(matches!(activator.poll_next(cx), Poll::Ready(None)));
        let lost = Drained {
            cut_short: after > 0,
            ..Drained::default()
        };
        assert_eq!(
            stop.as_mut().poll(cx),
            Poll::Ready(lost),
            "{before} {after}"
        );
    }
}
