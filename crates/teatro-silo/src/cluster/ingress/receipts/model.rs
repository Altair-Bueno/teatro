//! A call from a link that answers with the reply, in every order of what the
//! silo, its grain, the link and the ingress do: the reply leaves once, in the
//! answer or in a frame, or the silo's drains hear that it was lost, and until
//! then they wait for it.
//!
//! The channel, the sink, what the link waits on and the guard of the reply are
//! those of the engine. An answer may be lost after the link sent it, which
//! nobody hears.
//!
//! Left out are the silo's spawner, as if it never had room, so that a reply
//! goes by the ingress, and the clock: a wait that is over is a link that stops
//! waiting.

extern crate std;

use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use hashbrown::HashMap;
use rstest::rstest;
use teatro::CallError;
use teatro::system::CallId;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::IngressApi;
use teatro::system::IngressApiRequest;
use teatro::system::Kind;
use teatro::system::Receive;
use teatro::system::Respond;

use super::decline;
use super::respond;
use super::took;
use crate::Client;
use crate::Declined;
use crate::activator::model::NOW;
use crate::activator::model::Node;
use crate::activator::model::node_with_aside;
use crate::activator::model::node_with_ends;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo as _;
use crate::cluster::ingress::requests::tests::frame;
use crate::context::Answering;
use crate::context::WORDS_AND_REPLY;
use crate::context::taken_or_answered;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Inbox;
use crate::host::Owed;
use crate::host::Proceed;
use crate::host::ReceiptSender;
use crate::host::Released;
use crate::host::Reply;
use crate::host::Replying;
use crate::host::Sink;
use crate::host::Waiter;

type Wires = ChannelsOf<Node>;
type Aside = Inbox<IngressApi<Vec<u8>, u8>, Node>;

const PEER: u8 = 2;
const CALL: u64 = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    /// The silo says that it took the call.
    Takes,
    /// The task that was to say so ends without a word.
    Silent,
    /// The silo declines the call.
    Declines,
    /// The grain replies, or is gone without a reply.
    Replies { well: bool },
    /// The silo has the grain on another silo, and sends the call there, which
    /// answers it. One that did not get there may still be answered here.
    SendsOn { gets_there: bool },
    /// The link goes on with what it waits for.
    Polls,
    /// The link begins to wait for the reply.
    Waits,
    /// The link lets go of what it has, as its wait is over, its connection is
    /// lost or its answer failed.
    Quits,
    /// The link sent the answer, which arrives, or is lost on its way.
    Sends { arrives: bool },
    /// Something else takes the last room beside the ingress.
    Fills,
    /// The ingress reads what is beside it, and a link takes it or not.
    Reads { leaves: bool },
}

/// Where the reply is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// The grain has yet to make it.
    Grain,
    /// Between the silo and the link.
    Slot,
    /// The link has it.
    Hand,
    /// On its way to the ingress, to leave in a frame.
    Aside,
    /// In an answer that was sent.
    Answered,
    /// In a frame that a link took.
    Framed,
    /// It found no way, as the drains hear.
    Lost,
    /// Another silo makes it, or the peer hears that nobody does.
    Elsewhere,
}

impl Place {
    /// Whether the silo is done with it.
    const fn is_over(self) -> bool {
        match self {
            Self::Grain | Self::Slot | Self::Hand | Self::Aside => false,
            Self::Answered | Self::Framed | Self::Lost | Self::Elsewhere => true,
        }
    }
}

/// What a drain that waits hears.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Drains {
    /// It waits no more.
    over: bool,
    /// The reply found no way.
    lost: bool,
}

/// What takes the last room beside the ingress, once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Filler {
    Absent,
    There,
    Read,
}

enum Link<'a> {
    Arriving(Pin<Box<dyn Future<Output = Result<Answering<Node>, Declined>> + 'a>>),
    Took(Answering<Node>),
    Waiting(Pin<Box<dyn Future<Output = Option<Replying<Node>>>>>),
    Has(Replying<Node>),
    /// It answered that the silo took the call.
    Told,
    /// It answered why the silo did not.
    Refused,
    /// It sent the reply, or let go of what it had.
    Done,
}

/// What a call's sink sends its reply with, on a silo without a spawner.
struct Returned;

fn replied(outcome: &Result<Reply, CallError>) -> Frame<Vec<u8>, u8> {
    frame(match outcome {
        Ok(_) => Kind::Reply(CALL),
        Err(error) => Kind::NoReply(CALL, *error),
    })
}

impl Proceed<Node> for Returned {
    fn proceed(
        self: Box<Self>,
        silo: &SiloHandle<Node>,
        outcome: Result<Reply, CallError>,
        owed: Owed<Node>,
    ) {
        respond(silo, PEER, replied(&outcome), owed);
    }

    fn answer(
        self: Box<Self>,
        silo: &SiloHandle<Node>,
        outcome: Result<Reply, CallError>,
        owed: Owed<Node>,
        answer: ReceiptSender<Node>,
    ) {
        let framed = (PEER, replied(&outcome));
        Replying::offer(&answer, silo, framed, owed, respond::<Node>);
    }

    fn continuation(&self, _: &SiloHandle<Node>) -> Option<Continuation<Vec<u8>>> {
        None
    }
}

struct World<'a> {
    silo: &'a SiloHandle<Node>,
    aside: &'a mut Aside,
    receipt: Option<Sink<Node>>,
    /// Where the grain's reply goes.
    sink: Option<Sink<Node>>,
    link: Link<'a>,
    released: Released<Node>,
    place: Place,
    well: bool,
    /// Whether the silo may still give the reply to the link.
    offers: bool,
    filler: Filler,
    /// Whether nothing happened since the link last polled in vain.
    idle: bool,
    /// What the silo said of the call and its reply, in order.
    said: Vec<Event>,
    /// How many copies of the reply the peer got.
    copies: u8,
    drains: Drains,
    wrong: Option<&'static str>,
}

impl<'a> World<'a> {
    fn new(silo: &'a SiloHandle<Node>, aside: &'a mut Aside) -> Self {
        while Wires::try_recv(aside).is_some() {}
        let (sender, words) = Wires::channel(WORDS_AND_REPLY);
        let (held, released) = Wires::channel(Capacity::ONE);
        let receipt = Sink::telling(Waiter::Answer(sender));
        let mut sink = Sink::wire(silo, Box::new(Returned), held);
        sink.answer_on(receipt.answer());
        Self {
            silo,
            aside,
            receipt: Some(receipt),
            sink: Some(sink),
            link: Link::Arriving(Box::pin(taken_or_answered(silo, words, true))),
            released,
            place: Place::Grain,
            well: true,
            offers: true,
            filler: Filler::Absent,
            idle: false,
            said: Vec::new(),
            copies: 0,
            drains: Drains::default(),
            wrong: None,
        }
    }

    fn check(&mut self, holds: bool, wrong: &'static str) {
        if !holds {
            self.wrong.get_or_insert(wrong);
        }
    }

    const fn listens(&self) -> bool {
        matches!(
            self.link,
            Link::Arriving(_) | Link::Took(_) | Link::Waiting(_)
        )
    }

    fn events(&self) -> Vec<Event> {
        let mut events = Vec::new();
        if self.receipt.is_some() {
            events.extend([Event::Takes, Event::Silent]);
            if self.place == Place::Grain && self.offers {
                events.push(Event::Declines);
            }
        }
        if self.sink.is_some() {
            events.extend([true, false].map(|well| Event::Replies { well }));
            if self.offers {
                events.extend([true, false].map(|gets_there| Event::SendsOn { gets_there }));
            }
        }
        match self.link {
            Link::Arriving(_) | Link::Waiting(_) => {
                events.extend((!self.idle).then_some(Event::Polls));
                events.push(Event::Quits);
            }
            Link::Took(_) => events.extend([Event::Waits, Event::Quits]),
            Link::Has(_) => {
                events.extend([true, false].map(|arrives| Event::Sends { arrives }));
                events.push(Event::Quits);
            }
            Link::Told | Link::Refused | Link::Done => {}
        }
        if self.filler == Filler::Absent && self.place != Place::Aside {
            events.push(Event::Fills);
        }
        if self.filler == Filler::There {
            events.push(Event::Reads { leaves: true });
        } else if self.place == Place::Aside {
            events.extend([true, false].map(|leaves| Event::Reads { leaves }));
        }
        events
    }

    /// The reply goes the ordinary way.
    fn goes_aside(&mut self) {
        self.place = if self.filler == Filler::There {
            Place::Lost
        } else {
            Place::Aside
        };
    }

    fn quit(&mut self) {
        self.link = Link::Done;
        if matches!(self.place, Place::Slot | Place::Hand) {
            self.goes_aside();
        }
    }

    fn step(&mut self, event: Event) {
        self.idle = false;
        if matches!(
            event,
            Event::Takes | Event::Silent | Event::Declines | Event::Replies { .. }
        ) {
            self.said.push(event);
        }
        match event {
            Event::Takes => {
                self.receipt.take().into_iter().for_each(took);
            }
            Event::Silent => self.receipt = None,
            Event::Declines => {
                self.sink.take().into_iter().for_each(Sink::release);
                if let Some(receipt) = self.receipt.take() {
                    decline(receipt, Declined::Full);
                }
                self.place = Place::Elsewhere;
            }
            Event::Replies { well } => {
                let Some(sink) = self.sink.take() else {
                    return;
                };
                self.well = well;
                if self.offers && self.listens() {
                    self.place = Place::Slot;
                } else {
                    self.goes_aside();
                }
                if well {
                    sink.complete(Ok(Reply(Box::new(()))));
                } else {
                    drop(sink);
                }
            }
            Event::SendsOn { gets_there } => {
                self.offers = false;
                if let Some(sink) = &mut self.sink {
                    sink.answer_on(None);
                }
                if gets_there {
                    self.sink.take().into_iter().for_each(Sink::release);
                    self.place = Place::Elsewhere;
                }
            }
            Event::Polls => self.poll(),
            Event::Waits => {
                self.link = match core::mem::replace(&mut self.link, Link::Done) {
                    Link::Took(answering) => {
                        Link::Waiting(Box::pin(answering.reply(Duration::from_secs(1))))
                    }
                    link @ (Link::Arriving(_)
                    | Link::Waiting(_)
                    | Link::Has(_)
                    | Link::Told
                    | Link::Refused
                    | Link::Done) => link,
                };
            }
            Event::Quits => self.quit(),
            Event::Sends { arrives } => {
                if let Link::Has(reply) = core::mem::replace(&mut self.link, Link::Done) {
                    reply.sent();
                    self.place = Place::Answered;
                    self.copies += u8::from(arrives);
                }
            }
            Event::Fills => {
                self.filler = Filler::There;
                let filler = Respond {
                    to: PEER,
                    frame: frame(Kind::Send),
                };
                let filler = Envelope::new((), filler.into(), Sink::ignore(), None);
                let queued = self
                    .silo
                    .network()
                    .is_some_and(|network| Wires::try_send(&network.aside, filler).is_ok());
                self.check(queued, "something is beside the ingress already");
            }
            Event::Reads { leaves } => self.read(leaves),
        }
        self.look();
    }

    fn poll(&mut self) {
        let mut cx = Context::from_waker(Waker::noop());
        let hears = match self.place {
            Place::Slot => true,
            Place::Grain
            | Place::Hand
            | Place::Aside
            | Place::Answered
            | Place::Framed
            | Place::Lost
            | Place::Elsewhere => false,
        };
        // Whether anything in the silo may still tell the link.
        let silent = self.receipt.is_none() && !(self.sink.is_some() && self.offers);
        let declined = self.place == Place::Elsewhere && self.offers;
        match core::mem::replace(&mut self.link, Link::Done) {
            Link::Arriving(mut arriving) => {
                let due = self.said.contains(&Event::Takes) || declined || hears || silent;
                self.link = match arriving.as_mut().poll(&mut cx) {
                    Poll::Ready(Ok(answering)) => {
                        self.check(due && !declined, "a call is taken that was not");
                        Link::Took(answering)
                    }
                    Poll::Ready(Err(why)) => {
                        self.check(declined, "a call is refused that was not");
                        self.check(why == Declined::Full, "the peer hears another reason");
                        Link::Refused
                    }
                    Poll::Pending => {
                        self.check(!due, "the link hears nothing of its call");
                        self.idle = true;
                        Link::Arriving(arriving)
                    }
                };
            }
            Link::Waiting(mut waiting) => {
                self.link = match waiting.as_mut().poll(&mut cx) {
                    Poll::Ready(Some(reply)) => {
                        self.check(hears, "a reply comes that nobody gave");
                        let kind = reply.frame().header.kind;
                        self.check(kind == self.kind(), "another reply comes");
                        self.place = Place::Hand;
                        Link::Has(reply)
                    }
                    Poll::Ready(None) => {
                        self.check(!hears && silent, "the link stops waiting too early");
                        Link::Told
                    }
                    Poll::Pending => {
                        self.check(!hears && !silent, "the link waits for nothing");
                        self.idle = true;
                        Link::Waiting(waiting)
                    }
                };
            }
            link @ (Link::Took(_) | Link::Has(_) | Link::Told | Link::Refused | Link::Done) => {
                self.link = link;
            }
        }
    }

    /// The frame that is to come back.
    const fn kind(&self) -> Kind {
        if self.well {
            Kind::Reply(CALL)
        } else {
            Kind::NoReply(CALL, CallError::NoReply)
        }
    }

    fn read(&mut self, leaves: bool) {
        let Some(envelope) = Wires::try_recv(self.aside) else {
            return self.check(false, "a reply is gone from beside the ingress");
        };
        if self.filler == Filler::There {
            self.filler = Filler::Read;
            return;
        }
        let Envelope { request, sink, .. } = envelope;
        let IngressApiRequest::Respond(Respond { to, frame }) = request else {
            return self.check(false, "the ingress reads something else");
        };
        self.check(to == PEER, "the reply goes to another silo");
        self.check(frame.header.kind == self.kind(), "another reply leaves");
        if leaves {
            sink.complete(Ok(Reply(Box::new(()))));
            self.copies += 1;
            self.place = Place::Framed;
        } else {
            sink.fail(CallError::NoReply);
            self.place = Place::Lost;
        }
    }

    /// What a drain that waits hears now.
    fn look(&mut self) {
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            match Wires::poll_recv(&mut self.released, &mut cx) {
                Poll::Ready(Some(word)) => self.drains.lost |= word.is_err(),
                Poll::Ready(None) => {
                    self.drains.over = true;
                    break;
                }
                Poll::Pending => break,
            }
        }
        let place = self.place;
        self.check(
            !self.drains.over || place.is_over(),
            "a drain ends although the silo has the reply",
        );
        self.check(
            self.drains.over || !place.is_over(),
            "a drain waits for a reply that is gone",
        );
        self.check(
            self.drains.lost == (place == Place::Lost),
            "a drain hears wrong whether the reply was lost",
        );
        self.check(self.copies <= 1, "the peer gets the reply twice");
    }

    /// What matters for how it goes on.
    fn state(&self) -> String {
        let link = match self.link {
            Link::Arriving(_) => "arriving",
            Link::Took(_) => "took",
            Link::Waiting(_) => "waiting",
            Link::Has(_) => "has",
            Link::Told => "told",
            Link::Refused => "refused",
            Link::Done => "done",
        };
        format!(
            "{link} {:?} {:?} {:?} {:?}",
            self.said,
            self.place,
            (self.receipt.is_some(), self.sink.is_some(), self.offers),
            (self.filler, self.copies, self.idle),
        )
    }

    /// What is wrong once the grain is done, the link let go and the ingress
    /// read all that is beside it.
    fn finish(mut self) -> Option<&'static str> {
        if self.sink.is_some() {
            self.step(Event::Replies { well: true });
        }
        self.receipt = None;
        self.quit();
        self.look();
        while self.filler == Filler::There || self.place == Place::Aside {
            self.step(Event::Reads { leaves: true });
        }
        self.check(self.drains.over, "a drain waits for ever");
        let again = Wires::try_recv(self.aside).is_some();
        self.check(!again, "a reply is sent again");
        self.wrong
    }
}

/// Runs every order of the events, checking after each, and after each order
/// what is left once all went on. From a state `seen` before, an order goes on
/// as from there.
fn explore(
    silo: &SiloHandle<Node>,
    aside: &mut Aside,
    seen: &mut HashMap<String, u64>,
    events: &mut Vec<Event>,
) -> Result<u64, String> {
    let mut world = World::new(silo, aside);
    for event in &*events {
        world.step(*event);
    }
    if let Some(wrong) = world.wrong {
        return Err(format!("{wrong} after {events:#?}"));
    }
    let (next, state) = (world.events(), world.state());
    if let Some(orders) = seen.get(&state) {
        return Ok(*orders);
    }
    if let Some(wrong) = world.finish() {
        return Err(format!("{wrong} once all went on after {events:#?}"));
    }
    let mut orders = u64::from(next.is_empty());
    for event in next {
        events.push(event);
        orders += explore(silo, aside, seen, events)?;
        events.pop();
    }
    seen.insert(state, orders);
    Ok(orders)
}

#[test]
fn a_reply_leaves_once_or_drains_hear_that_it_was_lost() {
    let (silo, mut aside) = node_with_aside(NOW);
    let mut seen = HashMap::new();
    let orders = explore(&silo, &mut aside, &mut seen, &mut Vec::new());
    let orders = orders.unwrap_or_else(|wrong| panic!("{wrong}"));
    std::eprintln!("{orders} orders through {} states", seen.len());
}

/// A link that stops waiting as the reply is offered hands it back: it leaves
/// once, by the ingress, and a drain waits until then.
#[rstest]
#[case::in_the_slot(&[Event::Takes, Event::Polls, Event::Replies { well: true }, Event::Quits])]
#[case::before_the_silo_took_the_call(&[Event::Replies { well: true }, Event::Quits])]
#[case::while_it_waits(&[
    Event::Takes, Event::Polls, Event::Waits, Event::Replies { well: true }, Event::Quits,
])]
#[case::in_its_hand(&[
    Event::Takes, Event::Polls, Event::Waits, Event::Replies { well: true }, Event::Polls,
    Event::Quits,
])]
fn a_reply_handed_back_leaves_once_in_a_frame(#[case] events: &[Event]) {
    let (silo, mut aside) = node_with_aside(NOW);
    let mut world = World::new(&silo, &mut aside);
    for event in events {
        world.step(*event);
    }
    assert_eq!(world.wrong, None);
    assert_eq!(world.place, Place::Aside);
    assert!(!world.drains.over, "a drain did not wait for the reply");
    world.step(Event::Reads { leaves: true });
    let heard = Drains {
        over: true,
        lost: false,
    };
    assert_eq!((world.copies, world.drains), (1, heard));
    assert_eq!(world.finish(), None);
}

/// A call whose answer brought the reply gives its turn at a full grain back
/// although the silo has no room yet for the reply.
#[test]
fn a_call_gives_its_turn_back_before_its_reply_has_room() {
    let (silo, mut ends) = node_with_ends(NOW);
    let filler = Receive {
        from: PEER,
        frame: frame(Kind::Send),
    };
    let filler = Envelope::new((), filler.into(), Sink::ignore(), None);
    let queued = silo
        .network()
        .is_some_and(|network| Wires::try_send(&network.overflow, filler).is_ok());
    assert!(queued, "the filler found no room");
    let mut call = frame(Kind::Call(CALL));
    call.header.leave = Some(Duration::from_secs(1));
    let reply = frame(Kind::Reply(CALL));
    let client = &Client::new(&silo);
    let mut settling = Box::pin(client.settle_answered_local(PEER, call, reply));
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(settling.as_mut().poll(&mut cx), Poll::Pending);
    let own = CallId {
        origin: None,
        id: CALL,
    };
    assert_eq!(Wires::try_recv(&mut ends.turns), Some((own, false)));
    assert!(Wires::try_recv(&mut ends.overflow).is_some());
}
