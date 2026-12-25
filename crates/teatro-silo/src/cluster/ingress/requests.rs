//! What comes into the ingress, and what holds up the drains until it left.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::mem;
use core::task::Context;
use core::task::Poll;

use teatro::system::Allow;
use teatro::system::Frame;
use teatro::system::IngressApi;
use teatro::system::IngressApiRequest;
use teatro::system::Kind;
use teatro::system::Receive;
use teatro::system::Retry;

use super::Passage;
use super::line::AtLimit;
use super::line::Line;
use super::receipts::decline;
use super::receipts::gave_up;
use super::receipts::lose_returned;
use super::relay::Keeping;
use super::relay::Kept;
use crate::Declined;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::delivery::Times;
use crate::handle::SiloHandle;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Finished;
use crate::host::Hold;
use crate::host::Inbox;
use crate::host::Released;
use crate::host::Shut;
use crate::host::Stop;

/// What the silo's ingress takes in, and what holds up its drains until it
/// left.
pub(super) type Entry<S> = (Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, Passage<S>);

/// Where links, or the silo itself, queue what its ingress takes in.
pub(super) type Incoming<S> = Inbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>;

/// Requests on their way through the silo's ingress, and the drains that wait
/// for them.
struct Underway<S: Silo> {
    /// Held by every request taken from the inboxes since the last drain that
    /// waits for them was heard.
    held: Hold<S>,
    /// Ends with them, and tells of every reply lost.
    left: Released<S>,
    /// The same for the requests before those, while any is held.
    leaving: Vec<Released<S>>,
    waiting: Vec<Done<S>>,
}

impl<S: Silo> Underway<S> {
    fn new() -> Self {
        let (held, left) = ChannelsOf::<S>::channel(Capacity::ONE);
        Self {
            held,
            left,
            leaving: Vec::new(),
            waiting: Vec::new(),
        }
    }

    /// Let `drain` go once every request taken by now left.
    fn wait(&mut self, drain: Done<S>) {
        let (held, left) = ChannelsOf::<S>::channel(Capacity::ONE);
        self.held = held;
        self.leaving.push(mem::replace(&mut self.left, left));
        self.waiting.push(drain);
    }

    /// Whether a reply was lost, for the drains to be told of before they are
    /// [let go](Self::release).
    fn sweep(&mut self, cx: &mut Context<'_>) -> bool {
        let mut lost = false;
        while let Poll::Ready(Some(_)) = ChannelsOf::<S>::poll_recv(&mut self.left, cx) {
            lost = true;
        }
        self.leaving.retain_mut(|left| {
            loop {
                match ChannelsOf::<S>::poll_recv(left, cx) {
                    Poll::Ready(Some(_)) => lost = true,
                    Poll::Ready(None) => return false,
                    Poll::Pending => return true,
                }
            }
        });
        lost
    }

    /// Let those drains go that wait for no request any more.
    fn release(&mut self) {
        if self.leaving.is_empty() {
            self.waiting.clear();
        }
    }
}

/// The requests of one kind from peers that no mailbox of a grain holds yet,
/// until a drain has the silo take no more of them.
struct Door<S: Silo> {
    entering: Underway<S>,
    /// Where each such drain asks to be let go once those taken by then are in
    /// the mailboxes of their grains.
    shutting: Stop<S>,
    /// Whether one did: it stays so when that drain ended, or its future was
    /// dropped.
    shut: bool,
    /// Those the ingress may hold, and those that wait until it holds fewer.
    line: Line<S>,
}

impl<S: Silo> Door<S> {
    fn new(shutting: Stop<S>, limit: Capacity) -> Self {
        Self {
            entering: Underway::new(),
            shutting,
            shut: false,
            line: Line::new(limit),
        }
    }

    /// Hear the drains, and let those go that wait for no request any more.
    /// No reply is lost through this hold: they are owed to
    /// [`Requests::underway`] alone.
    fn hear(&mut self, cx: &mut Context<'_>) {
        while let Poll::Ready(Some(drain)) = ChannelsOf::<S>::poll_recv(&mut self.shutting, cx) {
            self.shut = true;
            self.entering.wait(drain);
        }
        self.entering.sweep(cx);
        self.entering.release();
    }
}

/// The requests on their way through the silo's ingress: those of other
/// silos, and the silo's own that a peer refused, or that it hands on as if
/// it had received them. Each is held from when the ingress takes it in until
/// it was handed on and its reply left, for the drains that wait for them. One
/// to be sent again is taken in at once, and waits for its time from there.
///
/// At most [`ingress_requests`](crate::ClusterConfig::ingress_requests) of
/// peers are handed out at once, and as many outcomes. Past that a call is
/// declined, and anything else is set aside here.
pub(super) struct Requests<S: Silo> {
    /// The ingress's mailbox, what the silo queues [aside](crate::cluster::Network)
    /// from it, what overflowed from it, and what the calls grain allows, the
    /// one to read first in front:
    /// they take turns, so that none holds up the others for long.
    inboxes: [Incoming<S>; 4],
    /// What the inboxes held as a drain that retired its activations was
    /// heard, which that drain waits for, and which goes first.
    queued: VecDeque<Entry<S>>,
    /// The calls and one-way messages that came back, which the ingress keeps
    /// until they leave again.
    pub(super) keeping: Keeping<S>,
    underway: Underway<S>,
    /// Where one-way requests come in, and where outcomes do. Calls count with
    /// the one-way requests, although no drain shuts the door to them.
    one_way: Door<S>,
    outcomes: Door<S>,
    /// Where each drain asks to be told of the replies lost from then on.
    began: Stop<S>,
    /// The other end of what tells the silo's tasks that it
    /// [drains](crate::cluster::Network::drains), until a drain began.
    serves: Option<Finished<S>>,
    /// Where each drain that retired its activations asks to be let go once
    /// every request taken in by then left.
    retired: Stop<S>,
    told: Vec<Done<S>>,
    /// Where the ingress hears that its silo stops, and tells of what it loses.
    stopping: Stop<S>,
    /// Whether it does, and the ingress takes nothing in any more.
    closed: bool,
    /// The stop that waits until no sender has room in the inboxes any more.
    closing: Option<Done<S>>,
}

/// Where the silo's ingress hears of each drain that has it take no more
/// one-way requests, and then no more outcomes, from peers, and that the silo
/// stops.
pub(super) fn shutting<S: Silo>(boot: &mut Boot<S>) -> [Stop<S>; 3] {
    [Shut::Requests, Shut::Outcomes, Shut::All].map(|what| {
        let (shutter, shutting) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        boot.on_shut(what, shutter);
        shutting
    })
}

/// Whether this silo may send on a frame that `origin` sent it.
pub(super) fn may_send_on<S: Silo>(silo: &SiloHandle<S>, origin: &PeerOf<S>) -> bool {
    silo.network()
        .is_some_and(|network| network.me != *origin && network.max_forwards > 0)
}

/// Whether `from` is another silo.
pub(super) fn is_peer<S: Silo>(silo: &SiloHandle<S>, from: &PeerOf<S>) -> bool {
    silo.network().is_some_and(|network| network.me != *from)
}

impl<S: Silo> Requests<S> {
    pub(super) fn new(
        inboxes: [Incoming<S>; 4],
        (began, serves): (Stop<S>, Finished<S>),
        retired: Stop<S>,
        [one_way, outcomes, stopping]: [Stop<S>; 3],
        limit: Capacity,
    ) -> Self {
        Self {
            inboxes,
            queued: VecDeque::new(),
            keeping: Keeping::new(),
            underway: Underway::new(),
            one_way: Door::new(one_way, limit),
            outcomes: Door::new(outcomes, limit),
            began,
            serves: Some(serves),
            retired,
            told: Vec::new(),
            stopping,
            closed: false,
            closing: None,
        }
    }

    /// The next request, once the drains were [heard](Self::hear). Those set
    /// aside go first, as they came before. None comes once the silo stops,
    /// while what the ingress still sends goes on.
    pub(super) fn poll_next(
        &mut self,
        silo: &SiloHandle<S>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Entry<S>>> {
        loop {
            self.hear(silo, cx);
            self.close(silo, cx);
            if self.closed {
                return Poll::Pending;
            }
            for door in [&mut self.outcomes, &mut self.one_way] {
                if let Some(held) = door.line.poll_next(silo, door.shut, cx) {
                    return Poll::Ready(Some(held));
                }
            }
            let next = match self.queued.pop_front() {
                Some(queued) => queued,
                None => match self.poll_inboxes(silo, cx) {
                    Poll::Ready(Some(held)) => held,
                    Poll::Ready(None)
                        if self.outcomes.line.is_empty() && self.one_way.line.is_empty() =>
                    {
                        return Poll::Ready(None);
                    }
                    Poll::Ready(None) | Poll::Pending => return Poll::Pending,
                },
            };
            // What is set aside is looked at again, for it to wake the task.
            if let Some(held) = self.admit(silo, next) {
                return Poll::Ready(Some(held));
            }
        }
    }

    /// The next request of the inboxes, `None` once they all ended.
    fn poll_inboxes(
        &mut self,
        silo: &SiloHandle<S>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Entry<S>>> {
        let mut ended = true;
        for _ in 0..self.inboxes.len() {
            let [first, ..] = &mut self.inboxes;
            let next = ChannelsOf::<S>::poll_recv(first, cx);
            self.inboxes.rotate_left(1);
            match next {
                Poll::Ready(Some(envelope)) => {
                    let held = self.hold(silo, &envelope);
                    return Poll::Ready(Some((envelope, held)));
                }
                Poll::Ready(None) => {}
                Poll::Pending => ended = false,
            }
        }
        if ended {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }

    /// Let `held` in, with a place among the requests of peers if it is one.
    /// `None` when it was declined, as its deadline passed or as a call found
    /// no place, or set aside until there is one.
    fn admit(&mut self, silo: &SiloHandle<S>, held: Entry<S>) -> Option<Entry<S>> {
        let (envelope, passage) = held;
        if envelope.expired(silo) {
            decline(envelope.sink, Declined::Busy);
            return None;
        }
        let IngressApiRequest::Receive(Receive { from, frame }) = &envelope.request else {
            return Some((envelope, passage));
        };
        let kind = frame.header.kind;
        let door = match kind {
            Kind::Send | Kind::Call(_) => &mut self.one_way,
            Kind::Outcome | Kind::NoOutcome(_) => &mut self.outcomes,
            Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved => return Some((envelope, passage)),
        };
        let call = matches!(kind, Kind::Call(_));
        if !is_peer(silo, from) || (door.shut && !call) {
            return Some((envelope, passage));
        }
        match door.line.place() {
            Ok(counted) => Some((envelope.counted(counted), passage)),
            Err(AtLimit) if call => {
                decline(envelope.sink, Declined::Busy);
                None
            }
            Err(AtLimit) => {
                let origin = frame.peer.as_ref().unwrap_or(from);
                let times = Times::of(silo, &frame.header, origin, false);
                door.line.set_aside(silo, (envelope, passage), times);
                None
            }
        }
    }

    /// What `envelope` holds up.
    fn hold(
        &self,
        silo: &SiloHandle<S>,
        envelope: &Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>,
    ) -> Passage<S> {
        let entering = match &envelope.request {
            IngressApiRequest::Receive(Receive { from, frame }) => {
                self.door(frame.header.kind).filter(|_| is_peer(silo, from))
            }
            IngressApiRequest::Retry(_)
            | IngressApiRequest::Respond(_)
            | IngressApiRequest::Allow(_) => None,
            IngressApiRequest::__Phantom(_, never) => match *never {},
        };
        Passage {
            held: self.underway.held.clone(),
            entering: entering.map(|door| door.entering.held.clone()),
        }
    }

    /// Where frames of `kind` come in, if a drain ever has the silo take them
    /// from peers no more.
    const fn door(&self, kind: Kind) -> Option<&Door<S>> {
        match kind {
            Kind::Send => Some(&self.one_way),
            Kind::Outcome | Kind::NoOutcome(_) => Some(&self.outcomes),
            Kind::Call(_) | Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved => None,
        }
    }

    /// Whether the silo takes a frame of `kind` that a peer sent for a grain
    /// that keeps running through its drains no more.
    pub(super) fn shuts_out(&self, kind: Kind) -> bool {
        self.door(kind).is_some_and(|door| door.shut)
    }

    /// Hear the drains, tell them of the replies lost, and let those go
    /// that wait for no request any more. A drain waits for what the
    /// inboxes hold as it is heard, and not for what keeps coming.
    ///
    /// A drain looks for losses once it is let go, so it is told of them
    /// before. And as a loss may follow the beginning of a drain at any time,
    /// that is read after the losses.
    fn hear(&mut self, silo: &SiloHandle<S>, cx: &mut Context<'_>) {
        while let Poll::Ready(Some(drain)) = ChannelsOf::<S>::poll_recv(&mut self.retired, cx) {
            for at in 0..self.inboxes.len() {
                while let Some(envelope) = ChannelsOf::<S>::try_recv(&mut self.inboxes[at]) {
                    let held = self.hold(silo, &envelope);
                    self.queued.push_back((envelope, held));
                }
            }
            self.underway.wait(drain);
        }
        self.one_way.hear(cx);
        self.outcomes.hear(cx);
        let lost = self.underway.sweep(cx);
        // Tokio's channel polls as pending, whatever it holds, once the task
        // took much in this turn.
        while let Some(drain) = match ChannelsOf::<S>::poll_recv(&mut self.began, cx) {
            Poll::Ready(drain) => drain,
            Poll::Pending => ChannelsOf::<S>::try_recv(&mut self.began),
        } {
            self.serves = None;
            self.told
                .retain(|drain| ChannelsOf::<S>::room(drain).is_some());
            self.told.push(drain);
        }
        if lost {
            for drain in &self.told {
                let _told_already_or_gone = ChannelsOf::<S>::try_send(drain, ());
            }
        }
        self.underway.release();
    }

    /// Hear whether the silo stops: then turn away what was not handed on yet,
    /// and what those still send that had room as the inboxes closed. Once none
    /// of them has room, give up what the ingress [keeps](Self::keeping): not
    /// before, as the calls grain may have said that it was let go. Tell the
    /// stop of each that is lost, and then let it go.
    fn close(&mut self, silo: &SiloHandle<S>, cx: &mut Context<'_>) {
        while let Poll::Ready(Some(stop)) = ChannelsOf::<S>::poll_recv(&mut self.stopping, cx) {
            for inbox in &mut self.inboxes {
                ChannelsOf::<S>::close(inbox);
            }
            self.closed = true;
            self.closing = Some(stop);
        }
        let Some(stop) = &self.closing else {
            return;
        };
        let tell = |lost: bool| {
            if lost {
                let _stop_gone = ChannelsOf::<S>::try_send(stop, ());
            }
        };
        let keeping = &mut self.keeping;
        let mut turn_away = |envelope| tell(turn_away(silo, keeping, envelope));
        let doors = [&mut self.outcomes, &mut self.one_way];
        let aside = doors.into_iter().flat_map(|door| door.line.give_back());
        for (envelope, _) in aside.chain(self.queued.drain(..)) {
            turn_away(envelope);
        }
        let mut ended = true;
        for inbox in &mut self.inboxes {
            loop {
                match ChannelsOf::<S>::poll_recv(inbox, cx) {
                    Poll::Ready(Some(envelope)) => turn_away(envelope),
                    Poll::Ready(None) => break,
                    Poll::Pending => {
                        ended = false;
                        break;
                    }
                }
            }
        }
        if ended {
            for (_, kept) in self.keeping.calls.drain() {
                let Kept {
                    from, frame, loss, ..
                } = kept;
                tell(give_up(silo, &from, &frame, loss));
            }
            self.closing = None;
        }
    }
}

/// Let go of `envelope`, as the silo stops, and tell whether that lost a
/// one-way message or an outcome. What a link waits on is declined, so that the
/// silo that sent it tells of it. This silo is told of any other frame, unless
/// it is a reply, whose caller stops waiting for it by itself. What the calls
/// grain let go of leaves `keeping` untold, as nobody waits for it any more, or
/// its loss was told before; whatever else that grain allows stays there.
fn turn_away<S: Silo>(
    silo: &SiloHandle<S>,
    keeping: &mut Keeping<S>,
    envelope: Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>,
) -> bool {
    let Envelope { request, sink, .. } = envelope;
    let (from, frame, loss) = match request {
        IngressApiRequest::Receive(_) if sink.waiter().is_some() => {
            decline(sink, Declined::Busy);
            return false;
        }
        IngressApiRequest::Receive(Receive { from, frame }) => (from, frame, Loss::Refused),
        IngressApiRequest::Retry(Retry {
            from, frame, loss, ..
        }) => (from, frame, loss),
        IngressApiRequest::Allow(Allow::End {
            call,
            expired: None,
        }) => {
            let _let_go = keeping.calls.remove(&call);
            return false;
        }
        IngressApiRequest::Respond(_) | IngressApiRequest::Allow(_) => return false,
        IngressApiRequest::__Phantom(_, never) => match never {},
    };
    if matches!(
        frame.header.kind,
        Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved
    ) {
        return false;
    }
    let one_way = give_up(silo, &from, &frame, loss);
    gave_up(sink);
    one_way
}

/// Tell the silo that `frame`, which came from `from` and is no reply, is lost
/// as it stops. Whether it is a one-way message or an outcome, which the stop
/// counts.
fn give_up<S: Silo>(
    silo: &SiloHandle<S>,
    from: &PeerOf<S>,
    frame: &Frame<BufferOf<S>, PeerOf<S>>,
    loss: Loss,
) -> bool {
    lose_returned(silo, from, frame, loss);
    match frame.header.kind {
        Kind::Send | Kind::Outcome | Kind::NoOutcome(_) => !frame.header.is_attempt(),
        Kind::Call(_) | Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved => false,
    }
}

#[cfg(test)]
mod model;

#[cfg(test)]
pub(super) mod tests {
    use alloc::boxed::Box;
    use alloc::sync::Arc;
    use alloc::task::Wake;
    use alloc::vec::Vec;
    use core::error::Error;
    use core::future::poll_fn;
    use core::task::Context;
    use core::task::Poll;
    use core::task::Waker;
    use core::time::Duration;

    use futures_util::poll;
    use rstest::rstest;
    use teatro::Refusal;
    use teatro::runtime::Fingerprint;
    use teatro::system::Allow;
    use teatro::system::CallId;
    use teatro::system::Frame;
    use teatro::system::Header;
    use teatro::system::IngressApi;
    use teatro::system::Kind;
    use teatro::system::Receive;
    use tokio::task::coop;

    use super::Declined;
    use super::Kept;
    use super::Passage;
    use super::Requests;
    use crate::activator::model::Node;
    use crate::activator::model::THIS;
    use crate::binding::Capacity;
    use crate::binding::Channels;
    use crate::cluster::Loss;
    use crate::context::WORDS_AND_REPLY;
    use crate::context::downcast;
    use crate::delivery::Need;
    use crate::delivery::Times;
    use crate::handle::SiloHandle;
    use crate::host::ChannelsOf;
    use crate::host::Done;
    use crate::host::Envelope;
    use crate::host::Hold;
    use crate::host::Mailbox;
    use crate::host::Owed;
    use crate::host::Receipt;
    use crate::host::Sink;
    use crate::host::Stopper;
    use crate::host::Waiter;

    type Wires = ChannelsOf<Node>;

    pub(in crate::cluster::ingress) fn frame(kind: Kind) -> Frame<Vec<u8>, u8> {
        Frame {
            header: Header {
                interface: Fingerprint::interface::<IngressApi<Vec<u8>, u8>>(),
                version: 1,
                message: Fingerprint::message::<teatro::system::Renew>(),
                kind,
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                trace: None,
            },
            key: Vec::new(),
            payload: Vec::new(),
            continuation: None,
            peer: None,
            id: None,
        }
    }

    /// The far ends of what an ingress reads.
    pub(super) struct Ends {
        pub(super) link: Mailbox<IngressApi<Vec<u8>, u8>, Node>,
        begin: Stopper<Node>,
        pub(super) retire: Stopper<Node>,
        pub(super) shutters: [Stopper<Node>; 3],
        /// Inboxes that stay empty.
        _idle: [Mailbox<IngressApi<Vec<u8>, u8>, Node>; 3],
    }

    /// An ingress that may hold as many requests, and outcomes, as `limit`
    /// says.
    pub(super) fn ingress(limit: Capacity) -> (Ends, Requests<Node>) {
        let (link, inbox) = Wires::channel(Capacity::Unbounded);
        let (aside, own) = Wires::channel(Capacity::ONE);
        let (overflow, overflowed) = Wires::channel(Capacity::ONE);
        let (allow, allowed) = Wires::channel(Capacity::ONE);
        let (begin, starts) = Wires::channel(Capacity::ONE);
        let (_serving, serves) = Wires::channel(Capacity::ONE);
        let (retire, retired) = Wires::channel(Capacity::ONE);
        let stopping = Wires::channel(Capacity::ONE);
        let (one_way, outcomes) = (Wires::channel(Capacity::ONE), Wires::channel(Capacity::ONE));
        let ends = Ends {
            link,
            begin,
            retire,
            shutters: [one_way.0, outcomes.0, stopping.0],
            _idle: [aside, overflow, allow],
        };
        let shutting = [one_way.1, outcomes.1, stopping.1];
        let inboxes = [inbox, own, overflowed, allowed];
        (
            ends,
            Requests::new(inboxes, (starts, serves), retired, shutting, limit),
        )
    }

    fn node() -> SiloHandle<Node> {
        crate::activator::model::node()
    }

    /// What a frame of `kind` holds up, once `requests` took it from a link.
    fn take(ends: &Ends, requests: &mut Requests<Node>, kind: Kind) -> Passage<Node> {
        let receive = Receive {
            from: 2,
            frame: frame(kind),
        };
        let queued = Envelope::new((), receive.into(), Sink::nobody(), None);
        assert!(Wires::try_send(&ends.link, queued).is_ok());
        let cx = &mut Context::from_waker(Waker::noop());
        let Poll::Ready(Some((_, passage))) = requests.poll_next(&node(), cx) else {
            panic!("the ingress takes nothing");
        };
        passage
    }

    /// Tells its name when woken.
    struct Named(&'static str, <Wires as Channels>::Sender<&'static str>);

    impl Wake for Named {
        fn wake(self: Arc<Self>) {
            assert!(Wires::try_send(&self.1, self.0).is_ok());
        }
    }

    /// Begins a drain when woken, and then loses a reply.
    struct Begins {
        begin: Stopper<Node>,
        told: Done<Node>,
        held: Hold<Node>,
    }

    impl Wake for Begins {
        fn wake(self: Arc<Self>) {
            assert!(Wires::try_send(&self.begin, self.told.clone()).is_ok());
            drop(Owed::<Node>::to(self.held.clone(), Need::Needed));
        }
    }

    /// A drain looks for losses as soon as it is let go, on another thread
    /// maybe, so it is told of the last one before.
    #[test]
    fn drains_hear_of_a_loss_before_they_are_let_go() {
        let silo = &node();
        let cx = &mut Context::from_waker(Waker::noop());
        let (ends, mut requests) = ingress(Capacity::Unbounded);
        let passage = take(&ends, &mut requests, Kind::Call(1));
        let (told, mut lost) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.begin, told).is_ok());
        let (done, mut finished) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.retire, done).is_ok());
        assert!(requests.poll_next(silo, cx).is_pending());

        let (names, mut woken) = Wires::channel(Capacity::Unbounded);
        for (name, waiting) in [("let go", &mut finished), ("told", &mut lost)] {
            let waker = Waker::from(Arc::new(Named(name, names.clone())));
            let cx = &mut Context::from_waker(&waker);
            assert!(Wires::poll_recv(waiting, cx).is_pending());
        }
        drop(Owed::<Node>::to(passage.held, Need::Needed));
        assert!(requests.poll_next(silo, cx).is_pending());
        let first = [(); 2].map(|()| Wires::try_recv(&mut woken));
        assert_eq!(first, [Some("told"), Some("let go")]);
    }

    /// A drain waits for a reply its grain does without, and is not told when
    /// that one is lost.
    #[test]
    fn drains_hear_nothing_of_the_loss_of_an_expendable_reply() {
        let silo = &node();
        let cx = &mut Context::from_waker(Waker::noop());
        let (ends, mut requests) = ingress(Capacity::Unbounded);
        let passage = take(&ends, &mut requests, Kind::Outcome);
        let (told, mut lost) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.begin, told).is_ok());
        let (done, mut finished) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.retire, done).is_ok());
        assert!(requests.poll_next(silo, cx).is_pending());
        assert!(Wires::poll_recv(&mut finished, cx).is_pending());
        drop(Owed::<Node>::to(passage.held, Need::Expendable));
        assert!(requests.poll_next(silo, cx).is_pending());
        assert!(Wires::poll_recv(&mut finished, cx).is_ready());
        assert!(!matches!(
            Wires::poll_recv(&mut lost, cx),
            Poll::Ready(Some(()))
        ));
    }

    /// The end of another drain's wait at the door is where this one begins
    /// here, while the ingress is hearing the drains.
    #[test]
    fn drains_that_begin_while_others_are_heard_hear_of_a_loss() {
        let silo = &node();
        let cx = &mut Context::from_waker(Waker::noop());
        let (ends, mut requests) = ingress(Capacity::Unbounded);
        let mut passage = take(&ends, &mut requests, Kind::Send);
        let (another, mut waiting) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.shutters[0], another).is_ok());
        assert!(requests.poll_next(silo, cx).is_pending());

        let (told, mut lost) = Wires::channel(Capacity::ONE);
        let waker = Waker::from(Arc::new(Begins {
            begin: ends.begin.clone(),
            told,
            held: passage.held.clone(),
        }));
        assert!(Wires::poll_recv(&mut waiting, &mut Context::from_waker(&waker)).is_pending());
        passage.entering = None;
        assert!(requests.poll_next(silo, cx).is_pending());
        assert!(Wires::poll_recv(&mut waiting, cx).is_ready());
        assert!(Wires::try_recv(&mut lost).is_some());
    }

    /// Tokio's channels poll as pending once a task took much from them in one
    /// turn, which may happen between any two that the ingress reads.
    #[test]
    fn drains_hear_of_a_loss_however_much_the_ingress_took_before() -> Result<(), Box<dyn Error>> {
        let runtime = tokio::runtime::Builder::new_current_thread().build()?;
        let silo = &node();
        for spent in 0.. {
            let (ends, mut requests) = ingress(Capacity::Unbounded);
            let passage = take(&ends, &mut requests, Kind::Call(1));
            let (told, mut lost) = Wires::channel(Capacity::ONE);
            assert!(Wires::try_send(&ends.begin, told).is_ok());
            drop(Owed::<Node>::to(passage.held, Need::Needed));
            let all_spent = runtime.block_on(async {
                for _ in 0..spent {
                    coop::consume_budget().await;
                }
                let all_spent = !coop::has_budget_remaining();
                assert!(poll!(poll_fn(|cx| requests.poll_next(silo, cx))).is_pending());
                tokio::task::yield_now().await;
                assert!(poll!(poll_fn(|cx| requests.poll_next(silo, cx))).is_pending());
                all_spent
            });
            assert!(Wires::try_recv(&mut lost).is_some(), "after {spent}");
            if all_spent {
                break;
            }
        }
        Ok(())
    }

    /// As its silo stops, the ingress takes nothing more. It declines what a
    /// link waits on, also what had room before, and tells the stop of any
    /// other one-way message.
    #[test]
    fn a_stop_turns_away_what_the_ingress_did_not_hand_on() {
        let (ends, mut requests) = ingress(Capacity::Unbounded);
        let cx = &mut Context::from_waker(Waker::noop());
        let from_a_peer = |sink| {
            let frame = frame(Kind::Send);
            Envelope::new((), Receive { from: 2, frame }.into(), sink, None)
        };
        let (Some(first), Some(second)) = (
            Wires::try_reserve(&ends.link),
            Wires::try_reserve(&ends.link),
        ) else {
            panic!("the mailbox has no room");
        };
        let (told, mut lost) = Wires::channel(Capacity::Unbounded);
        assert!(Wires::try_send(&ends.shutters[2], told).is_ok());
        assert!(requests.poll_next(&node(), cx).is_pending());
        assert!(Wires::poll_recv(&mut lost, cx).is_pending());

        let (receipt, mut answer) = Wires::channel(Capacity::ONE);
        Wires::send(first, from_a_peer(Sink::awaiting(receipt)));
        assert!(requests.poll_next(&node(), cx).is_pending());
        let Some(Ok(declined)) = Wires::try_recv(&mut answer) else {
            panic!("the link does not hear that the silo took nothing");
        };
        let declined = downcast::<Declined>(declined);
        assert!(matches!(declined, Ok(Declined::Busy)));
        assert!(Wires::poll_recv(&mut lost, cx).is_pending());

        Wires::send(second, from_a_peer(Sink::nobody()));
        assert!(requests.poll_next(&node(), cx).is_pending());
        assert_eq!(Wires::poll_recv(&mut lost, cx), Poll::Ready(Some(())));
        assert_eq!(Wires::poll_recv(&mut lost, cx), Poll::Ready(None));
    }

    /// A link that takes the reply in its answer hears too, and once, that the
    /// stopping silo did not take its frame. The stop is told of no loss, as
    /// the silo that sent the frame tells of it.
    #[rstest]
    #[case::a_call(Kind::Call(7))]
    #[case::a_message(Kind::Send)]
    fn a_stop_declines_what_a_link_awaits_the_reply_to(#[case] kind: Kind) {
        let (ends, mut requests) = ingress(Capacity::Unbounded);
        let cx = &mut Context::from_waker(Waker::noop());
        let Some(room) = Wires::try_reserve(&ends.link) else {
            panic!("the mailbox has no room");
        };
        let (told, mut lost) = Wires::channel(Capacity::Unbounded);
        assert!(Wires::try_send(&ends.shutters[2], told).is_ok());
        assert!(requests.poll_next(&node(), cx).is_pending());

        let (sender, mut words) = Wires::channel(WORDS_AND_REPLY);
        let sink = Sink::telling(Waiter::Answer(sender));
        let frame = frame(kind);
        let brought = Envelope::new((), Receive { from: 2, frame }.into(), sink, None);
        Wires::send(room, brought);
        assert!(requests.poll_next(&node(), cx).is_pending());
        let Some(Receipt::Told(Ok(declined))) = Wires::try_recv(&mut words) else {
            panic!("the link does not hear whether the silo took the frame");
        };
        let declined = downcast::<Declined>(declined);
        assert!(matches!(declined, Ok(Declined::Busy)));
        assert!(matches!(
            Wires::poll_recv(&mut words, cx),
            Poll::Ready(None)
        ));
        assert_eq!(Wires::poll_recv(&mut lost, cx), Poll::Ready(None));
    }

    /// The one-way messages that a full grain gave back are lost as the silo
    /// stops, each once, whatever the calls grain said of them last. One it let
    /// go of is none of them.
    #[test]
    fn a_stop_gives_up_each_message_that_came_back_once() {
        let (ends, mut requests) = ingress(Capacity::Unbounded);
        let cx = &mut Context::from_waker(Waker::noop());
        let call = |id| CallId {
            origin: Some(THIS),
            id,
        };
        for id in 0..4 {
            let frame = frame(Kind::Send);
            let times = Times::of(&node(), &frame.header, &THIS, true);
            let kept = Kept {
                from: 2,
                frame,
                times,
                loss: Loss::Full,
                drained: false,
                held: requests.underway.held.clone(),
            };
            assert!(requests.keeping.calls.insert(call(id), kept).is_none());
        }
        let leaves = Allow::Leave {
            call: call(1),
            until: Duration::MAX,
            offered: false,
        };
        let [expired, let_go] =
            [(2, Some(Refusal::Full)), (3, None)].map(|(id, expired)| Allow::End {
                call: call(id),
                expired,
            });
        for word in [leaves, expired, let_go] {
            let word = Envelope::internal((), word.into());
            assert!(Wires::try_send(&ends.link, word).is_ok());
        }
        let (told, mut lost) = Wires::channel(Capacity::Unbounded);
        assert!(Wires::try_send(&ends.shutters[2], told).is_ok());
        assert!(requests.poll_next(&node(), cx).is_pending());
        for _ in 0..3 {
            assert_eq!(Wires::poll_recv(&mut lost, cx), Poll::Ready(Some(())));
        }
        assert_eq!(Wires::poll_recv(&mut lost, cx), Poll::Ready(None));
        assert!(requests.keeping.calls.is_empty());
    }

    /// A drain that has the silo take no more one-way messages, or outcomes,
    /// from peers waits for one taken before until its grain's mailbox holds
    /// it, and not until its reply left, for which it waits elsewhere. What
    /// comes later holds it up no more than a frame of another kind does.
    #[rstest]
    #[case(Kind::Send, 0, Kind::Outcome)]
    #[case(Kind::Outcome, 1, Kind::Send)]
    fn drains_wait_at_the_door_until_mailboxes_hold_what_came(
        #[case] kind: Kind,
        #[case] door: usize,
        #[case] other: Kind,
    ) {
        let silo = &node();
        let cx = &mut Context::from_waker(Waker::noop());
        let (ends, mut requests) = ingress(Capacity::Unbounded);
        let mut before = take(&ends, &mut requests, kind);
        let _another = take(&ends, &mut requests, other);
        let (drain, mut waiting) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.shutters[door], drain).is_ok());
        assert!(!requests.shuts_out(kind));
        let _after = take(&ends, &mut requests, kind);
        assert!(requests.shuts_out(kind));
        assert!(!requests.shuts_out(other));
        assert!(Wires::poll_recv(&mut waiting, cx).is_pending());
        before.entering = None;
        assert!(requests.poll_next(silo, cx).is_pending());
        assert!(Wires::poll_recv(&mut waiting, cx).is_ready());
        drop(before.held);
    }
}
