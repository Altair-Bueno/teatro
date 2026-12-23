//! The places of requests and of outcomes, and how they and turns come back
//! to the calls grain.

use teatro::system::CallId;

use super::Freed;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::host::ChannelsOf;

/// A place that is out.
#[derive(Debug, Clone)]
pub(crate) struct Berth<P> {
    /// The peer what holds it goes to, or came from.
    pub(crate) peer: P,
    /// Whether an outcome holds it, rather than a request.
    pub(crate) outcome: bool,
}

/// A place given back, with whether what held it came back to the silo.
type Returned<S> = (Berth<PeerOf<S>>, bool);

/// Where places come back to the calls grain.
pub(crate) struct Landing<S: Silo> {
    requests: <ChannelsOf<S> as Channels>::Sender<Returned<S>>,
    outcomes: <ChannelsOf<S> as Channels>::Sender<Returned<S>>,
    turns: <ChannelsOf<S> as Channels>::Sender<Freed<S>>,
}

/// Where the calls grain reads the turns given back.
pub(crate) type Turns<S> = <ChannelsOf<S> as Channels>::Receiver<Freed<S>>;

impl<S: Silo> Landing<S> {
    /// A channel of `capacity` for the places of requests, another for those
    /// of outcomes, and one for turns, and what the calls grain needs of each,
    /// in that order.
    pub(crate) fn open(capacity: Capacity) -> (Self, [Places<S>; 2], Turns<S>) {
        let (requests, for_requests) = Places::open(capacity);
        let (outcomes, for_outcomes) = Places::open(capacity);
        let (turns, freed) = ChannelsOf::<S>::channel(capacity);
        let landing = Self {
            requests,
            outcomes,
            turns,
        };
        (landing, [for_requests, for_outcomes], freed)
    }

    /// Where turns are given back.
    pub(crate) const fn turns(&self) -> &<ChannelsOf<S> as Channels>::Sender<Freed<S>> {
        &self.turns
    }

    /// Give back the turn of `call`, or tell that nobody knows how the call
    /// fared if it is `lost`; whether the calls grain is there to hear it. The
    /// channel has room for one word of each turn there is. A call can have
    /// two, that it is lost and later how it fared, so where channels are
    /// bounded a word can find it full, even the only one of another call. A
    /// word that is dropped costs no turn, as the next message has it once the
    /// leave of this one ended, but drains wait for it and do not end clean:
    /// for a call until it is given up, and for a one-way message as long as
    /// the silo runs.
    pub(crate) fn free(&self, call: CallId<PeerOf<S>>, lost: bool) -> bool {
        ChannelsOf::<S>::try_send(&self.turns, (call, lost)).is_ok()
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
    pub(super) landings: <ChannelsOf<S> as Channels>::Receiver<Returned<S>>,
    pub(super) out: usize,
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

    pub(super) const fn all_out(&self) -> bool {
        self.out >= self.room
    }
}
