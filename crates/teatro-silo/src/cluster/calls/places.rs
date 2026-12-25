//! The places of requests, of outcomes and of calls sent on, and how they and
//! turns come back to the calls grain.

use teatro::runtime::Fingerprint;
use teatro::system::CallId;

use super::Freed;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::host::ChannelsOf;

/// What takes a place on its way to a peer. The places of each kind are apart,
/// so that none waits for room that another kind takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rider {
    /// A one-way message, of which the silo bounds how many are on their way.
    Request,
    /// The outcome of a request.
    Outcome,
    /// A call that this silo sends on for whoever made it. Its peer answers it
    /// without waiting for a turn there, whereas an outcome waits for room in
    /// its grain's mailbox, which may take a turn that awaits such a call.
    SentOn,
}

/// Where what leaves this silo goes, among whose requests it counts.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Toward<P> {
    /// To this peer.
    Peer(P),
    /// To whichever peer listens for a grain of this interface, over a link
    /// that finds grains by name. Nobody knows which until it answers, so all
    /// that goes by name to grains of one interface counts as if it went to
    /// one peer. A message that finds no place here does not wait for one, but
    /// goes through the directory.
    Name(InterfaceKey),
}

/// Two bytes folded from the fingerprint of an interface, as a [`Toward`] is
/// part of every future that sends to another silo, and has to stay small.
///
/// Two interfaces may have the same key. All that goes by name to their grains
/// then shares the room of one peer, and messages to one may go through the
/// directory because of those to the other.
/// Nothing else follows from it: the key only says what counts together, never
/// where a message goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InterfaceKey([u8; 2]);

impl From<Fingerprint> for InterfaceKey {
    fn from(interface: Fingerprint) -> Self {
        let whole = interface.get();
        let half = whole ^ (whole >> 32);
        let [low, high, ..] = (half ^ (half >> 16)).to_le_bytes();
        Self([low, high])
    }
}

/// A place that is out.
#[derive(Debug, Clone)]
pub(crate) struct Berth<P> {
    /// Where what holds it goes to, or came from.
    pub(crate) toward: Toward<P>,
    /// What holds it.
    pub(crate) rider: Rider,
}

/// A place given back, with whether what held it came back to the silo.
type Returned<S> = (Berth<PeerOf<S>>, bool);

/// Where places come back to the calls grain.
pub(crate) struct Landing<S: Silo> {
    requests: <ChannelsOf<S> as Channels>::Sender<Returned<S>>,
    outcomes: <ChannelsOf<S> as Channels>::Sender<Returned<S>>,
    sent_on: <ChannelsOf<S> as Channels>::Sender<Returned<S>>,
    turns: <ChannelsOf<S> as Channels>::Sender<Freed<S>>,
}

/// Where the calls grain reads the turns given back.
pub(crate) type Turns<S> = <ChannelsOf<S> as Channels>::Receiver<Freed<S>>;

impl<S: Silo> Landing<S> {
    /// A channel of `capacity` for the places of requests, another for those
    /// of outcomes, a third for those of calls sent on, and one for turns, and
    /// what the calls grain needs of each, in that order.
    pub(crate) fn open(capacity: Capacity) -> (Self, [Places<S>; 3], Turns<S>) {
        let (requests, for_requests) = Places::open(capacity);
        let (outcomes, for_outcomes) = Places::open(capacity);
        let (sent_on, for_sent_on) = Places::open(capacity);
        let (turns, freed) = ChannelsOf::<S>::channel(capacity);
        let landing = Self {
            requests,
            outcomes,
            sent_on,
            turns,
        };
        (landing, [for_requests, for_outcomes, for_sent_on], freed)
    }

    /// Where turns are given back.
    pub(crate) const fn turns(&self) -> &<ChannelsOf<S> as Channels>::Sender<Freed<S>> {
        &self.turns
    }

    /// Give back the turn of `call`, or tell that nobody will know how the call
    /// fared if it is `lost`; whether the calls grain is there to hear it. This
    /// is the one word that settles the turn, and the channel has room for it:
    /// the grain counts a turn as out until it read that word, and has no more
    /// of them out than the channel holds. That a caller went away before the
    /// link answered settles nothing, and goes another way
    /// ([`Abandoned`](super::Abandoned)).
    pub(crate) fn free(&self, call: CallId<PeerOf<S>>, lost: bool) -> bool {
        ChannelsOf::<S>::try_send(&self.turns, (call, lost)).is_ok()
    }

    /// Give back the place `berth`; whether the calls grain is there to take
    /// it.
    pub(crate) fn give_back(&self, berth: Berth<PeerOf<S>>, returned: bool) -> bool {
        let landing = match berth.rider {
            Rider::Request => &self.requests,
            Rider::Outcome => &self.outcomes,
            Rider::SentOn => &self.sent_on,
        };
        ChannelsOf::<S>::try_send(landing, (berth, returned)).is_ok()
    }
}

/// The places of one kind of [`Rider`], to all peers together. No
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

#[cfg(test)]
mod tests {
    use alloc::boxed::Box;
    use alloc::string::String;
    use alloc::sync::Arc;
    use core::net::SocketAddr;

    use super::Toward;

    /// Room for an interface comes out of what these peers leave unused.
    #[test]
    fn places_are_no_larger_for_peers_with_an_address_or_a_name() {
        const fn grows<P>() -> bool {
            size_of::<Toward<P>>() > size_of::<P>()
        }
        assert!(!grows::<SocketAddr>() && !grows::<String>());
        assert!(!grows::<Box<str>>() && !grows::<Arc<str>>());
    }

    #[test]
    fn places_grow_by_two_bytes_for_peers_with_a_number() {
        assert_eq!((size_of::<Toward<u8>>(), align_of::<Toward<u8>>()), (3, 1));
    }
}
