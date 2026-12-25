//! Turns in the queues that the calls grain keeps for full grains.

use core::time::Duration;

use teatro::CallError;

use crate::binding::Silo;
use crate::cluster::Abandoned;
use crate::cluster::PeerOf;
use crate::delivery::Delivery;
use crate::delivery::loss::refused;
use crate::flavor::Crosses;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::ReplyReceiver;

/// The turn of a call or a one-way message in the queue of its grain, which the
/// calls grain gave it: it may wait for room at that grain until `ends`.
/// Dropping it gives the turn back, unless what has it was handed to a link,
/// which does so as it settles that.
pub(crate) struct Turn<S: Silo> {
    silo: Waiting<S>,
    pub(super) call: Option<CallOf<S>>,
    pub(super) ends: Duration,
}

/// A call that silo `S` sent.
type CallOf<S> = teatro::system::CallId<PeerOf<S>>;

impl<S: Silo> Turn<S> {
    /// The turn of `call`, which waits for room until `ends` at most.
    pub(crate) fn of(silo: &SiloHandle<S>, call: CallOf<S>, ends: Duration) -> Self {
        Self {
            silo: silo.waiting(),
            call: Some(call),
            ends,
        }
    }

    /// Somebody else gives the turn back: the link the call is handed to, or
    /// the ingress, which keeps the call.
    pub(crate) fn hand(mut self) {
        self.call = None;
    }

    /// Nobody will know how the call fared: the turn stays out until its leave
    /// ended. This settles it, as giving it back does.
    pub(crate) fn lose(mut self) {
        if let Some(call) = self.call.take()
            && let Some(silo) = self.silo.hold()
        {
            free(&silo, call, true);
        }
    }

    /// Whoever sent the call goes away before its link answered, which settles
    /// the turn later. Tells the calls grain without waiting, unless its
    /// mailbox is full: then drains wait until the link settles the turn, or
    /// for a call until that is given up.
    fn abandon(mut self) {
        if let Some(call) = self.call.take()
            && let Some(silo) = self.silo.hold()
            && let Some(network) = silo.network()
        {
            let gone = Abandoned { call };
            let _calls_busy = network.calls.try_deliver(&silo, (), gone, |key, msg| {
                Envelope::internal(key, msg.into())
            });
        }
    }

    /// The [`id`](teatro::system::CallId::id) of what has the turn, which this
    /// silo made.
    pub(super) fn id(&self) -> Option<u64> {
        self.call.as_ref().map(|call| call.id)
    }

    /// The id of the call that has the turn, if this silo awaits its reply.
    pub(super) fn awaited(&self) -> Option<u64> {
        let call = self.call.as_ref()?;
        call.origin.is_none().then_some(call.id)
    }
}

impl<S: Silo> Drop for Turn<S> {
    fn drop(&mut self) {
        if let Some(call) = self.call.take()
            && let Some(silo) = self.silo.hold()
        {
            free(&silo, call, false);
        }
    }
}

/// A frame that a link has, and what its sender knows of the turn of the call
/// in it, if it has one. Dropped before the link answered, it says that its
/// sender went away; the turn is settled as the link answers, or later by the
/// link if it takes the call.
pub(super) struct Lent<S: Silo> {
    pub(super) answer: ReplyReceiver<S>,
    pub(super) turn: Option<Turn<S>>,
}

impl<S: Silo> Lent<S> {
    /// Stop listening: what the link answered by now, if it did. Any later
    /// answer settles the turn by itself.
    pub(super) fn close(&mut self) -> Option<Result<crate::host::Reply, CallError>> {
        use crate::binding::Channels as _;
        ChannelsOf::<S>::close(&mut self.answer);
        ChannelsOf::<S>::try_recv(&mut self.answer)
    }
}

impl<S: Silo> Drop for Lent<S> {
    fn drop(&mut self) {
        let Some(turn) = self.turn.take() else {
            return;
        };
        match self.close() {
            Some(answer) if refused(&answer) => drop(turn),
            // The link settles it, or its answer did.
            Some(_) => turn.hand(),
            None => turn.abandon(),
        }
    }
}

/// Give back, without waiting, the turn of `call`, as [`give_back`](crate::delivery::place::give_back) does with
/// a place, or tell that nobody will know how the call fared if it is `lost`.
/// Whoever has the turn does so once, and the channel has room for that.
fn free<S: Silo>(silo: &SiloHandle<S>, call: CallOf<S>, lost: bool) {
    if silo
        .network()
        .is_some_and(|network| network.landing.free(call, lost))
    {
        nudge(silo);
    }
}

/// Have the calls grain go on with what came back, and with its queues,
/// without waiting, unless its mailbox is full, which already holds its next
/// turn.
pub(crate) fn nudge<S: Silo>(silo: &SiloHandle<S>) {
    let Some(network) = silo.network() else {
        return;
    };
    let _calls_busy = network
        .calls
        .try_deliver(silo, (), crate::cluster::Landed, |key, msg| {
            Envelope::internal(key, msg.into())
        });
}

impl<F> Delivery<F> {
    /// Give back the `turn` of what does not leave on it, and expect the
    /// reply of a call no more, as it comes another way or never.
    pub(super) async fn step_aside<S>(silo: &SiloHandle<S>, turn: Turn<S>)
    where
        S: Silo,
        F: Crosses<S>,
    {
        let id = turn.awaited();
        drop(turn);
        if let Some(id) = id {
            Self::forget(silo, id).await;
        }
    }
}
