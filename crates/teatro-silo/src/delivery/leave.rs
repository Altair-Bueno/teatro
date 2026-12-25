//! Asking the calls grain whether a message may leave the silo.

use core::time::Duration;

use teatro::Refusal;

use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::Berth;
use crate::cluster::BufferOf;
use crate::cluster::Callee;
use crate::cluster::Expect;
use crate::cluster::Forget;
use crate::cluster::InLine;
use crate::cluster::PeerOf;
use crate::cluster::Rider;
use crate::cluster::Sort;
use crate::cluster::Toward;
use crate::cluster::Waits;
use crate::cluster::calls;
use crate::delivery::Delivery;
use crate::delivery::place::Place;
use crate::delivery::times::until;
use crate::delivery::turn::Turn;
use crate::flavor::Crosses;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::ReplyReceiver;
use crate::host::recv_until;

/// A call, or a one-way message that goes `toward` a peer, that asked the calls
/// grain to leave. Dropped before it heard that it may, it gives back the turn
/// or the place it may have been granted meanwhile.
struct Asking<'a, S: Silo> {
    silo: &'a SiloHandle<S>,
    toward: Option<Toward<PeerOf<S>>>,
    granted: ReplyReceiver<S>,
}

/// A call or a one-way message that may leave. Dropped, it gives back the turn
/// or the place it has.
pub(super) struct Leaving<S: Silo> {
    /// The grain it is for.
    pub(super) to: Callee<BufferOf<S>>,
    /// Its [`id`](teatro::system::CallId::id).
    pub(super) id: u64,
    /// Its place in the order of all that leave the silo.
    pub(super) order: u64,
    /// Its turn, if its grain has a queue.
    pub(super) turn: Option<Turn<S>>,
    /// The place of a one-way message without a turn.
    pub(super) place: Option<Place<S>>,
    /// Whether it waited for its turn.
    pub(super) waited: bool,
    /// Whether it must not leave by name, as no place was free. It has neither
    /// a turn nor a place then.
    pub(super) crowded: bool,
}

impl<S: Silo> Asking<'_, S> {
    /// How it leaves, if `reply` tells that it may.
    fn leaving(&self, reply: crate::host::Reply) -> Option<Leaving<S>> {
        type Granted<S> = crate::cluster::Departure<BufferOf<S>>;
        let departure = *reply.0.downcast::<Granted<S>>().ok()?;
        let id = departure.id?;
        let silo = self.silo;
        let turn = departure.turn.map(|ends| {
            let origin = self.toward.is_some().then(|| silo.network());
            let origin = origin.flatten().map(|network| network.me.clone());
            Turn::of(silo, teatro::system::CallId { origin, id }, ends)
        });
        let place = self
            .toward
            .as_ref()
            .filter(|_| turn.is_none() && !departure.crowded)
            .map(|toward| {
                let berth = Berth {
                    toward: toward.clone(),
                    rider: Rider::Request,
                };
                Place::settling(silo, berth, false)
            });
        Some(Leaving {
            to: departure.to,
            id,
            order: departure.place,
            turn,
            place,
            waited: departure.waited,
            crowded: departure.crowded,
        })
    }
}

impl<S: Silo> Drop for Asking<'_, S> {
    fn drop(&mut self) {
        use crate::binding::Channels as _;
        ChannelsOf::<S>::close(&mut self.granted);
        while let Some(reply) = ChannelsOf::<S>::try_recv(&mut self.granted) {
            drop(reply.ok().and_then(|reply| self.leaving(reply)));
        }
    }
}

impl<F> Delivery<F> {
    /// Ask that a call or a one-way message may leave for the grain
    /// `to`, a call once the silo awaits its reply, and return how:
    /// while that grain has a queue and it `queues`, once it has a
    /// turn, in the `order` it got when it asked before, if it did,
    /// and a one-way message without a turn once it has a place, or at
    /// once when it is to go by name and none is free.
    ///
    /// # Errors
    ///
    /// [`Refusal::Full`] when it was in the queue of its grain at the
    /// `deadline`. [`Refusal::Other`] when it had no place until then,
    /// or the silo awaits as many replies as it may.
    pub(super) async fn expect<S>(
        silo: &SiloHandle<S>,
        to: Callee<BufferOf<S>>,
        sort: Sort<S>,
        deadline: Option<Duration>,
        (queues, order): (bool, Option<u64>),
    ) -> Result<Leaving<S>, Refusal>
    where
        S: Silo,
        F: Crosses<S>,
    {
        let (grant, granted) = ChannelsOf::<S>::channel(Capacity::from_const(3));
        let toward = match &sort {
            Sort::Call { .. } => None,
            Sort::OneWay { toward } => Some(toward.clone()),
        };
        let mut asking = Asking {
            silo,
            toward,
            granted,
        };
        let until = until(silo, deadline);
        let expect = Expect::<S> {
            to,
            queues,
            place: order,
            sort,
            until,
            grant,
        };
        Self::to_pinned(silo, calls::<S>, (), expect, None, |key, msg| {
            Envelope::internal(key, msg.into())
        })
        .await
        .map_err(|_calls_gone| Refusal::Other)?;
        let mut stuck = Refusal::Other;
        let mut answer = ChannelsOf::<S>::recv(&mut asking.granted).await;
        while let Some(Ok(reply)) = answer {
            if reply.0.is::<InLine>() {
                stuck = Refusal::Full;
            } else if !reply.0.is::<Waits>() {
                return asking.leaving(reply).ok_or(Refusal::Other);
            }
            answer = recv_until(silo, &mut asking.granted, until).await;
        }
        Err(stuck)
    }

    /// Expect the reply of the call `id` no more: it did not leave.
    pub(super) async fn forget<S>(silo: &SiloHandle<S>, id: u64)
    where
        S: Silo,
        F: Crosses<S>,
    {
        let _calls_gone = Self::to_pinned(silo, calls::<S>, (), Forget { id }, None, |key, msg| {
            Envelope::internal(key, msg.into())
        })
        .await;
    }
}
