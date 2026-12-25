//! Draining and handing over, fencing and eviction.

use alloc::vec::Vec;
use core::hash::Hash;
use core::time::Duration;

use teatro::GrainInterface;

use super::Activator;
use super::Asking;
use super::Drain;
use super::Draining;
use super::Evict;
use super::Offer;
use super::Overdue;
use super::Parked;
use super::Parking;
use super::Plan;
use super::Relocated;
use super::Retired;
use super::Slot;
use super::Stage;
use super::Whereabouts;
use super::directory::is_me;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::delivery::Need;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Stopper;

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Activator<I, S, F, Q> {
    /// Hand every activation a clone of `done` to hold until it ends, and
    /// start no more, but for the outcomes of calls. That goes for a fenced
    /// one too while the directory is asked about its grain. The
    /// [last](Drain::last) drain waits for no sender, as a pinned grain may go
    /// on sending, and what a sender waits for starts nothing any more. If its
    /// window passed already, it waits for no activation either: the silo's
    /// membership hears of one that still runs, so that it keeps the claims,
    /// and unlike [`overdue`](Self::overdue) that gives up no message.
    pub(super) fn drain(&mut self, silo: &SiloHandle<S>, Drain { done, until, last }: Drain<S>) {
        if !self.stage.draining() {
            self.drained_at = self.questions;
        }
        // Once a drain gave up waiting, the last one still finds it so.
        if !last || !self.stage.draining() {
            self.stage = Stage::Draining;
        }
        self.closed |= last;
        let late = last && until.is_some_and(|until| until <= silo.binding().now());
        let done = if late {
            self.outlast(silo);
            ChannelsOf::<S>::channel(Capacity::ONE).0
        } else {
            done
        };
        for active in self.slots.values().filter_map(Slot::active) {
            let _ended = ChannelsOf::<S>::try_send(&active.stopper, done.clone());
        }
        self.forget_gone();
        if late {
            return;
        }
        let handing = self.handing.iter();
        self.asking
            .extend(handing.map(|(stopper, _)| (stopper.clone(), done.clone())));
        let asked = self.generations;
        if !last {
            self.drains.push(Draining { done, until, asked });
        }
    }

    /// Forget the drains that no longer wait, and the activations that
    /// handed everything on.
    fn forget_gone(&mut self) {
        self.drains
            .retain(|drain| ChannelsOf::<S>::room(&drain.done).is_some());
        self.handing
            .retain(|(stopper, _)| ChannelsOf::<S>::room(stopper).is_some());
    }

    /// Have the drains, those already running too, wait for the activation
    /// behind `stopper`, which hands requests on, until `window` if it gives
    /// them up then.
    pub(super) fn handing(&mut self, stopper: Stopper<S>, window: Option<Duration>) {
        self.forget_gone();
        let drains = self.drains.iter();
        self.asking
            .extend(drains.map(|drain| (stopper.clone(), drain.done.clone())));
        self.handing.push((stopper, window));
    }

    /// The generation of the oldest activation that is the last of its grain
    /// here, if any runs, as far as the activator heard. One that another
    /// follows holds the drains that asked it to retire by itself.
    pub(super) fn oldest(&self) -> Option<u64> {
        let running = self.slots.values().filter_map(Slot::active);
        running.map(|active| active.generation).min()
    }

    /// Let each drain finish once no activation that it asked to retire runs
    /// here any more, and no sender waits for the directory to say where a
    /// grain lives. One whose window passed goes now.
    pub(super) fn settle_drain(&mut self) {
        self.letting_go = None;
        if self.drains.is_empty() {
            return;
        }
        let asked = self.slots.values().any(|slot| match slot {
            Slot::Pending { parked, .. } => parked.iter().any(Asking::waits),
            Slot::Active(_) | Slot::Elsewhere { .. } => false,
        });
        if !asked {
            let oldest = self.oldest();
            self.drains
                .retain(|drain| oldest.is_some_and(|oldest| oldest <= drain.asked));
        }
    }

    /// Hand the activation behind `offer`, which ended, the mailbox
    /// `parking` kept for the messages of its grain `key` as it retired, and
    /// have the drains wait until it sent them on. Its last cutoff is the end
    /// of the last window among the drains that still wait. When its task is
    /// gone, they are given up by the end of the turn.
    fn hand_parked(
        &mut self,
        key: &I::Key,
        parking: Option<Parking<I, S, Q>>,
        offer: &Offer<I, S, Q>,
    ) {
        let Some((_, inbox)) = parking else {
            return;
        };
        self.forget_gone();
        let windows = self.drains.iter().map(|drain| drain.until);
        let until = windows.max_by_key(|until| (until.is_none(), *until));
        let until = until.flatten();
        let (stopper, stop) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let parked = Parked {
            key: key.clone(),
            inbox,
            stop,
            until,
        };
        match ChannelsOf::<S>::try_send(offer, parked) {
            Ok(()) => self.handing(stopper, until),
            Err(Parked { inbox, .. }) => self.abandoned.push(inbox),
        }
    }

    /// Have the silo keep its claims if an activation still runs as the window
    /// of a drain passed.
    fn outlast(&self, silo: &SiloHandle<S>) {
        if self.oldest().is_some()
            && let Some(network) = silo.network()
        {
            let _membership_gone = ChannelsOf::<S>::try_send(&network.outlasted, ());
        }
    }

    /// The window of a drain passed at `until`: let the drain go once the
    /// activations that send messages of their grains on until then gave up
    /// the rest. When an activation still runs, the silo's membership hears of
    /// it before the drain does, so that it keeps the claims. Unless another
    /// drain still waits here, give up the messages taken in for the
    /// activations still retiring, and drop every sender waiting for such an
    /// activation or for the directory.
    pub(super) fn overdue(&mut self, silo: &SiloHandle<S>, Overdue { done, until }: Overdue<S>) {
        self.outlast(silo);
        self.forget_gone();
        if self.drains.is_empty() {
            self.stage = Stage::Overdue;
            for slot in self.slots.values_mut() {
                let waiting = match slot {
                    Slot::Active(active) => {
                        let parking = active.parking.take();
                        self.abandoned.extend(parking.map(|(_, inbox)| inbox));
                        &mut active.waiting
                    }
                    Slot::Pending { parked, .. } => parked,
                    Slot::Elsewhere { .. } => continue,
                };
                let lost =
                    |asking: &Asking<I, S, Q>| asking.waits() && asking.need != Need::Expendable;
                self.turned_away.extend(waiting.drain(..).filter(lost));
            }
        }
        let lapsing = self
            .handing
            .iter()
            .filter(|(_, window)| window.is_some_and(|window| window <= until));
        self.asking
            .extend(lapsing.map(|(stopper, _)| (stopper.clone(), done.clone())));
        self.letting_go = Some(done);
    }

    pub(super) fn retired(
        &mut self,
        silo: &SiloHandle<S>,
        Retired {
            key,
            generation,
            offer,
        }: Retired<I, S, Q>,
    ) -> Plan<I, S, Q> {
        if let Some(Slot::Pending { previous, .. }) = self.slots.get_mut(&key)
            && let Some(ended) = previous.take_if(|previous| previous.generation == generation)
        {
            self.hand_parked(&key, ended.parking, &offer);
            return Plan::Done;
        }
        let ended = matches!(
            self.slots.get(&key),
            Some(Slot::Active(active)) if active.generation == generation
        );
        if !ended {
            return Plan::Done;
        }
        let (parking, waiting, claim) = match self.slots.remove(&key) {
            Some(Slot::Active(active)) => (active.parking, active.waiting, active.claim),
            Some(_) | None => (None, Vec::new(), None),
        };
        let nothing_kept = parking.is_none() && waiting.is_empty();
        self.hand_parked(&key, parking, &offer);
        match claim {
            Some(claim) if nothing_kept => Plan::Release(key, claim),
            Some(claim) => self.hand(silo, key, claim, waiting),
            None => Plan::Done,
        }
    }

    pub(super) fn relocated(
        &mut self,
        silo: &SiloHandle<S>,
        Relocated { key, peers, from }: Relocated<I, S>,
    ) {
        let here = peers.iter().any(|peer| is_me(silo, peer));
        if is_me(silo, &from) {
            return if here {
                self.lose_track(silo, key);
            } else {
                self.learn(silo, key, peers);
            };
        }
        // Only the holder is believed, and for no longer than what this silo
        // learnt itself: the holder may only remember where the grain is.
        let since = match self.slots.get(&key) {
            Some(Slot::Elsewhere {
                at: Whereabouts::One(at),
                since,
            }) if *at == from => *since,
            // It tells of one silo, not of all that serve the grain.
            Some(Slot::Elsewhere {
                at: Whereabouts::Among(_),
                ..
            }) => return self.leave_out(silo, key, &from),
            Some(_) | None => return,
        };
        self.slots.remove(&key);
        if here {
            self.lose_track(silo, key);
        } else if let Some(at) = Whereabouts::of(peers) {
            self.remember(key, at, since);
        }
    }

    /// Fence the silo, whose claims lapse at `lapse`: every activation
    /// serves nothing past the fence's deadline, nothing is handed to it
    /// any more, and every remembered location is forgotten. Until the
    /// silo renewed its lease, every sender, those already waiting for the
    /// directory too, learns how long until the claims lapse. On a draining
    /// silo, that goes only for senders to a grain whose activation still runs
    /// here, as in [`redirect`](Self::redirect): the others wait for the
    /// directory's answer, which may name another silo, and
    /// [`settle_draining`](Self::settle_draining) tells them of any other.
    pub(super) fn fence(&mut self, silo: &SiloHandle<S>, lapse: Duration) {
        let lapse = self.lapse.map_or(lapse, |before| before.min(lapse));
        self.lapse = Some(lapse);
        let deadline = Self::deadline(silo, lapse);
        let draining = self.stage.draining();
        self.slots.retain(|slot| match slot {
            Slot::Active(active) => {
                active.fence(deadline);
                for reply in active.waiting.drain(..) {
                    Self::refuse(silo, &reply, lapse);
                }
                true
            }
            Slot::Pending {
                parked,
                fenced,
                previous,
                ..
            } => {
                if previous.is_some() || !draining {
                    for reply in parked.drain(..) {
                        Self::refuse(silo, &reply, lapse);
                    }
                }
                *fenced = true;
                true
            }
            Slot::Elsewhere { .. } => false,
        });
    }

    pub(super) fn evict(&mut self, silo: &SiloHandle<S>, Evict { key, peer }: Evict<I, S>) {
        if is_me(silo, &peer) {
            self.lose_track(silo, key);
        } else {
            self.leave_out(silo, key, &peer);
        }
    }

    /// Send no more messages for `key` to `peer`, until the directory names it
    /// again: any other silo remembered to serve the grain still gets them.
    fn leave_out(&mut self, silo: &SiloHandle<S>, key: I::Key, peer: &PeerOf<S>) {
        if let Some(Slot::Elsewhere { at, .. }) = self.slots.get_mut(&key)
            && at.leave_out(peer)
        {
            self.slots.remove(&key);
            self.lose_track(silo, key);
        }
    }
}
