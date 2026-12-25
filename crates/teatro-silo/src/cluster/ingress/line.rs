//! How many requests of its peers the ingress holds at once, and what it sets
//! aside while it holds as many as it may.

use alloc::collections::VecDeque;
use core::mem;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use teatro::CallError;
use teatro::system::IngressApiRequest;

use super::alarm::Alarm;
use super::receipts::decline;
use super::requests::Entry;
use crate::Declined;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::delivery;
use crate::delivery::Times;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Hold;
use crate::host::Released;

/// The place of a request that a peer sent among those the ingress holds,
/// which the next one gets once this is dropped. It holds a channel for
/// replies, as a [`Hold`] does, to move wherever a request does.
pub(crate) struct Counted<S: Silo>(Hold<S>);

impl<S: Silo> Drop for Counted<S> {
    fn drop(&mut self) {
        // The channel has room for a word from each place given out.
        let _ingress_gone = ChannelsOf::<S>::try_send(&self.0, Err(CallError::NoReply));
    }
}

/// The places among the requests that the ingress holds.
struct Places<S: Silo> {
    left: usize,
    given: Hold<S>,
    back: Released<S>,
}

impl<S: Silo> Places<S> {
    /// As many as `limit` says, and as the binding's channels hold words:
    /// `None` where nothing is counted.
    fn new(limit: Capacity) -> Option<Self> {
        let bound = limit.limit()?;
        let (given, back) = ChannelsOf::<S>::channel(limit);
        let left = ChannelsOf::<S>::room(&given).map_or(bound, |room| room.min(bound));
        Some(Self { left, given, back })
    }

    /// A place counts as given out until the word that it came back was read,
    /// so there are never more words than the channel holds. They are read
    /// once no place is left.
    fn take(&mut self) -> Option<Counted<S>> {
        if self.left == 0 {
            while ChannelsOf::<S>::try_recv(&mut self.back).is_some() {
                self.left += 1;
            }
        }
        self.left = self.left.checked_sub(1)?;
        Some(Counted(self.given.clone()))
    }

    /// Have the next place that comes back wake the ingress.
    fn listen(&mut self, cx: &mut Context<'_>) {
        while let Poll::Ready(Some(_)) = ChannelsOf::<S>::poll_recv(&mut self.back, cx) {
            self.left += 1;
        }
    }
}

/// A request set aside, whose sender did not hear that the silo took it.
struct Aside<S: Silo> {
    held: Entry<S>,
    times: Times,
    /// When it is declined, unless its leave ended before.
    ends: Duration,
}

impl<S: Silo> Aside<S> {
    fn first_end(&self) -> Duration {
        self.times
            .leave
            .map_or(self.ends, |leave| leave.min(self.ends))
    }

    /// Why it is declined `now`, if it is.
    fn over(&self, now: Duration) -> Option<Declined> {
        if now >= self.ends {
            Some(Declined::Busy)
        } else {
            self.times
                .leave
                .is_some_and(|leave| now >= leave)
                .then_some(Declined::Full)
        }
    }
}

/// The ingress holds as many requests as it may.
pub(super) struct AtLimit;

/// The requests of peers that are counted together: how many more the ingress
/// may hold, and those that wait until it holds fewer, in the order they came.
///
/// These wait here rather than in an inbox, as replies come through the same
/// ones, and may be what frees a place.
pub(super) struct Line<S: Silo> {
    places: Option<Places<S>>,
    aside: VecDeque<Aside<S>>,
    /// Rings when the first of those set aside is over, or before.
    alarm: Alarm<S>,
}

impl<S: Silo> Line<S> {
    pub(super) fn new(limit: Capacity) -> Self {
        Self {
            places: Places::new(limit),
            aside: VecDeque::new(),
            alarm: Alarm::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.aside.is_empty()
    }

    /// Those set aside, which wait no longer.
    pub(super) fn give_back(&mut self) -> impl Iterator<Item = Entry<S>> {
        mem::take(&mut self.aside)
            .into_iter()
            .map(|aside| aside.held)
    }

    /// A place for a request that just came, unless others wait for one or
    /// none is counted. A place may have come back since the ingress looked at
    /// those that wait, on another thread.
    pub(super) fn place(&mut self) -> Result<Option<Counted<S>>, AtLimit> {
        if !self.aside.is_empty() {
            return Err(AtLimit);
        }
        self.places
            .as_mut()
            .map_or(Ok(None), |places| places.take().map(Some).ok_or(AtLimit))
    }

    /// Set `held` aside, a request with `times`. It waits no longer than one
    /// that found no room in the ingress's mailbox.
    pub(super) fn set_aside(&mut self, silo: &SiloHandle<S>, held: Entry<S>, times: Times) {
        let ends = held
            .0
            .deadline()
            .unwrap_or_else(|| delivery::until::<S>(silo, times.deadline));
        let aside = Aside { held, times, ends };
        self.alarm.advance(silo, aside.first_end());
        self.aside.push_back(aside);
    }

    /// The next of those set aside, once there is a place for it, which takes
    /// none once the silo is `shut` to its kind: it is then on its way to be
    /// declined, or to a grain that the drain does not keep. Declines those
    /// that are over. The envelope keeps when it is declined, as the wait for
    /// its grain ends then too.
    pub(super) fn poll_next(
        &mut self,
        silo: &SiloHandle<S>,
        shut: bool,
        cx: &mut Context<'_>,
    ) -> Option<Entry<S>> {
        if self.aside.is_empty() {
            return None;
        }
        while self.alarm.poll(silo, cx) {
            self.decline_over(silo);
        }
        if self.aside.is_empty() {
            return None;
        }
        let counted = match &mut self.places {
            Some(places) if !shut => {
                places.listen(cx);
                Some(places.take()?)
            }
            Some(_) | None => None,
        };
        let Aside { held, times, ends } = self.aside.pop_front()?;
        let (mut envelope, passage) = held;
        if let IngressApiRequest::Receive(receive) = &mut envelope.request {
            times.stamp(silo.binding().now(), &mut receive.frame.header);
        }
        Some((envelope.expiring(ends).counted(counted), passage))
    }

    /// Decline those that are over, and ring again for the first of the others.
    fn decline_over(&mut self, silo: &SiloHandle<S>) {
        let now = silo.binding().now();
        for aside in mem::take(&mut self.aside) {
            if let Some(why) = aside.over(now) {
                decline(aside.held.0.sink, why);
            } else {
                self.aside.push_back(aside);
            }
        }
        if let Some(next) = self.aside.iter().map(Aside::first_end).min() {
            self.alarm.set(silo, next);
        }
    }
}
