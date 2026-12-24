//! The reminders of a table, and the earliest of their deadlines.

use alloc::vec::Vec;
use core::cmp::Reverse;
use core::time::Duration;

use teatro::GrainInterface;
use teatro::runtime::DecodeMail;
use teatro::system::ReminderName;

use super::Earliest;
use super::Entry;
use super::Flight;
#[cfg(doc)]
use super::Reminders;
use super::Request;
use super::Table;
use super::TableTime;
use super::Timing;
use crate::binding::Route;
use crate::cluster::CodecOf;
use crate::config::Pacing;
use crate::host::Implemented;

impl<Q: Clone> Request<Q> {
    /// The request for grains of `I` on `silo`; `None` when it came
    /// encoded and `silo` cannot decode it.
    pub(super) fn of<S, I>(&self, silo: &S) -> Option<Implemented<I, S>>
    where
        S: Route<I, Implements: DecodeMail<CodecOf<S>>>,
        I: GrainInterface,
        Implemented<I, S>: From<Q>,
    {
        match self {
            Self::Typed(request) => Some(request.clone().into()),
            Self::Encoded(message, payload) => {
                let network = silo.network()?;
                <S as Route<I>>::Implements::decode_mail(&network.codec, *message, payload).ok()
            }
        }
    }
}

impl<Q> Entry<Q> {
    /// The reminder that the start numbered `armed` sets at `now`.
    pub(super) fn started(
        armed: u64,
        now: TableTime,
        (schedule, ttl, pacing, firings): Timing,
        request: Request<Q>,
    ) -> Self {
        let due = now.after(schedule.due);
        let expires = due.zip(ttl).and_then(|(due, ttl)| due.after(ttl));
        Self {
            due,
            expires: expires.filter(|_| schedule.period.is_none()),
            ttl,
            period: schedule.period,
            pacing,
            firings,
            request,
            again: None,
            armed,
            flight: None,
            counted: None,
            attempts: 0,
            ran: false,
            failures: 0,
        }
    }

    /// When the reminder grain is to look at this reminder again: when it is
    /// due, or when its last firing is to be delivered again, if sooner. A
    /// one-shot is also looked at when it expires, to be given up, and one
    /// whose firing is on its way waits for that alone, or to send it, once
    /// counted.
    pub(super) fn wake(&self) -> Option<TableTime> {
        if self.counted.is_some() {
            return self.counted;
        }
        let until = self.flight.map(|flight| flight.until);
        let due = self
            .due
            .filter(|_| until.is_none() || self.period.is_some());
        let expires = self
            .expires
            .filter(|_| until.is_none() && self.period.is_none());
        [due, expires, self.again, until]
            .into_iter()
            .flatten()
            .min()
    }

    /// Whether what the reminder delivers is no longer worth it at `now`.
    pub(super) fn expired(&self, now: TableTime) -> bool {
        self.expires.is_some_and(|expires| expires <= now)
    }

    /// Whether the reminder is to fire at `now`: a periodic reminder that is
    /// due moves on to its next deadline, and expires by the period it was due
    /// for.
    pub(super) fn ripe(&mut self, now: TableTime) -> bool {
        let again = self.again.take_if(|again| *again <= now).is_some();
        let Some(due) = self.due.filter(|due| *due <= now) else {
            return again;
        };
        if let Some(period) = self.period {
            self.due = next_due(self.pacing, due, now, period);
            let stands_for = period_due(self.pacing, due, now, period);
            self.expires = self.ttl.and_then(|ttl| stands_for.after(ttl));
            self.again = None;
        }
        true
    }

    /// Have the reminder's firing delivered again after its `retry_every`, as
    /// it could not leave at `now`: a periodic reminder's only until its next
    /// one is due.
    pub(super) fn unsent(&mut self, now: TableTime) {
        let again = now.after(self.firings.retry_after(0));
        if self.period.is_some() {
            self.again = again;
        } else {
            self.due = again;
        }
    }

    /// Note that the reminder's firing was lost, or its turn failed, which was
    /// known at `at`, and whether it may have `ran`: a one-shot's is delivered
    /// again, after a longer wait each time, and a periodic reminder's is not.
    pub(super) fn failed(&mut self, at: TableTime, ran: bool) {
        self.ran |= ran;
        if self.period.is_none() {
            self.failures = self.failures.saturating_add(1);
            self.due = at.after(self.firings.retry_after(self.failures));
        }
    }

    /// The firing on its way that a copy of the table keeps: a one-shot's
    /// alone.
    pub(super) fn lasting_flight(&self) -> Option<Flight> {
        self.flight.filter(|_| self.period.is_none())
    }

    /// How often the reminder may fire; `None` for as often as it takes, as any
    /// periodic one.
    fn limit(&self) -> Option<usize> {
        let limit = self.firings.attempts.limit();
        limit.filter(|_| self.period.is_none())
    }

    /// Whether the reminder is given up once it fired often enough or its
    /// message expired, as a one-shot with either bound is. How that is told
    /// depends on whether a firing left.
    pub(super) fn may_be_given_up(&self) -> bool {
        self.limit().is_some() || (self.period.is_none() && self.expires.is_some())
    }

    /// Whether the reminder fired as often as it may.
    pub(super) fn spent(&self) -> bool {
        self.limit().is_some_and(|limit| self.attempts >= limit)
    }
}

impl<Q> Table<Q> {
    /// Put `entry` under `name`, returning the one it replaces.
    pub(super) fn insert(&mut self, name: ReminderName, entry: Entry<Q>) -> Option<Entry<Q>> {
        let before = self.entries.insert(name, entry);
        self.changed(name);
        before
    }

    pub(super) fn remove(&mut self, name: ReminderName) -> Option<Entry<Q>> {
        let removed = self.entries.remove(&name);
        self.changed(name);
        removed
    }

    /// Change the reminder `name`, if there is one, with `change`.
    pub(super) fn change<R>(
        &mut self,
        name: ReminderName,
        change: impl FnOnce(&mut Entry<Q>) -> R,
    ) -> Option<R> {
        let changed = self.entries.get_mut(&name).map(change);
        self.changed(name);
        changed
    }

    /// Change every reminder with `change`, removing and returning those it
    /// returns `true` for.
    pub(super) fn extract(
        &mut self,
        mut change: impl FnMut(ReminderName, &mut Entry<Q>) -> bool,
    ) -> Vec<Entry<Q>> {
        self.earliest = Earliest::Unknown;
        self.entries
            .extract_if(|name, entry| change(*name, entry))
            .map(|(_, entry)| entry)
            .collect()
    }

    /// Keep [`earliest`](Self::earliest) right after the reminder `name` alone
    /// changed, came or went.
    fn changed(&mut self, name: ReminderName) {
        let Earliest::Known(earliest) = self.earliest else {
            return;
        };
        let wake = self.entries.get(&name).and_then(Entry::wake);
        self.earliest = match (earliest, wake) {
            (None, wake) => Earliest::Known(wake.map(|wake| (name, wake))),
            (Some((_, at)), Some(wake)) if wake <= at => Earliest::Known(Some((name, wake))),
            (Some((earliest, _)), _) if earliest == name => Earliest::Unknown,
            (Some(_), _) => return,
        };
    }

    /// When the earliest reminder wakes. Of several that wake at once the last
    /// one in the table's order is kept: the reminders of one
    /// [`fire`](Reminders::fire) do, and end in that order, so that only the
    /// end of the last one has the table scanned again.
    pub(super) fn earliest(&mut self) -> Option<TableTime> {
        let earliest = match self.earliest {
            Earliest::Known(earliest) => earliest,
            Earliest::Unknown => self
                .entries
                .iter()
                .filter_map(|(name, entry)| Some((*name, entry.wake()?)))
                .max_by_key(|(_, wake)| Reverse(*wake)),
        };
        self.earliest = Earliest::Known(earliest);
        earliest.map(|(_, wake)| wake)
    }
}

fn next_due(pacing: Pacing, due: TableTime, now: TableTime, period: Duration) -> Option<TableTime> {
    match pacing {
        Pacing::FixedDelay => now.after(period),
        Pacing::FixedRate => due
            .after(period)
            .filter(|at| *at > now)
            .or_else(|| now.after(period)),
    }
}

/// When the period was due that a firing at `now` stands for, of a reminder due
/// since `due`: the latest of those missed, which one firing stands for at a
/// fixed rate, or the only one there is with a fixed delay.
fn period_due(pacing: Pacing, due: TableTime, now: TableTime, period: Duration) -> TableTime {
    match pacing {
        Pacing::FixedDelay => due,
        Pacing::FixedRate => {
            let late = now.since(due).as_nanos().checked_rem(period.as_nanos());
            now.before(Duration::from_nanos_u128(late.unwrap_or(0)))
        }
    }
}

/// The number of a start or a firing at `now`, after `last`: no earlier one
/// of a reminder of this grain had it, not even one that the grain no longer
/// knows of, as it was cleared once its table was empty, or its last save
/// never happened.
pub(super) fn number_after(last: u64, now: TableTime) -> u64 {
    last.wrapping_add(1).max(now.nanos())
}
