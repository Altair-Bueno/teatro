//! Firing what is due, and what becomes of a firing.

use alloc::vec::Vec;
use core::time::Duration;

use teatro::CallError;
use teatro::GrainInterface;
use teatro::runtime::Acknowledgement;
use teatro::system::ReminderName;

use super::Change;
use super::Entry;
use super::Fire;
use super::Fired;
use super::Firing;
use super::Flight;
use super::Reminders;
use super::RemindersApi;
use super::Request;
use super::Sending;
use super::TableTime;
use super::Told;
use super::table::number_after;
use crate::binding::Route;

/// The [`TableTime`] of the reminder grains of `I` on `silo`: every turn
/// takes its `now` from here.
pub(crate) fn table_now<S, I, Q>(silo: &S) -> Option<TableTime>
where
    S: Route<RemindersApi<I, Q>>,
    I: GrainInterface,
    Q: 'static,
    RemindersApi<I, Q>: GrainInterface,
{
    let outlives_silo = Route::<RemindersApi<I, Q>>::host(silo).store_outlives_silo();
    TableTime::now(silo.binding(), outlives_silo)
}

/// Note that the binding of this silo does not tell the time the deadlines
/// in the tables of the reminder grains of `I` are kept on.
pub(crate) fn undated<I: GrainInterface>() {
    #[cfg(feature = "tracing")]
    tracing::error!(
        target: crate::trace::GRAIN,
        grain = I::NAME,
        "the binding does not know the time since the epoch, which reminders in a store that \
         outlives the silo need"
    );
}

/// Note that this silo cannot decode `request`, which a reminder of the grain
/// `key` is to deliver, so that the reminder waits for a silo that can.
pub(super) fn undecodable<I: GrainInterface, Q>(key: &I::Key, request: &Request<Q>) {
    #[cfg(feature = "tracing")]
    tracing::error!(
        target: crate::trace::GRAIN,
        grain = I::NAME,
        ?key,
        message = match request {
            Request::Typed(_) => None,
            Request::Encoded(message, _) => Some(message.get()),
        },
        "this silo cannot decode what a reminder delivers: it is kept for one that can"
    );
    #[cfg(not(feature = "tracing"))]
    let _ = (key, request);
}

/// Note that the periodic reminder `name` of the grain `key` did not deliver
/// its message for a period, as that was no longer worth it when the reminder
/// grain looked.
pub(super) fn expired<I: GrainInterface>(key: &I::Key, name: ReminderName) {
    #[cfg(feature = "tracing")]
    tracing::debug!(
        target: crate::trace::GRAIN,
        grain = I::NAME,
        ?key,
        ?name,
        "a periodic reminder's message expired before it could be sent: its next period goes on"
    );
    #[cfg(not(feature = "tracing"))]
    let _ = (key, name);
}

impl<I: GrainInterface, Q> Reminders<I, Q> {
    /// Whether the table has a reminder that is to be looked at by `by`.
    pub(crate) fn wakes_by(&self, by: TableTime) -> bool {
        let mut wakes = self.table.entries.values().filter_map(Entry::wake);
        wakes.any(|wake| wake <= by)
    }
}

impl<I: GrainInterface, Q: Clone> Reminders<I, Q> {
    /// The number for a start at `now`, as [`number_after`] gives it.
    pub(super) fn number(&mut self, now: TableTime) -> u64 {
        self.numbered = number_after(self.numbered, now);
        self.numbered
    }

    /// What the clock should hold for this grain, when it does not know it
    /// yet.
    pub(super) fn untold(&mut self) -> Option<Told> {
        let wanted = self.table.earliest().map_or(Told::Nothing, Told::At);
        (self.told != wanted).then_some(wanted)
    }

    /// Put back what a start replaced under `name`.
    pub(super) fn restore(&mut self, name: ReminderName, before: Option<Entry<Q>>) {
        match before {
            Some(before) => self.table.insert(name, before),
            None => self.table.remove(name),
        };
    }

    /// Fire the reminders due at `now` that have no firing on their way: the
    /// firings to send, each with its reminder, its number and what `open`
    /// makes of its request; the one-shots given up, removed from the table,
    /// with what they delivered; and what changed. A reminder whose request
    /// `open` cannot read, as this silo cannot decode it, uses up no attempt
    /// and loses nothing: it is looked at again after its `retry_every`. A
    /// periodic reminder moves on to its next deadline whether it fires or
    /// still has a firing on its way, so firings never pile up; a firing whose
    /// outcome did not come within its `ack_wait` counts as lost.
    ///
    /// What expired by `now` is not sent: a one-shot is given up, unless a
    /// firing of it is on its way, whose outcome it waits for, and a periodic
    /// reminder skips the period. `clock` is the binding's monotonic time, read
    /// no later than `now`, so that no firing outlives its message.
    ///
    /// In a table that `outlives_silo`, a firing of a reminder that may be
    /// given up is only counted, to be saved with this turn: the next call
    /// sends it. That it may have run so outlasts the silo even when the firing
    /// ends that.
    pub(super) fn fire<T>(
        &mut self,
        now: TableTime,
        clock: Duration,
        outlives_silo: bool,
        open: impl Fn(&Request<Q>) -> Option<T>,
    ) -> Fire<Q, T> {
        let mut firings = Vec::new();
        let mut skipped = Vec::new();
        let mut change = Change::Nothing;
        let mut numbered = self.numbered;
        let given_up = self.table.extract(|name, entry| {
            let worthless = entry.period.is_none() && entry.expired(now);
            let counted = entry.counted.take().is_some();
            if counted && worthless {
                entry.flight = None;
            } else if counted
                && let Some(flight) = &mut entry.flight
                && let Some(request) = open(&entry.request)
            {
                flight.until = now.saturating_after(entry.firings.ack_wait);
                let number = flight.firing;
                change = change.max(Change::Deferrable);
                firings.push(Sending::of((name, entry, number), request, (now, clock)));
                return false;
            }
            if let Some(overdue) = entry.flight.take_if(|flight| flight.until <= now) {
                entry.failed(overdue.until, true);
                change = change.max(Change::Deferrable);
            }
            if worthless && entry.flight.is_none() {
                change = Change::Reminders;
                return true;
            }
            if !entry.ripe(now) {
                return false;
            }
            if entry.period.is_some() {
                change = change.max(Change::Deferrable);
            }
            if entry.flight.is_some() {
                return false;
            }
            if entry.expired(now) {
                skipped.push(name);
                return false;
            }
            if entry.spent() {
                change = Change::Reminders;
                return true;
            }
            let Some(request) = open(&entry.request) else {
                entry.unsent(now);
                return false;
            };
            numbered = number_after(numbered, now);
            entry.flight = Some(Flight {
                firing: numbered,
                until: now.saturating_after(entry.firings.ack_wait),
            });
            entry.attempts = entry.attempts.saturating_add(1);
            if outlives_silo && entry.may_be_given_up() {
                entry.counted = Some(now);
                change = Change::Reminders;
                return false;
            }
            change = change.max(Change::Deferrable);
            firings.push(Sending::of((name, entry, numbered), request, (now, clock)));
            false
        });
        self.numbered = numbered;
        Fire {
            firings,
            given_up,
            skipped,
            change,
        }
    }

    /// Take the firing `firing`, which could not leave at `now`.
    pub(super) fn unsent(&mut self, firing: Firing, now: TableTime) {
        self.table.change(firing.name, |entry| {
            let current = entry
                .flight
                .take_if(|flight| flight.firing == firing.number);
            if current.is_some() {
                entry.unsent(now);
            }
        });
    }

    /// Take the outcome of a firing, learnt at `now`: a one-shot handled is
    /// removed, one whose turn failed or that never ran is due again later,
    /// and a periodic reminder only waits no more. A firing nobody knows the
    /// fate of may still run, and stays on its way until its `ack_wait` ends.
    /// What changed in the table. Without the time, a one-shot not handled
    /// keeps its firing on its way, to be counted as lost once the time is
    /// known.
    pub(super) fn fired(
        &mut self,
        Fired { firing, outcome }: Fired,
        now: Option<TableTime>,
    ) -> Change {
        let (delivered, ran) = match outcome {
            Ok(Acknowledgement::Handled) => (true, true),
            Ok(Acknowledgement::Failed) => (false, true),
            Err(CallError::Refused(_)) => (false, false),
            Err(CallError::NoReply) => return Change::Nothing,
        };
        let Some(entry) = self
            .table
            .entries
            .get(&firing.name)
            .filter(|entry| entry.armed == firing.armed)
        else {
            return Change::Nothing;
        };
        if delivered && entry.period.is_none() {
            self.table.remove(firing.name);
            return Change::Reminders;
        }
        if !delivered && entry.period.is_none() && now.is_none() {
            return Change::Nothing;
        }
        let changed = self.table.change(firing.name, |entry| {
            let current = entry
                .flight
                .take_if(|flight| flight.firing == firing.number)
                .is_some();
            if delivered {
                entry.attempts = 0;
            }
            if let Some(now) = now.filter(|_| current && !delivered && entry.period.is_none()) {
                entry.failed(now, ran);
                return Change::Deferrable;
            }
            Change::Nothing
        });
        changed.unwrap_or(Change::Nothing)
    }

    /// How the turn that left this table ends: cleared once empty, saved
    /// at once or deferred as the host allows, depending on what it
    /// changed, and skipped when it changed nothing.
    pub(super) fn persistence(&self, change: Change) -> teatro::Persistence {
        match change {
            _ if self.table.entries.is_empty() => teatro::Persistence::Clear,
            Change::Reminders => teatro::Persistence::Save,
            Change::Deferrable => teatro::Persistence::Defer,
            Change::Nothing => teatro::Persistence::Skip,
        }
    }
}

impl<T> Sending<T> {
    /// The firing `number` of the reminder `name`, which `entry` counted
    /// already, delivering `request` and leaving `now`, which the binding's
    /// monotonic clock tells as `clock`.
    pub(super) fn of<Q>(
        (name, entry, number): (ReminderName, &Entry<Q>, u64),
        request: T,
        (now, clock): (TableTime, Duration),
    ) -> Self {
        let deadline = entry
            .expires
            .map(|expires| clock.saturating_add(expires.since(now)));
        let until = clock.saturating_add(entry.firings.retry_every);
        Self {
            firing: Firing {
                name,
                armed: entry.armed,
                number,
            },
            request,
            until: deadline.map_or(until, |deadline| until.min(deadline)),
            deadline,
            fresh: entry.attempts > 1,
        }
    }
}

impl From<bool> for Change {
    fn from(changed: bool) -> Self {
        if changed {
            Self::Reminders
        } else {
            Self::Nothing
        }
    }
}
