//! The table as a store keeps it.

use alloc::borrow::Cow;
use alloc::vec::Vec;
use core::marker::PhantomData;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use serde::ser::Error as _;
use teatro::GrainInterface;
use teatro::runtime::Fingerprint;
use teatro::system::ReminderName;

use super::Entry;
use super::Flight;
use super::Reminders;
use super::Request;
use super::Table;
use super::TableTime;
use super::Told;
use crate::config::FiringConfig;
use crate::config::Pacing;

#[derive(Serialize, Deserialize)]
#[serde(rename = "Reminders")]
struct Kept<T> {
    #[serde(rename = "timers")]
    reminders: Vec<T>,
    numbered: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename = "Timer")]
struct Timer<'a> {
    name: ReminderName,
    due: Option<TableTime>,
    expires: Option<TableTime>,
    ttl: Option<Duration>,
    period: Option<Duration>,
    pacing: Pacing,
    firings: FiringConfig,
    message: u64,
    payload: Cow<'a, [u8]>,
    again: Option<TableTime>,
    armed: u64,
    flight: Option<Flight>,
    attempts: usize,
    ran: bool,
    failures: u32,
}

impl<I: GrainInterface, Q> Serialize for Reminders<I, Q> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut entries: Vec<_> = self.table.entries.iter().collect();
        entries.sort_unstable_by_key(|(name, _)| name.get());
        let timers = entries
            .into_iter()
            .map(|(&name, entry)| {
                let Request::Encoded(message, payload) = &entry.request else {
                    return Err(S::Error::custom(
                        "a silo without a network keeps requests that cannot be encoded",
                    ));
                };
                Ok(Timer {
                    name,
                    due: entry.due,
                    expires: entry.expires,
                    ttl: entry.ttl,
                    period: entry.period,
                    pacing: entry.pacing,
                    firings: entry.firings,
                    message: message.get(),
                    payload: Cow::Borrowed(payload),
                    again: entry.again,
                    armed: entry.armed,
                    flight: entry.lasting_flight(),
                    attempts: entry.attempts,
                    ran: entry.ran,
                    failures: entry.failures,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let numbered = self.numbered;
        Kept { timers, numbered }.serialize(serializer)
    }
}

impl<'de, I: GrainInterface, Q> Deserialize<'de> for Reminders<I, Q> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let Kept::<Timer<'static>> { timers, numbered } = Kept::deserialize(deserializer)?;
        let entries = timers
            .into_iter()
            .map(|timer| {
                let message = Fingerprint::from(timer.message);
                let entry = Entry {
                    due: timer.due,
                    expires: timer.expires,
                    ttl: timer.ttl,
                    period: timer.period,
                    pacing: timer.pacing,
                    firings: timer.firings,
                    request: Request::Encoded(message, timer.payload.into_owned()),
                    again: timer.again,
                    armed: timer.armed,
                    flight: timer.flight,
                    counted: None,
                    attempts: timer.attempts,
                    ran: timer.ran,
                    failures: timer.failures,
                };
                (timer.name, entry)
            })
            .collect();
        Ok(Self {
            table: Table {
                entries,
                earliest: super::Earliest::Unknown,
            },
            numbered,
            told: Told::Unknown,
            interface: PhantomData,
        })
    }
}
