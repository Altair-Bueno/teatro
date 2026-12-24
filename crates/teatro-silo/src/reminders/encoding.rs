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
struct Reminder<'a> {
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
        let reminders = entries
            .into_iter()
            .map(|(&name, entry)| {
                let Request::Encoded(message, payload) = &entry.request else {
                    return Err(S::Error::custom(
                        "a silo without a network keeps requests that cannot be encoded",
                    ));
                };
                Ok(Reminder {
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
        Kept {
            reminders,
            numbered,
        }
        .serialize(serializer)
    }
}

impl<'de, I: GrainInterface, Q> Deserialize<'de> for Reminders<I, Q> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let Kept::<Reminder<'static>> {
            reminders,
            numbered,
        } = Kept::deserialize(deserializer)?;
        let entries = reminders
            .into_iter()
            .map(|reminder| {
                let message = Fingerprint::from(reminder.message);
                let entry = Entry {
                    due: reminder.due,
                    expires: reminder.expires,
                    ttl: reminder.ttl,
                    period: reminder.period,
                    pacing: reminder.pacing,
                    firings: reminder.firings,
                    request: Request::Encoded(message, reminder.payload.into_owned()),
                    again: reminder.again,
                    armed: reminder.armed,
                    flight: reminder.flight,
                    counted: None,
                    attempts: reminder.attempts,
                    ran: reminder.ran,
                    failures: reminder.failures,
                };
                (reminder.name, entry)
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
