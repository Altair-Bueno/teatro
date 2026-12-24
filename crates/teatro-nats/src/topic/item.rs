//! What a silo tells the server about one item that it pulled for one type of
//! subscriber: that it is still at work, that it is done, or that another silo
//! may have the item.

use core::time::Duration;

use teatro_silo::HandedOut;

#[cfg(test)]
mod model;

/// How often a silo tells the servers within one ack wait that it still works
/// on an item.
pub(crate) const SIGNS: u32 = 3;

/// When the servers last heard of an item from this silo, as far as it knows:
/// at `heard`, or later at `at`, when it sent the progress that it sees
/// confirmed `now`.
///
/// The servers confirm progress of an item that they gave to another silo
/// meanwhile too. So a confirmation says something only when less than
/// `ack_wait` passed since `heard`, as they gave the item to nobody else until
/// then.
pub(crate) fn heard_of(
    heard: Duration,
    at: Duration,
    now: Duration,
    ack_wait: Duration,
) -> Duration {
    if now.saturating_sub(heard) < ack_wait {
        heard.max(at)
    } else {
        heard
    }
}

/// For how long from `now` on a silo may give an item back that the servers
/// `heard` of. It is zero once most of `ack_wait` passed, as giving it back
/// takes time too.
pub(crate) fn left_to_give_back(heard: Duration, now: Duration, ack_wait: Duration) -> Duration {
    let latest = ack_wait.saturating_sub(ack_wait / SIGNS);
    latest.saturating_sub(now.saturating_sub(heard))
}

/// What happened to an item since the silo pulled it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// Another third of the ack wait passed.
    Due,
    /// Handing the item out to its subscribers ended, or never began because
    /// this silo cannot decode the item: then it is [`HandedOut::Again`], as a
    /// newer silo may.
    Ended(HandedOut),
    /// The server confirmed the acknowledgement sent last.
    Confirmed,
    /// No confirmation came for the acknowledgement sent last.
    Unconfirmed,
}

/// What to send to the server after an [`Event`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "the server only learns what is sent to it"]
pub(crate) enum Send {
    Nothing,
    /// The silo is still at work, so the ack wait begins anew.
    Progress,
    /// The type is done with the item. The server is asked to confirm it.
    Acknowledge,
    /// The item is to be handed out again, here or by another silo.
    GiveBack,
    /// Nothing, and the silo stops working on the item.
    Leave,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum State {
    /// The item is being handed out.
    Working,
    /// Every subscriber is done, and the server is to confirm that it knows.
    /// The ack wait goes on meanwhile, and so many thirds of it passed: at the
    /// end, the server hands the item out again and the silo has no more to
    /// say.
    Settling(u8),
    Over,
}

/// An item that this silo pulled, until it is settled, given back or left.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Item {
    state: State,
}

impl Item {
    /// An item just pulled.
    pub(crate) fn new() -> Self {
        Self {
            state: State::Working,
        }
    }

    /// What to send now that `event` happened. After [`Send::GiveBack`] and
    /// [`Send::Leave`] it is [`Send::Nothing`], whatever happens.
    pub(crate) fn on(&mut self, event: Event) -> Send {
        let (state, send) = match (self.state, event) {
            (State::Working, Event::Due) => (State::Working, Send::Progress),
            (State::Working, Event::Ended(HandedOut::Again)) => (State::Over, Send::GiveBack),
            (State::Working, Event::Ended(HandedOut::Done)) => {
                (State::Settling(0), Send::Acknowledge)
            }
            (state @ State::Settling(_), Event::Unconfirmed) => (state, Send::Acknowledge),
            (State::Settling(thirds @ 0..2), Event::Due) => {
                (State::Settling(thirds + 1), Send::Nothing)
            }
            (State::Settling(_), Event::Due | Event::Confirmed) => (State::Over, Send::Leave),
            (state, _) => (state, Send::Nothing),
        };
        self.state = state;
        send
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    const ACK_WAIT: Duration = Duration::from_secs(30);
    const HEARD: Duration = Duration::from_secs(100);
    const NANO: Duration = Duration::from_nanos(1);

    #[rstest]
    #[case::just_before_the_ack_wait_passed(ACK_WAIT.saturating_sub(NANO), true)]
    #[case::when_it_passed(ACK_WAIT, false)]
    fn progress_counts_only_when_confirmed_within_the_ack_wait(
        #[case] later: Duration,
        #[case] counts: bool,
    ) {
        let at = HEARD + ACK_WAIT / SIGNS;
        let expected = if counts { at } else { HEARD };
        assert_eq!(heard_of(HEARD, at, HEARD + later, ACK_WAIT), expected);
    }

    #[test]
    fn an_older_progress_takes_nothing_back() {
        let at = HEARD.saturating_sub(NANO);
        assert_eq!(heard_of(HEARD, at, HEARD, ACK_WAIT), HEARD);
    }
}
