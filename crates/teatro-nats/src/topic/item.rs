//! What a silo tells the server about one item that it pulled for one type of
//! subscriber: that it is still at work, that it is done, or that another silo
//! may have the item.

use teatro_silo::HandedOut;

#[cfg(test)]
mod model;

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
