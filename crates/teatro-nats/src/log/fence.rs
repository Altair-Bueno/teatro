//! What a log knows of its stream, and how it learns what became of a write
//! whose answer it never got: decisions alone, without any I/O.
//!
//! Every write says which sequence it expects to be the stream's last. So once
//! a *mark* is stored that expects what was just read, whatever was sent
//! before and has not arrived expects a lower one, and is refused for good.
//! What a read says counts only then: it may come from a server that no longer
//! leads the stream, but such a server cannot store the mark.
//!
//! A stream that loses entries counts from a lower sequence again, and then a
//! late write may find there what it expects, and bring the stream back to the
//! length it had with other messages in it. So the length proves nothing. Every
//! append also expects the log's own mark to be the last one still, and a log
//! that finds an older one in its place, or none, takes the stream for one that
//! lost entries. An append in doubt was stored only if its own messages are
//! where they should be.

use core::fmt;

use teatro::ChannelId;
use teatro::system::Identity;

/// Who writes the stream, drawn each time a log is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Owner(pub(super) u64);

impl fmt::Display for Owner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// What the last mark of a stream says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Mark {
    pub(super) channel: ChannelId,
    pub(super) owner: Owner,
    /// The newest position given out before it.
    pub(super) newest: Option<u64>,
}

/// What some server says of the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Seen {
    /// The last sequence.
    pub(super) last: u64,
    /// The last mark and its sequence.
    pub(super) mark: Option<(u64, Mark)>,
}

impl Seen {
    fn last(&self) -> u64 {
        self.last.max(self.last_mark())
    }

    fn last_mark(&self) -> u64 {
        self.mark.map_or(0, |(at, _)| at)
    }

    /// The newest position given out.
    fn newest(&self) -> Option<u64> {
        match self.mark {
            Some((at, mark)) if at == self.last() => mark.newest,
            _ => Some(self.last()).filter(|&last| last > 0),
        }
    }
}

/// Random values for a mark that needs new ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Drawn {
    pub(super) channel: ChannelId,
    pub(super) owner: Owner,
}

/// A mark to write, only if the stream is still as it was seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Proposal {
    pub(super) mark: Mark,
    /// The last sequence it expects.
    pub(super) last: u64,
    /// The sequence and the owner of the last mark, which it expects.
    replaces: Option<(u64, Owner)>,
    /// What holds once it is stored.
    found: Found,
}

impl Proposal {
    /// The sequence of the last mark it expects, 0 for none.
    pub(super) fn last_mark(&self) -> u64 {
        self.replaces.map_or(0, |(at, _)| at)
    }
}

/// What a stored mark says of the entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Found {
    /// They are those known: an append in doubt was not stored.
    Known,
    /// The append in doubt was stored, from this position on.
    Appended(u64),
    /// They may be any.
    Other,
}

/// Why there is no mark to write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Refusal {
    /// Another log was opened on the stream since.
    TakenOver,
    /// The last mark is another log's, but older than the own one. Either the
    /// server is behind, or the stream lost the own mark before the other log
    /// was opened on it: ask again, and [`give_up`](Fence::give_up) if that
    /// does not change.
    Stale,
}

/// What is not known of the stream until a mark is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Doubt {
    Nothing,
    /// Whether an append of this many messages was stored.
    Append(u64),
    /// Anything else.
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Fence {
    owner: Owner,
    channel: ChannelId,
    /// The identity the channel was told last.
    told: ChannelId,
    /// The last sequence known to be stored.
    last: u64,
    /// The sequence of the log's own last mark; 0 while it is opening.
    mark: u64,
    /// The mark that this log replaced as it opened.
    replaced: Option<(u64, Owner)>,
    newest: Option<u64>,
    doubt: Doubt,
    taken_over: bool,
}

impl Fence {
    /// Nothing is known of the stream yet.
    pub(super) const fn new(drawn: Drawn) -> Self {
        Self {
            owner: drawn.owner,
            channel: drawn.channel,
            told: drawn.channel,
            last: 0,
            mark: 0,
            replaced: None,
            newest: None,
            doubt: Doubt::Other,
            taken_over: false,
        }
    }

    /// Whether a mark has to be stored before anything else is done.
    pub(super) const fn in_doubt(&self) -> bool {
        !matches!(self.doubt, Doubt::Nothing)
    }

    /// The stream is not what it should be.
    pub(super) const fn doubt(&mut self) {
        if !self.in_doubt() {
            self.doubt = Doubt::Other;
        }
    }

    /// The stream is left to the log whose mark is the last one.
    pub(super) const fn give_up(&mut self) {
        self.taken_over = true;
    }

    /// The sequence of the log's last mark, which the next append has to
    /// expect.
    pub(super) const fn mark(&self) -> u64 {
        self.mark
    }

    /// The identity of the log, from now on known to the channel.
    pub(super) const fn tell(&mut self) -> Identity {
        self.told = self.channel;
        Identity {
            channel: self.channel,
            newest: self.newest,
        }
    }

    /// Whether positions mean to the channel what they mean here. Under an
    /// identity it does not know yet, they may be those of other messages.
    pub(super) fn is_told(&self) -> bool {
        self.told == self.channel
    }

    /// The last sequence, which the next append has to expect.
    pub(super) const fn last(&self) -> u64 {
        self.last
    }

    pub(super) const fn owner(&self) -> Owner {
        self.owner
    }

    /// `count` messages are about to be sent.
    pub(super) const fn append(&mut self, count: u64) {
        self.doubt = Doubt::Append(count);
    }

    /// The append was stored and its last message got sequence `at`. Answers
    /// the position of the first one, unless `at` cannot be.
    pub(super) fn appended(&mut self, at: u64) -> Option<u64> {
        let Doubt::Append(count) = self.doubt else {
            return None;
        };
        if at != self.last.checked_add(count)? {
            return None;
        }
        let first = self.last.checked_add(1)?;
        self.last = at;
        self.newest = Some(at);
        self.doubt = Doubt::Nothing;
        Some(first)
    }

    /// Where the last message of the append in doubt has to be, if the stream
    /// is as `seen` because that was stored.
    pub(super) fn awaited(&self, seen: Seen) -> Option<u64> {
        let Doubt::Append(count) = self.doubt else {
            return None;
        };
        let at = self.last.checked_add(count)?;
        (seen.newest() == Some(at)).then_some(at)
    }

    /// The mark to write for a stream that is as `seen`, and has the append in
    /// doubt where it is [`awaited`](Self::awaited) or not.
    pub(super) fn propose(
        &mut self,
        seen: Seen,
        appended: bool,
        drawn: Drawn,
    ) -> Result<Proposal, Refusal> {
        if self.taken_over {
            return Err(Refusal::TakenOver);
        }
        let opening = self.mark == 0;
        let (last, last_mark) = (seen.last(), seen.last_mark());
        let replaces = seen.mark.map(|(at, mark)| (at, mark.owner));
        let others = replaces.is_some_and(|(_, owner)| owner != self.owner);
        // The servers lost what they had confirmed, or the stream is another
        // one. If one of them is only behind, the mark proposed here expects
        // an older one than the last, and is refused.
        let unmarked = last_mark < self.mark && (!others || replaces == self.replaced);
        let shrunk = last < self.last || unmarked;
        let kept = seen.mark.map(|(_, mark)| mark).filter(|_| !shrunk);
        if !opening && kept.is_some_and(|mark| mark.owner != self.owner) {
            if last_mark < self.mark {
                return Err(Refusal::Stale);
            }
            self.taken_over = true;
            return Err(Refusal::TakenOver);
        }
        let newest = seen.newest();
        let known = kept.is_some_and(|mark| mark.channel == self.channel);
        // An older mark of its own never gives a running log its identity: it
        // may be from before the stream lost entries.
        let mut channel = kept
            .filter(|_| opening || known)
            .map_or(drawn.channel, |mark| mark.channel);
        let found = if opening || !known {
            Found::Other
        } else if newest == self.newest {
            Found::Known
        } else if appended {
            Found::Appended(self.last.saturating_add(1))
        } else {
            // Under the same identity, the channel would take a newer position
            // as proof that its append was stored.
            if matches!(self.doubt, Doubt::Append(_)) {
                channel = drawn.channel;
            }
            Found::Other
        };
        Ok(Proposal {
            mark: Mark {
                channel,
                owner: if opening { drawn.owner } else { self.owner },
                newest,
            },
            last,
            replaces,
            found,
        })
    }

    /// The mark of `proposal` was stored at sequence `at`, which ends every
    /// doubt, unless `at` cannot be.
    pub(super) fn settled(&mut self, proposal: &Proposal, at: u64) -> Option<Found> {
        if at != proposal.last.checked_add(1)? {
            return None;
        }
        let Mark {
            channel,
            owner,
            newest,
        } = proposal.mark;
        if self.mark == 0 {
            self.told = channel;
            self.replaced = proposal.replaces;
        }
        self.owner = owner;
        self.channel = channel;
        self.last = at;
        self.mark = at;
        self.newest = newest;
        self.doubt = Doubt::Nothing;
        Some(proposal.found)
    }
}

#[cfg(test)]
mod model;
