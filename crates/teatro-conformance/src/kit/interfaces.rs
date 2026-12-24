//! The messages and interfaces of the suite's grains.

use alloc::vec::Vec;
use core::time::Duration;

#[cfg(doc)]
use teatro::Activated;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Interfaces;
use teatro::Message;
use teatro::Outcome;
use teatro::system::Delivery;
use teatro::system::Topic;

use crate::Counter;

/// Suite message `kit.counter.add`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.counter.add", reply = u32)]
pub struct Add(pub u32);

impl Outcome<Get> for Reported {
    type Context = u32;
}

impl From<(u32, Result<u32, CallError>)> for Reported {
    fn from((from, count): (u32, Result<u32, CallError>)) -> Self {
        Self { from, count }
    }
}

/// Numbers ticked on streams keyed by number.
#[derive(Debug)]
pub enum Ticks {}

impl Topic for Ticks {
    const NAMESPACE: &'static str = "kit.ticks";
    type Key = u32;
    type Item = u32;
}

impl Delivery<Ticks> for Heard {
    type Context = u32;
}

impl From<(u32, u32)> for Heard {
    fn from((context, item): (u32, u32)) -> Self {
        Self {
            counter: context,
            item,
        }
    }
}

/// A virtual counter.
#[teatro::interface(
    name = "kit.counter",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
pub trait CounterApi {
    #[accepts]
    fn add(_: Add);
    /// Suite message `kit.counter.get`.
    #[query]
    fn get() -> u32;
    /// Suite message `kit.counter.fail`.
    fn fail();
    /// Suite message `kit.counter.stash`.
    fn stash(n: u32) -> u32;
    /// Suite message `kit.counter.note`.
    fn note(n: u32) -> u32;
    /// Suite message `kit.counter.erase`: delete the stored counter, and
    /// reply with the count the activation keeps.
    fn erase() -> u32;
    /// Suite message `kit.counter.slow`.
    #[query]
    fn slow(duration: Duration) -> u32;
    /// Suite message `kit.counter.busy`.
    fn busy(duration: Duration);
    /// Suite message `kit.counter.plod`: count one, after `duration`.
    fn plod(duration: Duration);
    /// Suite message `kit.counter.expiring`.
    #[message(ttl = Duration::from_millis(50))]
    fn expiring();
    /// Suite message `kit.counter.lasting`: count `n` more, whenever that
    /// arrives within a minute.
    #[message(ttl = Duration::from_secs(60))]
    fn lasting(n: u32);
    /// Suite message `kit.counter.activations`.
    #[query]
    fn activations() -> u32;
    /// Suite message `kit.counter.poke`.
    fn poke(other: u32);
    /// Suite message `kit.counter.survey`.
    fn survey(other: u32);
    /// Suite message `kit.counter.ring`: ask counter `other` for its count,
    /// or, when `back`, to do the same with this one, awaiting the answer in
    /// the turn. What came of it is the counter's last report.
    fn ring(other: u32, back: bool);
    /// Outcome of a [`Survey`]: the count of the surveyed counter.
    #[outcome(Get)]
    fn reported(from: u32, count: Result<u32, CallError>);
    /// Suite message `kit.counter.last_report`.
    #[query]
    fn last_report() -> Option<Result<u32, CallError>>;
    /// Suite message `kit.counter.listen`.
    fn listen(stream: u32) -> bool;
    /// Suite message `kit.counter.unlisten`.
    fn unlisten(stream: u32) -> bool;
    /// An item of [`Ticks`] a counter listens to, added to its count; the
    /// context is the counter's own key.
    #[callback]
    fn heard(counter: u32, item: u32);
    /// Suite message `kit.counter.arm`: the counter adds 2 to its count
    /// after `due`, on a reminder of its own called `chime`.
    fn arm(due: Duration);
    /// Suite message `kit.counter.tap`: count one more, from the silo the
    /// counter lives on only.
    #[silo_only]
    fn tap();
}

/// What only a counter's reminders deliver to it, which no other grain can
/// send.
#[teatro::interface(
    private,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone))
)]
pub trait CounterChimes {
    /// Suite message `kit.counter.chime`.
    #[message(name = "kit.counter.chime")]
    fn chime(n: u32);
    /// Suite message `kit.counter.swell`: count `n` more, and reply with
    /// more bytes than any silo of the suite sends in a frame.
    #[message(name = "kit.counter.swell")]
    fn swell(n: u32) -> Vec<u8>;
}

/// What a counter takes: the requests of [`CounterApi`], [`Activated`] and
/// those of [`CounterChimes`].
pub type CounterMail = <Counter as Interfaces>::Mailbox;
