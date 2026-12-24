//! The `Hello` grain: its interface, its state and what it does with each
//! message. Nothing here knows which silo or executor runs it.
#![no_std]

extern crate alloc;

use alloc::format;
use alloc::string::String;
use core::future::Future;
use core::future::ready;

use duplicate::duplicate_item;
use serde::Deserialize;
use serde::Serialize;
use teatro::Dispatch;
use teatro::LocalDispatch;
use teatro::grain::Activation;
use teatro::grain::Grain;
use teatro::grain::Handle;
use teatro::grain::LocalHandle;
use teatro::grain::LocalQuery;
use teatro::grain::Query;
use teatro::grain::Virtual;
use teatro::messaging::NoReply;
use teatro::placement::Anywhere;

/// What callers know of a `Hello` grain: its key is the name it greets, and
/// these are the messages it takes.
#[teatro::interface(
    name = "example.hello",
    version = 1,
    key = String,
    placement = Anywhere,
    derive(Debug, Clone, Copy, Serialize, Deserialize),
)]
pub trait HelloApi {
    /// Greet the grain and get its greeting back.
    fn greet() -> String;

    /// How many times the grain was greeted.
    #[query]
    fn greetings() -> u64;
}

/// One greeter per name. Its fields are what the silo stores for it.
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch, LocalDispatch)]
pub struct Hello {
    greetings: u64,
}

impl Grain for Hello {
    type Interface = HelloApi;
    type Error = NoReply;
}

// A virtual grain: addressing a name is enough for its grain to exist.
impl Virtual for Hello {}

// Teatro has one handler trait for multi-threaded executors, `Handle`, and one
// for single-threaded ones, `LocalHandle`. `duplicate_item` writes the code
// below once for each, so that any silo can host `Hello`.
#[duplicate_item(Handler; [Handle]; [LocalHandle])]
impl<C> Handler<Greet, C> for Hello
where
    // The context: what a turn may ask of its silo. Here, only who it is.
    C: Activation<Interface = HelloApi>,
{
    // `&mut self` needs no lock: a grain runs one such turn at a time.
    fn handle(&mut self, _: Greet, cx: &mut C) -> impl Future<Output = Result<String, NoReply>> {
        self.greetings += 1;
        let name = cx.id().key();
        let number = self.greetings;
        ready(Ok(format!("Hello, {name}! This is greeting #{number}.")))
    }
}

// The same pair for turns that only read, which take `&self`.
#[duplicate_item(Querier; [Query]; [LocalQuery])]
impl<C> Querier<Greetings, C> for Hello {
    fn query(&self, _: Greetings, _: &mut C) -> impl Future<Output = Result<u64, NoReply>> {
        ready(Ok(self.greetings))
    }
}
