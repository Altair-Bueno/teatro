//! The `Hello` grain: its interface, its state and what it does with each
//! message. Nothing here knows which silo or executor runs it.
#![no_std]
#![allow(
    clippy::unused_async_trait_impl,
    reason = "teaching code: every handler is a plain `async fn`"
)]

extern crate alloc;

use alloc::format;
use alloc::string::String;

use serde::Deserialize;
use serde::Serialize;
use teatro::Dispatch;
use teatro::grain::Activation;
use teatro::grain::Grain;
use teatro::grain::Handle;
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
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch)]
pub struct Hello {
    greetings: u64,
}

impl Grain for Hello {
    type Interface = HelloApi;
    type Error = NoReply;
}

// A virtual grain: addressing a name is enough for its grain to exist.
impl Virtual for Hello {}

// Written once, for silos on one thread and on several.
impl<C> Handle<Greet, C> for Hello
where
    // The context: what a turn may ask of its silo. Here, only who it is.
    C: Activation<Interface = HelloApi>,
{
    // `&mut self` needs no lock: a grain runs one such turn at a time.
    async fn handle(&mut self, _: Greet, cx: &mut C) -> Result<String, NoReply> {
        self.greetings += 1;
        let name = cx.id().key();
        let number = self.greetings;
        Ok(format!("Hello, {name}! This is greeting #{number}."))
    }
}

// The same for turns that only read, which take `&self`.
impl<C> Query<Greetings, C> for Hello {
    async fn query(&self, _: Greetings, _: &mut C) -> Result<u64, NoReply> {
        Ok(self.greetings)
    }
}

// The code of the README is compiled and run by the doctests.
#[cfg(all(doctest, feature = "silo"))]
#[doc = include_str!("../../../README.md")]
struct Readme;
