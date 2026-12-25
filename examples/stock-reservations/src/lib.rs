//! The `Stock` grain: the units left of one product, and which orders got
//! some. It knows nothing about channels or crashes.

#![allow(
    clippy::unused_async_trait_impl,
    reason = "teaching code: every handler is a plain `async fn`"
)]

use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Dispatch;
use teatro::grain::Grain;
use teatro::grain::Handle;
use teatro::grain::Query;
use teatro::grain::Virtual;
use teatro::messaging::NoReply;
use teatro::persistence::Settled;
use teatro::placement::Anywhere;

/// The units of each product before the first order.
pub const INITIAL_UNITS: u32 = 150;

/// How long one reservation takes, as if the grain asked a warehouse. It
/// makes a queue that you have time to interrupt.
pub const RESERVATION_TAKES: Duration = Duration::from_millis(50);

/// What callers know of a `Stock` grain: its key is the product.
#[teatro::interface(
    name = "example.stock",
    version = 1,
    key = String,
    // A persistent channel keeps messages encoded, as for another silo, so
    // the grain must be one that could live there.
    placement = Anywhere,
    derive(Debug, Clone, Serialize, Deserialize),
)]
pub trait StockApi {
    /// Reserve `units` for an order. Nothing is replied, so it can be sent
    /// one way and kept until it took effect.
    fn reserve(order: u32, units: u32);

    /// What became of the orders so far.
    #[query]
    fn books() -> Ledger;
}

/// What became of the orders for one product.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ledger {
    /// Units nobody reserved.
    pub left: u32,
    /// The orders that got their units, in the order they were taken.
    pub accepted: Vec<u32>,
    /// The orders for more than was left.
    pub rejected: Vec<u32>,
}

/// One per product. All of it is what the silo stores.
#[derive(Debug, Clone, Serialize, Deserialize, Dispatch)]
pub struct Stock {
    books: Ledger,
    // Which messages of the channel these books already include. The silo
    // fills it in and it is saved together with the books, which is why an
    // order that is delivered again does not run again.
    settled: Settled,
}

// What a product is before its first order.
impl Default for Stock {
    fn default() -> Self {
        Self {
            books: Ledger {
                left: INITIAL_UNITS,
                accepted: Vec::new(),
                rejected: Vec::new(),
            },
            settled: Settled::new(),
        }
    }
}

impl Grain for Stock {
    type Interface = StockApi;
    type Error = NoReply;
}

impl Virtual for Stock {
    // Without this, a silo does not put the grain behind a persistent channel.
    fn settled(&mut self) -> Option<&mut Settled> {
        Some(&mut self.settled)
    }
}

impl<C> Handle<Reserve, C> for Stock {
    // No check for an order seen before: the channel and `settled` do that.
    async fn handle(
        &mut self,
        Reserve { order, units }: Reserve,
        _: &mut C,
    ) -> Result<(), NoReply> {
        tokio::time::sleep(RESERVATION_TAKES).await;
        if let Some(left) = self.books.left.checked_sub(units) {
            self.books.left = left;
            self.books.accepted.push(order);
        } else {
            self.books.rejected.push(order);
        }
        Ok(())
    }
}

impl<C> Query<Books, C> for Stock {
    async fn query(&self, _: Books, _: &mut C) -> Result<Ledger, NoReply> {
        Ok(self.books.clone())
    }
}

impl Ledger {
    /// How many orders it has seen.
    #[must_use]
    pub const fn orders(&self) -> usize {
        self.accepted.len() + self.rejected.len()
    }
}
