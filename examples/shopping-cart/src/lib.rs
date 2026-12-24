//! The grains of a small shop, a `Cart` per shopper and a `Product` per
//! product, and the catalogue they sell. Nothing here knows about HTTP or
//! where grains are stored.
#![no_std]

extern crate alloc;

use alloc::collections::BTreeMap;
use alloc::string::String;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Serialize;
use teatro::Dispatch;
use teatro::grain::Activation;
use teatro::grain::Grain;
use teatro::grain::GrainId;
use teatro::grain::Handle;
use teatro::grain::Query;
use teatro::grain::Virtual;
use teatro::messaging::CallError;
use teatro::messaging::Caller;
use teatro::placement::Anywhere;

/// Something the shop sells.
#[derive(Debug, Clone, Copy)]
pub struct Item {
    /// Key of its `Product` grain.
    pub id: &'static str,
    /// What shoppers read.
    pub name: &'static str,
    /// Price of one unit, in cents.
    pub cents: u64,
    /// Units the shop has ever had.
    pub stock: u32,
}

/// Everything the shop sells.
pub const CATALOGUE: &[Item] = &[
    Item {
        id: "teapot",
        name: "Stoneware teapot",
        cents: 3450,
        stock: 5,
    },
    Item {
        id: "mug",
        name: "Enamel mug",
        cents: 1200,
        stock: 12,
    },
    Item {
        id: "tea",
        name: "Green tea, 100 g",
        cents: 785,
        stock: 30,
    },
    Item {
        id: "poster",
        name: "Signed poster (the last one)",
        cents: 2000,
        stock: 1,
    },
];

/// The item with this id, if the shop sells it.
#[must_use]
pub fn item(id: &str) -> Option<&'static Item> {
    CATALOGUE.iter().find(|item| item.id == id)
}

/// A product's stock. Its key is the id of an [`Item`].
#[teatro::interface(
    name = "example.product",
    version = 1,
    key = String,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize),
)]
pub trait ProductApi {
    /// Set one unit aside for a cart; `false` if none is left.
    fn reserve() -> bool;

    /// Take back units that a cart gave up.
    fn release(quantity: u32);

    /// Units no cart holds.
    #[query]
    fn available() -> u32;
}

/// A shopper's cart. Its key is the shopper's name.
#[teatro::interface(
    name = "example.cart",
    version = 1,
    key = String,
    placement = Anywhere,
    derive(Debug, Clone, Serialize, Deserialize),
)]
pub trait CartApi {
    /// Put one unit of a product in the cart; `false` if none is left.
    fn add(product: String) -> bool;

    /// Drop a product from the cart and answer how many units it had. The
    /// caller has to release them: see the README.
    fn remove(product: String) -> u32;

    /// The products in the cart and how many of each.
    #[query]
    fn lines() -> BTreeMap<String, u32>;
}

/// How many units of one product are in carts. It stores only that, so a
/// product nobody touched needs no setting up.
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch)]
pub struct Product {
    reserved: u32,
}

impl Grain for Product {
    type Interface = ProductApi;
    type Error = Infallible;
}

impl Virtual for Product {}

/// What one shopper holds.
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch)]
pub struct Cart {
    lines: BTreeMap<String, u32>,
}

impl Grain for Cart {
    type Interface = CartApi;
    // A turn fails when the product it asked did not answer.
    type Error = CallError;
}

impl Virtual for Cart {}

/// Units of the product with this id that no cart holds.
fn available(id: &str, reserved: u32) -> u32 {
    item(id).map_or(0, |item| item.stock.saturating_sub(reserved))
}

impl<C> Handle<Reserve, C> for Product
where
    C: Activation<Interface = ProductApi>,
{
    fn handle(
        &mut self,
        _: Reserve,
        cx: &mut C,
    ) -> impl Future<Output = Result<bool, Infallible>> + Send {
        let free = available(cx.id().key(), self.reserved) > 0;
        if free {
            self.reserved += 1;
        }
        ready(Ok(free))
    }
}

impl<C> Handle<Release, C> for Product {
    fn handle(
        &mut self,
        Release { quantity }: Release,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.reserved = self.reserved.saturating_sub(quantity);
        ready(Ok(()))
    }
}

impl<C> Query<Available, C> for Product
where
    C: Activation<Interface = ProductApi>,
{
    fn query(
        &self,
        _: Available,
        cx: &mut C,
    ) -> impl Future<Output = Result<u32, Infallible>> + Send {
        ready(Ok(available(cx.id().key(), self.reserved)))
    }
}

impl<C> Handle<Add, C> for Cart
where
    // The context may call `Product` grains. `Product` calls nobody, so no
    // two turns can end up waiting for each other.
    C: Caller<ProductApi, Reserve> + Send,
{
    async fn handle(&mut self, Add { product }: Add, cx: &mut C) -> Result<bool, CallError> {
        // The product has saved the reservation when it answers, and this
        // cart is saved after this turn. A crash in between leaves a unit
        // that no cart holds: it is never sold twice.
        let grain = GrainId::<ProductApi>::new(product.clone());
        let pending = cx
            .call(&grain, Reserve)
            .await
            .map_err(|undelivered| undelivered.error())?;
        let reserved = pending.await?;
        if reserved {
            *self.lines.entry(product).or_default() += 1;
        }
        Ok(reserved)
    }
}

impl<C> Handle<Remove, C> for Cart {
    fn handle(
        &mut self,
        Remove { product }: Remove,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, CallError>> + Send {
        ready(Ok(self.lines.remove(&product).unwrap_or(0)))
    }
}

impl<C> Query<Lines, C> for Cart {
    fn query(
        &self,
        _: Lines,
        _: &mut C,
    ) -> impl Future<Output = Result<BTreeMap<String, u32>, CallError>> + Send {
        ready(Ok(self.lines.clone()))
    }
}
