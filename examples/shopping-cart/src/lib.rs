//! The grains of a small shop, a `Cart` per shopper, a `Product` per product,
//! a `User` per name and a `Session` per login, and the catalogue they sell.
//! Nothing here knows about HTTP or where grains are stored.
#![no_std]

extern crate alloc;

use alloc::collections::BTreeMap;
use alloc::string::String;
use core::convert::Infallible;
use core::fmt;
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
use teatro::persistence::Persist;
use teatro::persistence::Persistence;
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

/// A password as it is stored: its hash as a PHC string. `Debug` shows nothing
/// of it, so that it does not end up in a log.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PasswordHash(pub String);

impl fmt::Debug for PasswordHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PasswordHash(..)")
    }
}

/// A registered shopper. Its key is the shopper's name.
#[teatro::interface(
    name = "example.user",
    version = 1,
    key = String,
    placement = Anywhere,
    derive(Debug, Clone, Serialize, Deserialize),
)]
pub trait UserApi {
    /// Take the name with this password; `false` if it is taken.
    fn register(password: PasswordHash) -> bool;

    /// The password of the user, if the name is taken.
    #[query]
    fn password() -> Option<PasswordHash>;
}

/// A login. Its key is the SHA-256 of the token the browser holds, in hex, so
/// that the store never holds the token. Times are Unix seconds.
#[teatro::interface(
    name = "example.session",
    version = 1,
    key = String,
    placement = Anywhere,
    derive(Debug, Clone, Serialize, Deserialize),
)]
pub trait SessionApi {
    /// Log `user` in until `expires`. An open session stays as it is.
    fn open(user: String, expires: u64);

    /// Log out, and delete what is stored of the session.
    fn close();

    /// Who is logged in at the time `now`, if anyone.
    #[query]
    fn whose(now: u64) -> Option<String>;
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

/// The password of one name, once somebody took it.
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch)]
pub struct User {
    password: Option<PasswordHash>,
}

impl Grain for User {
    type Interface = UserApi;
    type Error = Infallible;
}

impl Virtual for User {}

/// Who one token logs in, and until when.
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch)]
pub struct Session {
    login: Option<Login>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Login {
    user: String,
    expires: u64,
}

impl Grain for Session {
    type Interface = SessionApi;
    type Error = Infallible;
}

impl Virtual for Session {}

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

impl<C> Handle<Register, C> for User {
    fn handle(
        &mut self,
        Register { password }: Register,
        _: &mut C,
    ) -> impl Future<Output = Result<bool, Infallible>> + Send {
        let free = self.password.is_none();
        if free {
            self.password = Some(password);
        }
        ready(Ok(free))
    }
}

impl<C> Query<Password, C> for User {
    fn query(
        &self,
        _: Password,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<PasswordHash>, Infallible>> + Send {
        ready(Ok(self.password.clone()))
    }
}

impl<C> Handle<Open, C> for Session {
    fn handle(
        &mut self,
        Open { user, expires }: Open,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.login.get_or_insert(Login { user, expires });
        ready(Ok(()))
    }
}

impl<C> Handle<Close, C> for Session
where
    C: Persist + Activation<Interface = SessionApi>,
{
    fn handle(
        &mut self,
        _: Close,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.login = None;
        cx.persist(Persistence::Clear);
        ready(Ok(()))
    }
}

impl<C> Query<Whose, C> for Session {
    fn query(
        &self,
        Whose { now }: Whose,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<String>, Infallible>> + Send {
        let login = self.login.as_ref().filter(|login| now < login.expires);
        ready(Ok(login.map(|login| login.user.clone())))
    }
}
