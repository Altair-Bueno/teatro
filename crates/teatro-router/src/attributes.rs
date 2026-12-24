//! What a border's operator knows about each peer.

use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;

use derive_where::derive_where;
use hashbrown::HashMap;
use hashbrown::HashSet;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Pinned;
use teatro::Query;

use crate::identity::Attributes;
use crate::identity::Identity;

/// What is known about each peer besides its identity: its credentials say
/// who a peer is, and the border's operator what it is, or that it is let in
/// no more.
///
/// It is also the grain that holds it, for an authentication plug of the
/// border `B` whose credentials carry no attributes, such as the
/// `CertificateAuthenticator` of `teatro-router-certificate`: pin one next to
/// that, with what is known as the silo starts, and route
/// [`AttributesApi<B>`](AttributesApi) to it. Each border of a silo
/// has a table of its own: a peer listed or revoked in one is not thereby in
/// another.
///
/// ```ignore
/// let table = AttributeTable::<Plant>::new()
///     .attribute("spiffe://plant.example/device/7", "role", "thermostat")
///     .attribute("spiffe://plant.example/device/7", "device", encoded_key)
///     .revoke("spiffe://plant.example/device/8");
/// ```
///
/// # Changing it while the border runs
///
/// The table is asked each time a peer authenticates, and the operator's code
/// replaces it whole. It has to do so on every border silo of the domain, and
/// then have the open sessions there authenticate again:
///
/// ```ignore
/// let table = GrainId::<AttributesApi<Plant>>::new(());
/// let replaced = Client::new(silo).request(&table, ReplaceAttributes { table: now });
/// // Wait for the reply, then:
/// reauthenticate::<Plant, _>(silo, &router, Reauthenticate::Peer(identity)).await?;
/// ```
///
/// Once both returned on a silo, that silo admits nothing more from a peer by
/// the table from before. Told in the other order, a session may authenticate
/// by the old table in between. When the second step is forgotten or fails, a
/// session goes by the old table for up to
/// [`RouterConfig::reauthenticate_every`](crate::border::RouterConfig::reauthenticate_every).
/// A border silo that was left out keeps its own table, and lets the peer in.
///
/// A [`LocalBorder`](crate::local::LocalBorder) has no sessions to authenticate again:
/// it goes by the new table from the next frame on.
///
/// The table lives as long as the silo, and is saved nowhere: the operator's
/// code gives the current one as it starts a silo.
#[derive_where(Debug, Clone, Default, PartialEq, Eq)]
#[derive(LocalDispatch, Dispatch)]
pub struct AttributeTable<B> {
    attributes: HashMap<Identity, Attributes>,
    revoked: HashSet<Identity>,
    border: PhantomData<fn() -> B>,
}

impl<B> AttributeTable<B> {
    /// A table that knows nobody.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Also give the peer `identity` a value `value` of the attribute `name`,
    /// besides those it has. A value that a
    /// [`KeyRule::EqualsAttribute`](crate::authorize::KeyRule::EqualsAttribute) compares
    /// with a key must be encoded in the codec of the border's exports, as
    /// [`encoded_key`](crate::border::encoded_key) does.
    #[must_use]
    pub fn attribute(
        mut self,
        identity: impl Into<Vec<u8>>,
        name: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> Self {
        self.attributes
            .entry(Identity(identity.into()))
            .or_default()
            .0
            .push((name.into(), value.into()));
        self
    }

    /// Also refuse the peer `identity`, whatever attributes it has and however
    /// long its credentials are good. A peer that the table merely does not
    /// list has no attributes and may still do what a
    /// [`Rule`](crate::authorize::Rule) grants to everybody.
    #[must_use]
    pub fn revoke(mut self, identity: impl Into<Vec<u8>>) -> Self {
        self.revoked.insert(Identity(identity.into()));
        self
    }

    /// The attributes of `identity`, none when the table does not list it, or
    /// `None` when it is [revoked](Self::revoke).
    #[must_use]
    pub fn attributes(&self, identity: &Identity) -> Option<Attributes> {
        if self.revoked.contains(identity) {
            return None;
        }
        Some(self.attributes.get(identity).cloned().unwrap_or_default())
    }
}

/// The [`AttributeTable`] of the border `B` of one silo, which the border's
/// authentication plug asks about each peer that authenticates, when the
/// peer's credentials carry no attributes of their own.
///
/// Only the silo's own code reaches it, so no peer changes or reads it. The
/// operator's code sends [`ReplaceAttributes`] to each border silo.
#[teatro::interface(
    name = "teatro.router.attributes",
    version = 1,
    key = (),
    placement = teatro::SiloOnly,
    derive(Debug, Clone, PartialEq, Eq),
)]
pub trait AttributesApi<B: 'static> {
    #[accepts]
    #[silo_only]
    fn replace_attributes(_: ReplaceAttributes<B>);
    /// The attributes of `identity`, or `None` when it is revoked.
    #[query]
    fn find_attributes(identity: Identity) -> Option<Attributes>;
}

/// Have the [`AttributesApi`] of the border `B` hold `table`, and nothing of
/// the one before, from now on. Whoever authenticates after the reply came
/// does so by it.
#[derive_where(Debug, Clone, PartialEq, Eq)]
pub struct ReplaceAttributes<B> {
    /// What the border knows about its peers from now on.
    pub table: AttributeTable<B>,
}

impl<B: 'static> Message for ReplaceAttributes<B> {
    const NAME: &'static str = "teatro.router.attributes.replace_attributes";
    type Reply = ();
}

impl<B: 'static> Grain for AttributeTable<B> {
    type Interface = AttributesApi<B>;
    type Error = Infallible;
}

impl<B: 'static> Pinned for AttributeTable<B> {}

impl<B: 'static, C: Send> Handle<ReplaceAttributes<B>, C> for AttributeTable<B> {
    fn handle(
        &mut self,
        msg: ReplaceAttributes<B>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        *self = msg.table;
        ready(Ok(()))
    }
}

impl<B: 'static, C: Send> Query<FindAttributes, C> for AttributeTable<B> {
    fn query(
        &self,
        msg: FindAttributes,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Attributes>, Infallible>> + Send {
        ready(Ok(self.attributes(&msg.identity)))
    }
}

impl<B: 'static, C> LocalHandle<ReplaceAttributes<B>, C> for AttributeTable<B> {
    fn handle(
        &mut self,
        msg: ReplaceAttributes<B>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> {
        *self = msg.table;
        ready(Ok(()))
    }
}

impl<B: 'static, C> LocalQuery<FindAttributes, C> for AttributeTable<B> {
    fn query(
        &self,
        msg: FindAttributes,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Attributes>, Infallible>> {
        ready(Ok(self.attributes(&msg.identity)))
    }
}
