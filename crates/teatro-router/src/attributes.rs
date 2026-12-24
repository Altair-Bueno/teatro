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

/// What the border's operator knows about each peer besides its identity, or
/// that the peer is let in no more: the grain an authentication plug of the
/// border `B` asks when its credentials carry no attributes.
///
/// It lives as long as its silo and is saved nowhere. See
/// [attributes of a peer](crate::authorize#attributes-of-a-peer) and
/// [changing the table](crate::authorize#changing-the-table).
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
    /// besides those it has. A value compared with a key must be encoded with
    /// [`encoded_key`](crate::border::encoded_key).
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
    /// long its credentials are good.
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

/// The [`AttributeTable`] of the border `B` of one silo. Only the silo's own
/// code reaches it, so no peer reads or changes it.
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
