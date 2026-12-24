//! The presence and the directory of the suite's clusters.

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::pending;
use core::time::Duration;

use duplicate::duplicate;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::LocalOnSilo;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Pinned;
use teatro::Query;
use teatro::SiloOnly;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Leave;
use teatro::system::LinkApi;
use teatro::system::Locate;
use teatro::system::Located;
#[cfg(doc)]
use teatro::system::Presence;
use teatro::system::Publish;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Silos;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::TopicApi;
use teatro_silo::ActivatorApi;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::BufferOf;
use teatro_silo::CallsApi;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::Envelope;
use teatro_silo::Mail;
use teatro_silo::Mailbox;
use teatro_silo::PeerOf;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::Resolution;
use teatro_silo::Resolver;
use teatro_silo::Route;
use teatro_silo::SendChannels;
use teatro_silo::Sends;

use crate::Asked;
use crate::CONFLICTING;
use crate::CounterApi;
use crate::HELD;
use crate::Hung;
#[cfg(doc)]
use crate::KitClaims;
use crate::KitClaimsApi;
use crate::KitPeer;
use crate::KitWire;
use crate::Presences;
use crate::SaveGate;

/// How [`KitPresence`] publishes.
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct KitPresenceConfig {
    /// How often the publisher asks [`KitClaims`] what changed, which also
    /// lets the leases that ran out lapse.
    #[builder(default = Duration::from_millis(10))]
    pub poll_every: Duration,
    /// How long the publisher waits before publishing an event again that
    /// the topic did not take, or asking [`KitClaims`] again when it did
    /// not answer.
    #[builder(default = Duration::from_millis(10))]
    pub retry_every: Duration,
}

/// Publishes every silo joining or leaving the suite's directory on the
/// [`Silos`] topic of a silo, as the publishers of real directories do.
///
/// An event counts as published once the topic replied to it; until then
/// it is published again, under the same [`Presence::revision`], holding
/// back the events after it.
#[derive(Debug, Clone)]
pub struct KitPresence {
    me: KitPeer,
    config: KitPresenceConfig,
}

impl KitPresence {
    /// A publisher asking [`KitClaims`] as silo `me`.
    #[must_use]
    pub const fn new(me: KitPeer, config: KitPresenceConfig) -> Self {
        Self { me, config }
    }

    /// Publish every change on the [`Silos`] topic of `silo`, which hosts
    /// or reaches [`KitClaims`]. Spawn it next to the silo once it started;
    /// it runs until dropped.
    pub async fn publish<S>(self, silo: &'static S)
    where
        S: Route<KitClaimsApi> + Route<TopicApi<Silos<KitPeer>>> + Sync,
        SiloOnly: Sends<S, KitClaimsApi, Presences> + Awaits<S, KitClaimsApi, Presences>,
        Anywhere: Sends<S, TopicApi<Silos<KitPeer>>, Publish<Silos<KitPeer>>>
            + Awaits<S, TopicApi<Silos<KitPeer>>, Publish<Silos<KitPeer>>>,
        <S::Binding as Binding>::Channels: SendChannels,
        Envelope<KitClaimsApi, S, Mail<KitClaimsApi, S>>: Send,
        Envelope<ActivatorApi<KitClaimsApi, S, Mail<KitClaimsApi, S>>, S>: Send,
        Mailbox<KitClaimsApi, S, Mail<KitClaimsApi, S>>: Send,
        Mailbox<ActivatorApi<KitClaimsApi, S, Mail<KitClaimsApi, S>>, S>: Send,
        Resolution<KitClaimsApi, S, Mail<KitClaimsApi, S>>: Send,
        Resolver<KitClaimsApi, S, Mail<KitClaimsApi, S>>: Send,
        Envelope<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>: Send,
        Envelope<ActivatorApi<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>, S>:
            Send,
        Mailbox<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>: Send,
        Mailbox<ActivatorApi<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>, S>:
            Send,
        Resolution<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>: Send,
        Resolver<TopicApi<Silos<KitPeer>>, S, Mail<TopicApi<Silos<KitPeer>>, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    {
        let client = Client::new(silo);
        let claims = GrainId::<KitClaimsApi>::new(self.me);
        let feed = GrainId::<TopicApi<Silos<KitPeer>>>::new(());
        let mut after = 0;
        loop {
            let asked = match client.request(&claims, Presences { after }).await {
                Ok(awaiting) => awaiting.reply().await.ok(),
                Err(_undelivered) => None,
            };
            let Some(changes) = asked else {
                silo.binding().sleep(self.config.retry_every).await;
                continue;
            };
            for presence in changes {
                loop {
                    let taken = match client.request(&feed, Publish(presence)).await {
                        Ok(awaiting) => awaiting.reply().await.is_ok(),
                        Err(_undelivered) => false,
                    };
                    if taken {
                        break;
                    }
                    silo.binding().sleep(self.config.retry_every).await;
                }
                after = presence.revision();
            }
            silo.binding().sleep(self.config.poll_every).await;
        }
    }
}

/// A silo's view of the suite's directory: it asks [`KitClaims`] as the
/// silo `me`. Renewals and advertisements run side by side, so one that
/// hangs does not hold up the others.
#[derive(Debug, teatro::LocalDispatch, teatro::Dispatch)]
#[dispatch(writes, reads(Renew, Advertise<Vec<u8>>))]
pub struct KitDirectory {
    me: KitPeer,
}

impl Grain for KitDirectory {
    type Interface = DirectoryApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl Pinned for KitDirectory {}

impl KitDirectory {
    /// The view of silo `me`.
    #[must_use]
    pub const fn new(me: KitPeer) -> Self {
        Self { me }
    }
}

duplicate! {
    [
        handle_trait on_silo_trait maybe_send shared_bounds;
        [LocalHandle] [LocalOnSilo] [] [];
        [Handle] [OnSilo] [+ Send] [+ Send];
    ]
    impl<C> handle_trait<Leave, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Leave> shared_bounds,
    {
        fn handle(
            &mut self,
            msg: Leave,
            cx: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let me = self.me;
            async move { on_silo_trait::<KitClaimsApi, _>::call_on_silo(cx, &me, msg).await.map_err(NoReply::from) }
        }
    }

    impl<C> handle_trait<Claim<Vec<u8>, KitPeer>, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Claim<Vec<u8>, KitPeer>> shared_bounds,
    {
        fn handle(
            &mut self,
            msg: Claim<Vec<u8>, KitPeer>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Result<(), Claimed<KitPeer>>, NoReply>> maybe_send {
            let me = self.me;
            async move { on_silo_trait::<KitClaimsApi, _>::call_on_silo(cx, &me, msg).await.map_err(NoReply::from) }
        }
    }

    impl<C> handle_trait<Release<Vec<u8>>, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Release<Vec<u8>>> shared_bounds,
    {
        fn handle(
            &mut self,
            msg: Release<Vec<u8>>,
            cx: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let me = self.me;
            async move { on_silo_trait::<KitClaimsApi, _>::call_on_silo(cx, &me, msg).await.map_err(NoReply::from) }
        }
    }

    impl<C> handle_trait<Locate<Vec<u8>, KitPeer>, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Locate<Vec<u8>, KitPeer>> shared_bounds,
    {
        fn handle(
            &mut self,
            msg: Locate<Vec<u8>, KitPeer>,
            cx: &mut C,
        ) -> impl Future<Output = Result<Located<KitPeer>, NoReply>> maybe_send {
            let me = self.me;
            async move { on_silo_trait::<KitClaimsApi, _>::call_on_silo(cx, &me, msg).await.map_err(NoReply::from) }
        }
    }
}

duplicate! {
    [
        query_trait on_silo_trait maybe_send shared_bounds;
        [LocalQuery] [LocalOnSilo] [] [];
        [Query] [OnSilo] [+ Send] [+ Send];
    ]
    impl<C> query_trait<Renew, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Renew> + on_silo_trait<KitClaimsApi, Hung> shared_bounds,
    {
        fn query(
            &self,
            msg: Renew,
            cx: &mut C,
        ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>> maybe_send {
            let me = self.me;
            async move {
                if on_silo_trait::<KitClaimsApi, _>::call_on_silo(cx, &me, Hung(me, Asked::Renewal)).await? {
                    pending::<()>().await;
                }
                on_silo_trait::<KitClaimsApi, _>::call_on_silo(cx, &me, msg).await.map_err(NoReply::from)
            }
        }
    }

    impl<C> query_trait<Advertise<Vec<u8>>, C> for KitDirectory
    where
        C: on_silo_trait<KitClaimsApi, Advertise<Vec<u8>>> + on_silo_trait<KitClaimsApi, Hung> shared_bounds,
    {
        fn query(
            &self,
            msg: Advertise<Vec<u8>>,
            cx: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let me = self.me;
            async move {
                let asked = Asked::from(&msg);
                let answer = on_silo_trait::<KitClaimsApi, _>::call_on_silo(cx, &me, msg).await;
                if answer.is_err()
                    && on_silo_trait::<KitClaimsApi, _>::call_on_silo(cx, &me, Hung(me, asked)).await?
                {
                    pending::<()>().await;
                }
                answer.map_err(NoReply::from)
            }
        }
    }
}

/// Key of the counter whose claims a [`HeldDirectory`] holds.
pub const CLAIMED: u32 = 17;

/// Key of the counter whose releases a [`HeldDirectory`] serves late.
pub const OVERTAKEN: u32 = 18;

/// Key of the counter whose claims a [`HeldDirectory`] makes but does not
/// answer, after the first.
pub const UNANSWERED: u32 = 19;

/// Key of the counter that a [`HeldDirectory`] confirms no renewal beside,
/// from its second claim until it is released.
pub const REGAINED: u32 = 20;

/// Key of the counter whose first claim a [`HeldDirectory`] refuses.
pub const STALLED: u32 = 21;

/// Key of the counter whose lookups a [`HeldDirectory`] holds.
pub const LOOKED_UP: u32 = 22;

/// A [`KitDirectory`] that serves some counters badly when it has a
/// [`SaveGate`], as a directory out of reach or serving requests side by side
/// does:
///
/// - claims of [`CLAIMED`] and [`STALLED`], those of [`HELD`], [`UNANSWERED`]
///   and [`REGAINED`] after the first, and lookups of [`LOOKED_UP`] wait at the
///   gate, telling it the key;
/// - the first claim of [`STALLED`] is not made then, and gets no reply;
/// - those of [`UNANSWERED`] then stand, but get no reply;
/// - after that of [`REGAINED`] renewals get no reply, and do not renew, until
///   a release of the counter came;
/// - a release of [`OVERTAKEN`] is answered at once, telling the gate the key,
///   but served only after the next claim of the counter.
#[derive(teatro::LocalDispatch)]
#[dispatch(writes, reads(Renew, Advertise<Vec<u8>>))]
pub struct HeldDirectory<B: Binding> {
    directory: KitDirectory,
    gate: Option<SaveGate<B>>,
    /// The counters claimed so far.
    claimed: Vec<u32>,
    overtaken: Option<Release<Vec<u8>>>,
    muted: bool,
}

impl<B: Binding> fmt::Debug for HeldDirectory<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeldDirectory")
            .field("directory", &self.directory)
            .field("gated", &self.gate.is_some())
            .field("claimed", &self.claimed)
            .field("overtaken", &self.overtaken)
            .field("muted", &self.muted)
            .finish()
    }
}

impl<B: Binding> HeldDirectory<B> {
    /// The view of silo `me`, holding claims at `gate`, when given.
    #[must_use]
    pub const fn new(me: KitPeer, gate: Option<SaveGate<B>>) -> Self {
        Self {
            directory: KitDirectory::new(me),
            gate,
            claimed: Vec::new(),
            overtaken: None,
            muted: false,
        }
    }
}

impl<B: Binding> Grain for HeldDirectory<B> {
    type Interface = DirectoryApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for HeldDirectory<B> {}

impl<B, C> LocalHandle<Claim<Vec<u8>, KitPeer>, C> for HeldDirectory<B>
where
    B: Binding,
    C: LocalOnSilo<KitClaimsApi, Claim<Vec<u8>, KitPeer>>
        + LocalOnSilo<KitClaimsApi, Release<Vec<u8>>>,
{
    async fn handle(
        &mut self,
        claim: Claim<Vec<u8>, KitPeer>,
        cx: &mut C,
    ) -> Result<Result<(), Claimed<KitPeer>>, NoReply> {
        let Some(gate) = &mut self.gate else {
            return LocalHandle::handle(&mut self.directory, claim, cx).await;
        };
        let counter = counter_of(claim.interface, &claim.key);
        let again = counter.is_some_and(|counter| self.claimed.contains(&counter));
        self.claimed.extend(counter.filter(|_| !again));
        let waits = match counter {
            Some(CLAIMED | CONFLICTING | STALLED) => true,
            Some(HELD | UNANSWERED | REGAINED) => again,
            Some(_) | None => false,
        };
        if let Some(counter) = counter.filter(|_| waits) {
            let _test_gone = B::Channels::try_send(&gate.entered, counter);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        if counter == Some(STALLED) && !again {
            return Err(NoReply);
        }
        let overtaken = self.overtaken.take_if(|_| counter == Some(OVERTAKEN));
        let answer = LocalHandle::handle(&mut self.directory, claim, cx).await;
        if let Some(release) = overtaken {
            LocalHandle::handle(&mut self.directory, release, cx).await?;
        }
        self.muted |= waits && counter == Some(REGAINED);
        if waits && counter == Some(UNANSWERED) {
            return Err(NoReply);
        }
        answer
    }
}

impl<B, C> LocalHandle<Release<Vec<u8>>, C> for HeldDirectory<B>
where
    B: Binding,
    C: LocalOnSilo<KitClaimsApi, Release<Vec<u8>>>,
{
    async fn handle(&mut self, release: Release<Vec<u8>>, cx: &mut C) -> Result<(), NoReply> {
        let counter = counter_of(release.interface, &release.key);
        if let Some(gate) = &self.gate
            && counter == Some(OVERTAKEN)
        {
            self.overtaken = Some(release);
            let _test_gone = B::Channels::try_send(&gate.entered, OVERTAKEN);
            return Ok(());
        }
        self.muted &= counter != Some(REGAINED);
        LocalHandle::handle(&mut self.directory, release, cx).await
    }
}

impl<B, C> LocalQuery<Renew, C> for HeldDirectory<B>
where
    B: Binding,
    KitDirectory: LocalQuery<Renew, C>,
{
    async fn query(&self, renew: Renew, cx: &mut C) -> Result<Result<Term, Superseded>, NoReply> {
        if self.muted {
            return Err(NoReply);
        }
        LocalQuery::query(&self.directory, renew, cx).await
    }
}

/// The counter whose encoded `key` this is, if `interface` is that of
/// counters.
pub(crate) fn counter_of(interface: Fingerprint, key: &[u8]) -> Option<u32> {
    (interface == Fingerprint::interface::<CounterApi>())
        .then(|| <u32 as KitWire>::read(key))
        .flatten()
}

impl<B, C> LocalHandle<Leave, C> for HeldDirectory<B>
where
    B: Binding,
    KitDirectory: LocalHandle<Leave, C>,
{
    fn handle(&mut self, leave: Leave, cx: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        LocalHandle::handle(&mut self.directory, leave, cx)
    }
}

impl<B, C> LocalHandle<Locate<Vec<u8>, KitPeer>, C> for HeldDirectory<B>
where
    B: Binding,
    KitDirectory: LocalHandle<Locate<Vec<u8>, KitPeer>, C>,
{
    async fn handle(
        &mut self,
        locate: Locate<Vec<u8>, KitPeer>,
        cx: &mut C,
    ) -> Result<Located<KitPeer>, NoReply> {
        if let Some(gate) = &mut self.gate
            && counter_of(locate.interface, &locate.key) == Some(LOOKED_UP)
        {
            let _test_gone = B::Channels::try_send(&gate.entered, LOOKED_UP);
            let _released_or_gone = B::Channels::recv(&mut gate.release).await;
        }
        LocalHandle::handle(&mut self.directory, locate, cx).await
    }
}

impl<B, C> LocalQuery<Advertise<Vec<u8>>, C> for HeldDirectory<B>
where
    B: Binding,
    KitDirectory: LocalQuery<Advertise<Vec<u8>>, C>,
{
    fn query(
        &self,
        advert: Advertise<Vec<u8>>,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        LocalQuery::query(&self.directory, advert, cx)
    }
}
