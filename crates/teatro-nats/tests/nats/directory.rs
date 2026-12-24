use core::future::Future;
use core::future::ready;

use bytes::Bytes;
use teatro::Grain;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_nats::link::Peer;
use teatro_silo::pick_advertiser;

/// The directory both silos share, keyed by the silo asking.
#[teatro::interface(name = "nats.registry", version = 1, key = Peer, placement = SiloOnly)]
pub(crate) trait RegistryApi {
    #[accepts]
    #[silo_only]
    fn renew(_: Renew);
    #[accepts]
    #[silo_only]
    fn leave(_: Leave);
    #[accepts]
    #[silo_only]
    fn advertise(_: Advertise<Bytes>);
    #[accepts]
    #[silo_only]
    fn claim(_: Claim<Bytes, Peer>);
    #[accepts]
    #[silo_only]
    fn release(_: Release<Bytes>);
    #[accepts]
    #[silo_only]
    fn locate(_: Locate<Bytes, Peer>);
}

/// The grains each silo advertises and the activations each holds, with the
/// number of the claim. Every silo has an address of its own, for one run.
#[derive(Debug, Default, teatro::Dispatch)]
pub(crate) struct Registry {
    advertised: Vec<(Peer, Advertise<Bytes>)>,
    claims: Vec<(Fingerprint, Bytes, Peer, ClaimNumber)>,
}

impl Grain for Registry {
    type Interface = RegistryApi;
    type Error = NoReply;
}

impl Pinned for Registry {}

impl Registry {
    fn holder(&self, interface: Fingerprint, key: &[u8]) -> Option<Peer> {
        self.claims
            .iter()
            .find(|(at, held, ..)| *at == interface && held == key)
            .map(|(_, _, holder, _)| holder.clone())
    }

    fn locate(&self, interface: Fingerprint, version: u16, key: &[u8]) -> Located<Peer> {
        if let Some(holder) = self.holder(interface, key) {
            return Located::At(holder);
        }
        let covering = self.advertised.iter().filter(|(_, advert)| {
            advert.interface == interface
                && match &advert.eligible {
                    Eligible::AnyKey => true,
                    Eligible::Key(only) => only == key,
                }
        });
        let advertisers = covering
            .map(|(peer, advert)| (advert.version, advert.hosting, advert.sharing, peer.clone()));
        pick_advertiser(advertisers, version, 0)
    }
}

impl<C> Handle<Renew, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi> + Send,
{
    fn handle(
        &mut self,
        _: Renew,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>> + Send {
        ready(Ok(Ok(Term::OPENING)))
    }
}

impl<C> Handle<Leave, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi> + Send,
{
    fn handle(&mut self, _: Leave, cx: &mut C) -> impl Future<Output = Result<(), NoReply>> + Send {
        let asking = cx.id().key().clone();
        self.claims.retain(|(_, _, holder, _)| *holder != asking);
        self.advertised.retain(|(peer, _)| *peer != asking);
        ready(Ok(()))
    }
}

impl<C> Handle<Advertise<Bytes>, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi> + Send,
{
    fn handle(
        &mut self,
        advert: Advertise<Bytes>,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        let asking = cx.id().key().clone();
        self.advertised.retain(|(peer, before)| {
            !(before.interface == advert.interface
                && before.eligible == advert.eligible
                && *peer == asking)
        });
        if advert.hosting != Hosting::Withdrawn {
            self.advertised.push((asking, advert));
        }
        ready(Ok(()))
    }
}

impl<C> Handle<Claim<Bytes, Peer>, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi> + Send,
{
    fn handle(
        &mut self,
        claim: Claim<Bytes, Peer>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Claimed<Peer>>, NoReply>> + Send {
        let asking = cx.id().key().clone();
        let held = self
            .claims
            .iter_mut()
            .find(|(at, key, ..)| *at == claim.interface && *key == claim.key);
        let outcome = match held {
            Some((_, _, holder, _)) if *holder != asking => Err(Claimed(holder.clone())),
            Some((.., number)) => {
                *number = claim.number.max(*number);
                Ok(())
            }
            None => {
                self.claims
                    .push((claim.interface, claim.key, asking, claim.number));
                Ok(())
            }
        };
        ready(Ok(outcome))
    }
}

impl<C> Handle<Release<Bytes>, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi> + Send,
{
    fn handle(
        &mut self,
        release: Release<Bytes>,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        let asking = cx.id().key().clone();
        self.claims.retain(|(at, key, holder, number)| {
            !(*at == release.interface
                && *key == release.key
                && *holder == asking
                && *number <= release.number)
        });
        ready(Ok(()))
    }
}

impl<C> Handle<Locate<Bytes, Peer>, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi> + Send,
{
    fn handle(
        &mut self,
        locate: Locate<Bytes, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Located<Peer>, NoReply>> + Send {
        ready(Ok(self.locate(
            locate.interface,
            locate.version,
            &locate.key,
        )))
    }
}

/// A silo's view of the shared registry: it asks as the silo `me`.
#[derive(Debug, teatro::Dispatch)]
#[dispatch(writes)]
pub(crate) struct View {
    pub(crate) me: Peer,
}

impl Grain for View {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = NoReply;
}

impl Pinned for View {}

impl<C> Handle<Renew, C> for View
where
    C: OnSilo<RegistryApi, Renew> + Send,
{
    fn handle(
        &mut self,
        msg: Renew,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Renew as Message>::Reply, NoReply>> + Send {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Leave, C> for View
where
    C: OnSilo<RegistryApi, Leave> + Send,
{
    fn handle(
        &mut self,
        msg: Leave,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Advertise<Bytes>, C> for View
where
    C: OnSilo<RegistryApi, Advertise<Bytes>> + Send,
{
    fn handle(
        &mut self,
        msg: Advertise<Bytes>,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Advertise<Bytes> as Message>::Reply, NoReply>> + Send {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Claim<Bytes, Peer>, C> for View
where
    C: OnSilo<RegistryApi, Claim<Bytes, Peer>> + Send,
{
    fn handle(
        &mut self,
        msg: Claim<Bytes, Peer>,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Claim<Bytes, Peer> as Message>::Reply, NoReply>> + Send {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Release<Bytes>, C> for View
where
    C: OnSilo<RegistryApi, Release<Bytes>> + Send,
{
    fn handle(
        &mut self,
        msg: Release<Bytes>,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Release<Bytes> as Message>::Reply, NoReply>> + Send {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Locate<Bytes, Peer>, C> for View
where
    C: OnSilo<RegistryApi, Locate<Bytes, Peer>> + Send,
{
    fn handle(
        &mut self,
        msg: Locate<Bytes, Peer>,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Locate<Bytes, Peer> as Message>::Reply, NoReply>> + Send {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}
