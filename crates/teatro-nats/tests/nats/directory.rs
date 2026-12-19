use core::future::Future;
use core::future::ready;

use bytes::Bytes;
use teatro::Accepts;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Fingerprint;
use teatro::runtime::Respond;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::DirectoryRequest;
use teatro::system::Eligible;
use teatro::system::Locate;
use teatro::system::Release;
use teatro::system::Renew;
use teatro_nats::Peer;

/// The directory both silos share, keyed by the silo asking.
pub(crate) enum RegistryApi {}

impl GrainInterface for RegistryApi {
    const NAME: &'static str = "nats.registry";
    const VERSION: u16 = 1;
    type Key = Peer;
    type Request = DirectoryRequest<Bytes, Peer>;
    type Placement = SiloOnly;
}

impl Accepts<Renew> for RegistryApi {}
impl Accepts<Advertise<Bytes>> for RegistryApi {}
impl Accepts<Claim<Bytes, Peer>> for RegistryApi {}
impl Accepts<Release<Bytes>> for RegistryApi {}
impl Accepts<Locate<Bytes, Peer>> for RegistryApi {}

/// The grains each silo advertises and the activations each holds.
#[derive(Debug, Default)]
pub(crate) struct Registry {
    advertised: Vec<(Fingerprint, Eligible<Bytes>, Peer, u16)>,
    claims: Vec<(Fingerprint, Bytes, Peer)>,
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
            .find(|(at, held, _)| *at == interface && held == key)
            .map(|(_, _, holder)| *holder)
    }

    fn locate(&self, interface: Fingerprint, key: &[u8]) -> Option<Peer> {
        self.holder(interface, key).or_else(|| {
            self.advertised
                .iter()
                .find(|(at, eligible, _, _)| {
                    *at == interface
                        && match eligible {
                            Eligible::AnyKey => true,
                            Eligible::Key(only) => only == key,
                        }
                })
                .map(|(_, _, peer, _)| *peer)
        })
    }
}

impl<C, R> Dispatch<C, R> for Registry
where
    C: teatro::Activation<Interface = RegistryApi> + Send,
    R: Respond<Renew>
        + Respond<Advertise<Bytes>>
        + Respond<Claim<Bytes, Peer>>
        + Respond<Release<Bytes>>
        + Respond<Locate<Bytes, Peer>>
        + Send,
{
    type Mailbox = DirectoryRequest<Bytes, Peer>;

    fn access(_: &DirectoryRequest<Bytes, Peer>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: DirectoryRequest<Bytes, Peer>,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        let asking = *cx.id().key();
        match request {
            DirectoryRequest::Renew(renew) => {
                if renew.lease.is_zero() {
                    self.claims.retain(|(_, _, holder)| *holder != asking);
                    self.advertised.retain(|(_, _, peer, _)| *peer != asking);
                }
                Respond::<Renew>::respond(responder, Ok(()));
            }
            DirectoryRequest::Advertise(advert) => {
                self.advertised
                    .retain(|(at, _, peer, _)| !(*at == advert.interface && *peer == asking));
                if !advert.lease.is_zero() {
                    self.advertised.push((
                        advert.interface,
                        advert.eligible,
                        asking,
                        advert.version,
                    ));
                }
                Respond::<Advertise<Bytes>>::respond(responder, Ok(()));
            }
            DirectoryRequest::Claim(claim) => {
                let outcome = match self.holder(claim.interface, &claim.key) {
                    Some(holder) if holder != asking => Err(Claimed(holder)),
                    Some(_) => Ok(()),
                    None => {
                        self.claims.push((claim.interface, claim.key, asking));
                        Ok(())
                    }
                };
                Respond::<Claim<Bytes, Peer>>::respond(responder, outcome);
            }
            DirectoryRequest::Release(release) => {
                self.claims.retain(|(at, key, holder)| {
                    !(*at == release.interface && *key == release.key && *holder == asking)
                });
                Respond::<Release<Bytes>>::respond(responder, ());
            }
            DirectoryRequest::Locate(locate) => {
                let found = self.locate(locate.interface, &locate.key);
                Respond::<Locate<Bytes, Peer>>::respond(responder, found);
            }
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: DirectoryRequest<Bytes, Peer>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, DirectoryRequest<Bytes, Peer>>> + Send
    {
        ready(Err(request))
    }
}

/// A silo's view of the shared registry: it asks as the silo `me`.
#[derive(Debug)]
pub(crate) struct View {
    pub(crate) me: Peer,
}

impl Grain for View {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = NoReply;
}

impl Pinned for View {}

impl<C, R> Dispatch<C, R> for View
where
    C: OnSilo<RegistryApi, Renew>
        + OnSilo<RegistryApi, Advertise<Bytes>>
        + OnSilo<RegistryApi, Claim<Bytes, Peer>>
        + OnSilo<RegistryApi, Release<Bytes>>
        + OnSilo<RegistryApi, Locate<Bytes, Peer>>
        + Send,
    R: Respond<Renew>
        + Respond<Advertise<Bytes>>
        + Respond<Claim<Bytes, Peer>>
        + Respond<Release<Bytes>>
        + Respond<Locate<Bytes, Peer>>
        + Send,
{
    type Mailbox = DirectoryRequest<Bytes, Peer>;

    fn access(_: &DirectoryRequest<Bytes, Peer>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: DirectoryRequest<Bytes, Peer>,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        let me = self.me;
        async move {
            match request {
                DirectoryRequest::Renew(msg) => {
                    let renewal = OnSilo::<RegistryApi, _>::call_local(cx, &me, msg).await?;
                    Respond::<Renew>::respond(responder, renewal);
                }
                DirectoryRequest::Advertise(msg) => {
                    let renewal = OnSilo::<RegistryApi, _>::call_local(cx, &me, msg).await?;
                    Respond::<Advertise<Bytes>>::respond(responder, renewal);
                }
                DirectoryRequest::Claim(msg) => {
                    let outcome = OnSilo::<RegistryApi, _>::call_local(cx, &me, msg).await?;
                    Respond::<Claim<Bytes, Peer>>::respond(responder, outcome);
                }
                DirectoryRequest::Release(msg) => {
                    OnSilo::<RegistryApi, _>::call_local(cx, &me, msg).await?;
                    Respond::<Release<Bytes>>::respond(responder, ());
                }
                DirectoryRequest::Locate(msg) => {
                    let found = OnSilo::<RegistryApi, _>::call_local(cx, &me, msg).await?;
                    Respond::<Locate<Bytes, Peer>>::respond(responder, found);
                }
            }
            Ok(())
        }
    }

    fn query(
        &self,
        request: DirectoryRequest<Bytes, Peer>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), NoReply>, DirectoryRequest<Bytes, Peer>>> + Send
    {
        ready(Err(request))
    }
}
