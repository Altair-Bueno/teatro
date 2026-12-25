//! A silo outside the domain: it hosts nothing, and its links reach the
//! border over mutual TLS as they would any silo.

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;

use bytes::Bytes;
use rcgen::BasicConstraints;
use rcgen::CertificateParams;
use rcgen::CertifiedIssuer;
use rcgen::IsCa;
use rcgen::KeyPair;
use rcgen::SanType;
use rcgen::date_time_ymd;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::LocalCallInto;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Outcome;
use teatro::Pinned;
use teatro::runtime::Also;
use teatro::runtime::Decodes;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Frame;
use teatro::system::Leave;
use teatro::system::LinkApi;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::SpawnApi;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::Transmit;
use teatro::system::Undeliverable;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Route;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tonic::Peer;
use teatro_tonic::Tls;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::runtime::Handle as Runtime;
use tokio::sync::mpsc;
use tonic::transport::Certificate;
use tonic::transport::ClientTlsConfig;
use tonic::transport::Identity;
use tonic::transport::ServerTlsConfig;

use crate::silo::Add;
use crate::silo::CounterApi;

/// Who signs the certificates of a border and its peers.
pub type Authority = CertifiedIssuer<'static, KeyPair>;

pub fn authority() -> Authority {
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap()
}

/// A certificate for `names`, signed `by`, that no clock of these tests, nor
/// the one TLS reads, finds expired.
fn signed(by: &Authority, names: Vec<SanType>) -> Identity {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::default();
    params.subject_alt_names = names;
    params.not_after = date_time_ymd(3000, 1, 1);
    let certificate = params.signed_by(&key, by).unwrap();
    Identity::from_pem(certificate.pem(), key.serialize_pem())
}

/// A certificate for the peer `identity`, signed `by`.
pub fn certified(by: &Authority, identity: &str) -> Identity {
    signed(by, vec![SanType::URI(identity.try_into().unwrap())])
}

/// Settings of a border whose peers `trusted` certifies, or of such a peer
/// presenting `identity`, if any.
pub fn settings(trusted: &Authority, identity: Option<Identity>) -> TonicConfig {
    let root = Certificate::from_pem(trusted.pem());
    let localhost = SanType::DnsName("localhost".try_into().unwrap());
    let mut client = ClientTlsConfig::new()
        .ca_certificate(root.clone())
        .domain_name("localhost");
    if let Some(identity) = identity {
        client = client.identity(identity);
    }
    let tls = Tls {
        server: ServerTlsConfig::new()
            .identity(signed(trusted, vec![localhost]))
            .client_ca_root(root)
            .client_auth_optional(true),
        client,
    };
    TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .tls(tls)
        .build()
}

/// A directory that names its borders one after the other, and then always
/// the last, and tells the test each time.
#[derive(Debug, LocalDispatch)]
#[dispatch(writes)]
struct Borders {
    borders: Vec<Peer>,
    located: mpsc::UnboundedSender<Peer>,
}

impl Grain for Borders {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for Borders {}

macro_rules! agree {
    ($($message:ty => $reply:ty = $agreed:expr),* $(,)?) => {
        $(
            impl<C> LocalHandle<$message, C> for Borders {
                fn handle(
                    &mut self,
                    _: $message,
                    _: &mut C,
                ) -> impl Future<Output = Result<$reply, Infallible>> {
                    ready(Ok($agreed))
                }
            }
        )*
    };
}

agree!(
    Renew => Result<Term, Superseded> = Ok(Term::OPENING),
    Leave => () = (),
    Advertise<Bytes> => () = (),
    Claim<Bytes, Peer> => Result<(), Claimed<Peer>> = Ok(()),
    Release<Bytes> => () = (),
);

impl<C> LocalHandle<Locate<Bytes, Peer>, C> for Borders {
    fn handle(
        &mut self,
        _: Locate<Bytes, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Located<Peer>, Infallible>> {
        let named = if self.borders.len() > 1 {
            Some(self.borders.remove(0))
        } else {
            self.borders.first().cloned()
        };
        if let Some(border) = &named {
            let _test_gone = self.located.send(border.clone());
        }
        ready(Ok(named.map_or(Located::Nowhere, Located::At)))
    }
}

/// Grains outside that add to a counter inside the domain, and wait for the
/// outcome as a message.
#[teatro::interface(
    name = "test.asker",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, Serialize, Deserialize),
)]
trait AskerApi {
    /// Add `n` to the counter `counter`.
    fn ask(counter: u32, n: u32);
    #[accepts]
    #[outcome(Add)]
    fn told(_: Told);
}

/// The outcome of the [`Add`] an [`Ask`] made.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "test.asker.told", reply = ())]
struct Told {
    counter: u32,
    count: Result<u32, CallError>,
}

impl Outcome<Add> for Told {
    type Context = u32;
}

impl From<(u32, Result<u32, CallError>)> for Told {
    fn from((counter, count): (u32, Result<u32, CallError>)) -> Self {
        Self { counter, count }
    }
}

/// Every asker, in one pinned grain that tells the test the outcomes.
#[derive(Debug, LocalDispatch)]
struct Asker(mpsc::UnboundedSender<(u32, Result<u32, CallError>)>);

impl Grain for Asker {
    type Interface = AskerApi;
    type Error = NoReply;
}

impl Pinned for Asker {}

impl LocalHandle<Ask, Cx<Far, AskerApi>> for Asker {
    async fn handle(
        &mut self,
        Ask { counter, n }: Ask,
        cx: &mut Cx<Far, AskerApi>,
    ) -> Result<(), NoReply> {
        let me = cx.id().clone();
        let to = GrainId::<CounterApi>::new(counter);
        LocalCallInto::<CounterApi, Add, AskerApi, Told>::call_into(
            cx,
            &to,
            Add { n },
            &me,
            counter,
        )
        .await
        .map_err(|_undelivered| NoReply)
    }
}

impl<C> LocalHandle<Told, C> for Asker {
    fn handle(
        &mut self,
        Told { counter, count }: Told,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let _test_gone = self.0.send((counter, count));
        ready(Ok(()))
    }
}

/// What a silo outside carries across its links.
pub enum Grpc {}

impl Cluster for Grpc {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}

/// A silo outside the domain.
pub struct Far {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    counters: Host<CounterApi, Self>,
    askers: Host<AskerApi, Self>,
    links: Host<LinkApi<Bytes, Peer>, Self>,
    lost: mpsc::UnboundedSender<Undeliverable<Peer>>,
    network: Network<Self>,
}

impl Silo for Far {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Grpc;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }

    fn undelivered(&'static self, undeliverable: &Undeliverable<Peer>) {
        let _test_gone = self.lost.send(undeliverable.clone());
    }
}

impl Route<LinkApi<Bytes, Peer>> for Far {
    type Mail = <LinkApi<Bytes, Peer> as GrainInterface>::Request;
    type Implements = Also<LinkApi<Bytes, Peer>, Infallible>;

    fn mail(request: Also<Self::Mail, Infallible>) -> Self::Mail {
        match request {
            Also::Here(request) => request,
            Also::There(never) => match never {},
        }
    }

    fn unmail(mail: Self::Mail) -> Also<Self::Mail, Infallible> {
        Also::Here(mail)
    }

    fn host(&self) -> &Host<LinkApi<Bytes, Peer>, Self> {
        &self.links
    }
}

teatro_silo::routes!(Far {
    SpawnApi<SendTask> => spawner,
    CounterApi => counters,
    AskerApi => askers,
});
teatro_silo::tasks!(Far {
    pinned TonicLink,
    pinned Borders,
    pinned Asker,
});

/// A started silo outside.
pub struct Outsider {
    silo: &'static Far,
    /// What it reports undelivered.
    pub losses: mpsc::UnboundedReceiver<Undeliverable<Peer>>,
    /// Which border its directory named, each time it was asked.
    pub located: mpsc::UnboundedReceiver<Peer>,
    /// The outcomes its grain hears, each with the counter it asked.
    told: mpsc::UnboundedReceiver<(u32, Result<u32, CallError>)>,
}

/// How long a message of a silo outside may take in all.
pub const DEADLINE: Duration = Duration::from_secs(10);

impl Outsider {
    /// Start a silo that says it is reached at `endpoint`, linked as
    /// `settings` say, whose directory names `borders` in turn for every
    /// counter.
    pub fn start(endpoint: &str, settings: &TonicConfig, borders: Vec<Peer>) -> Self {
        let me = Peer {
            endpoint: endpoint.to_owned(),
            incarnation: 1,
        };
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let (located, asked) = mpsc::unbounded_channel();
        let (lost, losses) = mpsc::unbounded_channel();
        let (telling, told) = mpsc::unbounded_channel();
        let links = shared::pin_all(&mut boot, config(), TonicLink::new(me.clone(), settings));
        let shared_links = links.share().unwrap();
        let joining = Joining {
            me,
            codec: Postcard,
            seed: teatro_tokio::seed().unwrap(),
            config: ClusterConfig::builder()
                .fenced_retry(Duration::from_millis(20))
                .build(),
            links,
            directory: shared::pin_all(&mut boot, config(), Borders { borders, located }),
        };
        let silo: &'static Far = Box::leak(Box::new(Far {
            binding: Tokio::new(Runtime::current()),
            config: SiloConfig::builder().response_timeout(DEADLINE).build(),
            spawner: shared::spawner(&mut boot, config()),
            counters: shared::host_remote::<CounterApi, _>(&mut boot, config()),
            askers: shared::pin_all(&mut boot, config(), Asker(telling)),
            links: shared_links,
            lost,
            network: shared::network(&mut boot, joining),
        }));
        let _running = boot.start(silo).unwrap();
        Self {
            silo,
            losses,
            located: asked,
            told,
        }
    }

    /// Call counter `key` with `msg`.
    pub fn call<M>(
        &self,
        key: u32,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send + 'static
    where
        M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
        CounterApi: Accepts<M> + Decodes<M>,
    {
        let called = Client::new(self.silo).request(&GrainId::<CounterApi>::new(key), msg);
        async move {
            let awaiting = called.await.map_err(|undelivered| undelivered.error())?;
            awaiting.reply().await
        }
    }

    /// Hand `frame` to the link to `border`, as it is.
    pub async fn transmit(&self, border: &Peer, frame: Frame<Bytes, Peer>) {
        let link = GrainId::<LinkApi<Bytes, Peer>>::new(border.clone());
        let taken = Client::new(self.silo).request(&link, Transmit(frame)).await;
        assert_eq!(taken.unwrap().reply().await, Ok(Ok(())));
    }

    /// Have its grain add `n` to `counter`, and wait for the outcome it hears.
    pub async fn call_into(&mut self, counter: u32, n: u32) -> Result<u32, CallError> {
        let asker = GrainId::<AskerApi>::new(1);
        let ask = Client::new(self.silo).request(&asker, Ask { counter, n });
        assert_eq!(ask.await.unwrap().reply().await, Ok(()));
        let told = tokio::time::timeout(DEADLINE * 2, self.told.recv()).await;
        let (from, count) = told.unwrap().unwrap();
        assert_eq!(from, counter);
        count
    }

    /// The next message it reports undelivered.
    pub async fn lost(&mut self) -> Undeliverable<Peer> {
        let lost = tokio::time::timeout(DEADLINE * 2, self.losses.recv()).await;
        lost.unwrap().unwrap()
    }
}
