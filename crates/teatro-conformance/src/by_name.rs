//! Scenarios for interfaces that a cluster routes over a link that finds grains
//! by their names: [`Route::grain_link`].
//!
//! The link is the kit's own, in memory. Its transport tells the test of every
//! frame sent by name, and each silo's view of the directory of every lookup,
//! so that a scenario can tell which way a message went.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::time::Duration;

use duplicate::duplicate;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Receives;
use teatro::Virtual;
use teatro::runtime::Also;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Receive;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Loss;
use teatro_silo::MemoryStore;
use teatro_silo::PoolConfig;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::Seed;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;
use teatro_silo::Undeliverable;
use teatro_silo::cluster::GrainLinks;
use teatro_silo::cluster::Network;
use teatro_silo::local;

use super::Add;
use super::Harness;
use super::KitClaims;
use super::KitClaimsApi;
use super::KitCluster;
use super::KitCodec;
use super::KitDirectory;
use super::KitFrames;
use super::KitInbox;
use super::KitLink;
use super::KitPeer;
use super::LEFT;
use super::MEMBERS;
use super::RIGHT;
use super::THIRD;
use super::counter_key;
use super::ended_within;
use super::started;
use crate::elsewhere::Occupy;
use crate::kit::names::Exchange;
use crate::kit::names::ExchangeApi;
use crate::kit::names::Hushed;
use crate::kit::names::Listeners;
use crate::kit::names::Log;
use crate::kit::names::NamedLink;
use crate::kit::names::Rig;
use crate::kit::names::Seen;
use crate::kit::names::Verdict;
use crate::kit::names::ask_exchange;

mod failing;
mod leaving;
mod reaching;

pub use failing::by_name_a_frame_dropped_in_silence_is_never_sent_again;
pub use failing::by_name_a_full_grain_takes_the_message_in_its_turn;
pub use failing::by_name_a_hung_holder_leaves_one_message_in_doubt;
pub use failing::by_name_a_message_its_link_never_answers_for_runs_once;
pub use failing::by_name_a_refused_frame_goes_through_the_directory;
pub use failing::by_name_a_sender_does_not_return_to_a_holder_it_gave_up;
pub use failing::by_name_a_silent_holder_holds_up_no_other_grain;
pub use failing::by_name_fenced_holders_decline_until_their_claims_lapse;
pub use failing::by_name_messages_wait_out_a_crashed_holder;
pub use leaving::by_name_drains_of_a_holder_lose_no_message;
pub use leaving::by_name_drains_of_a_holder_wait_for_the_replies_of_calls;
pub use leaving::by_name_drains_of_a_sender_lose_no_message_on_its_way;
pub use leaving::by_name_messages_across_idle_ends_run_at_most_once;
pub use leaving::by_name_messages_follow_a_grain_that_moved;
pub use leaving::by_name_pools_are_found_through_the_directory;
pub use leaving::by_name_stops_of_a_sender_end_its_frames_on_their_way_back;
pub use leaving::by_name_stops_of_a_sender_end_its_frames_under_way;
pub use reaching::by_name_a_silo_takes_its_own_frame;
pub use reaching::by_name_messages_need_no_lookup;
pub use reaching::by_name_nobody_listening_costs_no_forward;
pub use reaching::by_name_nobody_listening_falls_back_at_once;
pub use reaching::by_name_silos_with_the_route_find_those_without_it;
pub use reaching::by_name_silos_without_the_route_find_those_with_it;
pub use reaching::by_name_unspread_interest_goes_through_the_directory;

/// The key of the note and of the till the scenarios use.
const KEY: u32 = 7;

/// How long a reply, and whatever a scenario waits for, may take.
const PATIENCE: Duration = Duration::from_secs(5);

/// How long a silo rests before it sends again what a fence held back.
const RETRY: Duration = Duration::from_millis(100);

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;

type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// Virtual grains that tell the test of their turns.
#[teatro::interface(
    name = "kit.by_name.note",
    version = 1,
    key = u32,
    placement = Anywhere,
    mailbox(derive(Debug, Clone)),
)]
pub(crate) trait NoteApi {
    #[accepts]
    fn add(_: Add);
    #[accepts]
    fn occupy(_: Occupy);
}

/// Pooled grains that tell the test of their turns.
#[teatro::interface(
    name = "kit.by_name.till",
    version = 1,
    key = u32,
    placement = Anywhere,
    mailbox(derive(Debug, Clone)),
)]
pub(crate) trait TillApi {
    #[accepts]
    fn add(_: Add);
}

#[derive(Debug, Default, Clone, teatro::Dispatch)]
pub(crate) struct Note;

impl Grain for Note {
    type Interface = NoteApi;
    type Error = NoReply;
}

impl Virtual for Note {}

impl<B: Binding> Handle<Add, Cx<Node<B>, NoteApi>> for Note {
    fn handle(
        &mut self,
        Add(item): Add,
        cx: &mut Cx<Node<B>, NoteApi>,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        cx.silo().ran(item);
        ready(Ok(item))
    }
}

impl<B: Binding> Handle<Occupy, Cx<Node<B>, NoteApi>> for Note {
    async fn handle(
        &mut self,
        Occupy: Occupy,
        cx: &mut Cx<Node<B>, NoteApi>,
    ) -> Result<(), NoReply> {
        cx.silo().occupied().await;
        Ok(())
    }
}

#[derive(Debug, Default, teatro::Dispatch)]
pub(crate) struct Till;

impl Grain for Till {
    type Interface = TillApi;
    type Error = NoReply;
}

impl Pinned for Till {}

impl<B: Binding> Handle<Add, Cx<Node<B>, TillApi>> for Till {
    fn handle(
        &mut self,
        Add(item): Add,
        cx: &mut Cx<Node<B>, TillApi>,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        cx.silo().ran(item);
        ready(Ok(item))
    }
}

/// A [`KitDirectory`] that tells the test of every lookup.
#[derive(teatro::Dispatch)]
#[dispatch(writes, reads(Renew, Advertise<Vec<u8>>))]
pub(crate) struct Asking<B: Binding> {
    me: KitPeer,
    directory: KitDirectory,
    asked: Sender<B, (KitPeer, Fingerprint)>,
}

impl<B: Binding> fmt::Debug for Asking<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Asking")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Grain for Asking<B> {
    type Interface = DirectoryApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for Asking<B> {}

impl<B, C> Handle<Locate<Vec<u8>, KitPeer>, C> for Asking<B>
where
    B: Binding,
    KitDirectory: Handle<Locate<Vec<u8>, KitPeer>, C>,
{
    fn handle(
        &mut self,
        locate: Locate<Vec<u8>, KitPeer>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Located<KitPeer>, NoReply>> {
        let _test_gone = B::Channels::try_send(&self.asked, (self.me, locate.interface));
        Handle::handle(&mut self.directory, locate, cx)
    }
}

duplicate! {
    [
        message                      answer;
        [Leave]                      [()];
        [Claim<Vec<u8>, KitPeer>]    [Result<(), Claimed<KitPeer>>];
        [Release<Vec<u8>>]           [()];
    ]
    impl<B, C> Handle<message, C> for Asking<B>
    where
        B: Binding,
        KitDirectory: Handle<message, C>,
    {
        fn handle(
            &mut self,
            msg: message,
            cx: &mut C,
        ) -> impl Future<Output = Result<answer, NoReply>> {
            Handle::handle(&mut self.directory, msg, cx)
        }
    }
}

duplicate! {
    [
        message                 answer;
        [Renew]                 [Result<Term, Superseded>];
        [Advertise<Vec<u8>>]    [()];
    ]
    impl<B, C> Query<message, C> for Asking<B>
    where
        B: Binding,
        KitDirectory: Query<message, C>,
    {
        fn query(
            &self,
            msg: message,
            cx: &mut C,
        ) -> impl Future<Output = Result<answer, NoReply>> {
            Query::query(&self.directory, msg, cx)
        }
    }
}

/// A silo of these scenarios.
pub(crate) struct Node<B: Binding> {
    me: KitPeer,
    binding: B,
    config: SiloConfig,
    /// Whether it routes notes and tills over its grain link.
    named: bool,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    notes: Host<NoteApi, Self>,
    note_store: Host<StoreApi<Note>, Self>,
    tills: Host<TillApi, Self>,
    exchange: Host<ExchangeApi, Self>,
    by_name: Host<teatro::system::GrainLinkApi<Vec<u8>, KitPeer>, Self>,
    claims: Host<KitClaimsApi, Self>,
    network: Option<Network<Self>>,
    ran: Sender<B, (KitPeer, u32)>,
    lost: Sender<B, (KitPeer, Loss)>,
    busy: Sender<B, Sender<B, ()>>,
}

impl<B: Binding> fmt::Debug for Node<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Node")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

impl<B: Binding> Node<B> {
    fn ran(&self, item: u32) {
        let _test_gone = B::Channels::try_send(&self.ran, (self.me, item));
    }

    /// Wait until the test lets the grain go.
    async fn occupied(&self) {
        let (release, mut released) = B::Channels::channel(Capacity::ONE);
        let _test_gone = B::Channels::try_send(&self.busy, release);
        let _released_or_gone: Option<()> = B::Channels::recv(&mut released).await;
    }
}

impl<B: Binding> Silo for Node<B> {
    type Binding = B;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = KitCluster;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }

    fn undelivered(silo: &SiloHandle<Self>, lost: &Undeliverable<KitPeer>) {
        let _test_gone = B::Channels::try_send(&silo.lost, (silo.me, lost.loss));
    }
}

teatro_silo::routes!(impl<B: Binding> Node<B> {
    SpawnApi<LocalTask> => spawner,
    StoreApi<Note> => note_store,
    ExchangeApi => exchange,
    KitClaimsApi => claims,
});

// Written out, as `over` in `routes!` could not leave the link out of a silo
// of the same type.
duplicate! {
    [
        interface    field;
        [NoteApi]    [notes];
        [TillApi]    [tills];
    ]
    impl<B: Binding> Route<interface> for Node<B> {
        type Mail = <interface as GrainInterface>::Request;
        type Implements = Also<interface, Infallible>;

        fn mail(request: Also<Self::Mail, Infallible>) -> Self::Mail {
            match request {
                Also::Here(request) => request,
                Also::There(never) => match never {},
            }
        }

        fn unmail(mail: Self::Mail) -> Also<Self::Mail, Infallible> {
            Also::Here(mail)
        }

        fn host(&self) -> &Host<interface, Self, Self::Mail> {
            &self.field
        }

        fn grain_link(&self) -> Option<&GrainLinks<Self>> {
            self.named.then_some(&self.by_name)
        }
    }
}

/// What a silo of a [`Town`] does.
#[derive(Debug, Clone, Copy)]
struct Plan {
    /// Whether it hosts notes and pools tills, or only reaches them.
    hosts: bool,
    /// Whether it routes them over its grain link.
    named: bool,
    prefer_own: bool,
}

/// Hosts both kinds of grain and finds them by name.
const HOLDER: Plan = Plan {
    hosts: true,
    named: true,
    prefer_own: true,
};

/// Hosts neither and finds them by name.
const CALLER: Plan = Plan {
    hosts: false,
    named: true,
    prefer_own: true,
};

/// A silo started in a [`Town`].
struct Site<B: Binding> {
    me: KitPeer,
    silo: SiloHandle<Node<B>>,
    client: Client<Node<B>>,
    running: Running<Node<B>>,
}

/// Both ends of a channel.
type Ends<B, T> = (Sender<B, T>, Receiver<B, T>);

/// Silos that share a directory and the transport of their grain links.
struct Town<B: Binding> {
    binding: B,
    seed: Seed,
    wires: Vec<(KitPeer, KitFrames<B>)>,
    frames: Vec<(KitPeer, KitInbox<B>)>,
    /// Ends the reader of a silo's frames.
    readers: Vec<(KitPeer, Sender<B, ()>)>,
    first: Option<SiloHandle<Node<B>>>,
    cluster: ClusterConfig,
    /// After how long without a message a note retires.
    idle: Option<Duration>,
    location_ttl: Duration,
    /// The mailbox of each note.
    mailbox: Capacity,
    ran: Ends<B, (KitPeer, u32)>,
    lost: Ends<B, (KitPeer, Loss)>,
    asked: Ends<B, (KitPeer, Fingerprint)>,
    busy: Ends<B, Sender<B, ()>>,
    held: Ends<B, Sender<B, ()>>,
}

/// Take all that `receiver` holds.
fn drained<B: Binding, T: 'static>(receiver: &mut Receiver<B, T>) -> Vec<T> {
    core::iter::from_fn(|| B::Channels::try_recv(receiver)).collect()
}

/// What comes next on `receiver`, whose sender the test holds.
async fn heard<B: Binding, T: 'static>(binding: &B, receiver: &mut Receiver<B, T>) -> T {
    let next = ended_within(binding, PATIENCE * 2, B::Channels::recv(receiver)).await;
    let Some(Some(next)) = next else {
        unreachable!("the scenario waited in vain");
    };
    next
}

/// Wait until `check` holds.
async fn until<B: Binding, F: Future<Output = bool>>(binding: &B, mut check: impl FnMut() -> F) {
    let end = binding.now().saturating_add(PATIENCE * 2);
    while !check().await {
        assert!(binding.now() < end, "the scenario waited in vain");
        binding.sleep(Duration::from_millis(1)).await;
    }
}

impl<B: Binding + SpawnLocal + Clone> Town<B> {
    fn new<H: Harness<Binding = B>>(binding: B) -> Self {
        let (wires, frames) = [LEFT, RIGHT, THIRD]
            .into_iter()
            .map(|peer| {
                let (wire, frames) = B::Channels::channel(Capacity::Unbounded);
                ((peer, wire), (peer, frames))
            })
            .unzip();
        Self {
            binding,
            seed: H::seed(),
            wires,
            frames,
            readers: Vec::new(),
            first: None,
            cluster: ClusterConfig::builder().fenced_retry(RETRY).build(),
            idle: None,
            location_ttl: Duration::from_secs(30),
            mailbox: Capacity::Unbounded,
            ran: B::Channels::channel(Capacity::Unbounded),
            lost: B::Channels::channel(Capacity::Unbounded),
            asked: B::Channels::channel(Capacity::Unbounded),
            busy: B::Channels::channel(Capacity::Unbounded),
            held: B::Channels::channel(Capacity::Unbounded),
        }
    }

    /// Start the silo `me` as `plan` says, and wait until the executor took
    /// all it runs, so that the next silo finds room for its own.
    async fn start(&mut self, me: KitPeer, plan: Plan) -> Site<B> {
        let mut boot = Boot::new();
        let config = HostConfig::default;
        let exchange = self
            .first
            .as_ref()
            .and_then(|first| first.exchange.share())
            .unwrap_or_else(|| local::pin_all(&mut boot, config(), Exchange::default()));
        let claims = self
            .first
            .as_ref()
            .and_then(|first| first.claims.share())
            .unwrap_or_else(|| {
                let claims = KitClaims::new(self.cluster.renew_every);
                local::pin_all(&mut boot, config(), claims)
            });
        let asking = Asking::<B> {
            me,
            directory: KitDirectory::new(me),
            asked: self.asked.0.clone(),
        };
        let by_name = NamedLink::<B> {
            me,
            peers: self.wires.clone(),
            held: self.held.0.clone(),
        };
        let joining = Joining {
            me,
            codec: KitCodec::default(),
            seed: self.seed.child(u64::from(me)),
            config: self.cluster.clone(),
            links: local::pin_all(
                &mut boot,
                config(),
                KitLink::<B>::new(me, self.wires.clone()),
            ),
            directory: local::pin_all(&mut boot, config(), asking),
        };
        let network = local::network(&mut boot, joining);
        let mut found = HostConfig::builder()
            .idle(self.idle)
            .mailbox(self.mailbox)
            .prefer_own_silo(plan.prefer_own)
            .build();
        found.location_ttl = Some(self.location_ttl);
        let pool = PoolConfig {
            location_ttl: Some(self.location_ttl),
            ..PoolConfig::builder().members(MEMBERS).build()
        };
        let silo = Node {
            me,
            binding: self.binding.clone(),
            config: SiloConfig::builder()
                .response_timeout(PATIENCE)
                .delivery_retry_every(Duration::from_millis(10))
                .build(),
            named: plan.named,
            spawner: local::spawner(&mut boot, config()),
            notes: if plan.hosts {
                local::host_virtual::<Note, _>(&mut boot, found)
            } else {
                local::host_remote::<NoteApi, _>(&mut boot, found)
            },
            note_store: local::pin_all(&mut boot, config(), MemoryStore::default()),
            tills: if plan.hosts {
                local::pool::<Till, _>(&mut boot, pool, [KEY])
            } else {
                local::host_remote::<TillApi, _>(&mut boot, found)
            },
            exchange,
            by_name: local::pin_all(&mut boot, config(), by_name),
            claims,
            network: Some(network),
            ran: self.ran.0.clone(),
            lost: self.lost.0.clone(),
            busy: self.busy.0.clone(),
        };
        let running = started(boot.start(silo));
        let silo = running.handle();
        self.first.get_or_insert_with(|| silo.clone());
        let Some(at) = self.frames.iter().position(|(peer, _)| *peer == me) else {
            unreachable!("no silo starts twice");
        };
        let (_, frames) = self.frames.remove(at);
        let (end, ended) = B::Channels::channel(Capacity::ONE);
        self.readers.push((me, end));
        read(&silo, frames, ended);
        let (last, mut taken) = B::Channels::channel(Capacity::ONE);
        let telling: LocalTask = Box::pin(async move {
            let _test_gone = B::Channels::try_send(&last, ());
        });
        let _executor_gone = silo.binding().offer_local(telling).await;
        heard(&self.binding, &mut taken).await;
        Site {
            me,
            client: running.client(),
            silo,
            running,
        }
    }

    /// Wait until the directory knows that the silos `hosts`, and they alone,
    /// may host notes and tills.
    async fn advertised(&self, site: &Site<B>, hosts: &[KitPeer]) {
        for (interface, key) in [
            (Fingerprint::interface::<NoteApi>(), KEY + 1),
            (Fingerprint::interface::<TillApi>(), KEY),
        ] {
            until(&self.binding, || async move {
                let locate = Locate::new(interface, 1, counter_key(key));
                match site.directory(locate).await {
                    Located::At(host) => hosts.contains(&host),
                    Located::Among(silos) => {
                        silos.len() == hosts.len() && hosts.iter().all(|host| silos.contains(host))
                    }
                    Located::Draining | Located::Nowhere => false,
                }
            })
            .await;
        }
    }

    /// Have `site` activate the note, wait until it listens for it, and
    /// forget what was seen until then.
    async fn activate(&mut self, site: &Site<B>) {
        assert_eq!(site.call(KEY, 0).await, Ok(0), "the note never ran");
        self.listening(site, &[site.me]).await;
        self.forget(site).await;
    }

    /// Wait until exactly the silos `peers` listen for the note.
    async fn listening(&self, site: &Site<B>, peers: &[KitPeer]) {
        until(&self.binding, || async move {
            site.listeners::<NoteApi>().await == peers
        })
        .await;
    }

    /// Wait until the directory names nobody for the note.
    async fn released(&self, site: &Site<B>) {
        until(
            &self.binding,
            || async move { site.holder().await.is_none() },
        )
        .await;
    }

    async fn forget(&mut self, site: &Site<B>) {
        let _seen = ask_exchange(&site.silo, Log).await;
        let _turns = self.turns();
        let _losses = self.losses();
        let _asked = drained::<B, _>(&mut self.asked.1);
    }

    /// The turns since they were last taken: where, and of which item.
    fn turns(&mut self) -> Vec<(KitPeer, u32)> {
        drained::<B, _>(&mut self.ran.1)
    }

    fn losses(&mut self) -> Vec<(KitPeer, Loss)> {
        drained::<B, _>(&mut self.lost.1)
    }

    /// How many lookups of notes and tills `site` made since they were last
    /// taken, with those of the others.
    fn lookups(&mut self, site: &Site<B>) -> usize {
        let watched = [
            Fingerprint::interface::<NoteApi>(),
            Fingerprint::interface::<TillApi>(),
        ];
        drained::<B, _>(&mut self.asked.1)
            .into_iter()
            .filter(|(by, interface)| *by == site.me && watched.contains(interface))
            .count()
    }

    /// Let the silo `me` stop reading its frames, as a process that died.
    async fn crash(&mut self, me: KitPeer) {
        for (_, reader) in self.readers.iter().filter(|(peer, _)| *peer == me) {
            let _reader_gone = B::Channels::try_send(reader, ());
        }
        self.binding.sleep(Duration::from_millis(1)).await;
    }

    /// Wait out whatever is still on its way, or would be sent again.
    async fn settle(&self) {
        self.binding.sleep(PATIENCE * 2).await;
    }
}

/// The frames sent by name that `from` sent, as the log has them.
fn sent_by(log: &[Seen], from: KitPeer) -> Vec<Verdict> {
    log.iter()
        .filter_map(|seen| match seen {
            Seen::Posted {
                from: sender,
                verdict,
                ..
            } if *sender == from => Some(*verdict),
            Seen::Posted { .. } | Seen::Settled { .. } => None,
        })
        .collect()
}

/// What a frame taken by `peer`, its receipt not held, looks like in the log.
const fn to(peer: KitPeer) -> Verdict {
    Verdict::To { peer, held: false }
}

/// How many of `turns` were of `item`.
fn runs(turns: &[(KitPeer, u32)], item: u32) -> usize {
    turns.iter().filter(|(_, ran)| *ran == item).count()
}

impl<B: Binding + SpawnLocal> Site<B> {
    async fn call(&self, key: u32, item: u32) -> Result<u32, CallError> {
        let note = GrainId::<NoteApi>::new(key);
        match self.client.request_local(&note, Add(item)).await {
            Ok(asked) => asked.reply().await,
            Err(undelivered) => Err(undelivered.error()),
        }
    }

    async fn post(&self, key: u32, item: u32) -> Result<(), CallError> {
        let note = GrainId::<NoteApi>::new(key);
        let posted = self.client.post_local(&note, Add(item)).await;
        posted.map_err(|undelivered| undelivered.error())
    }

    async fn post_till(&self, item: u32) -> Result<(), CallError> {
        let till = GrainId::<TillApi>::new(KEY);
        let posted = self.client.post_local(&till, Add(item)).await;
        posted.map_err(|undelivered| undelivered.error())
    }

    async fn rig(&self, rig: Rig) {
        ask_exchange(&self.silo, rig).await;
    }

    async fn log(&self) -> Vec<Seen> {
        ask_exchange(&self.silo, Log).await
    }

    /// Who listens for the grain [`KEY`] of `I`.
    async fn listeners<I: GrainInterface>(&self) -> Vec<KitPeer> {
        let listeners = Listeners {
            interface: Fingerprint::interface::<I>(),
            key: counter_key(KEY),
        };
        ask_exchange(&self.silo, listeners).await
    }

    /// Ask the directory `msg`, as this silo's test.
    async fn directory<M>(&self, msg: M) -> M::Reply
    where
        M: Message<Reply: Send>,
        KitClaimsApi: Receives<M>,
    {
        let directory = GrainId::<KitClaimsApi>::new(self.me);
        let Ok(asked) = self.client.request_local(&directory, msg).await else {
            unreachable!("the directory's mailbox is unbounded");
        };
        let Ok(answer) = asked.reply().await else {
            unreachable!("the directory answers the test");
        };
        answer
    }

    /// Which silo holds the claim of the note.
    async fn holder(&self) -> Option<KitPeer> {
        self.directory(crate::Holder {
            interface: Fingerprint::interface::<NoteApi>(),
            key: counter_key(KEY),
        })
        .await
    }
}

/// Hand every frame arriving on `frames` to `silo`, each in a task of its own
/// that tells its sender whether the silo took it, until `ended` hears of it.
/// A silo that hangs answers none.
fn read<B: Binding + SpawnLocal>(
    silo: &SiloHandle<Node<B>>,
    mut frames: KitInbox<B>,
    mut ended: Receiver<B, ()>,
) {
    let reader = silo.clone();
    let reading: LocalTask = Box::pin(async move {
        loop {
            let next = match select(
                pin!(B::Channels::recv(&mut frames)),
                pin!(B::Channels::recv(&mut ended)),
            )
            .await
            {
                Either::Left((next, _)) => next,
                Either::Right(_) => None,
            };
            let Some((Receive { from, frame }, receipt)) = next else {
                break;
            };
            let silo = reader.clone();
            let taking: LocalTask = Box::pin(async move {
                if ask_exchange(&silo, Hushed(silo.me)).await {
                    return;
                }
                let taken = Client::new(&silo).receive_local(from, frame).await;
                let _sender_gone = B::Channels::try_send(&receipt, taken.map(|()| None));
            });
            let _executor_gone = reader.binding().offer_local(taking).await;
        }
    });
    assert!(
        silo.binding().spawn_local(reading).is_ok(),
        "the binding refused a link reader"
    );
}
