//! The claims of the suite's clusters, and the grain that keeps them.

use alloc::string::String;
use alloc::vec::Vec;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use duplicate::duplicate;
use hashbrown::HashMap;
use teatro::Activation as _;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Presence;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_silo::Binding as _;
use teatro_silo::Cluster;
#[cfg(doc)]
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Silo;
use teatro_silo::pick_advertiser;

use crate::CounterApi;
use crate::KitCodec;
#[cfg(doc)]
use crate::KitDirectory;
#[cfg(doc)]
use crate::KitPresence;
use crate::RESPONSE_TIMEOUT;

/// Address of a silo of the suite's cluster. It names one run of one silo,
/// incarnation included: a silo started again takes another one.
pub type KitPeer = u8;

/// The silo the suite's scenarios call from.
pub const LEFT: KitPeer = 1;

/// The other silo of the suite's cluster.
pub const RIGHT: KitPeer = 2;

/// What the suite's silos carry across links: [`KitCodec`] frames in
/// vectors, between [`KitPeer`]s.
#[derive(Debug)]
pub enum KitCluster {}

impl Cluster for KitCluster {
    type Codec = KitCodec;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

/// The directory of the suite's cluster, shared by its silos and keyed by
/// the silo asking.
#[teatro::interface(
    name = "kit.claims",
    version = 1,
    key = KitPeer,
    placement = SiloOnly,
    mailbox(derive(Debug)),
)]
pub trait KitClaimsApi {
    #[accepts]
    #[silo_only]
    fn renew(_: Renew);
    #[accepts]
    #[silo_only]
    fn leave(_: Leave);
    #[accepts]
    #[silo_only]
    fn advertise(_: Advertise<Vec<u8>>);
    #[accepts]
    #[silo_only]
    fn claim(_: Claim<Vec<u8>, KitPeer>);
    #[accepts]
    #[silo_only]
    fn release(_: Release<Vec<u8>>);
    #[accepts]
    #[silo_only]
    fn locate(_: Locate<Vec<u8>, KitPeer>);
    #[accepts]
    #[silo_only]
    fn outage(_: Outage);
    #[accepts]
    #[silo_only]
    fn lapse(_: Lapse);
    #[accepts]
    #[silo_only]
    fn hang(_: Hang);
    #[accepts]
    #[silo_only]
    fn hang_from(_: HangFrom);
    #[accepts]
    #[silo_only]
    fn lapse_then_hang(_: LapseThenHang);
    #[accepts]
    #[silo_only]
    fn lapse_unheard(_: LapseUnheard);
    #[accepts]
    #[silo_only]
    fn hung(_: Hung);
    #[accepts]
    #[silo_only]
    fn unanswered(_: Unanswered);
    #[accepts]
    #[silo_only]
    fn renewals(_: Renewals);
    #[accepts]
    #[silo_only]
    fn repeated(_: Repeated);
    #[accepts]
    #[silo_only]
    fn advertises(_: Advertises);
    #[accepts]
    #[silo_only]
    fn join(_: Join);
    #[accepts]
    #[silo_only]
    fn leases(_: Leases);
    #[accepts]
    #[silo_only]
    fn presences(_: Presences);
    #[accepts]
    #[silo_only]
    fn holder(_: Holder);
    #[accepts]
    #[silo_only]
    fn sought(_: Sought);
}

/// Take the suite's directory down, or bring it back: while down, every
/// directory request fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.claims.outage", reply = ())]
pub struct Outage(pub bool);

/// End the lease of the silo `0`, as an operator revoking it would: its
/// claims and advertisements are dropped, and its next renewal is granted
/// another, with a [`Term`] of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lapse(pub KitPeer);

impl Message for Lapse {
    const NAME: &'static str = "kit.claims.lapse";
    type Reply = ();
}

/// Leave every renewal and advertisement of the silo `0` unanswered from
/// now on, as a directory that stopped responding without refusing would:
/// the silo's [`KitDirectory`] hangs on them, and on whatever else the silo
/// asks after one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hang(pub KitPeer);

impl Message for Hang {
    const NAME: &'static str = "kit.claims.hang";
    type Reply = ();
}

/// What a silo's [`KitDirectory`] is asked, as far as a fault tells it
/// apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Asked {
    /// To renew the silo's lease.
    Renewal,
    /// To advertise the silo's counters.
    Counters,
    /// To advertise any other interface.
    Advert,
    /// To advertise that the silo's counters drain.
    CountersDraining,
    /// To advertise that any other interface drains.
    Draining,
    /// To withdraw any advertisement.
    Withdrawal,
}

impl From<&Advertise<Vec<u8>>> for Asked {
    fn from(advert: &Advertise<Vec<u8>>) -> Self {
        let counters = advert.interface == Fingerprint::interface::<CounterApi>();
        match (advert.hosting, counters) {
            (Hosting::Open, true) => Self::Counters,
            (Hosting::Open, false) => Self::Advert,
            (Hosting::Draining, true) => Self::CountersDraining,
            (Hosting::Draining, false) => Self::Draining,
            (Hosting::Withdrawn, _) => Self::Withdrawal,
        }
    }
}

/// Leave what the silo `0` asks as `1` unanswered from now on. From the
/// first unanswered [`Asked::CountersDraining`] on, the directory answers the
/// silo nothing more, as if it had been sent a [`Hang`] then: it stops
/// responding as the silo's drain starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HangFrom(pub KitPeer, pub Asked);

impl Message for HangFrom {
    const NAME: &'static str = "kit.claims.hang_from";
    type Reply = ();
}

/// End the lease of the silo `0` as [`Lapse`] does, and leave what it asks
/// as [`Asked::Advert`] unanswered once a renewal told it so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LapseThenHang(pub KitPeer);

impl Message for LapseThenHang {
    const NAME: &'static str = "kit.claims.lapse_then_hang";
    type Reply = ();
}

/// End the lease of the silo `0` as [`Lapse`] does, and lose the answer to
/// the renewal that is granted the next one: the directory carried it out,
/// but the silo gets no reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LapseUnheard(pub KitPeer);

impl Message for LapseUnheard {
    const NAME: &'static str = "kit.claims.lapse_unheard";
    type Reply = ();
}

/// How many advertisements of the silo `0` were left unanswered,
/// withdrawals included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unanswered(pub KitPeer);

impl Message for Unanswered {
    const NAME: &'static str = "kit.claims.unanswered";
    type Reply = usize;
}

/// How often the silo `0` advertised or withdrew an interface while it
/// still waited for the answer to an earlier such request, which it does
/// for [`RESPONSE_TIMEOUT`]. Requests may take a little longer to arrive
/// than the next, so the last tenth of that time does not count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Repeated(pub KitPeer);

impl Message for Repeated {
    const NAME: &'static str = "kit.claims.repeated";
    type Reply = usize;
}

/// As what the silo `0` advertises the interface `1`, if it does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Advertises(pub KitPeer, pub Fingerprint);

impl Message for Advertises {
    const NAME: &'static str = "kit.claims.advertises";
    type Reply = Option<Hosting>;
}

/// How often the lease of the silo `0` was renewed since it last ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Renewals(pub KitPeer);

impl Message for Renewals {
    const NAME: &'static str = "kit.claims.renewals";
    type Reply = usize;
}

/// Whether what the silo `0` asks as `1` is to be left unanswered, as
/// [`Hang`] or [`HangFrom`] made it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hung(pub KitPeer, pub Asked);

impl Message for Hung {
    const NAME: &'static str = "kit.claims.hung";
    type Reply = bool;
}

/// Start the lease of the silo asking, as a silo connecting to a real
/// directory does: it is known under `name` if it has one, and supersedes
/// the earlier silo known under the same name, whose claims and
/// advertisements are dropped, and whose renewals are answered
/// [`Superseded`] until the lease of the later one ended.
/// A silo asking with the address of one that joined, whether its lease
/// holds, lapsed or ended since, or of one that left, gets no reply, and
/// nothing changes: two silos never share a lease, and one that left stays
/// gone. A silo only seen asking before may join once.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "kit.claims.join", reply = ())]
pub struct Join {
    /// The silo's stable name, as [`ClusterConfig::name`] gives it.
    pub name: Option<String>,
    /// How long the lease holds without renewal.
    pub lease: Duration,
    /// How often the silo renews its lease, as
    /// [`ClusterConfig::renew_every`] gives it: its claims are kept for
    /// this long past the lease.
    pub renew_every: Duration,
}

/// How many leases the directory holds: one for each silo that joined, or
/// was seen asking, and neither left nor lapsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "kit.claims.leases", reply = usize)]
pub struct Leases;

/// Every silo that joined or left since revision `after`, lapsed leases
/// included, as [`KitPresence`] publishes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Presences {
    /// The revision of the last change already known.
    pub after: u64,
}

impl Message for Presences {
    const NAME: &'static str = "kit.claims.presences";
    type Reply = Vec<Presence<KitPeer>>;
}

/// Which silo holds the claim of the grain whose interface has fingerprint
/// `interface` and whose encoded key is `key`, if any.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    /// The grain's interface.
    pub interface: Fingerprint,
    /// The grain's encoded key.
    pub key: Vec<u8>,
}

impl Message for Holder {
    const NAME: &'static str = "kit.claims.holder";
    type Reply = Option<KitPeer>;
}

/// How many lookups of grains whose encoded key is `0` found no host, whether
/// or not a silo drained that may have hosted them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sought(pub Vec<u8>);

impl Message for Sought {
    const NAME: &'static str = "kit.claims.sought";
    type Reply = usize;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KitLeaseState {
    Held,
    Lapsed,
    Left,
}

#[derive(Debug)]
pub(crate) struct KitLease {
    peer: KitPeer,
    name: Option<String>,
    until: Option<Duration>,
    grace: Duration,
    state: KitLeaseState,
    /// Goes up with each lease granted after one lapsed.
    term: Term,
    /// Whether a silo joined under this lease, rather than being seen
    /// asking first.
    joined: bool,
    /// How often it was renewed since it last ended.
    renewals: usize,
}

/// The grains each silo advertises, the activations each holds, with the
/// number of the claim, and the lease each silo's holdings hang from. A
/// [`KitPeer`] is the address of one run of a silo.
///
/// It records a silo as joined when its lease starts holding, as it joins or
/// is first seen asking, or renews after its lease lapsed; and as left when
/// its lease stops holding, as it leaves, lapses, runs out or is superseded
/// by a silo of the same name. Lapses with time are noticed when the
/// directory is next asked anything, [`Presences`] included.
#[derive(Debug, Default, teatro::LocalDispatch, teatro::Dispatch)]
pub struct KitClaims {
    advertised: Vec<(KitPeer, Advertise<Vec<u8>>)>,
    claims: Vec<(Fingerprint, Vec<u8>, KitPeer, ClaimNumber)>,
    leases: Vec<KitLease>,
    hung: Vec<KitPeer>,
    /// What else is left unanswered, and to which silo.
    hanging: Vec<(KitPeer, Asked)>,
    /// The silos whose advertisements hang once told of a lapse.
    hanging_once_told: Vec<KitPeer>,
    /// The silos whose next renewal is carried out without an answer.
    unheard: Vec<KitPeer>,
    /// How many advertisements of each silo were left unanswered.
    unanswered: HashMap<KitPeer, usize>,
    /// When each silo last asked about an interface without an answer.
    waiting: HashMap<(KitPeer, Fingerprint), Duration>,
    /// How often each silo asked again meanwhile.
    repeated: HashMap<KitPeer, usize>,
    /// The keys of the grains looked up that no silo hosted.
    sought: Vec<Vec<u8>>,
    down: bool,
    grace: Duration,
    presences: Vec<Presence<KitPeer>>,
}

impl KitClaims {
    /// Claims whose silos keep them for `grace` past their lease, as
    /// directories keep them for the silos' renewal period, unless a silo
    /// gave its own renewal period as it [`Join`]ed.
    #[must_use]
    pub fn new(grace: Duration) -> Self {
        Self {
            grace,
            ..Self::default()
        }
    }
}

impl Grain for KitClaims {
    type Interface = KitClaimsApi;
    type Error = NoReply;
}

impl Pinned for KitClaims {}

impl KitClaims {
    fn holder(&self, interface: Fingerprint, key: &[u8]) -> Option<KitPeer> {
        self.claims
            .iter()
            .find(|(at, held, ..)| *at == interface && held == key)
            .map(|&(_, _, holder, _)| holder)
    }

    fn locate(&self, interface: Fingerprint, version: u16, key: &[u8]) -> Located<KitPeer> {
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
        let advertisers =
            covering.map(|(peer, advert)| (advert.version, advert.hosting, advert.sharing, *peer));
        pick_advertiser(advertisers, version, 0)
    }
}

impl KitClaims {
    fn state(&self, asking: KitPeer) -> Option<KitLeaseState> {
        self.leases
            .iter()
            .find(|lease| lease.peer == asking)
            .map(|lease| lease.state)
    }

    /// Where the lease of `asking` is kept, starting it in `state` if the
    /// silo was not known.
    fn find(&mut self, asking: KitPeer, state: KitLeaseState) -> usize {
        if let Some(at) = self.leases.iter().position(|lease| lease.peer == asking) {
            return at;
        }
        self.leases.push(KitLease {
            peer: asking,
            name: None,
            until: None,
            grace: self.grace,
            state,
            term: Term::OPENING,
            joined: false,
            renewals: 0,
        });
        if state == KitLeaseState::Held {
            self.announce(asking, true);
        }
        self.leases.len() - 1
    }

    fn lease(&mut self, asking: KitPeer) -> &mut KitLease {
        let at = self.find(asking, KitLeaseState::Held);
        &mut self.leases[at]
    }

    /// Record that `silo` joined, or left.
    fn announce(&mut self, silo: KitPeer, joined: bool) {
        let revision = self.presences.last().map_or(1, |last| last.revision() + 1);
        self.presences.push(if joined {
            Presence::Joined { silo, revision }
        } else {
            Presence::Left { silo, revision }
        });
    }

    /// Move the lease at `at` to `state`, announcing the silo when its lease
    /// starts or stops holding.
    fn enter(&mut self, at: usize, state: KitLeaseState) {
        let lease = &mut self.leases[at];
        let held = lease.state == KitLeaseState::Held;
        lease.state = state;
        let peer = lease.peer;
        if held != (state == KitLeaseState::Held) {
            self.announce(peer, !held);
        }
    }

    fn drop_holdings(&mut self, peer: KitPeer) {
        self.claims.retain(|&(_, _, holder, _)| holder != peer);
        self.advertised.retain(|(at, _)| *at != peer);
    }

    fn expire(&mut self, now: Duration) {
        for at in 0..self.leases.len() {
            let lease = &self.leases[at];
            if lease.state == KitLeaseState::Held && lease.until.is_some_and(|until| until <= now) {
                let peer = lease.peer;
                self.enter(at, KitLeaseState::Lapsed);
                self.drop_holdings(peer);
            }
        }
    }

    /// Start the lease of `asking` as `join` says, unless a silo with the
    /// same address joined or left already: that is another silo, which must
    /// not share its record.
    fn join(&mut self, asking: KitPeer, join: Join, now: Duration) -> Result<(), NoReply> {
        let taken = self.leases.iter().any(|lease| {
            lease.peer == asking && (lease.joined || lease.state == KitLeaseState::Left)
        });
        if taken {
            return Err(NoReply);
        }
        if let Some(name) = &join.name {
            for at in 0..self.leases.len() {
                let lease = &self.leases[at];
                if lease.peer != asking
                    && lease.state != KitLeaseState::Left
                    && lease.name.as_ref() == Some(name)
                {
                    let peer = lease.peer;
                    self.enter(at, KitLeaseState::Lapsed);
                    self.drop_holdings(peer);
                }
            }
        }
        let at = self.find(asking, KitLeaseState::Held);
        let lease = &mut self.leases[at];
        lease.name = join.name;
        lease.grace = join.renew_every;
        lease.until = Some(now + join.lease + lease.grace);
        lease.joined = true;
        self.enter(at, KitLeaseState::Held);
        Ok(())
    }

    fn renew(
        &mut self,
        asking: KitPeer,
        lease: Duration,
        now: Duration,
    ) -> Result<Term, Superseded> {
        let at = self.find(asking, KitLeaseState::Held);
        if self.superseded(at) {
            return Err(Superseded);
        }
        let held = &mut self.leases[at];
        held.until = Some(now + lease + held.grace);
        held.renewals += 1;
        if held.state == KitLeaseState::Lapsed {
            held.term = Term(held.term.0 + 1);
            self.enter(at, KitLeaseState::Held);
            if self.hanging_once_told.contains(&asking) {
                self.hanging.push((asking, Asked::Advert));
            }
        }
        Ok(self.leases[at].term)
    }

    /// Whether the silo with the lease at `at`, which ended, has a later run:
    /// another silo that holds a lease under its name.
    fn superseded(&self, at: usize) -> bool {
        let ended = &self.leases[at];
        ended.state != KitLeaseState::Held
            && ended.name.is_some()
            && self
                .leases
                .iter()
                .any(|lease| lease.state == KitLeaseState::Held && lease.name == ended.name)
    }

    /// Whether what `asking` asks as `asked` is left unanswered.
    fn hangs(&self, asking: KitPeer, asked: Asked) -> bool {
        self.hung.contains(&asking) || self.hanging.contains(&(asking, asked))
    }

    /// Leave an advertisement of `asking` unanswered, which it asked as
    /// `asked`.
    fn leave_unanswered(&mut self, asking: KitPeer, asked: Asked) {
        *self.unanswered.entry(asking).or_default() += 1;
        if asked == Asked::CountersDraining {
            self.hung.push(asking);
        }
    }

    fn refuses(&self, asking: KitPeer) -> bool {
        self.down || self.state(asking) == Some(KitLeaseState::Left)
    }

    fn refuses_leased(&self, asking: KitPeer) -> bool {
        self.refuses(asking) || self.state(asking) == Some(KitLeaseState::Lapsed)
    }

    fn leave(&mut self, asking: KitPeer) {
        let at = self.find(asking, KitLeaseState::Left);
        self.enter(at, KitLeaseState::Left);
        self.drop_holdings(asking);
    }

    fn lapse(&mut self, asking: KitPeer) {
        self.drop_holdings(asking);
        let at = self.find(asking, KitLeaseState::Lapsed);
        self.leases[at].renewals = 0;
        if self.leases[at].state == KitLeaseState::Held {
            self.enter(at, KitLeaseState::Lapsed);
        }
    }

    fn claim(
        &mut self,
        asking: KitPeer,
        claim: Claim<Vec<u8>, KitPeer>,
    ) -> Result<(), Claimed<KitPeer>> {
        let held = self
            .claims
            .iter_mut()
            .find(|(at, key, ..)| *at == claim.interface && *key == claim.key);
        match held {
            Some((_, _, holder, _)) if *holder != asking => Err(Claimed(*holder)),
            Some((.., number)) => {
                *number = claim.number.max(*number);
                Ok(())
            }
            None => {
                self.claims
                    .push((claim.interface, claim.key, asking, claim.number));
                Ok(())
            }
        }
    }
}

duplicate! {
    [
        handle_trait maybe_send;
        [LocalHandle] [];
        [Handle] [+ Send];
    ]
    impl<S: Silo> handle_trait<Renew, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            Renew { lease }: Renew,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>> maybe_send {
            let asking = *cx.id().key();
            let now = cx.silo().binding().now();
            self.expire(now);
            if self.refuses(asking) {
                return ready(Err(NoReply));
            }
            let renewed = self.renew(asking, lease, now);
            let unheard = self.unheard.iter().position(|silo| *silo == asking);
            ready(match unheard {
                Some(at) => {
                    self.unheard.swap_remove(at);
                    Err(NoReply)
                }
                None => Ok(renewed),
            })
        }
    }

    impl<S: Silo> handle_trait<Leave, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            _: Leave,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let asking = *cx.id().key();
            self.expire(cx.silo().binding().now());
            ready(if self.down {
                Err(NoReply)
            } else {
                self.leave(asking);
                Ok(())
            })
        }
    }

    impl<S: Silo> handle_trait<Advertise<Vec<u8>>, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            advert: Advertise<Vec<u8>>,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let asking = *cx.id().key();
            self.expire(cx.silo().binding().now());
            let asked = Asked::from(&advert);
            let now = cx.silo().binding().now();
            let before = self.waiting.get(&(asking, advert.interface));
            if before.is_some_and(|before| now < *before + RESPONSE_TIMEOUT * 9 / 10) {
                *self.repeated.entry(asking).or_default() += 1;
            }
            if self.hangs(asking, asked) {
                self.waiting.insert((asking, advert.interface), now);
                self.leave_unanswered(asking, asked);
                return ready(Err(NoReply));
            }
            if self.refuses_leased(asking) {
                return ready(Err(NoReply));
            }
            self.lease(asking);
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

    impl<S: Silo> handle_trait<Claim<Vec<u8>, KitPeer>, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            claim: Claim<Vec<u8>, KitPeer>,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Result<(), Claimed<KitPeer>>, NoReply>> maybe_send {
            let asking = *cx.id().key();
            self.expire(cx.silo().binding().now());
            ready(if self.refuses_leased(asking) {
                Err(NoReply)
            } else {
                self.lease(asking);
                Ok(self.claim(asking, claim))
            })
        }
    }

    impl<S: Silo> handle_trait<Release<Vec<u8>>, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            release: Release<Vec<u8>>,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            if self.down {
                return ready(Err(NoReply));
            }
            let asking = *cx.id().key();
            self.claims.retain(|(at, key, holder, number)| {
                !(*at == release.interface
                    && *key == release.key
                    && *holder == asking
                    && *number <= release.number)
            });
            ready(Ok(()))
        }
    }

    impl<S: Silo> handle_trait<Locate<Vec<u8>, KitPeer>, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            locate: Locate<Vec<u8>, KitPeer>,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Located<KitPeer>, NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            ready(if self.down {
                Err(NoReply)
            } else {
                let located = self.locate(locate.interface, locate.version, &locate.key);
                if matches!(located, Located::Draining | Located::Nowhere) {
                    self.sought.push(locate.key);
                }
                Ok(located)
            })
        }
    }

    impl<C> handle_trait<Outage, C> for KitClaims {
        fn handle(
            &mut self,
            Outage(down): Outage,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.down = down;
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Lapse, C> for KitClaims {
        fn handle(
            &mut self,
            Lapse(asking): Lapse,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.lapse(asking);
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Hang, C> for KitClaims {
        fn handle(
            &mut self,
            Hang(asking): Hang,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.hung.push(asking);
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Hung, C> for KitClaims {
        fn handle(
            &mut self,
            Hung(asking, asked): Hung,
            _: &mut C,
        ) -> impl Future<Output = Result<bool, NoReply>> maybe_send {
            ready(Ok(self.hangs(asking, asked)))
        }
    }

    impl<C> handle_trait<HangFrom, C> for KitClaims {
        fn handle(
            &mut self,
            HangFrom(asking, asked): HangFrom,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.hanging.push((asking, asked));
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<LapseThenHang, C> for KitClaims {
        fn handle(
            &mut self,
            LapseThenHang(asking): LapseThenHang,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.lapse(asking);
            self.hanging_once_told.push(asking);
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<LapseUnheard, C> for KitClaims {
        fn handle(
            &mut self,
            LapseUnheard(asking): LapseUnheard,
            _: &mut C,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.lapse(asking);
            self.unheard.push(asking);
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Unanswered, C> for KitClaims {
        fn handle(
            &mut self,
            Unanswered(asking): Unanswered,
            _: &mut C,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            ready(Ok(self.unanswered.get(&asking).copied().unwrap_or_default()))
        }
    }

    impl<C> handle_trait<Sought, C> for KitClaims {
        fn handle(
            &mut self,
            Sought(key): Sought,
            _: &mut C,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            ready(Ok(self.sought.iter().filter(|sought| **sought == key).count()))
        }
    }

    impl<C> handle_trait<Repeated, C> for KitClaims {
        fn handle(
            &mut self,
            Repeated(asking): Repeated,
            _: &mut C,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            ready(Ok(self.repeated.get(&asking).copied().unwrap_or_default()))
        }
    }

    impl<C> handle_trait<Advertises, C> for KitClaims {
        fn handle(
            &mut self,
            Advertises(silo, interface): Advertises,
            _: &mut C,
        ) -> impl Future<Output = Result<Option<Hosting>, NoReply>> maybe_send {
            let advertised = self
                .advertised
                .iter()
                .find(|(peer, advert)| advert.interface == interface && *peer == silo)
                .map(|(_, advert)| advert.hosting);
            ready(Ok(advertised))
        }
    }

    impl<C> handle_trait<Renewals, C> for KitClaims {
        fn handle(
            &mut self,
            Renewals(asking): Renewals,
            _: &mut C,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            let lease = self.leases.iter().find(|lease| lease.peer == asking);
            ready(Ok(lease.map_or(0, |lease| lease.renewals)))
        }
    }

    impl<S: Silo> handle_trait<Join, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            join: Join,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let asking = *cx.id().key();
            let now = cx.silo().binding().now();
            self.expire(now);
            ready(self.join(asking, join, now))
        }
    }

    impl<S: Silo> handle_trait<Holder, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            Holder { interface, key }: Holder,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Option<KitPeer>, NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            ready(Ok(self.holder(interface, &key)))
        }
    }

    impl<S: Silo> handle_trait<Leases, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            _: Leases,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            let held = self
                .leases
                .iter()
                .filter(|lease| lease.state == KitLeaseState::Held)
                .count();
            ready(Ok(held))
        }
    }

    impl<S: Silo> handle_trait<Presences, Cx<S, KitClaimsApi>> for KitClaims {
        fn handle(
            &mut self,
            Presences { after }: Presences,
            cx: &mut Cx<S, KitClaimsApi>,
        ) -> impl Future<Output = Result<Vec<Presence<KitPeer>>, NoReply>> maybe_send {
            self.expire(cx.silo().binding().now());
            let since = self
                .presences
                .iter()
                .filter(|presence| presence.revision() > after)
                .copied()
                .collect();
            ready(Ok(since))
        }
    }
}
