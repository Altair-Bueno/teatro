//! The gRPC border binding of [`teatro-router`](teatro_router): it lets silos
//! outside the domain (the cluster whose silos trust each other) call grains,
//! over mutual TLS.
//!
//! Pick it when the peer is itself a silo, such as one on a device or in a
//! factory. A silo outside needs nothing but a
//! [`TonicLink`](teatro_tonic::TonicLink) with a certificate, and a directory
//! that names this border for the grains it may reach. It calls and sends as
//! to any silo. For programs that are not silos, use `teatro-router-http`.
//!
//! # Opening the border
//!
//! A border silo hosts the router's sessions and plugs next to its grains, and
//! [`serve`] hands each frame of a peer to its session. This one lets every
//! peer add to any counter whose certificate the authority issued with one URI
//! that names it.
//!
//! ```no_run
//! use core::time::Duration;
//! use std::sync::Arc;
//! use std::time::SystemTime;
//! use std::time::UNIX_EPOCH;
//!
//! use serde::Deserialize;
//! use serde::Serialize;
//! use teatro::LocalDispatch;
//! use teatro::grain::Grain;
//! use teatro::grain::LocalHandle;
//! use teatro::grain::Virtual;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::spawn::SpawnApi;
//! use teatro::time::Clock;
//! use teatro_postcard::Postcard;
//! use teatro_router::authenticate::AuthenticateApi;
//! use teatro_router::authenticate::Attributes;
//! use teatro_router::authorize::AttributeTable;
//! use teatro_router::authorize::AttributesApi;
//! use teatro_router::authorize::AuthorizeApi;
//! use teatro_router::authorize::Grant;
//! use teatro_router::authorize::KeyRule;
//! use teatro_router::authorize::Rule;
//! use teatro_router::authorize::RulePolicy;
//! use teatro_router::authorize::RulePolicyConfig;
//! use teatro_router::border::Exports;
//! use teatro_router::border::RouterConfig;
//! use teatro_router::border::SessionsApi;
//! use teatro_router::border::pin_sessions;
//! use teatro_router_certificate::CertificateAuthenticator;
//! use teatro_router_tonic::serve;
//! use teatro_silo::Boot;
//! use teatro_silo::DrainConfig;
//! use teatro_silo::Host;
//! use teatro_silo::HostConfig;
//! use teatro_silo::MemoryStores;
//! use teatro_silo::SendTask;
//! use teatro_silo::Silo;
//! use teatro_silo::SiloConfig;
//! use teatro_silo::Standalone;
//! use teatro_silo::Stored;
//! use teatro_silo::StoredConfig;
//! use teatro_silo::shared;
//! use teatro_tokio::Tokio;
//! use teatro_tokio::TokioChannels;
//! use teatro_tonic::Listener;
//! use teatro_tonic::OutsideConfig;
//! use teatro_tonic::Tls;
//! use teatro_tonic::TonicConfig;
//! use tonic::transport::Certificate;
//! use tonic::transport::ClientTlsConfig;
//! use tonic::transport::Identity;
//! use tonic::transport::ServerTlsConfig;
//!
//! #[teatro::interface(
//!     name = "doc.counter",
//!     version = 1,
//!     key = u32,
//!     placement = Anywhere,
//!     derive(Serialize, Deserialize),
//! )]
//! trait CounterApi {
//!     fn add(n: u32) -> u32;
//! }
//!
//! #[derive(Clone, Default, LocalDispatch)]
//! struct Counter {
//!     total: u32,
//! }
//!
//! impl Grain for Counter {
//!     type Interface = CounterApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Counter {}
//!
//! impl<C> LocalHandle<Add, C> for Counter {
//!     async fn handle(&mut self, add: Add, _: &mut C) -> Result<u32, NoReply> {
//!         self.total += add.n;
//!         Ok(self.total)
//!     }
//! }
//!
//! /// Names this border, apart from any other of the same silo.
//! struct Plant;
//!
//! struct Edge {
//!     binding: Tokio,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<SendTask>, Self>,
//!     counters: Stored<Counter, Self>,
//!     authenticate: Host<AuthenticateApi<Plant>, Self>,
//!     authorize: Host<AuthorizeApi<Plant>, Self>,
//!     attributes: Host<AttributesApi<Plant>, Self>,
//!     sessions: Host<SessionsApi<TokioChannels, Plant>, Self>,
//! }
//!
//! impl Silo for Edge {
//!     type Binding = Tokio;
//!     type Flavor = teatro_silo::binding::Shared;
//!     type Cluster = Standalone;
//!
//!     fn binding(&self) -> &Tokio {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//! }
//!
//! impl Clock for Edge {
//!     type Instant = Duration;
//!
//!     fn now(&self) -> Duration {
//!         SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default()
//!     }
//! }
//!
//! teatro_silo::routes!(Edge {
//!     SpawnApi<SendTask> => spawner,
//!     stored CounterApi = Counter => counters,
//!     AuthenticateApi<Plant> => authenticate,
//!     AuthorizeApi<Plant> => authorize,
//!     AttributesApi<Plant> => attributes,
//!     SessionsApi<TokioChannels, Plant> => sessions,
//! });
//! teatro_silo::tasks!(Edge {
//!     virtual Counter,
//!     pinned CertificateAuthenticator<Plant>,
//!     pinned RulePolicy<Plant>,
//!     pinned AttributeTable<Plant>,
//! });
//!
//! fn policy() -> RulePolicy<Plant> {
//!     let anybody = Rule {
//!         attributes: Attributes::default(),
//!         grants: vec![Grant::call::<CounterApi, Add>(KeyRule::Any)],
//!     };
//!     RulePolicy::new(RulePolicyConfig::builder().rules(vec![anybody]).build())
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // The server's certificate, and the authority its peers' certificates
//!     // come from.
//!     let authority = Certificate::from_pem(std::fs::read("authority.pem")?);
//!     let identity = Identity::from_pem(std::fs::read("cert.pem")?, std::fs::read("key.pem")?);
//!     let tls = Tls {
//!         server: ServerTlsConfig::new()
//!             .identity(identity)
//!             .client_ca_root(authority.clone()),
//!         client: ClientTlsConfig::new().ca_certificate(authority),
//!     };
//!     let settings = TonicConfig::builder()
//!         .bind("0.0.0.0:7443".parse()?)
//!         .tls(tls)
//!         .build();
//!
//!     let router = RouterConfig::default();
//!     let exports = Arc::new(Exports::new().call::<CounterApi, Add, _>(Postcard));
//!     let config = HostConfig::default;
//!     let mut boot = Boot::new();
//!     let silo: &'static Edge = Box::leak(Box::new(Edge {
//!         binding: Tokio::new(tokio::runtime::Handle::current()),
//!         config: SiloConfig::default(),
//!         spawner: shared::spawner(&mut boot, config()),
//!         counters: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
//!         authenticate: shared::pin_all(&mut boot, config(), CertificateAuthenticator::default()),
//!         authorize: shared::pin_all(&mut boot, config(), policy()),
//!         attributes: shared::pin_all(&mut boot, config(), AttributeTable::new()),
//!         sessions: pin_sessions::<Plant, _>(&mut boot, config(), router, &exports),
//!     }));
//!     let running = boot.start(silo)?;
//!
//!     let listener = Listener::bind(&settings, teatro_tokio::seed()?)?;
//!     let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
//!     let serving = tokio::spawn(serve::<Plant, _>(
//!         listener,
//!         silo,
//!         router,
//!         OutsideConfig::default(),
//!         async { _ = stopped.await },
//!     ));
//!
//!     // Drain while the border still serves, then stop serving.
//!     tokio::signal::ctrl_c().await?;
//!     running.drain(DrainConfig::default()).await;
//!     _ = stop.send(());
//!     serving.await??;
//!     Ok(())
//! }
//! ```
//!
//! [`serve_local`] does the same for a silo that keeps its grains on one
//! thread, with a [`LocalBorder`](teatro_router::local::LocalBorder) instead of
//! sessions.
//!
//! # Calls and replies
//!
//! The reply to a call comes in the answer to its own request, so the border
//! opens no connection to a peer, whatever address the peer names. So does the
//! outcome of a [`call_into`](teatro::messaging::LocalCallInto): the router
//! takes such a message as a call, for which it needs a grant to
//! [call](teatro_router::authorize::Grant::call), and never learns where the outcome goes.
//!
//! A silo outside has to call the border itself: a call another silo sent on
//! for it may run, but its reply finds no way back, and its caller hears that
//! there is none when the answer comes.
//!
//! # Who a peer is
//!
//! The listener verifies the client's certificate against the `client_ca_root`
//! of its settings, and turns away clients without one. The session gets it as
//! [`Credentials`] that the [transport](Vouched::Transport) vouches for, for a
//! plug such as the `CertificateAuthenticator` of
//! `teatro-router-certificate`. They are also
//! [protected against replays](Credentials::replay_protected): TLS keeps third
//! parties from replaying a frame within a connection, and the server takes no
//! early data (0-RTT), as [`Listener::serve_outside`] says.
//!
//! The session is keyed by the digest of the client's own certificate
//! ([`session_of`]). All connections with one certificate share it, and it does
//! not close with any of them: it ends once it was idle for
//! [`RouterConfig::session_idle`], when the certificate expires, or when the
//! plug refuses it as the session has to
//! [authenticate again](teatro_router::border::reauthenticate), also over connections that stay
//! open. A peer that
//! renews its certificate gets another session as it connects with the new one,
//! and calls it made under the old one are still answered.
//!
//! When a certificate expires is for the authentication plug to say, and so
//! for the clock that one reads. `CertificateAuthenticator` reads the
//! [`Clock`](teatro::time::Clock) of the silo, which must tell the time since the
//! Unix epoch. The session then counts the time that was left on the clock of
//! the silo's binding.
//!
//! # What a peer can make the border hold
//!
//! - Sessions, frames that wait for a plug, and messages admitted but not
//!   answered: [`RouterConfig`] bounds each, per shard or per session.
//! - Requests open at once on a connection, handshakes that never end, and
//!   answers nobody reads when the server is to stop: [`OutsideConfig`].
//! - The size of a frame:
//!   [`TonicConfig::max_message`](teatro_tonic::TonicConfig::max_message).
//! - Connections are not bounded here. Limit them, for each source too, in
//!   front of the border.
//!
//! The border does not apply the time to live that a frame carries, which may
//! be shorter than its message's own, as when the peer's turn had a deadline.
//! Inside the domain a message has the time to live of its type
//! ([`Message::TTL`](teatro::grain::Message::TTL)), counted anew from the border, so
//! it may run after its peer stopped waiting. A peer that disconnects or stops
//! waiting gets no answer. What the session admitted still runs, and gives its
//! place back when it ends.
//!
//! # What the peer's silo hears
//!
//! | The router's answer | At the peer's silo |
//! |---|---|
//! | a reply, or that there is none | the same |
//! | a one-way message was taken | nothing more |
//! | [`Refusal::Draining`] | it looks the grain up again and sends the message there, until its time runs out: another border may take it |
//! | any other [`Refusal`], or [`Answer::Undelivered`] | the call, or the outcome of a `call_into`, [was refused](teatro::messaging::CallError::Refused), and a one-way message is reported [refused](teatro::system::link::Loss::Refused): it never ran, and is not sent again |
//! | [`Answer::NoReply`] | the call, or the outcome of a `call_into`, has [no reply](teatro::messaging::CallError::NoReply), and a one-way message is reported [lost](teatro::system::link::Loss::Lost): it may have run |
//!
//! The peer's silo believes the border in this, as it does whoever hosts a
//! grain: a border that says that a call was refused although it ran has its
//! caller make it again.
//!
//! The caller cannot tell one refusal from another. Its silo's link logs which
//! it was, in one word, except for a `call_into`, whose refusal the border
//! answers with a failed outcome.
//!
//! The request of a `call_into` has no limit of its own at the peer's silo,
//! so that an outcome made after the message's time to live still finds its
//! way. When a connection breaks, or a status is not the router's, the grain
//! hears that there is [no reply](teatro::messaging::CallError::NoReply), and the peer
//! [silo](teatro_silo::Silo::undelivered) hears of the
//! message. When the peer's silo itself drains while the request is open, its
//! drain waits for the outcome, and is
//! [cut short](teatro_silo::Drained::cut_short) if none came in time: if that
//! silo then stops, the outcome is lost. A border that never answers holds
//! such a message's place among those on their way to it.
//!
//! # Stopping
//!
//! [Drain](teatro_silo::Running::drain) the border silo while this still
//! serves, then resolve `shutdown`: the server ends once it wrote the answers
//! it owes, or [`OutsideConfig::shutdown_grace`] later, if a peer does not read
//! them. See [`pin_sessions`](teatro_router::border::pin_sessions).
#![no_std]

extern crate alloc;

use alloc::vec::Vec;
use core::future::Future;

use bytes::Bytes;
use sha2::Digest as _;
use sha2::Sha256;
use teatro::CallError;
use teatro::GrainId;
use teatro::runtime::Acknowledgement;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Wanted;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::Scheme;
use teatro_router::authenticate::Vouched;
use teatro_router::authorize::AuthorizeApi;
use teatro_router::border::RouterConfig;
use teatro_router::border::SessionsApi;
use teatro_router::front::Answer;
use teatro_router::front::ChannelsOf;
use teatro_router::front::Inbound;
use teatro_router::front::OutsideFrame;
use teatro_router::front::Reach;
use teatro_router::front::Refusal;
use teatro_router::front::SessionKey;
use teatro_router::front::shard_of;
use teatro_router::local::Arrived;
use teatro_router::local::LocalBorderApi;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Route;
use teatro_tonic::ClientCertificates;
use teatro_tonic::Listener;
use teatro_tonic::NotTaken;
use teatro_tonic::Outside;
use teatro_tonic::OutsideConfig;
use teatro_tonic::Peer;
use teatro_tonic::ServeError;

/// The first byte of the key of a certificate's session. With it the key is
/// longer than one of the HTTP front-end, which is a digest alone, so that no
/// token names the session of a certificate.
const CERTIFICATE: u8 = 1;

/// The session of the peer whose own certificate is `leaf`, in DER: its
/// SHA-256 digest, in a space no token of the HTTP front-end reaches.
#[must_use]
pub fn session_of(leaf: &[u8]) -> SessionKey {
    let mut key = Vec::from([CERTIFICATE]);
    key.extend(Sha256::digest(leaf));
    SessionKey(key)
}

/// Serve silos outside the domain over gRPC, at the border `B` of `silo`, until
/// `shutdown` resolves: each frame goes to the session of the client
/// certificate it came with.
///
/// The [crate page](crate) shows how to open a border, and says what a peer
/// must present, what it hears and how to stop.
///
/// # Errors
///
/// [`ServeError::Insecure`] when the settings of `listener` hold no TLS: it
/// then serves nobody. Otherwise when the socket or the server fails.
pub async fn serve<B: 'static, S>(
    listener: Listener,
    silo: &'static S,
    router: RouterConfig,
    config: OutsideConfig,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), ServeError>
where
    S: Reach<SessionsApi<ChannelsOf<S>, B>, Inbound<ChannelsOf<S>>>,
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Answer>: Send,
{
    let handler = move |outside| handle::<B, S>(silo, router, outside);
    listener.serve_outside(handler, config, shutdown).await
}

/// [`serve`], for a border silo that keeps its grains on one thread, and hands
/// each frame to its [`LocalBorder`](teatro_router::local::LocalBorder) instead of a session.
///
/// The plugs of the border `B` say who may be let in this way. `listener`
/// verifies the certificates as for [`serve`], the plug gets them as
/// [there](crate#who-a-peer-is), and the peer's silo hears the same answers. The returned future reads the frames, and stays on the
/// thread of the silo.
///
/// `config` bounds the requests of one connection, and
/// [`LocalBorderConfig::open_frames`](teatro_router::local::LocalBorderConfig::open_frames)
/// those of all together. Stop as with [`serve`]: drain the silo while this
/// still serves, then resolve `shutdown`.
///
/// # Errors
///
/// As [`serve`].
pub async fn serve_local<B: 'static, S>(
    listener: Listener,
    silo: &'static S,
    config: OutsideConfig,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), ServeError>
where
    S: Route<LocalBorderApi<ChannelsOf<S>, B>> + Route<AuthenticateApi<B>> + Route<AuthorizeApi<B>>,
{
    let handler = move |outside| handle_local::<B, S>(silo, outside);
    listener
        .serve_outside_local(handler, config, shutdown)
        .await
}

/// Hand a frame to the silo's [`LocalBorder`](teatro_router::local::LocalBorder), wait for
/// what becomes of it, and say so.
async fn handle_local<B: 'static, S>(
    silo: &'static S,
    Outside {
        frame,
        certificates,
    }: Outside,
) -> Result<Option<Frame<Bytes, Peer>>, NotTaken>
where
    S: Route<LocalBorderApi<ChannelsOf<S>, B>>,
{
    let header = frame.header;
    let waits = Waits::of(&frame);
    let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
    let arrived = Arrived {
        credentials: presented(&certificates),
        frame: outside(frame, waits),
        answer,
    };
    let border = GrainId::<LocalBorderApi<ChannelsOf<S>, B>>::new(());
    let answer = if Client::new(silo).post_local(&border, arrived).await.is_ok() {
        ChannelsOf::<S>::recv(&mut answered).await
    } else {
        Some(Answer::Refused(Refusal::Busy))
    };
    verdict(header, waits, answer)
}

/// What the plug hears of a peer with `certificates`, which TLS verified.
fn presented(certificates: &ClientCertificates) -> Credentials {
    Credentials {
        scheme: Scheme::CERTIFICATE,
        presented: certificates.chain().flatten().copied().collect(),
        vouched: Vouched::Transport,
        replay_protected: true,
    }
}

/// Hand a frame to its session, wait for what becomes of it, and say so.
async fn handle<B: 'static, S>(
    silo: &'static S,
    router: RouterConfig,
    Outside {
        frame,
        certificates,
    }: Outside,
) -> Result<Option<Frame<Bytes, Peer>>, NotTaken>
where
    S: Reach<SessionsApi<ChannelsOf<S>, B>, Inbound<ChannelsOf<S>>>,
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Answer>: Send,
{
    let header = frame.header;
    let waits = Waits::of(&frame);
    let session = session_of(certificates.leaf());
    let to =
        GrainId::<SessionsApi<ChannelsOf<S>, B>>::new(shard_of(&session, router.session_shards));
    let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
    let inbound = Inbound {
        session,
        credentials: Some(presented(&certificates)),
        frame: outside(frame, waits),
        interactive: false,
        answer,
    };
    let answer = if silo.tell(to, inbound).await.is_ok() {
        ChannelsOf::<S>::recv(&mut answered).await
    } else {
        Some(Answer::Refused(Refusal::Busy))
    };
    verdict(header, waits, answer)
}

/// What a peer's silo waits for after sending a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Waits {
    /// The reply to the call with this id.
    Reply(u64),
    /// What a grain of its own wants to learn of the outcome of a message.
    Outcome(Wanted),
    /// Whether the frame was taken.
    Taken,
}

impl Waits {
    fn of(frame: &Frame<Bytes, Peer>) -> Self {
        match (frame.header.kind, &frame.continuation) {
            (Kind::Call(id), _) => Self::Reply(id),
            (Kind::Send, Some(continuation)) => Self::Outcome(continuation.wanted),
            (
                Kind::Send
                | Kind::Reply(_)
                | Kind::NoReply(..)
                | Kind::Outcome
                | Kind::NoOutcome(_)
                | Kind::Moved,
                _,
            ) => Self::Taken,
        }
    }
}

/// `frame` as the sessions take it. One whose outcome its silo waits for is a
/// call to them, and where that goes stays between this binding and the silo.
/// The peer a frame names is left out as well: nobody follows it.
fn outside(frame: Frame<Bytes, Peer>, waits: Waits) -> OutsideFrame {
    let (kind, continuation) = if matches!(waits, Waits::Outcome(_)) {
        (Kind::Call(0), None)
    } else {
        (frame.header.kind, frame.continuation)
    };
    Frame {
        header: Header {
            kind,
            ..frame.header
        },
        key: frame.key.into(),
        payload: frame.payload.into(),
        continuation: continuation.map(|continuation| Continuation {
            interface: continuation.interface,
            version: continuation.version,
            key: continuation.key.into(),
            message: continuation.message,
            context: continuation.context.into(),
            wanted: continuation.wanted,
        }),
        peer: None,
        id: None,
    }
}

/// What the peer's silo hears of a frame with `header` that the router
/// answered with `answer`: none when the task that proxied it ended without.
fn verdict(
    header: Header,
    waits: Waits,
    answer: Option<Answer>,
) -> Result<Option<Frame<Bytes, Peer>>, NotTaken> {
    let answered = |kind, payload: Vec<u8>| {
        Ok(Some(Frame {
            header: Header {
                kind,
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                ..header
            },
            key: Bytes::new(),
            payload: payload.into(),
            continuation: None,
            peer: None,
            id: None,
        }))
    };
    match (waits, answer) {
        (_, Some(Answer::Refused(Refusal::Draining))) => Err(NotTaken::Draining),
        (Waits::Outcome(Wanted::Reply), Some(Answer::Replied(reply))) => {
            answered(Kind::Outcome, reply)
        }
        (Waits::Outcome(Wanted::Acknowledgement), Some(Answer::Replied(_))) => {
            let handled = Acknowledgement::Handled.as_bytes();
            answered(Kind::Outcome, handled.to_vec())
        }
        // A grain waits for the outcome: it hears here why there is none.
        (Waits::Outcome(_), Some(Answer::Refused(_) | Answer::Undelivered)) => answered(
            Kind::NoOutcome(CallError::Refused(teatro::messaging::Refusal::Other)),
            Vec::new(),
        ),
        (Waits::Outcome(_), Some(Answer::Taken | Answer::NoReply) | None) => {
            answered(Kind::NoOutcome(CallError::NoReply), Vec::new())
        }
        (_, Some(Answer::Refused(refusal))) => Err(NotTaken::Refused(word(refusal))),
        (_, Some(Answer::Undelivered)) => Err(NotTaken::Refused("undelivered")),
        (Waits::Reply(id), Some(Answer::Replied(reply))) => answered(Kind::Reply(id), reply),
        (Waits::Reply(id), Some(Answer::NoReply) | None) => {
            answered(Kind::NoReply(id, CallError::NoReply), Vec::new())
        }
        (_, Some(Answer::Taken)) => Ok(None),
        (Waits::Taken, Some(Answer::Replied(_) | Answer::NoReply) | None) => Err(NotTaken::Unknown),
    }
}

/// The word that tells the peer's silo of `refusal`.
const fn word(refusal: Refusal) -> &'static str {
    match refusal {
        Refusal::Draining => "draining",
        Refusal::Busy => "busy",
        Refusal::Unauthenticated => "unauthenticated",
        Refusal::Denied => "denied",
        Refusal::Challenged => "challenged",
        Refusal::Closed => "closed",
        Refusal::NotAccepted => "not accepted",
        Refusal::Malformed => "malformed",
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use teatro::runtime::Acknowledgement;
    use teatro::runtime::Fingerprint;
    use teatro::system::Header;
    use teatro::system::Kind;
    use teatro::system::Wanted;
    use teatro_router::front::Answer;
    use teatro_router::front::Refusal;

    use super::NotTaken;
    use super::Waits;
    use super::verdict;

    /// The word the peer is told, which is none that says the silo took the
    /// message.
    #[test]
    fn a_challenge_reaches_a_peer_as_a_word_of_its_own() {
        let header = Header {
            interface: Fingerprint::from(1),
            version: 1,
            message: Fingerprint::from(2),
            kind: Kind::Send,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        };
        let answer = Some(Answer::Refused(Refusal::Challenged));
        let Err(NotTaken::Refused(word)) = verdict(header, Waits::Reply(9), answer) else {
            unreachable!("a challenge refuses");
        };
        assert_eq!(word, "challenged");
    }

    /// The silo behind the border replies as to any call, but a peer that
    /// asked only whether its message was handled is told just that.
    #[test]
    fn a_reply_reaches_a_peer_as_what_it_asked_for() {
        let header = Header {
            interface: Fingerprint::from(1),
            version: 1,
            message: Fingerprint::from(2),
            kind: Kind::Send,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        };
        let handled = Acknowledgement::Handled.as_bytes();
        for (wanted, told) in [
            (Wanted::Reply, &[1, 2, 3][..]),
            (Wanted::Acknowledgement, handled),
        ] {
            let answer = Some(Answer::Replied(vec![1, 2, 3]));
            let Ok(Some(frame)) = verdict(header, Waits::Outcome(wanted), answer) else {
                unreachable!("the reply is an outcome");
            };
            assert_eq!(
                (frame.header.kind, &frame.payload[..]),
                (Kind::Outcome, told)
            );
        }
    }
}
