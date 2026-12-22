use alloc::boxed::Box;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::pin::Pin;

use hashbrown::HashSet;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Pinned;
use teatro::Receives;
use teatro::Remote;
use teatro::runtime::Crosses;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro_silo::Awaits;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cx;
use teatro_silo::FrameSize;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Route;
use teatro_silo::Silo;
use teatro_silo::SpawnLocal;
use teatro_silo::local;

use crate::authorize::Action;
use crate::certificate::named;
use crate::exports::Answer;
use crate::exports::ChannelsOf;
use crate::exports::Refusal;
use crate::exports::Table;
use crate::exports::decoded;
use crate::exports::failed;
use crate::exports::replied;
use crate::exports::taken;
use crate::identity::Identity;
use crate::session::OutsideFrame;

/// The future of one proxied message, on the silo's own thread.
type Proxied = Pin<Box<dyn Future<Output = Answer>>>;

/// Proxies one exported message, as in [`Exports`](crate::Exports).
type Proxy<S> = Box<dyn Fn(&'static S, &[u8], &[u8], FrameSize) -> Proxied>;

/// [`Exports`](crate::Exports) of a silo that keeps its grains on one thread,
/// for its [`LocalBorder`].
///
/// The same messages can be exported, but for topics, and teatro's own
/// interfaces cannot either.
///
/// A codec runs in a turn of the border's grain. **One that panics on what a
/// peer sent takes the whole border down**, and may take the process: export
/// only messages whose decoding does not panic, whatever the bytes, and bound
/// how deep a type that holds itself may nest.
pub struct LocalExports<S: Silo>(Table<Proxy<S>>);

impl<S: Silo> fmt::Debug for LocalExports<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalExports")
            .field("names", &self.0.names)
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Default for LocalExports<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: Silo> LocalExports<S> {
    /// Export nothing.
    #[must_use]
    pub fn new() -> Self {
        Self(Table::new())
    }

    /// Also let peers call message `M` of grains of `J`, with keys,
    /// payloads and replies in `codec`.
    #[must_use]
    pub fn call<J, M, D>(self, codec: D) -> Self
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Remote + Awaits<S, J, M>>,
        M: Crosses<J> + Message<Reply: Send>,
        D: Decode<J::Key> + Decode<M> + Encode<M::Reply> + Clone + 'static,
    {
        let proxy: Proxy<S> = Box::new(move |silo, key, payload, size| {
            let codec = codec.clone();
            let decoded = decoded::<J, M, D>(&codec, key, payload);
            Box::pin(async move {
                let Some((to, msg)) = decoded else {
                    return Answer::Refused(Refusal::Malformed);
                };
                match Client::new(silo).deliver_call_local(&to, msg).await {
                    Ok(awaiting) => replied(&codec, awaiting.reply().await, size),
                    Err(undelivered) => failed(undelivered.error()),
                }
            })
        });
        Self(self.0.with::<J, M>(Action::Call, proxy))
    }

    /// Also let peers send message `M` one way to grains of `J`, with keys
    /// and payloads in `codec`.
    #[must_use]
    pub fn send<J, M, D>(self, codec: D) -> Self
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Remote>,
        M: Crosses<J>,
        D: Decode<J::Key> + Decode<M> + 'static,
    {
        let proxy: Proxy<S> = Box::new(move |silo, key, payload, _| {
            let decoded = decoded::<J, M, D>(&codec, key, payload);
            Box::pin(async move {
                match decoded {
                    Some((to, msg)) => taken(Client::new(silo).deliver_post_local(&to, msg).await),
                    None => Answer::Refused(Refusal::Malformed),
                }
            })
        });
        Self(self.0.with::<J, M>(Action::Send, proxy))
    }
}

/// Settings of a [`LocalBorder`].
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct LocalBorderConfig {
    /// Who may send: the identities that the peers' certificates give, as
    /// [`CertificateAuthenticator`](crate::CertificateAuthenticator) reads
    /// them. Each may do all that is exported.
    #[builder(with = |peers: impl IntoIterator<Item: Into<Vec<u8>>>| {
        peers.into_iter().map(|peer| Identity(peer.into())).collect()
    })]
    pub peers: HashSet<Identity>,
    /// Frames of all peers together that were taken and are not answered yet.
    /// Beyond it, they are refused as busy. Each ends by the silo's
    /// [`response_timeout`](teatro_silo::SiloConfig::response_timeout), so its
    /// place comes back.
    #[builder(default = Capacity::from_const(256))]
    pub open_frames: Capacity,
    /// How large an encoded reply may be, and the size of the first buffer
    /// tried for it. A longer reply is answered as no reply.
    #[builder(default = FrameSize { first: 256, limit: DEFAULT_FRAME_LIMIT })]
    pub reply_size: FrameSize,
}

/// The border of a silo that keeps its grains on one thread: [`LocalBorder`]
/// serves it. `K` is the channels of the silo's binding. Only the border
/// bindings of the silo itself reach it.
#[teatro::interface(
    name = "teatro.router.local",
    version = 1,
    key = (),
    placement = teatro::SiloOnly,
)]
pub trait LocalBorderApi<K: Channels> {
    #[accepts]
    #[local]
    #[query]
    fn arrived(_: Arrived<K>);
}

/// A frame from a peer outside the domain. What became of it comes back on
/// `answer`, once.
pub struct Arrived<K: Channels> {
    /// The peer's own certificate in DER, which the transport verified, with
    /// the proof that the peer holds its key.
    pub certificate: Vec<u8>,
    /// The frame, which no third party can have replayed.
    pub frame: OutsideFrame,
    /// Where its answer goes.
    pub answer: K::Sender<Answer>,
}

impl<K: Channels> fmt::Debug for Arrived<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Arrived")
            .field("frame", &self.frame)
            .finish_non_exhaustive()
    }
}

impl<K: Channels> Message for Arrived<K> {
    const NAME: &'static str = "teatro.router.local.arrived";
    type Reply = ();
}

/// The border of a silo that keeps its grains on one thread, such as an edge
/// that its cloud calls. [`pin_border`] pins it.
///
/// It is much less than [`Sessions`](crate::pin_sessions): a peer whose
/// certificate gives one of the configured identities may do all that is
/// exported, and any other peer nothing. There are no plugs, no key rules and
/// no bound per peer.
///
/// **Let only a domain in that this silo trusts**, as an edge trusts its cloud:
///
/// - What a peer sends is decoded in a turn of this grain, and a panic there
///   ends the border: see [`LocalExports`].
/// - One peer can take every place of
///   [`open_frames`](LocalBorderConfig::open_frames).
/// - The dates of a certificate are checked by TLS alone, as a connection
///   opens. One that expires is still good on a connection that stays open.
///
/// Like the sessions, it takes only calls and one-way messages, calls or sends
/// each as a client of the silo, and never follows the peer a frame names.
///
/// **The border never sends a frame on.** It reaches grains that live here,
/// and answers at once that a message is undelivered when a route or the
/// directory has its grain elsewhere. The peer's silo reports a one-way message
/// as lost then. So no message goes round between two domains whose routes
/// point at each other. In a domain of several silos, though, a message already
/// queued at a virtual grain follows that grain if this silo is fenced and
/// another takes the grain over.
///
/// # Draining
///
/// From the moment a [drain](teatro_silo::Running::drain) of the silo begins,
/// it refuses every new frame as [`Refusal::Draining`], and never goes back,
/// even when the drain's future is dropped. The drain waits for the frames
/// taken before, as for what any pinned grain runs. A virtual grain that
/// retires meanwhile takes no more messages, so a message on its way to one
/// fails at its timeout.
#[derive(teatro::LocalDispatch)]
pub struct LocalBorder<S: Silo> {
    config: LocalBorderConfig,
    exports: LocalExports<S>,
    /// A frame holds room for one value here while it is open.
    places: <ChannelsOf<S> as Channels>::Sender<Infallible>,
    /// Full once the silo drains.
    draining: <ChannelsOf<S> as Channels>::Sender<()>,
    /// Kept, as a channel without its receiver has no room.
    _kept: (
        <ChannelsOf<S> as Channels>::Receiver<Infallible>,
        <ChannelsOf<S> as Channels>::Receiver<()>,
    ),
}

impl<S: Silo> fmt::Debug for LocalBorder<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalBorder")
            .field("config", &self.config)
            .field("exports", &self.exports)
            .field("draining", &self.drains())
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Grain for LocalBorder<S> {
    type Interface = LocalBorderApi<ChannelsOf<S>>;
    type Error = Infallible;
}

impl<S: Silo> Pinned for LocalBorder<S> {}

impl<S: Silo> LocalBorder<S> {
    fn drains(&self) -> bool {
        ChannelsOf::<S>::room(&self.draining).is_none_or(|room| room == 0)
    }

    /// Proxy `frame` for the peer with `certificate`, or refuse it.
    async fn answer(&self, silo: &'static S, certificate: &[u8], frame: OutsideFrame) -> Answer {
        if !named(certificate).is_ok_and(|peer| self.config.peers.contains(&peer)) {
            return Answer::Refused(Refusal::Unauthenticated);
        }
        if self.drains() {
            return Answer::Refused(Refusal::Draining);
        }
        let header = frame.header;
        let Some(action) = Action::asked(header.kind, frame.continuation.is_some()) else {
            return Answer::Refused(Refusal::NotAccepted);
        };
        let used = (header.interface, header.message, action);
        let Some(proxy) = self.exports.0.get(used) else {
            return Answer::Refused(Refusal::Denied);
        };
        let Some(_place) = ChannelsOf::<S>::try_reserve(&self.places) else {
            return Answer::Refused(Refusal::Busy);
        };
        let proxied = proxy(silo, &frame.key, &frame.payload, self.config.reply_size);
        drop(frame);
        proxied.await
    }
}

impl<S: Silo> LocalQuery<Arrived<ChannelsOf<S>>, Cx<S, LocalBorderApi<ChannelsOf<S>>>>
    for LocalBorder<S>
{
    async fn query(
        &self,
        Arrived {
            certificate,
            frame,
            answer,
        }: Arrived<ChannelsOf<S>>,
        cx: &mut Cx<S, LocalBorderApi<ChannelsOf<S>>>,
    ) -> Result<(), Infallible> {
        let answered = self.answer(cx.silo(), &certificate, frame).await;
        let _peer_gone = ChannelsOf::<S>::try_send(&answer, answered);
        Ok(())
    }
}

/// Pin the [`LocalBorder`] of a silo, which lets the peers that `config` lists
/// do what `exports` lists, and have it hear of the silo's drains.
///
/// Serve it with a border binding, such as `tonic::serve_local`.
pub fn pin_border<S>(
    boot: &mut Boot<S>,
    hosted: HostConfig,
    config: LocalBorderConfig,
    exports: LocalExports<S>,
) -> Host<LocalBorderApi<ChannelsOf<S>>, S>
where
    S: Silo<Binding: SpawnLocal>,
{
    let (places, held) = ChannelsOf::<S>::channel(config.open_frames);
    let (draining, heard) = ChannelsOf::<S>::channel(Capacity::ONE);
    let drains = draining.clone();
    boot.on_drain(move |_| {
        let _full_already = ChannelsOf::<S>::try_send(&drains, ());
        ready(())
    });
    let border = LocalBorder {
        config,
        exports,
        places,
        draining,
        _kept: (held, heard),
    };
    local::pin_all(boot, hosted, border)
}
