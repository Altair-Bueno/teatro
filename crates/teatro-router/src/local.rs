//! A border on one thread.
//!
//! A silo that keeps its grains on one thread, such as an edge, has no
//! sessions: the part [`Border`](crate::part::Border) pins a [`LocalBorder`],
//! which asks the same two plugs as [any border](crate::border) about every
//! frame.
//!
//! ```
//! use std::time::Duration;
//! # use std::convert::Infallible;
//! use teatro::time::Clock;
//! use teatro_postcard::Postcard;
//! use teatro_router::authenticate::AuthenticateApi;
//! use teatro_router::authorize::{AuthorizeApi, GrantsFromSubject};
//! use teatro_router::local::{LocalBorderApi, LocalBorderConfig, LocalExports};
//! use teatro_router::part::Border;
//! use teatro_router_jsonwebtoken::TokenAuthenticator;
//! use teatro_silo::part::{Pinned, SiloOf};
//! use teatro_silo::{Binding, Silo};
//! use teatro_tokio::{TokioChannels, TokioLocal};
//!
//! #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::placement::Anywhere, derive(serde::Serialize, serde::Deserialize))]
//! trait LampApi {
//!     fn switch(on: bool);
//! }
//! # #[derive(teatro::Dispatch)]
//! # struct Lamp;
//! # impl teatro::grain::Grain for Lamp {
//! #     type Interface = LampApi;
//! #     type Error = Infallible;
//! # }
//! # impl teatro::grain::Pinned for Lamp {}
//! # impl<C> teatro::grain::Handle<Switch, C> for Lamp {
//! #     async fn handle(&mut self, _: Switch, _: &mut C) -> Result<(), Infallible> {
//! #         Ok(())
//! #     }
//! # }
//! /// Names the border.
//! struct Cloud;
//!
//! teatro_silo::silo! {
//!     struct Edge on TokioLocal {
//!         lamps: pinned LampApi => Lamp,
//!         authenticate: pinned AuthenticateApi<Cloud> => TokenAuthenticator<Cloud>,
//!         authorize: pinned AuthorizeApi<Cloud> => GrantsFromSubject<Cloud>,
//!         border: hosted LocalBorderApi<TokioChannels, Cloud> by Border<SiloOf<Edge>, Cloud>,
//!     }
//! }
//!
//! // Tokens expire, so the authenticator reads the time since the Unix epoch.
//! impl Clock for SiloOf<Edge> {
//!     type Instant = Duration;
//!     fn now(&self) -> Duration {
//!         self.binding().since_epoch().unwrap_or_default()
//!     }
//! }
//!
//! fn edge(tokens: TokenAuthenticator<Cloud>) -> Edge {
//!     let exports = LocalExports::new().send::<LampApi, Switch, _>(Postcard);
//!     Edge {
//!         lamps: Pinned::new(Lamp),
//!         authenticate: Pinned::new(tokens),
//!         authorize: Pinned::new(GrantsFromSubject::new()),
//!         border: Border::new(exports).with(LocalBorderConfig::builder().build()),
//!     }
//! }
//! # fn main() {}
//! ```
//!
//! Start it and serve it with a front, such as `serve_local` of
//! `teatro-router-tonic`, which takes the silo that
//! [`Running::handle`](teatro_silo::Running::handle) gives.
//!
//! # Whom to let in
//!
//! There is no bound per peer. **Let only a domain in that this silo trusts**,
//! as an edge trusts its cloud:
//!
//! - What a peer sends is decoded in a turn of the border's grain, and a panic
//!   there ends the process. Export only messages whose decoding does not
//!   panic, whatever the bytes, and bound how deep a type that holds itself may
//!   nest.
//! - One peer can take every place of [`LocalBorderConfig::open_frames`], also
//!   one that the plugs go on to refuse.
//!
//! The plugs have to be on this silo: the border asks none on another one, and
//! would refuse every frame.
//!
//! # What happens to a frame
//!
//! In this order, the border
//!
//! 1. refuses it as [draining](crate::front::Refusal::Draining) once the silo
//!    drains;
//! 2. refuses credentials that are not [replay
//!    protected](crate::authenticate::Credentials::replay_protected) as
//!    unauthenticated;
//! 3. refuses a kind of frame that is never taken from outside;
//! 4. takes one of the [`LocalBorderConfig::open_frames`], or refuses it as
//!    busy;
//! 5. asks the authentication plug;
//! 6. refuses what is not exported as denied, so that a peer that is not let in
//!    learns nothing about the exports;
//! 7. asks the authorisation plug, with the key and the wire names;
//! 8. refuses it as draining if the silo began to drain meanwhile;
//! 9. proxies the message.
//!
//! A refusal by the authentication plug, its failure, no answer within
//! [`LocalBorderConfig::plug_timeout`], or a
//! [`renew_after`](crate::authenticate::Subject::renew_after) of zero refuse
//! the frame as unauthenticated. From the authorisation plug only a
//! [`Permit`](crate::authorize::Decision::Permit) whose rule admits the key lets
//! it through. A [`Challenge`](crate::authorize::Decision::Challenge) refuses it
//! as challenged, and everything else as denied, also
//! [`AskEach`](crate::authorize::Decision::AskEach), as the question has a key
//! already. The [`Context::epoch`](crate::authorize::Context::epoch) is zero,
//! and no person is asked.
//!
//! So what a plug takes back holds from the next frame on. A frame whose plugs
//! were asked before may still be let in. The dates of a certificate that the
//! `CertificateAuthenticator` of `teatro-router-certificate` reads are checked
//! for every frame, also on a connection that stays open.
//!
//! Like the [sessions](crate::border#sessions), it takes only calls and one-way
//! messages, sends each as a client of the silo, and never follows the peer a
//! frame names.
//!
//! # It never sends a frame on
//!
//! It reaches grains that live here, and answers at once that a message is
//! undelivered when a route or the directory has its grain elsewhere. The
//! peer's silo then reports a one-way message as lost. So no message goes round
//! between two domains whose routes point at each other. In a domain of several
//! silos, though, a message already queued at a virtual grain follows that
//! grain if this silo is fenced and another takes it over.
//!
//! # Edges
//!
//! An untrusted edge is a domain of its own, however small, and no member of
//! its cloud's cluster. Each side reaches the other as a peer outside does, at
//! addresses its own operator configured:
//!
//! - The edge calls the cloud through the cloud's [border](crate::border). Its
//!   silo names that border for the cloud's grains, with
//!   [routes](crate::beyond). It publishes on a topic of the cloud where
//!   [`Exports::publish`](crate::border::Exports::publish) lets it.
//! - The cloud calls the edge through a border of the edge, such as this one.
//!   The cloud's silos name it for the keys of the edge's devices.
//!
//! Neither writes into the other's directory, so an edge can claim, fence or
//! forge nothing in the cloud. In return, the cloud has to be able to dial the
//! edge at an address it knows, and is not told whether an edge is there.
//!
//! # Draining
//!
//! From the moment a [drain](teatro_silo::Running::drain) of the silo begins,
//! the border refuses every new frame as draining, and never goes back, even
//! when the drain's future is dropped. A frame taken before whose plugs then
//! permit it is refused the same way: its message has not run, so the peer's
//! silo may send it elsewhere. That holds for a pinned grain too, which would
//! still have served it, and where there is nowhere else to send it. The drain
//! waits for the frames taken before, their plugs included. A virtual grain
//! that retires meanwhile takes no more messages, so a message already proxied
//! and still on its way to one fails.

use alloc::boxed::Box;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;
use core::pin::Pin;
use core::time::Duration;

use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Pinned;
use teatro::Query;
use teatro::Receives;
use teatro::Remote;
use teatro::runtime::Crosses;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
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
use crate::authorize::AuthorizeApi;
use crate::authorize::Context;
use crate::authorize::Decide;
use crate::authorize::Resource;
pub use crate::config::LocalBorderConfig;
use crate::exports::Answer;
use crate::exports::ChannelsOf;
use crate::exports::Refusal;
use crate::exports::Table;
use crate::exports::decoded;
use crate::exports::failed;
use crate::exports::replied;
use crate::exports::taken;
use crate::identity::Authenticate;
use crate::identity::AuthenticateApi;
use crate::identity::Credentials;
use crate::session::OutsideFrame;
use crate::session::within;

/// The future of one proxied message, on the silo's own thread. It borrows the
/// client.
type Proxied<'a> = Pin<Box<dyn Future<Output = Answer> + 'a>>;

/// Proxies one exported message, as in [`Exports`](crate::border::Exports).
type Proxy<S> = Box<dyn for<'a> Fn(&'a Client<S>, &[u8], &[u8], FrameSize) -> Proxied<'a>>;

/// [`Exports`](crate::border::Exports) of a silo that keeps its grains on one
/// thread, for its [`LocalBorder`]. The same messages can be exported, but for
/// topics.
///
/// **A codec that panics on what a peer sent ends the process**: see
/// [whom to let in](crate::local#whom-to-let-in).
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
        let proxy: Proxy<S> = Box::new(move |client, key, payload, size| {
            let codec = codec.clone();
            let decoded = decoded::<J, M, D>(&codec, key, payload);
            Box::pin(async move {
                let Some((to, msg)) = decoded else {
                    return Answer::Refused(Refusal::Malformed);
                };
                match client.deliver_call_local(&to, msg).await {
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
        let proxy: Proxy<S> = Box::new(move |client, key, payload, _| {
            let decoded = decoded::<J, M, D>(&codec, key, payload);
            Box::pin(async move {
                match decoded {
                    Some((to, msg)) => taken(client.deliver_post_local(&to, msg).await),
                    None => Answer::Refused(Refusal::Malformed),
                }
            })
        });
        Self(self.0.with::<J, M>(Action::Send, proxy))
    }
}

/// The border of a silo that keeps its grains on one thread: [`LocalBorder`]
/// serves it. `K` is the channels of the silo's binding, and `B` names the
/// border. Only the border bindings of the silo itself reach it.
#[teatro::interface(
    name = "teatro.router.local",
    version = 1,
    key = (),
    placement = teatro::SiloOnly,
)]
pub trait LocalBorderApi<K: Channels, B: 'static> {
    #[accepts]
    #[silo_only]
    #[query]
    fn arrived(_: Arrived<K>);
}

/// A frame from a peer outside the domain. What became of it comes back on
/// `answer`, once.
pub struct Arrived<K: Channels> {
    /// What the peer presented as the border binding read it, and who vouches
    /// for it, for the authentication plug.
    pub credentials: Credentials,
    /// The frame.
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

/// The border of a silo that keeps its grains on one thread, for the border
/// named `B`. The part [`Border`](crate::part::Border) pins it, or
/// [`pin_border`] on a silo written by hand.
///
/// It keeps nothing between two frames: it asks the
/// [`AuthenticateApi<B>`](AuthenticateApi) and the
/// [`AuthorizeApi<B>`](AuthorizeApi) about every frame, and never sends one on.
/// **Let only a domain in that this silo trusts.** See
/// [what happens to a frame](crate::local#what-happens-to-a-frame).
#[derive(teatro::Dispatch)]
pub struct LocalBorder<S: Silo, B: 'static> {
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
    border: PhantomData<fn() -> B>,
}

impl<S: Silo, B: 'static> fmt::Debug for LocalBorder<S, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalBorder")
            .field("config", &self.config)
            .field("exports", &self.exports)
            .field("draining", &self.drains())
            .finish_non_exhaustive()
    }
}

impl<S: Silo, B: 'static> Grain for LocalBorder<S, B> {
    type Interface = LocalBorderApi<ChannelsOf<S>, B>;
    type Error = Infallible;
}

impl<S: Silo, B: 'static> Pinned for LocalBorder<S, B> {}

impl<S: Silo, B: 'static> LocalBorder<S, B> {
    fn drains(&self) -> bool {
        ChannelsOf::<S>::room(&self.draining).is_none_or(|room| room == 0)
    }

    /// Proxy `frame` for the peer with `credentials`, or say why not.
    async fn answer(
        &self,
        silo: &S,
        client: &Client<S>,
        credentials: Credentials,
        frame: OutsideFrame,
    ) -> Result<Answer, Refusal>
    where
        S: Route<AuthenticateApi<B>> + Route<AuthorizeApi<B>>,
    {
        if self.drains() {
            return Err(Refusal::Draining);
        }
        if !credentials.replay_protected {
            return Err(Refusal::Unauthenticated);
        }
        let header = frame.header;
        let action =
            Action::asked(header.kind, frame.continuation.is_some()).ok_or(Refusal::NotAccepted)?;
        let _place = ChannelsOf::<S>::try_reserve(&self.places).ok_or(Refusal::Busy)?;
        let context = Context {
            scheme: credentials.scheme,
            vouched: credentials.vouched.clone(),
            epoch: 0,
            interactive: false,
        };
        let authenticate = Authenticate { credentials };
        let subject = self
            .ask::<AuthenticateApi<B>, _>(silo, client, authenticate)
            .await
            .and_then(Result::ok)
            .filter(|subject| subject.renew_after != Some(Duration::ZERO))
            .ok_or(Refusal::Unauthenticated)?;
        let used = (header.interface, header.message, action);
        let (Some(proxy), Some((interface_name, message_name))) =
            (self.exports.0.get(used), self.exports.0.names_of(used))
        else {
            return Err(Refusal::Denied);
        };
        let attributes = subject.attributes.clone();
        let question = Decide {
            subject,
            resource: Resource {
                interface: header.interface,
                version: header.version,
                message: header.message,
                interface_name,
                message_name,
                key: Some(frame.key.clone()),
            },
            action,
            context,
        };
        self.ask::<AuthorizeApi<B>, _>(silo, client, question)
            .await
            .ok_or(Refusal::Denied)?
            .admit(&frame.key, &attributes)?;
        // A drain may have begun while the plugs were asked, and a virtual
        // grain whose activator retired starts nothing any more.
        if self.drains() {
            return Err(Refusal::Draining);
        }
        let proxied = proxy(client, &frame.key, &frame.payload, self.config.reply_size);
        drop(frame);
        Ok(proxied.await)
    }

    /// What the plug `J` of this silo answers to `question`: `None` when it
    /// gives no answer within
    /// [`plug_timeout`](LocalBorderConfig::plug_timeout).
    async fn ask<J, M>(&self, silo: &S, client: &Client<S>, question: M) -> Option<M::Reply>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key = (), Placement: Awaits<S, J, M>>,
        M: Message<Reply: Send>,
    {
        within(
            silo,
            self.config.plug_timeout,
            called::<S, J, M>(client, question),
        )
        .await
        .flatten()
    }
}

/// What the grain `J` of the silo of `client`, which keeps its grains on one
/// thread, answers to `question`, or `None` when it gives no answer.
async fn called<S, J, M>(client: &Client<S>, question: M) -> Option<M::Reply>
where
    S: Silo + Route<J>,
    J: Receives<M> + GrainInterface<Key = (), Placement: Awaits<S, J, M>>,
    M: Message<Reply: Send>,
{
    let to = GrainId::<J>::new(());
    let taken = client.deliver_call_local(&to, question).await;
    taken.ok()?.reply().await.ok()
}

impl<S, B: 'static> Query<Arrived<ChannelsOf<S>>, Cx<S, LocalBorderApi<ChannelsOf<S>, B>>>
    for LocalBorder<S, B>
where
    S: Silo + Route<AuthenticateApi<B>> + Route<AuthorizeApi<B>>,
{
    async fn query(
        &self,
        Arrived {
            credentials,
            frame,
            answer,
        }: Arrived<ChannelsOf<S>>,
        cx: &mut Cx<S, LocalBorderApi<ChannelsOf<S>, B>>,
    ) -> Result<(), Infallible> {
        let client = Client::new(&cx.silo_handle());
        let answered = self.answer(cx.silo(), &client, credentials, frame).await;
        let answered = answered.unwrap_or_else(Answer::Refused);
        let _peer_gone = ChannelsOf::<S>::try_send(&answer, answered);
        Ok(())
    }
}

/// Pin the [`LocalBorder`] of the border `B` of a silo, which lets through what
/// `exports` lists and hears of the silo's drains.
///
/// The silo routes [`AuthenticateApi<B>`](AuthenticateApi) and
/// [`AuthorizeApi<B>`](AuthorizeApi) to grains of its own.
///
/// A silo written with [`silo!`](teatro_silo::silo!) pins it with the part
/// [`Border`](crate::part::Border): see [the module](crate::local) for an
/// example. This function is for a silo written by hand, as
/// [`teatro_silo::part`](teatro_silo::part#on-a-silo-written-by-hand) shows.
pub fn pin_border<B: 'static, S>(
    boot: &mut Boot<S>,
    hosted: HostConfig,
    config: LocalBorderConfig,
    exports: LocalExports<S>,
) -> Host<LocalBorderApi<ChannelsOf<S>, B>, S>
where
    S: Silo<Binding: SpawnLocal> + Route<AuthenticateApi<B>> + Route<AuthorizeApi<B>>,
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
        border: PhantomData,
    };
    local::pin_all(boot, hosted, border)
}
