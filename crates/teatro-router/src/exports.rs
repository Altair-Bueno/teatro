use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::pin::Pin;

use hashbrown::HashMap;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Receives;
use teatro::Remote;
use teatro::Undelivered;
use teatro::runtime::Crosses;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::LinkApi;
use teatro_silo::ActivatorApi;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::BufferOf;
use teatro_silo::CallsApi;
use teatro_silo::Client;
use teatro_silo::Envelope;
use teatro_silo::FrameSize;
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
use teatro_silo::Silo;
use teatro_silo::encode_growing;

use crate::authorize::Action;

/// The channels of silo `S`'s binding.
pub type ChannelsOf<S> = <<S as Silo>::Binding as Binding>::Channels;

/// Silo `S` can call message `M` of grains of `J` from any thread, as a
/// [`Client`] does. Every silo on a work-stealing binding that routes `J`
/// has it; it gathers the bounds of [`Client::request`] in one place.
pub trait Reach<J: GrainInterface, M: Message>: Silo + Sync {
    /// Call `to` with `msg` and await its reply. A call the silo hands back
    /// was refused, as one refused by the silo holding the grain.
    fn ask(
        &'static self,
        to: GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send;

    /// Send `msg` one way to `to`.
    fn tell(
        &'static self,
        to: GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send;
}

impl<S, J, M> Reach<J, M> for S
where
    J: Receives<M>,
    M: Message<Reply: Send> + Send,
    ReplyReceiver<S>: Send,
    S: Route<J> + Sync,
    J: GrainInterface<Key: Hash + Send, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
    ChannelsOf<S>: SendChannels,
    Envelope<J, S, Mail<J, S>>: Send,
    Envelope<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
    Mailbox<J, S, Mail<J, S>>: Send,
    Mailbox<ActivatorApi<J, S, Mail<J, S>>, S>: Send,
    Resolution<J, S, Mail<J, S>>: Send,
    Resolver<J, S, Mail<J, S>>: Send,
    <S::Binding as Binding>::Sleep: Send,
    ReplySender<S>: Send,
    Mailbox<CallsApi<S>, S>: Send,
    Envelope<CallsApi<S>, S>: Send,
    Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
{
    fn ask(
        &'static self,
        to: GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send {
        let called = Client::new(self).request(&to, msg);
        async move {
            let awaiting = called.await.map_err(|_undelivered| CallError::Refused)?;
            awaiting.reply().await
        }
    }

    fn tell(
        &'static self,
        to: GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send {
        Client::new(self).post(&to, msg)
    }
}

/// What became of a message a peer outside the domain sent through the
/// router.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Answer {
    /// The call was answered with this encoded reply.
    Replied(Vec<u8>),
    /// The one-way message was taken by the silo.
    Taken,
    /// The call produced no reply and may have run: the grain's turn
    /// failed, the response timeout passed, or nobody knows whether the
    /// call reached the grain.
    NoReply,
    /// The call was refused and never ran: no grain could be reached for
    /// it, or the grain had no room, on whichever silo it lives. Or the
    /// silo handed the one-way message back, which may still arrive only
    /// if the link to another silo never confirmed taking it.
    Undelivered,
    /// The router refused the message: it never reached a grain.
    Refused(Refusal),
}

/// Why the router refused a message from outside the domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Refusal {
    /// The session's credentials were refused, no authentication plug
    /// answered, or the border binding does not keep third parties from
    /// [replaying](crate::Credentials::replay_protected) the peer's frames.
    Unauthenticated,
    /// The session's subject may not do this, the message is not exported,
    /// or no authorisation plug answered.
    Denied,
    /// The session closed, as when its credentials expired without a
    /// refresh.
    Closed,
    /// A capacity of the router was reached.
    Busy,
    /// The border silo drains and takes nothing new. The message never ran:
    /// another border of the domain may take it.
    Draining,
    /// The router takes no such frame from outside: a reply, an outcome, a
    /// notice that a grain moved, or a message whose outcome goes to a
    /// continuation.
    NotAccepted,
    /// The key or the message did not decode.
    Malformed,
}

/// The future of one proxied message.
type Proxied = Pin<Box<dyn Future<Output = Answer> + Send>>;

/// Proxies one exported message: decodes the key and the payload, calls or
/// sends it from the silo as a client, and encodes the reply within the
/// size given.
type Proxy<S> = Box<dyn Fn(&'static S, &[u8], &[u8], FrameSize) -> Proxied + Send + Sync>;

/// Whether the interface called `name` is one of teatro's own.
const fn is_teatros(name: &str) -> bool {
    starts_with(name.as_bytes(), b"_teatro.") || starts_with(name.as_bytes(), b"teatro.router.")
}

/// [`slice::starts_with`], which is not `const`.
const fn starts_with(name: &[u8], prefix: &[u8]) -> bool {
    match name.split_at_checked(prefix.len()) {
        Some((head, _)) => {
            let mut at = 0;
            while at < prefix.len() {
                if head[at] != prefix[at] {
                    return false;
                }
                at += 1;
            }
            true
        }
        None => false,
    }
}

/// How a peer outside the domain names an exported message: its interface,
/// the version it was built against, and the message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Exported {
    /// The interface.
    pub interface: Fingerprint,
    /// Its version on this silo.
    pub version: u16,
    /// The message.
    pub message: Fingerprint,
}

/// The messages a border lets peers outside the domain call or send, each
/// with the codec its keys, payloads and replies travel in. Nothing else
/// crosses, whatever a decision permits.
///
/// Only messages that may cross silos can be exported: `#[local]` messages
/// and capabilities never can.
///
/// That leaves out `TimerApi`: a peer has a timer started inside the domain
/// by calling a message of the grain whose turn starts it. Do not export
/// `ArmEncoded` of `RemindersApi` instead: it names the message it delivers by
/// fingerprint, so it lets a peer send the grain messages that are not
/// exported.
///
/// A codec runs in the task that proxies one message, never in the turn of a
/// session shard. So one that panics on what a peer sent costs that message
/// alone: its peer gets no reply, and its session goes on.
///
/// # teatro's own interfaces
///
/// An interface whose name starts with `_teatro.` or `teatro.router.` is
/// teatro's own, and exporting a message of it does not build. A grain
/// decodes such a message as its own: a peer allowed to send a reminder
/// grain [`ArmEncoded`](teatro_silo::ArmEncoded), say, could have a grain
/// sent any message that grain decodes. The check comes with code
/// generation, so `cargo check` passes and a build fails. There is no way
/// round it: a message of teatro's that is ever meant for peers gets an
/// export of its own.
///
/// An application's interface is exported:
///
/// ```
/// use teatro::runtime::Postcard;
/// use teatro_router::Exports;
/// use teatro_silo::{Host, Silo, SiloConfig, Standalone};
/// use teatro_tokio::Tokio;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::Anywhere, derive(serde::Serialize, serde::Deserialize))]
/// trait LampApi {
///     fn switch(on: bool);
/// }
///
/// struct Node {
///     binding: Tokio,
///     config: SiloConfig,
///     lamps: Host<LampApi, Self>,
/// }
///
/// impl Silo for Node {
///     type Binding = Tokio;
///     type Cluster = Standalone;
///
///     fn binding(&self) -> &Tokio {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
/// }
///
/// teatro_silo::routes!(Node { LampApi => lamps });
///
/// fn main() {
///     let _ = Exports::<Node>::new().send::<LampApi, Switch, _>(Postcard);
/// }
/// ```
///
/// The same one under a name of teatro's is not:
///
/// ```compile_fail,E0080
/// use teatro::runtime::Postcard;
/// use teatro_router::Exports;
/// use teatro_silo::{Host, Silo, SiloConfig, Standalone};
/// use teatro_tokio::Tokio;
///
/// #[teatro::interface(name = "_teatro.lamp", version = 1, key = u8, placement = teatro::Anywhere, derive(serde::Serialize, serde::Deserialize))]
/// trait LampApi {
///     fn switch(on: bool);
/// }
///
/// struct Node {
///     binding: Tokio,
///     config: SiloConfig,
///     lamps: Host<LampApi, Self>,
/// }
///
/// impl Silo for Node {
///     type Binding = Tokio;
///     type Cluster = Standalone;
///
///     fn binding(&self) -> &Tokio {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
/// }
///
/// teatro_silo::routes!(Node { LampApi => lamps });
///
/// fn main() {
///     let _ = Exports::<Node>::new().send::<LampApi, Switch, _>(Postcard);
/// }
/// ```
///
/// Nor under one of the router's:
///
/// ```compile_fail,E0080
/// use teatro::runtime::Postcard;
/// use teatro_router::Exports;
/// use teatro_silo::{Host, Silo, SiloConfig, Standalone};
/// use teatro_tokio::Tokio;
///
/// #[teatro::interface(name = "teatro.router.lamp", version = 1, key = u8, placement = teatro::Anywhere, derive(serde::Serialize, serde::Deserialize))]
/// trait LampApi {
///     fn switch(on: bool);
/// }
///
/// struct Node {
///     binding: Tokio,
///     config: SiloConfig,
///     lamps: Host<LampApi, Self>,
/// }
///
/// impl Silo for Node {
///     type Binding = Tokio;
///     type Cluster = Standalone;
///
///     fn binding(&self) -> &Tokio {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
/// }
///
/// teatro_silo::routes!(Node { LampApi => lamps });
///
/// fn main() {
///     let _ = Exports::<Node>::new().send::<LampApi, Switch, _>(Postcard);
/// }
/// ```
pub struct Exports<S: Silo> {
    proxies: HashMap<(Fingerprint, Fingerprint, Action), Proxy<S>>,
    names: HashMap<(&'static str, &'static str), Exported>,
}

impl<S: Silo> fmt::Debug for Exports<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Exports")
            .field("names", &self.names)
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Default for Exports<S> {
    fn default() -> Self {
        Self::new()
    }
}

impl<S: Silo> Exports<S> {
    /// Export nothing.
    #[must_use]
    pub fn new() -> Self {
        Self {
            proxies: HashMap::new(),
            names: HashMap::new(),
        }
    }

    /// Also let peers call message `M` of grains of `J`, with keys,
    /// payloads and replies in `codec`.
    #[must_use]
    pub fn call<J, M, D>(self, codec: D) -> Self
    where
        S: Reach<J, M>,
        J: Receives<M> + GrainInterface<Key: Send, Placement: Remote>,
        M: Crosses<J> + Send,
        D: Decode<J::Key> + Decode<M> + Encode<M::Reply> + Clone + Send + Sync + 'static,
        M::Reply: Send,
    {
        let proxy: Proxy<S> = Box::new(move |silo, key, payload, size: FrameSize| {
            let codec = codec.clone();
            let decoded = Decode::<J::Key>::decode(&codec, key)
                .ok()
                .zip(Decode::<M>::decode(&codec, payload).ok());
            Box::pin(async move {
                let Some((key, msg)) = decoded else {
                    return Answer::Refused(Refusal::Malformed);
                };
                let reply = match silo.ask(GrainId::new(key), msg).await {
                    Ok(reply) => reply,
                    Err(CallError::Refused) => return Answer::Undelivered,
                    Err(CallError::NoReply) => return Answer::NoReply,
                };
                encode_growing(size.first, size.limit, |buffer| {
                    codec.encode(&reply, buffer)
                })
                .map_or(Answer::NoReply, Answer::Replied)
            })
        });
        self.add::<J, M>(Action::Call, proxy)
    }

    /// Also let peers send message `M` one way to grains of `J`, with keys
    /// and payloads in `codec`.
    #[must_use]
    pub fn send<J, M, D>(self, codec: D) -> Self
    where
        S: Reach<J, M>,
        J: Receives<M> + GrainInterface<Key: Send, Placement: Remote>,
        M: Crosses<J> + Send,
        D: Decode<J::Key> + Decode<M> + Send + Sync + 'static,
    {
        let proxy: Proxy<S> = Box::new(move |silo, key, payload, _| {
            let decoded = Decode::<J::Key>::decode(&codec, key)
                .ok()
                .zip(Decode::<M>::decode(&codec, payload).ok());
            Box::pin(async move {
                let Some((key, msg)) = decoded else {
                    return Answer::Refused(Refusal::Malformed);
                };
                match silo.tell(GrainId::new(key), msg).await {
                    Ok(()) => Answer::Taken,
                    Err(_undelivered) => Answer::Undelivered,
                }
            })
        });
        self.add::<J, M>(Action::Send, proxy)
    }

    fn add<J: GrainInterface, M: Message>(mut self, action: Action, proxy: Proxy<S>) -> Self {
        const {
            assert!(
                !is_teatros(J::NAME),
                "a border cannot export teatro's own interfaces (`_teatro.`, `teatro.router.`): \
                 their grains trust what they decode as teatro's, not as a peer's"
            );
        }
        let exported = Exported {
            interface: Fingerprint::interface::<J>(),
            version: J::VERSION,
            message: Fingerprint::message::<M>(),
        };
        self.proxies
            .insert((exported.interface, exported.message, action), proxy);
        self.names.insert((J::NAME, M::NAME), exported);
        self
    }

    /// The exported message called `message` on the wire, such as
    /// `"hvac.device.switch"`, of the interface called `interface`, such as
    /// `"hvac.device"`.
    #[must_use]
    pub fn named(&self, interface: &str, message: &str) -> Option<Exported> {
        self.names.get(&(interface, message)).copied()
    }

    /// Whether message `message` of `interface` is exported for `action`.
    #[must_use]
    pub fn exports(&self, interface: Fingerprint, message: Fingerprint, action: Action) -> bool {
        self.proxies.contains_key(&(interface, message, action))
    }

    /// Proxy the message `message` of `interface` for `action`, with key
    /// and payload as the peer encoded them; `None` when it is not
    /// exported.
    pub(crate) fn proxy(
        &self,
        silo: &'static S,
        (interface, message, action): (Fingerprint, Fingerprint, Action),
        key: &[u8],
        payload: &[u8],
        size: FrameSize,
    ) -> Option<Proxied> {
        let proxy = self.proxies.get(&(interface, message, action))?;
        Some(proxy(silo, key, payload, size))
    }
}
