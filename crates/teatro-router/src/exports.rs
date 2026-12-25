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
use teatro::system::Publish;
use teatro::system::StreamApi;
use teatro::system::Topic;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::FrameSize;
use teatro_silo::Sends;
use teatro_silo::SharedRoute;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::SiloHandle;
use teatro_silo::encode_growing;

use crate::authorize::Action;

/// The channels of silo `S`'s binding.
pub type ChannelsOf<S> = <<S as Silo>::Binding as Binding>::Channels;

/// Silo `S` can call message `M` of grains of `J` from any thread, as a
/// [`Client`] does. Every silo on a work-stealing binding that routes `J`
/// has it; it gathers the bounds of [`Client::request`] in one place.
pub trait Reach<J: GrainInterface, M: Message>: SharedSilo {
    /// Call `to` with `msg` through `silo` and await its reply. A call the silo
    /// hands back fails as its [`Undelivered::error`] says.
    fn ask(
        silo: &SiloHandle<Self>,
        to: GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<M::Reply, CallError>> + Send;

    /// Send `msg` one way to `to` through `silo`.
    fn tell(
        silo: &SiloHandle<Self>,
        to: GrainId<J>,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send;
}

impl<S, J, M> Reach<J, M> for S
where
    J: Receives<M>,
    M: Message<Reply: Send> + Send,
    S: SharedRoute<J>,
    J: GrainInterface<Key: Hash + Send, Placement: Sends<S, J, M> + Awaits<S, J, M>>,
{
    async fn ask(silo: &SiloHandle<Self>, to: GrainId<J>, msg: M) -> Result<M::Reply, CallError> {
        let called = Client::new(silo).request(&to, msg).await;
        let awaiting = called.map_err(|undelivered| undelivered.error())?;
        awaiting.reply().await
    }

    async fn tell(silo: &SiloHandle<Self>, to: GrainId<J>, msg: M) -> Result<(), Undelivered<M>> {
        Client::new(silo).post(&to, msg).await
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
    /// The message may have run: the turn of a call failed, the response
    /// timeout passed, or nobody knows whether the message, a one-way one
    /// included, reached its grain.
    NoReply,
    /// The message was refused and never ran: no grain could be reached for
    /// it, or the grain had no room, on whichever silo it lives.
    Undelivered,
    /// The router refused the message: it never reached a grain.
    Refused(Refusal),
}

/// Why the router refused a message from outside the domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Refusal {
    /// The session's credentials were refused, no authentication plug
    /// answered, or the border binding does not keep third parties from
    /// [replaying](crate::authenticate::Credentials::replay_protected) the peer's frames.
    Unauthenticated,
    /// The session's subject may not do this, the message is not exported,
    /// or no authorisation plug answered.
    Denied,
    /// The subject may do this only after a person confirms. Either this
    /// caller did not wait for that: the authorisation plug answered
    /// [`Decision::Challenge`](crate::authorize::Decision::Challenge). Or it
    /// [did](crate::front::Inbound::interactive), and the border stopped waiting, or
    /// did not begin to: the session closed, its credentials expired, it had to
    /// authenticate again or took a refresh, or the silo drains. The message
    /// did not run, and a person may still be looking at a prompt about it.
    Challenged,
    /// The session closed, as when its credentials expired without a
    /// refresh. Or it has to [authenticate again](crate::border::reauthenticate) and
    /// the frame brought no credentials.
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

/// The future of one proxied message, which borrows the handle of the silo.
type Proxied<'a> = Pin<Box<dyn Future<Output = Answer> + Send + 'a>>;

/// Proxies one exported message: decodes the key and the payload, calls or
/// sends it from the silo as a client, and encodes the reply within the
/// size given.
type Proxy<S> =
    Box<dyn for<'a> Fn(&'a SiloHandle<S>, &[u8], &[u8], FrameSize) -> Proxied<'a> + Send + Sync>;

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

impl Exported {
    const fn of<J: GrainInterface, M: Message>() -> Self {
        Self {
            interface: Fingerprint::interface::<J>(),
            version: J::VERSION,
            message: Fingerprint::message::<M>(),
        }
    }
}

/// An interface, one of its messages, and what a peer does with it.
pub(crate) type Use = (Fingerprint, Fingerprint, Action);

/// The names of an exported interface and message on the wire.
pub(crate) type Names = (&'static str, &'static str);

/// What a border exports, each with the names it goes by and the proxy `P`
/// that carries it out.
pub(crate) struct Table<P> {
    proxies: HashMap<Use, (Names, P)>,
    pub(crate) names: HashMap<(&'static str, &'static str), Exported>,
}

impl<P> Table<P> {
    pub(crate) fn new() -> Self {
        Self {
            proxies: HashMap::new(),
            names: HashMap::new(),
        }
    }

    /// Also export message `M` of the application's interface `J`.
    pub(crate) fn with<J: GrainInterface, M: Message>(mut self, action: Action, proxy: P) -> Self {
        const {
            assert!(
                !is_teatros(J::NAME),
                "a border cannot export teatro's own interfaces (`_teatro.`, `teatro.router.`): \
                 their grains trust what they decode as teatro's, not as a peer's"
            );
        }
        let exported = Exported::of::<J, M>();
        self.insert((J::NAME, M::NAME), exported, action, proxy);
        self
    }

    fn insert(
        &mut self,
        name: (&'static str, &'static str),
        exported: Exported,
        action: Action,
        proxy: P,
    ) {
        self.proxies.insert(
            (exported.interface, exported.message, action),
            (name, proxy),
        );
        self.names.insert(name, exported);
    }

    pub(crate) fn get(&self, used: Use) -> Option<&P> {
        self.proxies.get(&used).map(|(_, proxy)| proxy)
    }

    /// The names that what `used` names was exported by.
    pub(crate) fn names_of(&self, used: Use) -> Option<Names> {
        self.proxies.get(&used).map(|&(names, _)| names)
    }
}

/// The grain of `J` and the message that a peer encoded with `codec`.
pub(crate) fn decoded<J, M, D>(codec: &D, key: &[u8], payload: &[u8]) -> Option<(GrainId<J>, M)>
where
    J: GrainInterface,
    D: Decode<J::Key> + Decode<M>,
{
    let key = Decode::<J::Key>::decode(codec, key).ok()?;
    let msg = Decode::<M>::decode(codec, payload).ok()?;
    Some((GrainId::new(key), msg))
}

/// `key` of a grain of `J` in `codec`, as frames name it, in at most
/// `size.limit` bytes: what [`Routes::key`](crate::beyond::Routes::key), a
/// [`KeyRule::OneOf`](crate::authorize::KeyRule::OneOf) and an attribute that a
/// [`KeyRule::EqualsAttribute`](crate::authorize::KeyRule::EqualsAttribute) compares with a
/// key are to be given. `codec` is the one of the border's exports, or, for a
/// route, of the silo's cluster.
///
/// # Errors
///
/// When `codec` cannot represent the key, or it does not fit.
pub fn encoded_key<J, D>(codec: &D, key: &J::Key, size: FrameSize) -> Result<Vec<u8>, D::Error>
where
    J: GrainInterface,
    D: Encode<J::Key>,
{
    encode_growing(size.first, size.limit, |buffer| codec.encode(key, buffer))
}

/// The answer to a peer whose call ended with `reply`.
pub(crate) fn replied<R, D: Encode<R>>(
    codec: &D,
    reply: Result<R, CallError>,
    size: FrameSize,
) -> Answer {
    match reply {
        Ok(reply) => encode_growing(size.first, size.limit, |buffer| {
            codec.encode(&reply, buffer)
        })
        .map_or(Answer::NoReply, Answer::Replied),
        Err(error) => failed(error),
    }
}

/// The answer to a peer whose one-way message was handed to the silo.
pub(crate) fn taken<M>(sent: Result<(), Undelivered<M>>) -> Answer {
    match sent {
        Ok(()) => Answer::Taken,
        Err(undelivered) => failed(undelivered.error()),
    }
}

/// The answer to a peer whose message came to nothing, `error` telling
/// whether it may have run.
///
/// Why it was refused stays inside the domain, as a peer that is not trusted
/// is not to learn whether a grain was full: the answer is the same whatever
/// the refusal says.
pub(crate) const fn failed(error: CallError) -> Answer {
    match error {
        CallError::Refused(_) => Answer::Undelivered,
        CallError::NoReply => Answer::NoReply,
    }
}

/// The proxy that sends message `M` one way to grains of `J`.
fn telling<S, J, M, D>(codec: D) -> Proxy<S>
where
    S: Reach<J, M>,
    J: GrainInterface<Key: Send>,
    M: Message + Send,
    D: Decode<J::Key> + Decode<M> + Send + Sync + 'static,
{
    Box::new(move |silo, key, payload, _| {
        let decoded = decoded::<J, M, D>(&codec, key, payload);
        Box::pin(async move {
            match decoded {
                Some((to, msg)) => taken(S::tell(silo, to, msg).await),
                None => Answer::Refused(Refusal::Malformed),
            }
        })
    })
}

/// The messages a border lets peers outside the domain call or send, and the
/// topics it lets them publish on, each with the codec its keys, payloads and
/// replies travel in. Nothing else crosses, whatever a decision permits.
///
/// teatro's own interfaces and `#[silo_only]` messages cannot be exported, and
/// a codec has to bear hostile input. See
/// [exporting messages](crate::border#exporting-messages) for both, with an
/// example.
pub struct Exports<S: Silo>(Table<Proxy<S>>);

impl<S: Silo> fmt::Debug for Exports<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Exports")
            .field("names", &self.0.names)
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
        Self(Table::new())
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
            let decoded = decoded::<J, M, D>(&codec, key, payload);
            Box::pin(async move {
                let Some((to, msg)) = decoded else {
                    return Answer::Refused(Refusal::Malformed);
                };
                replied(&codec, S::ask(silo, to, msg).await, size)
            })
        });
        Self(self.0.with::<J, M>(Action::Call, proxy))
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
        Self(self.0.with::<J, M>(Action::Send, telling(codec)))
    }

    /// Also let peers publish on the streams of topic `T`, with stream keys
    /// and items in `codec`. The border's silo routes
    /// [`StreamApi<T>`](StreamApi), and need not host it.
    ///
    /// **An item does not tell who published it.** See
    /// [publishing on topics](crate::border#publishing-on-topics).
    #[must_use]
    pub fn publish<T, D>(mut self, codec: D) -> Self
    where
        S: Reach<StreamApi<T>, Publish<T>>,
        T: Topic<Key: Send, Item: Send>,
        D: Decode<T::Key> + Decode<Publish<T>> + Send + Sync + 'static,
    {
        const {
            assert!(
                !is_teatros(T::NAMESPACE),
                "a border cannot export teatro's own topics (`_teatro.`): \
                 their subscribers trust what is published there as teatro's, not as a peer's"
            );
        }
        let exported = Exported::of::<StreamApi<T>, Publish<T>>();
        let name = (T::NAMESPACE, <Publish<T> as Message>::NAME);
        let proxy = telling::<S, StreamApi<T>, Publish<T>, D>(codec);
        self.0.insert(name, exported, Action::Send, proxy);
        self
    }

    /// The exported message called `message` on the wire, such as
    /// `"hvac.device.switch"`, of the interface called `interface`, such as
    /// `"hvac.device"`.
    #[must_use]
    pub fn named(&self, interface: &str, message: &str) -> Option<Exported> {
        self.0.names.get(&(interface, message)).copied()
    }

    /// Whether message `message` of `interface` is exported for `action`.
    #[must_use]
    pub fn exports(&self, interface: Fingerprint, message: Fingerprint, action: Action) -> bool {
        self.0.get((interface, message, action)).is_some()
    }

    /// The names of what `used` names; `None` when it is not exported.
    pub(crate) fn names_of(&self, used: Use) -> Option<Names> {
        self.0.names_of(used)
    }

    /// Proxy the message and action `used` names, with key and payload as
    /// the peer encoded them; `None` when it is not
    /// exported.
    pub(crate) fn proxy<'a>(
        &self,
        silo: &'a SiloHandle<S>,
        used: Use,
        key: &[u8],
        payload: &[u8],
        size: FrameSize,
    ) -> Option<Proxied<'a>> {
        let proxy = self.0.get(used)?;
        Some(proxy(silo, key, payload, size))
    }
}

#[cfg(test)]
mod tests {
    use teatro::CallError;
    use teatro::messaging::Refusal;

    use super::Answer;
    use super::failed;

    /// A peer outside learns that its message never ran, not that a grain of
    /// the domain was full.
    #[test]
    fn peers_are_not_told_why_a_message_was_refused() {
        for why in [Refusal::Full, Refusal::Other] {
            let answer = failed(CallError::Refused(why));
            assert!(matches!(answer, Answer::Undelivered), "{why:?}");
        }
        assert!(matches!(failed(CallError::NoReply), Answer::NoReply));
    }
}
