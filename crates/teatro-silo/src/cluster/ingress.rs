//! The silo's ingress grain, and the functions that serve interfaces to
//! other silos and join a cluster, stamped out for the local and the `Send`
//! dispatch traits.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future as _;
use core::hash::Hash;
use core::marker::PhantomData;
use core::mem;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::CallId;
use teatro::system::Continuation;
use teatro::system::Eligible;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Hosting;
use teatro::system::IngressApi;
use teatro::system::IngressApiRequest;
use teatro::system::Kind;
use teatro::system::Receive;
use teatro::system::Respond;
use teatro::system::TraceContext;

use super::BufferOf;
use super::CodecOf;
use super::Eligibility;
use super::FrameSize;
use super::Loss;
use super::PeerOf;
use super::Undeliverable;
use crate::activator::ActivatorApi;
use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::Silo;
use crate::config::HostConfig;
use crate::crash::fatal_call;
use crate::delivery::Times;
use crate::delivery::Turn;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Hold;
use crate::host::Inbox;
use crate::host::Mailbox;
use crate::host::Owed;
use crate::host::Released;
use crate::host::Relocate;
use crate::host::Reply;
use crate::host::Shut;
use crate::host::Sink;
use crate::host::Stop;

/// Starts the task that delivers one incoming frame to its grain, telling
/// the receipt given whether the silo took it; `false` when neither the binding
/// nor the silo's spawner had room for the task. The task and the reply it
/// leads to hold up the silo's drains through the [`Passage`] given.
pub(crate) type Inbound<S> =
    fn(&'static S, PeerOf<S>, Frame<BufferOf<S>, PeerOf<S>>, Sink<S>, Attempt, Passage<S>) -> bool;

/// What a request holds up on its way through the silo.
pub(crate) struct Passage<S: Silo> {
    /// The silo's drains, until it was handed on and its reply left.
    held: Hold<S>,
    /// Those that have the silo take no more requests of its kind from peers,
    /// when a peer sent it: until the mailbox of its grain holds it, from where
    /// its grain answers for it, or it turned out to go elsewhere.
    entering: Option<Hold<S>>,
}

/// Which attempt at delivering a frame this is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Attempt {
    /// A link read the frame, or this silo sent it to itself.
    First,
    /// A link read the frame, whose kind the silo's grains that keep running
    /// through a drain take from peers [no more](Shut).
    Shut,
    /// This silo [retries](teatro::system::Retry) the frame, which its
    /// first peer refused or never received.
    Again {
        /// How long the frame waits first.
        wait: Duration,
        /// Why it is given up when its time runs out by then.
        loss: Loss,
        /// Whether a drain is known to leave its grain without a host.
        drained: bool,
    },
    /// This silo kept the call, which its first peer refused or never
    /// received, and the calls grain lets it leave again.
    Allowed {
        /// How long it may wait for room, on the silo's clock.
        until: Duration,
        /// Whether a drain is known to leave its grain without a host.
        drained: bool,
    },
}

impl Attempt {
    /// Whether this silo retries the frame.
    const fn again(self) -> bool {
        matches!(self, Self::Again { .. } | Self::Allowed { .. })
    }

    /// Whether a drain is known to leave the frame's grain without a host.
    const fn drained(self) -> bool {
        match self {
            Self::First | Self::Shut => false,
            Self::Again { drained, .. } | Self::Allowed { drained, .. } => drained,
        }
    }
}

/// A call that came back, which the ingress keeps until the calls grain lets
/// it leave again or gives it up. The silo's drains wait for it.
struct Kept<S: Silo> {
    from: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    times: Times,
    /// Why it is given up when its time runs out.
    loss: Loss,
    drained: bool,
    held: Hold<S>,
}

/// A wait on the clock of silo `S`.
type Asleep<S> = Pin<Box<<<S as Silo>::Binding as Binding>::Sleep>>;

/// The calls the ingress keeps, and the one timer that serves them all.
struct Keeping<S: Silo> {
    calls: HashMap<CallId<PeerOf<S>>, Kept<S>>,
    /// When to wake the calls grain, and what ends then.
    alarm: Option<(Duration, Asleep<S>)>,
}

impl<S: Silo> Keeping<S> {
    fn new() -> Self {
        Self {
            calls: HashMap::new(),
            alarm: None,
        }
    }

    /// Wake the calls grain at `at`, and not when asked before.
    fn wake_at(&mut self, silo: &'static S, at: Duration) {
        let wait = at.saturating_sub(silo.binding().now());
        self.alarm = Some((at, Box::pin(silo.binding().sleep(wait))));
    }

    /// Wake the calls grain once it is time to, however early the binding's
    /// clock ends a sleep.
    fn poll_alarm(&mut self, silo: &'static S, cx: &mut Context<'_>) {
        while let Some((at, sleep)) = &mut self.alarm
            && sleep.as_mut().poll(cx).is_ready()
        {
            let at = *at;
            self.alarm = None;
            if silo.binding().now() < at {
                self.wake_at(silo, at);
            } else {
                crate::delivery::nudge(silo);
            }
        }
    }
}

/// The call `header` describes, made by `origin`, as this silo knows it.
fn call_of<S: Silo>(
    silo: &'static S,
    header: &Header,
    origin: &PeerOf<S>,
) -> Option<CallId<PeerOf<S>>> {
    let Kind::Call(id) = header.kind else {
        return None;
    };
    let own = silo.network().is_some_and(|network| network.me == *origin);
    let origin = (!own).then(|| origin.clone());
    Some(CallId { origin, id })
}

/// The turn of the call in `frame`, made by `origin`, if it is offered.
pub(crate) fn turn_of<S: Silo>(
    silo: &'static S,
    header: &Header,
    origin: &PeerOf<S>,
) -> Option<Turn<S>> {
    let leave = header.leave?;
    let call = call_of(silo, header, origin)?;
    let ends = silo.binding().now().saturating_add(leave);
    Some(Turn::of(silo, call, ends))
}

/// Tell the sender of a frame waiting on `receipt` that the silo took it:
/// its grain's mailbox holds it, or the silo answers for it from now on.
pub(crate) fn took<S: Silo>(receipt: Sink<S>) {
    receipt.complete(Ok(Reply(Box::new(()))));
}

/// Tell the peer waiting on `receipt`, if one is, that the silo answers for
/// its frame from now on, before the silo sends that on: whatever becomes of
/// it, whoever waits hears so from this silo. What is left tells the drains
/// waiting for a reply this silo routed, which ask whether it left.
fn answers_for<S: Silo>(receipt: Sink<S>) -> Sink<S> {
    if receipt.awaited().is_none() {
        return receipt;
    }
    took(receipt);
    Sink::ignore()
}

/// Tell the sender of a frame waiting on `receipt` that the silo is done
/// with it although it gave it up, and the drains waiting for a reply this
/// silo routed that it was lost.
fn gave_up<S: Silo>(receipt: Sink<S>) {
    if receipt.owes() {
        receipt.fail(CallError::NoReply);
    } else {
        took(receipt);
    }
}

/// Tell the sender of a frame waiting on `receipt` why the silo did not
/// take it: the frame certainly reached no grain, and never will. The sender
/// then tells whoever waits for an outcome, and this silo nobody.
pub(crate) fn decline<S: Silo>(receipt: Sink<S>, why: crate::Declined) {
    receipt.complete(Ok(Reply(Box::new(why))));
}

/// Trace that the message `header` describes, sent first by `origin`, was
/// given up for `loss`, and [tell](Silo::undelivered) the silo, unless it was
/// an [attempt](Header::is_attempt), which is made again.
pub(crate) fn lose<S: Silo>(
    silo: &'static S,
    header: Header,
    origin: Option<PeerOf<S>>,
    loss: Loss,
    to: Option<(&'static str, &dyn fmt::Debug)>,
) {
    let given_up = Undeliverable {
        header,
        origin,
        loss,
    };
    #[cfg(feature = "tracing")]
    crate::trace::lost(&given_up.header, given_up.origin.as_ref(), loss, to);
    #[cfg(not(feature = "tracing"))]
    let _: Option<(&'static str, &dyn fmt::Debug)> = to;
    if given_up.header.is_attempt() {
        return;
    }
    fatal_call("an undelivered hook", || silo.undelivered(&given_up));
}

/// Give up as `loss` on the frame described by `header`, sent first by
/// `origin`: the silo hears of it, whoever waits on `sink` for its outcome
/// learns whether it may have run, and its sender, on `receipt`, that the
/// silo is done with it.
fn give_up<S: Silo>(
    silo: &'static S,
    (header, origin): (Header, &PeerOf<S>),
    loss: Loss,
    sink: Sink<S>,
    receipt: Sink<S>,
) {
    lose(silo, header, Some(origin.clone()), loss, None);
    gave_up(receipt);
    sink.fail(loss.into());
}

/// The frame carrying the outcome of a call to the grain its
/// `continuation` names: the encoded `reply`, or why there is none. `trace` is
/// where it is traced to have been sent from.
pub(crate) fn outcome_frame<S: Silo>(
    continuation: Continuation<BufferOf<S>>,
    reply: Result<BufferOf<S>, CallError>,
    trace: Option<TraceContext>,
) -> Frame<BufferOf<S>, PeerOf<S>> {
    Frame::outcome(continuation, reply, trace, BufferOf::<S>::from(Vec::new()))
}

/// Warn about the settings of a silo's cluster that its response timeout is
/// too short for. No refusal: a silo whose messages all carry deadlines works
/// well with them.
#[cfg(feature = "tracing")]
fn warn_of_short_timeout<S: Silo>(silo: &S, renew_every: Duration) {
    let response_timeout = silo.config().response_timeout;
    let Some(fenced_retry) = silo.network().map(|network| network.fenced_retry) else {
        return;
    };
    if renew_every >= response_timeout {
        tracing::warn!(
            target: crate::trace::CLUSTER,
            ?renew_every,
            ?response_timeout,
            "ClusterConfig::renew_every, the window of a fence, is not shorter than SiloConfig::response_timeout: messages without a deadline of their own may fail during a fence"
        );
    }
    if fenced_retry >= response_timeout {
        tracing::warn!(
            target: crate::trace::CLUSTER,
            ?fenced_retry,
            ?response_timeout,
            "ClusterConfig::fenced_retry is not shorter than SiloConfig::response_timeout: messages without a deadline of their own, outcomes of calls included, may be lost at a drain or a fence"
        );
    }
}

/// Nothing hears of the settings, as this silo does not trace.
#[cfg(not(feature = "tracing"))]
const fn warn_of_short_timeout<S: Silo>(_: &S, _: Duration) {}

/// What frames sent from the current span tell whoever traces them.
#[cfg(feature = "tracing")]
pub(crate) fn sender<S: Silo>(silo: &S) -> Option<TraceContext> {
    silo.trace_context(&tracing::Span::current())
}

/// What frames tell whoever traces them: nothing, as this silo does not.
#[cfg(not(feature = "tracing"))]
pub(crate) const fn sender<S: Silo>(_: &S) -> Option<TraceContext> {
    None
}

/// Hand `frame` to the silo's own ingress, as if this silo had received
/// it, without waiting, whatever its peers queue there: from there it
/// reaches its grain here, or the silo holding it. `false` when the silo has
/// no network, or its binding, which may bound even unbounded channels, no
/// room now.
pub(crate) fn route<S: Silo>(silo: &'static S, frame: Frame<BufferOf<S>, PeerOf<S>>) -> bool {
    route_for(silo, frame, Sink::ignore())
}

/// [`route`], telling `receipt` whether the silo handed the frame on: its
/// grain's mailbox holds it, or the link of the silo holding the grain took
/// it.
fn route_for<S: Silo>(
    silo: &'static S,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    receipt: Sink<S>,
) -> bool {
    let Some(network) = silo.network() else {
        return false;
    };
    let from = network.me.clone();
    let received = Receive { from, frame }.into();
    let envelope = Envelope::new((), received, receipt, None);
    ChannelsOf::<S>::try_send(&network.aside, envelope).is_ok()
}

/// Have the silo's own ingress hand `frame`, the answer to a call from `to`,
/// to its link, without waiting. The silo's drains wait on `owed` until the
/// link took it, and hear that it was lost when the binding, which may bound
/// even unbounded channels, has no room now.
fn respond<S: Silo>(
    silo: &'static S,
    to: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    owed: Owed<S>,
) {
    let Some(network) = silo.network() else {
        return;
    };
    let msg = Respond { to, frame }.into();
    let envelope = Envelope::new((), msg, Sink::owing(owed), None);
    let _ingress_full = ChannelsOf::<S>::try_send(&network.aside, envelope);
}

/// An interface a silo serves to other silos, registered by the host of
/// its grains.
pub(crate) struct Served<S: Silo> {
    pub(crate) interface: Fingerprint,
    pub(crate) version: u16,
    pub(crate) inbound: Inbound<S>,
    pub(crate) eligibility: Eligibility<S>,
}

/// How a silo `S` whose tasks are `F` serves the grains of interface `I`
/// it hosts, which `Self` places, to the other silos of its cluster.
///
/// Hosting a grain serves it once the silo joins a cluster: requests for it
/// from other silos are decoded with the silo's codec and delivered, and
/// the silo advertises the grains it may hold. A placement that lets a
/// grain live on another silo therefore asks the codec to decode the key
/// and every message of `I` that may cross silos; [`SiloOnly`] serves
/// nothing, and asks nothing of the codec.
pub trait Serves<S: Silo, I: GrainInterface, F> {
    /// Serve the grains of `I` an activator hosts, advertising those the
    /// placement lets the silo hold.
    fn activated(boot: &mut Boot<S>);

    /// Serve the grains of `I` the silo pins or pools, advertising the keys
    /// they serve.
    fn pinned(boot: &mut Boot<S>);

    /// How a request that a fenced activation of a grain of `I` still
    /// queued crosses to the silo that took the grain over: encoded with
    /// the silo's codec, which the placement then asks to encode the key
    /// and every message of `I` that may cross silos; `None` when the
    /// grain never lives on another silo.
    fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>>
    where
        S: Route<I>;
}

impl<S: Silo, I: GrainInterface, F> Serves<S, I, F> for SiloOnly {
    fn activated(_: &mut Boot<S>) {}

    fn pinned(_: &mut Boot<S>) {}

    fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>>
    where
        S: Route<I>,
    {
        None
    }
}

/// How a silo `S` whose tasks are `F` that pins or pools some grains of
/// interface `I`, which `Self` places, reaches those of other keys.
///
/// They may be pinned on other silos, so a placement that lets a grain live on
/// another silo has the silo ask the directory where they are, as
/// [`host_remote`](crate::shared::host_remote) does, and asks that the silo
/// routes `I` with its own requests as [mail](Route::Mail), as every silo
/// routing what [`pin`](crate::shared::pin) returns does. Grains placed
/// [`SiloOnly`] are looked for nowhere else, and nothing is asked.
///
/// A placement of one's own that lets grains live on another silo implements
/// this by delegating to `<Anywhere as Seeks<S, I, F>>::elsewhere`.
pub trait Seeks<S: Silo, I: GrainInterface, F>: Serves<S, I, F> {
    /// Start what finds the grains of `I` that other silos pin, once the silo
    /// is shared, as `config` says; `None` when they never live on another
    /// silo.
    fn elsewhere(boot: &mut Boot<S>, config: &HostConfig)
    -> Option<Mailbox<ActivatorApi<I, S>, S>>;
}

impl<S: Silo, I: GrainInterface, F> Seeks<S, I, F> for SiloOnly {
    fn elsewhere(_: &mut Boot<S>, _: &HostConfig) -> Option<Mailbox<ActivatorApi<I, S>, S>> {
        None
    }
}

/// Which grains of `I` pinned or pooled on `silo` it advertises: the keys
/// its host serves, encoded by `codec` in at most `size.limit` bytes.
fn held<I, S>(silo: &'static S, codec: &CodecOf<S>, size: FrameSize) -> Vec<Eligible<BufferOf<S>>>
where
    I: GrainInterface<Key: Hash>,
    S: Route<I>,
    CodecOf<S>: Encode<I::Key>,
{
    Route::<I>::host(silo).eligible(silo, codec, size)
}

/// The grain behind the silo's [`IngressApi`]: links hand it every frame
/// they read. It files replies with the silo's calls grain, and hands each
/// request to a task of type `F` that delivers it to its grain, so a busy
/// grain never holds up the frames behind it. Whoever made a call it cannot
/// deliver hears whether the call may have run.
pub struct Ingress<S: Silo, F> {
    pub(crate) inbound: HashMap<Fingerprint, Inbound<S>>,
    pub(crate) reached: HashMap<Fingerprint, Relocate<S>>,
    pub(crate) tasks: PhantomData<fn() -> F>,
}

impl<S: Silo, F> fmt::Debug for Ingress<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ingress")
            .field("interfaces", &self.inbound.len())
            .field("reached", &self.reached.len())
            .finish()
    }
}

impl<S: Silo, F: 'static> Grain for Ingress<S, F> {
    type Interface = IngressApi<BufferOf<S>, PeerOf<S>>;
    type Error = core::convert::Infallible;
}

impl<S: Silo, F: 'static> Pinned for Ingress<S, F> {}

/// What the silo's ingress takes in, and what holds up its drains until it
/// left.
type Held<S> = (Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>, Passage<S>);

/// Where links, or the silo itself, queue what its ingress takes in.
type Incoming<S> = Inbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>;

/// Requests on their way through the silo's ingress, and the drains that wait
/// for them.
struct Underway<S: Silo> {
    /// Held by every request taken from the inboxes since the last drain that
    /// waits for them was heard.
    held: Hold<S>,
    /// Ends with them, and tells of every reply lost.
    left: Released<S>,
    /// The same for the requests before those, while any is held.
    leaving: Vec<Released<S>>,
    waiting: Vec<Done<S>>,
}

impl<S: Silo> Underway<S> {
    fn new() -> Self {
        let (held, left) = ChannelsOf::<S>::channel(Capacity::ONE);
        Self {
            held,
            left,
            leaving: Vec::new(),
            waiting: Vec::new(),
        }
    }

    /// Let `drain` go once every request taken by now left.
    fn wait(&mut self, drain: Done<S>) {
        let (held, left) = ChannelsOf::<S>::channel(Capacity::ONE);
        self.held = held;
        self.leaving.push(mem::replace(&mut self.left, left));
        self.waiting.push(drain);
    }

    /// Whether a reply was lost, for the drains to be told of before they are
    /// [let go](Self::release).
    fn sweep(&mut self, cx: &mut Context<'_>) -> bool {
        let mut lost = false;
        while let Poll::Ready(Some(_)) = ChannelsOf::<S>::poll_recv(&mut self.left, cx) {
            lost = true;
        }
        self.leaving.retain_mut(|left| {
            loop {
                match ChannelsOf::<S>::poll_recv(left, cx) {
                    Poll::Ready(Some(_)) => lost = true,
                    Poll::Ready(None) => return false,
                    Poll::Pending => return true,
                }
            }
        });
        lost
    }

    /// Let those drains go that wait for no request any more.
    fn release(&mut self) {
        if self.leaving.is_empty() {
            self.waiting.clear();
        }
    }
}

/// The requests of one kind from peers that no mailbox of a grain holds yet,
/// until a drain has the silo take no more of them.
struct Door<S: Silo> {
    entering: Underway<S>,
    /// Where each such drain asks to be let go once those taken by then are in
    /// the mailboxes of their grains.
    shutting: Stop<S>,
    /// Whether one did: it stays so when that drain ended, or its future was
    /// dropped.
    shut: bool,
}

impl<S: Silo> Door<S> {
    fn new(shutting: Stop<S>) -> Self {
        Self {
            entering: Underway::new(),
            shutting,
            shut: false,
        }
    }

    /// Hear the drains, and let those go that wait for no request any more.
    /// Whether a reply was lost, which none is through this hold: replies
    /// are owed to [`Requests::underway`] alone.
    fn hear(&mut self, cx: &mut Context<'_>) -> bool {
        while let Poll::Ready(Some(drain)) = ChannelsOf::<S>::poll_recv(&mut self.shutting, cx) {
            self.shut = true;
            self.entering.wait(drain);
        }
        let lost = self.entering.sweep(cx);
        self.entering.release();
        lost
    }
}

/// The requests on their way through the silo's ingress: those of other
/// silos, and the silo's own that a peer refused, or that it hands on as if
/// it had received them. Each is held from when the ingress takes it in until
/// it was handed on and its reply left, for the drains that wait for them. One
/// to be sent again is taken in at once, and waits for its time from there.
struct Requests<S: Silo> {
    /// The ingress's mailbox, what the silo queues [aside](super::Network)
    /// from it, what overflowed from it, and what the calls grain allows, the
    /// one to read first in front:
    /// they take turns, so that none holds up the others for long.
    inboxes: [Incoming<S>; 4],
    /// What the inboxes held as a drain that retired its activations was
    /// heard, which that drain waits for, and which goes first.
    queued: VecDeque<Held<S>>,
    underway: Underway<S>,
    /// Where one-way requests come in, and where outcomes do.
    one_way: Door<S>,
    outcomes: Door<S>,
    /// Where each drain asks to be told of the replies lost from then on.
    began: Stop<S>,
    /// Where each drain that retired its activations asks to be let go once
    /// every request taken in by then left.
    retired: Stop<S>,
    told: Vec<Done<S>>,
}

/// Where the silo's ingress hears of each drain that has it take no more
/// one-way requests, and then no more outcomes, from peers.
fn shutting<S: Silo>(boot: &mut Boot<S>) -> [Stop<S>; 2] {
    [Shut::Requests, Shut::Outcomes].map(|what| {
        let (shutter, shutting) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        boot.on_shut(what, shutter);
        shutting
    })
}

/// Whether this silo may send on a frame that `origin` sent it.
fn may_send_on<S: Silo>(silo: &'static S, origin: &PeerOf<S>) -> bool {
    silo.network()
        .is_some_and(|network| network.me != *origin && network.max_forwards > 0)
}

impl<S: Silo> Requests<S> {
    fn new(
        inboxes: [Incoming<S>; 4],
        began: Stop<S>,
        retired: Stop<S>,
        [one_way, outcomes]: [Stop<S>; 2],
    ) -> Self {
        Self {
            inboxes,
            queued: VecDeque::new(),
            underway: Underway::new(),
            one_way: Door::new(one_way),
            outcomes: Door::new(outcomes),
            began,
            retired,
            told: Vec::new(),
        }
    }

    /// The next request, once the drains were [heard](Self::hear).
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Held<S>>> {
        self.hear(cx);
        if let Some(queued) = self.queued.pop_front() {
            return Poll::Ready(Some(queued));
        }
        let mut ended = true;
        for _ in 0..self.inboxes.len() {
            let [first, ..] = &mut self.inboxes;
            let next = ChannelsOf::<S>::poll_recv(first, cx);
            self.inboxes.rotate_left(1);
            match next {
                Poll::Ready(Some(envelope)) => {
                    let held = self.hold(&envelope);
                    return Poll::Ready(Some((envelope, held)));
                }
                Poll::Ready(None) => {}
                Poll::Pending => ended = false,
            }
        }
        if ended {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }

    /// What `envelope` holds up.
    fn hold(&self, envelope: &Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>) -> Passage<S> {
        let entering = match &envelope.request {
            IngressApiRequest::Receive(Receive { frame, .. }) => self.door(frame.header.kind),
            IngressApiRequest::Retry(_)
            | IngressApiRequest::Respond(_)
            | IngressApiRequest::Allow(_) => None,
            IngressApiRequest::__Phantom(_, never) => match *never {},
        };
        Passage {
            held: self.underway.held.clone(),
            entering: entering.map(|door| door.entering.held.clone()),
        }
    }

    /// Where frames of `kind` come in, if a drain ever has the silo take them
    /// from peers no more.
    const fn door(&self, kind: Kind) -> Option<&Door<S>> {
        match kind {
            Kind::Send => Some(&self.one_way),
            Kind::Outcome | Kind::NoOutcome(_) => Some(&self.outcomes),
            Kind::Call(_) | Kind::Reply(_) | Kind::NoReply(..) | Kind::Moved => None,
        }
    }

    /// Whether the silo takes a frame of `kind` that a peer sent for a grain
    /// that keeps running through its drains no more.
    fn shuts_out(&self, kind: Kind) -> bool {
        self.door(kind).is_some_and(|door| door.shut)
    }

    /// Hear the drains, tell them of the replies lost, and let those go
    /// that wait for no request any more. A drain waits for what the
    /// inboxes hold as it is heard, and not for what keeps coming.
    ///
    /// A drain looks for losses once it is let go, so it is told of them
    /// before. And as a loss may follow the beginning of a drain at any time,
    /// that is read after the losses.
    fn hear(&mut self, cx: &mut Context<'_>) {
        while let Poll::Ready(Some(drain)) = ChannelsOf::<S>::poll_recv(&mut self.retired, cx) {
            for at in 0..self.inboxes.len() {
                while let Some(envelope) = ChannelsOf::<S>::try_recv(&mut self.inboxes[at]) {
                    let held = self.hold(&envelope);
                    self.queued.push_back((envelope, held));
                }
            }
            self.underway.wait(drain);
        }
        let lost = self.one_way.hear(cx) | self.outcomes.hear(cx) | self.underway.sweep(cx);
        // Tokio's channel polls as pending, whatever it holds, once the task
        // took much in this turn.
        while let Some(drain) = match ChannelsOf::<S>::poll_recv(&mut self.began, cx) {
            Poll::Ready(drain) => drain,
            Poll::Pending => ChannelsOf::<S>::try_recv(&mut self.began),
        } {
            self.told
                .retain(|drain| ChannelsOf::<S>::room(drain).is_some());
            self.told.push(drain);
        }
        if lost {
            for drain in &self.told {
                let _told_already_or_gone = ChannelsOf::<S>::try_send(drain, ());
            }
        }
        self.underway.release();
    }
}

/// An interface a silo serves, its version, and which of its keys the silo
/// may host.
type Advert<S> = (Fingerprint, u16, Eligibility<S>);

/// How one of a silo's advertisements stands in the directory.
#[derive(Debug, Clone, Copy, Default)]
struct Mark {
    /// The directory has yet to answer it.
    asked: bool,
    /// The lease lapsed since it was asked, so that the
    /// directory may have dropped it.
    stale: bool,
    /// Whether the directory answered it, or left it unanswered, under the
    /// silo's lease.
    tried: bool,
}

/// What a silo advertises for now, never asking the directory
/// for the same twice at a time.
struct Adverts<'a, S: Silo> {
    served: &'a [Advert<S>],
    /// As what it advertises them.
    hosting: Hosting,
    marks: Vec<Mark>,
    /// The silo is to advertise them as something else, and only waits
    /// for what it asked already.
    retiring: bool,
}

impl<'a, S: Silo> Adverts<'a, S> {
    fn new(served: &'a [Advert<S>], hosting: Hosting) -> Self {
        Self {
            served,
            hosting,
            marks: served.iter().map(|_| Mark::default()).collect(),
            retiring: false,
        }
    }

    /// Those to ask for now, each with its place: all that the directory
    /// does not have to answer yet, and none once retiring.
    fn ask(&mut self) -> Vec<(usize, Advert<S>)> {
        let retiring = self.retiring;
        self.marks
            .iter_mut()
            .zip(self.served)
            .enumerate()
            .filter(|(_, (mark, _))| !retiring && !mark.asked)
            .map(|(at, (mark, &advert))| {
                mark.asked = true;
                (at, advert)
            })
            .collect()
    }

    /// The directory answered the one at `at`. Hands it back to ask for it
    /// again at once when the lease lapsed meanwhile.
    fn answered(&mut self, at: usize) -> Option<(usize, Advert<S>)> {
        let mark = self.marks.get_mut(at)?;
        if mem::take(&mut mark.stale) {
            return self.served.get(at).map(|&advert| (at, advert));
        }
        mark.asked = false;
        mark.tried = true;
        None
    }

    /// The lease lapsed, and every advertisement with it.
    fn lapse(&mut self) {
        for mark in &mut self.marks {
            mark.stale = mark.asked && !self.retiring;
            mark.tried = false;
        }
    }

    /// Ask for none any more.
    fn retire(&mut self) {
        self.retiring = true;
        for mark in &mut self.marks {
            mark.stale = false;
        }
    }

    /// Whether the silo may go on to advertise them as something else.
    fn retired(&self) -> bool {
        self.retiring && !self.marks.iter().any(|mark| mark.asked)
    }

    /// Whether the directory answered each, or left it
    /// unanswered, under the silo's lease.
    fn tried(&self) -> bool {
        !self.retiring && self.marks.iter().all(|mark| mark.tried)
    }
}

macro_rules! flavor {
    (
        $flavor:ident,
        $handle:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        [$($send:tt)*],
        [$($bounds:tt)*],
        [$($inbound:tt)*],
        [$($network:tt)*]
    ) => {
        /// Serving interfaces and joining a cluster, for this flavor.
        pub(crate) mod $flavor {
            use alloc::boxed::Box;
            use alloc::vec::Vec;
            use core::future::poll_fn;
            use core::task::Poll;
            use core::hash::Hash;
            use core::pin::pin;
            use core::time::Duration;

            use futures_util::future::{Either, Fuse, FusedFuture as _, FutureExt as _, join_all, select};
            use futures_util::stream::{FuturesUnordered, StreamExt as _};
            use hashbrown::HashMap;

            use teatro::runtime::{Acknowledgement, Decode, DecodeMail, DecodeRequest, Encode, EncodeMail, Fingerprint};
            use teatro::system::{
                Advertise, Allow, CallId, Continuation, Frame, Header, Hosting, Kind, Wanted,
                Leave, Locate, Located, Receive, Renew, Respond, Retry, SpawnApi, Superseded, Term, Transmit,
            };
            use teatro::GrainInterface;

            use teatro::{CallError, Anywhere, NextTo, SameAs, Worker};

            use super::{
                Advert, Adverts, Attempt, Ingress, Keeping, Kept, Passage, PhantomData, Requests, Served, Serves, answers_for, call_of, decline, gave_up, give_up, held, lose, outcome_frame, respond, route_for,
                took, turn_of,
            };
            use crate::attempt::Offered;
            use crate::binding::{Binding as _, Capacity, Channels as _, Route, Silo, $spawn};
            use crate::cluster::{
                Answer, BufferOf, Callee, Calls, CodecOf, Encoded, GivenBack, Joining, Loss, Network,
                PeerOf, Queues,
            };
            use crate::config::HostConfig;
            use crate::delivery::$flavor as delivery;
            use crate::delivery::{Handed, Times, Turn, confirmed_by};
            use crate::host::{Boot, ChannelsOf, Continue, Drained, Envelope, Hold, Hooks, Host, Owed, Sink, Standing};
            use crate::placement::Placed;
            use crate::crash::fatal;
            use crate::spawner::{Refused, spawn_detached, try_spawn_detached, try_spawn_with};

            /// A task handing `frame` to the link to `peer`, or to the
            /// silo's own ingress when `peer` is this silo, telling `receipt`
            /// whether that took it.
            fn send_frame<S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
            ) -> $task
            where
                S: Silo,
                $($bounds)*
            {
                Box::pin(async move {
                    if silo.network().is_some_and(|network| network.me == peer) {
                        let _ingress_has_it = delivery::reroute(silo, frame, receipt).await;
                        return;
                    }
                    let _refused_or_sent = delivery::to_pinned(
                        silo,
                        crate::cluster::links::<S>,
                        peer,
                        frame,
                        None,
                        |key, frame| Envelope::new(key, Transmit(frame).into(), receipt, None),
                    )
                    .await;
                })
            }

            /// The frame answering call `id` described by `header`.
            fn answer_frame<S: Silo>(
                header: Header,
                id: u64,
                reply: Result<BufferOf<S>, CallError>,
            ) -> Frame<BufferOf<S>, PeerOf<S>> {
                let (kind, payload) = match reply {
                    Ok(reply) => (Kind::Reply(id), reply),
                    Err(error) => (Kind::NoReply(id, error), BufferOf::<S>::from(Vec::new())),
                };
                Frame {
                    header: Header { kind, ttl: None, waits: None, leave: None, hops: 0, ..header },
                    key: BufferOf::<S>::from(Vec::new()),
                    payload,
                    continuation: None,
                    peer: None,
                }
            }

            /// Hand `frame` to the link to `peer`, saying what is left of its
            /// `times`, and wait until it took or refused it, for as long as
            /// they say. A call that is offered comes with its `turn`, which
            /// is left there when the call did not leave.
            async fn transmit<S>(
                silo: &'static S,
                peer: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                times: Times,
                turn: &mut Option<Turn<S>>,
            ) -> crate::delivery::Handed
            where
                S: Silo,
                $($bounds)*
            {
                let now = silo.binding().now();
                times.stamp(now, &mut frame.header);
                let until = delivery::until(silo, times.waits_until());
                let confirmed_by = confirmed_by(now, times.gives_up, times.ends);
                delivery::hand(silo, peer, frame, until, confirmed_by, turn).await
            }

            /// [`transmit`] `frame` to `holder`, which this silo knows to
            /// hold the grain `at`; when its link never confirmed taking the
            /// frame, the silo forgets that.
            async fn transmit_to<I, S>(
                silo: &'static S,
                (holder, at): (PeerOf<S>, I::Key),
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                times: Times,
                turn: &mut Option<Turn<S>>,
            ) -> Handed
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I>,
                $($bounds)*
                $($inbound)*
            {
                let handed = transmit(silo, holder.clone(), frame, times, turn).await;
                if handed == Handed::Unconfirmed {
                    delivery::evict::<I, S>(silo, at, holder, times.gives_up).await;
                }
                handed
            }

            /// Send on to `holder` a request whose grain moved there, unless
            /// it was forwarded too often already, and tell the silo that
            /// sent it first where the grain lives. A call that was offered
            /// here is sent on without leave to wait. Fails with why it did
            /// not go when `holder`, known to hold the grain `at`, did not
            /// take it.
            async fn forward<I, S>(
                silo: &'static S,
                origin: PeerOf<S>,
                (holder, at): (PeerOf<S>, I::Key),
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                times: Times,
            ) -> Result<(), Loss>
            where
                I: GrainInterface<Key: Hash>,
                S: Route<I> + Route<SpawnApi<$task>>,
                $($bounds)*
                $($inbound)*
            {
                let header = frame.header;
                let limit = silo.network().map_or(0, |network| network.max_forwards);
                if header.hops >= limit {
                    return Err(Loss::Forwarded);
                }
                #[cfg(feature = "tracing")]
                tracing::trace!(
                    target: crate::trace::CLUSTER,
                    trace = header.trace.map(tracing::field::display),
                    ?holder,
                    "frame forwarded"
                );
                let notice = Frame::moved(
                    frame.header,
                    frame.key.clone(),
                    BufferOf::<S>::from(Vec::new()),
                    holder.clone(),
                );
                let _spawner_full = spawn_detached(silo, send_frame(silo, origin.clone(), notice, Sink::nobody()));
                frame.header.hops += 1;
                frame.peer = Some(origin);
                let times = Times { leave: None, ..times };
                match transmit_to::<I, S>(silo, (holder, at), frame, times, &mut None).await {
                    Handed::Taken => Ok(()),
                    Handed::Unconfirmed => Err(Loss::Lost),
                    Handed::Busy | Handed::Refused => Err(Loss::Unreachable),
                }
            }

            /// Send on a frame for a grain of an interface this silo does
            /// not serve to the silo the directory names for it. The peer
            /// that sent it hears at once that this silo answers for it, so
            /// that the frame holds up none of the peer's others.
            #[cfg_attr(feature = "tracing", tracing::instrument(
                target = "teatro::cluster",
                level = "debug",
                name = "relay",
                skip_all,
                fields(
                    kind = ?frame.header.kind,
                    trace = frame.header.trace.map(tracing::field::display),
                    from = ?from,
                ),
            ))]
            async fn relay<S>(
                silo: &'static S,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                attempt: Attempt,
                held: Hold<S>,
            ) where
                S: Silo,
                $($bounds)*
            {
                let receipt = answers_for(receipt);
                if relay_on(silo, from, frame, attempt, held).await {
                    took(receipt);
                } else {
                    gave_up(receipt);
                }
            }

            /// [`relay`], whatever becomes of the frame: once given up, the
            /// silo hears of it, and whoever waits for its outcome,
            /// which drains wait for through `held`. A call that the ingress
            /// kept, and that did not leave, goes back to it while it has time
            /// left. Returns whether it was sent on.
            async fn relay_on<S>(
                silo: &'static S,
                from: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                attempt: Attempt,
                held: Hold<S>,
            ) -> bool
            where
                S: Silo,
                $($bounds)*
            {
                let header = frame.header;
                let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                let continuation = frame.continuation.clone().filter(|_| header.kind == Kind::Send);
                let relayed = if let Attempt::Allowed { .. } = attempt {
                    let mut drained = attempt.drained();
                    let times = Times::of(silo, &header, &origin, true);
                    let mut turn = turn_of(silo, &header, &origin);
                    match relay_once(silo, from.clone(), frame.clone(), Some(&mut drained), &mut turn).await {
                        Ok(()) => Ok(()),
                        Err((loss, false)) => Err(loss),
                        Err((loss, true)) => {
                            let retry = Retry { from, frame, wait: Duration::ZERO, loss, drained };
                            keep_again(silo, retry, times, held, turn).await;
                            return true;
                        }
                    }
                } else {
                    relay_to(silo, from, frame, attempt).await
                };
                let Err(loss) = relayed else {
                    return true;
                };
                abandon(silo, header, origin, continuation, loss, held).await;
                false
            }

            /// Give up as `loss` on the frame described by `header`, sent
            /// first by `origin`: the silo hears of it, and whoever
            /// made a call, or the grain `continuation` names, that no reply
            /// comes and whether the call may have run, which drains wait
            /// for through `held`.
            async fn abandon<S>(
                silo: &'static S,
                header: Header,
                origin: PeerOf<S>,
                continuation: Option<Continuation<BufferOf<S>>>,
                loss: Loss,
                held: Hold<S>,
            ) where
                S: Silo,
                $($bounds)*
            {
                lose(silo, header, Some(origin.clone()), loss, None);
                let error = CallError::from(loss);
                if let Some(continuation) = continuation {
                    let none = outcome_frame::<S>(continuation, Err(error), header.trace);
                    let _ingress_has_it = delivery::reroute(silo, none, Sink::owing(Owed::to(held.clone()))).await;
                }
                if let Kind::Call(id) = header.kind {
                    let none = answer_frame::<S>(header, id, Err(error));
                    send_frame(silo, origin, none, Sink::owing(Owed::to(held))).await;
                }
            }

            /// Wait as long as a frame this silo retries waits before it is
            /// delivered again, and the silo's
            /// [`fenced_retry`](crate::ClusterConfig::fenced_retry) at
            /// least; why the frame is given up when `deadline` came first.
            async fn rest<S: Silo>(silo: &'static S, attempt: Attempt, deadline: Option<Duration>) -> Result<(), Loss> {
                let Attempt::Again { wait, loss, .. } = attempt else {
                    return Ok(());
                };
                let until = deadline.unwrap_or(Duration::MAX);
                if crate::delivery::wait_out(silo, wait, until).await { Ok(()) } else { Err(loss) }
            }

            /// Send `frame` on to the silo the directory names for its
            /// grain, unless silos forwarded it too often already. That counts
            /// the silos it passed: a frame this silo retries counted when it
            /// was first sent on. It may go
            /// back to the silo that refused it, and waits until its
            /// deadline while that silo does not take it. When the
            /// directory names no other silo for the grain, or does not
            /// answer, it waits as long only once a drain is known to be
            /// the reason: as the attempt says, or as the directory told that
            /// a silo which may have hosted the grain drains.
            /// A retried frame waits first, as its attempt says.
            async fn relay_to<S>(
                silo: &'static S,
                from: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                attempt: Attempt,
            ) -> Result<(), Loss>
            where
                S: Silo,
                $($bounds)*
            {
                if !attempt.again() {
                    let relayed = relay_once(silo, from, frame, None, &mut None).await;
                    return relayed.map_err(|(loss, _)| loss);
                }
                let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                let times = Times::of(silo, &frame.header, &origin, true);
                rest(silo, attempt, times.leaves_by()).await?;
                let until = delivery::until(silo, times.leaves_by());
                let mut drained = attempt.drained();
                loop {
                    times.stamp(silo.binding().now(), &mut frame.header);
                    let relayed = relay_once(silo, from.clone(), frame.clone(), Some(&mut drained), &mut None).await;
                    match relayed {
                        Ok(()) => return Ok(()),
                        Err((loss, false)) => return Err(loss),
                        Err((loss, true)) => {
                            if !crate::delivery::wait_out(silo, Duration::ZERO, until).await {
                                return Err(loss);
                            }
                        }
                    }
                }
            }

            /// Ask the directory once for the grain of `frame`, and send the
            /// frame on to the silo it names, as [`relay_to`] does. `drained`
            /// is given for a frame this silo retries, and tells whether a
            /// drain is known to leave the grain without a host. Fails with
            /// why it did not leave, and whether it may be tried again later:
            /// then the `turn` of a call that is offered is still there.
            async fn relay_once<S>(
                silo: &'static S,
                from: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                drained: Option<&mut bool>,
                turn: &mut Option<Turn<S>>,
            ) -> Result<(), (Loss, bool)>
            where
                S: Silo,
                $($bounds)*
            {
                let header = frame.header;
                let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                let Some((me, limit)) = silo
                    .network()
                    .map(|network| (network.me.clone(), network.max_forwards))
                else {
                    return Ok(());
                };
                if drained.is_none() && header.hops >= limit {
                    return Err((Loss::Forwarded, false));
                }
                let times = Times::of(silo, &header, &origin, drained.is_some());
                frame.peer = Some(origin);
                let locate = Locate::new(header.interface, header.version, frame.key.clone());
                let asked = ask_directory_by(silo, locate, times.gives_up).await;
                let Some(drained) = drained else {
                    let holder = match asked {
                        Some(Located::At(holder)) if holder != me => holder,
                        _ => return Err((Loss::Unserved, false)),
                    };
                    if header.kind == Kind::Send && header.hops > 0 && holder == from {
                        return Err((Loss::Lost, false));
                    }
                    frame.header.hops += 1;
                    let times = Times { leave: None, ..times };
                    return match transmit(silo, holder, frame, times, &mut None).await {
                        Handed::Taken => Ok(()),
                        Handed::Unconfirmed => Err((Loss::Lost, false)),
                        Handed::Busy | Handed::Refused => Err((Loss::Unreachable, false)),
                    };
                };
                let holder = match asked {
                    Some(Located::At(holder)) if holder != me => holder,
                    other => {
                        *drained |= other == Some(Located::Draining);
                        let loss = if other.is_some() { Loss::Unserved } else { Loss::Unreachable };
                        return Err((loss, *drained));
                    }
                };
                match transmit(silo, holder, frame, times, turn).await {
                    Handed::Taken => Ok(()),
                    Handed::Unconfirmed => Err((Loss::Lost, false)),
                    Handed::Busy | Handed::Refused => Err((Loss::Unreachable, true)),
                }
            }

            /// Have the ingress keep the call that `retry` holds again, as it
            /// did not leave, with what is left of its `times`. It still says
            /// whether it was offered. The silo's drains wait for it through
            /// `held` all the while. Its `turn` comes back as the calls grain
            /// hears of the call, which keeps its place in the order that way.
            async fn keep_again<S>(
                silo: &'static S,
                mut retry: Retry<BufferOf<S>, PeerOf<S>>,
                times: Times,
                held: Hold<S>,
                turn: Option<Turn<S>>,
            ) where
                S: Silo,
                $($bounds)*
            {
                let leave = retry.frame.header.leave;
                times.stamp(silo.binding().now(), &mut retry.frame.header);
                retry.frame.header.leave = leave;
                let kept = delivery::aside(silo, None, retry, |retry| {
                    Envelope::new((), retry.into(), Sink::owing(Owed::to(held)), None)
                });
                if kept.await.is_ok()
                    && let Some(turn) = turn
                {
                    turn.hand();
                }
            }

            /// Deliver the call in `frame`, for a grain of `I`, which the
            /// ingress kept since it came back from `peer`, and which the calls
            /// grain lets leave again: wherever its grain lives now, asking the
            /// directory afresh, and waiting for room until `until` at most
            /// when that is this silo. A call that did not reach its grain for
            /// certain goes back to the ingress, which tells the calls grain
            /// before the call may leave again.
            fn allowed<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                attempt: Attempt,
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    let header = frame.header;
                    let origin = frame.peer.clone().unwrap_or_else(|| peer.clone());
                    let mut turn = turn_of(silo, &header, &origin);
                    let times = Times::of(silo, &header, &origin, true);
                    let until = match attempt {
                        Attempt::Allowed { until, .. } => Some(until),
                        Attempt::First | Attempt::Shut | Attempt::Again { .. } => times.waits_until(),
                    };
                    let mut drained = attempt.drained();
                    let sink = sink_of::<S>(silo, &frame, &origin, passage.held.clone());
                    let Some((key, request)) = decoded::<I, S>(silo, &frame) else {
                        return give_up(silo, (header, &origin), Loss::Undecodable, sink, receipt);
                    };
                    #[cfg(feature = "tracing")]
                    let cause = {
                        let name = <<S as Route<I>>::Implements as DecodeMail<CodecOf<S>>>::message_name(header.message);
                        crate::trace::Cause::frame(&header, &origin, name)
                    };
                    let delivered = delivery::deliver_to::<I, S, _, _>(
                        silo,
                        crate::cluster::routed::<I, S>,
                        key,
                        (request, sink),
                        until,
                        true,
                        true,
                        false,
                        crate::delivery::Patience::Refuse,
                        &mut drained,
                        move |key, (request, sink)| {
                            let envelope: Envelope<I, S, crate::host::Mail<I, S>> = Envelope::new(key, request, sink, times.deadline);
                            #[cfg(feature = "tracing")]
                            let envelope = envelope.because(cause);
                            envelope
                        },
                    )
                    .await;
                    let Err(refusal) = delivered else {
                        return;
                    };
                    let (sink, wait, loss) = match refusal {
                        delivery::Refusal::Remote(holder, at, (_, sink)) => {
                            match transmit_to::<I, S>(silo, (holder, at), frame.clone(), times, &mut turn).await {
                                Handed::Taken => return sink.release(),
                                Handed::Unconfirmed => {
                                    return give_up(silo, (header, &origin), Loss::Lost, sink, receipt);
                                }
                                Handed::Busy | Handed::Refused => {}
                            }
                            (sink, Duration::ZERO, Loss::Unreachable)
                        }
                        delivery::Refusal::Fenced(lapse_in, _, (_, sink)) => (sink, lapse_in, Loss::Fenced),
                        delivery::Refusal::Full((_, sink)) => {
                            // Its leave ended: it is offered no more.
                            frame.header.leave = Some(Duration::ZERO);
                            (sink, Duration::ZERO, Loss::Refused)
                        }
                        delivery::Refusal::Refused((_, sink)) | delivery::Refusal::Ended((_, sink)) => {
                            return give_up(silo, (header, &origin), Loss::Refused, sink, receipt);
                        }
                    };
                    sink.release();
                    let drained = drained || (loss == Loss::Fenced && wait.is_zero());
                    keep_again(silo, Retry { from: peer, frame, wait, loss, drained }, times, passage.held, turn).await;
                })
            }

            /// The reply in `outcome` as its turn encoded it for the wire. One
            /// that could not be encoded is no reply: its turn ran.
            fn encoded<S: Silo>(outcome: Result<crate::host::Reply, CallError>) -> Result<BufferOf<S>, CallError> {
                let encoded = outcome?.0.downcast::<Encoded<BufferOf<S>>>();
                encoded.map(|encoded| encoded.0).map_err(|_unencoded| CallError::NoReply)
            }

            /// Where the outcome of a request goes that carried
            /// `continuation`: as an outcome frame, encoded or empty, to the
            /// grain the continuation names.
            struct Reporting<S: Silo> {
                continuation: Continuation<BufferOf<S>>,
                trace: Option<teatro::system::TraceContext>,
            }

            impl<S: Silo> crate::host::Proceed<S> for Reporting<S>
            where
                BufferOf<S>: Send,
            {
                fn proceed(
                    self: Box<Self>,
                    silo: &'static S,
                    outcome: Result<crate::host::Reply, CallError>,
                    owed: Owed<S>,
                ) {
                    let Self { continuation, trace } = *self;
                    let reply = match continuation.wanted {
                        Wanted::Reply => encoded::<S>(outcome),
                        Wanted::Acknowledgement => acknowledged::<S>(outcome),
                    };
                    let frame = outcome_frame::<S>(continuation, reply, trace);
                    let _ingress_full = route_for(silo, frame, Sink::owing(owed));
                }

                fn continuation(&self, _: &'static S) -> Option<Continuation<BufferOf<S>>> {
                    Some(self.continuation.clone())
                }

                fn wanted(&self) -> Wanted {
                    self.continuation.wanted
                }
            }

            /// The acknowledgement in `outcome`, as it crosses silos.
            fn acknowledged<S: Silo>(outcome: Result<crate::host::Reply, CallError>) -> Result<BufferOf<S>, CallError> {
                let ended = crate::context::downcast::<Acknowledgement>(outcome?)?;
                Ok(BufferOf::<S>::from(ended.as_bytes().to_vec()))
            }

            /// Where the outcome of call `id` from `peer` goes: back across
            /// the link, as its encoded reply or as no reply.
            fn answer<S>(silo: &'static S, peer: PeerOf<S>, id: u64, header: Header) -> Continue<S>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                let ends = Times::of(silo, &header, &peer, false).ends;
                Box::new(Answering::<S> { peer, id, header, ends })
            }

            /// The outcome of call `id` from `peer`, made with `header`, on
            /// its way back across the link: from a task of the silo's spawner,
            /// or, while that has no room, from the silo's [ingress](respond).
            struct Answering<S: Silo> {
                peer: PeerOf<S>,
                id: u64,
                header: Header,
                /// When its caller stops waiting, if `header` says so.
                ends: Option<Duration>,
            }

            impl<S> crate::host::Proceed<S> for Answering<S>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                fn proceed(
                    self: Box<Self>,
                    silo: &'static S,
                    outcome: Result<crate::host::Reply, CallError>,
                    owed: Owed<S>,
                ) {
                    let reply = encoded::<S>(outcome);
                    let Self { peer, id, header, .. } = *self;
                    let frame = answer_frame::<S>(header, id, reply);
                    let answer = (peer, frame, owed);
                    let sent = try_spawn_with(silo, answer, |(peer, frame, owed)| {
                        send_frame(silo, peer, frame, Sink::owing(owed))
                    });
                    if let Err((peer, frame, owed)) = sent {
                        respond(silo, peer, frame, owed);
                    }
                }

                fn continuation(&self, _: &'static S) -> Option<Continuation<BufferOf<S>>> {
                    None
                }

                fn caller(&self) -> Option<(PeerOf<S>, u64)> {
                    Some((self.peer.clone(), self.id))
                }

                fn ends(&self) -> Option<Duration> {
                    self.ends
                }
            }

            /// Deliver a request, outcome or topic item for a grain of `I`
            /// that arrived from `peer`, or that this silo retries, as
            /// `attempt` says. Once a drain is known to leave its grain
            /// without a host, a retried frame waits for one until its
            /// deadline. While this silo is fenced, a frame
            /// from a peer is declined with how long until its claims lapse,
            /// and any other waits for them to lapse, until its deadline.
            /// A frame whose grain this silo remembers on the silo it came
            /// from is not sent back there: this silo distrusts that
            /// location and asks again where the grain lives. A frame whose
            /// grain lives on a third silo is sent on, and the peer hears
            /// before it leaves that this silo answers for it. A call from a
            /// peer whose grain has no room is declined as
            /// [full](crate::Declined::Full), at once or, if it is offered, once
            /// its leave ended, and any other frame as
            /// [`Busy`](crate::Declined::Busy) once its deadline passed, both
            /// unanswered: that peer tells whoever waits for the outcome what
            /// became of it. A call this silo handed itself waits for room
            /// until its deadline. An outcome
            /// for a grain retiring from this silo as it drains, which
            /// cannot cross again as a request, waits for the activation to
            /// end and is sent on as it came. A frame for a stateless grain that
            /// comes straight from its sender goes to another silo that hosts it
            /// as soon as this one drains. A call held for another silo is
            /// given up in time for its caller to hear of it. The silo's drains wait for
            /// all of this, and for the reply it leads to, through `passage`.
            fn inbound<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                attempt: Attempt,
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    let header = frame.header;
                    let origin = frame.peer.clone().unwrap_or_else(|| peer.clone());
                    let times = Times::of(silo, &header, &origin, attempt.again());
                    let deadline = times.deadline;
                    let sink = sink_of::<S>(silo, &frame, &origin, passage.held.clone());
                    let mut entering = passage.entering;
                    let Some((mut key, request)) = decoded::<I, S>(silo, &frame) else {
                        return give_up(silo, (header, &origin), Loss::Undecodable, sink, receipt);
                    };
                    #[cfg(feature = "tracing")]
                    let name = <<S as Route<I>>::Implements as DecodeMail<CodecOf<S>>>::message_name(header.message);
                    let until = delivery::until(silo, times.leaves_by());
                    let (waits, call) = (attempt.again() || receipt.awaited().is_none(), matches!(header.kind, Kind::Call(_)));
                    let declines = !waits && call;
                    let hasty = declines && times.leave.is_none() && silo.network().is_none_or(|network| network.me != peer);
                    let (mut fresh, mut drained) = (header.hops > 0 || attempt.again(), attempt.drained());
                    let mut value = (request, sink);
                    loop {
                        #[cfg(feature = "tracing")]
                        let cause = crate::trace::Cause::frame(&header, &origin, name);
                        let delivered = delivery::deliver_to::<I, S, _, _>(
                            silo,
                            crate::cluster::routed::<I, S>,
                            key,
                            value,
                            times.waits_until(),
                            fresh,
                            matches!(header.kind, Kind::Send | Kind::Call(_)),
                            !fresh && super::may_send_on(silo, &origin),
                            if hasty { crate::delivery::Patience::Hasty } else { crate::delivery::Patience::Refuse },
                            &mut drained,
                            move |key, (request, sink)| {
                                let envelope: Envelope<I, S, crate::host::Mail<I, S>> = Envelope::new(key, request, sink, deadline);
                                #[cfg(feature = "tracing")]
                                let envelope = envelope.because(cause);
                                envelope
                            },
                        )
                        .await;
                        let Err(refusal) = delivered else {
                            return took(receipt);
                        };
                        drop(matches!(refusal, delivery::Refusal::Remote(..)).then(|| entering.take()));
                        (key, value) = match refusal {
                            delivery::Refusal::Remote(holder, at, (request, sink)) if attempt.again() => {
                                match transmit_to::<I, S>(silo, (holder, at.clone()), frame.clone(), times, &mut None).await {
                                    Handed::Taken => {
                                        sink.release();
                                        return took(receipt);
                                    }
                                    Handed::Unconfirmed => {
                                        return give_up(silo, (header, &origin), Loss::Lost, sink, receipt);
                                    }
                                    Handed::Busy | Handed::Refused => {}
                                }
                                if !crate::delivery::wait_out(silo, Duration::ZERO, until).await {
                                    return give_up(silo, (header, &origin), Loss::Unreachable, sink, receipt);
                                }
                                (at, (request, sink))
                            }
                            delivery::Refusal::Remote(holder, at, value) if !fresh && holder == origin => (at, value),
                            delivery::Refusal::Remote(holder, _, (_, sink))
                                if header.kind == Kind::Send && header.hops > 0 && holder == peer =>
                            {
                                return give_up(silo, (header, &origin), Loss::Lost, sink, receipt);
                            }
                            delivery::Refusal::Remote(holder, at, (_, sink)) => {
                                let receipt = answers_for(receipt);
                                if let Err(loss) = forward::<I, S>(silo, origin.clone(), (holder, at), frame, times).await {
                                    return give_up(silo, (header, &origin), loss, sink, receipt);
                                }
                                sink.release();
                                return took(receipt);
                            }
                            delivery::Refusal::Fenced(lapse_in, _, (_, sink)) if !waits => {
                                sink.release();
                                return decline(receipt, crate::Declined::Fenced(lapse_in));
                            }
                            delivery::Refusal::Fenced(lapse_in, at, (request, sink)) => {
                                if !crate::delivery::wait_out(silo, lapse_in, until).await {
                                    return give_up(silo, (header, &origin), Loss::Fenced, sink, receipt);
                                }
                                (at, (request, sink))
                            }
                            delivery::Refusal::Full((_, sink)) if declines => {
                                sink.release();
                                return decline(receipt, crate::Declined::Full);
                            }
                            delivery::Refusal::Refused((_, sink)) | delivery::Refusal::Full((_, sink)) | delivery::Refusal::Ended((_, sink)) if receipt.awaited().is_some() && (declines || !call) => {
                                sink.release();
                                return decline(receipt, crate::Declined::Busy);
                            }
                            delivery::Refusal::Refused((_, sink)) | delivery::Refusal::Full((_, sink)) | delivery::Refusal::Ended((_, sink)) => {
                                return give_up(silo, (header, &origin), Loss::Refused, sink, receipt);
                            }
                        };
                        fresh = true;
                    }
                })
            }

            /// Where the outcome of the request in `frame` from `origin`
            /// goes: back to a caller awaiting it, to the grain its
            /// continuation names, or nowhere. The silo's drains wait for
            /// it through `held`.
            fn sink_of<S>(
                silo: &'static S,
                frame: &Frame<BufferOf<S>, PeerOf<S>>,
                origin: &PeerOf<S>,
                held: Hold<S>,
            ) -> Sink<S>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                let header = frame.header;
                match (header.kind, frame.continuation.clone()) {
                    (Kind::Call(id), _) => Sink::wire(silo, answer::<S>(silo, origin.clone(), id, header), held),
                    (Kind::Send, Some(continuation)) => {
                        Sink::wire(silo, Box::new(Reporting::<S> { continuation, trace: header.trace }), held)
                    }
                    (
                        Kind::Send
                        | Kind::Reply(_)
                        | Kind::NoReply(..)
                        | Kind::Outcome
                        | Kind::NoOutcome(_)
                        | Kind::Moved,
                        _,
                    ) => Sink::ignore(),
                }
            }

            /// The key and the request of `frame`, for a grain of `I`, as
            /// the silo's codec reads them; `None` when it cannot.
            fn decoded<I, S>(
                silo: &'static S,
                frame: &Frame<BufferOf<S>, PeerOf<S>>,
            ) -> Option<(I::Key, crate::host::Mail<I, S>)>
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>>,
                CodecOf<S>: Decode<I::Key>,
            {
                let header = frame.header;
                let codec = &silo.network()?.codec;
                let key = codec.decode(frame.key.as_ref()).ok()?;
                let payload = frame.payload.as_ref();
                let to = frame.continuation.as_ref();
                let request = match (header.kind, to) {
                    (Kind::Send | Kind::Call(_), _) => {
                        <S as Route<I>>::Implements::decode_mail(codec, header.message, payload)
                            .map(<S as Route<I>>::mail)
                    }
                    (Kind::Outcome, Some(to)) => {
                        I::decode_outcome(codec, header.message, to.context.as_ref(), Ok(payload))
                            .map(crate::host::Mail::<I, S>::from)
                    }
                    (Kind::NoOutcome(error), Some(to)) => {
                        I::decode_outcome(codec, header.message, to.context.as_ref(), Err(error))
                            .map(crate::host::Mail::<I, S>::from)
                    }
                    (
                        Kind::Outcome
                        | Kind::NoOutcome(_)
                        | Kind::Reply(_)
                        | Kind::NoReply(..)
                        | Kind::Moved,
                        _,
                    ) => return None,
                };
                Some((key, request.ok()?))
            }

            /// Which grains of `I` silo `S` advertises it may host.
            fn eligible<I, S>(
                silo: &'static S,
                codec: &CodecOf<S>,
                size: crate::cluster::FrameSize,
            ) -> Vec<teatro::system::Eligible<BufferOf<S>>>
            where
                I: GrainInterface<Placement: Placed<S, I>>,
                S: Silo,
            {
                <I::Placement as Placed<S, I>>::eligible(silo, codec, size)
            }

            /// Start `task` on the binding, or hand it to the silo's
            /// spawner, which waits for room, while the binding has none.
            /// The ingress never waits for room itself: it reads the replies
            /// other tasks wait for. `false` when the spawner had no room
            /// either.
            fn start<S>(silo: &'static S, task: $task) -> bool
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
            {
                match silo.binding().$method(task) {
                    Ok(()) => true,
                    Err(task) => spawn_detached(silo, task),
                }
            }

            /// [`inbound`], for a frame of a kind that a drain
            /// [shut](Attempt::Shut) the silo to: one for a grain that this silo
            /// pins, pools or hosts stateless is declined as if no silo hosted
            /// the grain, because of the drain, so that its sender looks for
            /// another silo that does.
            fn shut_out<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                attempt: Attempt,
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    let kept = {
                        let key = silo.network().and_then(|network| network.codec.decode(frame.key.as_ref()).ok());
                        let host = crate::cluster::routed::<I, S>(silo);
                        key.is_some_and(|key| host.is_some_and(|host| host.keeps(silo, &key)))
                    };
                    if kept {
                        return decline(receipt, crate::Declined::Fenced(Duration::ZERO));
                    }
                    inbound::<I, S>(silo, peer, frame, receipt, attempt, passage).await;
                })
            }

            /// [`inbound`], for a frame this silo retries, which waits first,
            /// as `attempt` says: once its time ran out by then, it is given
            /// up.
            fn again<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                attempt: Attempt,
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    let header = frame.header;
                    let origin = frame.peer.clone().unwrap_or_else(|| peer.clone());
                    let times = Times::of(silo, &header, &origin, attempt.again());
                    if let Err(loss) = rest(silo, attempt, times.leaves_by()).await {
                        let continuation = frame.continuation.filter(|_| header.kind == Kind::Send);
                        abandon(silo, header, origin, continuation, loss, passage.held).await;
                        return gave_up(receipt);
                    }
                    times.stamp(silo.binding().now(), &mut frame.header);
                    inbound::<I, S>(silo, peer, frame, receipt, attempt, passage).await;
                })
            }

            /// Hand the attempt in `frame`, which `peer` sent, to its grain of
            /// `I`, and answer how far the grain got. The peer hears at once that
            /// the frame arrived, so that a grain without room holds up none of
            /// its others. One whose grain lives elsewhere is not sent on: `peer`
            /// hears where the grain is, and that no answer will come. The silo's
            /// drains wait for all of this through `passage`, but not for a fence
            /// to lapse or for a silo that hosts the grain.
            fn attempted<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    let header = frame.header;
                    let origin = frame.peer.clone().unwrap_or(peer);
                    let sink = sink_of::<S>(silo, &frame, &origin, passage.held);
                    let receipt = answers_for(receipt);
                    let decoded = silo.network().and_then(|network| {
                        let key = network.codec.decode(frame.key.as_ref()).ok()?;
                        let attempt = teatro::system::Attempt::from_bytes(frame.payload.as_ref())?;
                        Some((key, crate::attempt::decode::<I, S, _>(silo, &attempt)))
                    });
                    let Some((key, decoded)) = decoded else {
                        return give_up(silo, (header, &origin), Loss::Undecodable, sink, receipt);
                    };
                    let asker = Some(origin.clone());
                    let patience = crate::delivery::Patience::Refuse;
                    let offered = crate::attempt::$flavor::offer::<I, S>(silo, key, decoded, asker, patience).await;
                    let progress = match offered {
                        Offered::Queued(answer) => crate::attempt::answered::<S>(answer).await,
                        Offered::Answered(progress) => Some(progress),
                        Offered::Elsewhere(holder) => {
                            let empty = BufferOf::<S>::from(Vec::new());
                            let notice = Frame::moved(header, frame.key, empty, holder);
                            let _spawner_full = spawn_detached(silo, send_frame(silo, origin, notice, Sink::nobody()));
                            None
                        }
                        Offered::Unknown => None,
                    };
                    took(receipt);
                    match progress {
                        Some(progress) => {
                            let progress = BufferOf::<S>::from(progress.to_bytes());
                            sink.complete(Ok(crate::host::Reply(Box::new(Encoded(progress)))));
                        }
                        None => sink.fail(CallError::NoReply),
                    }
                })
            }

            /// Start the task delivering a request, outcome or topic item
            /// for a grain of `I` that arrived from `peer`.
            fn received<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                attempt: Attempt,
                passage: Passage<S>,
            ) -> bool
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                if frame.header.is_attempt() && matches!(frame.header.kind, Kind::Call(_)) {
                    return start(silo, attempted::<I, S>(silo, peer, frame, receipt, passage));
                }
                let deliver = match attempt {
                    Attempt::First => inbound::<I, S>,
                    Attempt::Shut => shut_out::<I, S>,
                    Attempt::Again { .. } => again::<I, S>,
                    Attempt::Allowed { .. } => allowed::<I, S>,
                };
                start(silo, deliver(silo, peer, frame, receipt, attempt, passage))
            }

            /// Serve the grains of `I` this silo hosts to other silos, once
            /// it joins a cluster: requests for them that links receive are
            /// decoded and delivered, and the silo advertises the grains of
            /// `I` that `eligibility` names.
            fn serve<I, S>(boot: &mut Boot<S>, eligibility: crate::cluster::Eligibility<S>)
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                boot.serve(Served {
                    interface: Fingerprint::interface::<I>(),
                    version: I::VERSION,
                    inbound: received::<I, S>,
                    eligibility,
                });
            }

            impl<S, I> Serves<S, I, $task> for Anywhere
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash, Placement: Placed<S, I>>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>> + EncodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                fn activated(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, eligible::<I, S>);
                }

                fn pinned(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, held::<I, S>);
                }

                fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>> {
                    Some(crate::cluster::hand_over::<I, S>)
                }
            }

            impl<S, I> Serves<S, I, $task> for Worker
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash, Placement: Placed<S, I>>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>> + EncodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                fn activated(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, eligible::<I, S>);
                }

                fn pinned(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, held::<I, S>);
                }

                fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>> {
                    Some(crate::cluster::hand_over::<I, S>)
                }
            }

            impl<S, I, C> Serves<S, I, $task> for NextTo<C>
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash, Placement: Placed<S, I>>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>> + EncodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                fn activated(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, eligible::<I, S>);
                }

                fn pinned(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, held::<I, S>);
                }

                fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>> {
                    Some(crate::cluster::hand_over::<I, S>)
                }
            }

            impl<S, I, J> Serves<S, I, $task> for SameAs<J>
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash, Placement: Placed<S, I>>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>> + EncodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Encode<I::Key> + Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                fn activated(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, eligible::<I, S>);
                }

                fn pinned(boot: &mut Boot<S>) {
                    serve::<I, S>(boot, held::<I, S>);
                }

                fn handover() -> Option<crate::cluster::Handover<I, S, crate::host::Mail<I, S>>> {
                    Some(crate::cluster::hand_over::<I, S>)
                }
            }

            /// Join a cluster as `joining` describes: starts the silo's
            /// calls and ingress grains, and advertises the grains it
            /// hosts once the silo starts. Every grain the silo hosts whose
            /// placement lets it live on another silo is served to other
            /// silos, as [`Serves`] tells, whichever order the silo hosts
            /// them and joins in.
            pub fn network<S>(boot: &mut Boot<S>, joining: Joining<S>) -> Network<S>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                $($bounds)*
                $($network)*
            {
                let Joining { me, codec, seed, config, links, directory } = joining;
                let (landing, places, freed) = crate::cluster::Landing::open(Capacity::Unbounded);
                let (allow, allowed) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let queues = Queues::new(config.offers, config.refusal_margin, allow, landing.turns(), freed);
                let calls = crate::$flavor::pin_all(
                    boot,
                    HostConfig::builder().mailbox(config.calls_mailbox).build(),
                    Calls::<S>::new(config.pending_calls.limit(), config.in_flight.limit(), places, queues),
                );
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.ingress_mailbox);
                let (aside, own) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (overflow, overflowed) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let ingress = Host::pinned(HashMap::new(), Some(mailbox));
                let (withdraw, withdrawn) = ChannelsOf::<S>::channel(Capacity::ONE);
                let (leave, left) = ChannelsOf::<S>::channel(Capacity::ONE);
                let (window, windows) = ChannelsOf::<S>::channel(Capacity::ONE);
                let (alarm, alarms) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (outlasted, outlasting) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (begin, began) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (retire, retired) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let shutting = super::shutting(boot);
                boot.on_fence(alarmed::<S>);
                let (lease, renew_every) = (config.lease, config.renew_every);
                boot.join(move |silo, hooks| {
                    crate::cluster::ingress::warn_of_short_timeout(silo, renew_every);
                    let Hooks { reached, fences, served } = hooks;
                    let membership = Membership {
                        adverts: served
                            .iter()
                            .map(|served| (served.interface, served.version, served.eligibility))
                            .collect(),
                        lease,
                        renew_every,
                    };
                    let grain = Ingress::<S, $task> {
                        inbound: served
                            .into_iter()
                            .map(|served| (served.interface, served.inbound))
                            .collect(),
                        reached: reached.into_iter().collect(),
                        tasks: PhantomData,
                    };
                    let ingress: $task = Box::pin(fatal("the ingress", grain.run(silo, Requests::new([inbox, own, overflowed, allowed], began, retired, shutting))));
                    silo.binding().$method(ingress).map_err(|_task| Refused)?;
                    let renewing: $task = Box::pin(fatal("the lease renewal", membership.run(silo, fences, (alarms, outlasting), withdrawn, (left, windows))));
                    silo.binding().$method(renewing).map_err(|_task| Refused)
                });
                boot.on_drain(move |_| steer::<S>(withdraw.clone()));
                let landed_retire = retire.clone();
                boot.on_replied(move |silo, until: Option<Duration>| {
                    let (told, lost) = ChannelsOf::<S>::channel(Capacity::ONE);
                    let _ingress_gone = ChannelsOf::<S>::try_send(&begin, told);
                    let replied = replied(silo, retire.clone(), lost, until);
                    async move {
                        let cut_short = !replied.await;
                        Drained { cut_short, ..Drained::default() }
                    }
                });
                boot.on_landed(move |silo, until: Option<Duration>| {
                    let retire = landed_retire.clone();
                    async move {
                        let cut_short = !landed(silo, retire, until).await;
                        Drained { cut_short, ..Drained::default() }
                    }
                });
                boot.on_left(move |_, until: Option<Duration>| {
                    if let Some(until) = until {
                        let _membership_gone = ChannelsOf::<S>::try_send(&window, until);
                    }
                    let left = steer::<S>(leave.clone());
                    async move {
                        left.await;
                        Drained::default()
                    }
                });
                Network {
                    me,
                    codec,
                    seed,
                    frame_limit: config.frame_limit,
                    max_forwards: config.max_forwards,
                    fence_margin: config.fence_margin,
                    fenced_retry: config.fenced_retry,
                    refusal_margin: config.refusal_margin,
                    alarm,
                    outlasted,
                    links,
                    directory,
                    calls,
                    landing,
                    ingress,
                    aside,
                    overflow,
                }
            }

            /// Send `msg` to the silo's directory and wait for its reply. No
            /// span records it: most are advertisements, renewed for as long
            /// as the silo runs.
            async fn ask_directory<S, M>(silo: &'static S, msg: M) -> Option<M::Reply>
            where
                S: Silo,
                M: teatro::Message<Reply: Send> $($send)*,
                <teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
                $($bounds)*
            {
                ask_directory_by(silo, msg, None).await
            }

            /// [`ask_directory`], waiting until `by` at most, if given.
            async fn ask_directory_by<S, M>(silo: &'static S, msg: M, by: Option<Duration>) -> Option<M::Reply>
            where
                S: Silo,
                M: teatro::Message<Reply: Send> $($send)*,
                <teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
                $($bounds)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                delivery::to_pinned(silo, crate::cluster::directory::<S>, (), msg, by, |key, msg| {
                    Envelope::new(key, msg.into(), Sink::awaiting(sender), None)
                })
                .await
                .ok()?;
                let until = delivery::until(silo, by);
                crate::context::Awaiting::<S, M::Reply>::ending(silo, receiver, until).reply().await.ok()
            }

            /// How the directory answered a renewal, if it did.
            type Renewed = Option<Result<Term, Superseded>>;

            /// Renew the silo's lease for `lease`, and hand back which
            /// lease the directory answered that the silo holds, if it did.
            async fn renew<S>(silo: &'static S, lease: Duration) -> Renewed
            where
                S: Silo,
                $($bounds)*
            {
                ask_directory(silo, Renew { lease }).await
            }

            /// Advertise one served interface as `hosting` says, for every key
            /// the silo may host at once, and wait until the directory answered
            /// or did not.
            async fn advertise<S>(
                silo: &'static S,
                (interface, version, eligibility): Advert<S>,
                hosting: Hosting,
            )
            where
                S: Silo,
                $($bounds)*
            {
                let eligible = silo
                    .network()
                    .map(|network| eligibility(silo, &network.codec, network.frame(silo)))
                    .unwrap_or_default();
                let asked = eligible
                    .into_iter()
                    .map(|eligible| ask_directory(silo, Advertise { interface, version, eligible, hosting }));
                let _asked_again_later = join_all(asked).await;
            }

            /// [`advertise`], telling which of the silo's advertisements it
            /// was.
            async fn advertised<S>(
                silo: &'static S,
                at: usize,
                advert: Advert<S>,
                hosting: Hosting,
            ) -> usize
            where
                S: Silo,
                $($bounds)*
            {
                advertise(silo, advert, hosting).await;
                at
            }

            /// Tell the silo's [`Membership`] to move on through `steer`,
            /// and wait until it did.
            async fn steer<S: Silo>(steer: crate::host::Stopper<S>) {
                let (done, finished) = ChannelsOf::<S>::channel(Capacity::ONE);
                if ChannelsOf::<S>::try_send(&steer, done).is_ok() {
                    crate::host::finished::<S>(finished).await;
                }
            }

            /// Wait until every request the silo's ingress took in by now
            /// was handed on, and its reply left, for the response timeout
            /// and until `until` at most; whether they all did, with no
            /// reply reported on `lost`.
            async fn replied<S: Silo>(
                silo: &'static S,
                retire: crate::host::Stopper<S>,
                mut lost: crate::host::Finished<S>,
                until: Option<Duration>,
            ) -> bool {
                let left = delivery::until(silo, until).saturating_sub(silo.binding().now());
                let lapsed = pin!(silo.binding().sleep(left));
                matches!(select(pin!(steer::<S>(retire)), lapsed).await, Either::Left(_))
                    && ChannelsOf::<S>::try_recv(&mut lost).is_none()
            }

            /// Wait until every one-way request or outcome that links carry was
            /// taken by its peer, what came back of it was told as lost or, to be
            /// sent again, handed on by the silo's ingress: by `until`, or,
            /// without it, within the response timeout. Whether all that
            /// happened, which it did not when the calls grain gave no answer. A
            /// request that comes back takes to the air again, so it asks until
            /// nothing more did.
            async fn landed<S>(
                silo: &'static S,
                retire: crate::host::Stopper<S>,
                until: Option<Duration>,
            ) -> bool
            where
                S: Silo,
                $($bounds)*
            {
                let left = until.map_or(silo.config().response_timeout, |until| {
                    until.saturating_sub(silo.binding().now())
                });
                let landing = pin!(async {
                    let mut before = sounded(silo).await?;
                    loop {
                        steer::<S>(retire.clone()).await;
                        let returned = sounded(silo).await?;
                        if returned == before {
                            return Some(());
                        }
                        before = returned;
                    }
                });
                let lapsed = pin!(silo.binding().sleep(left));
                matches!(select(landing, lapsed).await, Either::Left((Some(()), _)))
            }

            /// How many requests came back to the ingress so far, once nothing
            /// that is on its way now is; `None` when the calls grain is gone or does not
            /// answer.
            async fn sounded<S>(silo: &'static S) -> Option<usize>
            where
                S: Silo,
                $($bounds)*
            {
                let (told, mut tells) = ChannelsOf::<S>::channel(Capacity::ONE);
                let asked = delivery::to_pinned(
                    silo,
                    crate::cluster::calls::<S>,
                    (),
                    crate::cluster::Sound::<S> { told },
                    None,
                    |key, msg| Envelope::internal(key, msg.into()),
                );
                asked.await.ok()?;
                ChannelsOf::<S>::recv(&mut tells).await
            }

            /// What the answer to a renewal means for the silo's lease.
            #[derive(Debug, Clone, Copy, PartialEq, Eq)]
            enum Renewal {
                /// The lease the silo knew was renewed.
                Confirmed,
                /// The renewal went unanswered.
                Unconfirmed,
                /// The silo holds another lease than the one it knew,
                /// which lapsed.
                Lapsed,
                /// The silo holds no lease, and gets none while a later run
                /// of its name lives.
                Superseded,
            }

            impl Renewal {
                /// What `answer` means for a silo that knew the lease
                /// `known`, which becomes the one answered, if one was.
                fn of(answer: Renewed, known: &mut Term) -> Self {
                    match answer {
                        Some(Ok(held)) if core::mem::replace(known, held) == held => Self::Confirmed,
                        Some(Ok(_)) => Self::Lapsed,
                        Some(Err(Superseded)) => Self::Superseded,
                        None => Self::Unconfirmed,
                    }
                }
            }

            /// Keeps a silo's lease and advertisements alive in the
            /// directory.
            struct Membership<S: Silo> {
                adverts: Vec<Advert<S>>,
                lease: Duration,
                renew_every: Duration,
            }

            /// What a [`Membership`] hears while it runs.
            enum News<S: Silo> {
                /// The directory answered which lease the silo holds, or did
                /// not.
                Renewed(Renewed),
                /// The directory answered one of the advertisements, or did
                /// not.
                Advertised(usize),
                /// The next renewal is due.
                Due,
                /// The lease was not confirmed for a whole lease.
                Expired,
                /// The silo's drain moved on.
                Moved(Phase<S>),
            }

            /// How far a draining silo got, as its [`Membership`] learns it.
            enum Phase<S: Silo> {
                /// The drain started: no grain may be placed on the silo any
                /// more.
                Draining(crate::host::Done<S>),
                /// Every activation retired: the silo holds nothing any more.
                Drained(crate::host::Done<S>),
            }

            /// Tell every activator of the silo's virtual grains how the
            /// silo's lease stands.
            fn fence<S: Silo>(silo: &'static S, fences: &[crate::host::Fence<S>], standing: Standing) {
                for fence in fences {
                    fence(silo, standing);
                }
            }

            /// Whether the silo was fenced since `alarms` were last heard.
            fn heard<S: Silo>(alarms: &mut crate::host::Finished<S>) -> bool {
                let mut fenced = false;
                while ChannelsOf::<S>::try_recv(alarms).is_some() {
                    fenced = true;
                }
                fenced
            }

            /// Tell every activator what the answer to a renewal means for
            /// the silo's lease, and hand back whether the silo is still
            /// fenced. `fenced` tells whether it was as the renewal was
            /// asked, and `alarms` of fences since, which it cannot lift.
            /// Going by the order they came in, not by the clock, keeps a
            /// fence and a renewal within one tick apart. Told again that it
            /// was superseded, the silo stays as it is: of several fences, the
            /// earliest lapse counts.
            fn judge<S: Silo>(
                silo: &'static S,
                fences: &[crate::host::Fence<S>],
                renewal: Renewal,
                fenced: bool,
                alarms: &mut crate::host::Finished<S>,
            ) -> bool {
                let since = heard::<S>(alarms);
                match renewal {
                    Renewal::Lapsed => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(target: crate::trace::CLUSTER, "silo fenced: its lease lapsed");
                        fence(silo, fences, Standing::Fenced(silo.binding().now()));
                        fence(silo, fences, Standing::Renewed);
                        let _lifted = heard::<S>(alarms);
                        false
                    }
                    Renewal::Confirmed if fenced && !since => {
                        #[cfg(feature = "tracing")]
                        tracing::info!(target: crate::trace::CLUSTER, "silo fence lifted: its lease was renewed");
                        fence(silo, fences, Standing::Renewed);
                        false
                    }
                    Renewal::Superseded => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(target: crate::trace::CLUSTER, "silo fenced: a later run took its name");
                        fence(silo, fences, Standing::Fenced(silo.binding().now()));
                        true
                    }
                    Renewal::Confirmed => since,
                    Renewal::Unconfirmed => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            target: crate::trace::CLUSTER,
                            "lease not confirmed by the directory"
                        );
                        fenced || since
                    }
                }
            }

            /// Tell the silo's membership when the silo was fenced, from
            /// wherever the fence came.
            fn alarmed<S: Silo>(silo: &'static S, standing: Standing) {
                if let (Standing::Fenced(_), Some(network)) = (standing, silo.network()) {
                    let _membership_gone = ChannelsOf::<S>::try_send(&network.alarm, ());
                }
            }

            impl<S: Silo> Membership<S> {
                /// End the lease, as a drained silo does, asking again
                /// while the directory does not answer, for one lease at
                /// most. The drain waits on `done` until the directory
                /// answered, or until `until`, the end of its window, once
                /// the first request went unanswered; the silo keeps asking
                /// meanwhile.
                async fn end(&self, silo: &'static S, done: crate::host::Done<S>, until: Option<Duration>)
                where
                    $($bounds)*
                {
                    let started = silo.binding().now();
                    let mut done = Some(done);
                    while ask_directory(silo, Leave).await.is_none()
                        && silo.binding().now().saturating_sub(started) < self.lease
                    {
                        let now = silo.binding().now();
                        let pause = match until {
                            Some(until) if now >= until => {
                                done = None;
                                self.renew_every
                            }
                            Some(until) if done.is_some() => self.renew_every.min(until.saturating_sub(now)),
                            Some(_) | None => self.renew_every,
                        };
                        silo.binding().sleep(pause).await;
                    }
                    drop(done);
                }

                /// Let the lease lapse, last confirmed at `confirmed`, as
                /// activations outlasted the window of the drain waiting on
                /// `done`: their claims keep other silos from running their
                /// grains meanwhile. The activations are fenced first, as
                /// what follows may hang and nothing renews the lease any
                /// more; the drain, whose window passed, waits for no answer
                /// of the directory. The drain is over, so the silo withdraws
                /// what it advertises, once, which spares senders a wait: what
                /// that misses goes with the lease.
                async fn outlast(
                    &self,
                    silo: &'static S,
                    fences: &[crate::host::Fence<S>],
                    done: crate::host::Done<S>,
                    confirmed: Duration,
                ) where
                    $($bounds)*
                {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(
                        target: crate::trace::CLUSTER,
                        "silo fenced: its drain ended while activations ran"
                    );
                    fence(silo, fences, Standing::Fenced(self.lapse(confirmed)));
                    drop(done);
                    for &advert in &self.adverts {
                        let _lapses_otherwise = advertise(silo, advert, Hosting::Withdrawn).await;
                    }
                }

                /// The instant the directory lets the silo's claims lapse at
                /// the earliest, when it last confirmed the lease renewed
                /// at `confirmed`: it keeps them for the renewal period past
                /// the lease.
                fn lapse(&self, confirmed: Duration) -> Duration {
                    confirmed.saturating_add(self.lease).saturating_add(self.renew_every)
                }

                /// How long the silo may still serve when its lease was last
                /// confirmed at `confirmed`.
                fn unconfirmed(&self, silo: &S, confirmed: Duration) -> Duration {
                    confirmed
                        .saturating_add(self.lease)
                        .saturating_sub(silo.binding().now())
                }

                /// Fence the silo, whose lease was last confirmed at
                /// `confirmed` and not for a whole lease since.
                fn expire(&self, silo: &'static S, fences: &[crate::host::Fence<S>], confirmed: Duration) {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(
                        target: crate::trace::CLUSTER,
                        "silo fenced: its lease was not renewed in time"
                    );
                    fence(silo, fences, Standing::Fenced(self.lapse(confirmed)));
                }

                /// Keep the lease and the advertisements until the silo
                /// drained, as [`attend`](Self::attend) does, then drop what
                /// the directory did not answer yet and end the lease, or
                /// [let it lapse](Self::outlast) when `outlasting` tells that
                /// activations still ran as a drain's window passed.
                /// Dropped requests that still reach the directory do no
                /// harm: what they renew or advertise goes with the lease,
                /// and the directory refuses the silo once it left. One that
                /// renews a lease left to lapse only makes it last longer.
                async fn run(
                    self,
                    silo: &'static S,
                    fences: Vec<crate::host::Fence<S>>,
                    (mut alarms, mut outlasting): (crate::host::Finished<S>, crate::host::Finished<S>),
                    mut withdrawn: crate::host::Stop<S>,
                    (mut left, mut windows): (crate::host::Stop<S>, crate::host::DeadlineReceiver<S>),
                ) where
                    $($bounds)*
                {
                    let (done, confirmed) = self
                        .attend(silo, &fences, &mut alarms, &mut withdrawn, &mut left)
                        .await;
                    if ChannelsOf::<S>::try_recv(&mut outlasting).is_some() {
                        drop((withdrawn, left));
                        return self.outlast(silo, &fences, done, confirmed).await;
                    }
                    let until = ChannelsOf::<S>::try_recv(&mut windows);
                    self.end(silo, done, until).await;
                }

                /// Renew the lease every `renew_every`, until `left` tells
                /// that the silo drained, whatever the directory still has
                /// to answer. Once the lease was not confirmed for a whole
                /// lease, another silo may claim this silo's grains once the
                /// directory lets its claims lapse, so it fences its
                /// activations, which stop serving before then. When the
                /// directory names another lease than the one the silo knew,
                /// that one lapsed, and the claims are gone already: the silo
                /// fences its activations at once, and claims afresh under
                /// the lease the directory granted it.
                /// Renewing again lifts a fence, wherever it came from, once
                /// a renewal asked after it was confirmed: a renewal due as
                /// the lease ends is asked after that fence, and lifts it.
                ///
                /// When the directory says that a later run of the silo's
                /// name superseded it, the claims are gone as well, but there
                /// is no lease to claim under: the silo fences at once and
                /// goes on renewing. A lease granted once the later run is
                /// gone is another one, and lifts the fence as after a lapse.
                ///
                /// As each renewal ends, the silo advertises, all at once
                /// and beside the renewals that follow: an advertisement
                /// left unanswered holds up neither those nor the others,
                /// and is asked for again only once the directory answered
                /// it or the response timeout passed. After a lapse every
                /// advertisement is asked for again at once, as the
                /// directory dropped them with the lease; one it had yet to
                /// answer, as soon as it did.
                ///
                /// As `withdrawn` tells that the silo drains, it asks for no
                /// advertisement any more and waits for those under way, as
                /// one dropped could reach the directory after the next. It
                /// then advertises the same as [`Hosting::Draining`], which
                /// takes the place of what it advertised before in one write,
                /// so a lookup finds the silo as one or the other. What went
                /// unanswered is asked for again after the next renewal, but
                /// the drain waits only until the silo tried each once. Handed
                /// back with what waits on `left` is when the lease was last
                /// confirmed.
                async fn attend(
                    &self,
                    silo: &'static S,
                    fences: &[crate::host::Fence<S>],
                    alarms: &mut crate::host::Finished<S>,
                    withdrawn: &mut crate::host::Stop<S>,
                    left: &mut crate::host::Stop<S>,
                ) -> (crate::host::Done<S>, Duration)
                where
                    $($bounds)*
                {
                    let mut adverts = Adverts::<S>::new(&self.adverts, Hosting::Open);
                    let mut confirmed = silo.binding().now();
                    let mut asked = confirmed;
                    let mut fenced = false;
                    let mut term = Term::OPENING;
                    let mut draining = None::<crate::host::Done<S>>;
                    let mut advertising = FuturesUnordered::new();
                    let mut renewing = pin!(renew(silo, self.lease).fuse());
                    let mut due = pin!(Fuse::terminated());
                    let mut deadline = pin!(silo.binding().sleep(self.lease).fuse());
                    loop {
                        let retreated = draining.is_none();
                        let news = poll_fn(|cx| {
                            if let Poll::Ready(Some(done)) = ChannelsOf::<S>::poll_recv(left, cx) {
                                return Poll::Ready(News::<S>::Moved(Phase::Drained(done)));
                            }
                            if let Poll::Ready(answer) = renewing.as_mut().poll(cx) {
                                return Poll::Ready(News::Renewed(answer));
                            }
                            if let Poll::Ready(Some(at)) = advertising.poll_next_unpin(cx) {
                                return Poll::Ready(News::Advertised(at));
                            }
                            if retreated
                                && let Poll::Ready(Some(done)) = ChannelsOf::<S>::poll_recv(withdrawn, cx)
                            {
                                return Poll::Ready(News::Moved(Phase::Draining(done)));
                            }
                            if deadline.as_mut().poll(cx).is_ready() {
                                return Poll::Ready(News::Expired);
                            }
                            due.as_mut().poll(cx).map(|()| News::Due)
                        })
                        .await;
                        let mut ask = Vec::new();
                        match news {
                            News::Renewed(answer) => {
                                let renewal = Renewal::of(answer, &mut term);
                                fenced = judge(silo, fences, renewal, fenced, alarms);
                                if renewal == Renewal::Lapsed {
                                    adverts.lapse();
                                }
                                if matches!(renewal, Renewal::Confirmed | Renewal::Lapsed) {
                                    confirmed = asked;
                                    deadline.set(silo.binding().sleep(self.unconfirmed(silo, confirmed)).fuse());
                                }
                                let pause = if deadline.is_terminated() {
                                    self.renew_every
                                } else {
                                    self.renew_every.min(self.unconfirmed(silo, confirmed))
                                };
                                due.set(silo.binding().sleep(pause).fuse());
                                ask = adverts.ask();
                            }
                            News::Advertised(at) => ask.extend(adverts.answered(at)),
                            News::Due => {
                                fenced |= heard::<S>(alarms);
                                asked = silo.binding().now();
                                renewing.set(renew(silo, self.lease).fuse());
                            }
                            News::Expired => self.expire(silo, fences, confirmed),
                            News::Moved(Phase::Draining(done)) => {
                                draining = Some(done);
                                adverts.retire();
                            }
                            News::Moved(Phase::Drained(done)) => return (done, confirmed),
                        }
                        if adverts.retired() {
                            adverts = Adverts::new(&self.adverts, Hosting::Draining);
                            ask = adverts.ask();
                        }
                        advertising.extend(
                            ask.into_iter()
                                .map(|(at, advert)| advertised(silo, at, advert, adverts.hosting)),
                        );
                        if adverts.tried() {
                            draining = None;
                        }
                    }
                }
            }

            impl<S> Ingress<S, $task>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                $($bounds)*
            {
                /// File, deliver or refuse one frame from `from`, or one this
                /// silo retries, as `attempt` says, and tell `receipt` whether
                /// the silo took it. A request it cannot take from a peer is
                /// declined, so that its sender tells whoever waits. The answer
                /// to a call it retried and has no room for leaves from a task
                /// of the silo's spawner, or, while the spawner has no room,
                /// from the ingress itself, waiting for room at the link; one
                /// to a call of this silo is filed at once. The silo's drains
                /// wait for the frame through `passage`.
                async fn receive(
                    &self,
                    silo: &'static S,
                    from: PeerOf<S>,
                    frame: Frame<BufferOf<S>, PeerOf<S>>,
                    receipt: Sink<S>,
                    attempt: Attempt,
                    passage: Passage<S>,
                ) {
                    let held = passage.held.clone();
                    let answer = match frame.header.kind {
                        Kind::Reply(id) => Answer { id, reply: Ok(frame.payload) },
                        Kind::NoReply(id, error) => Answer { id, reply: Err(error) },
                        Kind::Send | Kind::Call(_) | Kind::Outcome | Kind::NoOutcome(_) => {
                            let header = frame.header;
                            let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                            let continuation = frame.continuation.clone();
                            let declining = receipt.awaited();
                            let (started, receipt) =
                                match (self.inbound.get(&header.interface), header.kind) {
                                    (Some(inbound), _) => (Some(inbound(silo, from, frame, receipt, attempt, passage)), None),
                                    (None, Kind::Send | Kind::Outcome | Kind::NoOutcome(_)) => {
                                        let relaying: $task = Box::pin(relay(silo, from, frame, receipt, attempt, held.clone()));
                                        (Some(start(silo, relaying)), None)
                                    }
                                    (None, Kind::Call(_)) if attempt.again() => {
                                        let relaying: $task = Box::pin(relay(silo, from, frame, receipt, attempt, held.clone()));
                                        (Some(start(silo, relaying)), None)
                                    }
                                    (
                                        None,
                                        Kind::Call(_)
                                        | Kind::Reply(_)
                                        | Kind::NoReply(..)
                                        | Kind::Moved,
                                    ) => (None, Some(receipt)),
                                };
                            let loss = if started.is_some() { Loss::Refused } else { Loss::Unserved };
                            if started == Some(true) {
                                return;
                            }
                            if matches!(attempt, Attempt::Allowed { .. }) {
                                drop(turn_of(silo, &header, &origin));
                            }
                            if loss == Loss::Unserved || declining.is_none() {
                                lose(silo, header, Some(origin.clone()), loss, None);
                            }
                            if let Some(sender) = declining {
                                return decline(Sink::<S>::awaiting(sender), crate::Declined::Busy);
                            }
                            let error = CallError::from(loss);
                            if let Some(receipt) = receipt {
                                took(receipt);
                            }
                            match (header.kind, continuation) {
                                (Kind::Call(id), _) if silo.network().is_some_and(|network| network.me == origin) => {
                                    file(silo, Answer { id, reply: Err(error) }).await;
                                }
                                (Kind::Call(id), _) => {
                                    let refusal = answer_frame::<S>(header, id, Err(error));
                                    let answering = send_frame(silo, origin, refusal, Sink::owing(Owed::to(held)));
                                    if let Err(answering) = try_spawn_detached(silo, answering) {
                                        answering.await;
                                    }
                                }
                                (Kind::Send, Some(continuation)) => {
                                    let none = outcome_frame::<S>(continuation, Err(error), header.trace);
                                    let _ingress_full = route_for(silo, none, Sink::owing(Owed::to(held)));
                                }
                                (
                                    Kind::Send
                                    | Kind::Reply(_)
                                    | Kind::NoReply(..)
                                    | Kind::Outcome
                                    | Kind::NoOutcome(_)
                                    | Kind::Moved,
                                    _,
                                ) => {}
                            }
                            return;
                        }
                        Kind::Moved => {
                            let reached = self.reached.get(&frame.header.interface);
                            if let (Some(relocate), Some(holder)) = (reached, frame.peer) {
                                let _spawner_full = relocate(silo, from, frame.key, holder);
                            }
                            took(receipt);
                            return;
                        }
                    };
                    took(receipt);
                    file(silo, answer).await;
                }
            }

            /// Wait for `work` and drive the `responding` sends meanwhile. A
            /// channel gives room to whoever waited longest, polled or not, so a
            /// send left alone would keep what `work` waits for behind it.
            async fn beside<W: Future>(responding: &mut FuturesUnordered<$task>, work: W) -> W::Output {
                let mut work = pin!(work);
                poll_fn(|cx| {
                    while !responding.is_empty() && responding.poll_next_unpin(cx).is_ready() {}
                    work.as_mut().poll(cx)
                })
                .await
            }

            impl<S> Ingress<S, $task>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                $($bounds)*
            {
                /// Keep the call that `retry` brings back, and have the calls
                /// grain decide when it leaves again. The silo's drains wait
                /// for it through `held`.
                async fn keep(
                    &self,
                    silo: &'static S,
                    keeping: &mut Keeping<S>,
                    retry: Retry<BufferOf<S>, PeerOf<S>>,
                    call: CallId<PeerOf<S>>,
                    held: Hold<S>,
                ) {
                    let Retry { from, mut frame, wait, loss, drained } = retry;
                    let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                    let offered = frame.header.leave.take().is_some();
                    let times = Times::of(silo, &frame.header, &origin, true);
                    let floor = silo.network().map_or(Duration::ZERO, |network| network.fenced_retry);
                    let to = Callee { interface: frame.header.interface, key: frame.key.clone() };
                    let back = GivenBack {
                        call: call.clone(),
                        to,
                        until: delivery::until(silo, times.leaves_by()),
                        rests: silo.binding().now().saturating_add(wait.max(floor)),
                        full: loss == Loss::Refused,
                        offered,
                    };
                    let kept = Kept { from, frame, times, loss, drained, held };
                    let _of_an_earlier_run = keeping.calls.insert(call.clone(), kept);
                    let calls = crate::cluster::calls::<S>;
                    let told = delivery::to_pinned(silo, calls, (), back, None, |key, back| {
                        Envelope::internal(key, back.into())
                    });
                    if told.await.is_err() {
                        if offered {
                            drop(Turn::of(silo, call.clone(), Duration::ZERO));
                        }
                        let _refused = self.allow(silo, keeping, Allow::End { call, expired: true }).await;
                    }
                }

                /// Do with the calls kept as the calls grain says, and wake it
                /// once that is done, as it may have found no room to say more.
                /// Hands back the answer to a call of another silo that is given
                /// up, to be sent there.
                async fn allow(
                    &self,
                    silo: &'static S,
                    keeping: &mut Keeping<S>,
                    word: Allow<PeerOf<S>>,
                ) -> Option<$task> {
                    crate::delivery::nudge(silo);
                    match word {
                        Allow::Wake(at) => keeping.wake_at(silo, at),
                        Allow::Leave { call, until, offered } => {
                            let turn = offered.then(|| Turn::of(silo, call.clone(), until));
                            let Kept { from, mut frame, times, drained, held, .. } = keeping.calls.remove(&call)?;
                            let times = Times { leave: turn.as_ref().map(|_| until), ..times };
                            times.stamp(silo.binding().now(), &mut frame.header);
                            if let Some(turn) = turn {
                                turn.hand();
                            }
                            let attempt = Attempt::Allowed { until, drained };
                            self.receive(silo, from, frame, Sink::ignore(), attempt, Passage { held, entering: None }).await;
                        }
                        Allow::End { call, expired } => {
                            let Kept { from, frame, loss, held, .. } = keeping.calls.remove(&call)?;
                            let own = call.origin.is_none();
                            if !expired {
                                return None;
                            }
                            let origin = frame.peer.unwrap_or(from);
                            // Whoever made a call here heard that its grain had
                            // no room, and nobody else has to.
                            if !own || loss != Loss::Refused {
                                lose(silo, frame.header, Some(origin.clone()), loss, None);
                            }
                            if own {
                                return None;
                            }
                            let none = answer_frame::<S>(frame.header, call.id, Err(loss.into()));
                            return Some(send_frame(silo, origin, none, Sink::owing(Owed::to(held))));
                        }
                    }
                    None
                }
            }

            /// File `answer` with the silo's calls grain, for the caller
            /// awaiting it.
            async fn file<S>(silo: &'static S, answer: Answer<BufferOf<S>>)
            where
                S: Silo,
                $($bounds)*
            {
                let calls = crate::cluster::calls::<S>;
                let _calls_gone = delivery::to_pinned(silo, calls, (), answer, None, |key, answer| {
                    Envelope::internal(key, answer.into())
                })
                .await;
            }

            impl<S> Ingress<S, $task>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                $($bounds)*
            {
                /// Take every frame `requests` brings until the silo stops,
                /// telling each sender that awaits it whether the silo took
                /// the frame once its grain's mailbox holds it, rather than
                /// once its turn here ends. A frame that found no room in the
                /// ingress's mailbox, and whose deadline passed since, is
                /// declined. The replies that found no task wait for room at
                /// their links [beside] all of this, and hold up none
                /// of it.
                async fn run(self, silo: &'static S, mut requests: Requests<S>) {
                    let mut responding = FuturesUnordered::<$task>::new();
                    let mut keeping = Keeping::<S>::new();
                    while let Some((envelope, mut passage)) = beside(&mut responding, poll_fn(|cx| {
                        keeping.poll_alarm(silo, cx);
                        requests.poll_next(cx)
                    }))
                    .await
                    {
                        let expired = envelope.expired(silo);
                        let Envelope { request, sink, .. } = envelope;
                        if expired {
                            decline(sink, crate::Declined::Busy);
                            continue;
                        }
                        match request {
                            teatro::system::IngressApiRequest::Receive(Receive { from, frame }) => {
                                let foreign = silo.network().is_some_and(|network| network.me != from);
                                if !foreign {
                                    passage.entering = None;
                                }
                                let shut = foreign && sink.awaited().is_some() && requests.shuts_out(frame.header.kind);
                                let attempt = if shut { Attempt::Shut } else { Attempt::First };
                                let receiving = self.receive(silo, from, frame, sink, attempt, passage);
                                beside(&mut responding, receiving).await;
                            }
                            teatro::system::IngressApiRequest::Retry(retry) => {
                                let held = sink.into_held().unwrap_or(passage.held);
                                let origin = retry.frame.peer.as_ref().unwrap_or(&retry.from);
                                if let Some(call) = call_of(silo, &retry.frame.header, origin) {
                                    let keep = self.keep(silo, &mut keeping, retry, call, held);
                                    beside(&mut responding, keep).await;
                                    continue;
                                }
                                let Retry { from, frame, wait, loss, drained } = retry;
                                let sink = Sink::nobody();
                                let attempt = Attempt::Again { wait, loss, drained };
                                let receiving = self.receive(silo, from, frame, sink, attempt, Passage { held, entering: None });
                                beside(&mut responding, receiving).await;
                            }
                            teatro::system::IngressApiRequest::Respond(Respond { to, frame }) => {
                                responding.push(send_frame(silo, to, frame, sink));
                            }
                            teatro::system::IngressApiRequest::Allow(word) => {
                                let allowing = self.allow(silo, &mut keeping, word);
                                let none = beside(&mut responding, allowing).await;
                                responding.extend(none);
                            }
                            teatro::system::IngressApiRequest::__Phantom(_, never) => match never {},
                        }
                    }
                }
            }
        }
    };
}

flavor!(
    local,
    LocalHandle,
    SpawnLocal::spawn_local,
    crate::binding::LocalTask,
    [],
    [],
    [],
    []
);

flavor!(
    shared,
    Handle,
    Spawn::spawn,
    crate::binding::SendTask,
    [+ Send],
    [
        S: Sync,
        ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        crate::host::ReplySender<S>: Send,
        crate::host::ReplyReceiver<S>: Send,
        crate::host::Finished<S>: Send,
        crate::host::DeadlineReceiver<S>: Send,
        crate::host::Done<S>: Send,
        crate::host::Stop<S>: Send,
        crate::host::Mailbox<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<crate::cluster::CallsApi<S>, S>: Send,
        Envelope<crate::cluster::CallsApi<S>, S>: Send,
    ]
,
    [
        I::Key: Send,
        crate::host::Mail<I, S>: Send,
        Envelope<I, S, crate::host::Mail<I, S>>: Send,
        Envelope<crate::ActivatorApi<I, S, crate::host::Mail<I, S>>, S>: Send,
        crate::host::Mailbox<I, S, crate::host::Mail<I, S>>: Send,
        crate::host::Mailbox<crate::ActivatorApi<I, S, crate::host::Mail<I, S>>, S>: Send,
        crate::host::Resolution<I, S, crate::host::Mail<I, S>>: Send,
        crate::host::Resolver<I, S, crate::host::Mail<I, S>>: Send,
    ]
,
    [
        crate::host::Inbox<crate::cluster::CallsApi<S>, S>: Send,
        crate::host::Asks<S>: Send,
        crate::host::Inbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        crate::host::Mailbox<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Host<crate::cluster::CallsApi<S>, S>: Sync,
        Host<teatro::system::IngressApi<BufferOf<S>, PeerOf<S>>, S>: Sync,
        Calls<S>: Send + Sync,
        <crate::cluster::CallsApi<S> as GrainInterface>::Request: Send,
        crate::host::ReplyReceiver<S>: Send,
    ]
);

#[cfg(test)]
mod tests {
    use alloc::boxed::Box;
    use alloc::sync::Arc;
    use alloc::task::Wake;
    use alloc::vec::Vec;
    use core::error::Error;
    use core::future::poll_fn;
    use core::task::Context;
    use core::task::Poll;
    use core::task::Waker;

    use futures_util::poll;
    use rstest::rstest;
    use teatro::runtime::Fingerprint;
    use teatro::system::Frame;
    use teatro::system::Header;
    use teatro::system::IngressApi;
    use teatro::system::Kind;
    use teatro::system::Receive;
    use tokio::task::coop;

    use super::Passage;
    use super::Requests;
    use crate::activator::model::Node;
    use crate::binding::Capacity;
    use crate::binding::Channels;
    use crate::host::ChannelsOf;
    use crate::host::Done;
    use crate::host::Envelope;
    use crate::host::Hold;
    use crate::host::Mailbox;
    use crate::host::Owed;
    use crate::host::Sink;
    use crate::host::Stopper;

    type Wires = ChannelsOf<Node>;

    fn frame(kind: Kind) -> Frame<Vec<u8>, u8> {
        Frame {
            header: Header {
                interface: Fingerprint::interface::<IngressApi<Vec<u8>, u8>>(),
                version: 1,
                message: Fingerprint::message::<teatro::system::Renew>(),
                kind,
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                trace: None,
            },
            key: Vec::new(),
            payload: Vec::new(),
            continuation: None,
            peer: None,
        }
    }

    /// The far ends of what an ingress reads.
    struct Ends {
        link: Mailbox<IngressApi<Vec<u8>, u8>, Node>,
        begin: Stopper<Node>,
        retire: Stopper<Node>,
        shutters: [Stopper<Node>; 2],
        /// Inboxes that stay empty.
        _idle: [Mailbox<IngressApi<Vec<u8>, u8>, Node>; 3],
    }

    fn ingress() -> (Ends, Requests<Node>) {
        let (link, inbox) = Wires::channel(Capacity::Unbounded);
        let (aside, own) = Wires::channel(Capacity::ONE);
        let (overflow, overflowed) = Wires::channel(Capacity::ONE);
        let (allow, allowed) = Wires::channel(Capacity::ONE);
        let (begin, starts) = Wires::channel(Capacity::ONE);
        let (retire, retired) = Wires::channel(Capacity::ONE);
        let (one_way, outcomes) = (Wires::channel(Capacity::ONE), Wires::channel(Capacity::ONE));
        let ends = Ends {
            link,
            begin,
            retire,
            shutters: [one_way.0, outcomes.0],
            _idle: [aside, overflow, allow],
        };
        let shutting = [one_way.1, outcomes.1];
        let inboxes = [inbox, own, overflowed, allowed];
        (ends, Requests::new(inboxes, starts, retired, shutting))
    }

    /// What a frame of `kind` holds up, once `requests` took it from a link.
    fn take(ends: &Ends, requests: &mut Requests<Node>, kind: Kind) -> Passage<Node> {
        let receive = Receive {
            from: 2,
            frame: frame(kind),
        };
        let queued = Envelope::new((), receive.into(), Sink::nobody(), None);
        assert!(Wires::try_send(&ends.link, queued).is_ok());
        let cx = &mut Context::from_waker(Waker::noop());
        let Poll::Ready(Some((_, passage))) = requests.poll_next(cx) else {
            panic!("the ingress takes nothing");
        };
        passage
    }

    /// Tells its name when woken.
    struct Named(&'static str, <Wires as Channels>::Sender<&'static str>);

    impl Wake for Named {
        fn wake(self: Arc<Self>) {
            assert!(Wires::try_send(&self.1, self.0).is_ok());
        }
    }

    /// Begins a drain when woken, and then loses a reply.
    struct Begins {
        begin: Stopper<Node>,
        told: Done<Node>,
        held: Hold<Node>,
    }

    impl Wake for Begins {
        fn wake(self: Arc<Self>) {
            assert!(Wires::try_send(&self.begin, self.told.clone()).is_ok());
            drop(Owed::<Node>::to(self.held.clone()));
        }
    }

    /// A drain looks for losses as soon as it is let go, on another thread
    /// maybe, so it is told of the last one before.
    #[test]
    fn drains_hear_of_a_loss_before_they_are_let_go() {
        let cx = &mut Context::from_waker(Waker::noop());
        let (ends, mut requests) = ingress();
        let passage = take(&ends, &mut requests, Kind::Call(1));
        let (told, mut lost) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.begin, told).is_ok());
        let (done, mut finished) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.retire, done).is_ok());
        assert!(requests.poll_next(cx).is_pending());

        let (names, mut woken) = Wires::channel(Capacity::Unbounded);
        for (name, waiting) in [("let go", &mut finished), ("told", &mut lost)] {
            let waker = Waker::from(Arc::new(Named(name, names.clone())));
            let cx = &mut Context::from_waker(&waker);
            assert!(Wires::poll_recv(waiting, cx).is_pending());
        }
        drop(Owed::<Node>::to(passage.held));
        assert!(requests.poll_next(cx).is_pending());
        let first = [(); 2].map(|()| Wires::try_recv(&mut woken));
        assert_eq!(first, [Some("told"), Some("let go")]);
    }

    /// The end of another drain's wait at the door is where this one begins
    /// here, while the ingress is hearing the drains.
    #[test]
    fn drains_that_begin_while_others_are_heard_hear_of_a_loss() {
        let cx = &mut Context::from_waker(Waker::noop());
        let (ends, mut requests) = ingress();
        let mut passage = take(&ends, &mut requests, Kind::Send);
        let (another, mut waiting) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.shutters[0], another).is_ok());
        assert!(requests.poll_next(cx).is_pending());

        let (told, mut lost) = Wires::channel(Capacity::ONE);
        let waker = Waker::from(Arc::new(Begins {
            begin: ends.begin.clone(),
            told,
            held: passage.held.clone(),
        }));
        assert!(Wires::poll_recv(&mut waiting, &mut Context::from_waker(&waker)).is_pending());
        passage.entering = None;
        assert!(requests.poll_next(cx).is_pending());
        assert!(Wires::poll_recv(&mut waiting, cx).is_ready());
        assert!(Wires::try_recv(&mut lost).is_some());
    }

    /// Tokio's channels poll as pending once a task took much from them in one
    /// turn, which may happen between any two that the ingress reads.
    #[test]
    fn drains_hear_of_a_loss_however_much_the_ingress_took_before() -> Result<(), Box<dyn Error>> {
        let runtime = tokio::runtime::Builder::new_current_thread().build()?;
        for spent in 0.. {
            let (ends, mut requests) = ingress();
            let passage = take(&ends, &mut requests, Kind::Call(1));
            let (told, mut lost) = Wires::channel(Capacity::ONE);
            assert!(Wires::try_send(&ends.begin, told).is_ok());
            drop(Owed::<Node>::to(passage.held));
            let all_spent = runtime.block_on(async {
                for _ in 0..spent {
                    coop::consume_budget().await;
                }
                let all_spent = !coop::has_budget_remaining();
                assert!(poll!(poll_fn(|cx| requests.poll_next(cx))).is_pending());
                tokio::task::yield_now().await;
                assert!(poll!(poll_fn(|cx| requests.poll_next(cx))).is_pending());
                all_spent
            });
            assert!(Wires::try_recv(&mut lost).is_some(), "after {spent}");
            if all_spent {
                break;
            }
        }
        Ok(())
    }

    /// A drain that has the silo take no more one-way messages, or outcomes,
    /// from peers waits for one taken before until its grain's mailbox holds
    /// it, and not until its reply left, for which it waits elsewhere. What
    /// comes later holds it up no more than a frame of another kind does.
    #[rstest]
    #[case(Kind::Send, 0, Kind::Outcome)]
    #[case(Kind::Outcome, 1, Kind::Send)]
    fn drains_wait_at_the_door_until_mailboxes_hold_what_came(
        #[case] kind: Kind,
        #[case] door: usize,
        #[case] other: Kind,
    ) {
        let cx = &mut Context::from_waker(Waker::noop());
        let (ends, mut requests) = ingress();
        let mut before = take(&ends, &mut requests, kind);
        let _another = take(&ends, &mut requests, other);
        let (drain, mut waiting) = Wires::channel(Capacity::ONE);
        assert!(Wires::try_send(&ends.shutters[door], drain).is_ok());
        assert!(!requests.shuts_out(kind));
        let _after = take(&ends, &mut requests, kind);
        assert!(requests.shuts_out(kind));
        assert!(!requests.shuts_out(other));
        assert!(Wires::poll_recv(&mut waiting, cx).is_pending());
        before.entering = None;
        assert!(requests.poll_next(cx).is_pending());
        assert!(Wires::poll_recv(&mut waiting, cx).is_ready());
        drop(before.held);
    }
}
