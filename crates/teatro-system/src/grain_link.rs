//! Links that reach a grain by its name instead of a silo by its address.
//!
//! Read this to write one over a transport whose receivers subscribe to names,
//! or to decide whether to route an interface over one. A grain link is a
//! pinned grain with the key `()` that serves [`GrainLinkApi<B, P>`], with `B`
//! and `P` as for a [link](crate::link). The silo names the grains it wants
//! frames for with [`Listen`] and [`Cease`], and sends a frame with
//! [`Address`], which names a grain and no peer. When nobody listens, or the
//! link refuses the frame, it asks the [directory](crate::directory) as it does
//! without such a link.
//!
//! That a silo listens for a grain is a hint and never a right to run it: the
//! directory still grants the claims, and the silo a frame reaches decides
//! whether it may take it. Today the silo sends only the first try of a message
//! this way. Replies, outcomes, notices and messages passed on go over the
//! ordinary [links](crate::link), so a silo has one of those to each peer too.
//!
//! # Which grains are listened for
//!
//! Virtual grains, each by its key while a silo holds its claim. No silo
//! listens for stateless grains or the keys of a pool, which nobody claims: a
//! link knows neither the version of an interface nor how its grains are
//! [shared](crate::directory::Sharing). During a rolling update it could give a
//! message to a silo too old to read it, or have a stateless grain run it while
//! the virtual grain that replaces it is claimed elsewhere. The directory
//! prevents both, so these grains are found through it.
//!
//! An interface with such grains therefore gains nothing from a grain link. It
//! costs a sender one extra trip, to hear that nobody listens, for each grain
//! and each time it forgot where that grain lives.
//!
//! # What such a link must keep
//!
//! - **One receiver.** Each frame goes to at most one of the silos that listen
//!   for its grain.
//! - **Taking a frame.** Answer [`Address`] with `Ok` once the frame is on its
//!   way, and with [`Refused`] only if it certainly did not leave. A name the
//!   transport cannot carry, such as a key that is too long, is refused.
//! - **Settling.** Each frame taken is settled exactly once, through the silo's
//!   client (`Client::settle_addressed` in `teatro-silo`), as it was given,
//!   with its [`Fate`](crate::link::Fate) and the silo that answered, if one
//!   did. A frame refused is not settled.
//! - **[`Gone`](crate::link::Fate::Gone)** says that certainly nobody got the
//!   frame, as nobody listens: the silo then sends it again another way. No
//!   answer in time is [`Unknown`](crate::link::Fate::Unknown), after which it
//!   is never sent again.
//! - **Receiving.** A frame received goes to the silo as one from a link does,
//!   through `Client::receive`, and is answered with the receipt that gives.
//!   This holds for frames that still arrive after a [`Cease`] too.
//! - **Listening.** The silo sends [`Listen`] and [`Cease`] in order and waits
//!   for neither to take effect, nor for room in the link's mailbox. A
//!   [`Listen`] without room is not sent. A [`Cease`] without room is sent
//!   later, once the silo handles another message for the interface. A
//!   [`Listen`] the link cannot serve, as over a limit on subscriptions, may be
//!   left out: senders then find nobody and ask the directory.
//!
//! What [the module of links](crate::link) says of writing frames, their order
//! and their time to live holds here too.
//!
//! # What choosing one costs
//!
//! It saves the lookup in the directory, and in exchange:
//!
//! - A silo that hangs is listened for until the transport drops it, which may
//!   be long after its lease ended. Messages that go to it by name meanwhile
//!   are in doubt: they may have run and are not sent again. After each such
//!   message, the sending silo asks the directory for that grain for as long as
//!   it would remember a location, unless it knows one when it hears of the
//!   doubt.
//! - A message on its way while its grain moves can be in doubt, too.
//! - A message to a grain that is not active goes to nobody first and then
//!   takes the usual way, so the first messages of a sender may change order.
//! - The transport holds a subscription for each active grain.

use teatro_core::Message;
use teatro_core::SiloOnly;
use teatro_core::runtime::Fingerprint;

use crate::link::Frame;
use crate::link::Refused;

/// The link from this silo to grains by their names, moving frames in buffers
/// of type `B` between peers of address type `P`.
///
/// See [the module](crate::grain_link) for what such a link must keep.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.grain_link",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait GrainLinkApi<B: 'static, P: 'static> {
    #[accepts]
    #[silo_only]
    fn listen(_: Listen<B>);
    #[accepts]
    #[silo_only]
    fn cease(_: Cease<B>);
    #[accepts]
    #[silo_only]
    fn address(_: Address<B, P>);
}

/// Have frames for a grain come to this silo. Listening twice is the same as
/// once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listen<B> {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Its key, encoded by the cluster's codec.
    pub key: B,
}

impl<B: 'static> Message for Listen<B> {
    const NAME: &'static str = "_teatro.grain_link.listen";
    type Reply = ();
}

/// End the [`Listen`] with the same fields; without one, nothing happens.
///
/// Frames that still arrive are handed to the silo all the same.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cease<B> {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Its key, as it was listened for.
    pub key: B,
}

impl<B: 'static> Message for Cease<B> {
    const NAME: &'static str = "_teatro.grain_link.cease";
    type Reply = ();
}

/// Hand a frame to the transport, for whichever silo listens for its grain.
///
/// See [what such a link must keep](crate::grain_link#what-such-a-link-must-keep).
#[derive(Debug)]
pub struct Address<B, P>(pub Frame<B, P>);

impl<B: 'static, P: 'static> Message for Address<B, P> {
    const NAME: &'static str = "_teatro.grain_link.address";
    type Reply = Result<(), Refused>;
}
