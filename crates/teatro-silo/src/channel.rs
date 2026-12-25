//! Persistent channels: one-way messages kept in a log until they took effect.
//!
//! A channel belongs to the silo that sends. It has the silo's log store each
//! message before the sender hears `Ok`, then has the grain run it until the
//! grain has saved what it did. A silo that restarts goes on with what its log
//! still holds. Calls never go through a channel.
//!
//! # Host a channel
//!
//! In [`silo!`](crate::silo!), a channel is a field, filled with a
//! [`part::Channel`](crate::part::Channel), and `through` its name ends the
//! fields that use it:
//!
//! ```
//! use teatro::grain::{Grain, Virtual};
//! use teatro::messaging::NoReply;
//! use teatro::persistence::Settled;
//! use teatro_silo::store::MemoryStores;
//! use teatro_tokio::TokioLocal;
//! # use teatro::runtime::{Codec, Decode, Encode};
//! # use teatro::system::log::{
//! #     Append, ForgetEntries, Identify, Identity, LinePage, Lines, LogApi, Logged, Read,
//! # };
//!
//! #[teatro::interface(name = "doc.order", version = 1, key = u8, placement = teatro::placement::Anywhere)]
//! trait OrderApi {
//!     fn pay(cents: u32);
//! }
//!
//! #[derive(Clone, Default, teatro::Dispatch)]
//! struct Order {
//!     paid: u32,
//!     // What the grain settled, saved with the rest of its state.
//!     settled: Settled,
//! }
//!
//! impl Grain for Order {
//!     type Interface = OrderApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Order {
//!     fn settled(&mut self) -> Option<&mut Settled> {
//!         Some(&mut self.settled)
//!     }
//! }
//!
//! impl<C> teatro::grain::Handle<Pay, C> for Order {
//!     async fn handle(&mut self, Pay { cents }: Pay, _: &mut C) -> Result<(), NoReply> {
//!         self.paid += cents;
//!         Ok(())
//!     }
//! }
//!
//! teatro_silo::silo! {
//!     struct Node on TokioLocal {
//!         orders: stored OrderApi => Order in MemoryStores through outbox,
//!         outbox: channel in Wire,
//!         log: pinned LogApi => Log,
//!     }
//! }
//! # struct Wire;
//! # impl Codec for Wire {
//! #     type Error = ();
//! # }
//! # impl<T: ?Sized> Encode<T> for Wire {
//! #     fn encode(&self, _: &T, _: &mut [u8]) -> Result<usize, ()> {
//! #         Err(())
//! #     }
//! # }
//! # impl<T> Decode<T> for Wire {
//! #     fn decode(&self, _: &[u8]) -> Result<T, ()> {
//! #         Err(())
//! #     }
//! # }
//! # // A stand-in for the log of `teatro-turso` or `teatro-nats`.
//! # #[derive(teatro::Dispatch)]
//! # struct Log;
//! # impl Grain for Log {
//! #     type Interface = LogApi;
//! #     type Error = NoReply;
//! # }
//! # impl teatro::grain::Pinned for Log {}
//! # impl<C> teatro::grain::Handle<Identify, C> for Log {
//! #     async fn handle(&mut self, _: Identify, _: &mut C) -> Result<Identity, NoReply> {
//! #         Err(NoReply)
//! #     }
//! # }
//! # impl<C> teatro::grain::Handle<Append, C> for Log {
//! #     async fn handle(&mut self, _: Append, _: &mut C) -> Result<Option<u64>, NoReply> {
//! #         Err(NoReply)
//! #     }
//! # }
//! # impl<C> teatro::grain::Handle<Lines, C> for Log {
//! #     async fn handle(&mut self, _: Lines, _: &mut C) -> Result<LinePage, NoReply> {
//! #         Err(NoReply)
//! #     }
//! # }
//! # impl<C> teatro::grain::Handle<Read, C> for Log {
//! #     async fn handle(&mut self, _: Read, _: &mut C) -> Result<Vec<Logged>, NoReply> {
//! #         Err(NoReply)
//! #     }
//! # }
//! # impl<C> teatro::grain::Handle<ForgetEntries, C> for Log {
//! #     async fn handle(&mut self, _: ForgetEntries, _: &mut C) -> Result<(), NoReply> {
//! #         Err(NoReply)
//! #     }
//! # }
//! ```
//!
//! `in` names the codec of what the channel keeps. In a silo of a cluster write
//! `channel` alone: the codec is that of the cluster. The log decides what the
//! messages survive. `MessageLog` of teatro-turso keeps them in a database,
//! and `NatsLog` of teatro-nats in a `JetStream` stream. A silo has one channel
//! at most, and a channel needs a field for
//! [`LogApi`](teatro::system::log::LogApi).
//!
//! A silo [written by hand](crate::part#on-a-silo-written-by-hand) hosts one
//! channel at most, with [`shared::channel`] or [`local::channel`], and routes
//! [`LogApi`](teatro::system::log::LogApi) to a log. `through` in
//! [`routes!`](crate::routes) sends the one-way messages for an interface
//! through the channel. The silo's [codec](crate::silo::Silo::codec) encodes
//! them: that of its network, or for a silo that is alone the one it names in
//! [`Standalone`](crate::cluster::Standalone).
//!
//! A grain that receives through a channel keeps what it settled, in
//! [`Virtual::settled`](teatro::grain::Virtual::settled), and stores it with
//! its state.
//!
//! # What goes through it
//!
//! The one-way messages this silo sends to grains of an interface routed
//! `through` it, wherever those grains live. Other silos' messages do not:
//! each silo that sends needs its own channel. Nor do these:
//!
//! - calls, and outcomes of calls that go on with a message;
//! - `#[silo_only]` messages, and interfaces placed
//!   [`SiloOnly`](teatro::placement::SiloOnly);
//! - topic items and firings of reminders;
//! - what [`Client::deliver`](crate::silo::Client::deliver),
//!   [`Client::deliver_post`](crate::silo::Client::deliver_post) and
//!   [`Client::deliver_mail`](crate::silo::Client::deliver_mail) are given.
//!
//! # What the sender hears
//!
//! `Ok` says that the log stored the message, not that the grain ran it. The
//! channel has its log store the messages that wait together, one request at a
//! time, within [`ReplayConfig::append_entries`] and
//! [`ReplayConfig::append_bytes`]. A send that fails as refused is not stored
//! and never runs, as when the channel had no room, the sender's time ran out
//! before the message went to the log, or the silo neither hosts nor reaches
//! grains of the interface. A send that fails as lost may be stored,
//! and then runs. When the log fails at a request or does not answer it, the
//! channel asks which log it is, and while it asks, it stores nothing.
//!
//! # When a message runs
//!
//! Each grain runs its messages in the order the channel stored them. A
//! message stays in the log until it is settled, expires or is deleted.
//! Settled means saved with the grain's state. A turn that was not saved, for
//! a refused save or a crash, runs again. A message whose grain could not take
//! it, being full, unreachable or draining, is tried again, with a growing
//! pause between tries. A handler that returns an error is not tried again: its
//! message settles. With [`Persistence::Defer`](teatro::persistence::Persistence::Defer),
//! a crash repeats all the messages that waited for the same save.
//!
//! So a message takes effect once in the grain's state. What the turn did
//! outside its grain is repeated with it: the messages it sent and the
//! requests to other services. A receiver does not recognise the repeat, even
//! behind a channel of its own. One that must not count it twice needs an id
//! in the message.
//!
//! # What a receiver keeps
//!
//! A [`Settled`](teatro::persistence::Settled) field, returned from
//! [`Virtual::settled`](teatro::grain::Virtual::settled). It holds one position
//! for each channel that sent to the grain. State stored before the field was
//! added needs a default for it. A silo that hosts a grain of such an
//! interface without it does not start:
//! [`NotStarted::Unsettled`](crate::lifecycle::NotStarted).
//!
//! What a grain settled lasts as long as its state. Restoring the grains'
//! database from a backup loses what they settled since.
//!
//! # Messages that cannot run
//!
//! Some messages fail however often they are tried, such as one the grain's
//! silo cannot decode or one too large for a frame to it. Such a message is
//! held, with those behind it for the same grain. It is tried again at the
//! longest pause, and [`Silo::undelivered`] hears of it as
//! [`Loss::Held`](teatro::system::link::Loss::Held), once while the silo runs.
//! Deploy a version that can run it, host its grain again, or delete it with
//! [`Client::delete_entry`](crate::silo::Client::delete_entry). An attempt sent
//! before the deletion may still run the message.
//!
//! A message for a grain that no silo hosts any more is held as well, but not
//! at once, as a silo that hosts the grain may be about to start. It is first
//! tried with the usual growing pauses, and held when no silo hosts the grain
//! after the longest of them, [`ReplayConfig::retry_max`]. Once a silo hosts
//! the grain again, a held message runs at its next try, up to that long later,
//! or twice that with [`ReplayConfig::retry_jitter`].
//!
//! A message that always makes its grain panic
//! [ends each process](crate::lifecycle#when-a-grain-panics) that runs it. The
//! log keeps it, so it runs again until it is deleted, its time to live is over
//! or a version that does not panic is deployed.
//!
//! A message with a time to live needs
//! [`Binding::since_epoch`](crate::binding::Binding::since_epoch), and is
//! refused without it. Its time also runs while the silo is down. Once it is
//! over, the message does not run, and the silo hears of the loss. This needs a
//! wall clock that does not go back, from one start of the silo to the next
//! either.
//!
//! # Room
//!
//! [`ReplayConfig`] bounds what the channel keeps in memory and asks at once.
//! A send that finds no room is refused as [`Full`](teatro::Refusal::Full). So
//! once the line of a grain that does not settle its messages is full, further
//! ones for it are refused.
//!
//! # Drains and restarts
//!
//! A drain lets the channel go on after the activations ended, while messages
//! keep settling and the window allows.
//! [`Drained::kept`](crate::lifecycle::Drained::kept) counts what is left, and
//! a channel that cannot tell sets
//! [`Drained::cut_short`](crate::lifecycle::Drained::cut_short). When what is
//! left runs is said [after a clean drain](crate::lifecycle#after-a-clean-drain).
//!
//! The channel cannot get back what its log loses. A log restored from a backup
//! or copied needs a new identity, as [`LogApi`](teatro::system::log::LogApi) says.
//! Calls go past the channel, so a grain may serve a call before a message
//! sent earlier.

mod grain;
mod machine;
mod messages;
mod tasks;

use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use teatro::GrainInterface;
use teatro::Message;
use teatro::Remote;
use teatro::runtime::Fingerprint;
use teatro::system::Attempt;
use teatro::system::Line;
use teatro::system::Unsettled;

pub use self::grain::Channel;
pub use self::messages::ChannelApi;
pub use self::messages::ChannelRef;
#[doc(hidden)]
pub use self::messages::Delete;
#[doc(hidden)]
pub use self::messages::Keep;
use self::messages::Kept;
#[doc(hidden)]
pub use self::messages::Turn;
#[doc(hidden)]
pub use self::messages::Watch;
pub(crate) use self::tasks::Carry;
pub(crate) use self::tasks::Routed;
pub(crate) use self::tasks::Routing;
pub(crate) use self::tasks::local;
pub(crate) use self::tasks::shared;
use crate::binding::Binding as _;
use crate::binding::Silo;
use crate::cluster::FrameSize;
use crate::cluster::Sends;
use crate::context::downcast;
use crate::delivery;
use crate::delivery::Delivery;
use crate::flavor::Local;
use crate::handle::SiloHandle;
use crate::host::Drained;
use crate::host::Host;
use crate::host::Mailbox;
use crate::host::ReplyReceiver;
use crate::host::recv_within;

/// The persistent channel that a silo sends the one-way messages for grains of
/// `I` through, as [`Route::channel`](crate::Route::channel) tells. Only an
/// interface whose grains can live on another silo can have one, as the
/// messages are kept encoded.
#[doc(hidden)]
pub struct Through<'a, I, S: Silo> {
    channel: &'a Host<ChannelApi<S>, S>,
    interface: PhantomData<fn(I)>,
}

impl<S: Silo> Host<ChannelApi<S>, S> {
    /// This channel, for the one-way messages for grains of `I`.
    ///
    /// ```
    /// use teatro_silo::{ChannelApi, Host, Silo, Through};
    ///
    /// #[teatro::interface(name = "doc.order", version = 1, key = u8, placement = teatro::Anywhere)]
    /// trait OrderApi {}
    ///
    /// fn orders<S: Silo>(channel: &Host<ChannelApi<S>, S>) -> Through<'_, OrderApi, S> {
    ///     channel.through()
    /// }
    /// ```
    ///
    /// Messages for grains that never leave their silo are not encoded, so no
    /// channel can keep them:
    ///
    /// ```compile_fail,E0277
    /// use teatro_silo::{ChannelApi, Host, Silo, Through};
    ///
    /// #[teatro::interface(name = "doc.order", version = 1, key = u8, placement = teatro::SiloOnly)]
    /// trait OrderApi {}
    ///
    /// fn orders<S: Silo>(channel: &Host<ChannelApi<S>, S>) -> Through<'_, OrderApi, S> {
    ///     channel.through()
    /// }
    /// ```
    #[must_use]
    pub const fn through<I>(&self) -> Through<'_, I, S>
    where
        I: GrainInterface<Placement: Remote>,
    {
        Through {
            channel: self,
            interface: PhantomData,
        }
    }
}

impl<I, S: Silo> Through<'_, I, S> {
    /// The mailbox of the channel; `None` when the silo does not host it.
    pub(crate) fn mailbox(&self) -> Option<Mailbox<ChannelApi<S>, S>> {
        self.channel.pinned_everywhere().cloned()
    }
}

impl<I, S: Silo> fmt::Debug for Through<'_, I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Through").finish_non_exhaustive()
    }
}

/// Have `channel` tell of what it keeps, as [`Watch`] says; `None` when its
/// mailbox had no room by `until`, nor for the response timeout.
async fn watch<S: Silo>(
    silo: &SiloHandle<S>,
    channel: Mailbox<ChannelApi<S>, S>,
    until: Option<Duration>,
) -> Option<ReplyReceiver<S>> {
    let until = delivery::until::<S>(silo, until);
    Delivery::<Local>::ask(silo, channel, until, |told| Watch { told }).await
}

/// Wait until none of the entries that `channel` has stored by now is left, or
/// until none of them settled for the response timeout. With `until`, the end
/// of a drain's window, it takes at most half of the time until then: an entry
/// that is held would otherwise leave the drain none for what comes after.
async fn settle<S: Silo>(
    silo: &SiloHandle<S>,
    channel: Mailbox<ChannelApi<S>, S>,
    until: Option<Duration>,
) -> Drained {
    let now = silo.binding().now();
    let until = until.map(|until| now.saturating_add(until.saturating_sub(now) / 2));
    let Some(mut told) = watch(silo, channel, until).await else {
        return Drained::default();
    };
    loop {
        let timeout = silo.config().response_timeout;
        let wait = until.map_or(timeout, |until| {
            timeout.min(until.saturating_sub(silo.binding().now()))
        });
        if recv_within::<S, _>(silo, &mut told, wait).await.is_none() {
            return Drained::default();
        }
    }
}

/// How many entries `channel` keeps. The drain is cut short when it does not
/// say so within the response timeout, or did not read all of its log yet.
/// Not counted are entries still waiting to be stored, whose sender did not
/// hear `Ok` yet.
async fn kept<S: Silo>(silo: &SiloHandle<S>, channel: Mailbox<ChannelApi<S>, S>) -> Drained {
    let unknown = Kept {
        entries: 0,
        all: false,
    };
    let kept = match watch(silo, channel, None).await {
        Some(mut told) => {
            let timeout = silo.config().response_timeout;
            let kept = recv_within::<S, _>(silo, &mut told, timeout).await;
            let kept = kept.and_then(Result::ok);
            kept.and_then(|kept| downcast(kept).ok()).unwrap_or(unknown)
        }
        None => unknown,
    };
    Drained {
        cut_short: !kept.all,
        kept: kept.entries,
        ..Drained::default()
    }
}

/// `msg` for the grain `key`, as a persistent channel stores it, unless it is
/// too large for a frame or expires at `deadline` and no clock tells when that
/// is.
pub(crate) fn unsettled<S, J, M>(
    silo: &SiloHandle<S>,
    deadline: Option<Duration>,
    key: &J::Key,
    msg: &M,
) -> Option<Unsettled>
where
    S: Silo,
    J: GrainInterface<Placement: Sends<S, J, M>>,
    M: Message,
{
    let codec = silo.codec()?;
    let ttl = deadline.map(|deadline| deadline.saturating_sub(silo.binding().now()));
    let expires = match ttl {
        Some(ttl) => Some(silo.binding().since_epoch()?.saturating_add(ttl)),
        None => None,
    };
    let mut size = FrameSize::from(silo.config());
    size.limit = size.limit.saturating_sub(Attempt::<Vec<u8>>::added(1));
    let (key, payload) = <J::Placement as Sends<S, J, M>>::request(codec, key, msg, size)?;
    Some(Unsettled {
        line: Line {
            interface: Fingerprint::interface::<J>(),
            key: key.as_ref().to_vec(),
        },
        message: Fingerprint::message::<M>(),
        payload: payload.as_ref().to_vec(),
        expires,
    })
}

pub use crate::config::ReplayConfig;
