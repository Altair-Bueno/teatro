//! Persistent channels: one-way messages kept in a log until they took effect.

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
use crate::cluster::Sends;
use crate::context::downcast;
use crate::delivery;
use crate::delivery::Delivery;
use crate::flavor::Local;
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
    silo: &'static S,
    channel: Mailbox<ChannelApi<S>, S>,
    until: Option<Duration>,
) -> Option<ReplyReceiver<S>> {
    let until = delivery::until(silo, until);
    Delivery::<Local>::ask(silo, channel, until, |told| Watch { told }).await
}

/// Wait until none of the entries that `channel` has stored by now is left, or
/// until none of them settled for the response timeout. With `until`, the end
/// of a drain's window, it takes at most half of the time until then: an entry
/// that is held would otherwise leave the drain none for what comes after.
async fn settle<S: Silo>(
    silo: &'static S,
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
async fn kept<S: Silo>(silo: &'static S, channel: Mailbox<ChannelApi<S>, S>) -> Drained {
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
    silo: &'static S,
    deadline: Option<Duration>,
    key: &J::Key,
    msg: &M,
) -> Option<Unsettled>
where
    S: Silo,
    J: GrainInterface<Placement: Sends<S, J, M>>,
    M: Message,
{
    let network = silo.network()?;
    let ttl = deadline.map(|deadline| deadline.saturating_sub(silo.binding().now()));
    let expires = match ttl {
        Some(ttl) => Some(silo.binding().since_epoch()?.saturating_add(ttl)),
        None => None,
    };
    let mut size = network.frame(silo);
    size.limit = size.limit.saturating_sub(Attempt::<Vec<u8>>::added(1));
    let (key, payload) = <J::Placement as Sends<S, J, M>>::request(&network.codec, key, msg, size)?;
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
