//! How one interface is hosted on a silo, and where its messages go.

use alloc::vec::Vec;
use core::fmt;
use core::hash::Hash;
use core::time::Duration;

use derive_where::derive_where;
use hashbrown::HashMap;
use teatro::GrainInterface;
use teatro::runtime::Encode;
use teatro::system::Eligible;
use teatro::system::Sharing;

use crate::activator::ActivatorApi;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::FrameSize;
use crate::cluster::encode;
use crate::config::Deferral;
use crate::handle::SiloHandle;
use crate::host::Asker;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Inbox;
use crate::host::Lineage;
use crate::host::Mailbox;
use crate::host::StandingSender;

/// Whether the silo may host the grain `key`, as its placement decides.
pub(crate) type Allows<I, S> = fn(&SiloHandle<S>, &<I as GrainInterface>::Key) -> bool;

/// Which grains of `I` the silo may host, as their placement decides.
#[derive_where(Clone, Copy)]
pub(crate) struct Places<I: GrainInterface, S: Silo> {
    /// Whether it may host one grain.
    pub(crate) allows: Allows<I, S>,
    /// Which it advertises that it may.
    pub(crate) eligible: crate::cluster::Eligibility<S>,
}

/// Builds the task of an activation of the grain `key` reading `inbox`.
pub(crate) type Activate<I, S, F, Q> =
    fn(&SiloHandle<S>, <I as GrainInterface>::Key, Inbox<I, S, Q>, Lineage<S>) -> F;

/// The [lanes](GrainInterface::LANE) of pinned grains, beside their mailboxes.
#[derive_where(Clone; I::Key)]
#[derive_where(Default)]
pub(crate) struct Lanes<I: GrainInterface, S: Silo, R: 'static> {
    pub(crate) keys: HashMap<I::Key, Mailbox<I, S, R>>,
    /// That of a grain serving every key.
    pub(crate) any: Option<Mailbox<I, S, R>>,
}

pub(super) enum Hosting<I: GrainInterface, S: Silo, R: 'static> {
    Nothing,
    Pinned {
        keys: HashMap<I::Key, Mailbox<I, S, R>>,
        any: Option<Mailbox<I, S, R>>,
        lanes: Lanes<I, S, R>,
        /// The activator that finds the grains of other keys on other silos,
        /// and starts none.
        elsewhere: Option<Mailbox<ActivatorApi<I, S, R>, S>>,
        /// Whether pools serve the grains.
        pooled: bool,
    },
    Activated {
        activator: Mailbox<ActivatorApi<I, S, R>, S>,
        fencing: StandingSender<S>,
        asker: Asker<S>,
        places: Places<I, S>,
        handover: Option<crate::cluster::Handover<I, S, R>>,
        idle: Option<Duration>,
        deferral: Deferral,
        /// Whether the grains are stateless.
        stateless: bool,
    },
}

/// How silo `S` serves grains of interface `I`: through the fixed mailboxes
/// of pinned grains, or through the activator grain that starts activations
/// on demand. A host never changes once built.
pub struct Host<I: GrainInterface, S: Silo, R: 'static = <I as GrainInterface>::Request> {
    hosting: Hosting<I, S, R>,
    store_outlives_silo: bool,
}

impl<I: GrainInterface, S: Silo, R: 'static> fmt::Debug for Host<I, S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match &self.hosting {
            Hosting::Nothing => "nothing",
            Hosting::Pinned { .. } => "pinned",
            Hosting::Activated { .. } => "activated",
        };
        f.debug_struct("Host")
            .field("interface", &I::NAME)
            .field("hosting", &kind)
            .field("store_outlives_silo", &self.store_outlives_silo)
            .finish()
    }
}

impl<I: GrainInterface, S: Silo, R: 'static> Default for Host<I, S, R> {
    fn default() -> Self {
        Self::nothing()
    }
}

impl<I: GrainInterface, S: Silo, R: 'static> Host<I, S, R> {
    /// A host serving no grain: every message is handed back.
    #[must_use]
    pub const fn nothing() -> Self {
        Self {
            hosting: Hosting::Nothing,
            store_outlives_silo: true,
        }
    }

    pub(crate) fn pinned(
        keys: HashMap<I::Key, Mailbox<I, S, R>>,
        any: Option<Mailbox<I, S, R>>,
    ) -> Self {
        Self {
            hosting: Hosting::Pinned {
                keys,
                any,
                lanes: Lanes::default(),
                elsewhere: None,
                pooled: false,
            },
            store_outlives_silo: true,
        }
    }

    /// Pinned grains serving `keys`, and `elsewhere`, when given, finding
    /// those of other keys that other silos pin.
    pub(crate) fn pinned_beside(
        keys: HashMap<I::Key, Mailbox<I, S, R>>,
        elsewhere: Option<Mailbox<ActivatorApi<I, S, R>, S>>,
    ) -> Self {
        Self {
            hosting: Hosting::Pinned {
                keys,
                any: None,
                lanes: Lanes::default(),
                elsewhere,
                pooled: false,
            },
            store_outlives_silo: true,
        }
    }

    /// This host, whose pinned grains pools serve.
    pub(crate) fn pooled(mut self) -> Self {
        if let Hosting::Pinned { pooled, .. } = &mut self.hosting {
            *pooled = true;
        }
        self
    }

    /// This host, whose pinned grains have `beside` their mailboxes these
    /// lanes.
    pub(crate) fn with_lanes(mut self, beside: Lanes<I, S, R>) -> Self {
        if let Hosting::Pinned { lanes, .. } = &mut self.hosting {
            *lanes = beside;
        }
        self
    }

    pub(crate) fn activated(
        activator: Mailbox<ActivatorApi<I, S, R>, S>,
        (fencing, asker): (StandingSender<S>, Asker<S>),
        places: Places<I, S>,
        handover: Option<crate::cluster::Handover<I, S, R>>,
        (idle, deferral): (Option<Duration>, Deferral),
        stateless: bool,
    ) -> Self {
        Self {
            hosting: Hosting::Activated {
                activator,
                fencing,
                asker,
                places,
                handover,
                idle,
                deferral,
                stateless,
            },
            store_outlives_silo: true,
        }
    }

    /// This host, of grains whose store outlives the silo or does not.
    pub(crate) fn stored(self, outlives_silo: bool) -> Self {
        Self {
            store_outlives_silo: outlives_silo,
            ..self
        }
    }

    /// Whether what the grains hosted here save outlives this silo, as the
    /// [`Stores`](crate::Stores) they were hosted with says: `true` for
    /// grains hosted without one.
    ///
    /// When it does not, a grain may defer a save it would otherwise wait
    /// for, as [`Reminders`](crate::Reminders) does when a reminder starts. A
    /// crash of the silo, which any grain that panics causes, or a later save
    /// the store refuses or does not answer, then loses what was deferred.
    #[must_use]
    pub const fn store_outlives_silo(&self) -> bool {
        self.store_outlives_silo
    }

    /// A host reaching the same pinned grains, for another silo of the same
    /// type in this process, such as a store or directory backend that two
    /// silos share. `None` for hosts that start activations, which belong
    /// to their own silo.
    ///
    /// Only the pinned grains are shared. The other silo hands back messages
    /// for a key that none of them serves, even when a third silo pins it,
    /// as what finds it there belongs to the silo that called
    /// [`pin`](crate::shared::pin) or [`pool`](crate::shared::pool). Nor does
    /// it advertise the grains, or serve them to other silos.
    ///
    /// Sharing a store does not change what the grains saved in it were told
    /// of it: host them with [`Stores`](crate::Stores) that answer `true` to
    /// [`outlives_silo`](crate::Stores::outlives_silo), which
    /// [`MemoryStores`](crate::MemoryStores) do not.
    #[must_use]
    pub fn share(&self) -> Option<Self> {
        match &self.hosting {
            Hosting::Nothing => Some(Self::nothing()),
            Hosting::Pinned {
                keys, any, lanes, ..
            } => Some(Self::pinned(keys.clone(), any.clone()).with_lanes(lanes.clone())),
            Hosting::Activated { .. } => None,
        }
    }

    /// Whether each silo hosting such grains serves them by itself, as pools
    /// and stateless grains do, or one silo does for all.
    pub(crate) const fn sharing(&self) -> Sharing {
        match &self.hosting {
            Hosting::Pinned { pooled: true, .. }
            | Hosting::Activated {
                stateless: true, ..
            } => Sharing::Each,
            Hosting::Nothing | Hosting::Pinned { .. } | Hosting::Activated { .. } => Sharing::One,
        }
    }

    pub(crate) const fn idle(&self) -> Option<Duration> {
        match &self.hosting {
            Hosting::Activated { idle, .. } => *idle,
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }

    pub(crate) const fn deferral(&self) -> Deferral {
        match &self.hosting {
            Hosting::Activated { deferral, .. } => *deferral,
            Hosting::Nothing | Hosting::Pinned { .. } => Deferral::NEVER,
        }
    }

    /// The activator that knows where grains live: the one that starts them
    /// here, or, beside pinned grains, the one that only finds others on
    /// other silos.
    pub(crate) const fn activator(&self) -> Option<&Mailbox<ActivatorApi<I, S, R>, S>> {
        match &self.hosting {
            Hosting::Activated { activator, .. } => Some(activator),
            Hosting::Pinned { elsewhere, .. } => elsewhere.as_ref(),
            Hosting::Nothing => None,
        }
    }

    /// How a request a fenced activation hands back crosses to the silo
    /// that took its grain over, when it can.
    pub(crate) const fn handover(&self) -> Option<crate::cluster::Handover<I, S, R>> {
        match &self.hosting {
            Hosting::Activated { handover, .. } => *handover,
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }

    /// Where the activator hears how the silo's lease stands, which it
    /// reads before every turn.
    pub(crate) const fn fencing(&self) -> Option<&StandingSender<S>> {
        match &self.hosting {
            Hosting::Activated { fencing, .. } => Some(fencing),
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }

    /// Where the activations tell their activator what they lost, for the
    /// drains.
    pub(crate) const fn asker(&self) -> Option<&Asker<S>> {
        match &self.hosting {
            Hosting::Activated { asker, .. } => Some(asker),
            Hosting::Nothing | Hosting::Pinned { .. } => None,
        }
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo, R: From<I::Request> + 'static> Host<I, S, R> {
    /// Which grains the silo advertises it may host: those its pinned grains
    /// serve, or those the placement allows here, and none when the silo only
    /// reaches them. Keys are encoded by `codec` in at most `size.limit` bytes.
    pub(crate) fn eligible(
        &self,
        silo: &SiloHandle<S>,
        codec: &CodecOf<S>,
        size: FrameSize,
    ) -> Vec<Eligible<BufferOf<S>>>
    where
        CodecOf<S>: Encode<I::Key>,
    {
        match &self.hosting {
            Hosting::Nothing => Vec::new(),
            Hosting::Pinned { any: Some(_), .. } => alloc::vec![Eligible::AnyKey],
            Hosting::Pinned {
                keys, any: None, ..
            } => keys
                .keys()
                .filter_map(|key| encode(codec, key, size))
                .map(Eligible::Key)
                .collect(),
            Hosting::Activated { places, .. } => (places.eligible)(silo, codec, size),
        }
    }

    /// Whether the grain `key` may live here, rather than only be reached.
    pub(crate) fn may_host(&self, silo: &SiloHandle<S>, key: &I::Key) -> bool {
        match &self.hosting {
            Hosting::Nothing => false,
            Hosting::Pinned { keys, any, .. } => any.is_some() || keys.contains_key(key),
            Hosting::Activated { places, .. } => (places.allows)(silo, key),
        }
    }

    /// Whether the grain `key` runs on this silo whatever becomes of its
    /// drains, as pinned, pooled and stateless grains do.
    pub(crate) fn keeps(&self, silo: &SiloHandle<S>, key: &I::Key) -> bool {
        let keeps = match &self.hosting {
            Hosting::Nothing => false,
            Hosting::Pinned { .. } => true,
            Hosting::Activated { stateless, .. } => *stateless,
        };
        keeps && self.may_host(silo, key)
    }

    /// The mailbox of the pinned grain that serves every key, if there is one.
    pub(crate) const fn pinned_everywhere(&self) -> Option<&Mailbox<I, S, R>> {
        match &self.hosting {
            Hosting::Pinned { any, .. } => any.as_ref(),
            Hosting::Nothing | Hosting::Activated { .. } => None,
        }
    }

    /// Where a request for the grain `key` goes, as decided without
    /// waiting.
    pub(crate) fn target(&self, silo: &SiloHandle<S>, key: &I::Key) -> Target<'_, I, S, R> {
        match &self.hosting {
            Hosting::Nothing => Target::Refused,
            Hosting::Pinned {
                keys,
                any,
                elsewhere,
                ..
            } => match (keys.get(key).or(any.as_ref()), elsewhere) {
                (Some(mailbox), _) => Target::Grain(mailbox),
                (None, Some(activator)) if silo.network().is_some() => Target::Activator(activator),
                (None, _) => Target::Refused,
            },
            Hosting::Activated {
                activator, places, ..
            } => {
                if (places.allows)(silo, key) || silo.network().is_some() {
                    Target::Activator(activator)
                } else {
                    Target::Refused
                }
            }
        }
    }

    /// Queue `value`, wrapped into an envelope, for the pinned grain `key`
    /// without waiting. Hands `value` back when the silo cannot take it now:
    /// no pinned grain serves the key, or its mailbox is full or closed.
    pub(crate) fn try_deliver<T>(
        &self,
        silo: &SiloHandle<S>,
        key: I::Key,
        value: T,
        wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
    ) -> Result<(), T> {
        deliver_first([self.mailbox(silo, &key)], key, value, wrap)
    }

    /// The mailbox of the pinned grain `key`.
    pub(crate) fn mailbox(&self, silo: &SiloHandle<S>, key: &I::Key) -> Option<&Mailbox<I, S, R>> {
        match self.target(silo, key) {
            Target::Refused | Target::Activator(_) => None,
            Target::Grain(mailbox) => Some(mailbox),
        }
    }

    /// [`try_deliver`](Self::try_deliver) for what nobody could be told to
    /// send again, which goes into the [lane](GrainInterface::LANE) of the
    /// pinned grain `key` while its mailbox is full. Hands `value` back when
    /// that has no room either: the grain is gone or has no lane, or the
    /// binding bounds that too.
    pub(crate) fn try_deliver_beside<T>(
        &self,
        silo: &SiloHandle<S>,
        key: I::Key,
        value: T,
        wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
    ) -> Result<(), T> {
        let lane = match &self.hosting {
            Hosting::Pinned { lanes, .. } => lanes.keys.get(&key).or(lanes.any.as_ref()),
            Hosting::Nothing | Hosting::Activated { .. } => None,
        };
        deliver_first([self.mailbox(silo, &key), lane], key, value, wrap)
    }
}

/// Queue `value`, wrapped into an envelope, in the first of `ways` that has
/// room, or hand it back.
pub(super) fn deliver_first<const N: usize, I, S, R, T>(
    ways: [Option<&Mailbox<I, S, R>>; N],
    key: I::Key,
    value: T,
    wrap: impl FnOnce(I::Key, T) -> Envelope<I, S>,
) -> Result<(), T>
where
    I: GrainInterface,
    S: Silo,
    R: From<I::Request> + 'static,
{
    let permit = ways
        .into_iter()
        .flatten()
        .find_map(ChannelsOf::<S>::try_reserve);
    let Some(permit) = permit else {
        return Err(value);
    };
    ChannelsOf::<S>::send(permit, wrap(key, value).into_mailbox());
    Ok(())
}

/// Where a request goes: nowhere, straight into a grain's mailbox, or
/// through the activator of its interface.
pub(crate) enum Target<'a, I: GrainInterface, S: Silo, R: 'static> {
    Refused,
    Grain(&'a Mailbox<I, S, R>),
    Activator(&'a Mailbox<ActivatorApi<I, S, R>, S>),
}
