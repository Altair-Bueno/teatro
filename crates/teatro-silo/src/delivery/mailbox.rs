//! Waiting for room in a mailbox.

use core::future::Future;
use core::hash::Hash;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::GrainInterface;
use teatro::system::Frame;
use teatro::system::IngressApi;
use teatro::system::Kind;
use teatro::system::Receive;

use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::PeerOf;
use crate::cluster::Reach;
use crate::delivery::Delivery;
use crate::delivery::times::until;
use crate::flavor::Carries;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::ReplySender;
use crate::host::Sink;
use crate::host::Target;

type SenderOf<S, T> = <ChannelsOf<S> as crate::binding::Channels>::Sender<T>;

/// What the silo's ingress takes in.
pub(super) type Incoming<S> = Envelope<IngressApi<BufferOf<S>, PeerOf<S>>, S>;

impl<F> Delivery<F> {
    /// Room in `mailbox` once it has some; `None` when it closed, or
    /// had none until `until`, if given.
    pub(super) fn reserve<'a, S, T>(
        silo: &'static S,
        mailbox: &'a SenderOf<S, T>,
        until: Option<Duration>,
    ) -> impl Future<Output = Option<<ChannelsOf<S> as crate::binding::Channels>::Permit<'a, T>>>
    where
        S: Silo,
        T: 'static,
        F: Carries<T, ChannelsOf<S>>,
    {
        let reserve = F::reserve(mailbox);
        let timeout = until.map(|until| {
            let wait = until.saturating_sub(silo.binding().now());
            silo.binding().sleep(wait)
        });
        async move {
            let Some(timeout) = timeout else {
                return reserve.await;
            };
            match select(pin!(reserve), pin!(timeout)).await {
                Either::Left((permit, _)) => permit,
                Either::Right(((), _)) => None,
            }
        }
    }

    /// Wait until `mailbox` has room, or `until`, then queue
    /// `wrap(value)`. Hands `value` back when the mailbox closed or
    /// stayed full.
    pub(crate) async fn offer<S, T, U>(
        silo: &'static S,
        mailbox: SenderOf<S, T>,
        until: Duration,
        value: U,
        wrap: impl FnOnce(U) -> T,
    ) -> Result<(), U>
    where
        S: Silo,
        T: 'static,
        F: Carries<T, ChannelsOf<S>>,
    {
        if let Some(permit) = ChannelsOf::<S>::try_reserve(&mailbox) {
            ChannelsOf::<S>::send(permit, wrap(value));
            return Ok(());
        }
        match Self::reserve(silo, &mailbox, Some(until)).await {
            Some(permit) => {
                ChannelsOf::<S>::send(permit, wrap(value));
                Ok(())
            }
            None => Err(value),
        }
    }

    /// [`offer`](Self::offer), waiting `timeout` from now for room, or without
    /// limit when `timeout` is `None`.
    pub(crate) async fn offer_for<S, T, U>(
        silo: &'static S,
        mailbox: SenderOf<S, T>,
        timeout: Option<Duration>,
        value: U,
        wrap: impl FnOnce(U) -> T,
    ) -> Result<(), U>
    where
        S: Silo,
        T: 'static,
        F: Carries<T, ChannelsOf<S>>,
    {
        let Some(timeout) = timeout else {
            return match Self::reserve(silo, &mailbox, None).await {
                Some(permit) => {
                    ChannelsOf::<S>::send(permit, wrap(value));
                    Ok(())
                }
                None => Err(value),
            };
        };
        let until = silo.binding().now().saturating_add(timeout);
        Self::offer(silo, mailbox, until, value, wrap).await
    }

    /// Queue `value`, wrapped into an envelope, for the silo's
    /// ingress [aside](crate::cluster::Network) from the mailbox its
    /// peers may fill, waiting for the room only a binding that
    /// bounds unbounded channels too may lack, until `until` if
    /// given. Hands `value` back when none came by then, or the silo
    /// has no network. The ingress itself never awaits this, as it is
    /// who makes the room.
    pub(crate) async fn aside<S, U>(
        silo: &'static S,
        until: Option<Duration>,
        value: U,
        wrap: impl FnOnce(U) -> Incoming<S>,
    ) -> Result<(), U>
    where
        S: Silo,
        F: Carries<Incoming<S>, ChannelsOf<S>>,
    {
        let room = silo
            .network()
            .map(|network| Self::reserve(silo, &network.aside, until));
        let Some(room) = room else {
            return Err(value);
        };
        match room.await {
            Some(permit) => {
                ChannelsOf::<S>::send(permit, wrap(value));
                Ok(())
            }
            None => Err(value),
        }
    }

    /// Hand `frame` to the silo's own ingress, as if this silo had
    /// received it, telling `receipt` whether the silo handed it on:
    /// its grain's mailbox holds it, or the link of the silo holding
    /// the grain took it. Whether the ingress has it.
    pub(crate) async fn reroute<S>(
        silo: &'static S,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        receipt: Sink<S>,
    ) -> bool
    where
        S: Silo,
        F: Carries<Incoming<S>, ChannelsOf<S>>,
    {
        let Some(from) = silo.network().map(|network| network.me.clone()) else {
            return false;
        };
        let queued = Self::aside(silo, None, Receive { from, frame }, |msg| {
            Envelope::new((), msg.into(), receipt, None)
        })
        .await;
        queued.is_ok()
    }

    /// Queue `frame`, which a link read from `from`, for the silo's
    /// ingress, which tells `receipt` whether the silo took it. When
    /// the ingress's mailbox is full, a call is refused at once, and
    /// any other frame is queued as its [overflow], to be declined if the
    /// ingress gets to it only after `until`. Whether it was queued.
    ///
    /// [overflow]: crate::cluster::Network
    pub(crate) async fn admit<S>(
        silo: &'static S,
        from: PeerOf<S>,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        receipt: ReplySender<S>,
        until: Duration,
    ) -> bool
    where
        S: Silo,
        F: Carries<Incoming<S>, ChannelsOf<S>>,
    {
        let call = matches!(frame.header.kind, Kind::Call(_));
        let value = (Receive { from, frame }, receipt);
        let queued = match silo.network() {
            Some(network) => network
                .ingress
                .try_deliver(silo, (), value, |key, (msg, receipt)| {
                    Envelope::new(key, msg.into(), Sink::awaiting(receipt), None)
                }),
            None => return false,
        };
        match queued {
            Ok(()) => true,
            Err(_) if call => false,
            Err((msg, receipt)) => {
                let room = silo
                    .network()
                    .map(|network| Self::reserve(silo, &network.overflow, Some(until)));
                let Some(room) = room else {
                    return false;
                };
                let Some(permit) = room.await else {
                    return false;
                };
                let envelope = Envelope::new((), msg.into(), Sink::awaiting(receipt), Some(until));
                ChannelsOf::<S>::send(permit, envelope);
                true
            }
        }
    }

    /// Queue `value`, wrapped into an envelope, for the pinned grain
    /// `key` that `host` serves, waiting while its mailbox is full
    /// until the response timeout or `deadline`.
    pub(crate) async fn to_pinned<J, S, R, T>(
        silo: &'static S,
        host: Reach<J, S, R>,
        key: J::Key,
        value: T,
        deadline: Option<Duration>,
        wrap: impl FnOnce(J::Key, T) -> Envelope<J, S>,
    ) -> Result<(), T>
    where
        J: GrainInterface<Key: Hash>,
        S: Silo,
        R: From<J::Request> + 'static,
        T: 'static,
        F: Carries<Envelope<J, S, R>, ChannelsOf<S>>,
    {
        let mailbox = {
            let Some(host) = host(silo) else {
                return Err(value);
            };
            match host.target(silo, &key) {
                Target::Grain(mailbox) => Some(mailbox.clone()),
                Target::Refused | Target::Activator(_) => None,
            }
        };
        let Some(mailbox) = mailbox else {
            return Err(value);
        };
        Self::offer(
            silo,
            mailbox,
            until(silo, deadline),
            (key, value),
            |(key, value)| wrap(key, value).into_mailbox(),
        )
        .await
        .map_err(|(_, value)| value)
    }
}

/// A message to the silo's ingress nobody awaits the outcome of.
pub(super) fn internal<S, M>(msg: M) -> Incoming<S>
where
    S: Silo,
    M: Into<<IngressApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request>,
{
    Envelope::internal((), msg.into())
}
