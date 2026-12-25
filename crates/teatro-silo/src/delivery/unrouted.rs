//! Calls to grains that this silo does not route, and frames that came back.

use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::CallError;
use teatro::Message;
use teatro::runtime::Fingerprint;
use teatro::system::DirectoryApi;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Located;
use teatro::system::Receive;
use teatro::system::Respond;
use teatro::system::Retry;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::Callee;
use crate::cluster::Found;
use crate::cluster::Loss;
use crate::cluster::Network;
use crate::cluster::PeerOf;
use crate::cluster::Sort;
use crate::cluster::found;
use crate::context::Called;
use crate::context::deadline_of;
use crate::delivery::Delivery;
use crate::delivery::leave::Leaving;
use crate::delivery::link::Offered;
use crate::delivery::link::Terms;
use crate::delivery::link::To;
use crate::delivery::mailbox::Incoming;
use crate::delivery::mailbox::internal;
use crate::delivery::message::answered;
use crate::delivery::times::until;
use crate::delivery::times::wait_out;
use crate::delivery::turn::Turn;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::handle::SiloHandle;
use crate::held_back::HeldBack;
use crate::held_back::Unrouted;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::ReplySender;
use crate::host::Sink;

impl<F> Delivery<F> {
    /// Send message `M`, encoded as `payload`, to the grain under the
    /// encoded `key` of an interface this silo does not route, known
    /// by its fingerprint and version in `to`: to the silo the
    /// directory names for that grain, returning its outcome to
    /// await, or why the message went nowhere. When that is this
    /// silo, which may host the grain all the same, the message goes
    /// through its own ingress, as one from another silo would. One
    /// response timeout from now covers the directory's answer, the
    /// call and its outcome, and the message expires with it, when
    /// nobody awaits its outcome any more.
    ///
    /// While the directory names this silo and it is fenced, or knows
    /// no silo for the grain because of a drain, the message waits
    /// here, without a turn, and the directory is asked again, until
    /// its time runs out: what kept it back last names its loss then.
    /// Once a drain is known, it waits as well while the directory
    /// knows no silo for the grain any more, or does not answer.
    /// One that may have run is not sent again.
    pub(crate) async fn call_unrouted<S, M>(
        silo: &SiloHandle<S>,
        (interface, version): (Fingerprint, u16),
        key: BufferOf<S>,
        payload: BufferOf<S>,
    ) -> Result<Called<S, ()>, Loss>
    where
        S: Silo,
        M: Message,
        F: Crosses<S>,
        F: Carries<Envelope<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>,
        F: Carries<Incoming<S>, ChannelsOf<S>>,
    {
        let ends = until(silo, None);
        let deadline = deadline_of::<S, M>(silo, Some(ends));
        let me = silo.network().ok_or(Loss::Unserved)?.me.clone();
        let (sender, mut receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
        let to = (interface, version, Fingerprint::message::<M>());
        let mut terms = Terms::awaited(deadline, ends, answered::<S>(), true);
        let leaves_by = terms.leaves_by();
        let mut sink = Sink::calling(sender, answered::<S>(), ends, false);
        let mut turn = None::<Turn<S>>;
        let mut kept = HeldBack::default();
        loop {
            let located = Self::located(silo, (interface, version), key.clone(), ends).await;
            let about = (interface.get(), key.as_ref());
            let holder = match located.map(|located| found(silo, located, about, &[])) {
                Some(Found::At(holder)) if holder != me => holder,
                located => {
                    let waits_until = turn.as_ref().map(|turn| turn.ends);
                    let (reply, place) = (sink.awaited(), sink.place());
                    sink.release();
                    let entered = match (located, reply) {
                        (None, _) => Err(Unrouted::Silent),
                        (Some(Found::Draining), _) => Err(Unrouted::Draining),
                        (Some(Found::Nowhere), _) => Err(Unrouted::Nowhere),
                        (Some(Found::At(_)), None) => Err(Unrouted::Here(crate::Declined::Busy)),
                        (Some(Found::At(me)), Some(reply)) => {
                            let deadline = deadline.into_iter().chain(waits_until).min();
                            let sent = (key.clone(), payload.clone());
                            Self::enter(silo, me, to, sent, (reply, place), (deadline, ends)).await
                        }
                    };
                    if let Some(turn) = turn.take() {
                        Self::step_aside(silo, turn).await;
                    }
                    let Err(why) = entered else {
                        return Ok(Called::spanned(receiver, ends));
                    };
                    let stopped =
                        |network: &Network<S>| ChannelsOf::<S>::room(&network.aside).is_none();
                    if silo.network().is_none_or(stopped) {
                        return Err(Loss::Refused);
                    }
                    let wait = kept.wait_for(why)?;
                    if !wait_out(silo, wait, leaves_by).await {
                        return Err(kept.loss(Loss::Unreachable));
                    }
                    let sender;
                    (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                    sink = Sink::calling(sender, answered::<S>(), ends, false);
                    if let Some(place) = place {
                        sink.keep_place(place);
                    }
                    continue;
                }
            };
            kept.clear();
            let sending = Self::transmit_encoded(
                silo,
                To(holder),
                to,
                key.clone(),
                payload.clone(),
                sink,
                &mut terms,
                turn.take(),
            );
            match alloc::boxed::Box::pin(sending).await {
                Offered::Sent => return Ok(Called::spanned(receiver, ends)),
                Offered::Look((), unsent, granted) => {
                    sink = unsent;
                    turn = Some(granted);
                }
                Offered::Retry((), _) => return Err(Loss::Unreachable),
                Offered::Failed((), _, loss) => return Err(loss),
                Offered::Unconfirmed((), sink) => {
                    sink.fail(CallError::NoReply);
                    return Ok(Called::spanned(receiver, ends));
                }
            }
        }
    }

    /// Where the directory says the grain `key` of the interface and
    /// version given lives, if it answers until `ends`.
    pub(crate) async fn located<S>(
        silo: &SiloHandle<S>,
        (interface, version): (Fingerprint, u16),
        key: BufferOf<S>,
        ends: Duration,
    ) -> Option<Located<PeerOf<S>>>
    where
        S: Silo,
        F: Crosses<S>,
        F: Carries<Envelope<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>, ChannelsOf<S>>,
    {
        let locate = teatro::system::Locate::new(interface, version, key);
        let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
        Self::to_pinned(
            silo,
            crate::cluster::directory::<S>,
            (),
            locate,
            Some(ends),
            |key, locate| Envelope::new(key, locate.into(), Sink::awaiting(sender), None),
        )
        .await
        .ok()?;
        Called::ending(receiver, ends).reply(silo).await.ok()
    }

    /// Hand a call, already encoded, to the ingress of this silo,
    /// `me`, as if another silo had sent it, except that no mailbox
    /// its peers filled refuses it, its reply going to `reply`, and
    /// with the `place` it has if it asked to leave before; why it went
    /// nowhere if the grain did not take it. Without word of that until
    /// `ends`, it may have. `to` is as for [`transmit_encoded`](Self::transmit_encoded).
    async fn enter<S>(
        silo: &SiloHandle<S>,
        me: PeerOf<S>,
        (interface, version, message): (Fingerprint, u16, Fingerprint),
        (key, payload): (BufferOf<S>, BufferOf<S>),
        (reply, place): (ReplySender<S>, Option<u64>),
        (deadline, ends): (Option<Duration>, Duration),
    ) -> Result<(), Unrouted>
    where
        S: Silo,
        F: Crosses<S>,
        F: Carries<Incoming<S>, ChannelsOf<S>>,
    {
        let to = Callee { interface, key };
        let sort = Sort::Call {
            reply,
            decode: answered::<S>(),
        };
        let expected = Self::expect(silo, to, sort, deadline, (false, place)).await;
        let Leaving { to, id, .. } = expected.map_err(|_refusal| Unrouted::Unasked)?;
        let now = silo.binding().now();
        let frame = Frame {
            header: Header {
                interface,
                version,
                message,
                kind: Kind::Call(id),
                ttl: deadline.map(|deadline| deadline.saturating_sub(now)),
                waits: Some(ends.saturating_sub(now)),
                leave: None,
                hops: 0,
                trace: crate::cluster::sender::<S>(silo),
            },
            key: to.key,
            payload,
            continuation: None,
            peer: None,
            id: None,
        };
        let (sender, receipt) = crate::context::receipt_for_drop_and_decline::<S>();
        let until = until(silo, deadline);
        let received = Receive { from: me, frame };
        let timeout = silo.binding().sleep(ends.saturating_sub(now));
        let mut entered = false;
        let entering = async {
            Self::aside(silo, None, received, |msg| {
                Envelope::new((), msg.into(), Sink::awaiting(sender), Some(until))
            })
            .await
            .map_err(|_| Unrouted::Unasked)?;
            entered = true;
            crate::context::taken::<S>(receipt, true)
                .await
                .map_err(Unrouted::Here)
        };
        let taken = match select(pin!(entering), pin!(timeout)).await {
            Either::Left((taken, _)) => Some(taken),
            Either::Right(((), _)) => None,
        };
        let taken = match taken {
            Some(taken) => taken,
            None if entered => Ok(()),
            None => Err(Unrouted::Unasked),
        };
        if taken.is_err() {
            Self::forget(silo, id).await;
        }
        taken
    }

    /// Deliver `frame` again, a request that the peer `from` refused,
    /// being fenced or, when `wait` is zero, because of a drain, or
    /// that never reached it, once `wait` passed, or the silo's
    /// [`fenced_retry`](crate::ClusterConfig::fenced_retry) if that is
    /// longer, unless it goes `at_once`; or, with [`Loss::Full`], one whose
    /// grain was full, once it is its turn: through the silo's ingress,
    /// wherever its grain lives then. The ingress has it from now on, so that a
    /// drain waits for it. A frame whose time runs out first is given up: a
    /// call learns it has no reply, and the silo [hears](Silo::undelivered) of
    /// it as `loss`. So it does at once when the ingress takes nothing any
    /// more, as the silo stopped.
    pub(crate) async fn retry<S>(
        silo: &SiloHandle<S>,
        from: PeerOf<S>,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        (wait, at_once): (Duration, bool),
        loss: Loss,
    ) where
        S: Silo,
        F: Carries<Incoming<S>, ChannelsOf<S>>,
    {
        let drained = loss == Loss::Drained;
        let kept = Self::aside(
            silo,
            None,
            Retry {
                from,
                frame,
                wait,
                loss,
                drained,
                at_once,
            },
            internal,
        )
        .await;
        if let Err(retry) = kept {
            crate::cluster::lose_returned(silo, &retry.from, &retry.frame, retry.loss);
        }
    }

    /// Hand `frame`, which says that a call has no reply or no
    /// outcome, to this silo's ingress, for `origin`: it hands it to
    /// the link to that silo if it is another one, and a drain waits
    /// for that.
    pub(crate) async fn unanswered<S>(
        silo: &SiloHandle<S>,
        origin: PeerOf<S>,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
    ) where
        S: Silo,
        F: Carries<Incoming<S>, ChannelsOf<S>>,
    {
        if silo.network().is_some_and(|network| network.me == origin) {
            let _ingress_has_it = Self::reroute(silo, frame, Sink::ignore()).await;
        } else {
            let respond = Respond { to: origin, frame };
            let _ingress_gone = Self::aside(silo, None, respond, internal).await;
        }
    }
}
