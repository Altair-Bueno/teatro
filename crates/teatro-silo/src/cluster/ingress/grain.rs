//! The ingress grain, and joining the cluster that starts it.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::future::poll_fn;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use duplicate::duplicate;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;
use hashbrown::HashMap;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Pinned;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Allow;
use teatro::system::CallId;
use teatro::system::Continuation;
use teatro::system::DirectoryApi;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::IngressApi;
use teatro::system::IngressApiRequest;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Receive;
use teatro::system::Respond;
use teatro::system::Retry;
use teatro::system::SpawnApi;

use super::Attempt;
use super::Inbound;
use super::Joins;
use super::Passage;
use super::inbound::start;
use super::membership::Advert;
use super::membership::Membership;
use super::membership::alarmed;
use super::membership::steer;
use super::membership::warn_of_short_timeout;
use super::receipts::call_of;
use super::receipts::decline;
use super::receipts::lose;
use super::receipts::lose_returned;
use super::receipts::need_of;
use super::receipts::outcome_frame;
use super::receipts::route_for;
use super::receipts::took;
use super::receipts::turn_of;
use super::relay::Keeping;
use super::relay::Kept;
use super::relay::Relay;
use super::relay::Relaying;
use super::relay::answer_frame;
use super::requests::Incoming;
use super::requests::Requests;
use super::requests::shutting;
use crate::PinsAll;
use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::binding::Spawn;
use crate::cluster::Answer;
use crate::cluster::BufferOf;
use crate::cluster::Callee;
use crate::cluster::Calls;
use crate::cluster::CallsApi;
use crate::cluster::GivenBack;
use crate::cluster::Joining;
use crate::cluster::Landing;
use crate::cluster::Loss;
use crate::cluster::Network;
use crate::cluster::PeerOf;
use crate::cluster::Queues;
use crate::cluster::Served;
use crate::config::ClusterConfig;
use crate::config::HostConfig;
use crate::crash::fatal;
use crate::delivery;
use crate::delivery::Delivery;
use crate::delivery::Need;
use crate::delivery::Times;
use crate::delivery::Turn;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::SendSilo;
use crate::flavor::Shared;
use crate::flavor::Spawns;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::DeadlineReceiver;
use crate::host::DeadlineSender;
use crate::host::Done;
use crate::host::Drained;
use crate::host::Envelope;
use crate::host::Fence;
use crate::host::Finished;
use crate::host::Hold;
use crate::host::Hooks;
use crate::host::Host;
use crate::host::Inbox;
use crate::host::Mailbox;
use crate::host::Owed;
use crate::host::Reached;
use crate::host::ReceiptSender;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Sink;
use crate::host::Stop;
use crate::host::Stopper;
use crate::spawner::Refused;
use crate::spawner::try_spawn_detached;

/// The grain behind the silo's [`IngressApi`]: links hand it every frame
/// they read. It files replies with the silo's calls grain, and hands each
/// request to a task of type `F` that delivers it to its grain, so a busy
/// grain never holds up the frames behind it. Whoever made a call it cannot
/// deliver hears whether the call may have run.
pub struct Ingress<S: Silo, F> {
    pub(crate) inbound: HashMap<Fingerprint, Inbound<S>>,
    pub(crate) reached: HashMap<Fingerprint, Reached<S>>,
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

impl<S: Silo, F> Ingress<S, F> {
    /// The ingress of the hosts that `served` and `reached` name, and what the
    /// silo advertises of them.
    fn open(
        silo: &SiloHandle<S>,
        served: Vec<Served<S>>,
        reached: Vec<(Fingerprint, Reached<S>)>,
    ) -> (Vec<Advert<S>>, Self) {
        let adverts = served
            .iter()
            .map(|served| {
                let sharing = (served.sharing)(silo);
                (
                    served.interface,
                    served.version,
                    served.eligibility,
                    sharing,
                )
            })
            .collect();
        let ingress = Self {
            inbound: served
                .into_iter()
                .map(|served| (served.interface, served.inbound))
                .collect(),
            reached: reached.into_iter().collect(),
            tasks: PhantomData,
        };
        (adverts, ingress)
    }
}

impl<S: Silo, F: 'static> Grain for Ingress<S, F> {
    type Interface = IngressApi<BufferOf<S>, PeerOf<S>>;
    type Error = core::convert::Infallible;
}

impl<S: Silo, F: 'static> Pinned for Ingress<S, F> {}

/// What [`shared::network`](crate::shared::network) and
/// [`local::network`](crate::local::network) ask of what a silo joins a cluster
/// with: the one bound that lets code generic over the silo call them.
///
/// Every [`Joining`] is one on a silo that routes the
/// [`SpawnApi`](teatro::system::SpawnApi) of `F` and whose binding runs the
/// tasks of `F`. For [`Shared`](crate::Shared), what the silo holds to serve
/// other silos must be `Send` too. There is nothing to implement.
pub trait Connects<S: Silo, F: Flavor>: Sized {
    /// See [`shared::network`](crate::shared::network).
    fn connect(self, boot: &mut Boot<S>) -> Network<S>;
}

impl<F, S> Connects<S, F> for Joining<S>
where
    F: Joins<S>
        + Spawns<S::Binding>
        + Makes<Relaying<S>>
        + Makes<Running<F, S>>
        + Makes<Renewing<F, S>>,
    S: Silo + Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
    Calls<S>: PinsAll<S, F> + Grain<Interface = CallsApi<S>>,
{
    fn connect(self, boot: &mut Boot<S>) -> Network<S> {
        let Self {
            me,
            codec,
            seed,
            config,
            links,
            directory,
        } = self;
        let (calls, landing, allowed) = answering::<F, S>(boot, &me, &config);
        let (mailbox, inbox) = ChannelsOf::<S>::channel(config.ingress_mailbox);
        let (aside, own) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let (overflow, overflowed) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let ingress = Host::pinned(HashMap::new(), Some(mailbox));
        let (withdraw, withdrawn) = ChannelsOf::<S>::channel(Capacity::ONE);
        let (depart, left) = ChannelsOf::<S>::channel(Capacity::ONE);
        let (window, windows) = ChannelsOf::<S>::channel(Capacity::ONE);
        let (alarm, alarms) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let (outlasted, outlasting) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let (announce, began) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let (serving, serves) = ChannelsOf::<S>::channel(Capacity::ONE);
        let (retire, retired) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let shutting = shutting(boot);
        boot.on_fence(alarmed::<S>);
        let (lease, renew_every, limit) =
            (config.lease, config.renew_every, config.ingress_requests);
        // What the directory says of a grain reaches its activator in a
        // task, which only the silo's spawner runs.
        let spawns = |silo: &SiloHandle<S>| {
            <S as Route<SpawnApi<<F as Flavor>::Boxed<()>>>>::host(silo)
                .mailbox(silo, &())
                .is_some()
        };
        boot.join(spawns, move |silo, hooks| {
            warn_of_short_timeout::<S>(silo, renew_every);
            let Hooks {
                reached,
                fences,
                served,
            } = hooks;
            let (adverts, ingress) = Ingress::open(silo, served, reached);
            let membership = Membership::<F, S>::new(adverts, lease, renew_every);
            let requests = Requests::new(
                [inbox, own, overflowed, allowed],
                (began, serves),
                retired,
                shutting,
                limit,
            );
            let ingress = F::task(Running {
                desk: Desk {
                    ingress,
                    flavor: PhantomData::<F>,
                },
                requests,
                silo: silo.waiting(),
            });
            F::spawn(silo.binding(), ingress).map_err(|_task| Refused)?;
            let renewing = F::task(Renewing {
                membership,
                fences,
                alarms: (alarms, outlasting),
                withdrawn,
                left: (left, windows),
                silo: silo.waiting(),
            });
            F::spawn(silo.binding(), renewing).map_err(|_task| Refused)
        });
        Desk::<F, S>::hook(boot, announce, window, (withdraw, depart), retire);
        Network {
            me,
            codec,
            seed,
            max_forwards: config.max_forwards,
            fence_margin: config.fence_margin,
            fenced_retry: config.fenced_retry,
            refusal_margin: config.refusal_margin,
            alarm,
            outlasted,
            serving,
            links,
            directory,
            calls,
            landing,
            ingress,
            aside,
            overflow,
        }
    }
}

/// Start the silo's calls grain on the silo `me` as `config` says. Returns its
/// host, where the links tell it what landed, and where the ingress hears what
/// it [allows](Allow).
fn answering<F, S>(
    boot: &mut Boot<S>,
    me: &PeerOf<S>,
    config: &ClusterConfig,
) -> (Host<CallsApi<S>, S>, Landing<S>, Incoming<S>)
where
    F: Flavor,
    S: Silo,
    Calls<S>: PinsAll<S, F> + Grain<Interface = CallsApi<S>>,
{
    let (landing, places, freed) = Landing::open(Capacity::Unbounded);
    let (allow, allowed) = ChannelsOf::<S>::channel(Capacity::Unbounded);
    let queues = Queues::new(
        me.clone(),
        config.offers,
        config.refusal_margin,
        allow,
        landing.turns(),
        freed,
    );
    let calls = Calls::<S>::new(
        config.pending_calls.limit(),
        config.in_flight.limit(),
        places,
        queues,
    )
    .pin_all(
        boot,
        HostConfig::builder().mailbox(config.calls_mailbox).build(),
        <CallsApi<S> as GrainInterface>::NAME,
    );
    (calls, landing, allowed)
}

/// The task of the silo's ingress grain.
pub(crate) struct Running<F: Flavor, S: Silo> {
    desk: Desk<F, S>,
    requests: Requests<S>,
    silo: Waiting<S>,
}

/// The task that renews the silo's lease.
pub(crate) struct Renewing<F, S: Silo> {
    membership: Membership<F, S>,
    fences: Vec<Fence<S>>,
    alarms: (Finished<S>, Finished<S>),
    withdrawn: Stop<S>,
    left: (Stop<S>, DeadlineReceiver<S>),
    silo: Waiting<S>,
}

impl<F, S> Job<F> for Running<F, S>
where
    F: Joins<S> + Spawns<S::Binding> + Makes<Relaying<S>>,
    S: Silo + Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            desk,
            requests,
            silo,
        } = self;
        fatal("the ingress", desk.run(silo, requests))
    }
}

impl<F: Joins<S>, S: Silo> Job<F> for Renewing<F, S> {
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self {
            membership,
            fences,
            alarms,
            withdrawn,
            left,
            silo,
        } = self;
        fatal(
            "the lease renewal",
            membership.run(silo, fences, alarms, withdrawn, left),
        )
    }
}

duplicate! {
    [
        job; [Running]; [Renewing];
    ]
    impl<S> Makes<job<Self, S>> for Shared
    where
        S: SendSilo + Route<SpawnApi<SendTask>>,
        S::Binding: Spawn,
        ChannelsOf<S>: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReceiptSender<S>: Send,
        ReplyReceiver<S>: Send,
        Finished<S>: Send,
        DeadlineReceiver<S>: Send,
        Done<S>: Send,
        Stop<S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Mailbox<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Inbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    {
        fn task(task: job<Self, S>) -> SendTask {
            Box::pin(Job::<Self>::run(task))
        }
    }
}

/// The silo's ingress at work, in the flavour `F`.
struct Desk<F: Flavor, S: Silo> {
    ingress: Ingress<S, F::Boxed<()>>,
    flavor: PhantomData<F>,
}

impl<F, S> Desk<F, S>
where
    F: Joins<S> + Spawns<S::Binding> + Makes<Relaying<S>>,
    S: Silo + Route<SpawnApi<<F as Flavor>::Boxed<()>>>,
{
    /// Have the drains of the silo wait for its ingress, which hears of one on
    /// `announce` and `retire`, and for the renewal of its lease, which hears
    /// of it on `withdraw`, `window` and `depart`.
    fn hook(
        boot: &mut Boot<S>,
        announce: Stopper<S>,
        window: DeadlineSender<S>,
        (withdraw, depart): (Stopper<S>, Stopper<S>),
        retire: Stopper<S>,
    ) {
        boot.on_drain(move |_| steer::<S>(withdraw.clone()));
        let landed_retire = retire.clone();
        boot.on_replied(move |silo, until: Option<Duration>| {
            let (silo, retire) = (silo.clone(), retire.clone());
            async move { Drained::cut(!replied(&silo, retire, until).await) }
        });
        boot.on_landed(move |silo, until: Option<Duration>| {
            let (silo, retire) = (silo.clone(), landed_retire.clone());
            // Looked at here and not after the wait for replies, as the notice
            // that a call sent on failed may be lost until now. A drain that
            // does not get this far is cut short anyway.
            let (told, mut lost) = ChannelsOf::<S>::channel(Capacity::ONE);
            let _ingress_gone = ChannelsOf::<S>::try_send(&announce, told);
            async move {
                let landed = Self::landed(&silo, retire, until).await;
                let cut_short = !landed || ChannelsOf::<S>::try_recv(&mut lost).is_some();
                Drained::cut(cut_short)
            }
        });
        boot.on_left(move |_, until: Option<Duration>| {
            if let Some(until) = until {
                let _membership_gone = ChannelsOf::<S>::try_send(&window, until);
            }
            let left = steer::<S>(depart.clone());
            async move {
                left.await;
                Drained::default()
            }
        });
    }

    /// File, deliver or refuse one frame from `from`, or one this
    /// silo retries, as `attempt` says, and tell `receipt` whether
    /// the silo took it. A request it cannot take from a peer is
    /// declined, so that its sender tells whoever waits. The answer
    /// to a call it retried and has no room for leaves from a task
    /// of the silo's spawner, and is handed back while the spawner
    /// has no room, for the ingress to send it beside everything
    /// else; one to a call of this silo is filed at once. The
    /// silo's drains wait for the frame through `passage`.
    async fn receive(
        &self,
        silo: &SiloHandle<S>,
        from: PeerOf<S>,
        frame: Frame<BufferOf<S>, PeerOf<S>>,
        receipt: Sink<S>,
        attempt: Attempt,
        passage: Passage<S>,
    ) -> Option<F::Boxed<()>> {
        let held = passage.held.clone();
        let answer = match frame.header.kind {
            Kind::Reply(id) => Answer {
                id,
                reply: Ok(frame.payload),
            },
            Kind::NoReply(id, error) => Answer {
                id,
                reply: Err(error),
            },
            Kind::Send | Kind::Call(_) | Kind::Outcome | Kind::NoOutcome(_) => {
                let (header, id) = (frame.header, frame.id);
                let need = need_of::<S>(&frame);
                let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                let continuation = frame.continuation.clone();
                let declining = receipt.waiter();
                // `Ok` says whether the task that now owns the receipt was
                // started; `Err` hands it back where nothing serves the frame.
                let started = match self.ingress.inbound.get(&header.interface) {
                    Some(inbound) => Ok(inbound(silo, from, frame, receipt, attempt, passage)),
                    None if matches!(header.kind, Kind::Call(_)) && !attempt.again() => {
                        Err(receipt)
                    }
                    None => {
                        let reached = self.ingress.reached.get(&header.interface);
                        let learns = reached
                            .filter(|reached| attempt.again() && (reached.by_name)(silo))
                            .map(|reached| reached.relocate);
                        let relaying = Relay::<F, S>::relay(
                            silo,
                            from,
                            frame,
                            receipt,
                            (attempt, learns),
                            held.clone(),
                        );
                        Ok(start::<F, S>(silo, relaying))
                    }
                };
                let unserved = match started {
                    Ok(true) => return None,
                    Ok(false) => None,
                    Err(receipt) => Some(receipt),
                };
                let loss = if unserved.is_some() {
                    Loss::Unserved
                } else {
                    Loss::Refused
                };
                if matches!(attempt, Attempt::Allowed { .. }) {
                    drop(turn_of(silo, (&header, id), &origin));
                }
                if loss == Loss::Unserved || declining.is_none() {
                    lose(silo, header, Some(origin.clone()), (need, loss), None);
                }
                if let Some(waiter) = declining {
                    decline(Sink::<S>::telling(waiter), crate::Declined::Busy);
                    return None;
                }
                let error = CallError::from(loss);
                if let Some(receipt) = unserved {
                    took(receipt);
                }
                let owed = (held, need);
                return Self::unserved(silo, (header, origin), continuation, error, owed).await;
            }
            Kind::Moved => {
                let reached = self.ingress.reached.get(&frame.header.interface);
                if let (Some(reached), Some(holder)) = (reached, frame.peer) {
                    let _spawner_full =
                        (reached.relocate)(silo, from, frame.key, alloc::vec![holder]);
                }
                took(receipt);
                return None;
            }
        };
        took(receipt);
        Self::file(silo, answer).await;
        None
    }

    /// Tell whoever waits for the outcome of the frame that `header` describes
    /// and `origin` sent that there is none but `error`. Hands back what
    /// [`receive`](Self::receive) does. The silo's drains wait for it through
    /// `held`.
    async fn unserved(
        silo: &SiloHandle<S>,
        (header, origin): (Header, PeerOf<S>),
        continuation: Option<Continuation<BufferOf<S>>>,
        error: CallError,
        (held, need): (Hold<S>, Need),
    ) -> Option<F::Boxed<()>> {
        match (header.kind, continuation) {
            (Kind::Call(id), _) if silo.network().is_some_and(|network| network.me == origin) => {
                Self::file(
                    silo,
                    Answer {
                        id,
                        reply: Err(error),
                    },
                )
                .await;
            }
            (Kind::Call(id), _) => {
                let refusal = answer_frame::<S>(header, id, Err(error));
                let answering = Relay::<F, S>::send_frame(
                    silo,
                    origin,
                    refusal,
                    Sink::owing(Owed::to(held, need)),
                );
                return try_spawn_detached(silo, answering).err();
            }
            (Kind::Send, Some(continuation)) => {
                let none = outcome_frame::<S>(continuation, Err(error), header.trace);
                let _ingress_full = route_for(silo, none, Sink::owing(Owed::to(held, need)));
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
        None
    }

    /// Keep the call or the one-way message that `retry` brings
    /// back, which is `call` here, and have the calls grain decide
    /// when it leaves again. Hands back what [`allow`](Self::allow)
    /// does when that grain is gone. The silo's drains wait for it
    /// through `held`.
    async fn keep(
        &self,
        silo: &SiloHandle<S>,
        keeping: &mut Keeping<S>,
        retry: Retry<BufferOf<S>, PeerOf<S>>,
        call: CallId<PeerOf<S>>,
        held: Hold<S>,
    ) -> Option<F::Boxed<()>> {
        let Retry {
            from,
            mut frame,
            wait,
            loss,
            drained,
            at_once,
        } = retry;
        let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
        let offered = frame.header.leave.take().is_some();
        let times = Times::of(silo, &frame.header, &origin, true);
        let floor = silo
            .network()
            .filter(|_| !at_once)
            .map_or(Duration::ZERO, |network| network.fenced_retry);
        let to = Callee {
            interface: frame.header.interface,
            key: frame.key.clone(),
        };
        let rests = silo.binding().now().saturating_add(wait.max(floor));
        let until = times.leaves_by();
        // A one-way message whose grain's silo takes nothing now
        // may rest until it expires, and then waits as long as one
        // that is sent. One that found no room waits for that no
        // longer than when it was sent, however long it may live.
        let until = if frame.header.kind == Kind::Send && loss != Loss::Full {
            let patient = rests.saturating_add(silo.config().response_timeout);
            until.map_or(patient, |until| until.min(patient))
        } else {
            let until = delivery::until::<S>(silo, until);
            frame.id.map_or(until, |sent| sent.until.min(until))
        };
        let back = GivenBack {
            call: call.clone(),
            to,
            until,
            rests,
            full: loss == Loss::Full,
            offered,
        };
        let kept = Kept {
            from,
            frame,
            times,
            loss,
            drained,
            held,
        };
        let _of_an_earlier_run = keeping.calls.insert(call.clone(), kept);
        let calls = crate::cluster::calls::<S>;
        let told = Delivery::<F>::to_pinned(silo, calls, (), back, None, |key, back| {
            Envelope::internal(key, back.into())
        });
        if told.await.is_ok() {
            return None;
        }
        if offered {
            drop(Turn::of(silo, call.clone(), Duration::ZERO));
        }
        let expired = Some(if loss == Loss::Full {
            Refusal::Full
        } else {
            Refusal::Other
        });
        self.allow(silo, keeping, Allow::End { call, expired })
            .await
    }

    /// Do with what is kept as the calls grain says, and wake it
    /// once that is done, as it may have found no room to say more.
    /// Hands back the answer to a call of another silo that is given
    /// up, or that finds no task to deliver it, to be sent there. The grain
    /// that a one-way message names for its outcome hears that there is none.
    async fn allow(
        &self,
        silo: &SiloHandle<S>,
        keeping: &mut Keeping<S>,
        word: Allow<PeerOf<S>>,
    ) -> Option<F::Boxed<()>> {
        delivery::nudge(silo);
        match word {
            Allow::Wake(at) => keeping.alarm.set(silo, at),
            Allow::Leave {
                call,
                until,
                offered,
            } => {
                let turn = offered.then(|| Turn::of(silo, call.clone(), until));
                let Kept {
                    from,
                    mut frame,
                    times,
                    loss,
                    drained,
                    held,
                } = keeping.calls.remove(&call)?;
                let times = Times {
                    leave: turn.as_ref().map(|_| until),
                    ..times
                };
                times.stamp(silo.binding().now(), &mut frame.header);
                if let Some(turn) = turn {
                    turn.hand();
                }
                let attempt = Attempt::Allowed {
                    until,
                    loss,
                    drained,
                };
                return self
                    .receive(
                        silo,
                        from,
                        frame,
                        Sink::ignore(),
                        attempt,
                        Passage {
                            held,
                            entering: None,
                        },
                    )
                    .await;
            }
            Allow::End { call, expired } => {
                let Kept {
                    from,
                    frame,
                    loss,
                    held,
                    ..
                } = keeping.calls.remove(&call)?;
                let own = call.origin.is_none();
                // Its grain may have been full since `loss`.
                let loss = match expired? {
                    Refusal::Full => Loss::Full,
                    Refusal::Other => loss,
                };
                lose_returned(silo, &from, &frame, loss);
                if own {
                    return None;
                }
                let need = need_of::<S>(&frame);
                let origin = frame.peer.unwrap_or(from);
                if frame.header.kind == Kind::Send {
                    if let Some(continuation) = frame.continuation {
                        let none =
                            outcome_frame::<S>(continuation, Err(loss.into()), frame.header.trace);
                        let _ingress_full =
                            route_for(silo, none, Sink::owing(Owed::to(held, need)));
                    }
                    return None;
                }
                let none = answer_frame::<S>(frame.header, call.id, Err(loss.into()));
                return Some(Relay::<F, S>::send_frame(
                    silo,
                    origin,
                    none,
                    Sink::owing(Owed::to(held, need)),
                ));
            }
        }
        None
    }

    /// Take every frame `requests` brings until the silo stops,
    /// telling each sender that awaits it whether the silo took
    /// the frame once its grain's mailbox holds it, rather than
    /// once its turn here ends. The replies that found no task wait
    /// for room at their links [beside] all of this, and hold up
    /// none of it.
    async fn run(self, silo: Waiting<S>, requests: Requests<S>) {
        let Some(silo) = silo.hold() else { return };
        let silo = &silo;
        // Dropped before the silo, which what is left in them needs.
        let mut requests = requests;
        let mut responding = FuturesUnordered::<F::Boxed<()>>::new();
        while let Some((envelope, passage)) = beside(
            &mut responding,
            poll_fn(|cx| {
                if requests.keeping.alarm.poll(silo, cx) {
                    delivery::nudge(silo);
                }
                requests.poll_next(silo, cx)
            }),
        )
        .await
        {
            let until = envelope.deadline();
            let Envelope { request, sink, .. } = envelope;
            let answering = match request {
                IngressApiRequest::Receive(Receive { from, frame }) => {
                    let shut = passage.entering.is_some()
                        && sink.waiter().is_some()
                        && requests.shuts_out(frame.header.kind);
                    let attempt = if shut {
                        Attempt::Shut { until }
                    } else {
                        Attempt::First { until }
                    };
                    let receiving = self.receive(silo, from, frame, sink, attempt, passage);
                    beside(&mut responding, receiving).await
                }
                IngressApiRequest::Retry(retry) => {
                    let held = sink.into_held().unwrap_or(passage.held);
                    let origin = retry.frame.peer.as_ref().unwrap_or(&retry.from);
                    if let Some(call) = call_of(silo, (&retry.frame.header, retry.frame.id), origin)
                    {
                        let keep = self.keep(silo, &mut requests.keeping, retry, call, held);
                        beside(&mut responding, keep).await
                    } else {
                        let Retry {
                            from,
                            frame,
                            wait,
                            loss,
                            drained,
                            ..
                        } = retry;
                        let sink = Sink::nobody();
                        let attempt = Attempt::Again {
                            wait,
                            loss,
                            drained,
                        };
                        let receiving = self.receive(
                            silo,
                            from,
                            frame,
                            sink,
                            attempt,
                            Passage {
                                held,
                                entering: None,
                            },
                        );
                        beside(&mut responding, receiving).await
                    }
                }
                IngressApiRequest::Respond(Respond { to, frame }) => {
                    // The drains wait for an answer without a hold of its own
                    // too.
                    let sink = if sink.owes() {
                        sink
                    } else {
                        Sink::owing(Owed::to(passage.held, Need::Needed))
                    };
                    Some(Relay::<F, S>::send_frame(silo, to, frame, sink))
                }
                IngressApiRequest::Allow(word) => {
                    let allowing = self.allow(silo, &mut requests.keeping, word);
                    beside(&mut responding, allowing).await
                }
                IngressApiRequest::__Phantom(_, never) => match never {},
            };
            responding.extend(answering);
        }
    }

    /// File `answer` with the silo's calls grain, for the caller
    /// awaiting it.
    async fn file(silo: &SiloHandle<S>, answer: Answer<BufferOf<S>>) {
        let calls = crate::cluster::calls::<S>;
        let _calls_gone = Delivery::<F>::to_pinned(silo, calls, (), answer, None, |key, answer| {
            Envelope::internal(key, answer.into())
        })
        .await;
    }

    /// Wait until every one-way request, outcome or call sent on for another
    /// silo that links carry was taken by its peer, what came back of it was
    /// told as lost or, to be sent again, handed on by the silo's ingress: by
    /// `until`, or, without it, within the response timeout. Whether all that
    /// happened, which it did not when the calls grain gave no answer. A
    /// request that comes back takes to the air again, so it asks until
    /// nothing more did.
    async fn landed(silo: &SiloHandle<S>, retire: Stopper<S>, until: Option<Duration>) -> bool {
        let left = until.map_or(silo.config().response_timeout, |until| {
            until.saturating_sub(silo.binding().now())
        });
        let landing = pin!(async {
            let mut before = Self::sounded(silo).await?;
            loop {
                steer::<S>(retire.clone()).await;
                let returned = Self::sounded(silo).await?;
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
    /// that has a place on its way now is; `None` when the calls grain is gone
    /// or does not answer.
    async fn sounded(silo: &SiloHandle<S>) -> Option<usize> {
        let (told, mut tells) = ChannelsOf::<S>::channel(Capacity::ONE);
        let asked = Delivery::<F>::to_pinned(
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
}

/// Wait until every request the silo's ingress took in by now
/// was handed on, and its reply left, for the response timeout
/// and until `until` at most; whether they all did.
async fn replied<S: Silo>(
    silo: &SiloHandle<S>,
    retire: Stopper<S>,
    until: Option<Duration>,
) -> bool {
    let until = delivery::until::<S>(silo, until);
    let lapsed = pin!(silo.binding().sleep_until(until));
    matches!(
        select(pin!(steer::<S>(retire)), lapsed).await,
        Either::Left(_)
    )
}

/// Wait for `work` and drive the `responding` sends meanwhile. A
/// channel gives room to whoever waited longest, polled or not, so a
/// send left alone would keep what `work` waits for behind it.
async fn beside<T: Future<Output = ()> + Unpin, W: Future>(
    responding: &mut FuturesUnordered<T>,
    work: W,
) -> W::Output {
    let mut work = pin!(work);
    poll_fn(|cx| {
        while !responding.is_empty() && responding.poll_next_unpin(cx).is_ready() {}
        work.as_mut().poll(cx)
    })
    .await
}

/// Joining a cluster, for this flavor.
pub(super) mod local {
    use super::Boot;
    use super::Connects;
    use super::Joining;
    use super::Local;
    use super::Network;
    use super::Silo;

    /// [`shared::network`](crate::shared::network) for local grains.
    pub fn network<S: Silo>(boot: &mut Boot<S>, joining: Joining<S>) -> Network<S>
    where
        Joining<S>: Connects<S, Local>,
    {
        joining.connect(boot)
    }
}

/// Joining a cluster, for this flavor.
pub(super) mod shared {
    use super::Boot;
    use super::Connects;
    use super::Joining;
    use super::Network;
    use super::Shared;
    use super::Silo;

    /// Join a cluster as `joining` describes: starts the silo's
    /// calls and ingress grains, and advertises the grains it
    /// hosts once the silo starts. Every grain the silo hosts whose
    /// placement lets it live on another silo is served to other
    /// silos, as [`Serves`](crate::cluster::Serves) tells, whichever order the silo hosts
    /// them and joins in.
    ///
    /// The silo must host a spawner of this flavour, before or after
    /// it joins, or it does not [start](Boot::start):
    /// [`NotStarted::NoSpawner`](crate::NotStarted::NoSpawner). One of
    /// the application's own, pinned as
    /// [`SpawnApi`](teatro::system::SpawnApi), counts, as does the
    /// [share](crate::Host::share) of another silo's. The silo names
    /// `Shared` as its [`Flavor`](Silo::Flavor), too.
    pub fn network<S: Silo>(boot: &mut Boot<S>, joining: Joining<S>) -> Network<S>
    where
        Joining<S>: Connects<S, Shared>,
    {
        joining.connect(boot)
    }
}
