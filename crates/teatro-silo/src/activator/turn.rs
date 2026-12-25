//! The activator's turn, and how it has activations stopped and started.

use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::Future;
use core::future::poll_fn;
use core::hash::Hash;
use core::marker::PhantomData;
use core::mem::take;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use duplicate::duplicate;
use futures_util::future::Either;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Cease;
use teatro::system::Claim;
use teatro::system::DirectoryApi;
use teatro::system::Listen;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;

use super::Activator;
use super::ActivatorApi;
use super::Active;
use super::Asking;
use super::Decide;
use super::Holds;
use super::Plan;
use super::Question;
use super::Seed;
use super::directory::Directory;
use super::directory::HandingOver;
use super::directory::Settling;
use super::directory::SpawnerOf;
use super::directory::claimed;
use super::directory::encoded_key;
use super::directory::located;
use super::directory::lookup;
use super::named::Hint;
use crate::activation::PinnedLoop;
use crate::activation::Requests;
use crate::binding::Binding;
use crate::binding::Channels as _;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendChannels;
use crate::binding::SendTask;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::GrainLinks;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::context::Cx;
use crate::delivery::Delivery;
use crate::delivery::Refusal;
use crate::delivery::give_up;
use crate::flavor::Carries;
use crate::flavor::Flavor;
use crate::flavor::Heard;
use crate::flavor::Job;
use crate::flavor::Local;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::Shared;
use crate::flavor::Told;
use crate::handle::Held;
use crate::host::Activate;
use crate::host::Ask;
use crate::host::Asker;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Inbox;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::ReceiptSender;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Resolution;
use crate::host::Resolver;
use crate::host::Standing;
use crate::host::StandingReceiver;
use crate::host::Stopper;

/// The activator of `I` on silos `S` whose tasks are those of `F`.
type ActivatorOf<F, I, S> = Activator<I, S, <F as Flavor>::Boxed<()>, Mail<I, S>>;

type SeedOf<I, S> = Seed<I, S, Mail<I, S>>;
type ActiveOf<I, S> = Active<I, S, Mail<I, S>>;
type AskingOf<I, S> = Asking<I, S, Mail<I, S>>;

/// What a turn awaits once it planned: `W` for the spawner to take an
/// activation, and `A`, if any, for the directory to take a message.
enum Step<I: GrainInterface, S: Route<I>, W, A> {
    Start(W, I::Key, ActiveOf<I, S>, Vec<AskingOf<I, S>>),
    StartEach(I::Key, Vec<AskingOf<I, S>>, Option<A>),
    Ask(Option<A>),
}

/// The turns of the activator of `I` on silos `S`, whose futures stay on the
/// current thread when `F` is [`Local`], or may move between threads when it is
/// [`Shared`].
struct Turns<F, I, S>(PhantomData<(F, I, S)>);

impl<F, I, S> Turns<F, I, S>
where
    F: Makes<Settling<I, S>>
        + Makes<HandingOver<I, S>>
        + Carries<Told<S>, ChannelsOf<S>>
        + Carries<Ask<S>, ChannelsOf<S>>
        + Carries<Done<S>, ChannelsOf<S>>
        + Reaches<SpawnerOf<F>, S, Mail<SpawnerOf<F>, S>>,
    I: GrainInterface<Key: Hash>,
    S: Route<I> + Route<SpawnerOf<F>>,
    CodecOf<S>: Encode<I::Key>,
{
    /// Await `work`, fencing every activation as soon as a fence arrives
    /// meanwhile rather than at the next turn, and tell when the claims of the
    /// earliest such fence lapse.
    async fn fencing<W: Future>(
        this: &mut ActivatorOf<F, I, S>,
        silo: &'static S,
        work: W,
    ) -> (W::Output, Option<Duration>) {
        let mut work = pin!(work);
        let mut fenced = None::<Duration>;
        let mut listening = true;
        loop {
            let arriving = &mut this.fences;
            let next = poll_fn(|cx| {
                if listening && let Poll::Ready(fence) = ChannelsOf::<S>::poll_recv(arriving, cx) {
                    return Poll::Ready(Err(fence));
                }
                work.as_mut().poll(cx).map(Ok)
            })
            .await;
            match next {
                Ok(output) => return (output, fenced),
                Err(Some(standing)) => {
                    if let Standing::Fenced(lapse) = standing {
                        fenced = Some(fenced.map_or(lapse, |before| before.min(lapse)));
                    }
                    this.stand(silo, standing);
                }
                Err(None) => listening = false,
            }
        }
    }

    /// Have the activations that still hand requests on hold each drain of
    /// `asking`.
    async fn ask_to_hold(silo: &'static S, asking: Holds<S>) {
        for (stopper, done) in asking {
            let _ended =
                Delivery::<F>::offer_for(&Held::of(silo), stopper, None, done, |done| done).await;
        }
    }

    /// Drop the senders `turned_away`, give up every message queued in
    /// `abandoned`, and tell `asker`, the activator's own, which hears it as
    /// this turn runs, unless every message was
    /// [expendable](crate::host::Sink::expendable). An attempt among the
    /// messages goes unanswered, as whoever keeps its messages tries again.
    ///
    /// Of the senders it is told before they are dropped, for a drain that
    /// waits for the activator no more and may look at any time, and again
    /// after, for one that begins meanwhile.
    async fn give_up_abandoned(
        silo: &'static S,
        turned_away: Vec<AskingOf<I, S>>,
        abandoned: Vec<Inbox<I, S, Mail<I, S>>>,
        asker: Asker<S>,
    ) {
        let now = || silo.binding().now();
        let mut gave_up = None;
        if !turned_away.is_empty() {
            let (asker, at) = (asker.clone(), now());
            let _activator_gone =
                Delivery::<F>::offer_for(&Held::of(silo), asker, None, at, Ask::GaveUp).await;
            drop(turned_away);
            gave_up = Some(now());
        }
        for mut inbox in abandoned {
            ChannelsOf::<S>::close(&mut inbox);
            while let Some(envelope) = ChannelsOf::<S>::recv(&mut inbox).await {
                if envelope.is_attempt() {
                    continue;
                }
                let expendable = envelope.sink.expendable();
                give_up::<I, S>(&Held::of(silo), envelope, None, Loss::Refused);
                if !expendable {
                    gave_up = Some(now());
                }
            }
        }
        if let Some(at) = gave_up {
            let _activator_gone =
                Delivery::<F>::offer_for(&Held::of(silo), asker, None, at, Ask::GaveUp).await;
        }
    }

    /// Hand the activation that `activate` starts from `seed` to the silo's
    /// spawner, or `seed` back when that did not take it.
    async fn spawning(
        activate: Activate<I, S, F::Boxed<()>, Mail<I, S>>,
        silo: &'static S,
        seed: SeedOf<I, S>,
    ) -> Result<(), SeedOf<I, S>> {
        let silo = &Held::of(silo);
        Delivery::<F>::deliver::<SpawnerOf<F>, S, _>(silo, (), seed, None, move |key, seed| {
            let Seed {
                key: of,
                inbox,
                lineage,
                ..
            } = seed;
            Envelope::internal(key, Run(activate(silo, of, inbox, lineage)).into())
        })
        .await
        .map_err(Refusal::into_value)
    }

    /// Wait until the spawner took the activation `active` of `key`, and
    /// answer `replies` with it.
    async fn start(
        this: &mut ActivatorOf<F, I, S>,
        silo: &'static S,
        spawning: impl Future<Output = Result<(), SeedOf<I, S>>>,
        key: I::Key,
        active: ActiveOf<I, S>,
        replies: Vec<AskingOf<I, S>>,
    ) {
        match Self::fencing(this, silo, spawning).await {
            (Ok(()), fenced) => {
                this.absorb(silo);
                let fenced = match (fenced, this.lapse) {
                    (Some(during), Some(now)) => Some(during.min(now)),
                    (during, now) => during.or(now),
                };
                let named = Route::<I>::grain_link(silo).map(|_| key.clone());
                this.started(silo, key, active, &replies, fenced);
                if let Some(key) = named {
                    Self::hint(this, silo, &key);
                }
            }
            (Err(seed), fenced) => {
                let unclaimed = this.unstarted(silo, seed, active.claim, fenced);
                if let Some((key, claim)) = unclaimed {
                    Self::hint(this, silo, &key);
                    let releasing = Directory::<F, I, S>::release(silo, key, claim);
                    let ((), _fenced) = Self::fencing(this, silo, releasing).await;
                }
            }
        }
    }

    /// Start an activation of the stateless grain `key` for each of `replies`
    /// still waited for.
    async fn start_each(
        this: &mut ActivatorOf<F, I, S>,
        silo: &'static S,
        key: I::Key,
        replies: Vec<AskingOf<I, S>>,
    ) {
        for reply in replies {
            if !reply.waits() {
                continue;
            }
            let (seed, active) = this.seed(silo, key.clone(), None, None);
            let spawning = Self::spawning(this.activate, silo, seed);
            Self::start(this, silo, spawning, key.clone(), active, vec![reply]).await;
        }
    }

    /// Have the grain link of `I`, if it has one, listen for `key` while this
    /// silo holds that grain, and cease once it does not. It hears so without
    /// this turn waiting for it, as [`Named`](super::named::Named) says.
    fn hint(this: &mut ActivatorOf<F, I, S>, silo: &'static S, key: &I::Key) {
        let holds = this.holds(key);
        if let Some(link) = Route::<I>::grain_link(silo)
            && (holds || this.named.is_some())
        {
            let named = this.named();
            named.update(key, holds, |key, hint| Self::tell(silo, link, key, hint));
        }
    }

    /// Tell `link` `hint` about `key`, if it has room.
    fn tell(silo: &'static S, link: &GrainLinks<S>, key: &I::Key, hint: Hint) -> bool {
        let Some(key) = encoded_key::<I, S>(silo, key) else {
            return false;
        };
        let interface = Fingerprint::interface::<I>();
        let request = match hint {
            Hint::Listen => Listen { interface, key }.into(),
            Hint::Cease => Cease { interface, key }.into(),
        };
        link.try_deliver(&Held::of(silo), (), request, Envelope::internal)
            .is_ok()
    }

    /// `key` as the directory reads it. The grain is forgotten when its key
    /// cannot be encoded.
    fn encoded(
        this: &mut ActivatorOf<F, I, S>,
        silo: &'static S,
        key: &I::Key,
    ) -> Option<BufferOf<S>> {
        let encoded = encoded_key::<I, S>(silo, key);
        if encoded.is_none() {
            this.slots.remove(key);
        }
        encoded
    }

    /// Ask the directory where the grain `key`, encoded as `encoded`, lives.
    fn locate(
        silo: &'static S,
        key: I::Key,
        encoded: BufferOf<S>,
        asked: (Question, Option<Duration>),
    ) -> impl Future<Output = ()> + use<F, I, S> {
        Directory::<F, I, S>::ask(silo, key, lookup::<I, S>(encoded), located::<S>, asked)
    }

    /// Do what `plan` says: give up what the turn abandoned, take the step
    /// planned, and have the drains wait for what they must.
    fn turn(
        this: &mut ActivatorOf<F, I, S>,
        silo: &'static S,
        plan: Plan<I, S, Mail<I, S>>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        let step = match plan {
            Plan::Done => Step::Ask(None),
            Plan::Start(seed, active, replies) => {
                let key = seed.key.clone();
                let spawning = Self::spawning(this.activate, silo, seed);
                Step::Start(spawning, key, active, replies)
            }
            Plan::StartEach(key, replies) => Step::StartEach(key, replies, None),
            Plan::Claim(key, claim) => Step::Ask(Self::encoded(this, silo, &key).map(|encoded| {
                let interface = Fingerprint::interface::<I>();
                let claiming = Directory::<F, I, S>::ask(
                    silo,
                    key,
                    Claim::<BufferOf<S>, PeerOf<S>>::new(interface, encoded, claim),
                    claimed::<S>,
                    (Question::Claim(claim), None),
                );
                Either::Left(Either::Left(Box::pin(claiming)))
            })),
            Plan::Locate(key, question) => {
                Step::Ask(Self::encoded(this, silo, &key).map(|encoded| {
                    let locating = Self::locate(silo, key, encoded, (question, None));
                    Either::Left(Either::Right(Box::pin(locating)))
                }))
            }
            Plan::Seek(key, question, by, late) => {
                let asking = Self::encoded(this, silo, &key).map(|encoded| {
                    let locating = Self::locate(silo, key.clone(), encoded, (question, Some(by)));
                    Either::Left(Either::Right(Box::pin(locating)))
                });
                Step::StartEach(key, late, asking)
            }
            Plan::Release(key, claim) => {
                Self::hint(this, silo, &key);
                let releasing = Directory::<F, I, S>::release(silo, key, claim);
                Step::Ask(Some(Either::Right(Either::Left(Box::pin(releasing)))))
            }
            Plan::Hand(key, claim, question) => {
                Self::hint(this, silo, &key);
                Step::Ask(Self::encoded(this, silo, &key).map(|encoded| {
                    let handing =
                        Directory::<F, I, S>::hand_over(silo, key, encoded, (claim, question));
                    Either::Right(Either::Right(Box::pin(handing)))
                }))
            }
        };
        async move {
            if !this.abandoned.is_empty() || !this.turned_away.is_empty() {
                let turned_away = take(&mut this.turned_away);
                let abandoned = take(&mut this.abandoned);
                let asker = this.asker.clone();
                let giving_up = Self::give_up_abandoned(silo, turned_away, abandoned, asker);
                let ((), _fenced) = Self::fencing(this, silo, Box::pin(giving_up)).await;
            }
            let asking = match step {
                Step::Start(spawning, key, active, replies) => {
                    Self::start(this, silo, spawning, key, active, replies).await;
                    None
                }
                Step::StartEach(key, replies, asking) => {
                    Self::start_each(this, silo, key, replies).await;
                    asking
                }
                Step::Ask(asking) => asking,
            };
            if let Some(asking) = asking {
                let ((), _fenced) = Self::fencing(this, silo, asking).await;
            }
            let holding = take(&mut this.asking);
            let ((), _fenced) = Self::fencing(this, silo, Self::ask_to_hold(silo, holding)).await;
            this.settle_drain();
            Ok(())
        }
    }

    /// Decide what `msg` asks for at once, and hand back what is left to await.
    fn handle<M>(
        this: &mut ActivatorOf<F, I, S>,
        silo: &'static S,
        msg: M,
    ) -> impl Future<Output = Result<(), Infallible>>
    where
        ActivatorOf<F, I, S>: Decide<M, I, S, Mail<I, S>>,
    {
        this.absorb(silo);
        if let Some(link) = Route::<I>::grain_link(silo)
            && let Some(named) = &mut this.named
        {
            named.catch_up(|key, hint| Self::tell(silo, link, key, hint));
        }
        let plan = this.decide(silo, msg);
        Self::turn(this, silo, plan)
    }
}

duplicate! {
    [
        tasks       flavor;
        [LocalTask] [Local];
        [SendTask]  [Shared];
    ]
    impl<I, S, Q, M> Handle<M, Cx<S, ActivatorApi<I, S, Q>>> for Activator<I, S, tasks, Q>
    where
        flavor: Makes<Settling<I, S>>
            + Makes<HandingOver<I, S>>
            + Carries<Told<S>, ChannelsOf<S>>
            + Carries<Ask<S>, ChannelsOf<S>>
            + Carries<Done<S>, ChannelsOf<S>>
            + Reaches<SpawnApi<tasks>, S, Mail<SpawnApi<tasks>, S>>,
        I: GrainInterface<Key: Hash>,
        Q: 'static,
        S: Route<I, Mail = Q> + Route<SpawnApi<tasks>>,
        CodecOf<S>: Encode<I::Key>,
        M: Message<Reply = ()>,
        Self: Decide<M, I, S, Q>,
    {
        fn handle(
            &mut self,
            msg: M,
            cx: &mut Cx<S, ActivatorApi<I, S, Q>>,
        ) -> impl Future<Output = Result<(), Infallible>> {
            Turns::<flavor, I, S>::handle(self, cx.share_silo(), msg)
        }
    }
}

impl<I, S, Q> Makes<PinnedLoop<Activator<I, S, SendTask, Q>, S>> for Shared
where
    I: GrainInterface<Key: Hash + Send>,
    Q: 'static,
    S: Route<I, Mail = Q> + Route<SpawnApi<SendTask>> + Sync,
    S::Binding: Binding<Sleep: Send>,
    CodecOf<S>: Encode<I::Key>,
    Activator<I, S, SendTask, Q>: Send + Sync,
    Requests<Activator<I, S, SendTask, Q>, S>: Send,
    <ActivatorApi<I, S, Q> as GrainInterface>::Request: Send,
    ChannelsOf<S>: SendChannels,
    Done<S>: Send,
    Stopper<S>: Send,
    Inbox<I, S, Q>: Send,
    Seed<I, S, Q>: Send,
    Active<I, S, Q>: Send,
    Asking<I, S, Q>: Send,
    StandingReceiver<S>: Send,
    Ask<S>: Send,
    Asker<S>: Send,
    ReplySender<S>: Send,
    ReceiptSender<S>: Send,
    ReplyReceiver<S>: Send,
    Heard<I, S>: Send,
    Mailbox<ActivatorApi<I, S, Q>, S>: Send,
    Told<S>: Send,
    Mailbox<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    Envelope<SpawnerOf<Self>, S, Mail<SpawnerOf<Self>, S>>: Send,
    Mailbox<SpawnerOf<Self>, S, Mail<SpawnerOf<Self>, S>>: Send,
    Heard<SpawnerOf<Self>, S>: Send,
    Mailbox<ActivatorApi<SpawnerOf<Self>, S, Mail<SpawnerOf<Self>, S>>, S>: Send,
    Resolution<SpawnerOf<Self>, S, Mail<SpawnerOf<Self>, S>>: Send,
    Resolver<SpawnerOf<Self>, S, Mail<SpawnerOf<Self>, S>>: Send,
{
    fn task(job: PinnedLoop<Activator<I, S, SendTask, Q>, S>) -> SendTask {
        Box::pin(Job::<Local>::run(job))
    }
}
