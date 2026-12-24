//! The wake-up of reminders whose silo crashed: a pinned grain that looks
//! through the store of the reminder grains for those a clock should wake,
//! as the clock that held their deadlines may be gone.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::any::Any;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::hash::Hasher;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use derive_where::derive_where;
use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::InterfaceId;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Scan;
use teatro::system::ScanApi;
use teatro::system::ScanCursor;
use teatro::system::ScanPage;
use teatro::system::SpawnApi;

use crate::binding::Binding as _;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::channel::ChannelApi;
use crate::clock;
use crate::clock::ClockApi;
use crate::clock::ClockFlavor;
use crate::clock::ClockFull;
use crate::clock::Local;
use crate::clock::Shared;
use crate::clock::Told;
use crate::clock::Wake;
use crate::clock::WakeAt;
use crate::cluster::Cluster;
use crate::cluster::CodecOf;
use crate::config::ScanConfig;
use crate::context::Cx;
use crate::context::ask;
use crate::crash::fatal;
use crate::delivery::Delivery;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::Reaches;
use crate::flavor::SharedRoute;
use crate::flavor::Spawns;
use crate::host::Boot;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::reminders::Due;
use crate::reminders::Reminders;
use crate::reminders::RemindersApi;
use crate::reminders::TableTime;
use crate::reminders::table_now;
use crate::reminders::undated;
use crate::seed::Domain;
use crate::spawner::spawn_at_boot;
use crate::spawner::spawn_detached;

type Api<I, Q> = RemindersApi<I, Q>;
type Tables<I, Q> = ScanApi<Reminders<I, Q>>;

/// The grain of one silo that finds the reminder grains of interface `I`
/// whose reminders are due, although no clock wakes them.
#[teatro::interface(
    name = "_teatro.lookout",
    version = 1,
    key = (),
    placement = SiloOnly,
    params = &[InterfaceId::of::<I>()],
)]
pub trait LookoutApi<I: GrainInterface, Q: 'static = <I as GrainInterface>::Request> {
    #[accepts]
    #[silo_only]
    fn look(_: Look);
    #[accepts]
    #[silo_only]
    fn paged(_: Paged<I, Q>);
    #[accepts]
    #[silo_only]
    fn woken(_: Woken);
    #[accepts]
    #[silo_only]
    fn rest(_: Rest);
}

/// Go on looking, if it is time to: what a silo asks its [`Lookout`] as it
/// starts, until it answers that the silo's clock wakes it, and what that clock
/// asks from then on. One too many starts nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Look;

impl Message for Look {
    const NAME: &'static str = "_teatro.lookout.look";
    type Reply = ();
}

/// The page the [`Lookout`] asked for; `None` when the store failed it.
#[derive_where(Debug)]
pub struct Paged<I: GrainInterface, Q: 'static> {
    /// The reminder grains to wake, and where the next page starts.
    pub page: Option<ScanPage<RemindersApi<I, Q>>>,
}

impl<I: GrainInterface, Q: 'static> Message for Paged<I, Q> {
    const NAME: &'static str = "_teatro.lookout.paged";
    type Reply = ();
}

/// Each reminder grain of the last page answered its [`Due`], or will not, or
/// takes longer than the [`Lookout`] waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Woken;

impl Message for Woken {
    const NAME: &'static str = "_teatro.lookout.woken";
    type Reply = ();
}

/// Look no more, as the silo drains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rest;

impl Message for Rest {
    const NAME: &'static str = "_teatro.lookout.rest";
    type Reply = ();
}

/// What a [`Lookout`] is doing.
#[derive(Debug)]
enum Doing {
    /// Waiting for the next look.
    Waiting,
    /// Waiting to ask again, at this instant, for the page the store failed.
    Retrying(Duration),
    /// Waiting for a page.
    Paging,
    /// Waiting until the grains of a page were told; the next page starts
    /// there.
    Waking(Option<ScanCursor>),
    /// Nothing ever again.
    Resting,
}

/// The grain behind [`LookoutApi`]: it looks through the tables the silo's
/// store holds of the [`Reminders`] of `I`, as the silo starts and every
/// [`every`](ScanConfig::every), and tells each reminder grain with a reminder
/// due before the next look that it is [`Due`]. The grain is activated where
/// it lives or may live, fires what is due, and has the clock of that silo
/// wake it for the rest. That is how a reminder goes on whose silo crashed.
///
/// It reads page after page, and asks for one only once every reminder grain
/// of the last answered or was given up, or [`patience`](ScanConfig::patience)
/// passed, so that neither it nor the silo ever holds all that is due. Its
/// turns wait for none of that: the page and the answers are awaited by tasks
/// of the silo's spawner, which tell it with [`Paged`] and [`Woken`]. A page
/// the store fails is asked for again, after waits that grow, until the next
/// look starts over from the first one.
///
/// A reminder grain that does not answer, as when its mailbox or its silo's
/// clock is full, is left to the next look. A `Due` too many, as when several
/// silos look through one store or the grain is active, does no harm: the
/// grain has one activation, which fires what is due and nothing else.
///
/// Silos started together look at different times, as their seed says. One
/// that may not host the reminder grains, one whose store
/// [ends with it](crate::Stores::outlives_silo), and one that is told
/// [not to](ScanConfig::every) do not look at all. A silo that drains stops
/// after the page it is reading, and does not wait for the reminder grains it
/// told.
///
/// The silo's clock wakes the lookout for each look but the first, so a silo
/// whose clock [cannot](crate::ClockFull) as it starts asks the lookout again
/// and again to look, after waits that grow like those for a page, until the
/// clock can. Meanwhile the looks go on, each up to
/// [`retry_max`](ScanConfig::retry_max) late, and a drain stops them all the
/// same. The task that asks is one the silo starts as it boots, so a silo whose
/// executor has no room for it does not start. No drain waits for it: it ends
/// with the next time it asks, or with its executor.
///
/// # How late a reminder fires
///
/// A reminder due while its silo is down fires as another silo, or the same one
/// started again, looks. Until the directory lets go of what the crashed
/// silo claimed, its reminder grain cannot live elsewhere, and a look in the
/// meantime does not reach it. So it fires at most
/// [`lease`](crate::ClusterConfig::lease) and
/// [`renew_every`](crate::ClusterConfig::renew_every), for which claims
/// outlast the lease, then one [`every`](ScanConfig::every), and the time a
/// look takes, after the crash or its deadline, whichever is later. A look
/// waits up to `patience` for each page that has grains to wake, and one that
/// lasts longer than `every` skips the looks due meanwhile. A look
/// that meets a full mailbox or clock, or a store that fails, adds another
/// `every` each time. Where the silo hangs rather than ends, so that its
/// links do not refuse, another silo may go on asking it for its
/// [`location_ttl`](crate::HostConfig::location_ttl) as well. A silo started again
/// under the same [name](crate::ClusterConfig::name), or without a network,
/// waits for no lease, and fires as it starts.
#[derive_where(Debug)]
#[derive(LocalDispatch, Dispatch)]
pub struct Lookout<I: GrainInterface, Q> {
    config: ScanConfig,
    every: Duration,
    doing: Doing,
    /// When the next look begins; `None` before the first.
    next: Option<Duration>,
    /// Where the page asked for last starts.
    cursor: Option<ScanCursor>,
    /// How many times in a row the store failed that page.
    failures: u32,
    requests: PhantomData<fn() -> (I, Q)>,
}

impl<I: GrainInterface, Q: 'static> Grain for Lookout<I, Q> {
    type Interface = LookoutApi<I, Q>;
    type Error = NoReply;
}

impl<I: GrainInterface, Q: 'static> Pinned for Lookout<I, Q> {}

/// How long after its first look, up to a period, a silo that drew `draw`
/// looks for the second time, and from then on every period.
fn phase(every: Duration, draw: u64) -> Duration {
    let nanos = u64::try_from(every.as_nanos()).unwrap_or(u64::MAX);
    let part = draw.checked_rem(nanos).unwrap_or_default();
    Duration::from_nanos(part.saturating_add(1))
}

/// The first instant after `now` that is a multiple of `every` after `last`.
fn following(last: Duration, now: Duration, every: Duration) -> Duration {
    let late = now.saturating_sub(last).as_nanos();
    let part = late.checked_rem(every.as_nanos()).unwrap_or_default();
    let part = Duration::from_nanos(u64::try_from(part).unwrap_or_default());
    now.saturating_add(every.saturating_sub(part))
}

/// What a [`Lookout`] has a task of the silo's spawner do, which tells it with
/// [`Paged`] or [`Woken`] when that is done.
enum Errand<I: GrainInterface, Q: 'static> {
    /// Read a page.
    Read(Scan<Reminders<I, Q>>),
    /// Tell these reminder grains that they are due.
    Wake(Vec<GrainId<Api<I, Q>>>),
}

/// When a turn of a [`Lookout`] runs.
#[derive(Debug, Clone, Copy)]
struct Moment {
    /// On the clock of the silo's binding.
    now: Duration,
    /// On the clock the tables are kept on; `None` when the binding does not
    /// know it.
    table: Option<TableTime>,
}

impl<I: GrainInterface, Q: Clone + 'static> Lookout<I, Q> {
    /// The grain looking as `config` says; `None` when it says not to.
    pub(crate) fn new(config: ScanConfig) -> Option<Self> {
        let every = config.every.filter(|every| !every.is_zero())?;
        Some(Self {
            config,
            every,
            doing: Doing::Waiting,
            next: None,
            cursor: None,
            failures: 0,
            requests: PhantomData,
        })
    }

    /// Look, if it is time to: ask for the first page of a look that is due,
    /// or for the one the store failed. The second look is due `second` after
    /// the first. `spawn` starts a task, or tells that it could not.
    fn look(
        &mut self,
        at: Moment,
        second: impl FnOnce(Duration) -> Duration,
        spawn: impl FnOnce(Errand<I, Q>) -> bool,
    ) {
        let due = self.next.is_none_or(|next| next <= at.now);
        if due {
            self.next = Some(match self.next {
                None => at.now.saturating_add(second(self.every)),
                Some(next) => following(next, at.now, self.every),
            });
        }
        match self.doing {
            Doing::Waiting | Doing::Retrying(_) if due => {
                self.cursor = None;
                self.ask(at, spawn);
            }
            Doing::Retrying(again) if again <= at.now => self.ask(at, spawn),
            Doing::Waiting
            | Doing::Retrying(_)
            | Doing::Paging
            | Doing::Waking(_)
            | Doing::Resting => {}
        }
    }

    /// Take the page asked for, `None` when the store failed it: wake its
    /// grains, or go on at once when it has none.
    fn paged(
        &mut self,
        page: Option<ScanPage<Api<I, Q>>>,
        at: Moment,
        spawn: impl FnOnce(Errand<I, Q>) -> bool,
    ) {
        if !matches!(self.doing, Doing::Paging) {
            return;
        }
        match page {
            Some(ScanPage { ids, next }) if ids.is_empty() => {
                self.failures = 0;
                self.proceed(next, at, spawn);
            }
            Some(ScanPage { ids, next }) => {
                if spawn(Errand::Wake(ids)) {
                    self.failures = 0;
                    self.doing = Doing::Waking(next);
                } else {
                    self.failed(at.now);
                }
            }
            None => self.failed(at.now),
        }
    }

    /// Go on after the grains of a page were told.
    fn woken(&mut self, at: Moment, spawn: impl FnOnce(Errand<I, Q>) -> bool) {
        if let Doing::Waking(next) = &mut self.doing {
            let next = next.take();
            self.proceed(next, at, spawn);
        }
    }

    /// Look no more.
    fn rest(&mut self) {
        self.doing = Doing::Resting;
        self.cursor = None;
    }

    /// Go on after a page that is done with: with the one at `next`, or, after
    /// the last, not before the next look.
    fn proceed(
        &mut self,
        next: Option<ScanCursor>,
        at: Moment,
        spawn: impl FnOnce(Errand<I, Q>) -> bool,
    ) {
        self.cursor = next;
        if self.cursor.is_some() {
            self.ask(at, spawn);
        } else {
            self.doing = Doing::Waiting;
        }
    }

    /// Ask for the page at the cursor, for the tables due within a period.
    fn ask(&mut self, at: Moment, spawn: impl FnOnce(Errand<I, Q>) -> bool) {
        let Some(table) = at.table else {
            undated::<I>();
            self.doing = Doing::Waiting;
            return;
        };
        let by = table.saturating_after(self.every);
        let due = move |table: &Reminders<I, Q>| table.wakes_by(by);
        let scan = Scan::new(self.config.page, due).after(self.cursor.clone());
        if spawn(Errand::Read(scan)) {
            self.doing = Doing::Paging;
        } else {
            self.failed(at.now);
        }
    }

    /// Note at `now` that the store failed a page, or that nobody could ask
    /// for it or wake its grains.
    fn failed(&mut self, now: Duration) {
        self.failures = self.failures.saturating_add(1);
        let wait = self.config.retry_after(self.failures);
        #[cfg(feature = "tracing")]
        tracing::warn!(
            target: crate::trace::GRAIN,
            grain = I::NAME,
            failures = self.failures,
            ?wait,
            "a page of the reminders in the store could not be read: it is asked for again"
        );
        self.doing = Doing::Retrying(now.saturating_add(wait));
    }

    /// When the clock is to wake this grain.
    fn wake(&self) -> Option<Duration> {
        match self.doing {
            Doing::Resting => None,
            Doing::Retrying(at) => self.next.map(|next| next.min(at)),
            Doing::Waiting | Doing::Paging | Doing::Waking(_) => self.next,
        }
    }

    /// Whether only the clock makes this grain go on.
    const fn sleeps(&self) -> bool {
        matches!(self.doing, Doing::Waiting | Doing::Retrying(_))
    }
}

/// How the silo's clock tells the [`Lookout`] of `I` to look.
struct Rouse<S: 'static, I, Q> {
    silo: &'static S,
    requests: PhantomData<fn() -> (I, Q)>,
}

impl<S: 'static, I, Q> Rouse<S, I, Q> {
    const fn new(silo: &'static S) -> Self {
        Self {
            silo,
            requests: PhantomData,
        }
    }
}

/// Whether `silo` may run a reminder grain of `I` at all.
fn hosts<S, I, Q>(silo: &'static S) -> bool
where
    S: Route<Api<I, Q>>,
    I: GrainInterface<Key: Hash>,
    Q: 'static,
    CodecOf<S>: Encode<I::Key>,
{
    silo.network().is_none_or(|network| {
        let host = Route::<Api<I, Q>>::host(silo);
        !host
            .eligible(silo, &network.codec, network.frame(silo))
            .is_empty()
    })
}

/// When a turn that runs now on `silo` runs.
fn moment<S, I, Q>(silo: &'static S) -> Moment
where
    S: Route<Api<I, Q>>,
    I: GrainInterface,
    Q: 'static,
{
    Moment {
        now: silo.binding().now(),
        table: table_now::<S, I, Q>(silo),
    }
}

/// A silo whose lookout of `I` looks through the store, tells the reminder
/// grains they are due and is woken by the clock, all of flavour `F`.
trait Looks<F: ClockFlavor, I: GrainInterface, Q: 'static>:
    Silo<Cluster: Cluster<Codec: Encode<I::Key> + Encode<Due> + Decode<()>>>
    + Route<ClockApi<F>>
    + Route<LookoutApi<I, Q>>
    + Route<Api<I, Q>>
    + Route<Tables<I, Q>>
    + Route<SpawnApi<<F as Flavor>::Boxed<()>>>
{
}

impl<F: ClockFlavor, I: GrainInterface, Q: 'static, S> Looks<F, I, Q> for S where
    S: Silo<Cluster: Cluster<Codec: Encode<I::Key> + Encode<Due> + Decode<()>>>
        + Route<ClockApi<F>>
        + Route<LookoutApi<I, Q>>
        + Route<Api<I, Q>>
        + Route<Tables<I, Q>>
        + Route<SpawnApi<<F as Flavor>::Boxed<()>>>
{
}

/// [`Looks`], for a lookout whose turns may move between threads.
trait SharedLooks<I: GrainInterface<Key: Send>, Q: 'static>:
    Looks<Shared, I, Q>
    + SharedRoute<ClockApi<Shared>>
    + SharedRoute<LookoutApi<I, Q>>
    + SharedRoute<Api<I, Q>>
    + SharedRoute<Tables<I, Q>>
{
}

impl<I: GrainInterface<Key: Send>, Q: 'static, S> SharedLooks<I, Q> for S where
    S: Looks<Shared, I, Q>
        + SharedRoute<ClockApi<Shared>>
        + SharedRoute<LookoutApi<I, Q>>
        + SharedRoute<Api<I, Q>>
        + SharedRoute<Tables<I, Q>>
{
}

/// A flavour that carries messages to the [`Lookout`] of `I` on silo `S`.
trait Tells<S: Route<LookoutApi<I, Q>>, I: GrainInterface, Q: 'static>:
    Reaches<LookoutApi<I, Q>, S, Mail<LookoutApi<I, Q>, S>>
    + Crosses<S>
    + Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>
{
}

impl<F, S: Route<LookoutApi<I, Q>>, I: GrainInterface, Q: 'static> Tells<S, I, Q> for F where
    F: Reaches<LookoutApi<I, Q>, S, Mail<LookoutApi<I, Q>, S>>
        + Crosses<S>
        + Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>
{
}

/// A flavour whose clock on silo `S` wakes the [`Lookout`] of `I`.
trait Rouses<S: 'static, I, Q>: ClockFlavor {
    /// `rouse`, for the clock to keep.
    fn wake(rouse: Rouse<S, I, Q>) -> Box<Self::Wake>;

    /// Tell the clock that the lookout did not answer, again after each
    /// `retry` until it took that.
    fn missed(rouse: Rouse<S, I, Q>, retry: Duration) -> impl Future<Output = ()>;

    /// What a clock that drains hears at once.
    fn answered() -> Self::Boxed<Told>;
}

impl<S, I: GrainInterface, Q: 'static> Rouses<S, I, Q> for Local
where
    S: Route<ClockApi<Self>> + Route<LookoutApi<I, Q>>,
{
    fn wake(rouse: Rouse<S, I, Q>) -> Box<<Self as ClockFlavor>::Wake> {
        Box::new(rouse)
    }

    fn missed(rouse: Rouse<S, I, Q>, retry: Duration) -> impl Future<Output = ()> {
        clock::missed::<Self, S>(rouse.silo, Self::wake(rouse), retry)
    }

    fn answered() -> Self::Boxed<Told> {
        Box::pin(ready(Told::Answered))
    }
}

impl<S, I: GrainInterface, Q: 'static> Rouses<S, I, Q> for Shared
where
    S: SharedRoute<ClockApi<Self>> + SharedRoute<LookoutApi<I, Q>>,
{
    fn wake(rouse: Rouse<S, I, Q>) -> Box<<Self as ClockFlavor>::Wake> {
        Box::new(rouse)
    }

    fn missed(rouse: Rouse<S, I, Q>, retry: Duration) -> impl Future<Output = ()> {
        clock::missed::<Self, S>(rouse.silo, Self::wake(rouse), retry)
    }

    fn answered() -> Self::Boxed<Told> {
        Box::pin(ready(Told::Answered))
    }
}

/// Ask the silo's [`Lookout`] to look: whether it answered that the silo's
/// clock wakes it from then on, or that it rests.
async fn looked<F, S, I, Q>(silo: &'static S) -> bool
where
    F: Tells<S, I, Q>,
    S: Route<LookoutApi<I, Q>>,
    I: GrainInterface,
    Q: 'static,
{
    let looking = Delivery::<F>::call::<S, LookoutApi<I, Q>, Look>(silo, None, (), Look);
    ask(looking).await.is_ok()
}

/// Asks the silo's [`Lookout`] to look until it did, waiting between two tries
/// as `config` says.
struct Beginning<S: 'static, I, Q> {
    rouse: Rouse<S, I, Q>,
    config: ScanConfig,
}

/// Asks the silo's [`Lookout`] to look, and tells the clock when it did not
/// answer.
struct Rousing<S: 'static, I, Q> {
    rouse: Rouse<S, I, Q>,
    retry: Duration,
}

/// Does `errand`, and tells the silo's [`Lookout`]. It waits for the answers of
/// the grains it wakes, but the lookout hears after `patience` at the latest.
struct Running<S: 'static, I: GrainInterface, Q: 'static> {
    silo: &'static S,
    patience: Duration,
    errand: Errand<I, Q>,
}

impl<F, S, I, Q> Job<F> for Beginning<S, I, Q>
where
    F: Tells<S, I, Q>,
    S: Route<LookoutApi<I, Q>>,
    I: GrainInterface,
    Q: 'static,
{
    type Output = ();

    fn run(self) -> impl Future<Output = ()> + 'static {
        let Self { rouse, config } = self;
        let silo = rouse.silo;
        fatal("the first look for reminders", async move {
            let mut refusals = 0_u32;
            while !looked::<F, S, I, Q>(silo).await {
                refusals = refusals.saturating_add(1);
                let wait = config.retry_after(refusals);
                #[cfg(feature = "tracing")]
                tracing::warn!(
                    target: crate::trace::GRAIN,
                    grain = I::NAME,
                    refusals,
                    ?wait,
                    "the silo's clock cannot wake what looks for reminders in the store: it is \
                     asked again"
                );
                silo.binding().sleep(wait).await;
            }
        })
    }
}

impl<F, S, I, Q> Job<F> for Rousing<S, I, Q>
where
    F: Rouses<S, I, Q> + Tells<S, I, Q>,
    S: Route<LookoutApi<I, Q>>,
    I: GrainInterface,
    Q: 'static,
{
    type Output = ();

    async fn run(self) {
        let Self { rouse, retry } = self;
        if !looked::<F, S, I, Q>(rouse.silo).await {
            F::missed(rouse, retry).await;
        }
    }
}

impl<F, S, I, Q> Job<F> for Running<S, I, Q>
where
    F: ClockFlavor
        + Tells<S, I, Q>
        + Reaches<Api<I, Q>, S, Mail<Api<I, Q>, S>>
        + Reaches<Tables<I, Q>, S, Mail<Tables<I, Q>, S>>,
    S: Looks<F, I, Q>,
    I: GrainInterface<Key: Hash + Send>,
    Q: Clone + 'static,
{
    type Output = ();

    async fn run(self) {
        let Self {
            silo,
            patience,
            errand,
        } = self;
        match errand {
            Errand::Read(scan) => {
                fatal("the reading of a page of reminders", async move {
                    let reading =
                        Delivery::<F>::call::<S, Tables<I, Q>, Scan<_>>(silo, None, (), scan);
                    let page = ask(reading).await.ok();
                    let _silo_gone = Delivery::<F>::send::<S, LookoutApi<I, Q>, _>(
                        silo,
                        None,
                        (),
                        Paged { page },
                    )
                    .await;
                })
                .await;
            }
            Errand::Wake(ids) => {
                fatal("the waking of reminders", async move {
                    let waking = pin!(join_all(ids.into_iter().map(|id| async move {
                        let key = id.key().clone();
                        let told = Delivery::<F>::call::<S, Api<I, Q>, Due>(silo, None, key, Due);
                        let _left_to_the_next_look = ask(told).await;
                    })));
                    let enough = pin!(silo.binding().sleep(patience));
                    let late = match select(waking, enough).await {
                        Either::Left(_all_answered) => None,
                        Either::Right(((), waking)) => Some(waking),
                    };
                    let _silo_gone =
                        Delivery::<F>::send::<S, LookoutApi<I, Q>, _>(silo, None, (), Woken).await;
                    if let Some(waking) = late {
                        waking.await;
                    }
                })
                .await;
            }
        }
    }
}

impl<S, I, Q> Makes<Beginning<S, I, Q>> for Shared
where
    S: SharedRoute<LookoutApi<I, Q>>,
    I: GrainInterface,
    Q: 'static,
{
    fn task(job: Beginning<S, I, Q>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

impl<S, I, Q> Makes<Rousing<S, I, Q>> for Shared
where
    S: SharedRoute<ClockApi<Self>> + SharedRoute<LookoutApi<I, Q>>,
    I: GrainInterface,
    Q: 'static,
{
    fn task(job: Rousing<S, I, Q>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

impl<S, I, Q> Makes<Running<S, I, Q>> for Shared
where
    S: SharedLooks<I, Q>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + 'static,
{
    fn task(job: Running<S, I, Q>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

/// A flavour in which silo `S` has the [`Lookout`] of `I` look.
pub(crate) trait Begins<S: Silo, I, Q>: Flavor {
    /// Have the [`Lookout`] of `I` look from when the silo starts, waiting
    /// between two tries as `config` says, until the silo drains.
    fn begin(boot: &mut Boot<S>, config: ScanConfig);
}

impl<F, S, I, Q> Begins<S, I, Q> for F
where
    F: Spawns<S::Binding> + Makes<Beginning<S, I, Q>> + Tells<S, I, Q>,
    S: Route<LookoutApi<I, Q>>,
    I: GrainInterface,
    Q: 'static,
{
    fn begin(boot: &mut Boot<S>, config: ScanConfig) {
        spawn_at_boot::<F, S>(boot, move |silo| {
            let rouse = Rouse::new(silo);
            F::task(Beginning { rouse, config })
        });
        boot.on_drain(|silo| async move {
            let _silo_gone =
                Delivery::<F>::send::<S, LookoutApi<I, Q>, _>(silo, None, (), Rest).await;
        });
    }
}

impl<F, S, I, Q> Wake<F> for Rouse<S, I, Q>
where
    F: Rouses<S, I, Q> + Makes<Rousing<S, I, Q>>,
    S: 'static,
    I: GrainInterface,
    Q: 'static,
{
    fn due(&self, retry: Duration) -> F::Boxed<()> {
        let rouse = Self::new(self.silo);
        F::task(Rousing { rouse, retry })
    }

    fn tell(&self) -> F::Boxed<Told> {
        F::answered()
    }

    fn another(&self) -> Box<F::Wake> {
        F::wake(Self::new(self.silo))
    }

    fn hash_into(&self, state: &mut dyn Hasher) {
        state.write_u64(Fingerprint::interface::<LookoutApi<I, Q>>().get());
    }

    fn same(&self, other: &dyn Any) -> bool {
        other.is::<Self>()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// The turns of the [`Lookout`] of `I` on silos `S`, whose futures stay on the
/// current thread when `F` is [`Local`], or may move between threads when it
/// is [`Shared`].
struct Turns<F, S, I, Q>(PhantomData<(F, S, I, Q)>);

impl<F, S, I, Q> Turns<F, S, I, Q>
where
    F: Rouses<S, I, Q>
        + Makes<Running<S, I, Q>>
        + Reaches<ClockApi<F>, S, Mail<ClockApi<F>, S>>
        + Crosses<S>,
    S: Looks<F, I, Q>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
{
    /// Has the silo's spawner do an errand; whether it took it.
    fn start(silo: &'static S, patience: Duration) -> impl FnOnce(Errand<I, Q>) -> bool {
        move |errand| {
            let running = Running {
                silo,
                patience,
                errand,
            };
            spawn_detached(silo, F::task(running))
        }
    }

    /// Have the silo's clock wake `lookout` when it is to go on by itself.
    async fn arm(silo: &'static S, lookout: &Lookout<I, Q>) -> Result<(), NoReply> {
        let wake = F::wake(Rouse::new(silo));
        let at = lookout.wake();
        let asked = Delivery::<F>::call::<S, ClockApi<F>, _>(silo, None, (), WakeAt { at, wake });
        ask(asked).await?.map_err(|ClockFull| NoReply)
    }

    async fn look(
        lookout: &mut Lookout<I, Q>,
        cx: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> Result<(), NoReply> {
        let silo = cx.silo();
        if lookout.next.is_none() && !hosts::<S, I, Q>(silo) {
            lookout.doing = Doing::Resting;
        }
        if matches!(lookout.doing, Doing::Resting) {
            return Ok(());
        }
        let second = |every| {
            silo.network().map_or(every, |network| {
                let interface = Fingerprint::interface::<LookoutApi<I, Q>>().get();
                phase(every, network.seed.mix(Domain::Scan, &[interface]))
            })
        };
        let start = Self::start(silo, lookout.config.patience);
        lookout.look(moment::<S, I, Q>(silo), second, start);
        Self::arm(silo, lookout).await
    }

    async fn paged(
        lookout: &mut Lookout<I, Q>,
        Paged { page }: Paged<I, Q>,
        cx: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> Result<(), NoReply> {
        let silo = cx.silo();
        let start = Self::start(silo, lookout.config.patience);
        lookout.paged(page, moment::<S, I, Q>(silo), start);
        if lookout.sleeps() {
            return Self::arm(silo, lookout).await;
        }
        Ok(())
    }

    async fn woken(
        lookout: &mut Lookout<I, Q>,
        cx: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> Result<(), NoReply> {
        let silo = cx.silo();
        let start = Self::start(silo, lookout.config.patience);
        lookout.woken(moment::<S, I, Q>(silo), start);
        if lookout.sleeps() {
            return Self::arm(silo, lookout).await;
        }
        Ok(())
    }
}

impl<S, I, Q> LocalHandle<Look, Cx<S, LookoutApi<I, Q>>> for Lookout<I, Q>
where
    S: Looks<Local, I, Q>,
    I: GrainInterface<Key: Hash + Send>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        Look: Look,
        cx: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Turns::<Local, S, I, Q>::look(self, cx)
    }
}

impl<S, I, Q> LocalHandle<Paged<I, Q>, Cx<S, LookoutApi<I, Q>>> for Lookout<I, Q>
where
    S: Looks<Local, I, Q>,
    I: GrainInterface<Key: Hash + Send>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        msg: Paged<I, Q>,
        cx: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Turns::<Local, S, I, Q>::paged(self, msg, cx)
    }
}

impl<S, I, Q> LocalHandle<Woken, Cx<S, LookoutApi<I, Q>>> for Lookout<I, Q>
where
    S: Looks<Local, I, Q>,
    I: GrainInterface<Key: Hash + Send>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        Woken: Woken,
        cx: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Turns::<Local, S, I, Q>::woken(self, cx)
    }
}

impl<S: Silo, I, Q> LocalHandle<Rest, Cx<S, LookoutApi<I, Q>>> for Lookout<I, Q>
where
    I: GrainInterface,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        Rest: Rest,
        _: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.rest();
        ready(Ok(()))
    }
}

impl<S, I, Q> Handle<Look, Cx<S, LookoutApi<I, Q>>> for Lookout<I, Q>
where
    S: SharedLooks<I, Q>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        Look: Look,
        cx: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        Turns::<Shared, S, I, Q>::look(self, cx)
    }
}

impl<S, I, Q> Handle<Paged<I, Q>, Cx<S, LookoutApi<I, Q>>> for Lookout<I, Q>
where
    S: SharedLooks<I, Q>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        msg: Paged<I, Q>,
        cx: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        Turns::<Shared, S, I, Q>::paged(self, msg, cx)
    }
}

impl<S, I, Q> Handle<Woken, Cx<S, LookoutApi<I, Q>>> for Lookout<I, Q>
where
    S: SharedLooks<I, Q>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        Woken: Woken,
        cx: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        Turns::<Shared, S, I, Q>::woken(self, cx)
    }
}

impl<S: Silo, I, Q> Handle<Rest, Cx<S, LookoutApi<I, Q>>> for Lookout<I, Q>
where
    I: GrainInterface,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        Rest: Rest,
        _: &mut Cx<S, LookoutApi<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.rest();
        ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec::Vec;
    use core::marker::PhantomData;
    use core::time::Duration;

    use teatro::GrainId;

    use super::Doing;
    use super::Errand;
    use super::Lookout;
    use super::Moment;
    use super::ScanConfig;
    use super::ScanCursor;
    use super::ScanPage;
    use super::TableTime;
    use super::following;
    use super::phase;

    #[teatro::interface(name = "test.lookout.bell", version = 1, key = u32, placement = teatro::Anywhere)]
    trait BellApi {}

    const EVERY: Duration = Duration::from_secs(10);

    fn seconds(count: u64) -> Duration {
        Duration::from_secs(count)
    }

    fn lookout(every: Option<Duration>) -> Option<Lookout<BellApi, ()>> {
        Lookout::new(ScanConfig::builder().every(every).build())
    }

    #[test]
    fn second_looks_spread_over_one_period() {
        for draw in [0, 1, 9_999_999_999, 10_000_000_000, u64::MAX] {
            let after = phase(EVERY, draw);
            assert!(!after.is_zero() && after <= EVERY, "{draw}: {after:?}");
        }
        assert_ne!(phase(EVERY, 1), phase(EVERY, 5_000_000_000));
    }

    #[test]
    fn late_looks_keep_their_phase() {
        let next = |now| following(seconds(3), seconds(now), EVERY);
        assert_eq!(
            [3, 4, 12, 13, 35].map(next),
            [13, 13, 13, 23, 43].map(seconds)
        );
    }

    #[test]
    fn a_silo_told_not_to_look_has_no_lookout() {
        assert!(lookout(None).is_none());
        assert!(lookout(Some(Duration::ZERO)).is_none());
    }

    /// What the model has happen to a lookout.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Event {
        /// A `Look`, when the clock was to send it, or not that late.
        Look {
            early: bool,
        },
        /// A page that failed, or that has grains or not, and a next page or
        /// not.
        Paged(Option<(bool, bool)>),
        Woken,
        Rest,
    }

    /// What becomes of the task a turn asks for.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Luck {
        Taken,
        Refused,
        /// The turn does not know what time the tables are kept on.
        Undated,
    }

    const EVENTS: [Event; 9] = [
        Event::Look { early: true },
        Event::Look { early: false },
        Event::Paged(None),
        Event::Paged(Some((false, false))),
        Event::Paged(Some((false, true))),
        Event::Paged(Some((true, false))),
        Event::Paged(Some((true, true))),
        Event::Woken,
        Event::Rest,
    ];

    /// The task a turn asked for: a page, from the first one or not, or the
    /// waking of one's grains.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Asked {
        First,
        Later,
        Wake,
    }

    /// The states of a lookout, by what they are called.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum State {
        Waiting,
        Retrying,
        Paging,
        Waking,
        Resting,
    }

    fn state(lookout: &Lookout<BellApi, ()>) -> State {
        match lookout.doing {
            Doing::Waiting => State::Waiting,
            Doing::Retrying(_) => State::Retrying,
            Doing::Paging => State::Paging,
            Doing::Waking(_) => State::Waking,
            Doing::Resting => State::Resting,
        }
    }

    fn copy(lookout: &Lookout<BellApi, ()>) -> Lookout<BellApi, ()> {
        Lookout {
            config: lookout.config,
            every: lookout.every,
            doing: match &lookout.doing {
                Doing::Waiting => Doing::Waiting,
                Doing::Retrying(at) => Doing::Retrying(*at),
                Doing::Paging => Doing::Paging,
                Doing::Waking(next) => Doing::Waking(next.clone()),
                Doing::Resting => Doing::Resting,
            },
            next: lookout.next,
            cursor: lookout.cursor.clone(),
            failures: lookout.failures,
            requests: PhantomData,
        }
    }

    /// Have `event` happen to `lookout` at `now`: what it asked for.
    fn happen(
        lookout: &mut Lookout<BellApi, ()>,
        event: Event,
        now: Duration,
        luck: Luck,
    ) -> Option<Asked> {
        let at = Moment {
            now,
            table: (luck != Luck::Undated).then(|| TableTime::at(now)),
        };
        let mut asked = None;
        let spawn = |job| {
            asked = Some(match job {
                Errand::Read(scan) if scan.cursor().is_none() => Asked::First,
                Errand::Read(_) => Asked::Later,
                Errand::Wake(ids) => {
                    assert!(!ids.is_empty(), "a task that wakes nobody");
                    Asked::Wake
                }
            });
            luck != Luck::Refused
        };
        match event {
            Event::Look { .. } => lookout.look(at, |every| every / 2, spawn),
            Event::Paged(page) => {
                let page = page.map(|(ids, next)| ScanPage {
                    ids: ids.then(|| GrainId::new(1)).into_iter().collect(),
                    next: next.then(|| ScanCursor::new([1].to_vec())),
                });
                lookout.paged(page, at, spawn);
            }
            Event::Woken => lookout.woken(at, spawn),
            Event::Rest => lookout.rest(),
        }
        asked
    }

    /// The state `event` leads to from `from`, and the task it asks for on the
    /// way, when `due` tells whether a look is due at `now`, and `again`
    /// whether a failed page is to be asked for again.
    fn expected(
        from: &Lookout<BellApi, ()>,
        event: Event,
        (due, again): (bool, bool),
        luck: Luck,
    ) -> (State, Option<Asked>) {
        let here = state(from);
        let read = |page| match luck {
            Luck::Taken => (State::Paging, Some(page)),
            Luck::Refused => (State::Retrying, Some(page)),
            Luck::Undated => (State::Waiting, None),
        };
        match (here, event) {
            (State::Resting, _) | (_, Event::Rest) => (State::Resting, None),
            (State::Waiting | State::Retrying, Event::Look { .. }) if due => read(Asked::First),
            (State::Retrying, Event::Look { .. }) if again => read(if from.cursor.is_some() {
                Asked::Later
            } else {
                Asked::First
            }),
            (State::Paging, Event::Paged(None)) => (State::Retrying, None),
            (State::Paging, Event::Paged(Some((false, true)))) => read(Asked::Later),
            (State::Paging, Event::Paged(Some((false, false)))) => (State::Waiting, None),
            (State::Paging, Event::Paged(Some((true, _)))) if luck == Luck::Refused => {
                (State::Retrying, Some(Asked::Wake))
            }
            (State::Paging, Event::Paged(Some((true, _)))) => (State::Waking, Some(Asked::Wake)),
            (State::Waking, Event::Woken) => {
                if matches!(from.doing, Doing::Waking(Some(_))) {
                    read(Asked::Later)
                } else {
                    (State::Waiting, None)
                }
            }
            (
                State::Waiting | State::Retrying | State::Paging | State::Waking,
                Event::Look { .. } | Event::Paged(_) | Event::Woken,
            ) => (here, None),
        }
    }

    /// What makes a lookout go on when no page or grain it waits for does.
    #[derive(Debug, Clone, Copy)]
    struct Wakers {
        /// When the silo's clock wakes it, if it took it.
        clock: Option<Duration>,
        /// Whether the task that asks for the first look still asks.
        asking: bool,
    }

    /// Whether a turn that took `event` asks the clock to wake `lookout`.
    fn arms(lookout: &Lookout<BellApi, ()>, event: Event) -> bool {
        match event {
            Event::Look { .. } => state(lookout) != State::Resting,
            Event::Paged(_) | Event::Woken => lookout.sleeps(),
            Event::Rest => false,
        }
    }

    /// What wakes `lookout` after a turn that took `event`, when `room` tells
    /// whether the clock could do what it was asked.
    fn woken_by(
        lookout: &Lookout<BellApi, ()>,
        event: Event,
        before: Wakers,
        room: bool,
    ) -> Wakers {
        if !room || !arms(lookout, event) {
            return before;
        }
        Wakers {
            clock: lookout.wake(),
            asking: before.asking && !matches!(event, Event::Look { .. }),
        }
    }

    /// Check each order of `depth` more events that may happen to `lookout`,
    /// which `wakers` wake, from `now` on, after those of `past`: how many
    /// there are.
    fn explore(
        lookout: &Lookout<BellApi, ()>,
        wakers: Wakers,
        now: Duration,
        depth: usize,
        past: &mut Vec<(Event, Luck)>,
    ) -> usize {
        if depth == 0 {
            return 1;
        }
        let mut orders = 0;
        for event in EVENTS {
            for luck in [Luck::Taken, Luck::Refused, Luck::Undated] {
                past.push((event, luck));
                let now = match (event, lookout.wake()) {
                    (Event::Look { early: false }, Some(wake)) => now.max(wake),
                    _ => now + Duration::from_millis(300),
                };
                let due = lookout.next.is_none_or(|next| next <= now);
                let again = matches!(lookout.doing, Doing::Retrying(at) if at <= now);
                let mut after = copy(lookout);
                let asked = happen(&mut after, event, now, luck);
                let (state_after, task) = expected(lookout, event, (due, again), luck);
                assert_eq!((state(&after), asked), (state_after, task), "{past:?}");
                check(lookout, &after, event, now, past);
                for room in [true, false] {
                    let wakers = woken_by(&after, event, wakers, room);
                    // A clock that wakes it only after a look is due would
                    // leave that look out.
                    let woken = wakers.clock.is_some_and(|at| Some(at) <= after.next);
                    assert!(
                        woken || wakers.asking || state(&after) == State::Resting,
                        "it stopped for good, room in the clock: {room}: {past:?}"
                    );
                    orders += explore(&after, wakers, now, depth - 1, past);
                    if !arms(&after, event) {
                        break;
                    }
                }
                past.pop();
                let dated = expected(lookout, event, (due, again), Luck::Taken);
                if dated.1.is_none() {
                    // No task was wanted, so that luck changes nothing.
                    break;
                }
            }
        }
        orders
    }

    /// Check what holds after every event.
    fn check(
        before: &Lookout<BellApi, ()>,
        after: &Lookout<BellApi, ()>,
        event: Event,
        now: Duration,
        past: &[(Event, Luck)],
    ) {
        if state(after) == State::Resting {
            assert_eq!(after.wake(), None, "{past:?}");
            return;
        }
        if before.next.is_some() || matches!(event, Event::Look { .. }) {
            assert!(after.wake().is_some(), "nothing wakes it: {past:?}");
        }
        if matches!(event, Event::Look { .. }) {
            assert!(after.wake() > Some(now), "woken at once: {past:?}");
            assert!(after.next <= Some(now + EVERY), "too late: {past:?}");
        }
        if let (Doing::Retrying(at), Event::Paged(None | Some((true, _)))) = (&after.doing, event)
            && state(before) == State::Paging
        {
            let wait = after.config.retry_after(before.failures + 1);
            assert_eq!(*at, now + wait, "the wait did not grow: {past:?}");
            assert_eq!(after.failures, before.failures + 1, "{past:?}");
        }
    }

    #[test]
    fn each_order_of_events_keeps_a_look_going() {
        let lookout = lookout(Some(EVERY)).unwrap();
        let wakers = Wakers {
            clock: None,
            asking: true,
        };
        let orders = explore(&lookout, wakers, seconds(0), 5, &mut Vec::new());
        assert!(orders > 100_000, "only {orders} orders were tried");
    }
}
