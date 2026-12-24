use alloc::boxed::Box;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::future::Future;
use core::panic::Location;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;

use teatro_core::Activation as _;
use teatro_core::CallError;
use teatro_core::Capability;
use teatro_core::Grain;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::Interfaces;
use teatro_core::Message;
use teatro_core::Persistence;
use teatro_core::runtime::Access;
use teatro_core::runtime::Dispatch;
use teatro_core::runtime::Embed;
use teatro_core::runtime::LocalDispatch;
use teatro_core::runtime::Pick;
use teatro_core::runtime::Respond;
use teatro_system::ReminderName;

use crate::context::StageCx;
use crate::script::unit;
use crate::wire::CarriesRequest;
use crate::wire::CodecCheck;
use crate::wire::Unchecked;

/// One grain, run turn by turn against a [`StageCx`] that answers what the
/// grain asks of it with what each turn expects.
///
/// The grain is the persisted state: a stage starts from
/// [`Default`](Stage::new) or from [a given value](Stage::with), and keeps
/// the grain across turns as an activation does.
#[derive(Debug)]
pub struct Stage<G: Grain, T = (), W = Unchecked> {
    grain: G,
    cx: StageCx<G, T, W>,
}

impl<G: Grain + Default> Stage<G> {
    /// The grain with key `key`, never stored before.
    #[must_use]
    pub fn new(key: <G::Interface as GrainInterface>::Key) -> Self {
        Self::with(G::default(), key)
    }
}

impl<G: Grain> Stage<G> {
    /// The grain with key `key`, as `grain` was stored or created.
    #[must_use]
    pub fn with(grain: G, key: <G::Interface as GrainInterface>::Key) -> Self {
        Self {
            grain,
            cx: StageCx::new(key, (), Unchecked),
        }
    }
}

impl<G: Grain, T> Stage<G, T> {
    /// Pass everything the grain sends or receives that could cross a silo
    /// through the codec of `check`, as a cluster would: the messages and
    /// keys it sends and the replies it gets to grains other silos may host,
    /// what its reminders store, and the messages of its own interface it
    /// takes with [`on`](Self::on) and its replies to them. A turn fails,
    /// naming the type, when one cannot be encoded, does not fit
    /// [`frame_limit`](CodecCheck::frame_limit) or does not decode back;
    /// what the grain and the turn's expectations see is the decoded copy.
    /// A turn also fails when anything but
    /// [`sets_reminder`](Turn::sets_reminder) answers one of its reminders,
    /// as nothing else sees the reminder's message.
    ///
    /// `#[silo_only]` messages, [`SiloOnly`](teatro_core::SiloOnly)
    /// capabilities and the grain's interface when it is one, and turns
    /// run with [`deliver`](Self::deliver) or
    /// [`fire`](Self::fire) are never checked. The turns that check require
    /// the codec to encode what they check, as a silo's context does.
    ///
    /// ```
    /// use serde::{Deserialize, Serialize};
    /// use teatro_postcard::Postcard;
    /// use teatro_test::Stage;
    /// use teatro_test::wire::CodecCheck;
    ///
    /// #[teatro::interface(
    ///     name = "doc.lamp",
    ///     version = 1,
    ///     key = u8,
    ///     placement = teatro::Anywhere,
    ///     derive(Debug, PartialEq, Serialize, Deserialize),
    /// )]
    /// trait LampApi {
    ///     fn switch(on: bool) -> bool;
    /// }
    ///
    /// #[derive(Default, teatro::LocalDispatch)]
    /// struct Lamp(bool);
    ///
    /// impl teatro::Grain for Lamp {
    ///     type Interface = LampApi;
    ///     type Error = teatro::NoReply;
    /// }
    ///
    /// impl<C> teatro::LocalHandle<Switch, C> for Lamp {
    ///     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<bool, teatro::NoReply> {
    ///         Ok(core::mem::replace(&mut self.0, on))
    ///     }
    /// }
    ///
    /// let mut stage = Stage::<Lamp>::new(1)
    ///     .codec_check(CodecCheck::builder().codec(Postcard).frame_limit(16).build());
    /// stage.on(Switch { on: true }).replies(false).run();
    /// ```
    #[must_use]
    pub fn codec_check<D>(self, check: CodecCheck<D>) -> Stage<G, T, CodecCheck<D>> {
        Stage {
            grain: self.grain,
            cx: self.cx.with_wire(check),
        }
    }
}

impl<G: Grain, T, W> Stage<G, T, W> {
    /// Let the grain's clock read `now`.
    #[must_use]
    pub fn clock<U>(self, now: U) -> Stage<G, U, W> {
        Stage {
            grain: self.grain,
            cx: self.cx.at(now),
        }
    }

    /// Move the grain's clock to `now`.
    pub fn set_clock(&mut self, now: T) {
        self.cx.set_now(now);
    }

    /// The id of the grain.
    pub fn grain_id(&self) -> &GrainId<G::Interface> {
        self.cx.id()
    }

    /// The grain as the last turn left it.
    pub const fn grain(&self) -> &G {
        &self.grain
    }

    /// Prepare a turn that hands the grain `msg`, of its own interface.
    #[track_caller]
    pub fn on<M>(
        &mut self,
        msg: M,
    ) -> Turn<'_, G, T, M, <G::Interface as GrainInterface>::Request, W>
    where
        M: Message,
        <G::Interface as GrainInterface>::Request: From<M>,
        W: CarriesRequest<G::Interface, M> + Clone + Send,
    {
        let request = <G::Interface as GrainInterface>::Request::from(msg);
        let carried = self.cx.wire.carry_request(self.cx.id().key(), request);
        let (request, crossed) = carried.unwrap_or_else(|(request, why)| {
            self.cx.script.fail(why);
            (request, false)
        });
        let wire = self.cx.wire.clone();
        let turn = Turn {
            stage: self,
            request: Request::Given(request),
            checks: Vec::new(),
            label: format!("`{}`", M::NAME),
            at: Location::caller(),
        };
        if crossed {
            turn.check(move |ran| match &ran.result {
                Ok(reply) => wire.carry_reply(reply),
                Err(_) => None,
            })
        } else {
            turn
        }
    }

    /// Prepare a turn that hands the grain `msg`, of any interface it
    /// implements: what only the runtime delivers, such as [`Activated`],
    /// or what the grain sends itself through its reminders.
    ///
    /// [`Activated`]: teatro_core::Activated
    #[track_caller]
    pub fn deliver<M, N>(&mut self, msg: M) -> Turn<'_, G, T, M, G::Mailbox, W>
    where
        G: Interfaces<Implements: Pick<M, N>>,
        M: Message,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
    {
        Turn {
            stage: self,
            request: Request::Given(G::mail(msg)),
            checks: Vec::new(),
            label: format!("`{}`", M::NAME),
            at: Location::caller(),
        }
    }

    /// Prepare the turn that a reminder runs when it is due: the message it
    /// was set with. Only what an expected turn set can fire, by its
    /// [`ReminderName`], and each fires once. A reminder the grain forgot
    /// since, with a call that succeeded, is no longer set.
    ///
    /// # Panics
    ///
    /// If no expected turn set `name`.
    #[track_caller]
    pub fn fire(
        &mut self,
        name: ReminderName,
    ) -> Turn<'_, G, T, Fired, <G::Interface as GrainInterface>::Request, W> {
        let Some(request) = self.cx.script.reminders.fire(name) else {
            fail(&[format!("no reminder {name:?} was set")])
        };
        Turn {
            stage: self,
            request: Request::Fired(request),
            checks: Vec::new(),
            label: format!("reminder {name:?}"),
            at: Location::caller(),
        }
    }

    /// Host `grain` for its capability with key `key`, in place of any
    /// grain hosted there before. Calls the grain makes to the capability
    /// reach it, unless the turn expects them.
    ///
    /// `F` is the flavour of dispatch `grain` derives, and is inferred. The
    /// hosted grain runs with `()` as its context.
    pub fn hosts<P, F>(&mut self, key: <P::Interface as GrainInterface>::Key, grain: P) -> &mut Self
    where
        P: Drive<(), Slot, F> + Send,
        P::Interface: Capability<Key: Send>,
        F: 'static,
    {
        self.cx.hosts.host(key, grain);
        self
    }

    /// Ask the grain hosted for capability `C` with key `key` to handle
    /// `msg`, as the test.
    ///
    /// # Errors
    ///
    /// [`CallError::NoReply`] if the hosted grain's turn failed.
    ///
    /// # Panics
    ///
    /// If the stage hosts no grain for `C` with that key.
    #[track_caller]
    pub fn ask<C, M>(&mut self, key: &C::Key, msg: M) -> Result<M::Reply, CallError>
    where
        C: Capability<Request: From<M>>,
        M: Message,
    {
        match self.cx.hosts.ask::<C, M>(key, msg) {
            Some(reply) => reply,
            None => fail(&[format!("the stage hosts no `{}` {key:?}", C::NAME)]),
        }
    }
}

/// What a turn hands the grain: a request the test built, or the request
/// a reminder delivers when it fires.
enum Request<Q> {
    Given(Q),
    Fired(Box<dyn Any + Send>),
}

/// The message of a turn a reminder runs. Whatever the grain replies to a
/// reminder goes nowhere, so the turn's reply is `()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fired;

impl Message for Fired {
    const NAME: &'static str = "_teatro.test.fired";
    type Reply = ();
}

/// A test of the outcome of a turn, run once the turn ends.
type Check<'s, R, E> = Box<dyn FnOnce(&Ran<R, E>) -> Option<String> + Send + 's>;

/// A turn being prepared: the requests the grain is expected to make, what
/// each gets back, and what the turn must end with. [`run`](Self::run)
/// runs it.
#[must_use = "a turn does nothing until it runs"]
pub struct Turn<
    's,
    G: Grain,
    T,
    M: Message,
    Q = <<G as Grain>::Interface as GrainInterface>::Request,
    W = Unchecked,
> {
    pub(crate) stage: &'s mut Stage<G, T, W>,
    request: Request<Q>,
    checks: Vec<Check<'s, M::Reply, G::Error>>,
    label: String,
    at: &'static Location<'static>,
}

impl<G: Grain, T, M: Message, Q, W> fmt::Debug for Turn<'_, G, T, M, Q, W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Turn")
            .field("message", &M::NAME)
            .finish_non_exhaustive()
    }
}

impl<'s, G: Grain, T, M: Message, Q, W> Turn<'s, G, T, M, Q, W> {
    pub(crate) const fn cx(&mut self) -> &mut StageCx<G, T, W> {
        &mut self.stage.cx
    }

    /// Check the outcome of the turn with `check`, which says what is wrong
    /// with it, if anything.
    pub fn check(
        mut self,
        check: impl FnOnce(&Ran<M::Reply, G::Error>) -> Option<String> + Send + 's,
    ) -> Self {
        self.checks.push(Box::new(check));
        self
    }

    /// The turn succeeds with `reply`.
    pub fn replies(self, reply: M::Reply) -> Self
    where
        M::Reply: PartialEq + fmt::Debug + Send,
        G::Error: fmt::Debug,
    {
        self.check(move |ran| match &ran.result {
            Ok(got) if *got == reply => None,
            got => Some(format!(
                "the turn ended with {got:?}, expected Ok({reply:?})"
            )),
        })
    }

    /// The turn fails with `error`, and its caller gets no reply.
    pub fn fails(self, error: G::Error) -> Self
    where
        M::Reply: fmt::Debug,
        G::Error: PartialEq + fmt::Debug + Send,
    {
        self.check(move |ran| match &ran.result {
            Err(got) if *got == error => None,
            got => Some(format!(
                "the turn ended with {got:?}, expected Err({error:?})"
            )),
        })
    }

    /// The turn is a write turn the runtime persists as `persistence` says.
    pub fn persists(self, persistence: Persistence) -> Self {
        self.check(move |ran| match ran.persistence {
            Some(got) if got == persistence => None,
            got => Some(format!(
                "the turn persisted as {got:?}, expected Some({persistence:?})"
            )),
        })
    }

    /// The turn is a read turn, which the runtime never saves.
    pub fn only_reads(self) -> Self {
        self.check(|ran| {
            ran.persistence.map(|got| {
                format!("the turn was a write turn persisted as {got:?}, expected a read turn")
            })
        })
    }

    /// Run the turn, check it, and hand back how it ended.
    ///
    /// `F` is the flavour of dispatch the grain derives, [`Shared`] or
    /// [`Local`], and is inferred unless the grain derives both.
    ///
    /// Every request the stage answers resolves at once, so one poll ends
    /// the turn; a grain that waits on anything else, such as a database,
    /// runs with [`run_async`](Self::run_async).
    ///
    /// # Panics
    ///
    /// If the grain made a request the turn did not expect, missed one it
    /// expected, waited on something the stage never answers, or ended in a
    /// way a check refuses.
    #[track_caller]
    pub fn run<F>(self) -> Ran<M::Reply, G::Error>
    where
        G: Drive<StageCx<G, T, W>, Slot, F, Mailbox: From<Q>>,
    {
        let (label, at) = (self.label.clone(), self.at);
        match pin!(self.run_async()).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(ran) => ran,
            Poll::Pending => fail_at(
                &label,
                at,
                &[String::from(
                    "the turn waited on something the stage never answers",
                )],
            ),
        }
    }

    /// Run the turn as a future, which waits for whatever the grain waits
    /// on, then check it and hand back how it ended.
    ///
    /// # Panics
    ///
    /// As [`run`](Self::run), except that waiting is no failure.
    pub async fn run_async<F>(self) -> Ran<M::Reply, G::Error>
    where
        G: Drive<StageCx<G, T, W>, Slot, F, Mailbox: From<Q>>,
    {
        let Self {
            stage,
            request,
            checks,
            label,
            at,
        } = self;
        stage.cx.persistence = None;
        let mut slot = Slot::default();
        let fired = matches!(request, Request::Fired(_));
        let mailbox = mailbox::<G, _, _, _, _>(request, &label, at);
        let access = G::access(&mailbox);
        let result = match access {
            Access::Read => match G::read(&stage.grain, mailbox, &mut stage.cx, &mut slot).await {
                Ok(result) => result,
                Err(_) => fail_at(
                    &label,
                    at,
                    &[String::from("the grain handed back from a read turn")],
                ),
            },
            Access::Write => G::write(&mut stage.grain, mailbox, &mut stage.cx, &mut slot).await,
        };
        let persistence = match (access, &result) {
            (Access::Read, _) => None,
            (Access::Write, Err(_)) => Some(Persistence::Save),
            (Access::Write, Ok(())) => Some(stage.cx.persistence.unwrap_or_default()),
        };
        let mut failures = stage.cx.script.finish();
        let result = match result {
            Ok(()) if fired => {
                drop(slot.take_any());
                match unit::<M::Reply>() {
                    Some(reply) => Ok(reply),
                    None => unreachable!("a fired turn replies ()"),
                }
            }
            Ok(()) => match slot.take::<M::Reply>() {
                Some(reply) => Ok(reply),
                None => fail_at(
                    &label,
                    at,
                    &[String::from("the turn succeeded without a reply")],
                ),
            },
            Err(error) => {
                if slot.take_any().is_some() {
                    failures.push(String::from("the turn failed, yet replied"));
                }
                Err(error)
            }
        };
        let ran = Ran {
            result,
            persistence,
        };
        failures.extend(checks.into_iter().filter_map(|check| check(&ran)));
        if !failures.is_empty() {
            fail_at(&label, at, &failures);
        }
        ran
    }

    /// Run the request as a read turn, as a runtime that shares the grain
    /// among queries would, and check that the grain hands it back
    /// unanswered: that it takes the request only in a write turn.
    ///
    /// # Panics
    ///
    /// If the grain answered the request, or made a request the turn did
    /// not expect.
    #[track_caller]
    pub fn hands_back<F>(self)
    where
        G: Drive<StageCx<G, T, W>, Slot, F, Mailbox: From<Q>>,
    {
        let Self {
            stage,
            request,
            label,
            at,
            ..
        } = self;
        let mailbox = mailbox::<G, _, _, _, _>(request, &label, at);
        let mut slot = Slot::default();
        let read = G::read(&stage.grain, mailbox, &mut stage.cx, &mut slot);
        let answered = match pin!(read).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(read) => read.is_ok(),
            Poll::Pending => true,
        };
        let mut failures = stage.cx.script.finish();
        if answered {
            failures.insert(
                0,
                String::from("the grain took the request in a read turn, expected it handed back"),
            );
        }
        if !failures.is_empty() {
            fail_at(&label, at, &failures);
        }
    }
}

/// The request of a turn in the grain's mailbox.
#[track_caller]
fn mailbox<G, C, R, F, Q>(
    request: Request<Q>,
    label: &str,
    at: &'static Location<'static>,
) -> G::Mailbox
where
    G: Drive<C, R, F, Mailbox: From<Q>>,
{
    match request {
        Request::Given(request) => G::Mailbox::from(request),
        Request::Fired(request) => fired::<G, _, _, _>(request).unwrap_or_else(|| {
            fail_at(
                label,
                at,
                &[String::from("it delivers what the grain does not take")],
            )
        }),
    }
}

/// The request of a fired reminder in the grain's mailbox: started with
/// either the mailbox itself or the requests of the grain's interface.
fn fired<G, C, R, F>(request: Box<dyn Any + Send>) -> Option<G::Mailbox>
where
    G: Drive<C, R, F>,
{
    match request.downcast::<G::Mailbox>() {
        Ok(mailbox) => Some(*mailbox),
        Err(request) => request
            .downcast::<<G::Interface as GrainInterface>::Request>()
            .ok()
            .map(|request| G::Mailbox::from(*request)),
    }
}

/// How a turn ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ran<R, E> {
    /// The reply, or the error that left the caller without one.
    pub result: Result<R, E>,
    /// How the runtime persists the turn: `None` for a read turn.
    pub persistence: Option<Persistence>,
}

impl<R, E: fmt::Debug> Ran<R, E> {
    /// The reply of a turn that succeeded.
    ///
    /// # Panics
    ///
    /// If the turn failed.
    #[track_caller]
    pub fn reply(self) -> R {
        match self.result {
            Ok(reply) => reply,
            Err(error) => fail(&[format!("the turn failed with {error:?}")]),
        }
    }
}

impl<R: fmt::Debug, E> Ran<R, E> {
    /// The error of a turn that failed.
    ///
    /// # Panics
    ///
    /// If the turn succeeded.
    #[track_caller]
    pub fn error(self) -> E {
        match self.result {
            Ok(reply) => fail(&[format!("the turn succeeded with {reply:?}")]),
            Err(error) => error,
        }
    }
}

/// Keeps the reply of a turn: the responder a stage hands its grain, and
/// one for tests that dispatch requests themselves.
#[derive(Default)]
pub struct Slot(Option<Box<dyn Any + Send>>);

impl fmt::Debug for Slot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Slot").field(&self.0.is_some()).finish()
    }
}

impl Slot {
    /// Take the reply kept, if it is an `R`.
    pub fn take<R: 'static>(&mut self) -> Option<R> {
        self.take_any()?.downcast().ok().map(|reply| *reply)
    }

    /// Take the reply kept, whatever its type.
    pub const fn take_any(&mut self) -> Option<Box<dyn Any + Send>> {
        self.0.take()
    }
}

impl<M: Message<Reply: Send>> Respond<M> for Slot {
    fn respond(&mut self, reply: M::Reply) {
        self.0 = Some(Box::new(reply));
    }
}

/// Grains dispatched through [`Dispatch`], for work-stealing executors.
#[derive(Debug)]
pub enum Shared {}

/// Grains dispatched through [`LocalDispatch`], for local executors.
#[derive(Debug)]
pub enum Local {}

/// Runs a turn of a grain through the dispatch of flavour `F`: [`Shared`]
/// or [`Local`].
pub trait Drive<C, R, F>: Grain {
    /// The requests the grain takes.
    type Mailbox: From<<Self::Interface as GrainInterface>::Request> + 'static;

    /// Whether `request` needs a write turn.
    fn access(request: &Self::Mailbox) -> Access;

    /// Run a write turn.
    fn write(
        &mut self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Self::Error>>;

    /// Run a read turn, or hand back a write request.
    fn read(
        &self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), Self::Error>, Self::Mailbox>>;
}

const fn shared<F: Future + Send>(future: F) -> F {
    future
}

impl<G: Dispatch<C, R, Mailbox: 'static>, C, R> Drive<C, R, Shared> for G {
    type Mailbox = <G as Dispatch<C, R>>::Mailbox;

    fn access(request: &Self::Mailbox) -> Access {
        <G as Dispatch<C, R>>::access(request)
    }

    fn write(
        &mut self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), G::Error>> {
        shared(Dispatch::dispatch(self, request, cx, responder))
    }

    fn read(
        &self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), G::Error>, Self::Mailbox>> {
        shared(Dispatch::query(self, request, cx, responder))
    }
}

impl<G: LocalDispatch<C, R, Mailbox: 'static>, C, R> Drive<C, R, Local> for G {
    type Mailbox = <G as LocalDispatch<C, R>>::Mailbox;

    fn access(request: &Self::Mailbox) -> Access {
        <G as LocalDispatch<C, R>>::access(request)
    }

    fn write(
        &mut self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), G::Error>> {
        LocalDispatch::dispatch(self, request, cx, responder)
    }

    fn read(
        &self,
        request: Self::Mailbox,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), G::Error>, Self::Mailbox>> {
        LocalDispatch::query(self, request, cx, responder)
    }
}

/// Every request the stage answers resolves at once, so one poll finishes
/// a turn.
#[track_caller]
pub(crate) fn poll_once<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => fail(&[String::from(
            "the turn waited on something the stage never answers",
        )]),
    }
}

/// Fail the test with everything that went wrong in the turn `label` the
/// test prepared at `at`.
#[track_caller]
fn fail_at(label: &str, at: &'static Location<'static>, failures: &[String]) -> ! {
    fail(&[format!(
        "the turn of {label} at {at} went wrong:\n{}",
        failures.join("\n")
    )])
}

/// Fail the test with everything that went wrong.
#[track_caller]
#[expect(clippy::panic, reason = "a test library reports failures by panicking")]
pub(crate) fn fail(failures: &[String]) -> ! {
    panic!("{}", failures.join("\n"))
}
