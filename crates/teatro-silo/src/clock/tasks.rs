//! The clock's tasks, its host and the handlers of its messages, once per
//! flavour.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::system::SpawnApi;

use super::Asking;
use super::Clock;
use super::ClockApi;
use super::ClockConfig;
use super::ClockFlavor;
use super::ClockFull;
use super::Ended;
use super::Flush;
use super::Flushed;
use super::Local;
use super::Missed;
use super::Settle;
use super::Shared;
use super::Sleeping;
use super::Slots;
use super::Steer;
use super::Tick;
use super::Told;
use super::Wake as _;
use super::WakeAt;
use crate::binding::Binding as _;
use crate::binding::Channels;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::context::Cx;

/// Tell the grain of `wake`, as its silo drains, that it is due, again after
/// each `retry`, until it answered or no silo can host it: the outcome is
/// never [`Told::Missed`].
async fn tell_until<S: Silo, T: ClockFlavor>(
    silo: &'static S,
    wake: &T::Wake,
    retry: Duration,
) -> Told {
    loop {
        match wake.tell().await {
            Told::Missed => silo.binding().sleep(retry).await,
            told @ (Told::Answered | Told::Nowhere { .. }) => return told,
        }
    }
}

/// Wait until `ended` closes, as the sleeper holding its sender ends.
async fn until_ended<C: Channels>(mut ended: C::Receiver<()>) {
    while C::recv(&mut ended).await.is_some() {}
}

/// Wait until `at`, or until poked: `false` once the clock is gone, also when
/// `at` has passed.
async fn sleep_until<S: Silo, T: ClockFlavor>(
    silo: &'static S,
    at: Option<Duration>,
    steered: &mut <<S::Binding as crate::binding::Binding>::Channels as Channels>::Receiver<
        Steer<T>,
    >,
) -> bool {
    type C<S> = <<S as Silo>::Binding as crate::binding::Binding>::Channels;
    let poked = poll_fn(|cx| C::<S>::poll_recv(steered, cx));
    match at {
        Some(at) => {
            let sleeping = silo
                .binding()
                .sleep(at.saturating_sub(silo.binding().now()));
            match select(pin!(poked), pin!(sleeping)).await {
                Either::Left((Some(_), _)) | Either::Right(((), _)) => true,
                Either::Left((None, _)) => false,
            }
        }
        None => poked.await.is_some(),
    }
}

/// Wait for `wait`, telling the grains in `telling` meanwhile, each as soon
/// as it can be told, none waiting for another.
async fn telling_while<W: Future, T: Future<Output = ()> + Unpin>(
    telling: &mut FuturesUnordered<T>,
    wait: W,
) -> W::Output {
    let mut wait = pin!(wait);
    poll_fn(|cx| {
        while let Poll::Ready(Some(())) = telling.poll_next_unpin(cx) {}
        wait.as_mut().poll(cx)
    })
    .await
}

/// Wait for the clock's answer to [`Tick`]: `None` once the clock is gone.
async fn ticked<S: Silo, T: ClockFlavor>(
    steered: &mut <<S::Binding as crate::binding::Binding>::Channels as Channels>::Receiver<
        Steer<T>,
    >,
) -> Option<(Vec<T::Task>, Option<Duration>)> {
    type C<S> = <<S as Silo>::Binding as crate::binding::Binding>::Channels;
    loop {
        match C::<S>::recv(steered).await? {
            Steer::Poke => {}
            Steer::Ticked(due, next) => return Some((due, next)),
        }
    }
}

duplicate::duplicate! {
    [
        flavor route_trait handle_trait task kind post_fn pin_all_path maybe_send post_bounds shared_bounds;
        [local] [Route] [LocalHandle] [LocalTask] [Local] [post_local] [crate::activation::local::PinAll] [] [] [];
        [shared] [crate::SharedRoute] [Handle] [SendTask] [Shared] [post] [crate::activation::shared::PinAll] [+ Send] [
            S: crate::SharedRoute<ClockApi<Shared>>,
            crate::host::ReplySender<S>: Sync,
            <crate::host::ChannelsOf<S> as Channels>::Sender<Vec<SendTask>>: Send,
        ] [
            S: crate::SharedRoute<ClockApi<Shared>>,
            <crate::host::ChannelsOf<S> as Channels>::Sender<Steer<Shared>>: Send + Sync,
            <crate::host::ChannelsOf<S> as Channels>::Receiver<Steer<Shared>>: Send,
        ];
    ]
    pub(crate) mod flavor {
        use teatro::{GrainId, GrainInterface, Message, Receives};

        use futures_util::stream::FuturesUnordered;

        use alloc::boxed::Box;
        use alloc::vec::Vec;

        use futures_util::future::{Either, join_all, select};
        use futures_util::stream::StreamExt as _;

        use super::{Asking, Clock, ClockApi, ClockConfig, ClockFlavor, Ended, Flush, Flushed, Missed, Settle, Steer, Tick, sleep_until, tell_until, telling_while, ticked};
        use teatro::system::SpawnApi;

        use crate::binding::{Binding as _, Capacity, Channels, Route, Silo, task};
        use pin_all_path as _;
        use crate::crash::fatal;
        use crate::spawner::spawn_detached;
        use super::kind;
        use crate::context::Client;
        use crate::cluster::Sends;
        use crate::host::{Boot, Drained, Host, Reply, Target};

        /// Start the [`sleeper`] of the silo's clock; `false` when the
        /// spawner did not take it. It is the clock's own loop, so that a
        /// panic in it ends the process, as one in a turn does.
        pub(crate) fn start_sleeper<S>(
            silo: &'static S,
            steered: <crate::host::ChannelsOf<S> as Channels>::Receiver<Steer<kind>>,
            alive: <crate::host::ChannelsOf<S> as Channels>::Sender<()>,
            retry: core::time::Duration,
        ) -> bool
        where
            S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
            shared_bounds
        {
            let sleeper: task = Box::pin(fatal("the sleeper of the clock", sleeper::<S>(silo, steered, alive, retry)));
            spawn_detached(silo, sleeper)
        }

        /// The sleeper of the silo's clock: asks it what is due, tells
        /// those grains, and sleeps until the next deadline or a poke. A
        /// clock that did not take the question is asked again after
        /// `retry`, or once it pokes. It holds `alive` until it ends, once
        /// the clock let go of the channel it steers it by.
        pub(crate) async fn sleeper<S>(
            silo: &'static S,
            mut steered: <crate::host::ChannelsOf<S> as Channels>::Receiver<Steer<kind>>,
            alive: <crate::host::ChannelsOf<S> as Channels>::Sender<()>,
            retry: core::time::Duration,
        ) where
            S: Route<ClockApi<kind>>,
            shared_bounds
        {
            let _alive = alive;
            let clock = GrainId::<ClockApi<kind>>::new(());
            let mut telling = FuturesUnordered::new();
            loop {
                let asked = Client::new(silo).post_fn(&clock, Tick);
                if telling_while(&mut telling, asked).await.is_err() {
                    // The clock is gone only once its channel closes: it may
                    // have had no room.
                    let again = silo.binding().now().saturating_add(retry);
                    let waited = sleep_until::<S, kind>(silo, Some(again), &mut steered);
                    if !telling_while(&mut telling, waited).await {
                        return;
                    }
                    continue;
                }
                let answered = ticked::<S, kind>(&mut steered);
                let Some((due, next)) = telling_while(&mut telling, answered).await else {
                    return;
                };
                telling.extend(due);
                let slept = sleep_until::<S, kind>(silo, next, &mut steered);
                if !telling_while(&mut telling, slept).await {
                    return;
                }
            }
        }

        /// Host the silo's [`Clock`], configured by `config`: the one
        /// grain of the silo that sleeps until the deadlines of the
        /// grains asking it, such as the reminder grains keeping reminders.
        /// Its sleeper starts with the first deadline.
        ///
        /// The silo routes `ClockApi` of the flavor's task type through
        /// the host returned.
        ///
        /// When the silo drains, the clock hands every grain it wakes
        /// over to the silo where that grain lives next: it tells each one
        /// it is due, through the silo's activators, which send it on to
        /// that silo, and the grain asks that silo's clock for its
        /// deadline. A grain that did not answer, because its message was
        /// given up on its way, waiting for a grain still retiring or for
        /// the directory, or because no clock keeps its deadline, is told
        /// again after the clock's retry, unless no silo can host it: see
        /// [`Clock`](crate::Clock). The drain returns once each grain
        /// answered or was given up and the clock's sleeper ended, when the
        /// clock holds no entry, or at its window. While the clock's bounded
        /// mailbox has no room, the drain asks it again after each retry, and
        /// waits for no clock that is gone, but is then
        /// [cut short](Drained::cut_short), as nothing tells whether the clock
        /// left a grain behind. The grains are told by a
        /// task of their own, which a drain cut short by its window leaves
        /// running, telling them again for as long as the drained silo runs:
        /// a later drain waits for them, and one still unanswered when the
        /// silo stops is lost. A grain whose state stays in the drained silo's own store, such as a reminder grain on
        /// [`MemoryStores`](crate::MemoryStores), forgets its deadlines on
        /// the next silo.
        pub fn clock<S>(boot: &mut Boot<S>, config: ClockConfig) -> Host<ClockApi<kind>, S>
        where
            S: Silo + Route<ClockApi<kind>> + Route<SpawnApi<task>>,
            Clock<kind, crate::host::ChannelsOf<S>>: pin_all_path<S, Interface = ClockApi<kind>>,
            post_bounds
        {
            let retry = config.retry;
            boot.on_drain(move |silo| flush::<S>(silo, retry));
            boot.on_moved(move |silo, until| settled::<S>(silo, until, retry));
            Clock::<kind, crate::host::ChannelsOf<S>>::new(&config).hosted(boot, config.host)
        }

        /// Post `msg` to the silo's clock, again after each `retry` until the
        /// clock had room for it, which takes it once, or is gone, which drops
        /// it.
        async fn post_until<S, M>(silo: &'static S, mut msg: M, retry: core::time::Duration)
        where
            S: route_trait<ClockApi<kind>>,
            ClockApi<kind>: Receives<M> + GrainInterface<Key = (), Placement: Sends<S, ClockApi<kind>, M>>,
            M: Message maybe_send,
        {
            let clock = GrainId::<ClockApi<kind>>::new(());
            while let Err(refused) = Client::new(silo).post_fn(&clock, msg).await {
                if gone(silo) {
                    return;
                }
                msg = refused.into_message();
                silo.binding().sleep(retry).await;
            }
        }

        /// Whether the silo's clock takes no message any more.
        fn gone<S: Route<ClockApi<kind>>>(silo: &'static S) -> bool {
            match Route::<ClockApi<kind>>::host(silo).target(silo, &()) {
                Target::Grain(mailbox) => crate::host::ChannelsOf::<S>::room(mailbox).is_none(),
                Target::Refused | Target::Activator(_) => true,
            }
        }

        /// Tell the silo's clock that the grain of `wake` did not answer, again
        /// after each `retry` until the clock had room for it or is gone.
        pub(crate) async fn missed<S>(
            silo: &'static S,
            wake: Box<<kind as ClockFlavor>::Wake>,
            retry: core::time::Duration,
        ) where
            S: route_trait<ClockApi<kind>>,
        {
            post_until(silo, Missed::<kind> { wake }, retry).await;
        }

        /// Tell the grain of `wake`, for its entry `asking`, until that
        /// [`Ended`], and tell the clock.
        pub(crate) fn telling<S>(
            silo: &'static S,
            asking: Asking,
            wake: Box<<kind as ClockFlavor>::Wake>,
            retry: core::time::Duration,
        ) -> task
        where
            S: Route<ClockApi<kind>>,
            shared_bounds
        {
            Box::pin(fatal("a wake-up of the clock", async move {
                let told = tell_until::<S, kind>(silo, &*wake, retry).await;
                post_until(silo, Ended::<kind> { wake, asking, told }, retry).await;
            }))
        }

        /// Wait until the silo's flushed clock holds no grain, or until
        /// `until`, and tell how many it gave up with their state. A clock
        /// without room is asked again after each `retry`.
        async fn settled<S>(
            silo: &'static S,
            until: Option<core::time::Duration>,
            retry: core::time::Duration,
        ) -> Drained
        where
            S: Route<ClockApi<kind>>,
            post_bounds
        {
            type C<S> = crate::host::ChannelsOf<S>;
            let (tells, mut heard) = C::<S>::channel::<Result<Reply, teatro::CallError>>(Capacity::ONE);
            let settle = Settle::<kind> {
                told: Box::new(move |lost| C::<S>::try_send(&tells, Ok(Reply(Box::new(lost)))).is_ok()),
            };
            let settling = async {
                post_until(silo, settle, retry).await;
                C::<S>::recv(&mut heard).await
            };
            let told = match until {
                None => settling.await,
                Some(until) => {
                    let lapsed = silo.binding().sleep(until.saturating_sub(silo.binding().now()));
                    match select(core::pin::pin!(settling), core::pin::pin!(lapsed)).await {
                        Either::Left((told, _)) => told,
                        Either::Right(_) => None,
                    }
                }
            };
            // The clock forgets a count that it could send, so one sent just
            // as the window passed is read, and later ones are refused.
            let told = told.or_else(|| {
                C::<S>::close(&mut heard);
                C::<S>::try_recv(&mut heard)
            });
            let lost = told.and_then(Result::ok);
            let lost = lost.and_then(|lost| crate::context::downcast::<usize>(lost).ok());
            // Without a count, by the window or as the clock is gone, grains
            // may be left behind.
            Drained {
                unwoken: lost.unwrap_or_default(),
                cut_short: lost.is_none(),
                ..Drained::default()
            }
        }

        /// Flush the silo's clock, have every grain it woke told, each as
        /// soon as it can be, and wait until its sleeper ended. A clock
        /// without room is asked again after each `retry`.
        async fn flush<S>(silo: &'static S, retry: core::time::Duration)
        where
            S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
            post_bounds
        {
            type C<S> = crate::host::ChannelsOf<S>;
            let (handed, mut taken) = C::<S>::channel::<Vec<task>>(Capacity::ONE);
            let flush = Flush::<kind> {
                hand_over: Box::new(move |Flushed { due, sleeper }| {
                    let telling = due.into_iter().collect::<FuturesUnordered<_>>().collect::<()>();
                    let telling: task = Box::pin(telling);
                    let mut awaited: Vec<task> = Vec::new();
                    if let Err(telling) = crate::spawner::try_spawn_detached(silo, telling) {
                        awaited.push(telling);
                    }
                    awaited.extend(sleeper);
                    let _drain_given_up = C::<S>::try_send(&handed, awaited);
                }),
            };
            post_until(silo, flush, retry).await;
            if let Some(awaited) = C::<S>::recv(&mut taken).await {
                join_all(awaited).await;
            }
        }
    }

    impl<S> handle_trait<Flush<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Flush { hand_over }: Flush<kind>,
            cx: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let silo = cx.silo();
            let retry = self.retry;
            let (wakes, ended) = self.flush();
            let due = wakes
                .into_iter()
                .map(|(asking, wake)| flavor::telling::<S>(silo, asking, wake, retry))
                .collect();
            let sleeper = ended.map(|ended| -> task {
                Box::pin(until_ended::<crate::host::ChannelsOf<S>>(ended))
            });
            hand_over(Flushed { due, sleeper });
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<Ended<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            ended: Ended<kind>,
            _: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.ended(&ended);
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<Settle<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Settle { told }: Settle<kind>,
            _: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.settling.push(told);
            self.settle();
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<Missed<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Missed { wake }: Missed<kind>,
            cx: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let silo = cx.silo();
            let retry = self.retry;
            if self.missed(silo.binding().now(), &*wake) {
                self.poke(|steered, alive| flavor::start_sleeper(silo, steered, alive, retry));
            }
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<WakeAt<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            wake: WakeAt<kind>,
            cx: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<Result<(), ClockFull>, NoReply>> maybe_send {
            let silo = cx.silo();
            let retry = self.retry;
            if self.flushed {
                let woken = self.wake_flushed(wake, |asking, wake| {
                    let telling = flavor::telling::<S>(silo, asking, wake, retry);
                    crate::spawner::spawn_detached(silo, telling)
                });
                return ready(Ok(woken));
            }
            let woken = self.wake_at(wake, |steered, alive| {
                flavor::start_sleeper(silo, steered, alive, retry)
            });
            ready(Ok(woken))
        }
    }

    impl<S> handle_trait<Tick, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Tick: Tick,
            cx: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let silo = cx.silo();
            let retry = self.retry;
            self.tick(silo.binding().now(), |steered, alive| {
                flavor::start_sleeper(silo, steered, alive, retry)
            });
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<Slots, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Slots: Slots,
            _: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            ready(Ok(self.index.len()))
        }
    }

    impl<S> handle_trait<Sleeping, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Sleeping: Sleeping,
            _: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<bool, NoReply>> maybe_send {
            ready(Ok(self.sleeping()))
        }
    }
}
