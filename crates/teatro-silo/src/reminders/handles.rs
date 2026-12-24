//! What a reminder grain does with each message.

use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;

use teatro::Activation as _;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Persist as _;
use teatro::Persistence;
use teatro::runtime::DecodeMail;
use teatro::runtime::Encode;
use teatro::runtime::EncodeMail;
use teatro::runtime::Fingerprint;
use teatro::runtime::Mailboxes;
use teatro::system::ReminderName;
use teatro::system::SpawnApi;

use super::Arm;
use super::ArmEncoded;
use super::Change;
use super::Delivery as Delivered;
use super::Disarm;
use super::Due;
use super::Entry;
use super::Fire;
use super::Fired;
use super::Firing;
use super::NotArmed;
use super::Reminders;
use super::RemindersApi;
use super::Request;
use super::Sending;
use super::Timing;
use super::Told;
use super::firing::expired;
use super::firing::table_now;
use super::firing::undated;
use super::firing::undecodable;
use super::waking::Wakes;
use crate::binding::Binding as _;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::clock::ClockApi;
use crate::cluster::Cluster;
use crate::cluster::CodecOf;
use crate::cluster::Loss;
use crate::cluster::encode_mail;
use crate::context::Cx;
use crate::context::acknowledged_into;
use crate::context::send_local;
use crate::context::send_shared;
use crate::delivery::Delivery;
use crate::delivery::report;
use crate::flavor::Crosses;
use crate::flavor::Local;
use crate::flavor::Reaches;
use crate::flavor::Shared;
use crate::flavor::SharedRoute;
use crate::host::Continue;
use crate::host::Implemented;
use crate::host::Mail;
use crate::host::Sink;

type Api<I, Q> = RemindersApi<I, Q>;

/// A silo whose reminder grains keep requests `Q`, and send them to the
/// grains of `I`.
pub(super) trait Reminds<I: GrainInterface, Q: 'static>:
    Silo<Cluster: Cluster<Codec: Encode<I::Key> + Encode<Firing>>>
    + Route<Api<I, Q>>
    + Route<
        I,
        Implements: EncodeMail<CodecOf<Self>>
                        + DecodeMail<CodecOf<Self>>
                        + Mailboxes<Mail: From<Q>>,
    >
{
}

impl<I: GrainInterface, Q: 'static, S> Reminds<I, Q> for S where
    S: Silo<Cluster: Cluster<Codec: Encode<I::Key> + Encode<Firing>>>
        + Route<Api<I, Q>>
        + Route<
            I,
            Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>> + Mailboxes<Mail: From<Q>>,
        >
{
}

/// [`Reminds`], for reminder grains whose turns may move between threads.
trait SharedReminds<I: GrainInterface<Key: Send>, Q: 'static>:
    Reminds<I, Q>
    + SharedRoute<Api<I, Q>>
    + SharedRoute<I>
    + SharedRoute<ClockApi<Shared>>
    + Route<I, Implements: Mailboxes<Mail: Send>>
{
}

impl<I: GrainInterface<Key: Send>, Q: 'static, S> SharedReminds<I, Q> for S where
    S: Reminds<I, Q>
        + SharedRoute<Api<I, Q>>
        + SharedRoute<I>
        + SharedRoute<ClockApi<Shared>>
        + Route<I, Implements: Mailboxes<Mail: Send>>
{
}

/// A flavour whose reminder grains on silo `S` are woken by the clock, and hear
/// how their firings went.
pub(super) trait Hears<S: Silo, I: GrainInterface, Q: 'static>: Wakes<S, Api<I, Q>> {
    /// What brings the outcome of `firing` back to the reminder grain `key`,
    /// as [`Fired`].
    fn fired(key: I::Key, firing: Firing) -> Continue<S>;
}

impl<S, I, Q> Hears<S, I, Q> for Local
where
    Self: Wakes<S, Api<I, Q>>,
    S: Reminds<I, Q> + Route<SpawnApi<LocalTask>>,
    I: GrainInterface<Key: Hash + Send>,
    Q: 'static,
{
    fn fired(key: I::Key, firing: Firing) -> Continue<S> {
        let send = send_local::<S, Delivered, Api<I, Q>, Fired>;
        acknowledged_into::<S, Delivered, Api<I, Q>, Fired, _>(key, firing, send)
    }
}

impl<S, I, Q> Hears<S, I, Q> for Shared
where
    Self: Wakes<S, Api<I, Q>>,
    S: Reminds<I, Q> + SharedRoute<Api<I, Q>> + Route<SpawnApi<SendTask>>,
    I: GrainInterface<Key: Hash + Send>,
    Q: 'static,
{
    fn fired(key: I::Key, firing: Firing) -> Continue<S> {
        let send = send_shared::<S, Delivered, Api<I, Q>, Fired>;
        acknowledged_into::<S, Delivered, Api<I, Q>, Fired, _>(key, firing, send)
    }
}

/// The turns of the reminder grains of `I` that deliver requests `Q` on silos
/// `S`, whose futures stay on the current thread when `F` is [`Local`], or may
/// move between threads when it is [`Shared`].
struct Turns<F, S, I, Q>(PhantomData<(F, S, I, Q)>);

impl<F, S, I, Q> Turns<F, S, I, Q>
where
    F: Hears<S, I, Q>
        + Reaches<I, S, Mail<I, S>>
        + Reaches<ClockApi<F>, S, Mail<ClockApi<F>, S>>
        + Crosses<S>,
    S: Reminds<I, Q> + Route<ClockApi<F>>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
{
    /// Put the reminder `name` that delivers `request`, telling the clock; on
    /// refusal, keep the table as it was. In a store that outlives the silo
    /// the request of a silo with a network is kept encoded, as that store
    /// holds bytes.
    async fn keep(
        reminders: &mut Reminders<I, Q>,
        cx: &mut Cx<S, Api<I, Q>>,
        name: ReminderName,
        timing: Timing,
        request: Request<Q>,
    ) -> Result<(), NotArmed> {
        let silo = cx.silo();
        let outlives_silo = Route::<Api<I, Q>>::host(silo).store_outlives_silo();
        let Some(now) = table_now::<S, I, Q>(silo) else {
            undated::<I>();
            cx.persist(Persistence::Skip);
            return Err(NotArmed);
        };
        let request = match request {
            Request::Typed(request) if outlives_silo && silo.network().is_some() => {
                let mail = Implemented::<I, S>::from(request);
                let encoded = encode_mail::<S, <S as Route<I>>::Implements>(silo, &mail);
                let Some((message, payload)) = encoded else {
                    cx.persist(Persistence::Skip);
                    return Err(NotArmed);
                };
                Request::Encoded(message, payload.as_ref().to_vec())
            }
            request @ (Request::Typed(_) | Request::Encoded(..)) => request,
        };
        let armed = reminders.number(now);
        let entry = Entry::started(armed, now, timing, request);
        let before = reminders.table.insert(name, entry);
        let key = cx.id().key().clone();
        let told = reminders.tell_clock::<F, S>(silo, &key).await;
        if told.is_err() {
            reminders.restore(name, before);
        }
        let change = match told {
            Err(NotArmed) => Change::Nothing,
            Ok(()) if outlives_silo => Change::Reminders,
            Ok(()) => Change::Deferrable,
        };
        cx.persist(reminders.persistence(change));
        told
    }

    /// Send a firing to the grain `key`, its outcome coming back to the
    /// grain's reminder grain as [`Fired`]; `false` when it did not leave.
    async fn send(silo: &'static S, key: &I::Key, sending: Sending<Implemented<I, S>>) -> bool {
        let Sending {
            firing,
            request,
            until,
            deadline,
            fresh,
        } = sending;
        let sink = Sink::then(silo, F::fired(key.clone(), firing));
        let times = (until, deadline, fresh);
        Delivery::<F>::send_into::<I, S>(silo, key.clone(), request, sink, times).await
    }

    /// Tell the silo of the one-shot reminder `reminder` of the grain `key`,
    /// given up: as refused only if none of its firings can have run.
    fn give_up(silo: &'static S, key: &I::Key, reminder: Entry<Q>) {
        let message = match reminder.request {
            Request::Typed(request) => {
                let mail = Implemented::<I, S>::from(request);
                silo.network().and_then(|network| {
                    let encoded =
                        <S as Route<I>>::Implements::encode_mail(&network.codec, &mail, &mut []);
                    encoded.map(|(message, _)| message)
                })
            }
            Request::Encoded(message, _) => Some(message),
        };
        let loss = if reminder.ran {
            Loss::Lost
        } else {
            Loss::Refused
        };
        let interface = Fingerprint::interface::<I>();
        let to = (interface, I::VERSION, message.unwrap_or(interface));
        report(silo, to, loss, Some((I::NAME, key)));
    }

    async fn arm(
        reminders: &mut Reminders<I, Q>,
        arm: Arm<Q>,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> Result<Result<(), NotArmed>, NoReply> {
        let Arm {
            name,
            schedule,
            ttl,
            pacing,
            firings,
            request,
        } = arm;
        let timing = (schedule, ttl, pacing, firings);
        Ok(Self::keep(reminders, cx, name, timing, Request::Typed(request)).await)
    }

    async fn arm_encoded(
        reminders: &mut Reminders<I, Q>,
        arm: ArmEncoded,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> Result<Result<(), NotArmed>, NoReply> {
        let ArmEncoded {
            name,
            schedule,
            ttl,
            pacing,
            firings,
            message,
            payload,
        } = arm;
        let request = Request::Encoded(Fingerprint::from(message), payload);
        if request.of::<S, I>(cx.silo()).is_none() {
            cx.persist(Persistence::Skip);
            return Ok(Err(NotArmed));
        }
        let timing = (schedule, ttl, pacing, firings);
        Ok(Self::keep(reminders, cx, name, timing, request).await)
    }

    async fn disarm(
        reminders: &mut Reminders<I, Q>,
        Disarm { name }: Disarm,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> Result<(), NoReply> {
        let removed = reminders.table.remove(name).is_some();
        let key = cx.id().key().clone();
        let _kept_for_its_deadline = reminders.tell_clock::<F, S>(cx.silo(), &key).await;
        cx.persist(reminders.persistence(removed.into()));
        Ok(())
    }

    async fn due(
        reminders: &mut Reminders<I, Q>,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> Result<(), NoReply> {
        let silo = cx.silo();
        let key = cx.id().key().clone();
        let clock = silo.binding().now();
        let Some(now) = table_now::<S, I, Q>(silo) else {
            if reminders.table.entries.is_empty() {
                cx.persist(Persistence::Skip);
                return Ok(());
            }
            // Unanswered, so that the clock that sent it keeps it.
            undated::<I>();
            return Err(NoReply);
        };
        let outlives_silo = Route::<Api<I, Q>>::host(silo).store_outlives_silo();
        let Fire {
            firings,
            given_up,
            skipped,
            change,
        } = reminders.fire(now, clock, outlives_silo, |request| {
            let opened = request.of::<S, I>(silo);
            if opened.is_none() {
                undecodable::<I, Q>(&key, request);
            }
            opened
        });
        for reminder in given_up {
            Self::give_up(silo, &key, reminder);
        }
        for name in skipped {
            expired::<I>(&key, name);
        }
        for sending in firings {
            let firing = sending.firing;
            if !Self::send(silo, &key, sending).await {
                reminders.unsent(firing, table_now::<S, I, Q>(silo).unwrap_or(now));
            }
        }
        reminders.told = Told::Unknown;
        let told = reminders.tell_clock::<F, S>(silo, &key).await;
        cx.persist(reminders.persistence(change));
        if told.is_err() && !reminders.table.entries.is_empty() {
            return Err(NoReply);
        }
        Ok(())
    }

    async fn fired(
        reminders: &mut Reminders<I, Q>,
        fired: Fired,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> Result<(), NoReply> {
        let change = reminders.fired(fired, table_now::<S, I, Q>(cx.silo()));
        let key = cx.id().key().clone();
        let _kept_for_its_deadline = reminders.tell_clock::<F, S>(cx.silo(), &key).await;
        cx.persist(reminders.persistence(change));
        Ok(())
    }
}

impl<S, I, Q> LocalHandle<Arm<Q>, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Local: Hears<S, I, Q>,
    S: Reminds<I, Q> + Route<ClockApi<Local>>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        msg: Arm<Q>,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<Result<(), NotArmed>, NoReply>> {
        Turns::<Local, S, I, Q>::arm(self, msg, cx)
    }
}

impl<S, I, Q> LocalHandle<ArmEncoded, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Local: Hears<S, I, Q>,
    S: Reminds<I, Q> + Route<ClockApi<Local>>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        msg: ArmEncoded,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<Result<(), NotArmed>, NoReply>> {
        Turns::<Local, S, I, Q>::arm_encoded(self, msg, cx)
    }
}

impl<S, I, Q> LocalHandle<Disarm, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Local: Hears<S, I, Q>,
    S: Reminds<I, Q> + Route<ClockApi<Local>>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        msg: Disarm,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Turns::<Local, S, I, Q>::disarm(self, msg, cx)
    }
}

impl<S, I, Q> LocalHandle<Due, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Local: Hears<S, I, Q>,
    S: Reminds<I, Q> + Route<ClockApi<Local>>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        Due: Due,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Turns::<Local, S, I, Q>::due(self, cx)
    }
}

impl<S, I, Q> LocalHandle<Fired, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Local: Hears<S, I, Q>,
    S: Reminds<I, Q> + Route<ClockApi<Local>>,
    I: GrainInterface<Key: Hash>,
    Q: Clone + 'static,
{
    fn handle(
        &mut self,
        msg: Fired,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        Turns::<Local, S, I, Q>::fired(self, msg, cx)
    }
}

impl<S, I, Q> Handle<Arm<Q>, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Shared: Hears<S, I, Q>,
    S: SharedReminds<I, Q>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + Send + Sync + 'static,
{
    fn handle(
        &mut self,
        msg: Arm<Q>,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<Result<(), NotArmed>, NoReply>> + Send {
        Turns::<Shared, S, I, Q>::arm(self, msg, cx)
    }
}

impl<S, I, Q> Handle<ArmEncoded, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Shared: Hears<S, I, Q>,
    S: SharedReminds<I, Q>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + Send + Sync + 'static,
{
    fn handle(
        &mut self,
        msg: ArmEncoded,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<Result<(), NotArmed>, NoReply>> + Send {
        Turns::<Shared, S, I, Q>::arm_encoded(self, msg, cx)
    }
}

impl<S, I, Q> Handle<Disarm, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Shared: Hears<S, I, Q>,
    S: SharedReminds<I, Q>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + Send + Sync + 'static,
{
    fn handle(
        &mut self,
        msg: Disarm,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        Turns::<Shared, S, I, Q>::disarm(self, msg, cx)
    }
}

impl<S, I, Q> Handle<Due, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Shared: Hears<S, I, Q>,
    S: SharedReminds<I, Q>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + Send + Sync + 'static,
{
    fn handle(
        &mut self,
        Due: Due,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        Turns::<Shared, S, I, Q>::due(self, cx)
    }
}

impl<S, I, Q> Handle<Fired, Cx<S, Api<I, Q>>> for Reminders<I, Q>
where
    Shared: Hears<S, I, Q>,
    S: SharedReminds<I, Q>,
    I: GrainInterface<Key: Hash + Send + Sync>,
    Q: Clone + Send + Sync + 'static,
{
    fn handle(
        &mut self,
        msg: Fired,
        cx: &mut Cx<S, Api<I, Q>>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        Turns::<Shared, S, I, Q>::fired(self, msg, cx)
    }
}
