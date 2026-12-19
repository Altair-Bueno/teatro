//! Grains register durable reminders through [`LocalRemind`] or [`Remind`],
//! or [`LocalSetReminder`] or [`SetReminder`], on their context, which encodes
//! the message with the silo's codec and hands it to the [`ReminderApi`] grain
//! the silo pins, whatever its backend.

use core::future::Future;

use teatro::Accepts;
use teatro::Activation as _;
use teatro::GrainInterface;
use teatro::Interfaces;
use teatro::LocalOnSilo;
use teatro::Message;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Undelivered;
use teatro::runtime::Embed;
use teatro::runtime::Encode;
use teatro::runtime::EncodeMail;
use teatro::runtime::Fingerprint;
use teatro::runtime::Pick;
use teatro::system::Forget;
use teatro::system::LocalForget;
use teatro::system::LocalRemind;
use teatro::system::LocalSetReminder;
use teatro::system::Register;
use teatro::system::Remind;
use teatro::system::ReminderApi;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminder;
use teatro::system::Unregister;

use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::encode;
use crate::cluster::encode_with;
use crate::context::Cx;

/// The registration of `msg` on `schedule`; `None` when the silo has no
/// network or cannot encode it.
fn register<S, M>(silo: &'static S, schedule: Schedule, msg: &M) -> Option<Register<BufferOf<S>>>
where
    S: Silo,
    M: Message,
    CodecOf<S>: Encode<M>,
{
    let network = silo.network()?;
    Some(Register {
        schedule,
        message: Fingerprint::message::<M>(),
        payload: encode(&network.codec, msg, network.frame_limit)?,
    })
}

/// The registration of `mail`, a message of one of the interfaces of grain
/// `G`, on `schedule`; `None` when the silo has no network, or the message
/// is never decoded from a frame or cannot be encoded.
fn register_mail<S, G>(
    silo: &'static S,
    schedule: Schedule,
    mail: &G::Mailbox,
) -> Option<Register<BufferOf<S>>>
where
    S: Silo,
    G: Interfaces<Implements: EncodeMail<CodecOf<S>>>,
{
    let network = silo.network()?;
    let (message, _) = G::Implements::encode_mail(&network.codec, mail, &mut [])?;
    let payload = encode_with(network.frame_limit, |buf| {
        G::Implements::encode_mail(&network.codec, mail, buf)?
            .1
            .ok()
    })?;
    Some(Register {
        schedule,
        message,
        payload,
    })
}

macro_rules! flavor {
    ($remind:ident, $set_reminder:ident, $forget:ident, $on_silo:ident, [$($send:tt)*], [$($message:tt)*], [$($common:tt)*]) => {
        impl<S, I, G> $set_reminder<G> for Cx<S, I>
        where
            S: Silo,
            I: GrainInterface,
            G: Interfaces<Interface = I, Implements: EncodeMail<CodecOf<S>>>,
            Self: $on_silo<ReminderApi<I, BufferOf<S>>, Register<BufferOf<S>>>,
            $($common)*
        {
            fn remind<M, N>(
                &mut self,
                name: ReminderName,
                schedule: Schedule,
                msg: M,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)*
            where
                G::Implements: Pick<M, N>,
                G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
            {
                let register = register_mail::<S, G>(self.silo(), schedule, &G::mail(msg));
                let reminder = (self.id().clone(), name);
                async move {
                    let register = register.ok_or(NoReply)?;
                    $on_silo::<ReminderApi<I, BufferOf<S>>, _>::call_local(self, &reminder, register).await
                }
            }
        }

        impl<S, I, M> $remind<M> for Cx<S, I>
        where
            S: Silo,
            I: Accepts<M>,
            M: Message $($message)*,
            CodecOf<S>: Encode<M>,
            Self: $on_silo<ReminderApi<I, BufferOf<S>>, Register<BufferOf<S>>>,
            $($common)*
        {
            fn remind(
                &mut self,
                name: ReminderName,
                schedule: Schedule,
                msg: M,
            ) -> impl Future<Output = Result<(), Undelivered<M>>> $($send)* {
                let register = register(self.silo(), schedule, &msg);
                let reminder = (self.id().clone(), name);
                async move {
                    let Some(register) = register else {
                        return Err(Undelivered::new(msg));
                    };
                    $on_silo::<ReminderApi<I, BufferOf<S>>, _>::call_local(self, &reminder, register)
                        .await
                        .map_err(|_no_reply| Undelivered::new(msg))
                }
            }
        }

        impl<S, I> $forget for Cx<S, I>
        where
            S: Silo,
            I: GrainInterface,
            Self: $on_silo<ReminderApi<I, BufferOf<S>>, Unregister>,
            $($common)*
        {
            fn forget(
                &mut self,
                name: ReminderName,
            ) -> impl Future<Output = Result<(), Undelivered<()>>> $($send)* {
                let reminder = (self.id().clone(), name);
                async move {
                    $on_silo::<ReminderApi<I, BufferOf<S>>, _>::call_local(self, &reminder, Unregister)
                        .await
                        .map_err(|_no_reply| Undelivered::new(()))
                }
            }
        }
    };
}

flavor!(
    LocalRemind,
    LocalSetReminder,
    LocalForget,
    LocalOnSilo,
    [],
    [],
    []
);
flavor!(Remind, SetReminder, Forget, OnSilo, [+ Send], [+ Send], [S: Sync, I::Key: Send + Sync, Self: Send,]);
