//! Grains register durable reminders through [`LocalSetReminder`] or
//! [`SetReminder`] on their context, which encodes
//! the message with the silo's codec and hands it to the [`ReminderApi`] grain
//! the silo pins, whatever its backend.

use core::future::Future;

use teatro::Activation as _;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::Interfaces;
use teatro::LocalOnSilo;
use teatro::Message;
use teatro::OnSilo;
use teatro::Undelivered;
use teatro::runtime::Decodes;
use teatro::runtime::Embed;
use teatro::runtime::EncodeMail;
use teatro::runtime::Pick;
use teatro::system::Forget;
use teatro::system::LocalForget;
use teatro::system::LocalSetReminder;
use teatro::system::Register;
use teatro::system::ReminderApi;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminder;
use teatro::system::Unregister;

use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::encode_mail;
use crate::context::Cx;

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
    let (message, payload) = encode_mail::<S, G::Implements>(silo, mail)?;
    Some(Register {
        schedule,
        message,
        payload,
    })
}

macro_rules! flavor {
    ($set_reminder:ident, $forget:ident, $on_silo:ident, [$($send:tt)*], [$($common:tt)*]) => {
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
            ) -> impl Future<Output = Result<(), CallError>> $($send)*
            where
                M: Message,
                G::Implements: Pick<M, N, Interface: Decodes<M>>,
                G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>,
            {
                let register = register_mail::<S, G>(self.silo(), schedule, &G::mail(msg));
                let reminder = (self.id().clone(), name);
                async move {
                    let register = register.ok_or(CallError::Refused)?;
                    $on_silo::<ReminderApi<I, BufferOf<S>>, _>::call_local(self, &reminder, register).await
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
                        .map_err(|error| Undelivered::new((), error))
                }
            }
        }
    };
}

flavor!(LocalSetReminder, LocalForget, LocalOnSilo, [], []);
flavor!(SetReminder, Forget, OnSilo, [+ Send], [S: Sync, I::Key: Send + Sync, Self: Send,]);
