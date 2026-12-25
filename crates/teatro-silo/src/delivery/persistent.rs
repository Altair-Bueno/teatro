//! Messages that a persistent channel keeps.

use core::hash::Hash;
use core::time::Duration;

use teatro::CallError;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Receives;
use teatro::Refusal;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Line;

use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Route;
use crate::binding::Silo;
use crate::channel::ChannelApi;
use crate::channel::Delete;
use crate::channel::Keep;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::Loss;
use crate::cluster::Sends;
use crate::cluster::encode;
use crate::context::deadline_of;
use crate::context::downcast;
use crate::delivery::Delivery;
use crate::delivery::times::until;
use crate::flavor::Carries;
use crate::flavor::Crosses;
use crate::flavor::Reaches;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Mailbox;
use crate::host::ReplyReceiver;
use crate::host::ReplySender;
use crate::host::Target;

impl<F> Delivery<F> {
    /// Have the persistent channel behind `channel` store `msg` for
    /// the grain `key`, and wait until it did. It answers by the time
    /// a request may wait for room.
    ///
    /// A message for a grain that this silo neither hosts nor reaches is
    /// refused, as without a channel: every attempt to run it would fail.
    pub(super) async fn keep<S, J, M>(
        silo: &SiloHandle<S>,
        channel: Option<Mailbox<ChannelApi<S>, S>>,
        deadline: Option<Duration>,
        key: J::Key,
        msg: M,
    ) -> Result<(), (M, Loss)>
    where
        S: Route<J>,
        J: Receives<M> + GrainInterface<Key: Hash, Placement: Sends<S, J, M>>,
        M: Message,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
        F: Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>,
    {
        if matches!(
            <S as Route<J>>::host(silo).target(silo, &key),
            Target::Refused
        ) {
            return Err((msg, Loss::Refused));
        }
        let deadline = deadline_of::<S, M>(silo, deadline);
        let Some((channel, message)) = channel.zip(crate::channel::unsettled::<S, J, M>(
            silo, deadline, &key, &msg,
        )) else {
            return Err((msg, Loss::Refused));
        };
        let until = until(silo, deadline);
        let asked = Self::ask(silo, channel, until, |answer| Keep {
            message,
            until,
            answer,
        });
        let Some(stored) = asked.await else {
            return Err((msg, Loss::Refused));
        };
        told::<S, _>(stored).await.map_err(|loss| (msg, loss))
    }

    /// Queue for `channel` what `msg` makes of where to answer it, once
    /// there is room or until `until`: where the answers come, or
    /// `None` when it was not queued.
    pub(crate) async fn ask<S, T>(
        silo: &SiloHandle<S>,
        channel: Mailbox<ChannelApi<S>, S>,
        until: Duration,
        msg: impl FnOnce(ReplySender<S>) -> T,
    ) -> Option<ReplyReceiver<S>>
    where
        S: Silo,
        T: Into<<ChannelApi<S> as GrainInterface>::Request>,
        F: Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>,
    {
        let (answer, answers) = ChannelsOf::<S>::channel(Capacity::ONE);
        let asked = Self::offer(silo, channel, until, msg(answer), |msg| {
            Envelope::internal((), msg.into())
        });
        asked.await.is_ok().then_some(answers)
    }
}

/// What the persistent channel answers to who waits at `answer`,
/// as its grain does by the time it was given.
async fn told<S: Silo, T: 'static>(mut answer: ReplyReceiver<S>) -> Result<T, Loss> {
    let answer = ChannelsOf::<S>::recv(&mut answer)
        .await
        .and_then(Result::ok);
    let answer = answer.and_then(|answer| downcast::<Result<T, Loss>>(answer).ok());
    answer.unwrap_or(Err(Loss::Lost))
}

impl<F> Delivery<F> {
    /// Have the persistent channel of `J` delete the message it keeps
    /// for the grain `key` at `position`, if it has it.
    pub(crate) async fn delete_entry<S, J>(
        silo: &SiloHandle<S>,
        key: J::Key,
        position: u64,
    ) -> Result<bool, CallError>
    where
        S: Route<J>,
        J: GrainInterface<Key: Hash>,
        CodecOf<S>: Encode<J::Key>,
        F: Reaches<J, S, Mail<J, S>>,
        F: Crosses<S>,
        F: Carries<Envelope<ChannelApi<S>, S>, ChannelsOf<S>>,
    {
        let channel = <S as Route<J>>::channel(silo).and_then(|it| it.mailbox());
        let key = silo
            .codec()
            .and_then(|codec| encode::<BufferOf<S>, _, _>(codec, &key, silo.config().into()));
        let (Some(channel), Some(key)) = (channel, key) else {
            return Err(CallError::Refused(Refusal::Other));
        };
        let line = Line {
            interface: Fingerprint::interface::<J>(),
            key: key.as_ref().to_vec(),
        };
        drop(key);
        let until = until(silo, None);
        let asked = Self::ask(silo, channel, until, |answer| Delete {
            line,
            position,
            until,
            answer,
        });
        let Some(deleted) = asked.await else {
            return Err(CallError::Refused(Refusal::Other));
        };
        told::<S, _>(deleted).await.map_err(CallError::from)
    }
}
