//! The cloud grain that keeps the commands devices never received, for
//! whoever supports the installations: the subscriber of the dead letters.

use alloc::vec::Vec;
use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::Query;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Respond;
use teatro::system::Delivery;
use teatro::system::Subscriptions;

use crate::api::DeadLetters;
use crate::api::DeviceDisconnected;
use crate::api::DeviceId;
use crate::climate::NotSubscribed;
use crate::mailbox::mailbox;

/// The commands lost across every installation.
#[derive(Debug)]
pub enum SupportApi {}

impl GrainInterface for SupportApi {
    const NAME: &'static str = "hvac.support";
    const VERSION: u16 = 1;
    type Key = ();
    type Request = SupportRequest;
    type Placement = Anywhere;
}

mailbox! {
    /// Mailbox of [`SupportApi`].
    SupportRequest of SupportApi { Attend, GetLostCommands, CommandLost }
}

/// Keep the commands a device does not receive from now on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attend {
    /// Device to attend.
    pub device: DeviceId,
}

impl Message for Attend {
    const NAME: &'static str = "hvac.support.attend";
    type Reply = ();
}

/// Every command lost so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetLostCommands;

impl Message for GetLostCommands {
    const NAME: &'static str = "hvac.support.get_lost_commands";
    type Reply = Vec<DeviceDisconnected>;
}

/// An item of [`DeadLetters`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandLost(pub DeviceDisconnected);

impl Message for CommandLost {
    const NAME: &'static str = "hvac.support.command_lost";
    type Reply = ();
}

impl From<((), DeviceDisconnected)> for CommandLost {
    fn from(((), letter): ((), DeviceDisconnected)) -> Self {
        Self(letter)
    }
}

impl Delivery<DeadLetters> for CommandLost {
    type Context = ();
}

/// The commands lost. This is the persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Support {
    lost: Vec<DeviceDisconnected>,
}

impl Grain for Support {
    type Interface = SupportApi;
    type Error = NotSubscribed;
}

impl Virtual for Support {}

impl<C> Handle<Attend, C> for Support
where
    C: Activation<Interface = SupportApi>
        + Subscriptions<DeadLetters, SupportApi, CommandLost>
        + Send,
{
    async fn handle(&mut self, Attend { device }: Attend, cx: &mut C) -> Result<(), NotSubscribed> {
        let me = cx.id().clone();
        cx.subscribe(&device, &me, ())
            .await
            .map_err(|_undelivered| NotSubscribed)
    }
}

impl<C: Send> Handle<CommandLost, C> for Support {
    fn handle(
        &mut self,
        CommandLost(letter): CommandLost,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NotSubscribed>> + Send {
        if !self.lost.contains(&letter) {
            self.lost.push(letter);
        }
        ready(Ok(()))
    }
}

impl<C: Send> Query<GetLostCommands, C> for Support {
    fn query(
        &self,
        _: GetLostCommands,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<DeviceDisconnected>, NotSubscribed>> + Send {
        ready(Ok(self.lost.clone()))
    }
}

impl<C, R> Dispatch<C, R> for Support
where
    C: Activation<Interface = SupportApi>
        + Subscriptions<DeadLetters, SupportApi, CommandLost>
        + Send,
    R: Respond<Attend> + Respond<GetLostCommands> + Respond<CommandLost> + Send,
{
    fn access(request: &SupportRequest) -> Access {
        match request {
            SupportRequest::GetLostCommands(_) => Access::Read,
            SupportRequest::Attend(_) | SupportRequest::CommandLost(_) => Access::Write,
        }
    }

    async fn dispatch(
        &mut self,
        request: SupportRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), NotSubscribed> {
        match request {
            SupportRequest::Attend(msg) => {
                self.handle(msg, cx).await?;
                Respond::<Attend>::respond(responder, ());
            }
            SupportRequest::CommandLost(msg) => {
                self.handle(msg, cx).await?;
                Respond::<CommandLost>::respond(responder, ());
            }
            SupportRequest::GetLostCommands(msg) => {
                let lost = Query::query(&*self, msg, cx).await?;
                Respond::<GetLostCommands>::respond(responder, lost);
            }
        }
        Ok(())
    }

    async fn query(
        &self,
        request: SupportRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<Result<(), NotSubscribed>, SupportRequest> {
        match request {
            SupportRequest::GetLostCommands(msg) => Ok(Query::query(self, msg, cx)
                .await
                .map(|lost| Respond::<GetLostCommands>::respond(responder, lost))),
            write @ (SupportRequest::Attend(_) | SupportRequest::CommandLost(_)) => Err(write),
        }
    }
}
