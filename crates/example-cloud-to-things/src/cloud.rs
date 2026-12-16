//! Grains hosted by cloud silos on a work-stealing executor.

use alloc::collections::BTreeMap;
use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::CallInto;
use teatro::Caller;
use teatro::Clock;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Messenger;
use teatro::NoReply;
use teatro::Query;
use teatro::Stateless;
use teatro::Virtual;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Respond;
use teatro::system::Publish;
use teatro::system::TopicApi;

use crate::api::DeadLetters;
use crate::api::DeviceApi;
use crate::api::DeviceDisconnected;
use crate::api::DeviceId;
use crate::api::GatewayApi;
use crate::api::GatewayRequest;
use crate::api::GetDevicePower;
use crate::api::GetPower;
use crate::api::InstallationApi;
use crate::api::InstallationRequest;
use crate::api::PostPower;
use crate::api::Power;
use crate::api::PowerReported;
use crate::api::RefreshPower;
use crate::api::SetDevicePower;
use crate::api::SetPower;
use crate::api::Timestamp;

/// Stateless entry point for API requests about one installation.
#[derive(Debug, Default)]
pub struct Gateway;

/// The installation did not confirm the change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotApplied;

impl From<NoReply> for NotApplied {
    fn from(NoReply: NoReply) -> Self {
        Self
    }
}

impl Grain for Gateway {
    type Interface = GatewayApi;
    type Error = NotApplied;
}

impl Stateless for Gateway {}

/// Awaiting the installation's reply here is safe: a stateless grain never
/// blocks a call cycle, since any call back finds a free activation.
impl<C> Query<PostPower, C> for Gateway
where
    C: Activation<Interface = GatewayApi>
        + Caller<InstallationApi, SetDevicePower, Pending: Send>
        + Send,
{
    async fn query(&self, msg: PostPower, cx: &mut C) -> Result<(), NotApplied> {
        let installation = GrainId::new(*cx.id().key());
        let request = SetDevicePower {
            device: msg.device,
            power: msg.power,
        };
        let reply = cx
            .call(&installation, request)
            .await
            .map_err(|_undelivered| NotApplied)?;
        Ok(reply.await?)
    }
}

/// Power last commanded to, or reported by, each device of an installation.
/// This map is the persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Installation {
    devices: BTreeMap<DeviceId, Power>,
}

/// Why an installation turn failed. Like any write turn it is saved, so a
/// handler that fails leaves the state as it should be kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallationError {
    /// The device did not receive the command; a dead letter was published.
    DeviceUnreachable,
    /// Neither the device nor the dead-letter stream received the command.
    DeadLetterLost,
}

impl Grain for Installation {
    type Interface = InstallationApi;
    type Error = InstallationError;
}

impl Virtual for Installation {}

impl<C> Handle<SetDevicePower, C> for Installation
where
    C: Activation<Interface = InstallationApi>
        + Messenger<DeviceApi, SetPower>
        + Messenger<TopicApi<DeadLetters>, Publish<DeadLetters>>
        + Clock<Instant = Timestamp>
        + Send,
{
    async fn handle(&mut self, msg: SetDevicePower, cx: &mut C) -> Result<(), InstallationError> {
        let device = GrainId::<DeviceApi>::new(msg.device);
        match cx.send(&device, SetPower(msg.power)).await {
            Ok(()) => {
                self.devices.insert(msg.device, msg.power);
                Ok(())
            }
            Err(undelivered) => {
                let letter = DeviceDisconnected {
                    installation: *cx.id().key(),
                    device: msg.device,
                    message: undelivered.into_message(),
                    at: cx.now(),
                };
                let stream = GrainId::<TopicApi<DeadLetters>>::new(msg.device);
                cx.send(&stream, Publish(letter))
                    .await
                    .map_err(|_undelivered| InstallationError::DeadLetterLost)?;
                Err(InstallationError::DeviceUnreachable)
            }
        }
    }
}

impl<C: Send> Query<GetDevicePower, C> for Installation {
    fn query(
        &self,
        msg: GetDevicePower,
        _cx: &mut C,
    ) -> impl Future<Output = Result<Option<Power>, InstallationError>> + Send {
        ready(Ok(self.devices.get(&msg.device).copied()))
    }
}

impl<C> Handle<RefreshPower, C> for Installation
where
    C: Activation<Interface = InstallationApi>
        + CallInto<DeviceApi, GetPower, InstallationApi, PowerReported>
        + Send,
{
    async fn handle(&mut self, msg: RefreshPower, cx: &mut C) -> Result<(), InstallationError> {
        let me = cx.id().clone();
        cx.call_into(&GrainId::new(msg.device), GetPower, &me, msg.device)
            .await
            .map_err(|_undelivered| InstallationError::DeviceUnreachable)
    }
}

impl<C: Send> Handle<PowerReported, C> for Installation {
    fn handle(
        &mut self,
        PowerReported { device, power }: PowerReported,
        _cx: &mut C,
    ) -> impl Future<Output = Result<(), InstallationError>> + Send {
        match power {
            Ok(Some(power)) => {
                self.devices.insert(device, power);
            }
            Ok(None) | Err(NoReply) => {
                self.devices.remove(&device);
            }
        }
        ready(Ok(()))
    }
}

impl<C, R> Dispatch<C, R> for Gateway
where
    C: Activation<Interface = GatewayApi>
        + Caller<InstallationApi, SetDevicePower, Pending: Send>
        + Send,
    R: Respond<PostPower> + Send,
{
    fn access(request: &GatewayRequest) -> Access {
        match request {
            GatewayRequest::PostPower(_) => Access::Read,
        }
    }

    async fn dispatch(
        &mut self,
        request: GatewayRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), NotApplied> {
        match request {
            GatewayRequest::PostPower(msg) => {
                Respond::<PostPower>::respond(responder, Query::query(&*self, msg, cx).await?);
            }
        }
        Ok(())
    }

    async fn query(
        &self,
        request: GatewayRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<Result<(), NotApplied>, GatewayRequest> {
        Ok(match request {
            GatewayRequest::PostPower(msg) => Query::query(self, msg, cx)
                .await
                .map(|reply| Respond::<PostPower>::respond(responder, reply)),
        })
    }
}

impl<C, R> Dispatch<C, R> for Installation
where
    C: Activation<Interface = InstallationApi>
        + Messenger<DeviceApi, SetPower>
        + Messenger<TopicApi<DeadLetters>, Publish<DeadLetters>>
        + Clock<Instant = Timestamp>
        + CallInto<DeviceApi, GetPower, InstallationApi, PowerReported>
        + Send,
    R: Respond<SetDevicePower>
        + Respond<GetDevicePower>
        + Respond<RefreshPower>
        + Respond<PowerReported>
        + Send,
{
    fn access(request: &InstallationRequest) -> Access {
        match request {
            InstallationRequest::SetDevicePower(_)
            | InstallationRequest::RefreshPower(_)
            | InstallationRequest::PowerReported(_) => Access::Write,
            InstallationRequest::GetDevicePower(_) => Access::Read,
        }
    }

    async fn dispatch(
        &mut self,
        request: InstallationRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<(), InstallationError> {
        match request {
            InstallationRequest::SetDevicePower(msg) => {
                Respond::<SetDevicePower>::respond(responder, Handle::handle(self, msg, cx).await?);
            }
            InstallationRequest::GetDevicePower(msg) => {
                Respond::<GetDevicePower>::respond(responder, Query::query(&*self, msg, cx).await?);
            }
            InstallationRequest::RefreshPower(msg) => {
                Respond::<RefreshPower>::respond(responder, Handle::handle(self, msg, cx).await?);
            }
            InstallationRequest::PowerReported(msg) => {
                Respond::<PowerReported>::respond(responder, Handle::handle(self, msg, cx).await?);
            }
        }
        Ok(())
    }

    async fn query(
        &self,
        request: InstallationRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> Result<Result<(), InstallationError>, InstallationRequest> {
        match request {
            InstallationRequest::GetDevicePower(msg) => Ok(Query::query(self, msg, cx)
                .await
                .map(|reply| Respond::<GetDevicePower>::respond(responder, reply))),
            write @ (InstallationRequest::SetDevicePower(_)
            | InstallationRequest::RefreshPower(_)
            | InstallationRequest::PowerReported(_)) => Err(write),
        }
    }
}
