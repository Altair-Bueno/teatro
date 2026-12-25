//! The cloud grains a command goes through first, hosted by cloud silos on a
//! work-stealing executor.

use alloc::collections::BTreeMap;
use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::CallError;
use teatro::Clock;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalCallInto;
use teatro::LocalCaller;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::LocalQuery;
use teatro::Stateless;
use teatro::Virtual;
use teatro::system::Publish;
use teatro::system::TopicApi;

use crate::api::DeadLetters;
use crate::api::DeviceApi;
use crate::api::DeviceDisconnected;
use crate::api::DeviceId;
use crate::api::GatewayApi;
use crate::api::GetDevicePower;
use crate::api::GetPower;
use crate::api::InstallationApi;
use crate::api::PostPower;
use crate::api::Power;
use crate::api::PowerReported;
use crate::api::RefreshPower;
use crate::api::SetDevicePower;
use crate::api::SetPower;
use crate::api::Timestamp;

/// Stateless entry point for API requests about one installation.
#[derive(Debug, Default, LocalDispatch)]
pub struct Gateway;

/// The installation did not confirm the change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotApplied;

impl From<CallError> for NotApplied {
    fn from(_: CallError) -> Self {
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
impl<C> LocalQuery<PostPower, C> for Gateway
where
    C: Activation<Interface = GatewayApi> + LocalCaller<InstallationApi, SetDevicePower>,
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
#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch)]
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

impl<C> LocalHandle<SetDevicePower, C> for Installation
where
    C: Activation<Interface = InstallationApi>
        + LocalMessenger<DeviceApi, SetPower>
        + LocalMessenger<TopicApi<DeadLetters>, Publish<DeadLetters>>
        + Clock<Instant = Timestamp>,
{
    async fn handle(&mut self, msg: SetDevicePower, cx: &mut C) -> Result<(), InstallationError> {
        let device = GrainId::<DeviceApi>::new(msg.device);
        match cx.send(&device, SetPower { power: msg.power }).await {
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

impl<C> LocalQuery<GetDevicePower, C> for Installation {
    fn query(
        &self,
        msg: GetDevicePower,
        _cx: &mut C,
    ) -> impl Future<Output = Result<Option<Power>, InstallationError>> {
        ready(Ok(self.devices.get(&msg.device).copied()))
    }
}

impl<C> LocalHandle<RefreshPower, C> for Installation
where
    C: Activation<Interface = InstallationApi>
        + LocalCallInto<DeviceApi, GetPower, InstallationApi, PowerReported>,
{
    async fn handle(&mut self, msg: RefreshPower, cx: &mut C) -> Result<(), InstallationError> {
        let me = cx.id().clone();
        cx.call_into(&GrainId::new(msg.device), GetPower, &me, msg.device)
            .await
            .map_err(|_undelivered| InstallationError::DeviceUnreachable)
    }
}

impl<C> LocalHandle<PowerReported, C> for Installation {
    fn handle(
        &mut self,
        PowerReported { device, power }: PowerReported,
        _cx: &mut C,
    ) -> impl Future<Output = Result<(), InstallationError>> {
        match power {
            Ok(Some(power)) => {
                self.devices.insert(device, power);
            }
            Ok(None) | Err(CallError::Refused(_) | CallError::NoReply) => {
                self.devices.remove(&device);
            }
        }
        ready(Ok(()))
    }
}
