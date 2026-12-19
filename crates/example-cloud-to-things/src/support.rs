//! The cloud grain that keeps the commands devices never received, for
//! whoever supports the installations: the subscriber of the dead letters.

use alloc::vec::Vec;
use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::Query;
use teatro::Virtual;
use teatro::system::Subscriptions;

pub use crate::api::Attend;
pub use crate::api::CommandLost;
use crate::api::DeadLetters;
use crate::api::DeviceDisconnected;
pub use crate::api::GetLostCommands;
pub use crate::api::SupportApi;
use crate::climate::NotSubscribed;

/// The commands lost. This is the persisted state.
#[derive(Debug, Default, Clone, Serialize, Deserialize, Dispatch)]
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
        CommandLost { letter }: CommandLost,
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
