use teatro::Anywhere;
use teatro::Grain;
use teatro::NoReply;
use teatro::Pinned;
use tokio::sync::oneshot;

/// A grain whose turns the test holds up.
#[teatro::interface(
    name = "nats.gate",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize),
    mailbox(derive(Debug)),
)]
pub(crate) trait GateApi {
    /// Return once the test opened the gate.
    fn pass();
}

/// One gate for every key, shut until the test sends on `shut`.
#[derive(Debug, teatro::LocalDispatch)]
pub(crate) struct Gate {
    pub(crate) shut: Option<oneshot::Receiver<()>>,
}

impl Grain for Gate {
    type Interface = GateApi;
    type Error = NoReply;
}

impl Pinned for Gate {}

impl<C> teatro::LocalHandle<Pass, C> for Gate {
    async fn handle(&mut self, Pass {}: Pass, _: &mut C) -> Result<(), NoReply> {
        if let Some(shut) = self.shut.take() {
            let _dropped = shut.await;
        }
        Ok(())
    }
}
