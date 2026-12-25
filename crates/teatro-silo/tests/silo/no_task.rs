//! A silo written by hand that does not make the task of a grain.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;
use teatro::system::SpawnApi;
use teatro_silo::binding::{SendTask, Shared};
use teatro_silo::host::{Host, HostConfig};
use teatro_silo::lifecycle::Boot;
use teatro_silo::part::Part;
use teatro_silo::silo::{Silo, SiloConfig};
use teatro_tokio::Tokio;

#[teatro::interface(name = "asker", version = 1, key = u8, placement = Anywhere)]
trait AskerApi {
    fn ask();
}

#[derive(Default, teatro::LocalDispatch)]
struct Asker;

impl Grain for Asker {
    type Interface = AskerApi;
    type Error = NoReply;
}

impl teatro::grain::Pinned for Asker {}

impl<C> LocalHandle<Ask, C> for Asker {
    async fn handle(&mut self, _: Ask, _: &mut C) -> Result<(), NoReply> {
        Ok(())
    }
}

struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    askers: Host<AskerApi, Self>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    AskerApi => askers,
});

fn hosted(boot: &mut Boot<Node>) -> Host<AskerApi, Node> {
    Part::<Node, Shared>::open(Pinned::new(Asker), boot)
}

fn pinned(boot: &mut Boot<Node>) -> Host<AskerApi, Node> {
    teatro_silo::shared::pin_all(boot, HostConfig::default(), Asker)
}

fn main() {}
