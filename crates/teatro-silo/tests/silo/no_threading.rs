//! A binding that does not say how it runs grains.
#[path = "grains/mod.rs"]
mod grains;
use core::time::Duration;
use grains::*;
use teatro_silo::binding::{Binding, LocalTask, SpawnLocal};

struct Mine(TokioLocal);

impl Binding for Mine {
    type Channels = <TokioLocal as Binding>::Channels;
    type Handles = <TokioLocal as Binding>::Handles;
    type Sleep = <TokioLocal as Binding>::Sleep;

    fn now(&self) -> Duration {
        self.0.now()
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.0.sleep(duration)
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.0.end()
    }
}

impl SpawnLocal for Mine {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        SpawnLocal::spawn_local(&self.0, task)
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        self.0.offer_local(task)
    }
}

teatro_silo::silo! {
    struct Node on Mine {
        hellos: stored HelloApi => Hello in MemoryStores,
        far: remote FarApi,
    }
}

fn main() {}
