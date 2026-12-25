//! A message to a grain that the silo does not host.
#[path = "grains/mod.rs"]
mod grains;
use grains::*;

teatro_silo::silo! {
    struct Node on TokioLocal {
        hellos: stored HelloApi => Hello in MemoryStores,
    }
}

async fn ring(client: teatro_silo::silo::Client<SiloOf<Node>>) {
    let far = GrainId::<FarApi>::new(1);
    let _ = client.request_local(&far, Ring);
}

fn main() {}
