//! A silo that hosts the grains of the shop, stored in a `SQLite` file, and a
//! web server that shows them.

pub mod web;

#[cfg(test)]
mod tests;

use core::error::Error;
use core::net::SocketAddr;
use std::env;
use std::fs;
use std::path::Path;

use shopping_cart::Cart;
use shopping_cart::CartApi;
use shopping_cart::Product;
use shopping_cart::ProductApi;
use shopping_cart::Session;
use shopping_cart::SessionApi;
use shopping_cart::User;
use shopping_cart::UserApi;
use teatro::system::spawn::SpawnApi;
use teatro_postcard::Postcard;
use teatro_silo::binding::SendTask;
use teatro_silo::cluster::Standalone;
use teatro_silo::host::Host;
use teatro_silo::host::HostConfig;
use teatro_silo::host::Stored;
use teatro_silo::host::StoredConfig;
use teatro_silo::lifecycle::Boot;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::lifecycle::Running;
use teatro_silo::shared;
use teatro_silo::silo::Client;
use teatro_silo::silo::Silo;
use teatro_silo::silo::SiloConfig;
use teatro_tokio::Tokio;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::StoreGrain;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tokio::net::TcpListener;
use tokio::signal::ctrl_c;
use tracing::error;
use tracing::info;

// Where the web server listens, unless the first argument says otherwise.
const ADDRESS: &str = "127.0.0.1:3000";

// Where the grains are kept: in the repository's ignored `.data`, from
// wherever the program is run.
const DATABASE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../.data/shopping-cart.db");

/// The silo: the process that hosts grains. It runs their turns on tokio and
/// holds one host for each interface it serves.
#[derive(Debug)]
pub struct Node {
    binding: Tokio,
    config: SiloConfig,
    // Starts the tasks that activations run in.
    spawner: Host<SpawnApi<SendTask>, Self>,
    // The one connection to the database file.
    database: Host<DatabaseApi, Self>,
    // The grains, each with the grain that stores its type.
    carts: Stored<Cart, Self>,
    products: Stored<Product, Self>,
    users: Stored<User, Self>,
    sessions: Stored<Session, Self>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    // This silo is on its own, without a cluster.
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

// Which field serves which interface.
teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    DatabaseApi => database,
    stored CartApi = Cart => carts,
    stored ProductApi = Product => products,
    stored UserApi = User => users,
    stored SessionApi = Session => sessions,
});
teatro_silo::tasks!(Node {
    pinned Database,
    virtual Cart,
    virtual Product,
    virtual User,
    virtual Session,
    pinned StoreGrain<Cart, Postcard>,
    pinned StoreGrain<Product, Postcard>,
    pinned StoreGrain<User, Postcard>,
    pinned StoreGrain<Session, Postcard>,
});

/// Start the silo, with its grains kept in the database file at `path`.
async fn start(path: &str) -> Result<(&'static Node, Running<Node>), Box<dyn Error + Send + Sync>> {
    let database = Database::open(path, &DatabaseConfig::default()).await?;
    let store = TursoStore::new(Postcard, &TursoConfig::default());

    let mut boot = Boot::new();
    // A silo lives as long as the program, so it is leaked on purpose.
    let node: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::current()?,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        database: shared::pin_all(&mut boot, HostConfig::default(), database),
        carts: shared::host_stored(&mut boot, StoredConfig::default(), &store),
        products: shared::host_stored(&mut boot, StoredConfig::default(), &store),
        users: shared::host_stored(&mut boot, StoredConfig::default(), &store),
        sessions: shared::host_stored(&mut boot, StoredConfig::default(), &store),
    }));
    let running = boot.start(node)?;
    Ok((node, running))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();

    let address: SocketAddr = env::args().nth(1).as_deref().unwrap_or(ADDRESS).parse()?;
    // Taken before anything starts, so that a busy port ends the program here.
    let listener = TcpListener::bind(address).await?;

    if let Some(directory) = Path::new(DATABASE).parent() {
        fs::create_dir_all(directory)?;
    }
    let (node, running) = start(DATABASE).await?;
    let router = web::router(Client::new(node)).await?;

    let address = listener.local_addr()?;
    info!(%address, "Shop open");

    // On Ctrl-C the server takes no new requests and finishes those it has.
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            // If the signal cannot be waited for, close the shop.
            if let Err(error) = ctrl_c().await {
                error!(%error, "cannot wait for Ctrl-C");
            }
        })
        .await?;

    // Draining lets every grain finish and save before the program ends.
    let drained = running.drain(DrainConfig::default()).await;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}
