//! A silo that hosts carts and products, stored in a `SQLite` file, and a web
//! server that shows them.

pub mod web;

use core::error::Error;
use core::net::SocketAddr;
use std::env;
use std::fs;
use std::io::Write as _;
use std::io::stdout;
use std::path::Path;

use shopping_cart::Cart;
use shopping_cart::CartApi;
use shopping_cart::Product;
use shopping_cart::ProductApi;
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
use teatro_silo::shared;
use teatro_silo::silo::Client;
use teatro_silo::silo::Silo;
use teatro_silo::silo::SiloConfig;
use teatro_tokio::Tokio;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tokio::net::TcpListener;
use tokio::signal::ctrl_c;

// Where the web server listens, unless the first argument says otherwise.
const ADDRESS: &str = "127.0.0.1:3000";

// Where carts and stock are kept: in the repository's ignored `.data`, from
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
}

impl Silo for Node {
    type Binding = Tokio;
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
});

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let address: SocketAddr = env::args().nth(1).as_deref().unwrap_or(ADDRESS).parse()?;
    // Taken before anything starts, so that a busy port ends the program here.
    let listener = TcpListener::bind(address).await?;

    if let Some(directory) = Path::new(DATABASE).parent() {
        fs::create_dir_all(directory)?;
    }
    let database = Database::open(DATABASE, &DatabaseConfig::default()).await?;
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
    }));
    let running = boot.start(node)?;

    let mut out = stdout();
    writeln!(out, "Shop open at http://{}", listener.local_addr()?)?;
    writeln!(out, "Press Ctrl-C to close it.")?;

    // On Ctrl-C the server takes no new requests and finishes those it has.
    axum::serve(listener, web::router(Client::new(node)))
        .with_graceful_shutdown(async {
            // If the signal cannot be waited for, close the shop.
            if let Err(error) = ctrl_c().await {
                web::report(&error);
            }
        })
        .await?;

    // Draining lets every grain finish and save before the program ends.
    let drained = running.drain(DrainConfig::default()).await;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    writeln!(out, "Silo drained.")?;
    Ok(())
}
