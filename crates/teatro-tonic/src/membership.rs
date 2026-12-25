use core::pin::pin;
use std::io;

use bytes::Bytes;
use duplicate::duplicate_item;
use futures_util::future::Either;
use futures_util::future::select;
use teatro_silo::Boot;
use teatro_silo::Cluster;
use teatro_silo::Local;
use teatro_silo::Seed;
use teatro_silo::Shared;
use teatro_silo::SharedSilo;
use teatro_silo::Silo;
use teatro_silo::SpawnLocal;
use teatro_silo::binding::Flavor;
use teatro_silo::cluster::Accompanied;
use teatro_silo::cluster::Companion;
use teatro_silo::cluster::CompanionResult;
use teatro_silo::cluster::Linked;
use tokio::sync::oneshot;
use tonic_health::server::HealthReporter;

use crate::Listener;
use crate::Peer;
use crate::TonicConfig;
use crate::TonicLink;
use crate::server::end_watches;

/// Listen where `settings` say, and open the links that send from there: half
/// of what a silo needs to join a cluster. A crate with a directory completes
/// it, as `teatro_etcd::join` does, or you, with a
/// [`Membership`](teatro_silo::cluster::Membership) of your own.
///
/// `seed` is drawn for this start of the silo alone, as [`Seed`] tells.
///
/// The silo serves its peers from its start until it drained. While it drains,
/// its health is [reported](Listener::report_drains) as not serving. Take
/// [`Listener::health`] from the listener before the silo joins, to report on
/// more.
///
/// A [stop](teatro_silo::lifecycle#stopping-a-silo) of the silo frees the
/// address, also when its drain was cut short. Connections that are still open
/// then answer the requests they have, decline what else comes in, and close. A
/// client that watches the health of a service you added keeps its connection
/// until you clear the status of that service.
///
/// # Errors
///
/// When the address cannot be bound.
pub fn listen(settings: &TonicConfig, seed: Seed) -> io::Result<Linked<Peer, TonicLink, Listener>> {
    let listener = Listener::bind(settings, seed)?;
    let me = listener.me().clone();
    Ok(Linked {
        links: TonicLink::new(me.clone(), settings),
        me,
        listener,
    })
}

/// Ends the watches on the health of a server once it is dropped, as a stop of
/// the silo does without asking it to end first.
struct Watches(HealthReporter);

impl Drop for Watches {
    fn drop(&mut self) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(end_watches(self.0.clone()));
        }
    }
}

/// Serves the peers of the silo until it drained, and reports the drain to
/// whoever asks for the health of the server.
#[duplicate_item(
    flavor      serve_on      silo_bounds;
    [Shared]    [serve]       [SharedSilo + Silo<Cluster: Cluster<Buffer = Bytes, Peer = Peer>>];
    [Local]     [serve_local] [Silo<Binding: SpawnLocal, Cluster: Cluster<Buffer = Bytes, Peer = Peer>>];
)]
impl<S> Companion<S, flavor> for Listener
where
    S: silo_bounds,
{
    fn prepare(&self, boot: &mut Boot<S>) {
        self.report_drains(boot);
    }

    fn run(self, silo: Accompanied<S>) -> <flavor as Flavor>::Boxed<CompanionResult> {
        Box::pin(async move {
            // The server may run on other threads than the silo, and what
            // tells of its drain may not.
            let (stop, stopped) = oneshot::channel();
            let watches = Watches(self.health());
            let serving = pin!(self.serve_on(silo.silo().clone(), async move {
                let _stopped_or_gone = stopped.await;
            }));
            let served = match select(serving, pin!(silo.drained())).await {
                Either::Left((served, _)) => served,
                Either::Right(((), serving)) => {
                    end_watches(watches.0.clone()).await;
                    let _failed_meanwhile = stop.send(());
                    serving.await
                }
            };
            Ok(served?)
        })
    }
}
