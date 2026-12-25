//! The scenario of a grain that panics, which ends the process: run it in a
//! child process, and look at what that one told before it ended.

use alloc::boxed::Box;
use core::fmt;
use core::future::Future;
use core::future::ready;

use derive_where::derive_where;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Refusal;
use teatro::Virtual;
use teatro::runtime::Decodes;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::local;

use super::Harness;
use super::KitStore;

/// What the grain of the scenario panics with.
pub const BLOWN: &str = "the fuse blew on purpose";

/// What [`a_panicking_write_turn`] tells before its grain panics, and
/// all it may tell.
pub const TOLD: [&str; 2] = ["saved 1", "charged Ok(1)"];

/// What a process that goes on after the panic tells.
pub const WENT_ON: &str = "went on";

/// Tells something to whoever outlives the process, before it returns.
pub type Tell = fn(fmt::Arguments<'_>);

/// A virtual grain that panics when told to.
#[teatro::interface(
    name = "kit.fuse",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy),
)]
pub trait FuseApi {
    /// Suite message `kit.fuse.charge`: how often it was charged.
    fn charge() -> u32;
    /// Suite message `kit.fuse.blow`: charge it, and panic.
    fn blow() -> u32;
}

/// The [`FuseApi`] grain, which holds how often it was charged.
#[derive(Debug, Default, Clone, LocalDispatch)]
pub struct Fuse(u32);

impl Grain for Fuse {
    type Interface = FuseApi;
    type Error = NoReply;
}

impl Virtual for Fuse {}

impl<C> LocalHandle<Charge, C> for Fuse {
    fn handle(&mut self, _: Charge, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += 1;
        ready(Ok(self.0))
    }
}

impl<C> LocalHandle<Blow, C> for Fuse {
    #[expect(clippy::panic, reason = "the scenario is about this panic")]
    async fn handle(&mut self, _: Blow, _: &mut C) -> Result<u32, NoReply> {
        self.0 += 1;
        panic!("{BLOWN}");
    }
}

/// The store of the fuses, which tells of each save it is asked for.
#[derive(LocalDispatch)]
struct Ledger {
    store: KitStore<Fuse>,
    tell: Tell,
}

impl Grain for Ledger {
    type Interface = StoreApi<Fuse>;
    type Error = ();
}

impl Pinned for Ledger {}

impl<C: teatro::Activation<Interface = StoreApi<Fuse>>> LocalHandle<Load<Fuse>, C> for Ledger {
    fn handle(
        &mut self,
        load: Load<Fuse>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Option<(Fuse, ETag)>, ()>> {
        self.store.handle(load, cx)
    }
}

impl<C: teatro::Activation<Interface = StoreApi<Fuse>>> LocalHandle<Save<Fuse>, C> for Ledger {
    fn handle(
        &mut self,
        save: Save<Fuse>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Saved<Fuse>, ()>> {
        (self.tell)(format_args!("saved {}", save.grain.0));
        self.store.handle(save, cx)
    }
}

impl<C: teatro::Activation<Interface = StoreApi<Fuse>>> LocalHandle<Clear<Fuse>, C> for Ledger {
    fn handle(
        &mut self,
        clear: Clear<Fuse>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, ()>> {
        self.store.handle(clear, cx)
    }
}

/// A silo that hosts fuses.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
struct Panel<B: Binding> {
    binding: B,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    fuses: Host<FuseApi, Self>,
    store: Host<StoreApi<Fuse>, Self>,
}

impl<B: Binding> Silo for Panel<B> {
    type Binding = B;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Standalone;

    fn binding(&self) -> &B {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(impl<B: Binding> Panel<B> {
    SpawnApi<LocalTask> => spawner,
    FuseApi => fuses,
    StoreApi<Fuse> => store,
});

/// A grain panics in a write turn after one that succeeded. `tell` hears of
/// every save its store is asked for, of every answer its caller gets, and
/// that the process [went on](WENT_ON), if it did.
pub async fn a_panicking_write_turn<H: Harness>(binding: H::Binding, tell: Tell) {
    async fn ask<B, M>(client: Client<Panel<B>>, msg: M) -> Result<u32, CallError>
    where
        B: Binding,
        M: Message<Reply = u32>,
        FuseApi: teatro::Accepts<M> + Decodes<M>,
    {
        match client.request_local(&GrainId::<FuseApi>::new(1), msg).await {
            Ok(awaiting) => awaiting.reply().await,
            Err(_undelivered) => Err(CallError::Refused(Refusal::Other)),
        }
    }
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let silo: &'static Panel<H::Binding> = Box::leak(Box::new(Panel {
        binding,
        config: SiloConfig::default(),
        spawner: local::spawner(&mut boot, config()),
        fuses: local::host_virtual::<Fuse, _>(&mut boot, config()),
        store: local::pin_all(
            &mut boot,
            config(),
            Ledger {
                store: KitStore::default(),
                tell,
            },
        ),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    let client = Client::new(silo);
    tell(format_args!("charged {:?}", ask(client, Charge).await));
    tell(format_args!("blew {:?}", ask(client, Blow).await));
    tell(format_args!("{WENT_ON}"));
}
