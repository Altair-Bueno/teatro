//! Macros for the boilerplate of teatro grains, re-exported by `teatro`
//! under its `macros` feature.
//!
//! - [`interface`](macro@interface): declares an interface as a trait whose
//!   methods are its messages, and generates its messages, its mailbox and
//!   their routing to any grain's handlers.
//! - [`LocalDispatch`](macro@LocalDispatch) and [`Dispatch`](macro@Dispatch):
//!   on a grain, route its interface's mailbox to its handlers.
//! - [`Message`](macro@Message): implements `Message` for a message declared
//!   outside an interface, such as one several interfaces accept.
//!
//! Every macro names the teatro crate it expands to with `crate = path`,
//! `::teatro` by default, for crates that depend on `teatro-core` directly;
//! the grain derives take it as `#[dispatch(crate = path)]`.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use proc_macro::TokenStream;
use syn::DeriveInput;
use syn::parse_macro_input;

mod api;
mod args;
mod dispatch;
mod mailbox;
mod message;

/// Declares a grain interface as a trait whose methods are its messages.
///
/// ```ignore
/// #[teatro::interface(
///     name = "hvac.support",
///     version = 1,
///     key = (),
///     placement = Anywhere,
///     derive(Debug, Clone, Serialize, Deserialize),
/// )]
/// pub trait SupportApi {
///     /// Keep the commands a device does not receive from now on.
///     fn attend(device: DeviceId);
///     #[query]
///     fn get_lost_commands() -> Vec<DeviceDisconnected>;
/// }
/// ```
///
/// The trait becomes the interface's marker type: an uninhabited enum, or a
/// struct when it has type parameters, which may have defaults; it is
/// `Debug` whatever its parameters are. Each method becomes a message struct
/// named after it (`Attend`), with one public field per argument, `derive(..)`
/// derived, the method's return type as its reply and
/// `"<interface name>.<method>"` as its wire name; `#[message(name = "..",
/// ttl = ..)]` overrides the name or sets a time to live. `#[accepts] fn
/// heard(_: Heard);` accepts a message declared elsewhere instead. A grain
/// receives `Activated` by implementing `LifecycleApi` besides its interface,
/// with [`Interfaces`](macro@Interfaces), not through its interface.
///
/// The interface gets `GrainInterface`, a hidden mailbox (with
/// `mailbox(derive(..))` derived, such as `Clone` for reminders), `Accepts` of
/// every message, `DecodeRequest`, `EncodeRequest`, and `LocalServe` and
/// `Serve` for every grain that handles them: `#[query]` messages as read
/// turns, the rest as write turns, or every one in the turns the grain's
/// `#[dispatch(reads)]` or `#[dispatch(writes)]` says. The mailbox is `Holds`
/// of every message, for the grains that take single ones as reads with
/// `#[dispatch(reads(..))]`. `#[silo_only]` messages are
/// never decoded from a frame, so they reach only grains on the sender's
/// silo: sending one to an interface whose placement lets its grains live on
/// another silo does not compile. `#[outcome(M)]` ones are decoded only as the
/// outcome of a call with `M`; with `#[outcome(M, acknowledged)]`, of a
/// request that asked only whether it was handled, whose reply is an
/// `Acknowledgement` that no codec decodes. `#[outcome]`
/// and `#[callback]` messages, such as topic items, are only `Receives`: the
/// runtime delivers them, callers cannot send them:
///
/// ```compile_fail,E0277
/// #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = teatro::Anywhere)]
/// trait LampApi {
///     fn switch(on: bool);
///     #[callback]
///     fn switched(on: bool);
/// }
///
/// fn send<I: teatro::Accepts<M>, M: teatro::Message>() {}
/// send::<LampApi, Switched>();
/// ```
///
/// `#[interface(lane, ..)]` sets `GrainInterface::LANE`, for the few
/// interfaces of the runtime whose pinned grains take what nobody could be
/// told to send again.
///
/// `#[interface(private, ..)]` declares an interface that is never
/// addressed or routed, only implemented by a grain besides its own, such
/// as the messages its reminders deliver to it. It takes no `name`, `version`,
/// `key`, `placement`, `params` or `lane`: it is named after its module and
/// trait, its messages, unless `#[message(name = "..")]` names them, after
/// its methods, and its key is uninhabited, so no grain id of it exists:
///
/// ```compile_fail,E0308
/// #[teatro::interface(private)]
/// trait LampReminders {
///     fn dim();
/// }
///
/// let _ = teatro::GrainId::<LampReminders>::new(());
/// ```
///
/// Only the messages `#[message(name = "..")]` names are decoded from a
/// frame, such as those a reminder delivers on another silo: a stored
/// message must keep its name when its module moves. A grain cannot set a
/// reminder of any other:
///
/// ```compile_fail,E0277
/// use teatro::system::{LocalSetReminder, ReminderName, Schedule};
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = teatro::Anywhere)]
/// trait LampApi {}
///
/// #[teatro::interface(private)]
/// trait LampReminders {
///     fn dim();
/// }
///
/// #[derive(teatro::Interfaces)]
/// #[interfaces(LampReminders)]
/// struct Lamp;
///
/// impl teatro::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::NoReply;
/// }
///
/// async fn dim_tonight<C: LocalSetReminder<Lamp>>(cx: &mut C) {
///     let tonight = Schedule::once(core::time::Duration::from_hours(8));
///     let _ = cx.remind(ReminderName::new("dim"), tonight, Dim).await;
/// }
/// ```
///
/// Named, it is stored, and decoded wherever the reminder fires:
///
/// ```
/// use teatro::system::{LocalSetReminder, ReminderName, Schedule};
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = teatro::Anywhere)]
/// trait LampApi {}
///
/// #[teatro::interface(private)]
/// trait LampReminders {
///     #[message(name = "doc.lamp.dim")]
///     fn dim();
/// }
///
/// #[derive(teatro::Interfaces)]
/// #[interfaces(LampReminders)]
/// struct Lamp;
///
/// impl teatro::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::NoReply;
/// }
///
/// async fn dim_tonight<C: LocalSetReminder<Lamp>>(cx: &mut C) {
///     let tonight = Schedule::once(core::time::Duration::from_hours(8));
///     let _ = cx.remind(ReminderName::new("dim"), tonight, Dim).await;
/// }
/// ```
#[proc_macro_attribute]
pub fn interface(attr: TokenStream, item: TokenStream) -> TokenStream {
    let item = parse_macro_input!(item as syn::ItemTrait);
    api::expand(attr, &item)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `Message`.
///
/// ```ignore
/// #[derive(Message)]
/// #[message(name = "hvac.support.attend", reply = ())]
/// pub struct Attend {
///     pub device: DeviceId,
/// }
/// ```
///
/// `name` (the stable wire name) and `reply` are required; `ttl` takes an
/// expression of type `Duration`, and `bounds(T: Bound, ..)` adds where
/// predicates the type itself does not carry.
#[proc_macro_derive(Message, attributes(message))]
pub fn derive_message(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    message::derive(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `Interfaces`: the grain implements the interfaces listed in
/// `#[interfaces(..)]` besides its own, and its mailbox is the union of
/// theirs.
///
/// ```ignore
/// #[derive(LocalDispatch, Interfaces)]
/// #[interfaces(LifecycleApi, DeviceReminders)]
/// pub struct Device { /* ... */ }
/// ```
///
/// A bare `#[interfaces]` lists none: the grain implements its own
/// interface alone, with a grain's mailbox all the same, so that the
/// capabilities over `Interfaces`, such as setting reminders,
/// take its messages. Such a grain, as any deriving `Interfaces`, is routed
/// `Api => field as Grain`.
///
/// `Interfaces::mail(msg)` puts a message of one of them in the grain's
/// mailbox, as a reminder the grain sets for itself holds it. A callback is not
/// among them, as only the runtime delivers it:
///
/// ```compile_fail,E0277
/// use teatro::Interfaces as _;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = teatro::Anywhere)]
/// trait LampApi {
///     fn switch(on: bool);
///     #[callback]
///     fn switched(on: bool);
/// }
///
/// #[derive(teatro::Interfaces)]
/// #[interfaces(teatro::LifecycleApi)]
/// struct Lamp;
///
/// impl teatro::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::NoReply;
/// }
///
/// let _ = Lamp::mail(Switch { on: true });
/// let _ = Lamp::mail(Switched { on: true });
/// ```
#[proc_macro_derive(Interfaces, attributes(interfaces, dispatch))]
pub fn derive_interfaces(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    dispatch::derive_interfaces(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `LocalDispatch` by handing every request to the grain's
/// interface, which routes it to the grain's `LocalHandle` and `LocalQuery`
/// implementations.
///
/// ```ignore
/// #[derive(LocalDispatch)]
/// pub struct Sensor { /* ... */ }
/// ```
///
/// A grain that also derives [`Interfaces`](macro@Interfaces) serves every
/// interface it lists, each request by the interface it belongs to. Every
/// interface must be declared with [`interface`](macro@interface), or implement `LocalServe` by hand. A missing handler shows as an unsatisfied
/// `LocalHandle` or `LocalQuery` bound where the grain is hosted.
///
/// The grain takes its own interface's queries as reads and the rest as
/// writes, as the interface declares them. `#[dispatch(reads)]` takes every
/// one of them as a read, through `LocalQuery`, such as a store whose
/// requests run side by side against a remote database, and
/// `#[dispatch(writes)]` every one as a write, through `LocalHandle`:
///
/// ```ignore
/// #[derive(LocalDispatch)]
/// #[dispatch(reads)]
/// pub struct RemoteStore<G> { /* ... */ }
/// ```
///
/// `#[dispatch(reads(Renew, Advertise<B>))]` takes the messages it lists as
/// reads, through `LocalQuery`, and leaves the others as the interface
/// declares them, or as writes with `#[dispatch(writes, reads(..))]`: a
/// grain whose requests run side by side but for the few that change it.
/// A write turn the interface still asks for answers them the same way.
///
/// ```ignore
/// #[derive(LocalDispatch)]
/// #[dispatch(reads(Renew, Advertise<B>))]
/// pub struct RemoteDirectory<B, P> { /* ... */ }
/// ```
///
/// Only reads are listed, as a query handler serves a write turn and not
/// the other way round:
///
/// ```compile_fail
/// #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = teatro::Anywhere)]
/// trait LampApi {
///     fn switch(on: bool);
///     #[query]
///     fn lit() -> bool;
/// }
///
/// #[derive(teatro::LocalDispatch)]
/// #[dispatch(writes(Switch))]
/// struct Lamp(bool);
///
/// impl teatro::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::NoReply;
/// }
///
/// impl<C> teatro::LocalHandle<Switch, C> for Lamp {
///     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), teatro::NoReply> {
///         self.0 = on;
///         Ok(())
///     }
/// }
///
/// impl<C> teatro::LocalQuery<Lit, C> for Lamp {
///     async fn query(&self, Lit: Lit, _: &mut C) -> Result<bool, teatro::NoReply> {
///         Ok(self.0)
///     }
/// }
/// ```
#[proc_macro_derive(LocalDispatch, attributes(dispatch))]
pub fn derive_local_dispatch(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    dispatch::derive(&input, dispatch::Flavor::Local)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `Dispatch` through the interface's `Serve`, from the grain's
/// `Handle` and `Query` implementations, like
/// [`LocalDispatch`](macro@LocalDispatch); a grain that runs on both kinds
/// of executor derives both.
#[proc_macro_derive(Dispatch, attributes(dispatch))]
pub fn derive_dispatch(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    dispatch::derive(&input, dispatch::Flavor::Shared)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
