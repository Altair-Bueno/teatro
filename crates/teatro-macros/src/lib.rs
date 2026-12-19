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
//! - [`GrainInterface`](macro@GrainInterface) and [`Mailbox`](macro@Mailbox):
//!   for interfaces whose mailbox is not a list of messages, or whose bounds
//!   belong on their impls only.
//!
//! Every macro names the teatro crate it expands to with `crate = path`,
//! `::teatro` by default, for crates that depend on `teatro-core` directly.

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
mod interface;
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
/// struct when it has type parameters. Each method becomes a message struct
/// named after it (`Attend`), with one public field per argument, `derive(..)`
/// derived, the method's return type as its reply and
/// `"<interface name>.<method>"` as its wire name; `#[message(name = "..",
/// ttl = ..)]` overrides the name or sets a time to live. `#[accepts] fn
/// heard(_: Heard);` accepts a message declared elsewhere instead. A grain
/// receives `Activated` by implementing `LifecycleApi` besides its interface,
/// with [`Interfaces`](macro@Interfaces), not through its interface.
///
/// The interface gets `GrainInterface`, a hidden mailbox (with
/// `mailbox(derive(..))` derived, such as `Clone` for timers), `Accepts` of
/// every message, `DecodeRequest`, and `LocalServe` and `Serve` for every
/// grain that handles them: `#[query]` messages as read turns, the rest as
/// write turns. `#[local]` messages are never decoded from a frame, and
/// `#[outcome(M)]` ones only as the outcome of a call with `M`. `#[outcome]`
/// and `#[callback]` messages, such as topic items, are only `Receives`:
/// the runtime delivers them, callers cannot send them:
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

/// Implements `GrainInterface`.
///
/// ```ignore
/// #[derive(GrainInterface)]
/// #[interface(
///     name = "hvac.support",
///     version = 1,
///     key = (),
///     request = SupportRequest,
///     placement = Anywhere,
/// )]
/// pub enum SupportApi {}
/// ```
///
/// Every argument but `params` is required: the name and version are what
/// the interface is known by on the wire, so they never default to the Rust
/// name. `bounds(T: Bound, ..)` adds where predicates the type itself does
/// not carry.
#[proc_macro_derive(GrainInterface, attributes(interface))]
pub fn derive_grain_interface(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    interface::derive(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements, for the request enum of an interface, `From` for each
/// variant's message, `Accepts` of every message, and `DecodeRequest` for
/// any codec that decodes them.
///
/// ```ignore
/// #[derive(Debug, Mailbox)]
/// #[mailbox(interface = InstallationApi)]
/// pub enum InstallationRequest {
///     SetDevicePower(SetDevicePower),
///     #[mailbox(outcome = GetPower)]
///     PowerReported(PowerReported),
///     #[mailbox(local)]
///     Activated(Activated),
/// }
/// ```
///
/// Every variant holds one message. A variant marked `local` is never
/// decoded from a frame; one marked `outcome = M` is decoded only as the
/// outcome of a call with message `M`, from its context and reply. When the
/// interface has generic parameters the enum lacks, `params(F: Bound)`
/// declares them. A mailbox marked `local` as a whole never crosses silos
/// and gets no `DecodeRequest`.
#[proc_macro_derive(Mailbox, attributes(mailbox))]
pub fn derive_mailbox(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    mailbox::derive(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `Interfaces`: the grain implements the interfaces listed in
/// `#[interfaces(..)]` besides its own, and its mailbox is the union of
/// theirs.
///
/// ```ignore
/// #[derive(LocalDispatch, Interfaces)]
/// #[interfaces(LifecycleApi, DeviceTimers)]
/// pub struct Device { /* ... */ }
/// ```
///
/// `Interfaces::mail::<J, _, _>(msg)` puts a message of one of them in the
/// grain's mailbox, as a timer the grain sets for itself holds it.
#[proc_macro_derive(Interfaces, attributes(interfaces))]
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
