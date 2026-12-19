//! Derives for the boilerplate of teatro grains, re-exported by `teatro`
//! under its `macros` feature.
//!
//! Every derive names the teatro crate it expands to with `crate = path`,
//! `::teatro` by default, for crates that depend on `teatro-core` directly.
//!
//! - [`Message`](macro@Message): `#[message(name = "...", reply = T, ttl =
//!   expr)]` implements `Message`.
//! - [`GrainInterface`](macro@GrainInterface): `#[interface(name = "...",
//!   version = 1, key = K, request = R, placement = P, params = expr)]`
//!   implements `GrainInterface`.
//! - [`Mailbox`](macro@Mailbox): on the request enum of an interface,
//!   `#[mailbox(interface = I)]` implements `From` for every variant, `Accepts`
//!   and `DecodeRequest`.
//! - [`LocalDispatch`](macro@LocalDispatch) and [`Dispatch`](macro@Dispatch):
//!   on a grain, `#[dispatch(request = R, handle(..), query(..))]` routes its
//!   mailbox to its handlers.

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
/// activated(_: Activated);` accepts a message declared elsewhere instead.
///
/// The interface gets `GrainInterface`, a hidden mailbox (with
/// `mailbox(derive(..))` derived, such as `Clone` for timers), `Accepts` of
/// every message, `DecodeRequest`, and `LocalServe` and `Serve` for every
/// grain that handles them: `#[query]` messages as read turns, the rest as
/// write turns. `#[local]` messages are never decoded from a frame, and
/// `#[outcome(M)]` ones only as the outcome of a call with `M`.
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

/// Implements `LocalDispatch` from the grain's `LocalHandle` and
/// `LocalQuery` implementations.
///
/// ```ignore
/// #[derive(LocalDispatch)]
/// #[dispatch(request = SensorRequest, handle(Sample, Activated), query(GetTemperature))]
/// pub struct Sensor { /* ... */ }
/// ```
///
/// Every variant of `request` is named after its message type, as
/// [`Mailbox`](macro@Mailbox) builds them, and is listed exactly once:
/// `handle` messages run as write turns, `query` messages as read turns.
/// Listing `Activated` makes it the first turn of every activation.
#[proc_macro_derive(LocalDispatch, attributes(dispatch))]
pub fn derive_local_dispatch(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    dispatch::derive(&input, dispatch::Flavor::Local)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `Dispatch` from the grain's `Handle` and `Query`
/// implementations. Takes the same arguments as
/// [`LocalDispatch`](macro@LocalDispatch); a grain that runs on both kinds
/// of executor derives both.
#[proc_macro_derive(Dispatch, attributes(dispatch))]
pub fn derive_dispatch(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    dispatch::derive(&input, dispatch::Flavor::Shared)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
