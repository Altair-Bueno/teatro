//! The macros of teatro, which `teatro` re-exports.
//!
//! - [`interface`](macro@interface): turns a trait into a grain interface, with
//!   a message for each method.
//! - [`LocalDispatch`](macro@LocalDispatch) and [`Dispatch`](macro@Dispatch):
//!   hand a grain's requests to its handlers.
//! - [`Interfaces`](macro@Interfaces): gives a grain interfaces besides its
//!   own.
//! - [`Message`](macro@Message): a message declared outside an interface.
//! - [`silo`](macro@silo): a silo from a list of its grains, which
//!   `teatro_silo` re-exports.
//!
//! [The module `grain`](../teatro/grain/index.html) tells how they are used
//! to write a grain.
//!
//! The code a macro generates names the crate `::teatro`. A crate that depends
//! on `teatro-core` alone says `crate = ::teatro_core`: in
//! `#[interface(..)]`, in `#[message(..)]`, or for the three grain derives in
//! `#[dispatch(..)]`. What `silo!` generates names `::teatro_silo`, unless
//! `#[silo(crate = ..)]` says otherwise.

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
mod reference;
mod silo;

/// Declares a grain interface as a trait whose methods are its messages.
///
/// ```
/// use teatro::interface;
/// use teatro::placement::Anywhere;
///
/// #[interface(
///     name = "doc.lamp",
///     version = 1,
///     key = u8,
///     placement = Anywhere,
///     derive(Debug, Clone),
/// )]
/// pub trait LampApi {
///     /// Switch the lamp on or off.
///     fn switch(on: bool);
///     #[query]
///     fn lit() -> bool;
/// }
///
/// // Each method became a struct, with its arguments as fields.
/// let message = Switch { on: true };
/// assert!(message.on);
/// ```
///
/// [The module `grain`](../teatro/grain/index.html) tells how to write the
/// grain that takes these messages.
///
/// # Names you get
///
/// - `LampApi`, no longer a trait but a type that names the interface, for
///   grain ids, `Grain::Interface` and `routes!`. It is an enum without values,
///   or a struct if it takes type parameters, which may have defaults.
/// - A struct for each method not marked `#[accepts]`, in the same module:
///   `Switch` and `Lit`. You send these and write handlers for them. Its fields
///   are public, its reply is the method's return type, and its wire name is
///   `<interface name>.<method>`. Two interfaces with a method of the same name
///   need a module each.
/// - `LampRef`, a reference to a grain of the interface, which `grain` on a
///   client or a context returns: see [References](#references).
/// - `LampApiRequest`, the hidden mailbox of the interface. It is for the
///   runtime: you need not name it.
///
/// A method has no body and no `self`, and each argument is a name and a type.
/// A generated struct has no type parameters.
///
/// # Arguments
///
/// - `name = "doc.lamp"`: the stable name on the wire. When it is not a string
///   literal, each message must name itself.
/// - `version = 1`: advertised by silos during rolling deployments.
/// - `key = K`: what tells one grain of the interface from another.
/// - `placement = P`: where its grains run, such as `Anywhere` or `SiloOnly`.
/// - `params = ..`: the interfaces a generic one is generic over, so that each
///   choice has its own identity on the wire.
/// - `reference = Name`: the name of the type of its references, instead of the
///   interface's without `Api` and with `Ref`.
/// - `derive(..)`: derives on every message struct.
/// - `mailbox(derive(..))`: derives on the mailbox, such as `Clone` for
///   reminders.
/// - `private`: an interface nobody addresses, see below.
/// - `lane`: sets `GrainInterface::LANE`, for the few interfaces of the
///   runtime.
/// - `crate = path`: the teatro crate the generated code names.
///
/// # On a method
///
/// - `#[query]`: a read turn, which runs alongside other reads of the grain. A
///   method without it is a write turn, unless the grain's `#[dispatch(..)]`
///   says otherwise.
/// - `#[accepts] fn heard(_: Heard);`: takes a message declared elsewhere, such
///   as one with [`Message`](macro@Message).
/// - `#[message(name = "..", ttl = ..)]`: its wire name, and how long it stays
///   worth delivering.
/// - `#[silo_only]`: never decoded from a frame, so it reaches only grains on
///   the sender's silo. Sending it to an interface whose grains may live on
///   another silo does not compile.
/// - `#[outcome(M)]`: the outcome of a call with `M`. Only the runtime delivers
///   it.
/// - `#[outcome(M, acknowledged)]`: the outcome of a request that asked only
///   whether `M` was handled. Its reply is an `Acknowledgement`, which no codec
///   decodes.
/// - `#[callback]`: only the runtime delivers it, as a topic item.
///
/// Callers cannot send an `#[outcome]` or a `#[callback]` message:
///
/// ```compile_fail,E0277
/// use teatro::grain::{Accepts, Message};
/// use teatro::placement::Anywhere;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = Anywhere)]
/// trait LampApi {
///     fn switch(on: bool);
///     #[callback]
///     fn switched(on: bool);
/// }
///
/// fn send<I: Accepts<M>, M: Message>() {}
/// send::<LampApi, Switched>();
/// ```
///
/// # References
///
/// `LampRef<C>` calls one grain from the context `C`. It has an `async` method
/// for each message a caller may send, so not for an `#[outcome]` or a
/// `#[callback]`. Its arguments are the fields of the message, or the message
/// itself if it is an `#[accepts]` one:
///
/// ```
/// use teatro::messaging::{CallError, LocalCaller};
/// use teatro::placement::Anywhere;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = String, placement = Anywhere)]
/// trait LampApi {
///     fn dim(percent: u8) -> bool;
/// }
///
/// async fn dim_desk<C: LocalCaller<LampApi, Dim>>(cx: &mut C) -> Result<bool, CallError> {
///     cx.grain::<LampApi>("desk").dim(20).await
/// }
/// ```
///
/// A method asks of `C` what its message needs: `LocalCaller`, or
/// `LocalOnSilo` if the interface is placed `SiloOnly`. The placement's type
/// decides, so an alias of `SiloOnly` counts as `SiloOnly`. A `#[silo_only]`
/// message has its method too. On an interface whose grains may live on another
/// silo, calling it doesn't compile with the contexts of teatro-silo, as with
/// any other way to send it.
///
/// It dereferences to `Reference<LampApi, C>`, whose `request` hands a message
/// over and returns a future of the reply, and whose `post` sends one way. A
/// message named like a method of `Reference` takes its place, and
/// `Reference::request(&mut lamp, msg)` still reaches the other. In turn, a
/// message named `into` or `try_into` is hidden by the method every type has:
/// write `LampRef::into(&mut lamp)`.
///
/// # Private interfaces
///
/// `#[interface(private)]` declares an interface that is never addressed or
/// routed. A grain implements it besides its own, with
/// [`Interfaces`](macro@Interfaces), for example for the messages of its
/// reminders. It takes no `name`, `version`, `key`, `placement`, `params`,
/// `lane` or `reference`: it is named after its module and trait. No grain id
/// of it exists, nor a type for references:
///
/// ```compile_fail,E0308
/// #[teatro::interface(private)]
/// trait LampReminders {
///     fn dim();
/// }
///
/// let _ = teatro::grain::GrainId::<LampReminders>::new(());
/// ```
///
/// A message it declares is decoded from a frame only when
/// `#[message(name = "..")]` names it, as a reminder that fires on another
/// silo needs. A stored message must also keep its name when its module
/// moves. So a grain cannot set a reminder of an unnamed one:
///
/// ```compile_fail,E0277
/// use teatro::system::reminder::{LocalSetReminder, ReminderName, Schedule};
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = teatro::placement::Anywhere)]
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
/// impl teatro::grain::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::messaging::NoReply;
/// }
///
/// async fn dim_tonight<C: LocalSetReminder<Lamp>>(cx: &mut C) {
///     let tonight = Schedule::once(core::time::Duration::from_hours(8));
///     let _ = cx.remind(ReminderName::new("dim"), tonight, Dim).await;
/// }
/// ```
///
/// Named, it can be set:
///
/// ```
/// # use teatro::system::reminder::{LocalSetReminder, ReminderName, Schedule};
/// # #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = teatro::placement::Anywhere)]
/// # trait LampApi {}
/// #[teatro::interface(private)]
/// trait LampReminders {
///     #[message(name = "doc.lamp.dim")]
///     fn dim();
/// }
/// # #[derive(teatro::Interfaces)]
/// # #[interfaces(LampReminders)]
/// # struct Lamp;
/// # impl teatro::grain::Grain for Lamp {
/// #     type Interface = LampApi;
/// #     type Error = teatro::messaging::NoReply;
/// # }
/// # async fn dim_tonight<C: LocalSetReminder<Lamp>>(cx: &mut C) {
/// #     let tonight = Schedule::once(core::time::Duration::from_hours(8));
/// #     let _ = cx.remind(ReminderName::new("dim"), tonight, Dim).await;
/// # }
/// ```
#[proc_macro_attribute]
pub fn interface(attr: TokenStream, item: TokenStream) -> TokenStream {
    let item = parse_macro_input!(item as syn::ItemTrait);
    api::expand(attr, &item)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `Message` for a struct or enum declared outside an interface,
/// such as a message several interfaces accept.
///
/// ```
/// use teatro::Message;
/// use teatro::placement::Anywhere;
///
/// #[derive(Message)]
/// #[message(name = "doc.lamp.switched", reply = ())]
/// pub struct Switched {
///     pub lamp: u8,
/// }
///
/// // An interface takes it with `#[accepts]`.
/// #[teatro::interface(name = "doc.desk", version = 1, key = (), placement = Anywhere)]
/// pub trait DeskApi {
///     #[accepts]
///     fn switched(_: Switched);
/// }
/// ```
///
/// [The module `grain`](../teatro/grain/index.html) tells how a grain handles
/// it.
///
/// # Arguments of `#[message(..)]`
///
/// - `name = ".."`: required, the stable name on the wire.
/// - `reply = T`: required, what a successful turn returns to the caller.
/// - `ttl = ..`: a `Duration`, how long it stays worth delivering.
/// - `bounds(T: Bound, ..)`: where predicates the type itself does not carry.
/// - `crate = path`: the teatro crate the generated code names.
#[proc_macro_derive(Message, attributes(message))]
pub fn derive_message(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    message::derive(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Implements `Interfaces`: the grain implements the interfaces listed in
/// `#[interfaces(..)]` besides its own, and its mailbox takes the messages of
/// all of them.
///
/// Derive it together with [`LocalDispatch`](macro@LocalDispatch) or
/// [`Dispatch`](macro@Dispatch), and write a handler for each message.
///
/// ```
/// use teatro::grain::{Activated, Grain, LifecycleApi, LocalHandle};
/// use teatro::messaging::NoReply;
/// use teatro::placement::Anywhere;
/// use teatro::{Interfaces, LocalDispatch};
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
/// pub trait LampApi {}
///
/// #[derive(Default, LocalDispatch, Interfaces)]
/// #[interfaces(LifecycleApi)]
/// pub struct Lamp;
///
/// impl Grain for Lamp {
///     type Interface = LampApi;
///     type Error = NoReply;
/// }
///
/// // `LifecycleApi` brings `Activated`, the first turn of every activation.
/// impl<C> LocalHandle<Activated, C> for Lamp {
///     async fn handle(&mut self, _: Activated, _: &mut C) -> Result<(), NoReply> {
///         Ok(())
///     }
/// }
/// ```
///
/// [The module `grain`](../teatro/grain/index.html) tells how a grain is
/// written.
///
/// # Attributes
///
/// - `#[interfaces(A, B)]`: required, the interfaces besides the grain's own.
/// - `#[interfaces]`: none, but the grain gets the mailbox of this derive, so
///   that what asks for `Interfaces`, such as setting reminders, works for its
///   own messages.
/// - `#[dispatch(crate = path)]`: the teatro crate the generated code names.
///
/// A grain that derives it is routed `Api => field as Grain` in `routes!`.
///
/// `Lamp::mail(msg)`, a method of the trait `Interfaces`, returns the message
/// as a value of the grain's mailbox type, as a reminder the grain sets for
/// itself holds it. A callback cannot be put there, as only the runtime
/// delivers it:
///
/// ```compile_fail,E0277
/// use teatro::grain::Interfaces as _;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = teatro::placement::Anywhere)]
/// trait LampApi {
///     fn switch(on: bool);
///     #[callback]
///     fn switched(on: bool);
/// }
///
/// #[derive(teatro::Interfaces)]
/// #[interfaces(teatro::grain::LifecycleApi)]
/// struct Lamp;
///
/// impl teatro::grain::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::messaging::NoReply;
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

/// Implements `LocalDispatch`: each request of the grain goes to its
/// `LocalHandle` or `LocalQuery` implementation for that message.
///
/// ```
/// use teatro::LocalDispatch;
/// use teatro::grain::{Grain, LocalHandle, LocalQuery};
/// use teatro::messaging::NoReply;
/// use teatro::placement::Anywhere;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
/// pub trait LampApi {
///     fn switch(on: bool);
///     #[query]
///     fn lit() -> bool;
/// }
///
/// #[derive(Default, LocalDispatch)]
/// pub struct Lamp(bool);
///
/// impl Grain for Lamp {
///     type Interface = LampApi;
///     type Error = NoReply;
/// }
///
/// // A write turn.
/// impl<C> LocalHandle<Switch, C> for Lamp {
///     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
///         self.0 = on;
///         Ok(())
///     }
/// }
///
/// // A read turn, for a `#[query]` method.
/// impl<C> LocalQuery<Lit, C> for Lamp {
///     async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
///         Ok(self.0)
///     }
/// }
/// ```
///
/// [The module `grain`](../teatro/grain/index.html) tells how a grain is
/// written. This derive gives you no name to use. A missing handler shows as
/// an unsatisfied `LocalHandle` or `LocalQuery` bound where the grain is
/// hosted.
///
/// A grain that also derives [`Interfaces`](macro@Interfaces) serves every
/// interface it lists. Each must be declared with
/// [`interface`](macro@interface), or implement `LocalServe` by hand.
///
/// # Attributes
///
/// `reads` and `writes` change the turns of the grain's own interface alone,
/// not of those listed in `#[interfaces(..)]`. Without them, `#[query]`
/// messages are reads and the rest are writes.
///
/// - `#[dispatch(reads)]`: every message is a read, through `LocalQuery`, such
///   as a store whose requests run side by side against a remote database.
/// - `#[dispatch(writes)]`: every message is a write, through `LocalHandle`.
/// - `#[dispatch(reads(Renew, Advertise<B>))]`: these are reads, through
///   `LocalQuery`, and the rest stay as they are. A write turn the interface
///   still asks for runs the same query handler.
/// - `#[dispatch(writes, reads(..))]`: the listed ones are reads, all others
///   writes.
/// - `#[dispatch(crate = path)]`: the teatro crate the generated code names.
///
/// Only reads are listed, as a query handler serves a write turn and not the
/// other way round. `reads` with a list besides is refused too, as it takes
/// every message as a read already.
///
/// ```compile_fail
/// #[teatro::interface(name = "doc.lamp", version = 1, key = (), placement = teatro::placement::Anywhere)]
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
/// impl teatro::grain::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::messaging::NoReply;
/// }
///
/// impl<C> teatro::grain::LocalHandle<Switch, C> for Lamp {
///     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), teatro::messaging::NoReply> {
///         self.0 = on;
///         Ok(())
///     }
/// }
///
/// impl<C> teatro::grain::LocalQuery<Lit, C> for Lamp {
///     async fn query(&self, Lit: Lit, _: &mut C) -> Result<bool, teatro::messaging::NoReply> {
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

/// Implements `Dispatch`: [`LocalDispatch`](macro@LocalDispatch) for handlers
/// whose futures are `Send`, `Handle` and `Query`.
///
/// Take it for an executor of several threads. A grain that runs on both kinds
/// of executor derives both, and has both kinds of handler.
///
/// ```
/// use teatro::Dispatch;
/// use teatro::grain::{Grain, Handle};
/// use teatro::messaging::NoReply;
/// use teatro::placement::Anywhere;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
/// pub trait LampApi {
///     fn switch(on: bool);
/// }
///
/// #[derive(Default, Dispatch)]
/// pub struct Lamp(bool);
///
/// impl Grain for Lamp {
///     type Interface = LampApi;
///     type Error = NoReply;
/// }
///
/// impl<C: Send> Handle<Switch, C> for Lamp {
///     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
///         self.0 = on;
///         Ok(())
///     }
/// }
/// ```
///
/// [The module `grain`](../teatro/grain/index.html) tells how a grain is
/// written. The attributes `#[dispatch(..)]` are those of
/// [`LocalDispatch`](macro@LocalDispatch), with `Query` and `Handle` for the
/// local traits.
#[proc_macro_derive(Dispatch, attributes(dispatch))]
pub fn derive_dispatch(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    dispatch::derive(&input, dispatch::Flavor::Shared)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Writes a silo from a list of the grains it hosts.
///
/// Take it from `teatro_silo`, whose documentation says how it is used.
#[proc_macro]
pub fn silo(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as silo::Description);
    input
        .expand()
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
