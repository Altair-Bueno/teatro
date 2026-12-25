use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;
use syn::Attribute;
use syn::Expr;
use syn::ExprLit;
use syn::FnArg;
use syn::Generics;
use syn::Ident;
use syn::ItemTrait;
use syn::Lit;
use syn::Pat;
use syn::PatIdent;
use syn::PatType;
use syn::Path;
use syn::ReturnType;
use syn::Token;
use syn::TraitItem;
use syn::TraitItemFn;
use syn::Type;
use syn::Visibility;
use syn::meta::ParseNestedMeta;
use syn::parse::Parser as _;
use syn::parse_quote;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned as _;

use crate::args;
use crate::args::Krate;
use crate::mailbox;
use crate::mailbox::Variant;
use crate::mailbox::Wire;
use crate::reference;
use crate::reference::Call;

/// The arguments of `#[interface(..)]`.
#[derive(Default)]
struct Args {
    krate: Krate,
    name: Option<Expr>,
    version: Option<Expr>,
    key: Option<Type>,
    placement: Option<Type>,
    params: Option<Expr>,
    derives: Vec<Path>,
    mailbox: Vec<Path>,
    private: bool,
    lane: bool,
    reference: Option<Ident>,
}

fn paths(meta: &ParseNestedMeta<'_>) -> syn::Result<Punctuated<Path, Token![,]>> {
    let content;
    syn::parenthesized!(content in meta.input);
    Punctuated::parse_terminated(&content)
}

impl Args {
    fn parse(&mut self, meta: &ParseNestedMeta<'_>) -> syn::Result<()> {
        if self.krate.parse(meta)? {
        } else if meta.path.is_ident("private") {
            self.private = true;
        } else if meta.path.is_ident("lane") {
            self.lane = true;
        } else if meta.path.is_ident("name") {
            self.name = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("version") {
            self.version = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("key") {
            self.key = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("placement") {
            self.placement = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("params") {
            self.params = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("reference") {
            self.reference = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("derive") {
            self.derives.extend(paths(meta)?);
        } else if meta.path.is_ident("mailbox") {
            meta.parse_nested_meta(|inner| {
                if inner.path.is_ident("derive") {
                    self.mailbox.extend(paths(&inner)?);
                    Ok(())
                } else {
                    Err(inner.error("expected `derive(..)`"))
                }
            })?;
        } else {
            return Err(meta.error(
                "expected `private`, `name`, `version`, `key`, `placement`, `params`, `lane`, `reference`, `derive`, `mailbox` or `crate`",
            ));
        }
        Ok(())
    }
}

/// One message the interface accepts, and how its grains take it.
#[derive(Clone)]
struct Entry {
    variant: Variant,
    read: bool,
    callback: bool,
    call: Call,
}

/// How a method of the interface declares its message.
#[derive(Default)]
struct Markers {
    wire: Option<Wire>,
    read: bool,
    accepts: bool,
    callback: bool,
    name: Option<Expr>,
    ttl: Option<Expr>,
}

/// Take the markers among `attrs`, leaving its docs.
fn markers(attrs: &[Attribute]) -> syn::Result<(Markers, Vec<&Attribute>)> {
    let mut markers = Markers::default();
    let mut docs = Vec::new();
    for attr in attrs {
        let path = attr.path();
        if path.is_ident("doc") {
            docs.push(attr);
        } else if path.is_ident("query") {
            attr.meta.require_path_only()?;
            markers.read = true;
        } else if path.is_ident("accepts") {
            attr.meta.require_path_only()?;
            markers.accepts = true;
        } else if path.is_ident("callback") {
            attr.meta.require_path_only()?;
            markers.callback = true;
        } else if path.is_ident("silo_only") {
            attr.meta.require_path_only()?;
            markers.wire = Some(Wire::SiloOnly);
        } else if path.is_ident("outcome") {
            markers.wire = Some(Wire::Outcome(Box::new(attr.parse_args()?)));
        } else if path.is_ident("message") {
            attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("name") {
                    markers.name = Some(meta.value()?.parse()?);
                } else if meta.path.is_ident("ttl") {
                    markers.ttl = Some(meta.value()?.parse()?);
                } else {
                    return Err(meta.error("expected `name` or `ttl`"));
                }
                Ok(())
            })?;
        } else {
            return Err(syn::Error::new(
                attr.span(),
                "expected `#[query]`, `#[accepts]`, `#[callback]`, `#[silo_only]`, `#[outcome(M)]` or `#[message(..)]`",
            ));
        }
    }
    Ok((markers, docs))
}

/// `snake_case` to `PascalCase`.
fn pascal(ident: &Ident) -> Ident {
    let name: String = ident
        .to_string()
        .split('_')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let mut chars = part.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_uppercase().chain(chars).collect()
            })
        })
        .collect();
    Ident::new(&name, ident.span())
}

/// The arguments of `method`, each a field name and its type.
fn fields(method: &TraitItemFn) -> syn::Result<Vec<(&Ident, &Type)>> {
    method
        .sig
        .inputs
        .iter()
        .map(|input| match input {
            FnArg::Typed(PatType { pat, ty, .. }) => {
                if let Pat::Ident(PatIdent { ident, .. }) = &**pat {
                    Ok((ident, &**ty))
                } else {
                    Err(syn::Error::new(
                        pat.span(),
                        "name each argument: `device: DeviceId`",
                    ))
                }
            }
            FnArg::Receiver(receiver) => Err(syn::Error::new(
                receiver.span(),
                "a message has no receiver: list its fields as arguments",
            )),
        })
        .collect()
}

/// How the messages of an interface are named on the wire by default.
enum Naming {
    /// After the interface's literal name: `"<interface>.<method>"`.
    Literal(String),
    /// After the module and the trait of a private interface.
    Private(String),
    /// Each message names itself.
    Explicit,
}

/// What generating a message needs from the interface.
struct Context<'a> {
    krate: &'a Path,
    vis: &'a Visibility,
    naming: Naming,
    derives: &'a [Path],
}

/// The message struct of `method` and its `Message` impl.
fn message(
    cx: &Context<'_>,
    method: &TraitItemFn,
    markers: &Markers,
    docs: &[&Attribute],
) -> syn::Result<(Ident, TokenStream)> {
    let Context {
        krate,
        vis,
        naming,
        derives,
    } = cx;
    let ident = pascal(&method.sig.ident);
    let wire_name = match (&markers.name, naming) {
        (Some(name), _) => quote!(#name),
        (None, Naming::Literal(interface)) => {
            let name = format!("{interface}.{}", method.sig.ident);
            quote!(#name)
        }
        (None, Naming::Private(interface)) => {
            let name = format!("::{interface}.{}", method.sig.ident);
            quote!(::core::concat!(::core::module_path!(), #name))
        }
        (None, Naming::Explicit) => {
            return Err(syn::Error::new(
                method.sig.ident.span(),
                "name the message, `#[message(name = \"...\")]`, when the interface's name is not a literal",
            ));
        }
    };
    let reply = match &method.sig.output {
        ReturnType::Default => quote!(()),
        ReturnType::Type(_, ty) => quote!(#ty),
    };
    let ttl = markers.ttl.as_ref().map(|ttl| {
        quote! { const TTL: ::core::option::Option<::core::time::Duration> = ::core::option::Option::Some(#ttl); }
    });
    let fields = fields(method)?;
    let body = if fields.is_empty() {
        quote!(;)
    } else {
        let each = fields.iter().map(|(name, ty)| {
            let doc = format!("`{name}` of [`{ident}`].");
            quote! {
                #[doc = #doc]
                pub #name: #ty
            }
        });
        quote!({ #(#each,)* })
    };
    let derive = (!derives.is_empty()).then(|| quote!(#[derive(#(#derives),*)]));
    Ok((
        ident.clone(),
        quote! {
            #(#docs)*
            #derive
            #vis struct #ident #body

            impl #krate::grain::Message for #ident {
                const NAME: &'static str = #wire_name;
                #ttl
                type Reply = #reply;
            }
        },
    ))
}

/// The messages of `item`, generating those it declares.
fn entries(cx: &Context<'_>, item: &ItemTrait) -> syn::Result<(Vec<Entry>, TokenStream)> {
    let mut entries = Vec::new();
    let mut generated = TokenStream::new();
    for trait_item in &item.items {
        let TraitItem::Fn(method) = trait_item else {
            return Err(syn::Error::new(
                trait_item.span(),
                "an interface lists its messages as `fn name(field: Type) -> Reply;`",
            ));
        };
        if method.default.is_some() {
            return Err(syn::Error::new(method.span(), "a message has no body"));
        }
        let (markers, docs) = markers(&method.attrs)?;
        let mut declared = None;
        let (ident, message): (Ident, Type) = if markers.accepts {
            let types: Vec<&Type> = method
                .sig
                .inputs
                .iter()
                .filter_map(|input| {
                    if let FnArg::Typed(PatType { ty, .. }) = input {
                        Some(&**ty)
                    } else {
                        None
                    }
                })
                .collect();
            if let ([ty], 1) = (types.as_slice(), method.sig.inputs.len()) {
                let ident = if let Type::Path(path) = ty {
                    path.path.segments.last().map(|s| s.ident.clone())
                } else {
                    None
                }
                .ok_or_else(|| syn::Error::new(ty.span(), "expected a message type"))?;
                (ident, (*ty).clone())
            } else {
                return Err(syn::Error::new(
                    method.sig.span(),
                    "`#[accepts]` takes the message as the only argument: `fn heard(_: Heard);`",
                ));
            }
        } else {
            let (ident, tokens) = message(cx, method, &markers, &docs)?;
            generated.extend(tokens);
            declared = Some(
                fields(method)?
                    .into_iter()
                    .map(|(name, ty)| (name.clone(), ty.clone()))
                    .collect(),
            );
            (ident.clone(), parse_quote!(#ident))
        };
        let named = markers.accepts || markers.name.is_some();
        let wire = markers.wire.unwrap_or(match cx.naming {
            Naming::Private(_) if !named => Wire::SiloOnly,
            Naming::Literal(_) | Naming::Private(_) | Naming::Explicit => Wire::Request,
        });
        let callback = markers.callback || matches!(wire, Wire::Outcome(_));
        let call = Call {
            docs: docs.into_iter().cloned().collect(),
            name: method.sig.ident.clone(),
            fields: declared,
        };
        entries.push(Entry {
            variant: Variant {
                ident,
                message,
                wire,
            },
            read: markers.read,
            callback,
            call,
        });
    }
    Ok((entries, generated))
}

/// The `GrainInterface` items an interface is known by, and how its
/// messages are named.
fn identity(args: &mut Args, span: Span) -> syn::Result<(TokenStream, Naming)> {
    let name = args::required(args.name.take(), span, r#"#[interface(name = "...")]"#)?;
    let version = args::required(args.version.take(), span, "#[interface(version = N)]")?;
    let key = args::required(args.key.take(), span, "#[interface(key = K)]")?;
    let placement = args::required(args.placement.take(), span, "#[interface(placement = P)]")?;
    let krate = args.krate.path();
    let params = args.params.as_ref().map(|params| {
        quote! { const PARAMS: &'static [#krate::wire::InterfaceId] = #params; }
    });
    let lane = args.lane.then(|| quote! { const LANE: bool = true; });
    let naming = if let Expr::Lit(ExprLit {
        lit: Lit::Str(name),
        ..
    }) = &name
    {
        Naming::Literal(name.value())
    } else {
        Naming::Explicit
    };
    Ok((
        quote! {
            const NAME: &'static str = #name;
            const VERSION: u16 = #version;
            #params
            #lane
            type Key = #key;
            type Placement = #placement;
        },
        naming,
    ))
}

/// The `GrainInterface` items of a private interface: named after its
/// module and trait, and keyed by nothing, so that no grain id of it
/// exists and nobody addresses it.
fn identity_private(args: &Args, item: &ItemTrait) -> syn::Result<(TokenStream, Naming)> {
    let given = [
        (args.name.is_some(), "name"),
        (args.version.is_some(), "version"),
        (args.key.is_some(), "key"),
        (args.placement.is_some(), "placement"),
        (args.params.is_some(), "params"),
        (args.lane, "lane"),
        (args.reference.is_some(), "reference"),
    ];
    if let Some((_, arg)) = given.iter().find(|(given, _)| *given) {
        return Err(syn::Error::new(
            item.ident.span(),
            format!("a private interface is never addressed: remove `{arg}`"),
        ));
    }
    let krate = args.krate.path();
    let name = format!("::{}", item.ident);
    Ok((
        quote! {
            const NAME: &'static str = ::core::concat!(::core::module_path!(), #name);
            const VERSION: u16 = 1;
            type Key = ::core::convert::Infallible;
            type Placement = #krate::placement::SiloOnly;
        },
        Naming::Private(item.ident.to_string()),
    ))
}

/// What the expansion names, gathered once.
pub(crate) struct Names<'a> {
    pub(crate) krate: &'a Path,
    pub(crate) interface: Type,
    request: Ident,
    pub(crate) generics: &'a Generics,
    phantom: Option<TokenStream>,
}

pub(crate) fn expand(attr: proc_macro::TokenStream, item: &ItemTrait) -> syn::Result<TokenStream> {
    let mut args = Args::default();
    syn::meta::parser(|meta| args.parse(&meta)).parse(attr)?;
    let span = item.ident.span();
    let (identity, naming) = if args.private {
        identity_private(&args, item)?
    } else {
        identity(&mut args, span)?
    };
    let krate = args.krate.path();
    let (entries, messages) = entries(
        &Context {
            krate,
            vis: &item.vis,
            naming,
            derives: &args.derives,
        },
        item,
    )?;

    let ItemTrait {
        attrs,
        vis,
        ident,
        generics,
        ..
    } = item;
    let types: Vec<&Ident> = generics.type_params().map(|param| &param.ident).collect();
    let phantom =
        (!types.is_empty()).then(|| quote!(::core::marker::PhantomData<fn() -> (#(#types,)*)>));
    let request = format_ident!("{ident}Request", span = Span::call_site());
    let (impl_generics, params, bounds) = generics.split_for_impl();
    let names = Names {
        krate,
        interface: parse_quote!(#ident #params),
        request: request.clone(),
        generics,
        phantom: phantom.clone(),
    };

    let marker = phantom.as_ref().map_or_else(
        || quote!(#(#attrs)* #vis enum #ident {}),
        |phantom| quote!(#(#attrs)* #vis struct #ident #generics (#phantom) #bounds;),
    );
    let marker_name = ident.to_string();
    let variants = entries.iter().map(|Entry { variant, .. }| {
        let (ident, message) = (&variant.ident, &variant.message);
        quote!(#ident(#message))
    });
    let never = phantom
        .as_ref()
        .map(|phantom| quote!(__Phantom(#phantom, ::core::convert::Infallible),));
    let derives = &args.mailbox;
    let derive = (!derives.is_empty()).then(|| quote!(#[derive(#(#derives),*)]));
    let mailbox_doc = format!("Mailbox of [`{ident}`].");
    let interface = &names.interface;
    let accepts = accepts(&names, &entries);
    let holds = holds(&names, &entries);
    let wire = wire(&names, &entries);
    let catalog = catalog(&names, &entries);
    let reference = (!args.private)
        .then(|| reference::expand(&names, item, args.reference.as_ref(), calls(&entries)));
    let serves: TokenStream = [Turns::Declared, Turns::Reads, Turns::Writes]
        .into_iter()
        .flat_map(|turns| {
            let entries: Vec<Entry> = entries
                .iter()
                .cloned()
                .map(|entry| Entry {
                    read: turns.read(entry.read),
                    ..entry
                })
                .collect();
            [Flavor::Local, Flavor::Shared].map(|flavor| serve(&names, &entries, flavor, turns))
        })
        .collect();

    Ok(quote! {
        #marker

        #[doc(hidden)]
        impl #impl_generics ::core::fmt::Debug for #interface #bounds {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                f.write_str(#marker_name)
            }
        }

        #messages

        #[doc = #mailbox_doc]
        #[doc(hidden)]
        #derive
        #vis enum #request #generics #bounds {
            #(#variants,)*
            #never
        }

        impl #impl_generics #krate::grain::GrainInterface for #interface #bounds {
            #identity
            type Request = #request #params;
        }

        #accepts

        #holds

        #wire

        #catalog

        #reference

        #serves
    })
}

/// The messages a caller may send, and how the methods of a reference look.
fn calls(entries: &[Entry]) -> impl Iterator<Item = (&Call, &Type)> {
    entries
        .iter()
        .filter(|entry| !entry.callback)
        .map(|entry| (&entry.call, &entry.variant.message))
}

/// `Catalog` of the interface, listing every message.
fn catalog(names: &Names<'_>, entries: &[Entry]) -> TokenStream {
    let Names {
        krate,
        interface,
        generics,
        ..
    } = names;
    let formats = quote!(#krate::wire);
    let (impl_generics, _, bounds) = generics.split_for_impl();
    let each = entries.iter().map(|Entry { variant, read, .. }| {
        let message = &variant.message;
        let reach = match variant.wire {
            Wire::Request => quote!(Request),
            Wire::Outcome(_) => quote!(Outcome),
            Wire::SiloOnly => quote!(SiloOnly),
        };
        quote! {
            #formats::MessageInfo::of::<#message>(#formats::Reach::#reach, #read)
        }
    });
    quote! {
        #[doc(hidden)]
        impl #impl_generics #formats::Catalog for #interface #bounds {
            const MESSAGES: &'static [#formats::MessageInfo] = &[#(#each),*];
        }
    }
}

/// `From` and `Accepts` of every message.
fn accepts(names: &Names<'_>, entries: &[Entry]) -> TokenStream {
    let Names {
        krate,
        interface,
        request,
        generics,
        ..
    } = names;
    let (impl_generics, params, bounds) = generics.split_for_impl();
    let each = entries.iter().map(
        |Entry {
             variant, callback, ..
         }| {
            let (ident, message) = (&variant.ident, &variant.message);
            let takes = if *callback {
                quote!(#krate::grain::Receives)
            } else {
                quote!(#krate::grain::Accepts)
            };
            quote! {
                #[doc(hidden)]
                impl #impl_generics ::core::convert::From<#message> for #request #params #bounds {
                    fn from(msg: #message) -> Self {
                        Self::#ident(msg)
                    }
                }

                impl #impl_generics #takes<#message> for #interface #bounds {}
            }
        },
    );
    quote! {
        #(#each)*
    }
}

/// `Holds` of every message, by the mailbox.
fn holds(names: &Names<'_>, entries: &[Entry]) -> TokenStream {
    let Names {
        krate,
        request,
        generics,
        phantom,
        ..
    } = names;
    let runtime = quote!(#krate::runtime);
    let (impl_generics, params, bounds) = generics.split_for_impl();
    let alone = entries.len() == 1 && phantom.is_none();
    let each = entries.iter().map(|Entry { variant, .. }| {
        let (ident, message) = (&variant.ident, &variant.message);
        let (holds, other) = if alone {
            (quote!(true), None)
        } else {
            (
                quote!(::core::matches!(self, Self::#ident(_))),
                Some(quote!(other => ::core::result::Result::Err(other),)),
            )
        };
        quote! {
            #[doc(hidden)]
            impl #impl_generics #runtime::Holds<#message> for #request #params #bounds {
                fn holds(&self) -> bool {
                    #holds
                }

                fn take(self) -> ::core::result::Result<#message, Self> {
                    match self {
                        Self::#ident(msg) => ::core::result::Result::Ok(msg),
                        #other
                    }
                }
            }
        }
    });
    quote! {
        #(#each)*
    }
}

/// The encoding and decoding of the mailbox.
fn wire(names: &Names<'_>, entries: &[Entry]) -> TokenStream {
    let Names {
        krate,
        interface,
        request,
        generics,
        ..
    } = names;
    let wire: Vec<Variant> = entries.iter().map(|entry| entry.variant.clone()).collect();
    let decode = mailbox::decode_request(request, generics, krate, interface, &wire);
    let never = never(names, true);
    let encode =
        mailbox::encode_request(request, generics, krate, interface, &wire, never.as_ref());
    quote! {
        #decode

        #encode
    }
}

#[derive(Clone, Copy)]
enum Flavor {
    Local,
    Shared,
}

/// Which turns a grain takes the interface's messages in, the marker type
/// its `Serve` impl is keyed by.
#[derive(Clone, Copy)]
pub(crate) enum Turns {
    /// Queries as reads, the rest as writes.
    Declared,
    /// Every message as a read.
    Reads,
    /// Every message as a write.
    Writes,
}

impl Turns {
    const fn read(self, declared: bool) -> bool {
        match self {
            Self::Declared => declared,
            Self::Reads => true,
            Self::Writes => false,
        }
    }

    pub(crate) fn marker(self, krate: &Path) -> TokenStream {
        match self {
            Self::Declared => quote!(#krate::runtime::Declared),
            Self::Reads => quote!(#krate::runtime::Reads),
            Self::Writes => quote!(#krate::runtime::Writes),
        }
    }
}

/// The traits of one flavor and the generics of its `Serve` impl: the
/// interface's, with a grain `grain`, context `cx` and responder
/// `responder` bound to what every message needs.
struct Serving {
    serve: TokenStream,
    handle: TokenStream,
    query: TokenStream,
    send: Option<TokenStream>,
    generics: Generics,
    grain: Ident,
    cx: Ident,
    responder: Ident,
}

impl Serving {
    fn new(names: &Names<'_>, entries: &[Entry], flavor: Flavor) -> Self {
        let Names {
            krate,
            request,
            generics,
            phantom,
            ..
        } = names;
        let runtime = quote!(#krate::runtime);
        let (serve, handle, query, send) = match flavor {
            Flavor::Local => (
                quote!(#runtime::LocalServe),
                quote!(#krate::grain::LocalHandle),
                quote!(#krate::grain::LocalQuery),
                None,
            ),
            Flavor::Shared => (
                quote!(#runtime::Serve),
                quote!(#krate::grain::Handle),
                quote!(#krate::grain::Query),
                Some(quote!(+ ::core::marker::Send)),
            ),
        };
        let mut serving = (*generics).clone();
        let grain = args::fresh("G", &serving);
        serving.params.push(parse_quote!(#grain));
        let cx = args::fresh("C", &serving);
        serving.params.push(parse_quote!(#cx));
        let responder = args::fresh("R", &serving);
        serving.params.push(parse_quote!(#responder));
        let predicates = &mut serving.make_where_clause().predicates;
        predicates.push(parse_quote!(#grain: #krate::grain::Grain));
        for Entry { variant, read, .. } in entries {
            let message = &variant.message;
            let handler = if *read { &query } else { &handle };
            predicates.push(parse_quote!(#grain: #handler<#message, #cx>));
            predicates.push(parse_quote!(#responder: #runtime::Respond<#message>));
        }
        if let Flavor::Shared = flavor {
            predicates.push(parse_quote!(#grain: ::core::marker::Send + ::core::marker::Sync));
            predicates.push(parse_quote!(#cx: ::core::marker::Send));
            predicates.push(parse_quote!(#responder: ::core::marker::Send));
            predicates
                .push(parse_quote!(<#grain as #krate::grain::Grain>::Error: ::core::marker::Send));
            if phantom.is_some() {
                let (_, params, _) = generics.split_for_impl();
                predicates.push(parse_quote!(#request #params: ::core::marker::Send));
            } else {
                predicates.push(parse_quote!(for<'mail> #request: ::core::marker::Send));
            }
        }
        Self {
            serve,
            handle,
            query,
            send,
            generics: serving,
            grain,
            cx,
            responder,
        }
    }
}

/// The arm of the uninhabited variant of a generic mailbox, matched by
/// value or, with `deref`, by reference.
fn never(names: &Names<'_>, deref: bool) -> Option<TokenStream> {
    let request = &names.request;
    let star = deref.then(|| quote!(*));
    names
        .phantom
        .as_ref()
        .map(|_| quote!(#request::__Phantom(_, never) => match #star never {},))
}

/// `LocalServe` or `Serve` of the interface, for every grain whose handlers
/// take each of its messages.
fn serve(names: &Names<'_>, entries: &[Entry], flavor: Flavor, turns: Turns) -> TokenStream {
    let Names {
        krate,
        interface,
        request,
        ..
    } = names;
    let runtime = quote!(#krate::runtime);
    let mode = turns.marker(krate);
    let serving = Serving::new(names, entries, flavor);
    let Serving {
        serve,
        handle,
        query,
        grain,
        cx,
        responder,
        ..
    } = &serving;
    let (impl_generics, _, bounds) = serving.generics.split_for_impl();
    let pattern = |entry: &Entry| {
        let ident = &entry.variant.ident;
        quote!(#request::#ident(_))
    };
    let reads: Vec<TokenStream> = entries.iter().filter(|e| e.read).map(pattern).collect();
    let writes: Vec<TokenStream> = entries.iter().filter(|e| !e.read).map(pattern).collect();
    let (never, never_ref) = (never(names, false), never(names, true));
    let access_reads = (!reads.is_empty()).then(|| quote!(#(#reads)|* => #runtime::Access::Read,));
    let access_writes =
        (!writes.is_empty()).then(|| quote!(#(#writes)|* => #runtime::Access::Write,));
    let turns = entries.iter().map(|Entry { variant, read, .. }| {
        let (ident, message) = (&variant.ident, &variant.message);
        let call = if *read {
            quote!(#query::<#message, #cx>::query(&*grain, msg, cx))
        } else {
            quote!(#handle::<#message, #cx>::handle(grain, msg, cx))
        };
        quote! {
            #request::#ident(msg) => {
                let reply = #call.await?;
                #runtime::Respond::<#message>::respond(responder, reply);
            }
        }
    });
    let error = quote!(<#grain as #krate::grain::Grain>::Error);
    let query_turn = read_turn(names, entries, &serving, &writes);
    let empty = entries.is_empty() && names.phantom.is_none();
    let scrutinee = if empty {
        quote!(*request)
    } else {
        quote!(request)
    };
    let dispatch_body = if entries.is_empty() {
        quote!(match request { #never })
    } else {
        quote! {
            match request {
                #(#turns)*
                #never
            }
            ::core::result::Result::Ok(())
        }
    };

    quote! {
        #[doc(hidden)]
        impl #impl_generics #serve<#grain, #cx, #responder, #mode> for #interface #bounds {
            fn access(request: &Self::Request) -> #runtime::Access {
                match #scrutinee {
                    #access_reads
                    #access_writes
                    #never_ref
                }
            }

            async fn dispatch(
                grain: &mut #grain,
                request: Self::Request,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> ::core::result::Result<(), #error> {
                #dispatch_body
            }

            #query_turn
        }
    }
}

/// The `query` method: the read turns, handing writes back, or, with no
/// reads, a ready future that hands every request back.
fn read_turn(
    names: &Names<'_>,
    entries: &[Entry],
    serving: &Serving,
    writes: &[TokenStream],
) -> TokenStream {
    let Names { krate, request, .. } = names;
    let runtime = quote!(#krate::runtime);
    let Serving {
        query,
        send,
        grain,
        cx,
        responder,
        ..
    } = serving;
    let error = quote!(<#grain as #krate::grain::Grain>::Error);
    let read_turns: Vec<TokenStream> = entries
        .iter()
        .filter(|e| e.read)
        .map(|Entry { variant, .. }| {
            let (ident, message) = (&variant.ident, &variant.message);
            quote! {
                #request::#ident(msg) => ::core::result::Result::Ok(
                    #query::<#message, #cx>::query(grain, msg, cx)
                        .await
                        .map(|reply| #runtime::Respond::<#message>::respond(responder, reply)),
                ),
            }
        })
        .collect();
    if read_turns.is_empty() {
        return quote! {
            fn query(
                _: &#grain,
                request: Self::Request,
                _: &mut #cx,
                _: &mut #responder,
            ) -> impl ::core::future::Future<
                Output = ::core::result::Result<::core::result::Result<(), #error>, Self::Request>,
            > #send {
                ::core::future::ready(::core::result::Result::Err(request))
            }
        };
    }
    let write_back = (!writes.is_empty())
        .then(|| quote!(write @ (#(#writes)|*) => ::core::result::Result::Err(write),));
    let never = never(names, false);
    quote! {
        async fn query(
            grain: &#grain,
            request: Self::Request,
            cx: &mut #cx,
            responder: &mut #responder,
        ) -> ::core::result::Result<::core::result::Result<(), #error>, Self::Request> {
            match request {
                #(#read_turns)*
                #write_back
                #never
            }
        }
    }
}
