use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;
use syn::Attribute;
use syn::Expr;
use syn::Fields;
use syn::Generics;
use syn::Ident;
use syn::ItemEnum;
use syn::Path;
use syn::Token;
use syn::Type;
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
}

impl Args {
    fn parse(&mut self, meta: &ParseNestedMeta<'_>) -> syn::Result<()> {
        if self.krate.parse(meta)? {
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
        } else if meta.path.is_ident("derive") {
            let content;
            syn::parenthesized!(content in meta.input);
            self.derives
                .extend(Punctuated::<Path, Token![,]>::parse_terminated(&content)?);
        } else {
            return Err(meta.error(
                "expected `name`, `version`, `key`, `placement`, `params`, `derive` or `crate`",
            ));
        }
        Ok(())
    }
}

/// One message the interface accepts, and how its grains take it.
struct Entry {
    variant: Variant,
    read: bool,
}

/// Take the markers of `attrs` that say how the message is handled.
fn markers(attrs: &[Attribute]) -> syn::Result<(Wire, bool)> {
    let mut wire = Wire::Request;
    let mut read = false;
    for attr in attrs {
        if attr.path().is_ident("query") {
            attr.meta.require_path_only()?;
            read = true;
        } else if attr.path().is_ident("local") {
            attr.meta.require_path_only()?;
            wire = Wire::Local;
        } else if attr.path().is_ident("outcome") {
            wire = Wire::Outcome(Box::new(attr.parse_args()?));
        } else if !attr.path().is_ident("doc") {
            return Err(syn::Error::new(
                attr.span(),
                "expected `#[query]`, `#[local]` or `#[outcome(M)]`",
            ));
        }
    }
    Ok((wire, read))
}

fn entries(item: &ItemEnum) -> syn::Result<Vec<Entry>> {
    item.variants
        .iter()
        .map(|variant| {
            let message: Type = match &variant.fields {
                Fields::Unit => {
                    let ident = &variant.ident;
                    parse_quote!(#ident)
                }
                Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                    fields.unnamed[0].ty.clone()
                }
                Fields::Named(_) | Fields::Unnamed(_) => {
                    return Err(syn::Error::new(
                        variant.span(),
                        "name a message type, `Message`, or hold one, `Name(Message<T>)`",
                    ));
                }
            };
            let (mut wire, read) = markers(&variant.attrs)?;
            if variant.ident == "Activated" {
                wire = Wire::Local;
            }
            Ok(Entry {
                variant: Variant {
                    ident: variant.ident.clone(),
                    message,
                    wire,
                },
                read,
            })
        })
        .collect()
}

/// What the expansion names, gathered once.
struct Names<'a> {
    krate: &'a Path,
    interface: Type,
    request: Ident,
    generics: &'a Generics,
    phantom: Option<TokenStream>,
}

pub(crate) fn expand(attr: proc_macro::TokenStream, item: &ItemEnum) -> syn::Result<TokenStream> {
    let mut args = Args::default();
    syn::meta::parser(|meta| args.parse(&meta)).parse(attr)?;
    let span = item.ident.span();
    let name = args::required(args.name.take(), span, r#"#[interface(name = "...")]"#)?;
    let version = args::required(args.version.take(), span, "#[interface(version = N)]")?;
    let key = args::required(args.key.take(), span, "#[interface(key = K)]")?;
    let placement = args::required(args.placement.take(), span, "#[interface(placement = P)]")?;
    let entries = entries(item)?;

    let ItemEnum {
        attrs,
        vis,
        ident,
        generics,
        ..
    } = item;
    let krate = args.krate.path();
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
    let variants = entries.iter().map(|Entry { variant, .. }| {
        let (ident, message) = (&variant.ident, &variant.message);
        quote!(#ident(#message))
    });
    let never = phantom
        .as_ref()
        .map(|phantom| quote!(__Phantom(#phantom, ::core::convert::Infallible),));
    let derives = &args.derives;
    let derive = (!derives.is_empty()).then(|| quote!(#[derive(#(#derives),*)]));
    let mailbox_doc = format!("Mailbox of [`{ident}`].");
    let params_const = args.params.as_ref().map(|params| {
        quote! { const PARAMS: &'static [#krate::InterfaceId] = #params; }
    });
    let interface = &names.interface;
    let each = entries.iter().map(|Entry { variant, .. }| {
        let (ident, message) = (&variant.ident, &variant.message);
        quote! {
            impl #impl_generics ::core::convert::From<#message> for #request #params #bounds {
                fn from(msg: #message) -> Self {
                    Self::#ident(msg)
                }
            }

            impl #impl_generics #krate::Accepts<#message> for #interface #bounds {}
        }
    });
    let wire: Vec<Variant> = entries
        .iter()
        .map(|Entry { variant, .. }| Variant {
            ident: variant.ident.clone(),
            message: variant.message.clone(),
            wire: variant.wire.clone(),
        })
        .collect();
    let decode = mailbox::decode_request(&request, generics, krate, interface, &wire);
    let local = serve(&names, &entries, Flavor::Local);
    let shared = serve(&names, &entries, Flavor::Shared);

    Ok(quote! {
        #marker

        #[doc = #mailbox_doc]
        #[doc(hidden)]
        #derive
        #vis enum #request #generics #bounds {
            #(#variants,)*
            #never
        }

        impl #impl_generics #krate::GrainInterface for #interface #bounds {
            const NAME: &'static str = #name;
            const VERSION: u16 = #version;
            #params_const
            type Key = #key;
            type Request = #request #params;
            type Placement = #placement;
        }

        #(#each)*

        #decode

        #local

        #shared
    })
}

#[derive(Clone, Copy)]
enum Flavor {
    Local,
    Shared,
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
                quote!(#krate::LocalHandle),
                quote!(#krate::LocalQuery),
                None,
            ),
            Flavor::Shared => (
                quote!(#runtime::Serve),
                quote!(#krate::Handle),
                quote!(#krate::Query),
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
        predicates.push(parse_quote!(#grain: #krate::Grain));
        for Entry { variant, read } in entries {
            let message = &variant.message;
            let handler = if *read { &query } else { &handle };
            predicates.push(parse_quote!(#grain: #handler<#message, #cx>));
            predicates.push(parse_quote!(#responder: #runtime::Respond<#message>));
        }
        if let Flavor::Shared = flavor {
            predicates.push(parse_quote!(#cx: ::core::marker::Send));
            predicates.push(parse_quote!(#responder: ::core::marker::Send));
            predicates.push(parse_quote!(<#grain as #krate::Grain>::Error: ::core::marker::Send));
            if phantom.is_some() {
                let (_, params, _) = generics.split_for_impl();
                predicates.push(parse_quote!(#request #params: ::core::marker::Send));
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
fn serve(names: &Names<'_>, entries: &[Entry], flavor: Flavor) -> TokenStream {
    let Names {
        krate,
        interface,
        request,
        ..
    } = names;
    let runtime = quote!(#krate::runtime);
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
    let activated = entries
        .iter()
        .any(|entry| entry.variant.ident == "Activated")
        .then(|| {
            quote! {
                fn activated() -> ::core::option::Option<Self::Request> {
                    ::core::option::Option::Some(::core::convert::From::from(#runtime::activated()))
                }
            }
        });
    let turns = entries.iter().map(|Entry { variant, read }| {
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
    let error = quote!(<#grain as #krate::Grain>::Error);
    let query_turn = read_turn(names, entries, &serving, &writes);

    quote! {
        impl #impl_generics #serve<#grain, #cx, #responder> for #interface #bounds {
            fn access(request: &Self::Request) -> #runtime::Access {
                match request {
                    #access_reads
                    #access_writes
                    #never_ref
                }
            }

            #activated

            async fn dispatch(
                grain: &mut #grain,
                request: Self::Request,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> ::core::result::Result<(), #error> {
                match request {
                    #(#turns)*
                    #never
                }
                ::core::result::Result::Ok(())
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
    let error = quote!(<#grain as #krate::Grain>::Error);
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
