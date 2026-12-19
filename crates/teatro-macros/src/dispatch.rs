use proc_macro2::TokenStream;
use quote::quote;
use syn::DeriveInput;
use syn::Generics;
use syn::Ident;
use syn::Path;
use syn::Token;
use syn::meta::ParseNestedMeta;
use syn::parse_quote;
use syn::punctuated::Punctuated;

use crate::args;
use crate::args::Krate;

/// Which of the two dispatch traits to implement.
#[derive(Clone, Copy)]
pub(crate) enum Flavor {
    /// `LocalDispatch`, through `LocalHandle` and `LocalQuery`.
    Local,
    /// `Dispatch`, through `Handle` and `Query`.
    Shared,
}

/// One message of the mailbox and the variant that holds it, named after
/// the message type.
struct Route {
    message: Path,
    variant: Ident,
}

fn routes(meta: &ParseNestedMeta<'_>) -> syn::Result<Vec<Route>> {
    let content;
    syn::parenthesized!(content in meta.input);
    Punctuated::<Path, Token![,]>::parse_terminated(&content)?
        .into_iter()
        .map(|message| {
            let variant = message
                .segments
                .last()
                .map(|segment| segment.ident.clone())
                .ok_or_else(|| meta.error("expected a message type"))?;
            Ok(Route { message, variant })
        })
        .collect()
}

/// The arguments of `#[dispatch(..)]`.
struct Args {
    krate: Krate,
    request: Path,
    handle: Vec<Route>,
    query: Vec<Route>,
}

impl Args {
    fn parse(input: &DeriveInput) -> syn::Result<Self> {
        let mut krate = Krate::default();
        let mut request = None::<Path>;
        let mut handle = Vec::new();
        let mut query = Vec::new();
        args::each(&input.attrs, "dispatch", |meta| {
            if krate.parse(&meta)? {
            } else if meta.path.is_ident("request") {
                request = Some(meta.value()?.parse()?);
            } else if meta.path.is_ident("handle") {
                handle.extend(routes(&meta)?);
            } else if meta.path.is_ident("query") {
                query.extend(routes(&meta)?);
            } else {
                return Err(meta.error("expected `request`, `handle`, `query` or `crate`"));
            }
            Ok(())
        })?;
        let request = args::required(request, input.ident.span(), "#[dispatch(request = R)]")?;
        Ok(Self {
            krate,
            request,
            handle,
            query,
        })
    }
}

/// The traits of one flavor, named through the teatro crate.
struct Traits {
    dispatch: TokenStream,
    handle: TokenStream,
    query: TokenStream,
}

impl Traits {
    fn of(flavor: Flavor, krate: &Path) -> Self {
        let (dispatch, handle, query) = match flavor {
            Flavor::Local => (
                quote!(#krate::runtime::LocalDispatch),
                quote!(#krate::LocalHandle),
                quote!(#krate::LocalQuery),
            ),
            Flavor::Shared => (
                quote!(#krate::runtime::Dispatch),
                quote!(#krate::Handle),
                quote!(#krate::Query),
            ),
        };
        Self {
            dispatch,
            handle,
            query,
        }
    }
}

/// The grain's generics with the context `cx` and the responder
/// `responder` added, bound to what every route needs.
fn generics(
    input: &DeriveInput,
    args: &Args,
    traits: &Traits,
    flavor: Flavor,
    (cx, responder): (&Ident, &Ident),
) -> Generics {
    let krate = args.krate.path();
    let mut generics = input.generics.clone();
    generics.params.push(parse_quote!(#cx));
    generics.params.push(parse_quote!(#responder));
    let predicates = &mut generics.make_where_clause().predicates;
    let request = &args.request;
    predicates.push(parse_quote!(
        Self: #krate::Grain<Interface: #krate::GrainInterface<Request = #request>>
    ));
    let writes = args.handle.iter().map(|route| (route, &traits.handle));
    let reads = args.query.iter().map(|route| (route, &traits.query));
    for (Route { message, .. }, handler) in writes.chain(reads) {
        predicates.push(parse_quote!(Self: #handler<#message, #cx>));
        predicates.push(parse_quote!(#responder: #krate::runtime::Respond<#message>));
    }
    if let Flavor::Shared = flavor {
        predicates.push(parse_quote!(#cx: ::core::marker::Send));
        predicates.push(parse_quote!(#responder: ::core::marker::Send));
    }
    generics
}

pub(crate) fn derive(input: &DeriveInput, flavor: Flavor) -> syn::Result<TokenStream> {
    if !input
        .attrs
        .iter()
        .any(|attr| attr.path().is_ident("dispatch"))
    {
        return Ok(forward(input, flavor));
    }
    let args = Args::parse(input)?;
    let krate = args.krate.path();
    let runtime = quote!(#krate::runtime);
    let traits = Traits::of(flavor, krate);
    let cx = args::fresh("C", &input.generics);
    let responder = args::fresh("R", &input.generics);
    let generics = generics(input, &args, &traits, flavor, (&cx, &responder));
    let (impl_generics, _, bounds) = generics.split_for_impl();
    let (_, params, _) = input.generics.split_for_impl();
    let grain = &input.ident;
    let dispatch = &traits.dispatch;
    let Args {
        request,
        handle,
        query,
        ..
    } = &args;

    let variants = |routes: &[Route]| -> Vec<TokenStream> {
        routes
            .iter()
            .map(|Route { variant, .. }| quote!(#request::#variant(_)))
            .collect()
    };
    let (writes, reads) = (variants(handle), variants(query));
    let access_reads = (!reads.is_empty()).then(|| quote!(#(#reads)|* => #runtime::Access::Read,));
    let access_writes =
        (!writes.is_empty()).then(|| quote!(#(#writes)|* => #runtime::Access::Write,));
    let (write_arms, read_arms_in_turn, read_arms) = arms(&args, &traits, &cx);
    let query = read_turn(&args, flavor, (&cx, &responder), &writes, &read_arms);

    let activated = handle
        .iter()
        .any(|Route { variant, .. }| variant == "Activated")
        .then(|| {
            quote! {
                fn activated() -> ::core::option::Option<#request> {
                    ::core::option::Option::Some(::core::convert::From::from(
                        #runtime::activated(),
                    ))
                }
            }
        });

    Ok(quote! {
        impl #impl_generics #dispatch<#cx, #responder> for #grain #params #bounds {
            fn access(request: &#request) -> #runtime::Access {
                match request {
                    #access_reads
                    #access_writes
                }
            }

            #activated

            async fn dispatch(
                &mut self,
                request: #request,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> ::core::result::Result<(), <Self as #krate::Grain>::Error> {
                match request {
                    #(#write_arms)*
                    #(#read_arms_in_turn)*
                }
                ::core::result::Result::Ok(())
            }

            #query
        }
    })
}

/// The match arms that run each route: as a write turn, as a query inside
/// a write turn, and as a read turn.
fn arms(
    args: &Args,
    traits: &Traits,
    cx: &Ident,
) -> (Vec<TokenStream>, Vec<TokenStream>, Vec<TokenStream>) {
    let Args {
        krate,
        request,
        handle,
        query,
    } = args;
    let runtime = {
        let krate = krate.path();
        quote!(#krate::runtime)
    };
    let Traits {
        handle: handler,
        query: querier,
        ..
    } = traits;
    let write_arms = handle
        .iter()
        .map(|Route { message, variant }| {
            quote! {
                #request::#variant(msg) => {
                    let reply = #handler::<#message, #cx>::handle(self, msg, cx).await?;
                    #runtime::Respond::<#message>::respond(responder, reply);
                }
            }
        })
        .collect();
    let read_arms_in_turn = query
        .iter()
        .map(|Route { message, variant }| {
            quote! {
                #request::#variant(msg) => {
                    let reply = #querier::<#message, #cx>::query(&*self, msg, cx).await?;
                    #runtime::Respond::<#message>::respond(responder, reply);
                }
            }
        })
        .collect();
    let read_arms = query
        .iter()
        .map(|Route { message, variant }| {
            quote! {
                #request::#variant(msg) => ::core::result::Result::Ok(
                    #querier::<#message, #cx>::query(self, msg, cx)
                        .await
                        .map(|reply| #runtime::Respond::<#message>::respond(responder, reply)),
                ),
            }
        })
        .collect();
    (write_arms, read_arms_in_turn, read_arms)
}

/// The `query` method: the read arms, handing writes back, or, with no
/// reads, a ready future that hands every request back.
fn read_turn(
    args: &Args,
    flavor: Flavor,
    (cx, responder): (&Ident, &Ident),
    writes: &[TokenStream],
    read_arms: &[TokenStream],
) -> TokenStream {
    let krate = args.krate.path();
    let request = &args.request;
    let write_back = (!writes.is_empty())
        .then(|| quote!(write @ (#(#writes)|*) => ::core::result::Result::Err(write),));
    if args.query.is_empty() {
        let send = matches!(flavor, Flavor::Shared).then(|| quote!(+ ::core::marker::Send));
        quote! {
            fn query(
                &self,
                request: #request,
                _: &mut #cx,
                _: &mut #responder,
            ) -> impl ::core::future::Future<
                Output = ::core::result::Result<
                    ::core::result::Result<(), <Self as #krate::Grain>::Error>,
                    #request,
                >,
            > #send {
                ::core::future::ready(::core::result::Result::Err(request))
            }
        }
    } else {
        quote! {
            async fn query(
                &self,
                request: #request,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> ::core::result::Result<
                ::core::result::Result<(), <Self as #krate::Grain>::Error>,
                #request,
            > {
                match request {
                    #(#read_arms)*
                    #write_back
                }
            }
        }
    }
}

/// The dispatch trait of `flavor`, forwarded to the grain's interface, which
/// serves every grain that handles its messages.
fn forward(input: &DeriveInput, flavor: Flavor) -> TokenStream {
    let krate = Krate::default();
    let krate = krate.path();
    let runtime = quote!(#krate::runtime);
    let (dispatch, serve, send) = match flavor {
        Flavor::Local => (
            quote!(#runtime::LocalDispatch),
            quote!(#runtime::LocalServe),
            None,
        ),
        Flavor::Shared => (
            quote!(#runtime::Dispatch),
            quote!(#runtime::Serve),
            Some(quote!(+ ::core::marker::Send)),
        ),
    };
    let mut generics = input.generics.clone();
    let cx = args::fresh("C", &generics);
    generics.params.push(parse_quote!(#cx));
    let responder = args::fresh("R", &generics);
    generics.params.push(parse_quote!(#responder));
    let interface = quote!(<Self as #krate::Grain>::Interface);
    let request = quote!(<#interface as #krate::GrainInterface>::Request);
    let error = quote!(<Self as #krate::Grain>::Error);
    let predicates = &mut generics.make_where_clause().predicates;
    predicates.push(parse_quote!(Self: #krate::Grain));
    predicates.push(parse_quote!(#interface: #serve<Self, #cx, #responder>));
    let (impl_generics, _, bounds) = generics.split_for_impl();
    let (_, params, _) = input.generics.split_for_impl();
    let grain = &input.ident;
    quote! {
        impl #impl_generics #dispatch<#cx, #responder> for #grain #params #bounds {
            fn access(request: &#request) -> #runtime::Access {
                <#interface as #serve<Self, #cx, #responder>>::access(request)
            }

            fn activated() -> ::core::option::Option<#request> {
                <#interface as #serve<Self, #cx, #responder>>::activated()
            }

            fn dispatch(
                &mut self,
                request: #request,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<(), #error>> #send {
                <#interface as #serve<Self, #cx, #responder>>::dispatch(self, request, cx, responder)
            }

            fn query(
                &self,
                request: #request,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> impl ::core::future::Future<
                Output = ::core::result::Result<::core::result::Result<(), #error>, #request>,
            > #send {
                <#interface as #serve<Self, #cx, #responder>>::query(self, request, cx, responder)
            }
        }
    }
}
