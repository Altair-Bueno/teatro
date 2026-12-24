use proc_macro2::TokenStream;
use quote::quote;
use syn::DeriveInput;
use syn::Ident;
use syn::Path;
use syn::Token;
use syn::Type;
use syn::parse_quote;
use syn::punctuated::Punctuated;

use crate::api::Turns;
use crate::args;
use crate::args::Krate;

/// Which of the two dispatch traits to implement.
#[derive(Clone, Copy)]
pub(crate) enum Flavor {
    /// `LocalDispatch`, through `LocalServe`.
    Local,
    /// `Dispatch`, through `Serve`.
    Shared,
}

/// What `#[dispatch(..)]` says.
struct Options {
    /// The teatro crate `crate = path` names.
    krate: Krate,
    /// The turns `reads` or `writes` take the grain's own interface in.
    turns: Turns,
    /// The messages of that interface `reads(..)` takes as reads whatever
    /// those turns say.
    reads: Vec<Type>,
}

fn options(input: &DeriveInput) -> syn::Result<Options> {
    let mut krate = Krate::default();
    let mut turns = Turns::Declared;
    let mut reads = Vec::new();
    args::each(&input.attrs, "dispatch", |meta| {
        let listed = meta.input.peek(syn::token::Paren);
        if krate.parse(&meta)? {
        } else if meta.path.is_ident("reads") && listed {
            let content;
            syn::parenthesized!(content in meta.input);
            reads.extend(Punctuated::<Type, Token![,]>::parse_terminated(&content)?);
        } else if meta.path.is_ident("writes") && listed {
            return Err(meta.error(
                "a message is a write unless it is listed as a read: take every message as a write and list the reads, `#[dispatch(writes, reads(..))]`",
            ));
        } else if meta.path.is_ident("reads") {
            turns = Turns::Reads;
        } else if meta.path.is_ident("writes") {
            turns = Turns::Writes;
        } else {
            return Err(meta.error("expected `crate`, `reads`, `writes` or `reads(..)`"));
        }
        Ok(())
    })?;
    if let (Turns::Reads, Some(read)) = (turns, reads.first()) {
        return Err(syn::Error::new_spanned(
            read,
            "`#[dispatch(reads)]` takes every message as a read already",
        ));
    }
    Ok(Options {
        krate,
        turns,
        reads,
    })
}

pub(crate) fn derive(input: &DeriveInput, flavor: Flavor) -> syn::Result<TokenStream> {
    let Options {
        krate,
        turns,
        reads,
    } = options(input)?;
    let also = interfaces(input)?;
    let parts = Parts::new(input, flavor, krate.path(), also.as_deref(), turns, reads);
    let dispatch = if also.is_some() {
        union(&parts)
    } else {
        single(&parts)
    };
    let adapters = adapters(input, flavor, &parts);
    Ok(quote! {
        #dispatch

        #adapters
    })
}

/// The write handler of every message the grain takes as a read whatever
/// its interface says, for the write turns the interface still asks for:
/// its query handler.
fn adapters(input: &DeriveInput, flavor: Flavor, parts: &Parts<'_>) -> TokenStream {
    let Parts { krate, reads, .. } = parts;
    let (handle, query, send) = match flavor {
        Flavor::Local => (
            quote!(#krate::grain::LocalHandle),
            quote!(#krate::grain::LocalQuery),
            None,
        ),
        Flavor::Shared => (
            quote!(#krate::grain::Handle),
            quote!(#krate::grain::Query),
            Some(quote!(+ ::core::marker::Send)),
        ),
    };
    let cx = args::fresh("X", &input.generics);
    let (_, params, _) = input.generics.split_for_impl();
    let grain = &input.ident;
    let each = reads.iter().map(|message| {
        let mut generics = input.generics.clone();
        generics.params.push(parse_quote!(#cx));
        let predicates = &mut generics.make_where_clause().predicates;
        predicates.push(parse_quote!(#message: #krate::grain::Message));
        predicates.push(parse_quote!(Self: #query<#message, #cx> #send));
        let (impl_generics, _, bounds) = generics.split_for_impl();
        quote! {
            #[doc(hidden)]
            impl #impl_generics #handle<#message, #cx> for #grain #params #bounds {
                fn handle(
                    &mut self,
                    msg: #message,
                    cx: &mut #cx,
                ) -> impl ::core::future::Future<
                    Output = ::core::result::Result<
                        <#message as #krate::grain::Message>::Reply,
                        <Self as #krate::grain::Grain>::Error,
                    >,
                > #send {
                    #query::<#message, #cx>::query(&*self, msg, cx)
                }
            }
        }
    });
    quote! {
        #(#each)*
    }
}

/// The interfaces `#[interfaces(..)]` lists besides the grain's own, none
/// without the attribute.
pub(crate) fn interfaces(input: &DeriveInput) -> syn::Result<Option<Vec<Type>>> {
    let mut also: Option<Vec<Type>> = None;
    for attr in input
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("interfaces"))
    {
        let listed = if let syn::Meta::Path(_) = &attr.meta {
            Punctuated::new()
        } else {
            attr.parse_args_with(Punctuated::<Type, Token![,]>::parse_terminated)?
        };
        also.get_or_insert_with(Vec::new).extend(listed);
    }
    Ok(also)
}

/// `Interfaces` for a grain: its mailbox, the union of the mailboxes of its
/// own interface and of every one `#[interfaces(..)]` lists, and the list
/// of those interfaces.
pub(crate) fn derive_interfaces(input: &DeriveInput) -> syn::Result<TokenStream> {
    let Some(also) = interfaces(input)? else {
        return Err(syn::Error::new(
            input.ident.span(),
            "list the other interfaces the grain implements, `#[interfaces(LifecycleApi)]`, or none, `#[interfaces]`",
        ));
    };
    let Options { krate, .. } = options(input)?;
    let krate = krate.path();
    let runtime = quote!(#krate::runtime);
    let own: Type = parse_quote!(<Self as #krate::grain::Grain>::Interface);
    let mut mailbox = quote!(::core::convert::Infallible);
    let mut implements = quote!(::core::convert::Infallible);
    for interface in core::iter::once(&own).chain(&also).rev() {
        mailbox = quote!(#runtime::Also<<#interface as #krate::grain::GrainInterface>::Request, #mailbox>);
        implements = quote!(#runtime::Also<#interface, #implements>);
    }
    let mut generics = input.generics.clone();
    generics
        .make_where_clause()
        .predicates
        .push(parse_quote!(Self: #krate::grain::Grain));
    let (impl_generics, params, bounds) = generics.split_for_impl();
    let grain = &input.ident;
    Ok(quote! {
        #[doc(hidden)]
        impl #impl_generics #krate::grain::Interfaces for #grain #params #bounds {
            type Mailbox = #mailbox;
            type Implements = #implements;
        }
    })
}

/// What either expansion names, gathered once.
struct Parts<'a> {
    runtime: TokenStream,
    head: TokenStream,
    send: Option<TokenStream>,
    error: TokenStream,
    interfaces: Vec<(Type, TokenStream)>,
    /// The messages of the grain's own interface taken as reads whatever
    /// its turns say, and the query trait they are taken through.
    reads: Vec<Type>,
    query: TokenStream,
    krate: &'a Path,
    cx: Ident,
    responder: Ident,
}

impl<'a> Parts<'a> {
    fn new(
        input: &DeriveInput,
        flavor: Flavor,
        krate: &'a Path,
        also: Option<&[Type]>,
        turns: Turns,
        reads: Vec<Type>,
    ) -> Self {
        let runtime = quote!(#krate::runtime);
        let (dispatch, serve, query, send) = match flavor {
            Flavor::Local => (
                quote!(#runtime::LocalDispatch),
                quote!(#runtime::LocalServe),
                quote!(#krate::grain::LocalQuery),
                None,
            ),
            Flavor::Shared => (
                quote!(#runtime::Dispatch),
                quote!(#runtime::Serve),
                quote!(#krate::grain::Query),
                Some(quote!(+ ::core::marker::Send)),
            ),
        };
        let mut generics = input.generics.clone();
        let cx = args::fresh("C", &generics);
        generics.params.push(parse_quote!(#cx));
        let responder = args::fresh("R", &generics);
        generics.params.push(parse_quote!(#responder));
        let own: Type = parse_quote!(<Self as #krate::grain::Grain>::Interface);
        let declared = Turns::Declared.marker(krate);
        let interfaces: Vec<(Type, TokenStream)> = core::iter::once((own, turns.marker(krate)))
            .chain(
                also.unwrap_or_default()
                    .iter()
                    .map(|interface| (interface.clone(), declared.clone())),
            )
            .map(|(interface, mode)| (interface, quote!(#serve<Self, #cx, #responder, #mode>)))
            .collect();
        let predicates = &mut generics.make_where_clause().predicates;
        predicates.push(parse_quote!(Self: #krate::grain::Grain));
        for (interface, serving) in &interfaces {
            predicates.push(parse_quote!(#interface: #serving));
        }
        for message in &reads {
            predicates.push(parse_quote!(#message: #krate::grain::Message));
            predicates.push(parse_quote!(Self: #query<#message, #cx>));
            predicates.push(parse_quote!(#responder: #runtime::Respond<#message>));
            predicates.push(parse_quote!(
                <<Self as #krate::grain::Grain>::Interface as #krate::grain::GrainInterface>::Request:
                    #runtime::Holds<#message>
            ));
        }
        if let Flavor::Shared = flavor {
            predicates.push(parse_quote!(Self: ::core::marker::Send + ::core::marker::Sync));
            predicates.push(parse_quote!(#cx: ::core::marker::Send));
            predicates.push(parse_quote!(#responder: ::core::marker::Send));
            let mailbox: Type = if also.is_some() {
                parse_quote!(<Self as #krate::grain::Interfaces>::Mailbox)
            } else {
                parse_quote!(<<Self as #krate::grain::Grain>::Interface as #krate::grain::GrainInterface>::Request)
            };
            predicates.push(parse_quote!(#mailbox: ::core::marker::Send));
            for message in &reads {
                predicates.push(parse_quote!(#message: ::core::marker::Send));
            }
        }
        let (impl_generics, _, bounds) = generics.split_for_impl();
        let (_, params, _) = input.generics.split_for_impl();
        let grain = &input.ident;
        Self {
            head: quote! {
                #[doc(hidden)]
                impl #impl_generics #dispatch<#cx, #responder> for #grain #params #bounds
            },
            error: quote!(<Self as #krate::grain::Grain>::Error),
            runtime,
            send,
            interfaces,
            reads,
            query,
            krate,
            cx,
            responder,
        }
    }

    /// The `Serve` of the interface at `depth` for this grain.
    fn serving(&self, depth: usize) -> TokenStream {
        let (interface, serving) = &self.interfaces[depth];
        quote!(<#interface as #serving>)
    }

    /// Whether `request`, a reference to a request of the interface at
    /// `depth`, needs a write turn.
    fn access(&self, depth: usize, request: &TokenStream) -> TokenStream {
        let serving = self.serving(depth);
        let asked = quote!(#serving::access(#request));
        if depth > 0 || self.reads.is_empty() {
            return asked;
        }
        let Self { runtime, krate, .. } = self;
        let held = self.reads.iter().map(|message| {
            quote! {
                <<<Self as #krate::grain::Grain>::Interface as #krate::grain::GrainInterface>::Request
                    as #runtime::Holds<#message>>::holds(#request)
            }
        });
        quote! {
            if #(#held)||* {
                #runtime::Access::Read
            } else {
                #asked
            }
        }
    }

    /// The read turn of `request`, a request of the interface at `depth`,
    /// or the request handed back.
    fn query(&self, depth: usize) -> TokenStream {
        let serving = self.serving(depth);
        let Self {
            runtime,
            krate,
            query,
            cx,
            ..
        } = self;
        let asked = quote!(#serving::query(self, request, cx, responder).await);
        if depth > 0 || self.reads.is_empty() {
            return asked;
        }
        self.reads.iter().rev().fold(asked, |otherwise, message| {
            quote! {
                match <<<Self as #krate::grain::Grain>::Interface as #krate::grain::GrainInterface>::Request
                    as #runtime::Holds<#message>>::take(request)
                {
                    ::core::result::Result::Ok(msg) => ::core::result::Result::Ok(
                        #query::<#message, #cx>::query(self, msg, cx)
                            .await
                            .map(|reply| #runtime::Respond::<#message>::respond(responder, reply)),
                    ),
                    ::core::result::Result::Err(request) => #otherwise,
                }
            }
        })
    }

    /// `inner` at `depth` in the grain's mailbox: `Here(..)` wrapped in
    /// `depth` `There(..)`s.
    fn place(&self, depth: usize, inner: &TokenStream) -> TokenStream {
        let runtime = &self.runtime;
        let mut place = quote!(#runtime::Also::Here(#inner));
        for _ in 0..depth {
            place = quote!(#runtime::Also::There(#place));
        }
        place
    }
}

/// The dispatch trait of a grain with one interface, whose mailbox is that
/// interface's.
fn single(parts: &Parts<'_>) -> TokenStream {
    let Parts {
        runtime,
        head,
        send,
        error,
        krate,
        cx,
        responder,
        ..
    } = parts;
    let own = parts.serving(0);
    let request = quote!(<<Self as #krate::grain::Grain>::Interface as #krate::grain::GrainInterface>::Request);
    let access = parts.access(0, &quote!(request));
    let query = if parts.reads.is_empty() {
        quote! {
            fn query(
                &self,
                request: #request,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> impl ::core::future::Future<
                Output = ::core::result::Result<::core::result::Result<(), #error>, #request>,
            > #send {
                #own::query(self, request, cx, responder)
            }
        }
    } else {
        let turn = parts.query(0);
        quote! {
            async fn query(
                &self,
                request: #request,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> ::core::result::Result<::core::result::Result<(), #error>, #request> {
                #turn
            }
        }
    };
    quote! {
        #head {
            type Mailbox = #request;

            fn access(request: &#request) -> #runtime::Access {
                #access
            }

            fn activated() -> ::core::option::Option<#request> {
                #own::activated()
            }

            fn dispatch(
                &mut self,
                request: #request,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<(), #error>> #send {
                #own::dispatch(self, request, cx, responder)
            }

            #query
        }
    }
}

/// The dispatch trait of a grain with several interfaces, whose mailbox is
/// the union of theirs, each request handed to the interface it belongs to.
fn union(parts: &Parts<'_>) -> TokenStream {
    let Parts {
        runtime,
        head,
        error,
        interfaces,
        krate,
        cx,
        responder,
        ..
    } = parts;
    let mailbox = quote!(<Self as #krate::grain::Interfaces>::Mailbox);
    let mut never = quote!(never);
    for _ in interfaces {
        never = quote!(#runtime::Also::There(#never));
    }
    let arms = |logic: &dyn Fn(&TokenStream, usize) -> TokenStream| -> Vec<TokenStream> {
        interfaces
            .iter()
            .enumerate()
            .map(|(depth, _)| {
                let pattern = parts.place(depth, &quote!(r));
                let body = logic(&parts.serving(depth), depth);
                quote!(#pattern => #body,)
            })
            .collect()
    };
    let access = arms(&|_, depth| parts.access(depth, &quote!(r)));
    let dispatch = arms(&|serving, _| quote!(#serving::dispatch(self, r, cx, responder).await));
    let query = interfaces.iter().enumerate().map(|(depth, _)| {
        let place = parts.place(depth, &quote!(request));
        let turn = parts.query(depth);
        let turn = if depth == 0 && !parts.reads.is_empty() {
            quote!((#turn))
        } else {
            turn
        };
        quote!(#place => #turn.map_err(|request| #place),)
    });
    let activated = (0..interfaces.len()).map(|depth| {
        let serving = parts.serving(depth);
        let wrapped = parts.place(depth, &quote!(r));
        quote!(.or_else(|| #serving::activated().map(|r| #wrapped)))
    });
    quote! {
        #head {
            type Mailbox = #mailbox;

            fn access(request: &Self::Mailbox) -> #runtime::Access {
                match request {
                    #(#access)*
                    #never => match *never {},
                }
            }

            fn activated() -> ::core::option::Option<Self::Mailbox> {
                ::core::option::Option::None #(#activated)*
            }

            async fn dispatch(
                &mut self,
                request: Self::Mailbox,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> ::core::result::Result<(), #error> {
                match request {
                    #(#dispatch)*
                    #never => match never {},
                }
            }

            async fn query(
                &self,
                request: Self::Mailbox,
                cx: &mut #cx,
                responder: &mut #responder,
            ) -> ::core::result::Result<::core::result::Result<(), #error>, Self::Mailbox> {
                match request {
                    #(#query)*
                    #never => match never {},
                }
            }
        }
    }
}
