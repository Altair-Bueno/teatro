//! `silo!`: a description of a silo, and the silo it becomes.

use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::ToTokens as _;
use quote::format_ident;
use quote::quote;
use quote::quote_spanned;
use syn::Attribute;
use syn::Generics;
use syn::Ident;
use syn::Path;
use syn::Token;
use syn::Type;
use syn::Visibility;
use syn::WhereClause;
use syn::braced;
use syn::ext::IdentExt as _;
use syn::parse::Parse;
use syn::parse::ParseStream;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned as _;
use syn::token::Brace;

use crate::args::Krate;
use crate::args::each;

/// What a field may be. The rest of the macro knows no kind by its name.
struct Kind {
    /// The word after the colon.
    word: &'static str,
    /// The part of `teatro_silo::part` that opens it unless `by` names one. A
    /// kind without one needs `by`.
    part: Option<&'static str>,
    /// The job of `teatro_silo::part` that runs its grain. The silo makes no
    /// task for a kind without one.
    job: Option<&'static str>,
    /// What it names beside the interface.
    names: Names,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Names {
    /// A grain, which its part takes as its parameter.
    Grain,
    /// The same, for a grain that serves its own interface alone.
    Alone,
    /// A grain and where it is stored, both parameters of its part. Its field
    /// holds the hosts of both, and the grain's store is routed too.
    Store,
    /// Nothing, as its part takes the interface. It may name the grain that
    /// other silos host.
    Nothing,
    /// The grain that the part after `by` hosts, if it hosts one.
    Hosted,
}

const KINDS: &[Kind] = &[
    Kind::new("stored", Some("Stored"), Some("VirtualJob"), Names::Store),
    Kind::new("virtual", Some("Virtual"), Some("VirtualJob"), Names::Grain),
    Kind::new(
        "stateless",
        Some("Stateless"),
        Some("StatelessJob"),
        Names::Grain,
    ),
    Kind::new("pinned", Some("Pinned"), Some("PinnedJob"), Names::Alone),
    Kind::new("pool", Some("Pool"), Some("PoolJob"), Names::Alone),
    Kind::new("remote", Some("Remote"), None, Names::Nothing),
    Kind::new("hosted", None, None, Names::Hosted),
];

impl Kind {
    const fn new(
        word: &'static str,
        part: Option<&'static str>,
        job: Option<&'static str>,
        names: Names,
    ) -> Self {
        Self {
            word,
            part,
            job,
            names,
        }
    }

    fn parse(input: ParseStream<'_>) -> syn::Result<&'static Self> {
        let word = input.call(Ident::parse_any)?;
        KINDS.iter().find(|kind| word == kind.word).ok_or_else(|| {
            let known: Vec<_> = KINDS
                .iter()
                .map(|kind| format!("`{}`", kind.word))
                .collect();
            let known = known.join(", ");
            syn::Error::new(
                word.span(),
                format!("no kind of field is called `{word}`: expected one of {known}"),
            )
        })
    }
}

/// The type a field is filled with.
enum Filled {
    /// The part of its kind, in `teatro_silo::part`.
    Own(&'static str),
    /// The one after `by`.
    By(Box<Type>),
}

/// `name: kind Api => Grain in Store on local`, or `by Part` at the end in
/// place of the store.
struct Field {
    attrs: Vec<Attribute>,
    name: Ident,
    kind: &'static Kind,
    api: Type,
    grain: Option<Type>,
    /// Whether the mailbox is that of all interfaces of the grain.
    whole: bool,
    store: Option<Type>,
    /// How its grain runs, if not as the silo's others do.
    threads: Threads,
    part: Filled,
}

impl Parse for Field {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let attrs = input.call(Attribute::parse_outer)?;
        let name: Ident = input.parse()?;
        input.parse::<Token![:]>()?;
        let kind = Kind::parse(input)?;
        let api: Type = input.parse()?;
        let whole = input.peek(Token![as]);
        let named = match kind.names {
            Names::Grain | Names::Alone | Names::Store => true,
            Names::Nothing => false,
            Names::Hosted => input.peek(Token![=>]),
        };
        let grain: Option<Type> = if whole {
            let whole: Token![as] = input.parse()?;
            if kind.names == Names::Alone {
                return Err(syn::Error::new(
                    whole.span,
                    format!(
                        "a `{}` grain serves its own interface alone: write `=>`",
                        kind.word
                    ),
                ));
            }
            Some(input.parse()?)
        } else if named {
            input.parse::<Token![=>]>()?;
            Some(input.parse()?)
        } else {
            None
        };
        let store = input.peek(Token![in]).then(|| {
            let within: Token![in] = input.parse()?;
            if kind.names == Names::Store {
                input.parse::<Type>()
            } else {
                Err(syn::Error::new(
                    within.span,
                    format!("a `{}` field names no store", kind.word),
                ))
            }
        });
        let store = store.transpose()?;
        let threads = if peek_word(input, "on") {
            input.parse::<Ident>()?;
            if !peek_word(input, "local") {
                return Err(input.error("expected `local`"));
            }
            input.parse::<Ident>()?;
            Threads::Local
        } else {
            Threads::Own
        };
        let part = if peek_word(input, "by") {
            let by: Ident = input.parse()?;
            if kind.names == Names::Nothing {
                return Err(syn::Error::new(
                    by.span(),
                    format!(
                        "a `{}` field hosts nothing: write `hosted` to name a part",
                        kind.word
                    ),
                ));
            }
            if store.is_some() {
                return Err(syn::Error::new(
                    by.span(),
                    "the part after `by` brings its own store: leave `in` out",
                ));
            }
            Filled::By(input.parse()?)
        } else if kind.names == Names::Store && store.is_none() {
            return Err(input
                .error("expected `in` and where the grain is stored, such as `in MemoryStores`"));
        } else if let Some(part) = kind.part {
            Filled::Own(part)
        } else {
            return Err(
                input.error("expected `by` and the part that fills the field, such as `by MyPart`")
            );
        };
        Ok(Self {
            attrs,
            name,
            kind,
            api,
            grain,
            whole,
            store,
            threads,
            part,
        })
    }
}

impl Field {
    /// The type of the field's value.
    fn part(&self, krate: &Path) -> TokenStream {
        let part = match &self.part {
            Filled::Own(part) => Ident::new(part, at(&self.name)),
            Filled::By(part) => return part.to_token_stream(),
        };
        let takes = if self.kind.names == Names::Nothing {
            Some(&self.api)
        } else {
            self.grain.as_ref()
        };
        let takes = takes.into_iter().chain(&self.store);
        quote!(#krate::part::#part<#(#takes),*>)
    }

    /// The grain that its part hosts on this silo, if it hosts one: other
    /// silos host the one that a `remote` field names.
    fn hosts(&self) -> Option<&Type> {
        let grain = self.grain.as_ref();
        grain.filter(|_| self.kind.names != Names::Nothing)
    }

    /// The field of the silo, which holds what the part hosted.
    fn held(&self, krate: &Path) -> TokenStream {
        let Self {
            name, api, grain, ..
        } = self;
        let cfgs = cfgs(&self.attrs);
        let at = self.blamed();
        let krate = placed(krate, at);
        let hosted = if let (Names::Store, Some(grain)) = (self.kind.names, grain) {
            quote!(#krate::host::Stored<#grain, Self>)
        } else {
            quote!(#krate::host::Host<#api, Self, #krate::host::Mail<#api, Self>>)
        };
        quote_spanned!(at=> #(#cfgs)* #name: #hosted)
    }

    /// The statement that opens its part: one of its own, for the compiler to
    /// blame the grain and not the silo when it can't be hosted.
    fn opened(&self, krate: &Path) -> TokenStream {
        let (cfgs, name, local) = (cfgs(&self.attrs), &self.name, self.local());
        let at = self.blamed();
        let krate = placed(krate, at);
        let hosts = self
            .hosts()
            .map_or_else(|| quote_spanned!(at=> ()), quote::ToTokens::to_token_stream);
        let flavor = self
            .threads
            .named(&krate)
            .unwrap_or_else(|| quote!(Self::Flavor));
        quote_spanned! {at=>
            #(#cfgs)*
            let #local = #krate::part::open::<Self::Silo, #flavor, #hosts, _>(self.#name, boot);
        }
    }

    /// What the tasks of its grains run: the grain itself, and its store if the
    /// field names one.
    fn jobs(&self, krate: &Path) -> Vec<TokenStream> {
        let (Some(job), Some(grain)) = (self.kind.job, &self.grain) else {
            return Vec::new();
        };
        let at = self.blamed();
        let krate = placed(krate, at);
        let job = Ident::new(job, at);
        let store = self
            .store
            .as_ref()
            .map(|store| quote_spanned!(at=> #krate::part::StoreJob<#grain, #store, Self>));
        core::iter::once(quote_spanned!(at=> #krate::part::#job<#grain, Self>))
            .chain(store)
            .collect()
    }

    /// The implementations with which the silo, whose grains are of `flavor`,
    /// makes the tasks of this field: `header` writes one of the trait it is
    /// given. Here grain and silo are known, so the compiler sees whether a
    /// future is `Send`.
    fn tasks(
        &self,
        krate: &Path,
        flavor: &TokenStream,
        header: impl Fn(TokenStream, TokenStream) -> TokenStream,
    ) -> TokenStream {
        let cfgs = cfgs(&self.attrs);
        let at = self.blamed();
        let on = placed(krate, at);
        let flavor = self.threads.named(&on).unwrap_or_else(|| flavor.clone());
        let tasks = self.jobs(krate).into_iter().map(|job| {
            let made = quote_spanned!(at=> #on::part::MakesTask<#job, #flavor>);
            let task = quote_spanned! {at=>
                fn task(job: #job) -> <#flavor as #on::binding::Flavor>::Boxed<()> {
                    #on::reexport::Box::pin(job.run())
                }
            };
            let item = header(made, task);
            quote_spanned!(at=> #(#cfgs)* #item)
        });
        quote!(#(#tasks)*)
    }

    /// The field of the silo's value, once its part is open.
    fn filled(&self) -> TokenStream {
        let (cfgs, name, local) = (cfgs(&self.attrs), &self.name, self.local());
        quote_spanned!(at(name)=> #(#cfgs)* #name: #local)
    }

    /// Where the compiler shows what is wrong with what it hosts.
    fn blamed(&self) -> Span {
        at(self.grain.as_ref().unwrap_or(&self.api))
    }

    /// The variable for what its part hosted, which no name of the user's
    /// hides. It is where the field's name is, for the compiler to blame that
    /// for a grain of another interface.
    fn local(&self) -> Ident {
        let mut local = self.name.clone();
        local.set_span(self.name.span().resolved_at(Span::mixed_site()));
        local
    }

    /// The interfaces it serves, each with the host of its grains.
    fn routes(&self, krate: &Path) -> Vec<Route<'_>> {
        let Self {
            name, api, grain, ..
        } = self;
        let whole = grain.clone().filter(|_| self.whole);
        let route = |api, whole, host| Route {
            cfgs: cfgs(&self.attrs),
            api,
            whole,
            host,
        };
        match (self.kind.names, grain) {
            (Names::Store, Some(grain)) => {
                let store = quote_spanned!(at(grain)=> #krate::reexport::StoreApi<#grain>);
                vec![
                    route(api.to_token_stream(), whole, quote!(#name.grains)),
                    route(store, None, quote!(#name.store)),
                ]
            }
            _ => vec![route(api.to_token_stream(), whole, quote!(#name))],
        }
    }
}

/// One `Route` of the silo. The macro writes it itself, as the compiler blames
/// all of `silo!` for what is wrong in a line of `routes!`.
struct Route<'a> {
    cfgs: Vec<&'a Attribute>,
    api: TokenStream,
    /// The grain whose mailbox it carries, if not that of the interface.
    whole: Option<Type>,
    /// Where the silo holds the host.
    host: TokenStream,
}

impl Route<'_> {
    /// The trait it implements.
    fn header(&self, krate: &Path) -> TokenStream {
        let api = &self.api;
        let krate = placed(krate, at(api));
        quote!(#krate::silo::Route<#api>)
    }

    fn items(&self, krate: &Path) -> TokenStream {
        let Self {
            api, whole, host, ..
        } = self;
        let at = at(api);
        let krate = placed(krate, at);
        let mail = if let Some(grain) = whole {
            quote_spanned! {at=>
                type Mail = <#grain as #krate::reexport::Interfaces>::Mailbox;
                type Implements = <#grain as #krate::reexport::Interfaces>::Implements;

                fn mail(request: Self::Mail) -> Self::Mail {
                    request
                }

                fn unmail(mail: Self::Mail) -> Self::Mail {
                    mail
                }
            }
        } else {
            quote_spanned! {at=>
                type Mail = <#api as #krate::reexport::GrainInterface>::Request;
                type Implements = #krate::reexport::Also<#api, ::core::convert::Infallible>;

                fn mail(
                    request: #krate::reexport::Also<Self::Mail, ::core::convert::Infallible>,
                ) -> Self::Mail {
                    match request {
                        #krate::reexport::Also::Here(request) => request,
                        #krate::reexport::Also::There(never) => match never {},
                    }
                }

                fn unmail(
                    mail: Self::Mail,
                ) -> #krate::reexport::Also<Self::Mail, ::core::convert::Infallible> {
                    #krate::reexport::Also::Here(mail)
                }
            }
        };
        quote_spanned! {at=>
            #mail

            fn host(&self) -> &#krate::host::Host<#api, Self, Self::Mail> {
                &self.#host
            }
        }
    }
}

/// How the silo runs its grains.
enum Threads {
    /// As its binding says.
    Own,
    Local,
    Shared,
}

impl Threads {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let named =
            |word| peek_word(input, word) && !input.peek2(Brace) && !input.peek2(Token![::]);
        let threads = if named("local") {
            Self::Local
        } else if named("shared") {
            Self::Shared
        } else {
            return Ok(Self::Own);
        };
        input.parse::<Ident>()?;
        Ok(threads)
    }

    /// The flavour that was named, if one was.
    fn named(&self, krate: &impl quote::ToTokens) -> Option<TokenStream> {
        match self {
            Self::Own => None,
            Self::Local => Some(quote!(#krate::binding::Local)),
            Self::Shared => Some(quote!(#krate::binding::Shared)),
        }
    }
}

/// What `silo!` takes.
pub(crate) struct Description {
    krate: Path,
    attrs: Vec<Attribute>,
    vis: Visibility,
    name: Ident,
    generics: Generics,
    threads: Threads,
    binding: Type,
    /// What joins it to a cluster, unless it stands alone.
    backend: Option<Type>,
    fields: Vec<Field>,
}

impl Parse for Description {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut attrs = input.call(Attribute::parse_outer)?;
        let mut krate = Krate::silo();
        each(&attrs, "silo", |meta| {
            if krate.parse(&meta)? {
                Ok(())
            } else {
                Err(meta.error("expected `crate = path`"))
            }
        })?;
        attrs.retain(|attr| !attr.path().is_ident("silo"));
        let krate = krate.path().clone();
        let vis = input.parse()?;
        input.parse::<Token![struct]>()?;
        let name: Ident = input.parse()?;
        let mut generics: Generics = input.parse()?;
        if let Some(lifetime) = generics.lifetimes().next() {
            return Err(syn::Error::new(
                lifetime.span(),
                "a silo borrows nothing, so it takes no lifetimes",
            ));
        }
        generics.where_clause = parse_where(input)?;
        if !peek_word(input, "on") {
            return Err(input.error("expected `on` and the silo's binding, such as `on Tokio`"));
        }
        input.parse::<Ident>()?;
        let threads = Threads::parse(input)?;
        let binding = input.parse()?;
        let backend = if input.peek(Token![in]) {
            input.parse::<Token![in]>()?;
            Some(input.parse()?)
        } else {
            None
        };
        let content;
        braced!(content in input);
        let fields = Punctuated::<Field, Token![,]>::parse_terminated(&content)?;
        Ok(Self {
            krate,
            attrs,
            vis,
            name,
            generics,
            threads,
            binding,
            backend,
            fields: fields.into_iter().collect(),
        })
    }
}

/// Whether the next token is `word`, which is no keyword of Rust.
fn peek_word(input: ParseStream<'_>, word: &str) -> bool {
    input
        .fork()
        .parse::<Ident>()
        .is_ok_and(|ident| ident == word)
}

/// A where clause that ends at `on`, also after a comma, where syn would take
/// `on` for one more bounded type.
fn parse_where(input: ParseStream<'_>) -> syn::Result<Option<WhereClause>> {
    if !input.peek(Token![where]) {
        return Ok(None);
    }
    let where_token = input.parse()?;
    let mut predicates = Punctuated::new();
    while !peek_word(input, "on") {
        predicates.push_value(input.parse()?);
        if !input.peek(Token![,]) {
            break;
        }
        predicates.push_punct(input.parse()?);
    }
    Ok(Some(WhereClause {
        where_token,
        predicates,
    }))
}

/// The attributes that decide whether an item is there at all, which all that
/// is written for it needs.
fn cfgs(attrs: &[Attribute]) -> Vec<&Attribute> {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("cfg"))
        .collect()
}

/// Where `tokens` are, for names that resolve as those of the macro do.
fn at(tokens: impl quote::ToTokens) -> Span {
    tokens.span().resolved_at(Span::call_site())
}

/// `krate` at `span`: the compiler blames a path from where it begins.
fn placed(krate: &Path, span: Span) -> TokenStream {
    let tokens = krate.to_token_stream().into_iter().map(|mut token| {
        token.set_span(span.resolved_at(token.span()));
        token
    });
    tokens.collect()
}

/// The field of the description that joins the silo to its cluster.
const CLUSTER: &str = "cluster";

/// What a silo has beside its fields for the cluster it is in: next to nothing
/// when it stands alone.
#[derive(Default)]
struct Joins<'a> {
    /// What it gives as `Silo::Cluster`.
    cluster: TokenStream,
    /// The field of the silo, which holds what joining gave.
    held: TokenStream,
    /// The statement that joins, once the grains are hosted.
    opened: TokenStream,
    filled: TokenStream,
    /// The method of `Silo` that gives its network.
    network: TokenStream,
    /// Those of the links and of the directory.
    routes: Vec<Route<'a>>,
}

impl Joins<'_> {
    /// Standing alone, where `krate` is the path of teatro-silo.
    fn none(krate: &TokenStream) -> Self {
        Self {
            cluster: quote!(#krate::Standalone),
            ..Self::default()
        }
    }

    /// Joining with a value of the type `backend`.
    fn with(backend: &Type, krate: &Path) -> Self {
        let at = at(backend);
        let krate = placed(krate, at);
        let cluster = Ident::new(CLUSTER, Span::call_site());
        let joined = Ident::new(CLUSTER, Span::mixed_site());
        let carries = quote!(<#backend as #krate::cluster::Backend>::Cluster);
        let of = quote! {
            <<#carries as #krate::cluster::Cluster>::Buffer,
             <#carries as #krate::cluster::Cluster>::Peer>
        };
        let route = |api, host| Route {
            cfgs: Vec::new(),
            api,
            whole: None,
            host,
        };
        Self {
            held: quote_spanned!(at=> __joined: #krate::cluster::Joined<Self>,),
            opened: quote_spanned! {at=>
                let #joined = #krate::cluster::Enters::<Self::Silo, Self::Flavor>::enter(
                    self.#cluster,
                    boot,
                );
            },
            filled: quote_spanned!(at=> __joined: #joined,),
            network: quote_spanned! {at=>
                fn network(
                    &self,
                ) -> ::core::option::Option<&#krate::cluster::Network<Self>> {
                    ::core::option::Option::Some(&self.__joined.network)
                }
            },
            routes: vec![
                route(
                    quote_spanned!(at=> #krate::reexport::LinkApi #of),
                    quote!(__joined.links),
                ),
                route(
                    quote_spanned!(at=> #krate::reexport::DirectoryApi #of),
                    quote!(__joined.directory),
                ),
            ],
            cluster: carries,
        }
    }
}

impl Description {
    /// Refuse a second field of one interface, and one called as that of the
    /// cluster is. The compiler refuses an interface named in two ways, as it
    /// alone knows that they are the same.
    fn check(&self) -> syn::Result<()> {
        let taken = self
            .fields
            .iter()
            .find(|field| self.backend.is_some() && field.name.unraw() == CLUSTER);
        let mut errors = taken.map(|field| {
            syn::Error::new(
                field.name.span(),
                "the silo is in a cluster, and `cluster` is the field for what joins it: \
                 give this one another name",
            )
        });
        for (at, field) in self.fields.iter().enumerate() {
            let api = field.api.to_token_stream().to_string();
            let first = self.fields.iter().take(at).find(|first| {
                // Which of the two is there is not known yet.
                let sure = cfgs(&first.attrs).is_empty() && cfgs(&field.attrs).is_empty();
                sure && first.api.to_token_stream().to_string() == api
            });
            let Some(first) = first else { continue };
            let error = syn::Error::new_spanned(
                &field.api,
                format!(
                    "`{}` already serves this interface, and a silo has one field for each",
                    first.name
                ),
            );
            match &mut errors {
                Some(errors) => errors.combine(error),
                None => errors = Some(error),
            }
        }
        errors.map_or(Ok(()), Err)
    }

    pub(crate) fn expand(&self) -> syn::Result<TokenStream> {
        self.check()?;
        let Self {
            krate,
            vis,
            name,
            generics,
            binding,
            backend,
            fields,
            ..
        } = self;
        let (impl_generics, ty_generics, bounds) = generics.split_for_impl();
        let (description, starts) = (self.description(), self.starts());
        let cfgs = cfgs(&self.attrs);
        let silo = format_ident!("{name}Silo", span = Span::call_site());
        let bound = at(binding);
        let on = placed(krate, bound);
        let threads = self.threads.named(krate).unwrap_or_else(
            || quote_spanned!(bound=> <#binding as #on::binding::Threading>::Flavor),
        );
        // Named through the description, so that a binding without `Threading`
        // is not blamed at each mention.
        let flavor = quote_spanned! {bound=>
            <#name #ty_generics as #on::part::Description>::Flavor
        };
        let held = fields.iter().map(|field| field.held(krate));
        let opened = fields.iter().map(|field| field.opened(krate));
        let filled = fields.iter().map(Field::filled);
        let spawner = Route {
            cfgs: Vec::new(),
            api: quote!(#krate::reexport::SpawnApi<<#flavor as #krate::binding::Flavor>::Boxed<()>>),
            whole: None,
            host: quote!(__base.spawner),
        };
        let Joins {
            cluster,
            held: joined_held,
            opened: joins,
            filled: joined,
            network,
            routes: joined_routes,
        } = backend
            .as_ref()
            .map_or_else(|| Joins::none(&on), |backend| Joins::with(backend, krate));
        let routes = core::iter::once(spawner)
            .chain(joined_routes)
            .chain(fields.iter().flat_map(|field| field.routes(krate)))
            .map(|route| {
                let (header, items) = (route.header(krate), route.items(krate));
                let cfgs = &route.cfgs;
                quote_spanned! {at(&route.api)=>
                    #(#cfgs)*
                    impl #impl_generics #header for #silo #ty_generics #bounds {
                        #items
                    }
                }
            });
        let tasks = self.tasks(&silo, &flavor);
        // What is wrong with none of the fields is wrong with the binding.
        Ok(quote_spanned! {bound=>
            #description

            #(#cfgs)*
            const _: () = {
                #vis struct #silo #generics #bounds {
                    __base: #on::part::Base<Self, #flavor>,
                    #joined_held
                    #(#held,)*
                }

                impl #impl_generics #on::silo::Silo for #silo #ty_generics #bounds {
                    type Binding = #binding;
                    type Flavor = #flavor;
                    type Cluster = #cluster;

                    fn binding(&self) -> &Self::Binding {
                        &self.__base.binding
                    }

                    fn config(&self) -> &#on::silo::SiloConfig {
                        &self.__base.config
                    }

                    #network
                }

                #(#routes)*

                #tasks

                impl #impl_generics #on::part::Description for #name #ty_generics #bounds {
                    type Flavor = #threads;
                    type Silo = #silo #ty_generics;

                    fn open(
                        self,
                        base: #on::part::Base<Self::Silo, Self::Flavor>,
                        boot: &mut #on::lifecycle::Boot<Self::Silo>,
                    ) -> Self::Silo {
                        #(#opened)*
                        #joins
                        #silo {
                            __base: base,
                            #joined
                            #(#filled,)*
                        }
                    }
                }

                #starts
            };
        })
    }

    /// What makes the tasks of the grains on `silo`, whose flavor is `flavor`.
    fn tasks(&self, silo: &Ident, flavor: &TokenStream) -> TokenStream {
        let (impl_generics, ty_generics, bounds) = self.generics.split_for_impl();
        let tasks = self.fields.iter().map(|field| {
            field.tasks(&self.krate, flavor, |made, task| {
                quote_spanned! {field.blamed()=>
                    impl #impl_generics #made for #silo #ty_generics #bounds {
                        #task
                    }
                }
            })
        });
        quote!(#(#tasks)*)
    }

    /// The methods that start the silo.
    fn starts(&self) -> TokenStream {
        let Self {
            krate,
            vis,
            name,
            generics,
            binding,
            ..
        } = self;
        let (impl_generics, ty_generics, bounds) = generics.split_for_impl();
        let bound = at(binding);
        let on = placed(krate, bound);
        quote_spanned! {bound=>
            impl #impl_generics #name #ty_generics #bounds {
                /// Start the silo on `binding`, with the default settings.
                ///
                /// # Errors
                ///
                /// What `Boot::start` of `teatro_silo` refuses.
                #vis fn start(
                    self,
                    binding: #binding,
                ) -> ::core::result::Result<
                    #on::lifecycle::Running<#on::part::SiloOf<Self>>,
                    #on::lifecycle::NotStarted,
                > {
                    self.start_with(binding, ::core::default::Default::default())
                }

                /// Start the silo on `binding`, with the settings of `config`.
                ///
                /// # Errors
                ///
                /// What `Boot::start` of `teatro_silo` refuses.
                #vis fn start_with(
                    self,
                    binding: #binding,
                    config: #on::part::StartConfig,
                ) -> ::core::result::Result<
                    #on::lifecycle::Running<#on::part::SiloOf<Self>>,
                    #on::lifecycle::NotStarted,
                > {
                    #on::part::start(self, binding, config)
                }
            }
        }
    }

    /// The struct the user fills in.
    fn description(&self) -> TokenStream {
        let Self {
            krate,
            attrs,
            vis,
            name,
            generics,
            ..
        } = self;
        let bounds = &generics.where_clause;
        let params: Vec<_> = generics.type_params().map(|param| &param.ident).collect();
        let cluster = self.backend.as_ref().map(|backend| {
            let name = Ident::new(CLUSTER, Span::call_site());
            quote! {
                /// What joins the silo to its cluster.
                #vis #name: #backend,
            }
        });
        let fields = self.fields.iter().map(|field| {
            let Field { attrs, name, .. } = field;
            let part = field.part(krate);
            // A type parameter of a struct must appear in it, and no part
            // names the binding.
            let part = if params.is_empty() {
                part
            } else {
                quote! {
                    <#part as #krate::part::Within<
                        (#(::core::marker::PhantomData<#params>,)*)
                    >>::Part
                }
            };
            quote!(#(#attrs)* #vis #name: #part)
        });
        quote! {
            #(#attrs)*
            #vis struct #name #generics #bounds {
                #(#fields,)*
                #cluster
            }
        }
    }
}
