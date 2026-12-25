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
use syn::Index;
use syn::Path;
use syn::Token;
use syn::Type;
use syn::Visibility;
use syn::WhereClause;
use syn::braced;
use syn::bracketed;
use syn::ext::IdentExt as _;
use syn::parse::Parse;
use syn::parse::ParseStream;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned as _;
use syn::token::Brace;

use crate::args::Krate;
use crate::args::each;

/// What a field may be. The rest of the macro knows no kind by its word.
struct Kind {
    /// The word after the colon.
    word: &'static str,
    /// The part of `teatro_silo::part` that opens it unless `by` names one. A
    /// kind without one needs `by`.
    part: Option<&'static str>,
    /// The job of `teatro_silo::part` that runs its grain. A kind without one
    /// has no grain of the user's, or does not say how it runs.
    job: Option<&'static str>,
    /// What it names beside the interface.
    names: Names,
}

/// What a field names, which decides what it holds and which interfaces it
/// serves.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Names {
    /// An interface and a grain, which its part takes as its parameter.
    Grain,
    /// The same, for a grain that serves its own interface alone.
    Alone,
    /// An interface, a grain and where it is stored, the last two parameters of
    /// its part. Its field holds the hosts of both, and the grain's store is
    /// routed too.
    Store,
    /// An interface alone, which its part takes. It may name the grain that
    /// other silos host.
    Nothing,
    /// An interface, and the grain that the part after `by` hosts, if it hosts
    /// one.
    Hosted,
    /// A topic, who subscribes to it and where they are stored.
    Topic,
    /// A topic, the grain that publishes to its source, who subscribes to it
    /// and where they are stored.
    Source,
    /// The interface of the grains reminded, and where that is stored.
    Reminders,
    /// Nothing: the clock is that of the silo's flavour.
    Clock,
    /// The codec of what it keeps, unless the silo has a cluster with one. No
    /// interface leads to the channel, only `through`.
    Channel,
    /// Nothing: there is one pool for work that holds its thread.
    Blocking,
    /// Nothing: its part hears of the messages given up.
    Undelivered,
    /// The type after `in`, whose value keeps the distributed traces. It is no
    /// part: the silo holds it as it is.
    Traces,
}

impl Names {
    /// Whether an interface or a topic comes first.
    const fn subject(self) -> bool {
        !matches!(
            self,
            Self::Clock | Self::Channel | Self::Blocking | Self::Undelivered | Self::Traces
        )
    }

    /// Whether a grain must follow, after `=>`.
    const fn grain(self) -> bool {
        matches!(self, Self::Grain | Self::Alone | Self::Store | Self::Source)
    }

    /// Whether others send to the interface it names, so that `as` and
    /// `through` say something of it.
    const fn addressed(self) -> bool {
        matches!(
            self,
            Self::Grain | Self::Alone | Self::Store | Self::Nothing | Self::Hosted
        )
    }

    /// Whether `by` may name the part. A clock of one's own serves the same
    /// interface as that of the silo.
    const fn replaceable(self) -> bool {
        matches!(
            self,
            Self::Grain | Self::Alone | Self::Store | Self::Hosted | Self::Clock
        )
    }

    /// Whether it lists subscribers.
    const fn topic(self) -> bool {
        matches!(self, Self::Topic | Self::Source)
    }

    /// Whether it names a store.
    const fn store(self) -> bool {
        matches!(
            self,
            Self::Store | Self::Topic | Self::Source | Self::Reminders
        )
    }

    /// What a field does that a silo has once for each interface or topic, or
    /// once at all.
    const fn role(self) -> &'static str {
        match self {
            Self::Grain | Self::Alone | Self::Store | Self::Nothing | Self::Hosted => {
                "serves this interface"
            }
            Self::Topic | Self::Source => "serves this topic",
            Self::Reminders => "keeps the reminders of this interface",
            Self::Clock => "is the clock",
            Self::Channel => "is the persistent channel",
            Self::Blocking => "runs the work that holds its thread",
            Self::Undelivered => "hears of what is not delivered",
            Self::Traces => "keeps the distributed traces",
        }
    }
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
    Kind::new("topic", Some("Topic"), None, Names::Topic),
    Kind::new("sourced", Some("Sourced"), Some("PinnedJob"), Names::Source),
    Kind::new("reminders", Some("Reminders"), None, Names::Reminders),
    Kind::new("clock", Some("Clock"), None, Names::Clock),
    Kind::new("channel", Some("Channel"), None, Names::Channel),
    Kind::new("blocking", Some("Blocking"), None, Names::Blocking),
    Kind::new("undelivered", Some("Undelivered"), None, Names::Undelivered),
    Kind::new("traces", None, None, Names::Traces),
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

    /// The kind that `word` names.
    fn named(word: &Ident) -> syn::Result<&'static Self> {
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

impl Filled {
    /// What a field of `kind` says of its part after everything else but
    /// `through` and `over`. A field that is `stored` names a store, which only
    /// the part of its kind takes. A `traces` field is filled with the type
    /// after `in` itself.
    fn parse(input: ParseStream<'_>, kind: &Kind, stored: Option<&Type>) -> syn::Result<Self> {
        let names = kind.names;
        if peek_word(input, "by") {
            let by: Ident = input.parse()?;
            if !names.replaceable() {
                let instead = if names == Names::Nothing {
                    "hosts nothing: write `hosted` to name a part"
                } else if names == Names::Traces {
                    "names its type after `in`: write `traces in MyTraces`"
                } else {
                    "has a part of its own, and takes no other"
                };
                return Err(syn::Error::new(
                    by.span(),
                    format!("a `{}` field {instead}", kind.word),
                ));
            }
            if stored.is_some() {
                return Err(syn::Error::new(
                    by.span(),
                    "the part after `by` brings its own store: leave `in` out",
                ));
            }
            return Ok(Self::By(input.parse()?));
        }
        if names == Names::Traces {
            let held = stored.map(|held| Self::By(Box::new(held.clone())));
            return held.ok_or_else(|| {
                input.error(
                    "expected `in` and the type that keeps the traces, such as `in MyTraces`",
                )
            });
        }
        if names.store() && stored.is_none() {
            return Err(input
                .error("expected `in` and where the grain is stored, such as `in MemoryStores`"));
        }
        kind.part.map(Self::Own).ok_or_else(|| {
            input.error("expected `by` and the part that fills the field, such as `by MyPart`")
        })
    }
}

/// `Api with Message`, one type of subscriber to a topic.
struct Subscriber {
    api: Type,
    /// The message it receives items as.
    message: Type,
}

impl Parse for Subscriber {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let api = input.parse()?;
        if !peek_word(input, "with") {
            return Err(input.error(
                "expected `with` and the message that brings an item, such as `with Heard`",
            ));
        }
        input.parse::<Ident>()?;
        let message = input.parse()?;
        Ok(Self { api, message })
    }
}

/// What the code written for a field names beside it.
struct Scope<'a> {
    krate: &'a Path,
    /// The silo, with its parameters.
    silo: TokenStream,
    /// The flavour of its grains.
    flavor: TokenStream,
    /// A cluster with the same peers, whose codec may be another.
    cluster: TokenStream,
}

/// `name: kind Api => Grain to [Api with Message] in Store on local by Part
/// through field over field`, each clause where its kind takes it, and the last
/// two in either order.
struct Field {
    attrs: Vec<Attribute>,
    name: Ident,
    kind: &'static Kind,
    /// The word that named the kind.
    word: Ident,
    /// The interface or the topic, if its kind names one.
    subject: Option<Type>,
    grain: Option<Type>,
    /// Whether the mailbox is that of all interfaces of the grain.
    whole: bool,
    subscribers: Vec<Subscriber>,
    /// Where it is stored; the codec of a channel.
    store: Option<Type>,
    /// How its grain runs, if not as the silo's others do.
    threads: Threads,
    part: Filled,
    /// The field with the channel for its one-way messages.
    through: Option<Ident>,
    /// The field with the link that finds its grains by name.
    over: Option<Ident>,
}

impl Parse for Field {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let attrs = input.call(Attribute::parse_outer)?;
        let name: Ident = input.parse()?;
        input.parse::<Token![:]>()?;
        let word = input.call(Ident::parse_any)?;
        let kind = Kind::named(&word)?;
        let names = kind.names;
        let subject = names.subject().then(|| input.parse()).transpose()?;
        let whole = names.addressed() && input.peek(Token![as]);
        let grain: Option<Type> = if whole {
            let whole: Token![as] = input.parse()?;
            if names == Names::Alone {
                return Err(syn::Error::new(
                    whole.span,
                    format!(
                        "a `{}` grain serves its own interface alone: write `=>`",
                        kind.word
                    ),
                ));
            }
            Some(input.parse()?)
        } else if names.grain() || names == Names::Hosted && input.peek(Token![=>]) {
            input.parse::<Token![=>]>()?;
            Some(input.parse()?)
        } else {
            None
        };
        let subscribers = if names.topic() && peek_word(input, "to") {
            input.parse::<Ident>()?;
            let listed;
            bracketed!(listed in input);
            let listed = Punctuated::<Subscriber, Token![,]>::parse_terminated(&listed)?;
            listed.into_iter().collect()
        } else {
            Vec::new()
        };
        let store = input.peek(Token![in]).then(|| {
            let within: Token![in] = input.parse()?;
            if names.store() || matches!(names, Names::Channel | Names::Traces) {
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
            let on: Ident = input.parse()?;
            if !names.addressed() {
                return Err(syn::Error::new(
                    on.span(),
                    format!(
                        "a `{}` field runs as the silo does: leave `on` out",
                        kind.word
                    ),
                ));
            }
            if !peek_word(input, "local") {
                return Err(input.error("expected `local`"));
            }
            input.parse::<Ident>()?;
            Threads::Local
        } else {
            Threads::Own
        };
        let part = Filled::parse(input, kind, store.as_ref())?;
        let (through, over) = Self::links(input, kind)?;
        Ok(Self {
            attrs,
            name,
            kind,
            word,
            subject,
            grain,
            whole,
            subscribers,
            store,
            threads,
            part,
            through,
            over,
        })
    }
}

impl Field {
    /// The fields named after `through` and `over`, in either order.
    fn links(input: ParseStream<'_>, kind: &Kind) -> syn::Result<(Option<Ident>, Option<Ident>)> {
        let (mut through, mut over) = (None, None);
        loop {
            if through.is_none() && peek_word(input, "through") {
                let word: Ident = input.parse()?;
                if !kind.names.addressed() {
                    return Err(syn::Error::new(
                        word.span(),
                        format!(
                            "nothing sent to a `{}` field goes through a channel",
                            kind.word
                        ),
                    ));
                }
                through = Some(input.parse()?);
            } else if over.is_none() && peek_word(input, "over") {
                let word: Ident = input.parse()?;
                // `stored` and `virtual`, whose grains are activated one for
                // each key, and `remote` and `hosted`, which send to them.
                let sends = matches!(kind.names, Names::Nothing | Names::Hosted);
                if !sends && kind.job != Some("VirtualJob") {
                    return Err(syn::Error::new(
                        word.span(),
                        format!(
                            "a `{}` field goes over no grain link: \
                             only `stored`, `virtual`, `remote` and `hosted` ones do",
                            kind.word
                        ),
                    ));
                }
                over = Some(input.parse()?);
            } else {
                return Ok((through, over));
            }
        }
    }

    /// The type of the field's value, in a silo whose grains are of `flavor`
    /// and whose peers are those of `cluster`.
    fn part(&self, krate: &Path, cluster: &TokenStream, flavor: &TokenStream) -> TokenStream {
        let part = match &self.part {
            Filled::Own(part) => Ident::new(part, at(&self.name)),
            Filled::By(part) => return part.to_token_stream(),
        };
        let names = self.kind.names;
        // A part that takes the grain knows its interface. The grain of a
        // source does not tell its topic.
        let subject = self
            .subject
            .as_ref()
            .filter(|_| !names.grain() || names == Names::Source);
        // One that only names the grain of other silos hosts none.
        let grain = self.grain.as_ref().filter(|_| names.grain());
        let subscribers = names.topic().then(|| {
            self.subscribers.iter().rfold(quote!(()), |rest, each| {
                let Subscriber { api, message } = each;
                quote!((#krate::part::Subscriber<#api, #message>, #rest))
            })
        });
        let takes = [subject, grain, self.store.as_ref()].into_iter().flatten();
        let takes = takes
            .map(quote::ToTokens::to_token_stream)
            .chain(subscribers)
            .chain((names == Names::Undelivered).then(|| quote!(#cluster, #flavor)));
        quote!(#krate::part::#part<#(#takes),*>)
    }

    /// The grain that its part must host on this silo: `()` if it hosts none,
    /// as other silos host the one that a `remote` field names. A field that
    /// serves no interface of the user's leaves it to its part, `_`.
    fn hosts(&self) -> TokenStream {
        let at = self.blamed();
        match (&self.grain, self.kind.names) {
            (_, names) if !names.addressed() => quote_spanned!(at=> _),
            (None, _) | (_, Names::Nothing) => quote_spanned!(at=> ()),
            (Some(grain), _) => grain.to_token_stream(),
        }
    }

    /// The field of the silo, which holds what the part hosted.
    fn held(&self, scope: &Scope<'_>) -> TokenStream {
        let Self {
            name,
            subject,
            grain,
            ..
        } = self;
        let cfgs = cfgs(&self.attrs);
        let at = self.blamed();
        let krate = placed(scope.krate, at);
        let hosted = match self.kind.names {
            Names::Grain | Names::Alone | Names::Nothing | Names::Hosted => {
                quote!(#krate::host::Host<#subject, Self, #krate::host::Mail<#subject, Self>>)
            }
            Names::Store => quote!(#krate::host::Stored<#grain, Self>),
            Names::Topic => self.with_subscribers(
                scope.krate,
                &quote!(#krate::topic::TopicHosts<#subject, Self>),
            ),
            Names::Source => self.with_subscribers(
                scope.krate,
                &quote!(#krate::topic::SourcedHosts<#subject, Self>),
            ),
            Names::Reminders => quote!(#krate::reminder::ReminderHosts<#subject, Self>),
            Names::Clock => {
                let flavor = &scope.flavor;
                quote!(#krate::host::Host<#krate::clock::ClockApi<#flavor>, Self>)
            }
            Names::Channel => {
                let codec = self
                    .store
                    .as_ref()
                    .map_or_else(|| quote!(()), quote::ToTokens::to_token_stream);
                quote!((#krate::host::Host<#krate::channel::ChannelApi<Self>, Self>, #codec))
            }
            Names::Blocking => {
                quote!(#krate::host::Host<#krate::reexport::BlockingApi, Self>)
            }
            Names::Undelivered => {
                let Scope {
                    cluster, flavor, ..
                } = scope;
                quote!(#krate::part::Undelivered<#cluster, #flavor>)
            }
            Names::Traces => self.store.to_token_stream(),
        };
        quote_spanned!(at=> #(#cfgs)* #name: #hosted)
    }

    /// The hosts of a topic, `topic`, and of its subscribers, as the builder of
    /// the topic returns them: the former alone without the latter.
    fn with_subscribers(&self, krate: &Path, topic: &TokenStream) -> TokenStream {
        if self.subscribers.is_empty() {
            return topic.clone();
        }
        let subscribers = self.subscribers.iter().map(|subscriber| {
            let grain = self.subscribers_grain(krate, subscriber);
            let krate = placed(krate, at(&subscriber.api));
            quote!(#krate::host::Stored<#grain, Self>)
        });
        quote!((#topic, #(#subscribers),*))
    }

    /// The grain that keeps the subscribers of the type `subscriber`.
    fn subscribers_grain(&self, krate: &Path, subscriber: &Subscriber) -> TokenStream {
        let Subscriber { api, message } = subscriber;
        let topic = &self.subject;
        let at = at(api);
        let krate = placed(krate, at);
        let sourced = (self.kind.names == Names::Source).then(|| quote!(, #krate::topic::Sourced));
        quote_spanned!(at=> #krate::topic::Subscribers<#topic, #api, #message #sourced>)
    }

    /// The statement that opens its part: one of its own, for the compiler to
    /// blame the grain and not the silo when it can't be hosted.
    fn opened(&self, krate: &Path) -> TokenStream {
        let (cfgs, name, local) = (cfgs(&self.attrs), &self.name, self.local());
        let at = self.blamed();
        if self.kind.names == Names::Traces {
            return quote_spanned!(at=> #(#cfgs)* let #local = self.#name;);
        }
        let krate = placed(krate, at);
        let hosts = self.hosts();
        let flavor = self
            .threads
            .named(&krate)
            .unwrap_or_else(|| quote!(Self::Flavor));
        quote_spanned! {at=>
            #(#cfgs)*
            let #local = #krate::part::open::<Self::Silo, #flavor, #hosts, _>(self.#name, boot);
        }
    }

    /// The tasks that the silo makes for what it hosts: those of the user's
    /// grain, and of the stores it names. The other grains of a topic or of
    /// reminders are of teatro-silo, which makes their tasks itself.
    fn tasks(&self, scope: &Scope<'_>) -> Vec<Task<'_>> {
        let at = self.blamed();
        let krate = placed(scope.krate, at);
        let mut tasks = Vec::new();
        if let (Some(job), Some(grain)) = (self.kind.job, &self.grain) {
            let job = Ident::new(job, at);
            tasks.push(self.task(scope, at, quote!(#krate::part::#job<#grain, Self>)));
        }
        let Some(store) = &self.store else {
            return tasks;
        };
        let subject = &self.subject;
        let stored = |at, kept: TokenStream| {
            let krate = placed(scope.krate, at);
            self.task(
                scope,
                at,
                quote!(#krate::part::StoreJob<#kept, #store, Self>),
            )
        };
        match self.kind.names {
            Names::Store => tasks.push(stored(at, self.grain.to_token_stream())),
            Names::Topic => tasks.push(stored(at, quote!(#krate::topic::Stream<#subject>))),
            Names::Reminders => {
                let tables = self.tables(scope);
                let scanner = quote!(#krate::part::ScannerJob<#tables, #store, Self>);
                tasks.extend([stored(at, tables), self.task(scope, at, scanner)]);
            }
            Names::Grain
            | Names::Alone
            | Names::Nothing
            | Names::Hosted
            | Names::Source
            | Names::Clock
            | Names::Channel
            | Names::Blocking
            | Names::Undelivered
            | Names::Traces => {}
        }
        if self.kind.names.topic() {
            tasks.extend(self.subscribers.iter().map(|subscriber| {
                let kept = self.subscribers_grain(scope.krate, subscriber);
                stored(self::at(&subscriber.api), kept)
            }));
        }
        tasks
    }

    /// The task of `job`, under the attributes of the field. What is wrong with
    /// it is shown `at`.
    fn task(&self, scope: &Scope<'_>, at: Span, job: TokenStream) -> Task<'_> {
        let krate = placed(scope.krate, at);
        Task {
            cfgs: cfgs(&self.attrs),
            at,
            job,
            flavor: self
                .threads
                .named(&krate)
                .unwrap_or_else(|| scope.flavor.clone()),
        }
    }

    /// The grain that keeps the reminders of an interface. It holds what the
    /// silo's route of that interface takes.
    fn tables(&self, scope: &Scope<'_>) -> TokenStream {
        let (at, of) = (self.blamed(), self.reminded(scope));
        let krate = placed(scope.krate, at);
        quote_spanned!(at=> #krate::reminder::Reminders<#of>)
    }

    /// The interface whose grains are reminded, and what its reminders hold.
    fn reminded(&self, scope: &Scope<'_>) -> TokenStream {
        let (at, subject, silo) = (self.blamed(), &self.subject, &scope.silo);
        let krate = placed(scope.krate, at);
        quote_spanned!(at=> #subject, <#silo as #krate::silo::Route<#subject>>::Mail)
    }

    /// The field of the silo's value, once its part is open.
    fn filled(&self) -> TokenStream {
        let (cfgs, name, local) = (cfgs(&self.attrs), &self.name, self.local());
        quote_spanned!(at(name)=> #(#cfgs)* #name: #local)
    }

    /// Where the compiler shows what is wrong with what it hosts.
    fn blamed(&self) -> Span {
        let named = self.grain.as_ref().or(self.subject.as_ref());
        named.map_or_else(|| at(&self.word), at)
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
    fn routes(&self, scope: &Scope<'_>) -> Vec<Route<'_>> {
        let Self {
            name,
            subject,
            grain,
            ..
        } = self;
        let at = subject.as_ref().map_or_else(|| at(&self.word), at);
        let krate = placed(scope.krate, at);
        let route = |api, host| self.route(api, host);
        let addressed = |host| Route {
            whole: grain.clone().filter(|_| self.whole),
            through: self.through.as_ref(),
            over: self.over.as_ref(),
            ..route(subject.to_token_stream(), host)
        };
        match self.kind.names {
            Names::Grain | Names::Alone | Names::Nothing | Names::Hosted => {
                vec![addressed(quote!(#name))]
            }
            Names::Store => {
                let at = self.blamed();
                let krate = placed(scope.krate, at);
                vec![
                    addressed(quote!(#name.grains)),
                    route(
                        quote_spanned!(at=> #krate::reexport::StoreApi<#grain>),
                        quote!(#name.store),
                    ),
                ]
            }
            Names::Topic | Names::Source => self.topic_routes(scope),
            Names::Reminders => self.reminder_routes(scope),
            Names::Clock => {
                let flavor = &scope.flavor;
                let clock = quote_spanned!(at=> #krate::clock::ClockApi<#flavor>);
                vec![route(clock, quote!(#name))]
            }
            Names::Blocking => {
                let pool = quote_spanned!(at=> #krate::reexport::BlockingApi);
                vec![route(pool, quote!(#name))]
            }
            Names::Channel | Names::Undelivered | Names::Traces => Vec::new(),
        }
    }

    /// The routes of a topic, or of one with a source, and of its subscribers.
    fn topic_routes(&self, scope: &Scope<'_>) -> Vec<Route<'_>> {
        let Self { name, subject, .. } = self;
        let at = subject.as_ref().map_or_else(|| at(&self.word), at);
        let krate = placed(scope.krate, at);
        let route = |api, host| self.route(api, host);
        // Alone it is no tuple: see `with_subscribers`.
        let hosts = if self.subscribers.is_empty() {
            quote!(#name)
        } else {
            quote!(#name.0)
        };
        let mut routes = vec![route(
            quote_spanned!(at=> #krate::reexport::TopicApi<#subject>),
            quote!(#hosts.publisher),
        )];
        if self.kind.names == Names::Topic {
            routes.extend([
                route(
                    quote_spanned!(at=> #krate::reexport::StreamApi<#subject>),
                    quote!(#hosts.streams.grains),
                ),
                route(
                    quote_spanned! {at=>
                        #krate::reexport::StoreApi<#krate::topic::Stream<#subject>>
                    },
                    quote!(#hosts.streams.store),
                ),
                route(
                    quote_spanned!(at=> #krate::topic::FanoutApi<#subject>),
                    quote!(#hosts.fanout),
                ),
            ]);
        }
        for (before, subscriber) in self.subscribers.iter().enumerate() {
            let Subscriber { api, message } = subscriber;
            let kept = self.subscribers_grain(scope.krate, subscriber);
            let at = self::at(api);
            let krate = placed(scope.krate, at);
            let hosts = Index::from(before + 1);
            routes.extend([
                route(
                    quote_spanned! {at=>
                        #krate::reexport::SubscribersApi<#subject, #api, #message>
                    },
                    quote!(#name.#hosts.grains),
                ),
                route(
                    quote_spanned!(at=> #krate::reexport::StoreApi<#kept>),
                    quote!(#name.#hosts.store),
                ),
            ]);
        }
        routes
    }

    /// The routes of the reminders of an interface.
    fn reminder_routes(&self, scope: &Scope<'_>) -> Vec<Route<'_>> {
        let Self { name, subject, .. } = self;
        let at = subject.as_ref().map_or_else(|| at(&self.word), at);
        let krate = placed(scope.krate, at);
        let route = |api, host| self.route(api, host);
        let (of, tables) = (self.reminded(scope), self.tables(scope));
        vec![
            route(
                quote_spanned!(at=> #krate::reexport::SetReminderApi<#of>),
                quote!(#name.front),
            ),
            route(
                quote_spanned!(at=> #krate::reminder::RemindersApi<#of>),
                quote!(#name.reminders.grains),
            ),
            route(
                quote_spanned!(at=> #krate::reexport::StoreApi<#tables>),
                quote!(#name.reminders.store),
            ),
            route(
                quote_spanned!(at=> #krate::reexport::ScanApi<#tables>),
                quote!(#name.scanner),
            ),
            route(
                quote_spanned!(at=> #krate::reminder::LookoutApi<#of>),
                quote!(#name.lookout),
            ),
        ]
    }

    /// The route of `api` to `host`, under the attributes of the field.
    fn route(&self, api: TokenStream, host: TokenStream) -> Route<'_> {
        Route {
            cfgs: cfgs(&self.attrs),
            api,
            whole: None,
            through: None,
            over: None,
            host,
        }
    }

    /// The methods of the silo that it becomes, if it is any.
    fn hook(&self, scope: &Scope<'_>) -> Option<TokenStream> {
        let (cfgs, name) = (cfgs(&self.attrs), &self.name);
        let at = self.blamed();
        let krate = placed(scope.krate, at);
        match (self.kind.names, &self.store) {
            (Names::Undelivered, _) => Some(quote_spanned! {at=>
                #(#cfgs)*
                fn undelivered(
                    silo: &#krate::silo::SiloHandle<Self>,
                    lost: &#krate::Undeliverable<#krate::cluster::PeerOf<Self>>,
                ) {
                    silo.#name.hear(lost);
                }
            }),
            (Names::Channel, Some(_)) => Some(quote_spanned! {at=>
                #(#cfgs)*
                fn codec(&self) -> ::core::option::Option<&#krate::cluster::CodecOf<Self>> {
                    ::core::option::Option::Some(&self.#name.1)
                }
            }),
            (Names::Traces, _) => Some(quote_spanned! {at=>
                #(#cfgs)*
                fn trace_context(
                    &self,
                    span: &#krate::reexport::Span,
                ) -> ::core::option::Option<#krate::reexport::TraceContext> {
                    #krate::part::Traces::context(&self.#name, span)
                }

                #(#cfgs)*
                fn continue_trace(
                    &self,
                    span: &#krate::reexport::Span,
                    sender: #krate::reexport::TraceContext,
                ) {
                    #krate::part::Traces::adopt(&self.#name, span, sender);
                }
            }),
            _ => None,
        }
    }

    /// What it does and for whom, which no second field of a silo may do.
    fn role(&self) -> (&'static str, String) {
        let subject = self.subject.to_token_stream().to_string();
        (self.kind.names.role(), subject)
    }

    /// An error that points at what it names.
    fn error(&self, message: impl core::fmt::Display) -> syn::Error {
        match &self.subject {
            Some(subject) => syn::Error::new_spanned(subject, message),
            None => syn::Error::new(self.word.span(), message),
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
    /// The field with the channel for its one-way messages.
    through: Option<&'a Ident>,
    /// The field with the link that finds its grains by name.
    over: Option<&'a Ident>,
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
            api,
            whole,
            through,
            over,
            host,
            ..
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
        let channel = through.map(|field| {
            let at = self::at(field);
            quote_spanned! {at=>
                fn channel(
                    &self,
                ) -> ::core::option::Option<#krate::Through<'_, #api, Self>> {
                    ::core::option::Option::Some(self.#field.0.through())
                }
            }
        });
        let grain_link = over.map(|field| {
            let at = self::at(field);
            quote_spanned! {at=>
                fn grain_link(
                    &self,
                ) -> ::core::option::Option<&#krate::cluster::GrainLinks<Self>> {
                    ::core::option::Option::Some(#krate::cluster::over::<#api, _>(&self.#field))
                }
            }
        });
        quote_spanned! {at=>
            #mail

            fn host(&self) -> &#krate::host::Host<#api, Self, Self::Mail> {
                &self.#host
            }

            #channel

            #grain_link
        }
    }
}

/// A task that the silo makes of a job. Here the grain and the silo are known,
/// so the compiler sees whether the future is `Send`.
struct Task<'a> {
    cfgs: Vec<&'a Attribute>,
    /// Where the compiler shows what is wrong with it.
    at: Span,
    /// The type of the job.
    job: TokenStream,
    flavor: TokenStream,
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

/// What a silo has beside its fields for the cluster it is in: nothing when it
/// stands alone.
#[derive(Default)]
struct Joins<'a> {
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
    /// Joining the cluster `carries` with a value of the type `backend`.
    fn with(backend: &Type, carries: &TokenStream, krate: &Path) -> Self {
        let at = at(backend);
        let krate = placed(krate, at);
        let cluster = Ident::new(CLUSTER, Span::call_site());
        let joined = Ident::new(CLUSTER, Span::mixed_site());
        let of = quote! {
            <<#carries as #krate::cluster::Cluster>::Buffer,
             <#carries as #krate::cluster::Cluster>::Peer>
        };
        let route = |api, host| Route {
            cfgs: Vec::new(),
            api,
            whole: None,
            through: None,
            over: None,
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
        }
    }
}

impl Description {
    /// Refuse a second field for the same, one that needs another which is not
    /// there, and one that does not fit the cluster or its absence. The
    /// compiler refuses two for one interface that is named in two ways, as it
    /// alone knows that they are the same.
    fn check(&self) -> syn::Result<()> {
        let errors = self.fields.iter().enumerate().flat_map(|(at, field)| {
            let before = self.fields.iter().take(at);
            [
                self.called_cluster(field),
                Self::repeated(field, before),
                self.without_clock(field),
                self.without_channel(field),
                self.without_grain_link(field),
                self.codec_misplaced(field),
            ]
        });
        let errors = errors.flatten().reduce(|mut errors, error| {
            errors.combine(error);
            errors
        });
        errors.map_or(Ok(()), Err)
    }

    /// Whether the silo has a field of the kind that names `names`, called
    /// `name` if given. It may have an attribute that takes it away, which the
    /// compiler then tells.
    fn has(&self, names: Names, name: Option<&Ident>) -> bool {
        self.fields
            .iter()
            .filter(|field| field.kind.names == names)
            .any(|field| name.is_none_or(|name| field.name.unraw() == name.unraw()))
    }

    /// That `field` is called as that of the cluster is.
    fn called_cluster(&self, field: &Field) -> Option<syn::Error> {
        let taken = self.backend.is_some() && field.name.unraw() == CLUSTER;
        taken.then(|| {
            syn::Error::new(
                field.name.span(),
                "the silo is in a cluster, and `cluster` is the field for what joins it: \
                 give this one another name",
            )
        })
    }

    /// That one of the fields `before` does what `field` does.
    fn repeated<'a>(
        field: &Field,
        mut before: impl Iterator<Item = &'a Field>,
    ) -> Option<syn::Error> {
        let role = field.role();
        let first = before.find(|first| {
            // Which of the two is there is not known yet.
            let sure = cfgs(&first.attrs).is_empty() && cfgs(&field.attrs).is_empty();
            sure && first.role() == role
        })?;
        Some(field.error(format!(
            "`{}` already {}, and a silo has one field for each",
            first.name, role.0
        )))
    }

    /// That `field` keeps reminders, which nothing wakes.
    fn without_clock(&self, field: &Field) -> Option<syn::Error> {
        let missing = field.kind.names == Names::Reminders && !self.has(Names::Clock, None);
        missing.then(|| {
            field.error(
                "reminders wait on the clock of the silo: give it the field `clock: clock`, \
                 or `clock: clock by` a part that hosts your own",
            )
        })
    }

    /// That `field` goes through a channel which is none.
    fn without_channel(&self, field: &Field) -> Option<syn::Error> {
        let through = field.through.as_ref()?;
        let missing = !self.has(Names::Channel, Some(through));
        missing.then(|| {
            let (channel, codec) = if self.backend.is_some() {
                ("channel", "")
            } else {
                ("channel in Postcard", ", with the codec of your choice")
            };
            syn::Error::new(
                through.span(),
                format!(
                    "the silo has no channel `{through}`: \
                     give it the field `{through}: {channel}`{codec}"
                ),
            )
        })
    }

    /// That `field` goes over a grain link which no field holds.
    fn without_grain_link(&self, field: &Field) -> Option<syn::Error> {
        let over = field.over.as_ref()?;
        let mut names = self.fields.iter().map(|field| field.name.unraw());
        let missing = !names.any(|name| name == over.unraw());
        missing.then(|| {
            syn::Error::new(
                over.span(),
                format!(
                    "the silo has no grain link `{over}`: give it the field \
                     `{over}: pinned GrainLinkApi<Buffer, Peer> => MyLink`"
                ),
            )
        })
    }

    /// That `field` is a channel which does not say how it encodes what it
    /// keeps, in a silo that stands alone, or which says it in one of a
    /// cluster: other silos decode it, with the codec of the cluster.
    fn codec_misplaced(&self, field: &Field) -> Option<syn::Error> {
        if field.kind.names != Names::Channel {
            return None;
        }
        match (&self.backend, &field.store) {
            (None, None) => Some(field.error(
                "the channel of a silo that stands alone names the codec of what it keeps: \
                 write `channel in <Codec>`, such as `channel in Postcard`",
            )),
            (Some(_), Some(codec)) => Some(syn::Error::new_spanned(
                codec,
                "the channel of a silo in a cluster uses the codec of the cluster: \
                 write `channel` alone",
            )),
            (None, Some(_)) | (Some(_), None) => None,
        }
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
        let threads = self.flavor();
        // Named through the description, so that a binding without `Threading`
        // is not blamed at each mention.
        let flavor = quote_spanned! {bound=>
            <#name #ty_generics as #on::part::Description>::Flavor
        };
        let scope = Scope {
            krate,
            silo: quote!(#silo #ty_generics),
            flavor: flavor.clone(),
            cluster: self.cluster(),
        };
        let clusters = self.clusters();
        let hooks = fields.iter().filter_map(|field| field.hook(&scope));
        let held = fields.iter().map(|field| field.held(&scope));
        let opened = fields.iter().map(|field| field.opened(krate));
        let filled = fields.iter().map(Field::filled);
        let spawner = Route {
            cfgs: Vec::new(),
            api: quote!(#krate::reexport::SpawnApi<<#flavor as #krate::binding::Flavor>::Boxed<()>>),
            whole: None,
            through: None,
            over: None,
            host: quote!(__base.spawner),
        };
        let Joins {
            held: joined_held,
            opened: joins,
            filled: joined,
            network,
            routes: joined_routes,
        } = backend
            .as_ref()
            .map_or_default(|backend| Joins::with(backend, &scope.cluster, krate));
        let routes = core::iter::once(spawner)
            .chain(joined_routes)
            .chain(fields.iter().flat_map(|field| field.routes(&scope)))
            .map(|route| self.routed(&silo, &route));
        let tasks = self.tasks(&silo, &scope);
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
                    #clusters

                    fn binding(&self) -> &Self::Binding {
                        &self.__base.binding
                    }

                    fn config(&self) -> &#on::silo::SiloConfig {
                        &self.__base.config
                    }

                    #network

                    #(#hooks)*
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

    /// The implementation of `route` for `silo`.
    fn routed(&self, silo: &Ident, route: &Route<'_>) -> TokenStream {
        let (impl_generics, ty_generics, bounds) = self.generics.split_for_impl();
        let (header, items) = (route.header(&self.krate), route.items(&self.krate));
        let cfgs = &route.cfgs;
        quote_spanned! {at(&route.api)=>
            #(#cfgs)*
            impl #impl_generics #header for #silo #ty_generics #bounds {
                #items
            }
        }
    }

    /// The implementations with which `silo` makes its tasks.
    fn tasks(&self, silo: &Ident, scope: &Scope<'_>) -> TokenStream {
        let of_fields = self.fields.iter().flat_map(|field| field.tasks(scope));
        let tasks = self.joining_tasks(scope).into_iter().chain(of_fields);
        let made = tasks.map(|task| self.made(silo, &task));
        quote!(#(#made)*)
    }

    /// The tasks of the links and of the directory of its backend, if it has
    /// one.
    fn joining_tasks(&self, scope: &Scope<'_>) -> Vec<Task<'_>> {
        let Some(backend) = &self.backend else {
            return Vec::new();
        };
        let at = at(backend);
        let krate = placed(&self.krate, at);
        let task = |job| Task {
            cfgs: Vec::new(),
            at,
            job,
            flavor: scope.flavor.clone(),
        };
        vec![
            task(quote!(#krate::part::LinksJob<#backend, Self>)),
            task(quote!(#krate::part::DirectoryJob<#backend, Self>)),
        ]
    }

    /// The implementation with which `silo` makes `task`.
    fn made(&self, silo: &Ident, task: &Task<'_>) -> TokenStream {
        let (impl_generics, ty_generics, bounds) = self.generics.split_for_impl();
        let Task {
            cfgs,
            at,
            job,
            flavor,
        } = task;
        let krate = placed(&self.krate, *at);
        quote_spanned! {*at=>
            #(#cfgs)*
            impl #impl_generics #krate::part::MakesTask<#job, #flavor> for #silo #ty_generics #bounds {
                fn task(job: #job) -> <#flavor as #krate::binding::Flavor>::Boxed<()> {
                    #krate::reexport::Box::pin(job.run())
                }
            }
        }
    }

    /// The flavour of the silo's grains: the one that was named, or that of the
    /// binding.
    fn flavor(&self) -> TokenStream {
        let Self { krate, binding, .. } = self;
        let at = at(binding);
        let on = placed(krate, at);
        self.threads
            .named(krate)
            .unwrap_or_else(|| quote_spanned!(at=> <#binding as #on::binding::Threading>::Flavor))
    }

    /// A cluster with the peers of the silo: that of its backend, or none,
    /// whatever the codec of its channel.
    fn cluster(&self) -> TokenStream {
        if let Some(backend) = &self.backend {
            let krate = placed(&self.krate, at(backend));
            return quote!(<#backend as #krate::cluster::Backend>::Cluster);
        }
        let on = placed(&self.krate, at(&self.binding));
        quote!(#on::Standalone)
    }

    /// The cluster of the silo: that of its backend, or none, with the codec of
    /// its channel. A channel may have attributes that take it away, so there
    /// is one item for each, and one for when none is left.
    fn clusters(&self) -> TokenStream {
        let cluster = self.cluster();
        let coded = self
            .fields
            .iter()
            .filter(|field| self.backend.is_none() && field.kind.names == Names::Channel)
            .filter_map(|field| Some((cfgs(&field.attrs), field.store.as_ref()?)));
        let (cfgs, codecs): (Vec<_>, Vec<_>) = coded.unzip();
        if cfgs.is_empty() {
            return quote!(type Cluster = #cluster;);
        }
        let there = cfgs.iter().map(|cfgs| {
            // The compiler itself refuses a `cfg` without a list.
            let conditions = cfgs.iter().filter_map(|cfg| cfg.meta.require_list().ok());
            let conditions = conditions.map(|cfg| &cfg.tokens);
            quote!(all(#(all(#conditions)),*))
        });
        let there: Vec<_> = there.collect();
        quote! {
            #(
                #(#cfgs)*
                type Cluster = #cluster<#codecs>;
            )*
            #[cfg(not(any(#(#there),*)))]
            type Cluster = #cluster;
        }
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
        let (cluster, flavor) = (self.cluster(), self.flavor());
        let params: Vec<_> = generics.type_params().map(|param| &param.ident).collect();
        let joining = self.backend.as_ref().map(|backend| {
            let name = Ident::new(CLUSTER, Span::call_site());
            quote! {
                /// What joins the silo to its cluster.
                #vis #name: #backend,
            }
        });
        let fields = self.fields.iter().map(|field| {
            let Field { attrs, name, .. } = field;
            let part = field.part(krate, &cluster, &flavor);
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
                #joining
            }
        }
    }
}
