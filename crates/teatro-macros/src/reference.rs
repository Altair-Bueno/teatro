//! The type of an interface's references, with a method for each message.

use proc_macro2::TokenStream;
use proc_macro2::TokenTree;
use quote::ToTokens as _;
use quote::format_ident;
use quote::quote;
use syn::Attribute;
use syn::Generics;
use syn::Ident;
use syn::ItemTrait;
use syn::Type;
use syn::parse_quote;

use crate::api::Names;
use crate::mailbox::Variant;

/// The method that calls a grain with one message.
#[derive(Clone)]
pub(crate) struct Call {
    pub(crate) docs: Vec<Attribute>,
    pub(crate) name: Ident,
    /// The fields of a message the interface declares, or `None` when it takes
    /// one declared elsewhere.
    pub(crate) fields: Option<Vec<(Ident, Type)>>,
}

impl Call {
    fn expand(&self, names: &Names<'_>, context: &Ident, variant: &Variant) -> TokenStream {
        let Names {
            krate, interface, ..
        } = names;
        let Self { docs, name, fields } = self;
        let Variant {
            ident: variant,
            message,
            ..
        } = variant;
        let (args, msg) = fields.as_ref().map_or_else(
            || (quote!(msg: #message), quote!(msg)),
            |fields| {
                let args = fields.iter().map(|(name, ty)| quote!(#name: #ty));
                let names = fields.iter().map(|(name, _)| name);
                (quote!(#(#args),*), quote!(#message { #(#names),* }))
            },
        );
        let grain = quote!(#krate::grain);
        let doc = docs.is_empty().then(|| {
            let doc = format!("Call the grain with `{variant}`.");
            quote!(#[doc = #doc])
        });
        // Clippy counts `self` too, and allows seven.
        let long = fields.as_ref().is_some_and(|fields| fields.len() > 6);
        let allow = long.then(|| {
            quote! {
                #[allow(clippy::too_many_arguments, reason = "one for each field of the message")]
            }
        });
        quote! {
            #(#docs)*
            #doc
            #allow
            pub async fn #name(
                &mut self,
                #args
            ) -> ::core::result::Result<
                <#message as #grain::Message>::Reply,
                #krate::messaging::CallError,
            >
            where
                <#interface as #grain::GrainInterface>::Placement:
                    #krate::runtime::Asks<#context, #interface, #message>,
            {
                #krate::runtime::ask(&mut self.0, #msg).await
            }
        }
    }
}

/// Whether `ident` is written anywhere in `tokens`.
fn mentions(tokens: TokenStream, ident: &Ident) -> bool {
    tokens.into_iter().any(|token| match token {
        TokenTree::Ident(found) => found == *ident,
        TokenTree::Group(group) => mentions(group.stream(), ident),
        TokenTree::Punct(_) | TokenTree::Literal(_) => false,
    })
}

/// A name for the type of the context that means nothing else in `item`,
/// neither a type parameter nor the type of a field. A generated message has no
/// underscore in its name, so it is none of those either.
fn context(item: &ItemTrait) -> Ident {
    let mut context = format_ident!("C");
    while mentions(item.to_token_stream(), &context) {
        context = format_ident!("{context}_");
    }
    context
}

/// The reference of the interface `item`, called `name` if it is given.
pub(crate) fn expand<'a>(
    names: &Names<'_>,
    item: &ItemTrait,
    name: Option<&Ident>,
    calls: impl Iterator<Item = (&'a Call, &'a Variant)>,
) -> TokenStream {
    let Names {
        krate,
        interface,
        generics,
        ..
    } = names;
    let ItemTrait { vis, ident, .. } = item;
    let name = name.cloned().unwrap_or_else(|| {
        let interface = ident.to_string();
        let stem = interface.strip_suffix("Api").unwrap_or(&interface);
        format_ident!("{stem}Ref", span = ident.span())
    });
    let context = context(item);
    let mut with_context: Generics = (*generics).clone();
    with_context.params.push(parse_quote!(#context));
    let (impl_context, params, bounds) = with_context.split_for_impl();
    let (impl_generics, _, _) = generics.split_for_impl();
    let messaging = quote!(#krate::messaging);
    let reference = quote!(#messaging::Reference<#interface, #context>);
    let methods = calls.map(|(call, variant)| call.expand(names, &context, variant));
    let doc = format!(
        "Reference to a grain of [`{ident}`], used from the context `{context}`. \
         `grain::<{ident}>(key)` on a client or a context makes one."
    );
    let debug = name.to_string();
    quote! {
        #[doc = #doc]
        #vis struct #name #impl_context (#reference) #bounds;

        impl #impl_context #name #params #bounds {
            #(#methods)*
        }

        #[doc(hidden)]
        impl #impl_context ::core::fmt::Debug for #name #params #bounds {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                f.debug_tuple(#debug).field(self.0.id()).finish()
            }
        }

        impl #impl_context ::core::ops::Deref for #name #params #bounds {
            type Target = #reference;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }

        impl #impl_context ::core::ops::DerefMut for #name #params #bounds {
            fn deref_mut(&mut self) -> &mut Self::Target {
                &mut self.0
            }
        }

        impl #impl_generics #messaging::Referable for #interface #bounds {
            type Ref<#context> = #name #params;

            fn refer<#context>(reference: #reference) -> Self::Ref<#context> {
                #name(reference)
            }
        }
    }
}
