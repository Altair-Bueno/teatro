use proc_macro2::TokenStream;
use quote::quote;
use syn::DeriveInput;
use syn::Path;
use syn::parse_quote;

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

pub(crate) fn derive(input: &DeriveInput, flavor: Flavor) -> syn::Result<TokenStream> {
    let mut krate = Krate::default();
    args::each(&input.attrs, "dispatch", |meta| {
        if krate.parse(&meta)? {
            Ok(())
        } else {
            Err(meta.error("expected `crate`"))
        }
    })?;
    Ok(forward(input, flavor, krate.path()))
}

/// The dispatch trait of `flavor`, forwarded to the grain's interface, which
/// serves every grain that handles its messages.
fn forward(input: &DeriveInput, flavor: Flavor, krate: &Path) -> TokenStream {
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
