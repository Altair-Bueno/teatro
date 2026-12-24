use proc_macro2::TokenStream;
use quote::quote;
use syn::DeriveInput;
use syn::Expr;
use syn::LitStr;
use syn::Type;

use crate::args;
use crate::args::Krate;

pub(crate) fn derive(input: &DeriveInput) -> syn::Result<TokenStream> {
    let mut krate = Krate::default();
    let mut generics = input.generics.clone();
    let mut name = None::<LitStr>;
    let mut reply = None::<Type>;
    let mut ttl = None::<Expr>;
    args::each(&input.attrs, "message", |meta| {
        if krate.parse(&meta)? {
        } else if meta.path.is_ident("name") {
            name = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("reply") {
            reply = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("ttl") {
            ttl = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("bounds") {
            args::bounds(&meta, &mut generics)?;
        } else {
            return Err(meta.error("expected `name`, `reply`, `ttl`, `bounds` or `crate`"));
        }
        Ok(())
    })?;
    let span = input.ident.span();
    let name = args::required(name, span, r#"#[message(name = "...")]"#)?;
    let reply = args::required(reply, span, "#[message(reply = T)]")?;
    let ttl = ttl.map(|ttl| {
        quote! {
            const TTL: ::core::option::Option<::core::time::Duration> =
                ::core::option::Option::Some(#ttl);
        }
    });
    let krate = krate.path();
    let ident = &input.ident;
    let (impl_generics, params, bounds) = generics.split_for_impl();
    Ok(quote! {
        impl #impl_generics #krate::grain::Message for #ident #params #bounds {
            const NAME: &'static str = #name;
            #ttl
            type Reply = #reply;
        }
    })
}
