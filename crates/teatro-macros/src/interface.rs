use proc_macro2::TokenStream;
use quote::quote;
use syn::DeriveInput;
use syn::Expr;
use syn::LitInt;
use syn::LitStr;
use syn::Type;

use crate::args;
use crate::args::Krate;

pub(crate) fn derive(input: &DeriveInput) -> syn::Result<TokenStream> {
    let mut krate = Krate::default();
    let mut generics = input.generics.clone();
    let mut name = None::<LitStr>;
    let mut version = None::<LitInt>;
    let mut key = None::<Type>;
    let mut request = None::<Type>;
    let mut placement = None::<Type>;
    let mut params = None::<Expr>;
    args::each(&input.attrs, "interface", |meta| {
        if krate.parse(&meta)? {
        } else if meta.path.is_ident("name") {
            name = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("version") {
            version = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("key") {
            key = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("request") {
            request = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("placement") {
            placement = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("params") {
            params = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("bounds") {
            args::bounds(&meta, &mut generics)?;
        } else {
            return Err(meta.error(
                "expected `name`, `version`, `key`, `request`, `placement`, `params`, `bounds` or `crate`",
            ));
        }
        Ok(())
    })?;
    let span = input.ident.span();
    let name = args::required(name, span, r#"#[interface(name = "...")]"#)?;
    let version = args::required(version, span, "#[interface(version = N)]")?;
    let key = args::required(key, span, "#[interface(key = K)]")?;
    let request = args::required(request, span, "#[interface(request = R)]")?;
    let placement = args::required(placement, span, "#[interface(placement = P)]")?;
    let krate = krate.path();
    let params = params.map(|params| {
        quote! { const PARAMS: &'static [#krate::InterfaceId] = #params; }
    });
    let ident = &input.ident;
    let (impl_generics, type_params, bounds) = generics.split_for_impl();
    Ok(quote! {
        impl #impl_generics #krate::GrainInterface for #ident #type_params #bounds {
            const NAME: &'static str = #name;
            const VERSION: u16 = #version;
            #params
            type Key = #key;
            type Request = #request;
            type Placement = #placement;
        }
    })
}
