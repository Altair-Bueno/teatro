use proc_macro2::TokenStream;
use quote::quote;
use syn::Data;
use syn::DeriveInput;
use syn::Fields;
use syn::GenericParam;
use syn::Generics;
use syn::Ident;
use syn::Token;
use syn::Type;
use syn::parse_quote;
use syn::punctuated::Punctuated;
use syn::spanned::Spanned as _;

use crate::args;
use crate::args::Krate;

/// How a variant's message reaches the grain from another silo.
#[derive(Clone)]
pub(crate) enum Wire {
    /// Decoded from a request frame.
    Request,
    /// Never sent across silos.
    Local,
    /// Decoded from the outcome of a call with this message.
    Outcome(Box<Type>),
}

pub(crate) struct Variant {
    pub(crate) ident: Ident,
    pub(crate) message: Type,
    pub(crate) wire: Wire,
}

fn variants(input: &DeriveInput) -> syn::Result<Vec<Variant>> {
    let Data::Enum(data) = &input.data else {
        return Err(syn::Error::new(
            input.ident.span(),
            "a mailbox is an enum with one variant per message",
        ));
    };
    data.variants
        .iter()
        .map(|variant| {
            let message = match &variant.fields {
                Fields::Unnamed(fields) if fields.unnamed.len() == 1 => &fields.unnamed[0].ty,
                Fields::Named(_) | Fields::Unnamed(_) | Fields::Unit => {
                    return Err(syn::Error::new(
                        variant.span(),
                        "a mailbox variant holds exactly one message: `Name(Message)`",
                    ));
                }
            };
            let mut wire = Wire::Request;
            args::each(&variant.attrs, "mailbox", |meta| {
                if meta.path.is_ident("local") {
                    wire = Wire::Local;
                } else if meta.path.is_ident("outcome") {
                    wire = Wire::Outcome(meta.value()?.parse()?);
                } else {
                    return Err(meta.error("expected `local` or `outcome = M`"));
                }
                Ok(())
            })?;
            Ok(Variant {
                ident: variant.ident.clone(),
                message: message.clone(),
                wire,
            })
        })
        .collect()
}

pub(crate) fn derive(input: &DeriveInput) -> syn::Result<TokenStream> {
    let mut krate = Krate::default();
    let mut interface = None::<Type>;
    let mut generics = input.generics.clone();
    let mut local = false;
    args::each(&input.attrs, "mailbox", |meta| {
        if krate.parse(&meta)? {
        } else if meta.path.is_ident("interface") {
            interface = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("local") {
            local = true;
        } else if meta.path.is_ident("params") {
            let content;
            syn::parenthesized!(content in meta.input);
            generics
                .params
                .extend(Punctuated::<GenericParam, Token![,]>::parse_terminated(
                    &content,
                )?);
        } else {
            return Err(meta.error("expected `interface`, `params`, `local` or `crate`"));
        }
        Ok(())
    })?;
    let interface = args::required(interface, input.ident.span(), "#[mailbox(interface = I)]")?;
    let krate = krate.path();
    let variants = variants(input)?;
    let request = &input.ident;
    let (own, params, bounds) = input.generics.split_for_impl();
    let (interface_generics, _, interface_bounds) = generics.split_for_impl();

    let each = variants.iter().map(|Variant { ident, message, .. }| {
        quote! {
            impl #own ::core::convert::From<#message> for #request #params #bounds {
                fn from(msg: #message) -> Self {
                    Self::#ident(msg)
                }
            }

            impl #interface_generics #krate::Accepts<#message> for #interface #interface_bounds {}
        }
    });

    let decode = (!local).then(|| decode_request(request, &generics, krate, &interface, &variants));
    Ok(quote! {
        #(#each)*

        #decode
    })
}

/// `DecodeRequest` for `interface`, decoding every variant that crosses silos.
pub(crate) fn decode_request(
    request: &Ident,
    generics: &Generics,
    krate: &syn::Path,
    interface: &Type,
    variants: &[Variant],
) -> TokenStream {
    let mut decoding = generics.clone();
    let codec = args::fresh("D", &decoding);
    decoding.params.push(parse_quote!(#codec));
    let predicates = &mut decoding.make_where_clause().predicates;
    predicates.push(parse_quote!(#codec: #krate::runtime::Codec));
    let runtime = quote!(#krate::runtime);
    let mut requests = Vec::new();
    let mut outcomes = Vec::new();
    let mut named = Vec::new();
    for Variant {
        ident,
        message,
        wire,
    } in variants
    {
        match wire {
            Wire::Local => {}
            Wire::Request => {
                predicates.push(parse_quote!(#codec: #runtime::Decode<#message>));
                named.push(message);
                requests.push(quote! {
                    if message == #runtime::Fingerprint::message::<#message>() {
                        return #runtime::Decode::<#message>::decode(codec, payload)
                            .map(#request::#ident)
                            .map_err(#runtime::DecodeError::Codec);
                    }
                });
            }
            Wire::Outcome(call) => {
                let context = quote!(<#message as #krate::Outcome<#call>>::Context);
                let reply = quote!(<#call as #krate::Message>::Reply);
                predicates.push(parse_quote!(#codec: #runtime::Decode<#context>));
                predicates.push(parse_quote!(#codec: #runtime::Decode<#reply>));
                named.push(message);
                outcomes.push(outcome(krate, request, ident, message, call));
            }
        }
    }
    let decode_outcome = (!outcomes.is_empty()).then(|| {
        quote! {
            fn decode_outcome(
                codec: &#codec,
                message: #runtime::Fingerprint,
                context: &[u8],
                reply: ::core::option::Option<&[u8]>,
            ) -> ::core::result::Result<Self::Request, #runtime::DecodeError<#codec::Error>> {
                #(#outcomes)*
                ::core::result::Result::Err(#runtime::DecodeError::UnknownMessage)
            }
        }
    });
    let unused = requests
        .is_empty()
        .then(|| quote!(let _ = (codec, payload);));
    let (decoding_generics, _, decoding_bounds) = decoding.split_for_impl();

    quote! {
        impl #decoding_generics #runtime::DecodeRequest<#codec> for #interface #decoding_bounds {
            fn decode_request(
                codec: &#codec,
                message: #runtime::Fingerprint,
                payload: &[u8],
            ) -> ::core::result::Result<Self::Request, #runtime::DecodeError<#codec::Error>> {
                #unused
                #(#requests)*
                ::core::result::Result::Err(#runtime::DecodeError::UnknownMessage)
            }

            fn message_name(message: #runtime::Fingerprint) -> ::core::option::Option<&'static str> {
                ::core::option::Option::None
                    #(.or_else(|| message.name_of::<#named>()))*
            }

            #decode_outcome
        }
    }
}

/// Decoding the outcome variant `ident`, holding `message`, of a call with
/// message `call`.
fn outcome(
    krate: &syn::Path,
    request: &Ident,
    ident: &Ident,
    message: &Type,
    call: &Type,
) -> TokenStream {
    let runtime = quote!(#krate::runtime);
    let context = quote!(<#message as #krate::Outcome<#call>>::Context);
    let reply = quote!(<#call as #krate::Message>::Reply);
    quote! {
                    if message == #runtime::Fingerprint::message::<#message>() {
                        let context = #runtime::Decode::<#context>::decode(codec, context)
                            .map_err(#runtime::DecodeError::Codec)?;
                        let reply = match reply {
                            ::core::option::Option::Some(reply) => ::core::result::Result::Ok(
                                #runtime::Decode::<#reply>::decode(codec, reply)
                                    .map_err(#runtime::DecodeError::Codec)?,
                            ),
                            ::core::option::Option::None => {
                                ::core::result::Result::Err(#krate::NoReply)
                            }
                        };
                        return ::core::result::Result::Ok(#request::#ident(
                            ::core::convert::From::from((context, reply)),
                        ));
                    }
    }
}
