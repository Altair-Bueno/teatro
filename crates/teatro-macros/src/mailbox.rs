use proc_macro2::TokenStream;
use quote::quote;
use syn::Generics;
use syn::Ident;
use syn::Type;
use syn::parse_quote;

use crate::args;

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

#[derive(Clone)]
pub(crate) struct Variant {
    pub(crate) ident: Ident,
    pub(crate) message: Type,
    pub(crate) wire: Wire,
}

/// `DecodeRequest` for `interface`, decoding every variant that crosses
/// silos, and `Decodes` of each message it decodes from a request.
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
    let mut decodes = Vec::new();
    let (impl_generics, _, bounds) = generics.split_for_impl();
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
                decodes.push(quote! {
                    impl #impl_generics #runtime::Decodes<#message> for #interface #bounds {}
                });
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

        #(#decodes)*
    }
}

/// `EncodeRequest` for `interface`, encoding every variant that crosses
/// silos as a request; `never` matches the uninhabited variant of a generic
/// mailbox.
pub(crate) fn encode_request(
    request: &Ident,
    generics: &Generics,
    krate: &syn::Path,
    interface: &Type,
    variants: &[Variant],
    never: Option<&TokenStream>,
) -> TokenStream {
    let mut encoding = generics.clone();
    let codec = args::fresh("D", &encoding);
    encoding.params.push(parse_quote!(#codec));
    let predicates = &mut encoding.make_where_clause().predicates;
    predicates.push(parse_quote!(#codec: #krate::runtime::Codec));
    let runtime = quote!(#krate::runtime);
    let arms: Vec<TokenStream> = variants
        .iter()
        .map(
            |Variant {
                 ident,
                 message,
                 wire,
             }| match wire {
                Wire::Request => {
                    predicates.push(parse_quote!(#codec: #runtime::Encode<#message>));
                    quote! {
                        #request::#ident(msg) => ::core::option::Option::Some((
                            #runtime::Fingerprint::message::<#message>(),
                            #runtime::Encode::<#message>::encode(codec, msg, buf),
                        )),
                    }
                }
                Wire::Local | Wire::Outcome(_) => {
                    quote!(#request::#ident(_) => ::core::option::Option::None,)
                }
            },
        )
        .collect();
    let unused = variants
        .iter()
        .all(|variant| !matches!(variant.wire, Wire::Request))
        .then(|| quote!(let _ = (codec, buf);));
    let matched = if variants.is_empty() && never.is_none() {
        quote!(*request)
    } else {
        quote!(request)
    };
    let (encoding_generics, _, encoding_bounds) = encoding.split_for_impl();
    quote! {
        impl #encoding_generics #runtime::EncodeRequest<#codec> for #interface #encoding_bounds {
            fn encode_request(
                codec: &#codec,
                request: &Self::Request,
                buf: &mut [u8],
            ) -> ::core::option::Option<(
                #runtime::Fingerprint,
                ::core::result::Result<usize, #codec::Error>,
            )> {
                #unused
                match #matched {
                    #(#arms)*
                    #never
                }
            }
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
