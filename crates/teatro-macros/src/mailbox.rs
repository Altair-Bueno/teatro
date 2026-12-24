use proc_macro2::TokenStream;
use quote::quote;
use syn::Generics;
use syn::Ident;
use syn::Token;
use syn::Type;
use syn::parse::Parse;
use syn::parse::ParseStream;
use syn::parse_quote;

use crate::args;

/// How a variant's message reaches the grain from another silo.
#[derive(Clone)]
pub(crate) enum Wire {
    /// Decoded from a request frame.
    Request,
    /// Never sent across silos.
    SiloOnly,
    /// Decoded from the outcome of a call.
    Outcome(Box<Call>),
}

/// The call a variant's message is the outcome of, as `#[outcome(M)]` or
/// `#[outcome(M, acknowledged)]` gives it.
#[derive(Clone)]
pub(crate) struct Call {
    message: Type,
    replied: Replied,
}

/// How the bytes of the reply to a [`Call`] are read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Replied {
    /// With the codec, as the reply to its message.
    Decoded,
    /// As an `Acknowledgement`.
    Acknowledged,
}

impl Parse for Call {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let message = input.parse()?;
        if input.is_empty() {
            return Ok(Self {
                message,
                replied: Replied::Decoded,
            });
        }
        input.parse::<Token![,]>()?;
        let name: Ident = input.parse()?;
        if name != "acknowledged" {
            return Err(syn::Error::new(name.span(), "expected `acknowledged`"));
        }
        Ok(Self {
            message,
            replied: Replied::Acknowledged,
        })
    }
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
    predicates.push(parse_quote!(#codec: #krate::wire::Codec));
    let runtime = quote!(#krate::runtime);
    let formats = quote!(#krate::wire);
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
            Wire::SiloOnly => {}
            Wire::Request => {
                predicates.push(parse_quote!(#codec: #formats::Decode<#message>));
                named.push(message);
                decodes.push(quote! {
                    #[doc(hidden)]
                    impl #impl_generics #runtime::Decodes<#message> for #interface #bounds {}
                });
                requests.push(quote! {
                    if message == #formats::Fingerprint::message::<#message>() {
                        return #formats::Decode::<#message>::decode(codec, payload)
                            .map(#request::#ident)
                            .map_err(#formats::DecodeError::Codec);
                    }
                });
            }
            Wire::Outcome(call) => {
                let called = &call.message;
                let context = quote!(<#message as #krate::messaging::Outcome<#called>>::Context);
                predicates.push(parse_quote!(#codec: #formats::Decode<#context>));
                if call.replied == Replied::Decoded {
                    let reply = quote!(<#called as #krate::grain::Message>::Reply);
                    predicates.push(parse_quote!(#codec: #formats::Decode<#reply>));
                }
                named.push(message);
                outcomes.push(outcome(krate, request, ident, message, call));
            }
        }
    }
    let decode_outcome = (!outcomes.is_empty()).then(|| {
        quote! {
            fn decode_outcome(
                codec: &#codec,
                message: #formats::Fingerprint,
                context: &[u8],
                reply: ::core::result::Result<&[u8], #krate::messaging::CallError>,
            ) -> ::core::result::Result<Self::Request, #formats::DecodeError<#codec::Error>> {
                #(#outcomes)*
                ::core::result::Result::Err(#formats::DecodeError::UnknownMessage)
            }
        }
    });
    let unused = requests
        .is_empty()
        .then(|| quote!(let _ = (codec, payload);));
    let (decoding_generics, _, decoding_bounds) = decoding.split_for_impl();

    quote! {
        #[doc(hidden)]
        impl #decoding_generics #runtime::DecodeRequest<#codec> for #interface #decoding_bounds {
            fn decode_request(
                codec: &#codec,
                message: #formats::Fingerprint,
                payload: &[u8],
            ) -> ::core::result::Result<Self::Request, #formats::DecodeError<#codec::Error>> {
                #unused
                #(#requests)*
                ::core::result::Result::Err(#formats::DecodeError::UnknownMessage)
            }

            fn message_name(message: #formats::Fingerprint) -> ::core::option::Option<&'static str> {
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
    predicates.push(parse_quote!(#codec: #krate::wire::Codec));
    let runtime = quote!(#krate::runtime);
    let formats = quote!(#krate::wire);
    let arms: Vec<TokenStream> = variants
        .iter()
        .map(
            |Variant {
                 ident,
                 message,
                 wire,
             }| match wire {
                Wire::Request => {
                    predicates.push(parse_quote!(#codec: #formats::Encode<#message>));
                    quote! {
                        #request::#ident(msg) => ::core::option::Option::Some((
                            #formats::Fingerprint::message::<#message>(),
                            #formats::Encode::<#message>::encode(codec, msg, buf),
                        )),
                    }
                }
                Wire::SiloOnly | Wire::Outcome(_) => {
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
        #[doc(hidden)]
        impl #encoding_generics #runtime::EncodeRequest<#codec> for #interface #encoding_bounds {
            fn encode_request(
                codec: &#codec,
                request: &Self::Request,
                buf: &mut [u8],
            ) -> ::core::option::Option<(
                #formats::Fingerprint,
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

/// Decoding the outcome variant `ident`, holding `message`, of `call`.
fn outcome(
    krate: &syn::Path,
    request: &Ident,
    ident: &Ident,
    message: &Type,
    call: &Call,
) -> TokenStream {
    let formats = quote!(#krate::wire);
    let called = &call.message;
    let context = quote!(<#message as #krate::messaging::Outcome<#called>>::Context);
    let replied = quote!(<#called as #krate::grain::Message>::Reply);
    let read = match call.replied {
        Replied::Acknowledged => quote!(#formats::Acknowledgement::from_bytes(reply)),
        Replied::Decoded => quote! {
            ::core::result::Result::Ok(
                #formats::Decode::<#replied>::decode(codec, reply)
                    .map_err(#formats::DecodeError::Codec)?,
            )
        },
    };
    quote! {
                    if message == #formats::Fingerprint::message::<#message>() {
                        let context = #formats::Decode::<#context>::decode(codec, context)
                            .map_err(#formats::DecodeError::Codec)?;
                        let reply: ::core::result::Result<#replied, #krate::messaging::CallError> = match reply {
                            ::core::result::Result::Ok(reply) => #read,
                            ::core::result::Result::Err(error) => {
                                ::core::result::Result::Err(error)
                            }
                        };
                        return ::core::result::Result::Ok(#request::#ident(
                            ::core::convert::From::from((context, reply)),
                        ));
                    }
    }
}
