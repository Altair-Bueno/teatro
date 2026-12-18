//! The boilerplate of an interface's mailbox, which an optional
//! `teatro-macros` derive would generate.

/// Declares the mailbox `$name` of `$interface`: one variant per message,
/// its `From` and `Accepts` impls, and the decoding of the messages that
/// other silos may send. Messages listed under `here` never leave their silo.
macro_rules! mailbox {
    (
        $(#[$meta:meta])*
        $name:ident of $interface:ident { $($message:ident),+ $(,)? }
        $(here { $($here:ident),+ $(,)? })?
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone)]
        pub enum $name {
            $(
                #[doc = concat!("See [`", stringify!($message), "`].")]
                $message($message),
            )+
            $($(
                #[doc = concat!("See [`", stringify!($here), "`].")]
                $here($here),
            )+)?
        }

        $crate::mailbox::mailbox!(@accept $name of $interface { $($message),+ $($(, $here)+)? });

        impl<D> teatro::runtime::DecodeRequest<D> for $interface
        where
            D: teatro::runtime::Codec $(+ teatro::runtime::Decode<$message>)+,
        {
            fn decode_request(
                codec: &D,
                message: teatro::runtime::Fingerprint,
                payload: &[u8],
            ) -> Result<$name, teatro::runtime::DecodeError<D::Error>> {
                $(
                    if message == teatro::runtime::Fingerprint::message::<$message>() {
                        return teatro::runtime::Decode::<$message>::decode(codec, payload)
                            .map(Into::into)
                            .map_err(teatro::runtime::DecodeError::Codec);
                    }
                )+
                Err(teatro::runtime::DecodeError::UnknownMessage)
            }

            fn message_name(message: teatro::runtime::Fingerprint) -> Option<&'static str> {
                None$(.or_else(|| message.name_of::<$message>()))+
            }
        }
    };
    (@accept $name:ident of $interface:ident { $($message:ident),+ }) => {
        $(
            impl From<$message> for $name {
                fn from(msg: $message) -> Self {
                    Self::$message(msg)
                }
            }

            impl teatro::Accepts<$message> for $interface {}
        )+
    };
}

pub(crate) use mailbox;
