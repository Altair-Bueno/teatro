use proc_macro2::Span;
use syn::Attribute;
use syn::Generics;
use syn::Ident;
use syn::Path;
use syn::Token;
use syn::WherePredicate;
use syn::meta::ParseNestedMeta;
use syn::parse_quote;
use syn::punctuated::Punctuated;

/// The path of the crate the expansion names, `::teatro` or, for `silo!`,
/// `::teatro_silo`, unless an attribute says `crate = path`.
pub(crate) struct Krate(Path);

impl Default for Krate {
    fn default() -> Self {
        Self(parse_quote!(::teatro))
    }
}

impl Krate {
    /// `::teatro_silo`, unless told otherwise.
    pub(crate) fn silo() -> Self {
        Self(parse_quote!(::teatro_silo))
    }

    /// Take `crate = path` if `meta` is it.
    pub(crate) fn parse(&mut self, meta: &ParseNestedMeta<'_>) -> syn::Result<bool> {
        if !meta.path.is_ident("crate") {
            return Ok(false);
        }
        self.0 = meta.value()?.parse()?;
        Ok(true)
    }

    pub(crate) const fn path(&self) -> &Path {
        &self.0
    }
}

/// Run `logic` over the arguments of every `#[name(..)]` among `attrs`.
pub(crate) fn each(
    attrs: &[Attribute],
    name: &str,
    mut logic: impl FnMut(ParseNestedMeta<'_>) -> syn::Result<()>,
) -> syn::Result<()> {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident(name))
        .try_for_each(|attr| attr.parse_nested_meta(&mut logic))
}

/// A required argument, or an error at `span` naming it.
pub(crate) fn required<T>(value: Option<T>, span: Span, usage: &str) -> syn::Result<T> {
    value.ok_or_else(|| syn::Error::new(span, format!("missing `{usage}`")))
}

/// A type parameter named `base`, or `base` followed by a number, that none
/// of `generics` already uses.
pub(crate) fn fresh(base: &str, generics: &Generics) -> Ident {
    let taken = |name: &str| generics.type_params().any(|param| param.ident == name);
    let name = (0..=generics.params.len())
        .map(|n| {
            if n == 0 {
                base.to_owned()
            } else {
                format!("{base}{n}")
            }
        })
        .find(|name| !taken(name))
        .unwrap_or_else(|| base.to_owned());
    Ident::new(&name, Span::call_site())
}

/// Add the predicates of `bounds(..)` to the where clause of `generics`.
pub(crate) fn bounds(meta: &ParseNestedMeta<'_>, generics: &mut Generics) -> syn::Result<()> {
    let content;
    syn::parenthesized!(content in meta.input);
    generics.make_where_clause().predicates.extend(
        Punctuated::<WherePredicate, Token![,]>::parse_terminated(&content)?,
    );
    Ok(())
}
