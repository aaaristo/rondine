use crate::util::{snake_case, validate_resource_name};
use proc_macro2::TokenStream;
use quote::quote;
use syn::{Data, DataStruct, DeriveInput, Error, Fields, Ident, LitBool, LitInt, LitStr, Result, Type};

fn no_generics(input: &DeriveInput, what: &str) -> Result<()> {
    if !input.generics.params.is_empty() {
        return Err(Error::new_spanned(&input.generics, format!("#[derive({what})] does not support generic types")));
    }
    Ok(())
}

struct IndexSpec {
    name: Ident,
    pk: Ident,
    sk: Option<Ident>,
}

/// `#[entity(..)]` of a struct or an enum.
struct EntityAttr {
    table: LitStr,
    pk: Ident,
    sk: Option<Ident>,
    ttl: Option<Ident>,
    replicate: TokenStream,
    indexes: Vec<IndexSpec>,
}

fn entity_attr(input: &DeriveInput) -> Result<EntityAttr> {
    let ty = &input.ident;
    let attr = input
        .attrs
        .iter()
        .find(|a| a.path().is_ident("entity"))
        .ok_or_else(|| Error::new_spanned(ty, "missing #[entity(table = \"...\", partition_key = field)]"))?;

    let mut table: Option<LitStr> = None;
    let mut pk: Option<Ident> = None;
    let mut sk: Option<Ident> = None;
    let mut ttl: Option<Ident> = None;
    let mut replicate: Option<Ident> = None;
    let mut indexes: Vec<IndexSpec> = Vec::new();

    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("table") {
            table = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("partition_key") {
            pk = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("sort_key") {
            sk = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("ttl") {
            ttl = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("replicate") {
            replicate = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("index") {
            let (mut name, mut ipk, mut isk) = (None, None, None);
            meta.parse_nested_meta(|m| {
                if m.path.is_ident("name") {
                    name = Some(m.value()?.parse::<Ident>()?);
                } else if m.path.is_ident("partition_key") {
                    ipk = Some(m.value()?.parse::<Ident>()?);
                } else if m.path.is_ident("sort_key") {
                    isk = Some(m.value()?.parse::<Ident>()?);
                } else {
                    return Err(m.error("expected `name`, `partition_key` or `sort_key`"));
                }
                Ok(())
            })?;
            let name = name.ok_or_else(|| meta.error("index needs `name = ...`"))?;
            let ipk = ipk.ok_or_else(|| meta.error("index needs `partition_key = field`"))?;
            indexes.push(IndexSpec { name, pk: ipk, sk: isk });
        } else {
            return Err(meta.error(
                "unknown entity attribute; expected table, partition_key, sort_key, index, ttl or replicate",
            ));
        }
        Ok(())
    })?;

    let table = table.ok_or_else(|| Error::new_spanned(attr, "missing `table = \"...\"`"))?;
    validate_resource_name("table", &table.value()).map_err(|m| Error::new_spanned(&table, m))?;
    let pk = pk.ok_or_else(|| Error::new_spanned(attr, "missing `partition_key = field`"))?;

    let replicate = match replicate.as_ref().map(|i| i.to_string()).as_deref() {
        None | Some("lww") => quote!(::rondine::entity::Replicate::Lww),
        Some("none") => quote!(::rondine::entity::Replicate::None),
        Some(_) => return Err(Error::new_spanned(replicate, "expected `replicate = lww` or `replicate = none`")),
    };

    Ok(EntityAttr { table, pk, sk, ttl, replicate, indexes })
}

pub fn entity(input: DeriveInput) -> Result<TokenStream> {
    no_generics(&input, "Entity")?;
    let ty = &input.ident;
    let fields = match &input.data {
        Data::Struct(DataStruct { fields: Fields::Named(f), .. }) => &f.named,
        Data::Enum(e) => return entity_enum(&input, e),
        _ => return Err(Error::new_spanned(ty, "#[derive(Entity)] needs a struct with named fields, or an enum of them")),
    };
    let EntityAttr { table, pk, sk, ttl, replicate, indexes } = entity_attr(&input)?;

    let field_type = |id: &Ident| -> Result<&Type> {
        fields
            .iter()
            .find(|f| f.ident.as_ref() == Some(id))
            .map(|f| &f.ty)
            .ok_or_else(|| Error::new_spanned(id, format!("`{ty}` has no field `{id}`")))
    };

    let kp = quote!(::rondine::key::KeyPart::key_part);
    let pk_ty = field_type(&pk)?;
    let pk_str = pk.to_string();

    let (key_fn, sort_key_body, sk_desc) = match &sk {
        Some(sk) => {
            let sk_ty = field_type(sk)?;
            let sk_str = sk.to_string();
            (
                quote! {
                    /// The key of one document.
                    pub fn key(#pk: &#pk_ty, #sk: &#sk_ty) -> ::rondine::key::Key<Self> {
                        ::rondine::key::Key::from_parts(#kp(#pk), #kp(#sk))
                    }
                },
                quote!(#kp(&self.#sk)),
                quote!(::std::option::Option::Some(#sk_str)),
            )
        }
        None => (
            quote! {
                /// The key of one document.
                pub fn key(#pk: &#pk_ty) -> ::rondine::key::Key<Self> {
                    ::rondine::key::Key::from_parts(#kp(#pk), ::std::string::String::new())
                }
            },
            quote!(::std::string::String::new()),
            quote!(::std::option::Option::None),
        ),
    };

    let mut index_fns = Vec::new();
    let mut index_keys = Vec::new();
    let mut index_descs = Vec::new();
    for ix in &indexes {
        let name = &ix.name;
        let name_str = name.to_string();
        let ipk = &ix.pk;
        let ipk_ty = field_type(ipk)?;
        let ipk_str = ipk.to_string();
        let (isk_val, isk_desc) = match &ix.sk {
            Some(isk) => {
                field_type(isk)?;
                let isk_str = isk.to_string();
                (quote!(#kp(&self.#isk)), quote!(::std::option::Option::Some(#isk_str)))
            }
            None => (quote!(::std::string::String::new()), quote!(::std::option::Option::None)),
        };
        index_fns.push(quote! {
            /// One partition of the index.
            pub fn #name(#ipk: &#ipk_ty) -> ::rondine::key::IndexPartition<Self> {
                ::rondine::key::IndexPartition::from_key(#name_str, #kp(#ipk))
            }
        });
        index_keys.push(quote! {
            ::rondine::entity::IndexKey {
                index: ::std::string::String::from(#name_str),
                pk: #kp(&self.#ipk),
                sk: #isk_val,
            }
        });
        index_descs.push(quote! {
            ::rondine::entity::IndexDescriptor { name: #name_str, partition_key: #ipk_str, sort_key: #isk_desc }
        });
    }

    let (ttl_fn, ttl_desc) = match &ttl {
        Some(t) => {
            field_type(t)?;
            let t_str = t.to_string();
            (
                quote! {
                    fn expires_at(&self) -> ::std::option::Option<::rondine::time::Timestamp> {
                        ::rondine::entity::TtlField::ttl(&self.#t)
                    }
                },
                quote!(::std::option::Option::Some(#t_str)),
            )
        }
        None => (quote!(), quote!(::std::option::Option::None)),
    };

    // typed field handles for patches: `field!(Order::status)`
    let rename_all = serde_value(&input.attrs, "rename_all")?;
    let mut protected: Vec<String> = vec![pk.to_string()];
    protected.extend(sk.iter().map(|i| i.to_string()));
    protected.extend(ttl.iter().map(|i| i.to_string()));
    for ix in &indexes {
        protected.push(ix.pk.to_string());
        protected.extend(ix.sk.iter().map(|i| i.to_string()));
    }
    let fields_ty = quote::format_ident!("__CmFields{}", ty);
    let vis = &input.vis;
    let mut encrypted: Vec<String> = Vec::new();
    let mut handle_decls = Vec::new();
    let mut handle_inits = Vec::new();
    for f in fields {
        let Some(id) = &f.ident else { continue };
        let Some(json_name) = serde_field_name(f, rename_all.as_deref())? else { continue };
        let fty = &f.ty;
        let fvis = &f.vis;
        let kind = if protected.contains(&id.to_string()) {
            quote!(::rondine::patch::KeyField)
        } else if is_encrypted(fty) {
            encrypted.push(json_name.clone());
            quote!(::rondine::patch::EncryptedField)
        } else {
            quote!(::rondine::patch::Patchable)
        };
        handle_decls.push(quote!(#fvis #id: ::rondine::patch::Field<#ty, #fty, #kind>));
        handle_inits.push(quote!(#id: ::rondine::patch::Field::new(#json_name)));
    }

    Ok(quote! {
        #[doc(hidden)]
        #[allow(non_camel_case_types, dead_code)]
        #vis struct #fields_ty {
            #(#handle_decls),*
        }

        impl #ty {
            #[doc(hidden)]
            pub fn __rn_fields() -> #fields_ty {
                #fields_ty { #(#handle_inits),* }
            }
        }

        impl ::rondine::resource::Resource for #ty {
            const KIND: ::rondine::resource::ResourceKind = ::rondine::resource::ResourceKind::Table;
            const NAME: &'static str = #table;
        }

        impl ::rondine::entity::Entity for #ty {
            const TABLE: &'static str = #table;
            const ENCRYPTED: &'static [&'static str] = &[#(#encrypted),*];
            fn descriptor() -> ::rondine::entity::TableDescriptor {
                ::rondine::entity::TableDescriptor {
                    name: #table,
                    partition_key: #pk_str,
                    sort_key: #sk_desc,
                    indexes: ::std::vec![#(#index_descs),*],
                    ttl: #ttl_desc,
                    replicate: #replicate,
                    encrypted: &[#(#encrypted),*],
                    keys: ::rondine::entity::KeysFn::of::<Self>(),
                }
            }
            fn partition_key(&self) -> ::std::string::String {
                #kp(&self.#pk)
            }
            fn sort_key(&self) -> ::std::string::String {
                #sort_key_body
            }
            fn index_keys(&self) -> ::std::vec::Vec<::rondine::entity::IndexKey> {
                ::std::vec![#(#index_keys),*]
            }
            #ttl_fn
        }

        impl #ty {
            #key_fn

            /// One partition of the table.
            pub fn partition(#pk: &#pk_ty) -> ::rondine::key::Partition<Self> {
                ::rondine::key::Partition::from_key(#kp(#pk))
            }

            #(#index_fns)*
        }
    })
}

/// Several kinds of documents in one table: one variant with named fields per kind. The sort key starts with the
/// kind, so that documents of different kinds never meet.
fn entity_enum(input: &DeriveInput, data: &syn::DataEnum) -> Result<TokenStream> {
    let ty = &input.ident;
    let vis = &input.vis;
    let EntityAttr { table, pk, sk, ttl, replicate, indexes } = entity_attr(input)?;
    if serde_value(&input.attrs, "tag")?.is_none() || serde_value(&input.attrs, "content")?.is_some() {
        return Err(Error::new_spanned(ty, "an enum entity needs `#[serde(tag = \"kind\")]` (and no `content`), so that each document says what it is"));
    }
    let rename_variants = serde_value(&input.attrs, "rename_all")?;
    let rename_fields = serde_value(&input.attrs, "rename_all_fields")?;
    let kp = quote!(::rondine::key::KeyPart::key_part);
    let string = quote!(::std::string::String);
    let mut protected: Vec<&Ident> = vec![&pk];
    protected.extend(sk.iter().chain(&ttl));
    protected.extend(indexes.iter().flat_map(|ix| std::iter::once(&ix.pk).chain(&ix.sk)));

    let mut pk_ty: Option<&Type> = None;
    let mut index_tys: Vec<Option<&Type>> = vec![None; indexes.len()];
    let mut used: Vec<&Ident> = Vec::new();
    let mut encrypted: Vec<String> = Vec::new();
    let (mut pk_arms, mut sk_arms, mut index_arms, mut ttl_arms) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut fns, mut structs, mut all_decls, mut all_inits) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for v in &data.variants {
        let name = &v.ident;
        let Fields::Named(fields) = &v.fields else {
            return Err(Error::new_spanned(v, "each kind of an enum entity needs named fields: `Account { bank: BankId, id: AccountId, .. }`"));
        };
        let field = |id: &Ident| fields.named.iter().find(|f| f.ident.as_ref() == Some(id));
        for id in &protected {
            if field(id).is_some() {
                used.push(id);
            }
        }
        let own = field(&pk).ok_or_else(|| Error::new_spanned(v, format!("every kind needs the partition key `{pk}`")))?;
        same_type(&mut pk_ty, &own.ty, &pk)?;
        let kind = match serde_value(&v.attrs, "rename")? {
            Some(n) => n,
            None => variant_name(&name.to_string(), rename_variants.as_deref()).map_err(|m| Error::new_spanned(v, m))?,
        };
        let prefix = format!("{kind}#");
        pk_arms.push(quote!(#ty::#name { #pk, .. } => #kp(#pk)));

        let snake = snake_case(&name.to_string());
        let key_fn = quote::format_ident!("{snake}_key");
        let keys_fn = quote::format_ident!("{snake}_keys");
        let own_pk = &own.ty;
        match sk.as_ref().and_then(|sk| field(sk).map(|f| (sk, &f.ty))) {
            Some((sk, sk_ty)) => {
                sk_arms.push(quote!(#ty::#name { #sk, .. } => ::std::format!("{}{}", #prefix, #kp(#sk))));
                fns.push(quote! {
                    /// The key of one document of this kind.
                    pub fn #key_fn(#pk: &#own_pk, #sk: &#sk_ty) -> ::rondine::key::Key<Self> {
                        ::rondine::key::Key::from_parts(#kp(#pk), ::std::format!("{}{}", #prefix, #kp(#sk)))
                    }
                });
            }
            None => {
                sk_arms.push(quote!(#ty::#name { .. } => #string::from(#prefix)));
                fns.push(quote! {
                    /// The key of the one document of this kind in a partition.
                    pub fn #key_fn(#pk: &#own_pk) -> ::rondine::key::Key<Self> {
                        ::rondine::key::Key::from_parts(#kp(#pk), #string::from(#prefix))
                    }
                });
            }
        }
        fns.push(quote! {
            /// Only documents of this kind, for `sort_key` of a query of one partition.
            pub fn #keys_fn() -> ::rondine::key::SortKey {
                ::rondine::key::SortKey::BeginsWith(#string::from(#prefix))
            }
        });

        // a kind without the index's field is not in the index
        let mut keys = Vec::new();
        let mut binds: Vec<&Ident> = Vec::new();
        for (ix, seen) in indexes.iter().zip(&mut index_tys) {
            let Some(f) = field(&ix.pk) else { continue };
            same_type(seen, &f.ty, &ix.pk)?;
            let (ix_name, ipk) = (ix.name.to_string(), &ix.pk);
            let isk = match &ix.sk {
                Some(isk) if field(isk).is_none() => {
                    return Err(Error::new_spanned(v, format!("the index `{ix_name}` contains this kind through `{ipk}`, so it needs `{isk}` too")));
                }
                Some(isk) => quote!(#kp(#isk)),
                None => quote!(#string::new()),
            };
            binds.extend(std::iter::once(ipk).chain(&ix.sk));
            keys.push(quote!(::rondine::entity::IndexKey { index: #string::from(#ix_name), pk: #kp(#ipk), sk: #isk }));
        }
        binds.sort();
        binds.dedup();
        index_arms.push(quote!(#ty::#name { #(#binds,)* .. } => ::std::vec![#(#keys),*]));
        ttl_arms.push(match ttl.as_ref().filter(|t| field(t).is_some()) {
            Some(t) => quote!(#ty::#name { #t, .. } => ::rondine::entity::TtlField::ttl(#t)),
            None => quote!(#ty::#name { .. } => ::std::option::Option::None),
        });

        let rename = serde_value(&v.attrs, "rename_all")?.or_else(|| rename_fields.clone());
        let handles = quote::format_ident!("__CmFields{}{}", ty, name);
        let (mut decls, mut inits) = (Vec::new(), Vec::new());
        for f in &fields.named {
            let Some(id) = &f.ident else { continue };
            let Some(json_name) = serde_field_name(f, rename.as_deref())? else { continue };
            let fty = &f.ty;
            let mark = if protected.contains(&id) {
                quote!(::rondine::patch::KeyField)
            } else if is_encrypted(fty) {
                if !encrypted.contains(&json_name) {
                    encrypted.push(json_name.clone());
                }
                quote!(::rondine::patch::EncryptedField)
            } else {
                quote!(::rondine::patch::Patchable)
            };
            decls.push(quote!(#vis #id: ::rondine::patch::Field<#ty, #fty, #mark>));
            inits.push(quote!(#id: ::rondine::patch::Field::of_kind(#json_name, #prefix)));
        }
        structs.push(quote! {
            #[doc(hidden)]
            #[allow(non_camel_case_types, dead_code)]
            #vis struct #handles { #(#decls),* }
        });
        all_decls.push(quote!(#vis #name: #handles));
        all_inits.push(quote!(#name: #handles { #(#inits),* }));
    }
    if let Some(missing) = protected.iter().find(|p| !used.contains(p)) {
        return Err(Error::new_spanned(missing, format!("no kind of `{ty}` has a field `{missing}`")));
    }

    let (pk_str, sk_str) = (pk.to_string(), sk.as_ref().map_or_else(|| "kind".to_owned(), |s| s.to_string()));
    let option = |id: &Option<Ident>| match id.as_ref().map(|i| i.to_string()) {
        Some(s) => quote!(::std::option::Option::Some(#s)),
        None => quote!(::std::option::Option::None),
    };
    let ttl_desc = option(&ttl);
    let index_descs = indexes.iter().map(|ix| {
        let (name, ipk, isk) = (ix.name.to_string(), ix.pk.to_string(), option(&ix.sk));
        quote!(::rondine::entity::IndexDescriptor { name: #name, partition_key: #ipk, sort_key: #isk })
    });
    let index_fns = indexes.iter().zip(&index_tys).map(|(ix, ity)| {
        let (name, name_str, ipk) = (&ix.name, ix.name.to_string(), &ix.pk);
        quote! {
            /// One partition of the index.
            pub fn #name(#ipk: &#ity) -> ::rondine::key::IndexPartition<Self> {
                ::rondine::key::IndexPartition::from_key(#name_str, #kp(#ipk))
            }
        }
    });
    let fields_ty = quote::format_ident!("__CmFields{}", ty);
    Ok(quote! {
        #(#structs)*
        #[doc(hidden)]
        #[allow(non_snake_case, non_camel_case_types, dead_code)]
        #vis struct #fields_ty { #(#all_decls),* }

        impl ::rondine::resource::Resource for #ty {
            const KIND: ::rondine::resource::ResourceKind = ::rondine::resource::ResourceKind::Table;
            const NAME: &'static str = #table;
        }

        impl ::rondine::entity::Entity for #ty {
            const TABLE: &'static str = #table;
            const ENCRYPTED: &'static [&'static str] = &[#(#encrypted),*];
            fn descriptor() -> ::rondine::entity::TableDescriptor {
                ::rondine::entity::TableDescriptor {
                    name: #table,
                    partition_key: #pk_str,
                    sort_key: ::std::option::Option::Some(#sk_str),
                    indexes: ::std::vec![#(#index_descs),*],
                    ttl: #ttl_desc,
                    replicate: #replicate,
                    encrypted: &[#(#encrypted),*],
                    keys: ::rondine::entity::KeysFn::of::<Self>(),
                }
            }
            fn partition_key(&self) -> #string {
                match self { #(#pk_arms),* }
            }
            fn sort_key(&self) -> #string {
                match self { #(#sk_arms),* }
            }
            fn index_keys(&self) -> ::std::vec::Vec<::rondine::entity::IndexKey> {
                match self { #(#index_arms),* }
            }
            fn expires_at(&self) -> ::std::option::Option<::rondine::time::Timestamp> {
                match self { #(#ttl_arms),* }
            }
        }

        impl #ty {
            #[doc(hidden)]
            pub fn __rn_fields() -> #fields_ty {
                #fields_ty { #(#all_inits),* }
            }

            /// One partition of the table, with documents of every kind.
            pub fn partition(#pk: &#pk_ty) -> ::rondine::key::Partition<Self> {
                ::rondine::key::Partition::from_key(#kp(#pk))
            }

            #(#fns)*
            #(#index_fns)*
        }
    })
}

/// Whether a field is written as `Encrypted<..>` or `Option<Encrypted<..>>`. What hides behind another name is
/// found when a document is written.
fn is_encrypted(ty: &Type) -> bool {
    let Type::Path(p) = ty else { return false };
    let Some(last) = p.path.segments.last() else { return false };
    match &last.arguments {
        _ if last.ident == "Encrypted" => true,
        syn::PathArguments::AngleBracketed(a) if last.ident == "Option" => {
            a.args.iter().any(|a| matches!(a, syn::GenericArgument::Type(Type::Path(p)) if p.path.segments.last().is_some_and(|s| s.ident == "Encrypted")))
        }
        _ => false,
    }
}

/// Fields that make up a key must have one type in every kind.
fn same_type<'a>(seen: &mut Option<&'a Type>, ty: &'a Type, field: &Ident) -> Result<()> {
    match seen {
        Some(first) if quote!(#first).to_string() != quote!(#ty).to_string() => Err(Error::new_spanned(ty, format!("`{field}` needs the same type in every kind"))),
        _ => {
            *seen = Some(ty);
            Ok(())
        }
    }
}

pub fn key_part(input: DeriveInput) -> Result<TokenStream> {
    no_generics(&input, "KeyPart")?;
    let ty = &input.ident;
    match &input.data {
        Data::Struct(DataStruct { fields: Fields::Unnamed(f), .. }) if f.unnamed.len() == 1 => {
            let inner = &f.unnamed[0].ty;
            Ok(quote! {
                impl ::rondine::key::KeyPart for #ty {
                    fn key_part(&self) -> ::std::string::String {
                        ::rondine::key::KeyPart::key_part(&self.0)
                    }
                }
                impl ::rondine::http::PathParam for #ty {
                    fn from_param(s: &str) -> ::std::result::Result<Self, ::std::string::String> {
                        <#inner as ::rondine::http::PathParam>::from_param(s).map(#ty)
                    }
                }
                impl ::rondine::http::FromPathParams for #ty {
                    fn from_path_params(
                        p: &[(::std::string::String, ::std::string::String)],
                    ) -> ::std::result::Result<Self, ::rondine::http::ApiError> {
                        ::rondine::http::param_at(p, 0, 1)
                    }
                }
            })
        }
        Data::Enum(e) => {
            let mut names = Vec::new();
            let mut idents = Vec::new();
            for v in &e.variants {
                if !matches!(v.fields, Fields::Unit) {
                    return Err(Error::new_spanned(v, "#[derive(KeyPart)] on an enum needs unit variants only"));
                }
                idents.push(&v.ident);
                names.push(snake_case(&v.ident.to_string()));
            }
            let expected = names.join(", ");
            Ok(quote! {
                impl ::rondine::key::KeyPart for #ty {
                    fn key_part(&self) -> ::std::string::String {
                        match self { #(#ty::#idents => ::std::string::String::from(#names)),* }
                    }
                }
                impl ::rondine::http::PathParam for #ty {
                    fn from_param(s: &str) -> ::std::result::Result<Self, ::std::string::String> {
                        match s {
                            #(#names => ::std::result::Result::Ok(#ty::#idents),)*
                            other => ::std::result::Result::Err(::std::format!("`{}` is not one of: {}", other, #expected)),
                        }
                    }
                }
                impl ::rondine::http::FromPathParams for #ty {
                    fn from_path_params(
                        p: &[(::std::string::String, ::std::string::String)],
                    ) -> ::std::result::Result<Self, ::rondine::http::ApiError> {
                        ::rondine::http::param_at(p, 0, 1)
                    }
                }
            })
        }
        _ => Err(Error::new_spanned(ty, "#[derive(KeyPart)] needs a newtype struct `struct Id(String)` or an enum of unit variants")),
    }
}

pub fn bucket(input: DeriveInput) -> Result<TokenStream> {
    no_generics(&input, "Bucket")?;
    let ty = &input.ident;
    let attr = input
        .attrs
        .iter()
        .find(|a| a.path().is_ident("bucket"))
        .ok_or_else(|| Error::new_spanned(ty, "missing #[bucket(name = \"...\")]"))?;
    let mut name: Option<LitStr> = None;
    let mut replicate = false;
    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("name") {
            name = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("replicate") {
            replicate = meta.value()?.parse::<LitBool>()?.value;
        } else {
            return Err(meta.error("expected `name` or `replicate`"));
        }
        Ok(())
    })?;
    let name = name.ok_or_else(|| Error::new_spanned(attr, "missing `name = \"...\"`"))?;
    validate_resource_name("bucket", &name.value()).map_err(|m| Error::new_spanned(&name, m))?;
    Ok(quote! {
        impl ::rondine::resource::Resource for #ty {
            const KIND: ::rondine::resource::ResourceKind = ::rondine::resource::ResourceKind::Bucket;
            const NAME: &'static str = #name;
        }

        impl ::rondine::blob::Bucket for #ty {
            const NAME: &'static str = #name;
            fn descriptor() -> ::rondine::blob::BucketDescriptor {
                ::rondine::blob::BucketDescriptor { name: #name, replicate: #replicate }
            }
        }
    })
}

pub fn message(input: DeriveInput) -> Result<TokenStream> {
    no_generics(&input, "Message")?;
    let ty = &input.ident;
    let attr = input
        .attrs
        .iter()
        .find(|a| a.path().is_ident("message"))
        .ok_or_else(|| Error::new_spanned(ty, "missing #[message(queue = \"...\")]"))?;
    let mut queue: Option<LitStr> = None;
    let mut max_attempts: u32 = 5;
    attr.parse_nested_meta(|meta| {
        if meta.path.is_ident("queue") {
            queue = Some(meta.value()?.parse()?);
        } else if meta.path.is_ident("max_attempts") {
            let lit: LitInt = meta.value()?.parse()?;
            max_attempts = lit.base10_parse()?;
            if !(1..=100).contains(&max_attempts) {
                return Err(Error::new_spanned(lit, "max_attempts must be between 1 and 100"));
            }
        } else {
            return Err(meta.error("expected `queue` or `max_attempts`"));
        }
        Ok(())
    })?;
    let queue = queue.ok_or_else(|| Error::new_spanned(attr, "missing `queue = \"...\"`"))?;
    validate_resource_name("queue", &queue.value()).map_err(|m| Error::new_spanned(&queue, m))?;
    Ok(quote! {
        impl ::rondine::resource::Resource for #ty {
            const KIND: ::rondine::resource::ResourceKind = ::rondine::resource::ResourceKind::Queue;
            const NAME: &'static str = #queue;
        }

        impl ::rondine::queue::Message for #ty {
            const QUEUE: &'static str = #queue;
            const MAX_ATTEMPTS: u32 = #max_attempts;
        }
    })
}

/// `#[serde(<name> = "...")]`, such as `rename_all`, if any.
fn serde_value(attrs: &[syn::Attribute], name: &str) -> Result<Option<String>> {
    let mut out = None;
    for a in attrs.iter().filter(|a| a.path().is_ident("serde")) {
        a.parse_nested_meta(|m| {
            if m.path.is_ident(name) {
                if m.input.peek(syn::Token![=]) {
                    out = Some(m.value()?.parse::<LitStr>()?.value());
                } else {
                    m.parse_nested_meta(|inner| {
                        let v = inner.value()?.parse::<LitStr>()?.value();
                        if inner.path.is_ident("serialize") {
                            out = Some(v);
                        }
                        Ok(())
                    })?;
                }
            } else if m.input.peek(syn::Token![=]) {
                let _: syn::Expr = m.value()?.parse()?;
            } else if m.input.peek(syn::token::Paren) {
                m.parse_nested_meta(|inner| {
                    if inner.input.peek(syn::Token![=]) {
                        let _: syn::Expr = inner.value()?.parse()?;
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })?;
    }
    Ok(out)
}

/// The serialized name of a field, or `None` if serde skips or flattens it.
fn serde_field_name(f: &syn::Field, rename_all: Option<&str>) -> Result<Option<String>> {
    let id = f.ident.as_ref().expect("named field").to_string();
    let id = id.strip_prefix("r#").unwrap_or(&id).to_owned();
    let mut name = None;
    let mut skip = false;
    for a in f.attrs.iter().filter(|a| a.path().is_ident("serde")) {
        a.parse_nested_meta(|m| {
            if m.path.is_ident("rename") {
                if m.input.peek(syn::Token![=]) {
                    name = Some(m.value()?.parse::<LitStr>()?.value());
                } else {
                    m.parse_nested_meta(|inner| {
                        let v = inner.value()?.parse::<LitStr>()?.value();
                        if inner.path.is_ident("serialize") {
                            name = Some(v);
                        }
                        Ok(())
                    })?;
                }
            } else if m.path.is_ident("skip") || m.path.is_ident("skip_serializing") || m.path.is_ident("flatten") {
                skip = true;
            } else if m.input.peek(syn::Token![=]) {
                let _: syn::Expr = m.value()?.parse()?;
            } else if m.input.peek(syn::token::Paren) {
                m.parse_nested_meta(|inner| {
                    if inner.input.peek(syn::Token![=]) {
                        let _: syn::Expr = inner.value()?.parse()?;
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })?;
    }
    if skip {
        return Ok(None);
    }
    if let Some(n) = name {
        return Ok(Some(n));
    }
    Ok(Some(match rename_all {
        Some(rule) => apply_rename_rule(&id, rule).map_err(|m| Error::new_spanned(f, m))?,
        None => id,
    }))
}

/// serde's name of an enum variant.
fn variant_name(variant: &str, rule: Option<&str>) -> std::result::Result<String, String> {
    match rule {
        None | Some("PascalCase") => Ok(variant.to_owned()),
        Some("lowercase") => Ok(variant.to_lowercase()),
        Some("UPPERCASE") => Ok(variant.to_uppercase()),
        Some(rule) => {
            let mut snake = String::new();
            for (i, c) in variant.char_indices() {
                if i > 0 && c.is_uppercase() {
                    snake.push('_');
                }
                snake.extend(c.to_lowercase());
            }
            apply_rename_rule(&snake, rule)
        }
    }
}

/// serde's `rename_all` rules, applied to a snake_case field name.
fn apply_rename_rule(field: &str, rule: &str) -> std::result::Result<String, String> {
    let words: Vec<&str> = field.split('_').filter(|w| !w.is_empty()).collect();
    let cap = |w: &str| {
        let mut c = w.chars();
        c.next().map(|f| f.to_uppercase().collect::<String>() + c.as_str()).unwrap_or_default()
    };
    Ok(match rule {
        "lowercase" => field.to_lowercase(),
        "UPPERCASE" => field.to_uppercase(),
        "snake_case" => field.to_owned(),
        "SCREAMING_SNAKE_CASE" => field.to_uppercase(),
        "kebab-case" => field.replace('_', "-"),
        "SCREAMING-KEBAB-CASE" => field.replace('_', "-").to_uppercase(),
        "PascalCase" => words.iter().map(|w| cap(w)).collect(),
        "camelCase" => {
            let pascal: String = words.iter().map(|w| cap(w)).collect();
            let mut c = pascal.chars();
            c.next().map(|f| f.to_lowercase().collect::<String>() + c.as_str()).unwrap_or_default()
        }
        other => return Err(format!("unsupported serde rename_all rule `{other}`")),
    })
}

#[cfg(test)]
mod rename_tests {
    use super::apply_rename_rule;
    #[test]
    fn rules() {
        assert_eq!(apply_rename_rule("total_cents", "camelCase").unwrap(), "totalCents");
        assert_eq!(apply_rename_rule("total_cents", "PascalCase").unwrap(), "TotalCents");
        assert_eq!(apply_rename_rule("total_cents", "kebab-case").unwrap(), "total-cents");
        assert_eq!(apply_rename_rule("total_cents", "SCREAMING_SNAKE_CASE").unwrap(), "TOTAL_CENTS");
    }
}
