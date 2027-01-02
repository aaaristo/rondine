use crate::util::{check_cron, route_params};
use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote, quote_spanned};
use syn::parse::{Parse, ParseStream, Parser};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::{Error, Expr, FnArg, GenericArgument, Ident, ItemFn, LitStr, Meta, PathArguments, Result, Token, Type};

struct EndpointArgs {
    method: Ident,
    path: LitStr,
    /// Seconds.
    timeout: Option<u64>,
    mcp: Option<McpArgs>,
}

/// `mcp(name = "..", ..)`: everything in it is optional.
struct McpArgs {
    at: Span,
    name: Option<LitStr>,
    title: Option<Expr>,
    description: Option<Expr>,
    inputs: Vec<(Ident, Expr)>,
    /// `read_only` and so on.
    hints: Vec<(Ident, Expr)>,
}

const HINTS: [&str; 4] = ["read_only", "destructive", "idempotent", "open_world"];
const MCP_USAGE: &str = "expected `name`, `title`, `description`, `inputs(..)`, `read_only`, `destructive`, `idempotent` or `open_world`";

impl McpArgs {
    fn parse(at: Span, input: ParseStream) -> Result<Self> {
        let mut out = McpArgs { at, name: None, title: None, description: None, inputs: Vec::new(), hints: Vec::new() };
        if !input.peek(syn::token::Paren) {
            return Ok(out);
        }
        let inner;
        syn::parenthesized!(inner in input);
        let mut seen: Vec<String> = Vec::new();
        while !inner.is_empty() {
            let key: Ident = inner.parse()?;
            let name = key.to_string();
            if seen.contains(&name) {
                return Err(Error::new_spanned(key, format!("`{name}` is there twice")));
            }
            match name.as_str() {
                "inputs" => {
                    let list;
                    syn::parenthesized!(list in inner);
                    while !list.is_empty() {
                        let input: Ident = list.parse()?;
                        list.parse::<Token![=]>()?;
                        out.inputs.push((input, list.parse()?));
                        if !list.is_empty() {
                            list.parse::<Token![,]>()?;
                        }
                    }
                }
                "name" => {
                    inner.parse::<Token![=]>()?;
                    let tool: LitStr = inner.parse()?;
                    let valid = |b: u8| b.is_ascii_alphanumeric() || b"_-.".contains(&b);
                    if !(1..=128).contains(&tool.value().len()) || !tool.value().bytes().all(valid) {
                        return Err(Error::new_spanned(tool, "a tool name has 1 to 128 characters of [A-Za-z0-9_.-]"));
                    }
                    out.name = Some(tool);
                }
                "title" | "description" => {
                    inner.parse::<Token![=]>()?;
                    let text = Some(inner.parse()?);
                    if name == "title" { out.title = text } else { out.description = text }
                }
                hint if HINTS.contains(&hint) => {
                    inner.parse::<Token![=]>()?;
                    out.hints.push((key, inner.parse()?));
                }
                _ => return Err(Error::new_spanned(key, MCP_USAGE)),
            }
            seen.push(name);
            if !inner.is_empty() {
                inner.parse::<Token![,]>()?;
            }
        }
        Ok(out)
    }
}

impl Parse for EndpointArgs {
    fn parse(input: ParseStream) -> Result<Self> {
        let method: Ident = input.parse()?;
        let path: LitStr = input.parse()?;
        let (mut timeout, mut mcp) = (None, None);
        let expected = "expected `#[endpoint(METHOD \"/path\")]`, optionally with `timeout = 60` and `mcp(..)`";
        while !input.is_empty() {
            input.parse::<Token![,]>().map_err(|e| Error::new(e.span(), expected))?;
            if input.is_empty() {
                break;
            }
            let key: Ident = input.parse()?;
            if key == "timeout" && timeout.is_none() {
                input.parse::<Token![=]>()?;
                let secs: syn::LitInt = input.parse()?;
                timeout = Some(timeout_secs(&secs)?);
            } else if key == "mcp" && mcp.is_none() {
                mcp = Some(McpArgs::parse(key.span(), input)?);
            } else {
                return Err(Error::new_spanned(key, expected));
            }
        }
        Ok(EndpointArgs { method, path, timeout, mcp })
    }
}

/// The text of a function's doc comment.
fn docs(func: &ItemFn) -> Option<String> {
    let lines = func.attrs.iter().filter(|a| a.path().is_ident("doc")).filter_map(|a| match &a.meta {
        Meta::NameValue(nv) => match &nv.value {
            Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }) => Some(s.value()),
            _ => None,
        },
        _ => None,
    });
    let lines: Vec<String> = lines.flat_map(|l| l.split('\n').map(|l| l.strip_prefix(' ').unwrap_or(l).trim_end().to_owned()).collect::<Vec<_>>()).collect();
    let text = lines.join("\n").trim().to_owned();
    (!text.is_empty()).then_some(text)
}

/// The JSON type of a parameter of the path. Everything that isn't a number or a `bool` is written as text.
fn path_type(ty: &Type) -> &'static str {
    let Type::Path(p) = ty else { return "string" };
    match p.path.segments.last().map(|s| s.ident.to_string()).as_deref() {
        Some("u8" | "u16" | "u32" | "u64" | "usize" | "i32" | "i64") => "integer",
        Some("bool") => "boolean",
        _ => "string",
    }
}

/// `.tool(..)` of the endpoint.
fn as_tool(mcp: &McpArgs, method: &Ident, func: &ItemFn, tys: &[Type], params: &[String]) -> Result<TokenStream> {
    let name = mcp.name.as_ref().map_or_else(|| func.sig.ident.to_string(), LitStr::value);
    let description = match (&mcp.description, docs(func)) {
        (Some(d), _) => quote!(#d),
        (None, Some(d)) => quote!(#d),
        (None, None) => return Err(Error::new(mcp.at, "a tool needs a description: a doc comment on the function, or `mcp(description = \"..\")`")),
    };
    let title = mcp.title.as_ref().map_or_else(|| quote!(::std::option::Option::None), |t| quote!(::std::option::Option::Some(#t)));
    let hints = mcp.hints.iter().map(|(k, v)| quote!(#k: ::std::option::Option::Some(#v)));
    let described = mcp.inputs.iter().map(|(k, v)| {
        let k = k.to_string();
        quote!((#k, #v))
    });
    let types: Vec<&Type> = match tys.iter().find_map(|t| generic_of(t, "Path")) {
        Some(Type::Tuple(t)) => t.elems.iter().collect(),
        Some(t) => vec![t],
        None => Vec::new(),
    };
    let path = params.iter().enumerate().map(|(i, p)| {
        let ty = types.get(i).map_or("string", |t| path_type(t));
        quote!(.path(#p, #ty))
    });
    let parts = tys.iter().filter_map(|t| {
        let body = generic_of(t, "Json").or_else(|| generic_of(t, "Request"));
        let query = generic_of(t, "Query");
        body.map(|t| quote_spanned!(t.span()=> .body::<#t>())).or_else(|| query.map(|t| quote_spanned!(t.span()=> .query::<#t>())))
    });
    Ok(quote! {
        .tool(::rondine::app::EndpointTool {
            name: #name,
            title: #title,
            description: #description,
            hints: ::rondine::app::Hints { #(#hints,)* ..::rondine::app::Hints::of(&::rondine::http::Method::#method) },
            described: &[#(#described),*],
            inputs: || ::rondine_mcp::inputs::Schemas::default() #(#path)* #(#parts)* .done(),
        })
    })
}

fn timeout_secs(secs: &syn::LitInt) -> Result<u64> {
    match secs.base10_parse::<u64>()? {
        n @ 1..=225 => Ok(n),
        _ => Err(Error::new_spanned(secs, "the timeout is 1 to 225 seconds, which is what every cloud allows")),
    }
}

/// Checks the common shape of handler functions and returns the argument types.
fn handler_args(func: &ItemFn, what: &str) -> Result<Vec<Type>> {
    if func.sig.asyncness.is_none() {
        return Err(Error::new_spanned(func.sig.fn_token, format!("{what} functions must be `async fn`")));
    }
    if !func.sig.generics.params.is_empty() {
        return Err(Error::new_spanned(&func.sig.generics, format!("{what} functions cannot be generic")));
    }
    func.sig
        .inputs
        .iter()
        .map(|a| match a {
            FnArg::Typed(pt) => Ok((*pt.ty).clone()),
            FnArg::Receiver(r) => Err(Error::new_spanned(r, format!("{what} functions cannot take `self`"))),
        })
        .collect()
}

/// `Wrapper<Inner>` → `Some(Inner)` when the last path segment is `wrapper`.
fn generic_of<'a>(ty: &'a Type, wrapper: &str) -> Option<&'a Type> {
    let Type::Path(tp) = ty else { return None };
    let seg = tp.path.segments.last()?;
    if seg.ident != wrapper {
        return None;
    }
    let PathArguments::AngleBracketed(args) = &seg.arguments else { return None };
    args.args.iter().find_map(|a| match a {
        GenericArgument::Type(t) => Some(t),
        _ => None,
    })
}

/// The unit struct that replaces the function, plus the function as `Name::call`.
fn struct_and_call(func: &ItemFn) -> TokenStream {
    let vis = &func.vis;
    let name = &func.sig.ident;
    let mut sig = func.sig.clone();
    sig.ident = Ident::new("call", name.span());
    let attrs = &func.attrs;
    let block = &func.block;
    quote! {
        #(#attrs)*
        #[allow(non_camel_case_types)]
        #[derive(Debug, Clone, Copy)]
        #vis struct #name;

        impl #name {
            #[doc(hidden)]
            #[allow(clippy::too_many_arguments)]
            #vis #sig #block
        }
    }
}

pub fn endpoint(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let args: EndpointArgs = syn::parse2(attr)?;
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "endpoint")?;

    let method_str = args.method.to_string();
    if !["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"].contains(&method_str.as_str()) {
        return Err(Error::new_spanned(&args.method, "expected GET, POST, PUT, PATCH, DELETE, HEAD or OPTIONS"));
    }
    let path = args.path.value();
    let params = route_params(&path).map_err(|m| Error::new_spanned(&args.path, m))?;

    // compile-time check: the Path extractor must take exactly the route's parameters
    for ty in &tys {
        if let Some(inner) = generic_of(ty, "Path") {
            let n = match inner {
                Type::Tuple(t) => t.elems.len(),
                _ => 1,
            };
            if n != params.len() {
                let listed = params.iter().map(|p| format!("{{{p}}}")).collect::<Vec<_>>().join(", ");
                return Err(Error::new_spanned(
                    ty,
                    format!(
                        "route `{path}` has {} path parameter(s) [{listed}] but this Path extracts {n}",
                        params.len()
                    ),
                ));
            }
        }
    }

    let name = &func.sig.ident;
    let name_str = name.to_string();
    let method = &args.method;
    let arg_idents: Vec<Ident> = (0..tys.len()).map(|i| format_ident!("__arg{}", i)).collect();
    let extracts = tys.iter().zip(&arg_idents).map(|(ty, id)| {
        quote_spanned! {ty.span()=>
            let #id = match <#ty as ::rondine::http::FromRequest>::from_request(&__req, &__ctx) {
                ::std::result::Result::Ok(v) => v,
                ::std::result::Result::Err(e) => return ::rondine::http::IntoResponse::into_response(e),
            };
        }
    });
    let def = struct_and_call(&func);
    let timeout = args.timeout.map(|s| quote!(.timeout(::std::time::Duration::from_secs(#s))));
    let tool = args.mcp.as_ref().map(|m| as_tool(m, method, &func, &tys, &params)).transpose()?;

    Ok(quote! {
        #def

        impl ::rondine::app::IntoEndpoint for #name {
            fn into_endpoint(self) -> ::rondine::app::EndpointDef {
                ::rondine::app::EndpointDef::new(
                    ::rondine::http::Method::#method,
                    #path,
                    #name_str,
                    |__ctx: ::rondine::Ctx, __req: ::rondine::http::RawRequest|
                        -> ::rondine::BoxFuture<'static, ::rondine::http::RawResponse> {
                        ::std::boxed::Box::pin(async move {
                            #(#extracts)*
                            ::rondine::http::IntoResponse::into_response(#name::call(#(#arg_idents),*).await)
                        })
                    },
                )
                #timeout
                #tool
                #(.takes(<#tys as ::rondine::http::FromRequest>::USER))*
            }
        }
    })
}

fn two_args(func: &ItemFn, tys: &[Type], what: &str, second: &str) -> Result<()> {
    if tys.len() != 2 {
        return Err(Error::new_spanned(
            &func.sig.inputs,
            format!("{what} functions take exactly two arguments: `(ctx: Ctx, {second})`"),
        ));
    }
    Ok(())
}

pub fn on_change(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let metas = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(attr)?;
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "on_change")?;
    two_args(&func, &tys, "on_change", "change: Change<Entity>")?;

    let mut entity: Option<Type> = None;
    let mut origin = quote!(Local);
    for m in metas {
        match m {
            Meta::Path(p) => entity = Some(Type::Path(syn::TypePath { qself: None, path: p })),
            Meta::NameValue(nv) if nv.path.is_ident("origin") => {
                let v = match &nv.value {
                    Expr::Path(p) => p.path.get_ident().map(|i| i.to_string()),
                    _ => None,
                };
                origin = match v.as_deref() {
                    Some("local") => quote!(Local),
                    Some("any") => quote!(Any),
                    _ => return Err(Error::new_spanned(nv.value, "expected `origin = local` or `origin = any`")),
                };
            }
            other => return Err(Error::new_spanned(other, "expected an entity type and/or `origin = local|any`")),
        }
    }
    let inferred = generic_of(&tys[1], "Change")
        .cloned()
        .ok_or_else(|| Error::new_spanned(&tys[1], "the second argument must be `Change<YourEntity>`"))?;
    let entity = entity.unwrap_or(inferred);

    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::app::IntoChangeHandler for #name {
            fn into_change_handler(self) -> ::rondine::app::ChangeHandlerDef {
                ::rondine::app::ChangeHandlerDef::new::<#entity, _>(
                    #name_str,
                    ::rondine::change::ChangeOrigin::#origin,
                    |__ctx, __change| -> ::rondine::BoxFuture<'static, ::rondine::Result<()>> {
                        ::std::boxed::Box::pin(async move {
                            ::rondine::app::HandlerResult::into_result(#name::call(__ctx, __change).await)
                        })
                    },
                )
            }
        }
    })
}

pub fn on_message(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    if !attr.is_empty() {
        return Err(Error::new(Span::call_site(), "#[on_message] takes no arguments; the queue comes from the message type"));
    }
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "on_message")?;
    two_args(&func, &tys, "on_message", "message: YourMessage")?;
    let msg = &tys[1];
    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::app::IntoMessageHandler for #name {
            fn into_message_handler(self) -> ::rondine::app::MessageHandlerDef {
                ::rondine::app::MessageHandlerDef::new::<#msg, _>(
                    #name_str,
                    |__ctx, __msg| -> ::rondine::BoxFuture<'static, ::rondine::Result<()>> {
                        ::std::boxed::Box::pin(async move {
                            ::rondine::app::HandlerResult::into_result(#name::call(__ctx, __msg).await)
                        })
                    },
                )
            }
        }
    })
}

pub fn on_upload(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let metas = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(attr)?;
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "on_upload")?;
    two_args(&func, &tys, "on_upload", "file: BlobRef")?;

    let mut bucket = None;
    let mut prefix = LitStr::new("", Span::call_site());
    for m in metas {
        match m {
            Meta::Path(p) if bucket.is_none() => bucket = Some(p),
            Meta::NameValue(nv) if nv.path.is_ident("prefix") => match nv.value {
                Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }) => prefix = s,
                other => return Err(Error::new_spanned(other, "expected `prefix = \"raw/\"`")),
            },
            other => return Err(Error::new_spanned(other, "expected one bucket and optionally `prefix = \"raw/\"`")),
        }
    }
    let bucket = bucket.ok_or_else(|| Error::new(Span::call_site(), "name the bucket: `#[on_upload(Photos)]`"))?;
    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::app::IntoUploadHandler for #name {
            fn into_upload_handler(self) -> ::rondine::app::UploadHandlerDef {
                ::rondine::app::UploadHandlerDef::new::<#bucket, _>(
                    #name_str,
                    #prefix,
                    |__ctx, __file| -> ::rondine::BoxFuture<'static, ::rondine::Result<()>> {
                        ::std::boxed::Box::pin(async move {
                            ::rondine::app::HandlerResult::into_result(#name::call(__ctx, __file).await)
                        })
                    },
                )
            }
        }
    })
}

pub fn on_email(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let usage = |_| Error::new(Span::call_site(), "name the mailbox: `#[on_email(SUPPORT)]`");
    let mailbox: syn::ExprPath = syn::parse2(attr).map_err(usage)?;
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "on_email")?;
    two_args(&func, &tys, "on_email", "mail: Received")?;
    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine_email::IntoEmailHandler for #name {
            fn into_email_handler(self) -> ::rondine_email::EmailHandler {
                ::rondine_email::EmailHandler::new(
                    #name_str,
                    #mailbox,
                    |__ctx, __mail| -> ::rondine::BoxFuture<'static, ::rondine::Result<()>> {
                        ::std::boxed::Box::pin(async move {
                            ::rondine::app::HandlerResult::into_result(#name::call(__ctx, __mail).await)
                        })
                    },
                )
            }
        }
    })
}

pub fn schedule(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let metas = Punctuated::<Meta, Token![,]>::parse_terminated.parse2(attr)?;
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "schedule")?;
    two_args(&func, &tys, "schedule", "tick: Tick")?;

    let mut cron: Option<LitStr> = None;
    let mut run = quote!(OnceGlobally);
    for m in metas {
        match m {
            Meta::NameValue(nv) if nv.path.is_ident("cron") => match &nv.value {
                Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }) => {
                    check_cron(&s.value()).map_err(|msg| Error::new_spanned(s, msg))?;
                    cron = Some(s.clone());
                }
                other => return Err(Error::new_spanned(other, "expected `cron = \"m h dom mon dow\"`")),
            },
            Meta::NameValue(nv) if nv.path.is_ident("run") => {
                let v = match &nv.value {
                    Expr::Path(p) => p.path.get_ident().map(|i| i.to_string()),
                    _ => None,
                };
                run = match v.as_deref() {
                    Some("once_globally") => quote!(OnceGlobally),
                    Some("every_region") => quote!(EveryRegion),
                    _ => return Err(Error::new_spanned(nv.value, "expected `run = once_globally` or `run = every_region`")),
                };
            }
            other => return Err(Error::new_spanned(other, "expected `cron = \"...\"` and optionally `run = once_globally|every_region`")),
        }
    }
    let cron = cron.ok_or_else(|| Error::new(Span::call_site(), "missing `cron = \"...\"`"))?;
    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::app::IntoSchedule for #name {
            fn into_schedule(self) -> ::rondine::app::ScheduleDef {
                ::rondine::app::ScheduleDef::new(
                    #name_str,
                    #cron,
                    ::rondine::schedule::RunPolicy::#run,
                    |__ctx, __tick| -> ::rondine::BoxFuture<'static, ::rondine::Result<()>> {
                        ::std::boxed::Box::pin(async move {
                            ::rondine::app::HandlerResult::into_result(#name::call(__ctx, __tick).await)
                        })
                    },
                )
            }
        }
    })
}

/// `Result<T>` or `Result<T, E>` → `T`.
fn ok_type(func: &ItemFn, what: &str) -> Result<Type> {
    let wrong = format!("a {what} returns `Result<T>`");
    let syn::ReturnType::Type(_, ty) = &func.sig.output else { return Err(Error::new_spanned(&func.sig, &wrong)) };
    generic_of(ty, "Result").cloned().ok_or_else(|| Error::new_spanned(ty, wrong))
}

pub fn piece(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "piece")?;
    two_args(&func, &tys, "piece", "input: YourInput")?;
    let mut timeout = 25;
    if !attr.is_empty() {
        let nv: syn::MetaNameValue = syn::parse2(attr)?;
        match (&nv.value, nv.path.is_ident("timeout")) {
            (Expr::Lit(syn::ExprLit { lit: syn::Lit::Int(secs), .. }), true) => timeout = timeout_secs(secs)?,
            _ => return Err(Error::new_spanned(nv, "expected `timeout = 60`, in seconds")),
        }
    }
    let (ctx, input, output) = (&tys[0], &tys[1], ok_type(&func, "piece")?);
    let name = &func.sig.ident;
    let name_str = name.to_string();
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine::fan_out::Piece for #name {
            const NAME: &'static str = #name_str;
            const TIMEOUT: u64 = #timeout;
            type Input = #input;
            type Output = #output;
            fn run(ctx: #ctx, input: Self::Input) -> ::rondine::BoxFuture<'static, ::rondine::Result<Self::Output>> {
                ::std::boxed::Box::pin(async move { #name::call(ctx, input).await.map_err(::std::convert::Into::into) })
            }
        }
    })
}

pub fn workflow(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "workflow")?;
    two_args(&func, &tys, "workflow", "input: YourInput")?;
    let name = &func.sig.ident;
    let mut stored = LitStr::new(&name.to_string().replace('_', "-"), name.span());
    if !attr.is_empty() {
        let nv: syn::MetaNameValue = syn::parse2(attr)?;
        match (&nv.value, nv.path.is_ident("name")) {
            (Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }), true) => stored = s.clone(),
            _ => return Err(Error::new_spanned(nv, "expected `name = \"...\"`")),
        }
    }
    let valid = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    if !(1..=40).contains(&stored.value().len()) || !stored.value().bytes().all(valid) {
        return Err(Error::new_spanned(&stored, "a workflow name has 1 to 40 characters of [a-z0-9-]"));
    }
    let (wf, input, output) = (&tys[0], &tys[1], ok_type(&func, "workflow")?);
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine_workflows::Workflow for #name {
            const NAME: &'static str = #stored;
            type Input = #input;
            type Output = #output;
            fn run(wf: #wf, input: Self::Input) -> ::rondine::BoxFuture<'static, ::rondine::Result<Self::Output>> {
                ::std::boxed::Box::pin(async move { #name::call(wf, input).await.map_err(::std::convert::Into::into) })
            }
        }
    })
}

const JOB_USAGE: &str = "expected `name = \"...\"`, `size = \"...\"`, `base = \"...\"` or `secrets`";

pub fn job(attr: TokenStream, item: TokenStream) -> Result<TokenStream> {
    let func: ItemFn = syn::parse2(item)?;
    let tys = handler_args(&func, "job")?;
    if tys.len() != 2 {
        return Err(Error::new_spanned(&func.sig.inputs, "job functions take exactly two arguments: `(job: Job, input: YourInput)`"));
    }
    let name = &func.sig.ident;
    let mut stored = LitStr::new(&name.to_string().replace('_', "-"), name.span());
    let mut size = quote!(Small);
    let mut base = quote!(::std::option::Option::None);
    let mut secrets = false;
    for meta in Punctuated::<syn::Meta, Token![,]>::parse_terminated.parse2(attr)? {
        let nv = match meta {
            syn::Meta::NameValue(nv) => nv,
            syn::Meta::Path(p) if p.is_ident("secrets") => {
                secrets = true;
                continue;
            }
            other => return Err(Error::new_spanned(other, JOB_USAGE)),
        };
        let Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(s), .. }) = &nv.value else {
            return Err(Error::new_spanned(&nv.value, "expected a string"));
        };
        if nv.path.is_ident("name") {
            stored = s.clone();
        } else if nv.path.is_ident("size") {
            size = match s.value().as_str() {
                "small" => quote!(Small),
                "medium" => quote!(Medium),
                "large" => quote!(Large),
                _ => return Err(Error::new_spanned(s, "a job is \"small\", \"medium\" or \"large\"")),
            };
        } else if nv.path.is_ident("base") {
            if s.value().is_empty() || s.value().contains(|c: char| c.is_whitespace() || c.is_ascii_uppercase()) {
                return Err(Error::new_spanned(s, "expected a container image with its digest, such as \"docker.io/library/debian@sha256:...\""));
            }
            base = quote!(::std::option::Option::Some(#s));
        } else {
            return Err(Error::new_spanned(&nv.path, JOB_USAGE));
        }
    }
    let valid = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
    if !(1..=40).contains(&stored.value().len()) || !stored.value().bytes().all(valid) {
        return Err(Error::new_spanned(&stored, "a job name has 1 to 40 characters of [a-z0-9-]"));
    }
    let (job, input, output) = (&tys[0], &tys[1], ok_type(&func, "job")?);
    let def = struct_and_call(&func);
    Ok(quote! {
        #def

        impl ::rondine_jobs::JobFn for #name {
            const NAME: &'static str = #stored;
            const SIZE: ::rondine_jobs::Size = ::rondine_jobs::Size::#size;
            const BASE: ::std::option::Option<&'static str> = #base;
            const SECRETS: bool = #secrets;
            type Input = #input;
            type Output = #output;
            fn run(job: #job, input: Self::Input) -> ::rondine::BoxFuture<'static, ::rondine::Result<Self::Output>> {
                ::std::boxed::Box::pin(async move { #name::call(job, input).await.map_err(::std::convert::Into::into) })
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(attr: &str, item: &str) -> std::result::Result<String, String> {
        endpoint(attr.parse().unwrap(), item.parse().unwrap()).map(|t| t.to_string().replace(' ', "")).map_err(|e| e.to_string())
    }

    #[test]
    fn endpoints_as_tools() {
        let f = "/// Reads it.\nasync fn read(user: User, Path((a, b)): Path<(u32, Key)>) -> String {}";
        assert!(!tool("GET \"/x/{a}/{b}\"", f).unwrap().contains(".tool("), "only with `mcp`");
        let all = tool("GET \"/x/{a}/{b}\", mcp, timeout = 9", f).unwrap();
        for part in ["name:\"read\"", "description:\"Readsit.\"", ".path(\"a\",\"integer\").path(\"b\",\"string\")", "from_secs(9u64)", "Hints::of("] {
            assert!(all.contains(part), "{part}: {all}");
        }
        let all = tool("GET \"/x/{a}/{b}\", mcp(name = \"a.b\", description = TEXT, open_world = !true, inputs(a = \"A\",),)", f).unwrap();
        for part in ["name:\"a.b\"", "description:TEXT", "open_world:::std::option::Option::Some(!true)", "(\"a\",\"A\")"] {
            assert!(all.contains(part), "{part}: {all}");
        }
        for (attr, why) in [
            ("GET \"/x/{a}/{b}\", mcp(name = \"a b\")", "1 to 128 characters"), ("GET \"/x/{a}/{b}\", mcp(readonly = true)", "expected `name`"),
            ("GET \"/x/{a}/{b}\", mcp(title = \"a\", title = \"b\")", "twice"), ("GET \"/x/{a}/{b}\", mcp, mcp", "expected `#[endpoint"), ("GET \"/x/{a}/{b}\", tool", "expected `#[endpoint"),
        ] {
            let e = tool(attr, f).unwrap_err();
            assert!(e.contains(why), "{attr}: {e}");
        }
        assert!(tool("GET \"/x\", mcp", "async fn read(user: User) {}").unwrap_err().contains("needs a description"));
    }
}
