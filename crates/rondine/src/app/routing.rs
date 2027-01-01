//! Routing and answering HTTP requests.

use super::work::elapsed;
use super::handlers::Handler;
use super::{App, EndpointDef};
use crate::cors::Cors;
use crate::ctx::Ctx;
use crate::http::{ApiError, Body, IntoResponse, Method, RawRequest, RawResponse, StatusCode};
use crate::limits::MAX_BODY_BYTES;
use crate::log::{Level, Line, Trace, TRACEPARENT};
use crate::otel::Work;
use crate::sign_in::TakesUser;
use std::time::Duration;

/// The message of the 504 when a request took longer than `deadline`.
pub fn too_late(deadline: Duration) -> String {
    format!("the request took longer than {} s", deadline.as_secs())
}

impl App {
    /// How long this request may take until its response starts. Adapters stop it after that.
    pub fn deadline(&self, req: &RawRequest) -> Duration {
        let endpoint = self.endpoints.iter().find(|e| e.method == req.method && match_route(e.path, &req.path).is_some());
        endpoint.map_or(crate::limits::RESPONSE_DEADLINE, |e| if matches!(e.handler, Handler::OfApp(_)) { super::as_tool::slowest(self) } else { e.timeout })
    }

    /// The longest of all endpoints' deadlines: what a server that stops should wait for running requests.
    pub fn longest_deadline(&self) -> Duration {
        self.endpoints.iter().map(|e| e.timeout).fold(crate::limits::RESPONSE_DEADLINE, Duration::max)
    }

    /// Routes and runs an HTTP request. Also answers browsers' preflight requests and adds the
    /// CORS headers for the websites the environment allows (see [`crate::cors`]).
    pub async fn handle_http(&self, ctx: &Ctx, req: RawRequest) -> RawResponse {
        // only callers the cloud has let in may name the trace; for others it is noted, not used
        let caller = req.header_str(TRACEPARENT).and_then(Trace::parse);
        let trusted = ctx.var(crate::calls::PRIVATE_VAR).is_some_and(|v| v == "1");
        let ctx = &self.work(ctx, caller.filter(|_| trusted)).await;
        ctx.ends_in(self.deadline(&req));
        let copy = ctx.watch.as_ref().map(|w| (w, crate::watch::Request::of(&req)));
        let (method, path, started) = (req.method.clone(), req.path.clone(), ctx.now());
        // the route, not the path: paths have customer numbers and the like in them
        let route = self.endpoints.iter().find(|e| e.method == method && match_route(e.path, &path).is_some()).map(|e| e.path);
        let res = self.answer_http(ctx, req).await.with_header(crate::log::TRACE_HEADER, &ctx.trace().id());
        if let Some((w, req)) = copy {
            w.received(&req, &res);
        }
        let status = res.status.as_u16();
        // files and unknown paths are only noise, unless something broke
        // a tool that broke is an answer with status 200
        let broken = status >= 500 || (status == 200 && res.cause.is_some());
        let level = match (broken, route) {
            (true, _) => Level::Error,
            (_, Some(_)) => Level::Info,
            _ => Level::Debug,
        };
        if let Some(o) = ctx.otel.as_ref().filter(|_| level != Level::Debug) {
            let mut about = vec![("http.request.method", method.to_string()), ("http.response.status_code", status.to_string())];
            about.extend(route.map(|r| ("http.route", r.to_owned())));
            let error = broken.then(|| (status.to_string(), res.cause.clone().unwrap_or_else(|| format!("HTTP {status}"))));
            let name = route.map_or_else(|| method.to_string(), |r| format!("{method} {r}"));
            o.work(ctx, Work { name, kind: "http", started, about, error });
        }
        if ctx.logs(level) {
            let mut line = Line::new(ctx, level, format!("{method} {}", route.unwrap_or("(no route)")))
                .field("kind", "http")
                .field("status", &status)
                .field("ms", &elapsed(ctx, started));
            if let Some(c) = &res.cause {
                line = line.field("error", c);
            }
            if let Some(c) = caller.filter(|_| !trusted) {
                line = line.field("caller_trace", &c.id());
            }
            ctx.write(line);
        }
        res
    }

    async fn answer_http(&self, ctx: &Ctx, req: RawRequest) -> RawResponse {
        let cors = Cors::new(ctx, &req.headers);
        if req.method == Method::OPTIONS {
            let methods: Vec<Method> =
                self.endpoints.iter().filter(|e| match_route(e.path, &req.path).is_some()).map(|e| e.method.clone()).collect();
            // an endpoint the app declares for OPTIONS answers itself
            if !methods.is_empty() && !methods.contains(&Method::OPTIONS) {
                if let Some(res) = cors.preflight(&req, &methods) {
                    return res;
                }
            }
        }
        cors.apply(crate::front::no_store(self.route_http(ctx, req).await))
    }

    async fn route_http(&self, ctx: &Ctx, req: RawRequest) -> RawResponse {
        if req.body.len() > MAX_BODY_BYTES {
            return ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "request body is larger than the portable 6 MB")
                .into_response();
        }
        let mut path_matched = false;
        let mut has_get = false;
        for e in &self.endpoints {
            if let Some(params) = match_route(e.path, &req.path) {
                path_matched = true;
                has_get |= e.method == Method::GET;
                if e.method == req.method {
                    return self.run(ctx, e, req, params).await;
                }
            }
        }
        if !has_get && (req.method == Method::GET || req.method == Method::HEAD) {
            if let Some(res) = self.assets.serve(ctx, &req).await {
                return res;
            }
        }
        if path_matched {
            ApiError::new(StatusCode::METHOD_NOT_ALLOWED, format!("{} is not allowed here", req.method)).into_response()
        } else {
            ApiError::not_found(format!("no route for {}", req.path)).into_response()
        }
    }

    /// Runs one endpoint, after checking the user if it takes one.
    pub(super) async fn run(&self, ctx: &Ctx, e: &EndpointDef, mut req: RawRequest, params: Vec<(String, String)>) -> RawResponse {
        req.set_params(params);
        if e.user != TakesUser::No && matches!(e.handler, Handler::Own(_)) {
            match self.sign_in.check(ctx, &req, e.user).await {
                Ok(user) => req.set_user(user),
                Err(refused) => return *refused,
            }
        }
        let mut res = match &e.handler {
            Handler::Own(h) => h(ctx.clone(), req).await,
            Handler::OfApp(h) => h.handle(self, ctx, req).await,
        };
        match res.body {
            Body::Full(ref b) if b.len() > MAX_BODY_BYTES => {
                return ApiError::internal("response body is larger than the portable 6 MB").into_response();
            }
            Body::Stream(s) => {
                ctx.ends_in(crate::limits::MAX_STREAM_DURATION);
                res.body = Body::Stream(crate::stream::enforce_limits(ctx, s));
            }
            Body::Full(_) => {}
        }
        res
    }
}

/// Checks a route pattern: starts with `/`, `{name}` segments are identifiers.
pub fn parse_route(path: &str) -> std::result::Result<Vec<String>, String> {
    if !path.starts_with('/') {
        return Err(format!("route `{path}` must start with `/`"));
    }
    let mut params = Vec::new();
    for seg in path.split('/').skip(1) {
        if let Some(inner) = seg.strip_prefix('{') {
            let name = inner.strip_suffix('}').ok_or_else(|| format!("route `{path}`: unclosed `{{`"))?;
            if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                return Err(format!("route `{path}`: bad parameter name `{name}`"));
            }
            if params.iter().any(|p| p == name) {
                return Err(format!("route `{path}`: parameter `{name}` appears twice"));
            }
            params.push(name.to_owned());
        } else if seg.contains('{') || seg.contains('}') {
            return Err(format!("route `{path}`: a parameter must be a whole segment"));
        }
    }
    Ok(params)
}

fn match_route(pattern: &str, path: &str) -> Option<Vec<(String, String)>> {
    let pattern_segs: Vec<&str> = pattern.trim_end_matches('/').split('/').collect();
    let path_segs: Vec<&str> = path.trim_end_matches('/').split('/').collect();
    if pattern_segs.len() != path_segs.len() {
        return None;
    }
    let mut params = Vec::new();
    for (p, s) in pattern_segs.iter().zip(&path_segs) {
        if let Some(name) = p.strip_prefix('{').and_then(|n| n.strip_suffix('}')) {
            if s.is_empty() {
                return None;
            }
            params.push((name.to_owned(), percent_decode(s)?));
        } else if p != s {
            return None;
        }
    }
    Some(params)
}

/// Decodes `%XX` escapes; `None` if the result is not UTF-8.
pub fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes() {
        assert_eq!(parse_route("/a/{x}/b/{y}").unwrap(), vec!["x", "y"]);
        assert!(parse_route("a").is_err());
        assert!(parse_route("/a/{x").is_err());
        assert!(parse_route("/a/x{y}").is_err());
        let p = match_route("/customers/{id}/orders", "/customers/c%201/orders").unwrap();
        assert_eq!(p, vec![("id".to_owned(), "c 1".to_owned())]);
        assert!(match_route("/customers/{id}", "/customers/").is_none());
        assert!(match_route("/a", "/b").is_none());
    }
}
