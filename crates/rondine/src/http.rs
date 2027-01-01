//! Provider-agnostic HTTP types, extractors and responses.

use crate::ctx::Ctx;
use crate::error::{Error, ErrorKind};
use crate::id::Ulid;
use crate::sign_in::{TakesUser, User};
pub use bytes::Bytes;
pub use http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use serde::{de::DeserializeOwned, Serialize};
use std::fmt;

pub use crate::stream::{Body, BodyStream, Event, LastEventId, Sse, SseItem};

/// An HTTP request as every adapter hands it to the app. The body is fully buffered
/// (at most [`crate::limits::MAX_BODY_BYTES`]).
#[derive(Debug, Clone)]
pub struct RawRequest {
    pub method: Method,
    pub path: String,
    pub query: Option<String>,
    pub headers: HeaderMap,
    pub body: Bytes,
    params: Vec<(String, String)>,
    user: Option<User>,
    from_app: bool,
}

impl RawRequest {
    /// `uri` is a path with an optional query string: `/orders?limit=10`.
    pub fn new(method: Method, uri: &str) -> Self {
        let (path, query) = match uri.split_once('?') {
            Some((p, q)) => (p.to_owned(), Some(q.to_owned())),
            None => (uri.to_owned(), None),
        };
        RawRequest { method, path, query, headers: HeaderMap::new(), body: Bytes::new(), params: Vec::new(), user: None, from_app: false }
    }
    pub fn get(uri: &str) -> Self {
        Self::new(Method::GET, uri)
    }
    pub fn post(uri: &str) -> Self {
        Self::new(Method::POST, uri)
    }
    pub fn put(uri: &str) -> Self {
        Self::new(Method::PUT, uri)
    }
    pub fn patch(uri: &str) -> Self {
        Self::new(Method::PATCH, uri)
    }
    pub fn delete(uri: &str) -> Self {
        Self::new(Method::DELETE, uri)
    }
    pub fn header(mut self, name: &str, value: &str) -> Self {
        if let (Ok(n), Ok(v)) = (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_str(value)) {
            self.headers.insert(n, v);
        }
        self
    }
    /// `authorization: Bearer <token>`, for endpoints that take a [`User`].
    pub fn bearer(self, token: &str) -> Self {
        self.header("authorization", &format!("Bearer {token}"))
    }
    /// Sets a JSON body and `content-type: application/json`.
    pub fn json<T: Serialize + ?Sized>(mut self, value: &T) -> Self {
        self.body = serde_json::to_vec(value).expect("value must serialize to JSON").into();
        self.headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        self
    }
    pub fn with_body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }
    pub fn header_str(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
    /// A path parameter by name, after routing.
    pub fn param(&self, name: &str) -> Option<&str> {
        self.params.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }
    /// Path parameters in route order, after routing.
    pub fn params(&self) -> &[(String, String)] {
        &self.params
    }
    #[doc(hidden)]
    pub fn set_params(&mut self, params: Vec<(String, String)>) {
        self.params = params;
    }
    /// For adapters that check by themselves which app is calling. Where the cloud does it, the app is private instead.
    #[doc(hidden)]
    pub fn set_from_app(&mut self) {
        self.from_app = true;
    }
    pub(crate) fn is_from_app(&self) -> bool {
        self.from_app
    }
    /// Whose token was checked, if the endpoint takes a [`User`].
    pub(crate) fn user(&self) -> Option<&User> {
        self.user.as_ref()
    }
    pub(crate) fn set_user(&mut self, user: Option<User>) {
        self.user = user;
    }
}

/// An HTTP response as the app hands it to the adapter. The body is buffered, or a stream
/// the adapter forwards chunk by chunk (see [`crate::stream`]).
#[derive(Debug)]
pub struct RawResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Body,
    /// What went wrong, for the log only: clients get a generic message.
    #[doc(hidden)]
    pub cause: Option<String>,
}

impl RawResponse {
    pub fn new(status: StatusCode) -> Self {
        RawResponse { status, headers: HeaderMap::new(), body: Body::empty(), cause: None }
    }
    pub fn json<T: Serialize + ?Sized>(status: StatusCode, value: &T) -> Self {
        match serde_json::to_vec(value) {
            Ok(body) => RawResponse::new(status)
                .with_header("content-type", "application/json")
                .with_body(body),
            Err(e) => ApiError::internal(format!("response did not serialize: {e}")).into_response(),
        }
    }
    pub fn text(status: StatusCode, text: impl Into<String>) -> Self {
        RawResponse::new(status)
            .with_header("content-type", "text/plain; charset=utf-8")
            .with_body(text.into())
    }
    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        if let (Ok(n), Ok(v)) = (HeaderName::from_bytes(name.as_bytes()), HeaderValue::from_str(value)) {
            self.headers.insert(n, v);
        }
        self
    }
    pub fn with_body(mut self, body: impl Into<Body>) -> Self {
        self.body = body.into();
        self
    }
    pub fn header_str(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
    /// The buffered body; empty for a streaming body (use [`RawResponse::collect`] first).
    pub fn body_bytes(&self) -> &[u8] {
        self.body.as_bytes().map_or(&[], |b| b.as_ref())
    }
    /// Parses the body as JSON (handy in tests).
    pub fn body_json<T: DeserializeOwned>(&self) -> Result<T, Error> {
        if self.body.is_stream() {
            return Err(Error::internal("streaming body: call `collect().await` first"));
        }
        Ok(serde_json::from_slice(self.body_bytes())?)
    }
    /// The body as UTF-8 text, lossily.
    pub fn body_text(&self) -> String {
        String::from_utf8_lossy(self.body_bytes()).into_owned()
    }
    /// Buffers a streaming body (handy in tests).
    pub async fn collect(self) -> Result<RawResponse, Error> {
        let body = self.body.collect().await?;
        Ok(RawResponse { status: self.status, headers: self.headers, body: Body::Full(body), cause: self.cause })
    }
}

/// An error response, rendered as `application/problem+json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    pub status: StatusCode,
    pub detail: String,
    /// What went wrong, for the log only.
    #[doc(hidden)]
    pub cause: Option<String>,
}

pub type ApiResult<T> = Result<T, ApiError>;

impl ApiError {
    pub fn new(status: StatusCode, detail: impl Into<String>) -> Self {
        ApiError { status, detail: detail.into(), cause: None }
    }
    pub fn bad_request(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, detail)
    }
    pub fn unauthorized(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, detail)
    }
    pub fn forbidden(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, detail)
    }
    pub fn not_found(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, detail)
    }
    pub fn conflict(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, detail)
    }
    pub fn internal(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, detail)
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.status, self.detail)
    }
}

impl std::error::Error for ApiError {}

impl From<Error> for ApiError {
    fn from(e: Error) -> Self {
        let status = match e.kind() {
            ErrorKind::NotFound => StatusCode::NOT_FOUND,
            ErrorKind::Conflict => StatusCode::CONFLICT,
            ErrorKind::PreconditionFailed => StatusCode::PRECONDITION_FAILED,
            ErrorKind::Invalid => StatusCode::BAD_REQUEST,
            ErrorKind::LimitExceeded => StatusCode::PAYLOAD_TOO_LARGE,
            ErrorKind::Unavailable | ErrorKind::NotStarted => StatusCode::SERVICE_UNAVAILABLE,
            ErrorKind::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let mut cause = None;
        let detail = if e.kind() == ErrorKind::Internal {
            // clients get a generic message; the details go to the platform's logs
            cause = Some(e.message().to_owned());
            "internal error".to_owned()
        } else {
            e.message().to_owned()
        };
        ApiError { status, detail, cause }
    }
}

// ---------------------------------------------------------------- extractors

/// An endpoint argument built from the request. Implemented by [`crate::Ctx`],
/// [`Path`], [`Query`], [`Json`], [`Request`], [`RawRequest`], [`HeaderMap`] and [`User`].
pub trait FromRequest: Sized {
    /// Whether a token has to be checked before.
    #[doc(hidden)]
    const USER: TakesUser = TakesUser::No;
    fn from_request(req: &RawRequest, ctx: &Ctx) -> Result<Self, ApiError>;
}

impl FromRequest for Ctx {
    fn from_request(_: &RawRequest, ctx: &Ctx) -> Result<Self, ApiError> {
        Ok(ctx.clone())
    }
}

impl FromRequest for RawRequest {
    fn from_request(req: &RawRequest, _: &Ctx) -> Result<Self, ApiError> {
        Ok(req.clone())
    }
}

impl FromRequest for HeaderMap {
    fn from_request(req: &RawRequest, _: &Ctx) -> Result<Self, ApiError> {
        Ok(req.headers.clone())
    }
}

fn parse_json_body<T: DeserializeOwned>(body: &[u8]) -> Result<T, ApiError> {
    let body: &[u8] = if body.is_empty() { b"null" } else { body };
    serde_json::from_slice(body).map_err(|e| ApiError::bad_request(format!("invalid JSON body: {e}")))
}

/// A JSON request body, or a JSON response with status 200.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Json<T>(pub T);

impl<T: DeserializeOwned> FromRequest for Json<T> {
    fn from_request(req: &RawRequest, _: &Ctx) -> Result<Self, ApiError> {
        parse_json_body(&req.body).map(Json)
    }
}

fn parse_query<T: DeserializeOwned>(query: Option<&str>) -> Result<T, ApiError> {
    serde_urlencoded::from_str(query.unwrap_or(""))
        .map_err(|e| ApiError::bad_request(format!("invalid query string: {e}")))
}

/// Query string parameters: `Query(p): Query<PageParams>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query<T>(pub T);

impl<T: DeserializeOwned> FromRequest for Query<T> {
    fn from_request(req: &RawRequest, _: &Ctx) -> Result<Self, ApiError> {
        parse_query(req.query.as_deref()).map(Query)
    }
}

/// Path parameters in route order: `Path(id): Path<CustomerId>` or
/// `Path((cid, oid)): Path<(CustomerId, Ulid)>`. `#[endpoint]` checks the count
/// against the route at compile time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Path<T>(pub T);

impl<T: FromPathParams> FromRequest for Path<T> {
    fn from_request(req: &RawRequest, _: &Ctx) -> Result<Self, ApiError> {
        T::from_path_params(req.params()).map(Path)
    }
}

/// The whole request with a typed JSON body, for single-argument handlers.
#[derive(Debug, Clone)]
pub struct Request<T> {
    pub body: T,
    pub raw: RawRequest,
}

impl<T> Request<T> {
    pub fn path<P: PathParam>(&self, name: &str) -> Result<P, ApiError> {
        let v = self.raw.param(name).ok_or_else(|| ApiError::internal(format!("route has no `{{{name}}}` parameter")))?;
        P::from_param(v).map_err(|e| ApiError::bad_request(format!("invalid path parameter `{name}`: {e}")))
    }
    pub fn query<Q: DeserializeOwned>(&self) -> Result<Q, ApiError> {
        parse_query(self.raw.query.as_deref())
    }
}

impl<T: DeserializeOwned> FromRequest for Request<T> {
    fn from_request(req: &RawRequest, _: &Ctx) -> Result<Self, ApiError> {
        Ok(Request { body: parse_json_body(&req.body)?, raw: req.clone() })
    }
}

/// A single path parameter value. Derive it (via `#[derive(KeyPart)]`) for newtypes and enums.
pub trait PathParam: Sized {
    fn from_param(s: &str) -> Result<Self, String>;
}

/// All path parameters of a route, in order.
pub trait FromPathParams: Sized {
    fn from_path_params(params: &[(String, String)]) -> Result<Self, ApiError>;
}

#[doc(hidden)]
pub fn param_at<T: PathParam>(params: &[(String, String)], i: usize, expected: usize) -> Result<T, ApiError> {
    if params.len() != expected {
        return Err(ApiError::internal(format!(
            "route has {} path parameters but the Path extractor expects {expected}",
            params.len()
        )));
    }
    let (name, value) = &params[i];
    T::from_param(value).map_err(|e| ApiError::bad_request(format!("invalid path parameter `{name}`: {e}")))
}

macro_rules! scalar_path_param {
    ($($t:ty),*) => {$(
        impl PathParam for $t {
            fn from_param(s: &str) -> Result<Self, String> {
                s.parse::<$t>().map_err(|e| e.to_string())
            }
        }
        impl FromPathParams for $t {
            fn from_path_params(p: &[(String, String)]) -> Result<Self, ApiError> {
                param_at(p, 0, 1)
            }
        }
    )*};
}
scalar_path_param!(u8, u16, u32, u64, usize, i32, i64, bool, Ulid);

impl PathParam for String {
    fn from_param(s: &str) -> Result<Self, String> {
        Ok(s.to_owned())
    }
}
impl FromPathParams for String {
    fn from_path_params(p: &[(String, String)]) -> Result<Self, ApiError> {
        param_at(p, 0, 1)
    }
}

impl<A: PathParam, B: PathParam> FromPathParams for (A, B) {
    fn from_path_params(p: &[(String, String)]) -> Result<Self, ApiError> {
        Ok((param_at(p, 0, 2)?, param_at(p, 1, 2)?))
    }
}
impl<A: PathParam, B: PathParam, C: PathParam> FromPathParams for (A, B, C) {
    fn from_path_params(p: &[(String, String)]) -> Result<Self, ApiError> {
        Ok((param_at(p, 0, 3)?, param_at(p, 1, 3)?, param_at(p, 2, 3)?))
    }
}
impl<A: PathParam, B: PathParam, C: PathParam, D: PathParam> FromPathParams for (A, B, C, D) {
    fn from_path_params(p: &[(String, String)]) -> Result<Self, ApiError> {
        Ok((param_at(p, 0, 4)?, param_at(p, 1, 4)?, param_at(p, 2, 4)?, param_at(p, 3, 4)?))
    }
}

// ----------------------------------------------------------------- responses

/// An endpoint return value.
pub trait IntoResponse {
    fn into_response(self) -> RawResponse;
}

impl IntoResponse for RawResponse {
    fn into_response(self) -> RawResponse {
        self
    }
}
impl IntoResponse for () {
    fn into_response(self) -> RawResponse {
        RawResponse::new(StatusCode::NO_CONTENT)
    }
}
impl IntoResponse for StatusCode {
    fn into_response(self) -> RawResponse {
        RawResponse::new(self)
    }
}
impl IntoResponse for String {
    fn into_response(self) -> RawResponse {
        RawResponse::text(StatusCode::OK, self)
    }
}
impl IntoResponse for &'static str {
    fn into_response(self) -> RawResponse {
        RawResponse::text(StatusCode::OK, self)
    }
}
impl<T: Serialize> IntoResponse for Json<T> {
    fn into_response(self) -> RawResponse {
        RawResponse::json(StatusCode::OK, &self.0)
    }
}
impl<T: Serialize> IntoResponse for (StatusCode, Json<T>) {
    fn into_response(self) -> RawResponse {
        RawResponse::json(self.0, &self.1 .0)
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> RawResponse {
        let body = serde_json::json!({
            "type": "about:blank",
            "title": self.status.canonical_reason().unwrap_or("Error"),
            "status": self.status.as_u16(),
            "detail": self.detail,
        });
        let mut res = RawResponse::json(self.status, &body).with_header("content-type", "application/problem+json");
        res.cause = self.cause;
        res
    }
}
impl IntoResponse for Error {
    fn into_response(self) -> RawResponse {
        ApiError::from(self).into_response()
    }
}
impl<T: IntoResponse, E: IntoResponse> IntoResponse for Result<T, E> {
    fn into_response(self) -> RawResponse {
        match self {
            Ok(v) => v.into_response(),
            Err(e) => e.into_response(),
        }
    }
}

/// 201 Created with a JSON body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Created<T>(pub T);
impl<T: Serialize> IntoResponse for Created<T> {
    fn into_response(self) -> RawResponse {
        RawResponse::json(StatusCode::CREATED, &self.0)
    }
}

/// 204 No Content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoContent;
impl IntoResponse for NoContent {
    fn into_response(self) -> RawResponse {
        RawResponse::new(StatusCode::NO_CONTENT)
    }
}

/// A redirect, for example to a presigned blob URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Redirect {
    status: StatusCode,
    location: String,
}
impl Redirect {
    /// 307 Temporary Redirect.
    pub fn temporary(location: impl Into<String>) -> Self {
        Redirect { status: StatusCode::TEMPORARY_REDIRECT, location: location.into() }
    }
    /// 308 Permanent Redirect.
    pub fn permanent(location: impl Into<String>) -> Self {
        Redirect { status: StatusCode::PERMANENT_REDIRECT, location: location.into() }
    }
    /// 303 See Other.
    pub fn see_other(location: impl Into<String>) -> Self {
        Redirect { status: StatusCode::SEE_OTHER, location: location.into() }
    }
}
impl IntoResponse for Redirect {
    fn into_response(self) -> RawResponse {
        RawResponse::new(self.status).with_header("location", &self.location)
    }
}
