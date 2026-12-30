use std::fmt;

/// What went wrong, independent of the provider that reported it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorKind {
    /// The document, blob or route does not exist.
    NotFound,
    /// The write conflicts with existing state (for example `insert` of an existing key).
    Conflict,
    /// A conditional write failed because the document changed (etag mismatch).
    PreconditionFailed,
    /// The input is invalid (bad key, bad name, malformed JSON...).
    Invalid,
    /// A portable limit was exceeded (document size, message size...).
    LimitExceeded,
    /// The backing service is temporarily unavailable; retrying may help.
    Unavailable,
    /// A piece of a fan-out never ran, because the cloud was busy or the time was up (see
    /// [`crate::fan_out`]). Doing it again can't do anything twice.
    NotStarted,
    /// Anything else.
    Internal,
}

impl ErrorKind {
    pub(crate) const ALL: [ErrorKind; 8] = [
        ErrorKind::NotFound, ErrorKind::Conflict, ErrorKind::PreconditionFailed, ErrorKind::Invalid, ErrorKind::LimitExceeded,
        ErrorKind::Unavailable, ErrorKind::NotStarted, ErrorKind::Internal,
    ];
    /// `NotFound`, `Conflict`, ...
    pub fn name(self) -> String {
        format!("{self:?}")
    }
    /// The kind with this name; `Internal` if there is none.
    pub fn parse(name: &str) -> Self {
        Self::ALL.into_iter().find(|k| k.name() == name).unwrap_or(ErrorKind::Internal)
    }
    /// Whether trying again later may help.
    pub fn is_temporary(self) -> bool {
        matches!(self, ErrorKind::Unavailable | ErrorKind::NotStarted | ErrorKind::Internal)
    }
}

/// The error type of the rondine API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    kind: ErrorKind,
    message: String,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self { kind, message: message.into() }
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::NotFound, message)
    }
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Conflict, message)
    }
    pub fn precondition_failed(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::PreconditionFailed, message)
    }
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Invalid, message)
    }
    pub fn limit_exceeded(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::LimitExceeded, message)
    }
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Unavailable, message)
    }
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, message)
    }
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.message)
    }
}

impl std::error::Error for Error {}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::invalid(format!("JSON: {e}"))
    }
}

/// `option.or_not_found()?` turns a missing value into a [`ErrorKind::NotFound`] error,
/// which endpoints turn into a 404.
pub trait OptionExt<T> {
    fn or_not_found(self) -> Result<T>;
}

impl<T> OptionExt<T> for Option<T> {
    fn or_not_found(self) -> Result<T> {
        self.ok_or_else(|| Error::not_found("not found"))
    }
}
