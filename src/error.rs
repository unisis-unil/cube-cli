//! cube errors and the `{"ok": false, "error": {code, kind, message}}` envelope.

use serde_json::{json, Value};
use std::fmt;

/// Error family, published in `error.kind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    UserError,
    AuthError,
    Forbidden,
    NotFound,
    ServiceError,
    Unreachable,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::UserError => "user_error",
            Kind::AuthError => "auth_error",
            Kind::Forbidden => "forbidden",
            Kind::NotFound => "not_found",
            Kind::ServiceError => "service_error",
            Kind::Unreachable => "unreachable",
        }
    }
}

/// Published error: `code` is the HTTP status when there is one, otherwise 1.
#[derive(Debug)]
pub struct CubeError {
    pub code: u16,
    pub kind: Kind,
    pub message: String,
    /// JSON body of the service's error response, when there is one.
    pub detail: Option<Value>,
}

/// Code of errors without an HTTP status.
pub const LOCAL: u16 = 1;

impl CubeError {
    pub fn coded(code: u16, kind: Kind, message: impl Into<String>) -> anyhow::Error {
        CubeError {
            code,
            kind,
            message: message.into(),
            detail: None,
        }
        .into()
    }

    /// Usage error detected by cube, before any call to the service.
    pub fn user(message: impl Into<String>) -> anyhow::Error {
        CubeError::coded(LOCAL, Kind::UserError, message)
    }
}

impl fmt::Display for CubeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for CubeError {}

/// `(code, kind)` of an error; an error without `CubeError` is a local service error.
pub fn classify(err: &anyhow::Error) -> (u16, Kind) {
    match err.downcast_ref::<CubeError>() {
        Some(ce) => (ce.code, ce.kind),
        None => (LOCAL, Kind::ServiceError),
    }
}

/// Error envelope.
pub fn envelope(err: &anyhow::Error) -> Value {
    let (code, kind) = classify(err);
    let message = match err.downcast_ref::<CubeError>() {
        Some(ce) => ce.message.clone(),
        None => format!("{err:#}"),
    };
    json!({"ok": false, "error": {"code": code, "kind": kind.as_str(), "message": message}})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_envelope_of_cube_error() {
        let e = CubeError::coded(403, Kind::Forbidden, "refused");
        assert_eq!(
            envelope(&e),
            json!({"ok": false, "error": {"code": 403, "kind": "forbidden", "message": "refused"}})
        );
    }

    #[test]
    fn test_envelope_of_other_error() {
        let e = anyhow::anyhow!("disque plein");
        let v = envelope(&e);
        assert_eq!(v["error"]["code"], 1);
        assert_eq!(v["error"]["kind"], "service_error");
        assert_eq!(v["error"]["message"], "disque plein");
    }

    #[test]
    fn test_user_error_is_local() {
        let (code, kind) = classify(&CubeError::user("x"));
        assert_eq!((code, kind), (1, Kind::UserError));
    }
}
