//! Access to the UNISIS DuckLake lake: `schema`, `query` and `sql` go through the HTTP
//! `semantic` service of the selected line (PROD by default, `--dev`, `--tst`).
//!
//! URL: global option `--service <url>`, else `CUBE_SERVICE_URL`, else the table of lines.
//! Token: `CUBE_SERVICE_TOKEN`, else the cached gcloud token, else
//! `gcloud auth print-identity-token`.

pub mod args;
pub mod compat;
pub mod names;
pub mod query;
pub mod schema;
mod token;

use anyhow::Result;
use reqwest::blocking::{Client, RequestBuilder, Response};
use serde_json::{json, Value};
use std::cell::{Cell, RefCell};
use std::process::{Command, Stdio};
use std::time::Duration;

use crate::error::{CubeError, Kind};
use crate::line::Line;
use crate::output::{Outcome, Table};

pub const URL_ENV: &str = "CUBE_SERVICE_URL";
pub const TOKEN_ENV: &str = "CUBE_SERVICE_TOKEN";

const GCLOUD_LOGIN: &str = "gcloud auth login";
const GCLOUD_TOKEN: &str = "gcloud auth print-identity-token";
const TIMEOUT: Duration = Duration::from_secs(120);
/// The service's ingress only admits UNIL address ranges.
const VPN_HINT: &str = "Off campus, turn on the UNIL VPN.";
const GROUP: &str = "ducklake@unisis.ch";

/// Where the service URL comes from.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Origin {
    Flag,
    Env,
    Line,
}

/// Targeted service: selected line, chosen URL and its origin.
#[derive(Clone, Debug)]
pub struct Target {
    pub line: Line,
    pub url: String,
    pub origin: Origin,
}

impl Target {
    /// `--service`, else `CUBE_SERVICE_URL`, else the line's URL. An empty value counts
    /// as absent.
    pub fn resolve(line: Line, flag: Option<&str>) -> Target {
        Target::from_sources(line, flag, std::env::var(URL_ENV).ok().as_deref())
    }

    pub fn from_sources(line: Line, flag: Option<&str>, env: Option<&str>) -> Target {
        fn present(v: Option<&str>) -> Option<&str> {
            v.map(str::trim).filter(|s| !s.is_empty())
        }
        let (url, origin) = if let Some(u) = present(flag) {
            (u.to_string(), Origin::Flag)
        } else if let Some(u) = present(env) {
            (u.to_string(), Origin::Env)
        } else {
            (line.default_url().to_string(), Origin::Line)
        };
        Target { line, url, origin }
    }

    /// Service name in messages: the line and its URL, or the URL given instead.
    pub fn label(&self) -> String {
        match self.origin {
            Origin::Line => format!("line {}, {}", self.line.name(), self.url),
            Origin::Flag => format!("--service {}", self.url),
            Origin::Env => format!("{URL_ENV}={}", self.url),
        }
    }

    /// Start of commands to copy: `cube`, with the option that selects the service.
    pub fn command_prefix(&self) -> String {
        match (self.origin, self.line.flag()) {
            (Origin::Line, Some(flag)) => format!("cube {flag}"),
            (Origin::Flag, _) => format!("cube --service {}", self.url),
            _ => "cube".to_string(),
        }
    }

    /// Warning when `--dev` or `--tst` has no effect because a URL is given.
    pub fn ignored_line_flag(&self) -> Option<String> {
        let flag = self.line.flag()?;
        (self.origin != Origin::Line).then(|| {
            format!(
                "cube: {flag} has no effect: the URL comes from {}.",
                self.label()
            )
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum TokenSource {
    Env,
    Gcloud,
    Cached,
}

pub struct Service {
    base: String,
    label: String,
    prefix: String,
    token: RefCell<String>,
    source: Cell<TokenSource>,
    http: Client,
}

impl Service {
    /// Prepares the client: checks the URL and obtains the token.
    pub fn connect(target: &Target) -> Result<Self> {
        let url = &target.url;
        let base = url.trim_end_matches('/').to_string();
        if !(base.starts_with("https://") || base.starts_with("http://")) {
            return Err(CubeError::user(format!(
                "Invalid service URL: '{url}'. Expected form: --service https://semantic.unisis.ch"
            )));
        }
        let label = target.label();
        let (token, source) = obtain_token(&label)?;
        let http = Client::builder()
            .timeout(TIMEOUT)
            .user_agent(concat!("cube-cli/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Service {
            base,
            label,
            prefix: target.command_prefix(),
            token: RefCell::new(token),
            source: Cell::new(source),
            http,
        })
    }

    /// Line and URL, for messages.
    pub fn label(&self) -> &str {
        &self.label
    }

    /// Start of commands to copy (`cube`, `cube --dev`…).
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// GET on a path whose segments are each encoded.
    pub fn get(&self, segments: &[&str], query: &[(&str, String)]) -> Result<Value> {
        let req = self.http.get(self.url(segments)).query(query);
        self.send(req)
    }

    pub fn post(&self, segments: &[&str], body: &Value) -> Result<Value> {
        let req = self.http.post(self.url(segments)).json(body);
        self.send(req)
    }

    fn url(&self, segments: &[&str]) -> String {
        let mut u = self.base.clone();
        for s in segments {
            u.push('/');
            u.push_str(&urlencoding::encode(s));
        }
        u
    }

    fn dispatch(&self, req: RequestBuilder) -> Result<Response> {
        req.bearer_auth(self.token.borrow().as_str())
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .map_err(|e| {
                CubeError::coded(
                    503,
                    Kind::Unreachable,
                    format!("Service unreachable ({}): {e}. {VPN_HINT}", self.label),
                )
            })
    }

    fn send(&self, req: RequestBuilder) -> Result<Value> {
        let again = if self.source.get() == TokenSource::Cached {
            req.try_clone()
        } else {
            None
        };
        let mut resp = self.dispatch(req)?;
        // A cached token can be revoked before its expiry: get a new one and retry once.
        if resp.status().as_u16() == 401 {
            if let Some(req) = again {
                token::clear();
                let fresh = gcloud_token(&self.label)?;
                token::write(&fresh);
                *self.token.borrow_mut() = fresh;
                self.source.set(TokenSource::Gcloud);
                resp = self.dispatch(req)?;
            }
        }
        let status = resp.status().as_u16();
        let text = resp.text().unwrap_or_default();
        let body: Option<Value> = serde_json::from_str(&text).ok();
        if !(200..300).contains(&status) {
            let msg = body
                .as_ref()
                .and_then(|b| b.get("error"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| text.trim().chars().take(300).collect());
            let mut err = http_error(status, &msg, self.source.get(), &self.label);
            if let Some(ce) = err.downcast_mut::<CubeError>() {
                let near = body
                    .as_ref()
                    .map(|b| compat::suggestion_labels(&compat::suggestions_of(b)).join(", "))
                    .unwrap_or_default();
                if !near.is_empty() && !ce.message.contains(&near) {
                    ce.message.push_str(&format!(" Nearest names: {near}."));
                }
                ce.detail = body;
            }
            return Err(err);
        }
        let body = body.ok_or_else(|| {
            CubeError::coded(
                502,
                Kind::ServiceError,
                "Unreadable service response (JSON expected)",
            )
        })?;
        // Error raised after the response started: the service puts it in the body.
        if let Some(e) = body.get("error").and_then(Value::as_str) {
            return Err(CubeError::coded(
                500,
                Kind::ServiceError,
                format!("Service error: {e}"),
            ));
        }
        Ok(body)
    }
}

/// Token: `CUBE_SERVICE_TOKEN` when present, else the cached token, else
/// `gcloud auth print-identity-token`, then cached.
fn obtain_token(label: &str) -> Result<(String, TokenSource)> {
    if let Ok(t) = std::env::var(TOKEN_ENV) {
        let t = t.trim().to_string();
        if !t.is_empty() {
            return Ok((t, TokenSource::Env));
        }
    }
    if let Some(t) = token::read() {
        return Ok((t, TokenSource::Cached));
    }
    let t = gcloud_token(label)?;
    token::write(&t);
    Ok((t, TokenSource::Gcloud))
}

/// gcloud's output is never printed nor logged.
fn gcloud_token(label: &str) -> Result<String> {
    let output = Command::new("gcloud")
        .args(["auth", "print-identity-token"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|_| {
            CubeError::coded(
                401,
                Kind::AuthError,
                format!(
                    "gcloud not found: cannot get a Google identity token for the \
                     service ({label}). Install the Google Cloud SDK and run \
                     '{GCLOUD_LOGIN}', or give a token in {TOKEN_ENV}."
                ),
            )
        })?;
    let token = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if !output.status.success() || token.is_empty() {
        return Err(CubeError::coded(
            401,
            Kind::AuthError,
            format!(
                "Cannot get a Google identity token for the service ({label}) \
                 ('{GCLOUD_TOKEN}' failed). Run '{GCLOUD_LOGIN}' with your UNIL \
                 account, then retry."
            ),
        ));
    }
    Ok(token)
}

/// Service HTTP error to a cube-cli error.
fn http_error(status: u16, msg: &str, source: TokenSource, label: &str) -> anyhow::Error {
    let detail = if msg.is_empty() {
        String::new()
    } else {
        format!(": {msg}")
    };
    match status {
        401 => {
            let hint = match source {
                TokenSource::Env => format!(
                    "The token in {TOKEN_ENV} is missing or refused by the service ({label}, 401). \
                     Check it, or unset {TOKEN_ENV} to use gcloud."
                ),
                TokenSource::Gcloud | TokenSource::Cached => format!(
                    "Google identity token missing or refused by the service ({label}, 401). \
                     Run '{GCLOUD_LOGIN}' with your UNIL account, check that \
                     '{GCLOUD_TOKEN}' prints a token, then retry."
                ),
            };
            CubeError::coded(401, Kind::AuthError, hint)
        }
        403 => CubeError::coded(
            403,
            Kind::Forbidden,
            format!(
                "Access refused by the service ({label}, 403){detail}. {VPN_HINT} Access \
                 requires your UNIL account and membership of the group {GROUP}."
            ),
        ),
        404 => CubeError::coded(
            404,
            Kind::NotFound,
            format!("Not found on the service{detail}. See 'cube schema' for the available cubes."),
        ),
        400 => CubeError::coded(
            400,
            Kind::UserError,
            format!("Request refused by the service{detail}"),
        ),
        503 => CubeError::coded(
            503,
            Kind::Unreachable,
            format!("Service unavailable ({label}, 503){detail}. {VPN_HINT}"),
        ),
        504 => CubeError::coded(
            504,
            Kind::ServiceError,
            format!("Service timeout (504){detail}"),
        ),
        _ => CubeError::coded(
            status,
            Kind::ServiceError,
            format!("Service error ({status}){detail}"),
        ),
    }
}

/// Tabular service response (`{columns, data, rows, truncated}`) to columns and rows.
pub(crate) fn table_from_response(resp: &Value) -> (Vec<String>, Vec<Vec<Value>>) {
    let data: Vec<Value> = resp
        .get("data")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut columns: Vec<String> = resp
        .get("columns")
        .and_then(Value::as_array)
        .map(|cols| {
            cols.iter()
                .filter_map(|c| {
                    c.get("name")
                        .and_then(Value::as_str)
                        .or_else(|| c.as_str())
                        .map(str::to_string)
                })
                .collect()
        })
        .unwrap_or_default();
    if columns.is_empty() {
        if let Some(Value::Object(first)) = data.first() {
            columns = first.keys().cloned().collect();
        }
    }
    let rows = data
        .iter()
        .map(|row| {
            columns
                .iter()
                .map(|c| row.get(c).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    (columns, rows)
}

/// Note when the service truncated the result.
pub(crate) fn truncated_note(resp: &Value) -> Option<String> {
    (resp.get("truncated").and_then(Value::as_bool) == Some(true)).then(|| {
        let n = resp.get("rows").and_then(Value::as_u64).unwrap_or(0);
        format!("Result truncated to {n} rows (--limit or service limit); more rows exist.")
    })
}

/// Tabular result: `rows` (objects), `row_count`, `truncated` when relevant, and
/// `warnings` (objects with at least a `message`).
pub(crate) fn table_outcome(resp: &Value, mut warnings: Vec<Value>) -> Outcome {
    let (columns, rows) = table_from_response(resp);
    let table = Table { columns, rows };
    let mut result = serde_json::Map::new();
    result.insert("rows".into(), Value::Array(table.json_rows()));
    result.insert("row_count".into(), json!(table.rows.len()));
    if let Some(n) = truncated_note(resp) {
        result.insert("truncated".into(), json!(true));
        warnings.push(json!({ "message": n }));
    }
    let notes = warnings.iter().map(compat::warning_message).collect();
    if !warnings.is_empty() {
        result.insert("warnings".into(), Value::Array(warnings));
    }
    Outcome {
        result: Value::Object(result),
        table: Some(table),
        text: None,
        notes,
    }
}

/// `cube sql`: read-only SQL on the lake tables.
pub fn run_sql(svc: &Service, cube: Option<&str>, sql: &str) -> Result<Outcome> {
    let mut notes = Vec::new();
    if let Some(c) = cube {
        notes.push(json!({"message": format!(
            "The SQL reads the lake tables (FROM <domain>.<table>); the argument '{c}' is \
             ignored. The table field of '{} schema {c}' gives its table.",
            svc.prefix()
        )}));
    }
    let resp = svc.post(&["sql"], &json!({ "sql": sql }))?;
    notes.extend(compat::service_warnings(&resp));
    Ok(table_outcome(&resp, notes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_table_from_response_uses_column_order() {
        let resp = json!({
            "columns": [{"name": "faculte", "type": "VARCHAR"}, {"name": "n", "type": "BIGINT"}],
            "data": [{"n": 3, "faculte": "FBM"}, {"faculte": "SSP"}],
            "rows": 2,
            "truncated": false
        });
        let (cols, rows) = table_from_response(&resp);
        assert_eq!(cols, vec!["faculte", "n"]);
        assert_eq!(rows[0], vec![json!("FBM"), json!(3)]);
        assert_eq!(rows[1], vec![json!("SSP"), Value::Null]);
    }

    #[test]
    fn test_table_from_response_without_columns() {
        let resp = json!({"data": [{"a": 1}]});
        let (cols, rows) = table_from_response(&resp);
        assert_eq!(cols, vec!["a"]);
        assert_eq!(rows, vec![vec![json!(1)]]);
    }

    fn code_of(e: &anyhow::Error) -> (u16, String, String) {
        let ce = e.downcast_ref::<CubeError>().unwrap();
        (ce.code, ce.kind.as_str().to_string(), ce.message.clone())
    }

    #[test]
    fn test_http_error_401_gcloud_hint() {
        let (code, reason, msg) = code_of(&http_error(
            401,
            "authentification refusée",
            TokenSource::Gcloud,
            "line PROD, https://x",
        ));
        assert_eq!(code, 401);
        assert_eq!(reason, "auth_error");
        assert!(msg.contains("gcloud auth login"));
        assert!(msg.contains("line PROD, https://x"));
    }

    #[test]
    fn test_http_error_401_env_hint() {
        let (_, _, msg) = code_of(&http_error(401, "", TokenSource::Env, "l"));
        assert!(msg.contains(TOKEN_ENV));
    }

    #[test]
    fn test_http_error_maps_statuses() {
        assert_eq!(
            code_of(&http_error(403, "x", TokenSource::Env, "l")).1,
            "forbidden"
        );
        assert_eq!(
            code_of(&http_error(404, "x", TokenSource::Env, "l")).1,
            "not_found"
        );
        let (code, reason, msg) = code_of(&http_error(
            400,
            "unknown measure: zzz",
            TokenSource::Env,
            "l",
        ));
        assert_eq!((code, reason.as_str()), (400, "user_error"));
        assert!(msg.contains("unknown measure: zzz"));
        assert_eq!(code_of(&http_error(502, "", TokenSource::Env, "l")).0, 502);
    }

    #[test]
    fn test_http_error_403_and_503_hints() {
        let (_, _, msg) = code_of(&http_error(403, "x", TokenSource::Gcloud, "l"));
        assert!(msg.contains("turn on the UNIL VPN") && msg.contains(GROUP));
        let (_, _, msg) = code_of(&http_error(503, "", TokenSource::Gcloud, "line PROD, u"));
        assert!(msg.contains("turn on the UNIL VPN") && msg.contains("line PROD, u"));
    }

    #[test]
    fn test_target_priority() {
        let t = Target::from_sources(Line::Dev, None, None);
        assert_eq!(t.url, Line::Dev.default_url());
        assert_eq!(t.origin, Origin::Line);
        assert!(t.ignored_line_flag().is_none());
        assert_eq!(t.label(), format!("line DEV, {}", Line::Dev.default_url()));

        let t = Target::from_sources(Line::Prod, None, Some(" https://env "));
        assert_eq!((t.url.as_str(), t.origin), ("https://env", Origin::Env));
        assert!(t.ignored_line_flag().is_none());

        let t = Target::from_sources(Line::Tst, Some("https://flag"), Some("https://env"));
        assert_eq!((t.url.as_str(), t.origin), ("https://flag", Origin::Flag));
        assert!(t
            .ignored_line_flag()
            .unwrap()
            .contains("--tst has no effect"));
        assert_eq!(t.command_prefix(), "cube --service https://flag");
        assert_eq!(
            Target::from_sources(Line::Dev, None, None).command_prefix(),
            "cube --dev"
        );
        assert_eq!(
            Target::from_sources(Line::Prod, None, Some("https://env")).command_prefix(),
            "cube"
        );
    }

    #[test]
    fn test_target_empty_values_are_absent() {
        let t = Target::from_sources(Line::Prod, Some(""), Some("  "));
        assert_eq!(t.url, Line::Prod.default_url());
        assert_eq!(t.origin, Origin::Line);
        let t = Target::from_sources(Line::Prod, Some(" "), Some("https://env"));
        assert_eq!(t.origin, Origin::Env);
    }
}
