//! `cube mcp serve`: MCP server (Model Context Protocol) over standard input and output.
//!
//! JSON-RPC 2.0, one message per line. Methods: `initialize`, `ping`, `tools/list`,
//! `tools/call`; notifications get no answer. The tools are the actions of
//! `spec::ACTIONS` marked `mcp` (schema, query, sql): their names, descriptions and input
//! schemas come from there. A call turns its arguments into the command's arguments and
//! runs the command in process, through the CLI's own parsing and dispatch (`Runner`):
//! the result is the command's JSON envelope, as text, with `isError` when `ok` is false.
//! Each call connects anew, so the token is read at each call. Calls run on their own
//! thread; answers are written whole, one per line.

use serde_json::{json, Map, Value};
use std::io::{BufRead, Write};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::spec::{self, ActionSpec, ParamKind};

/// Protocol versions served, most recent first. A client asking for another version
/// gets the most recent.
pub const PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

/// Runs a command from its arguments (program name excluded) and returns its envelope.
pub type Runner = fn(&[String]) -> Value;

/// Server session: global options of every call, service label, command runner.
#[derive(Clone)]
pub struct Session {
    /// Global options (`--dev`, `--tst`, `--service <url>`) put before each command.
    pub globals: Vec<String>,
    /// Line and URL of the service, for the instructions.
    pub service: String,
    pub runner: Runner,
}

/// Serves until standard input closes, then waits for the calls in progress.
pub fn serve(session: Session) -> std::io::Result<()> {
    eprintln!(
        "cube mcp: serving {} on {} (MCP {}); the token is read at each call.",
        tool_names().join(", "),
        session.service,
        PROTOCOL_VERSIONS[0]
    );
    let out = Arc::new(Mutex::new(std::io::stdout()));
    let mut calls = Vec::new();
    for line in std::io::stdin().lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                write(
                    &out,
                    &rpc_error(Value::Null, -32700, &format!("Parse error: {e}")),
                );
                continue;
            }
        };
        if is_call(&msg) {
            let (out, session) = (Arc::clone(&out), session.clone());
            calls.push(thread::spawn(move || {
                if let Some(answer) = handle(&session, &msg) {
                    write(&out, &answer);
                }
            }));
        } else if let Some(answer) = handle(&session, &msg) {
            write(&out, &answer);
        }
    }
    for c in calls {
        let _ = c.join();
    }
    Ok(())
}

fn write(out: &Mutex<std::io::Stdout>, msg: &Value) {
    let mut out = out.lock().unwrap_or_else(|e| e.into_inner());
    let _ = writeln!(out, "{msg}");
    let _ = out.flush();
}

/// A `tools/call` request, which may take time: it runs on its own thread.
fn is_call(msg: &Value) -> bool {
    msg.get("method").and_then(Value::as_str) == Some("tools/call") && msg.get("id").is_some()
}

/// Answer to a message (a batch gives a batch); `None` for notifications and responses.
pub fn handle(session: &Session, msg: &Value) -> Option<Value> {
    if let Value::Array(batch) = msg {
        if batch.is_empty() {
            return Some(rpc_error(
                Value::Null,
                -32600,
                "Invalid request: empty batch",
            ));
        }
        let answers: Vec<Value> = batch.iter().filter_map(|m| handle(session, m)).collect();
        return (!answers.is_empty()).then_some(Value::Array(answers));
    }
    let Some(method) = msg.get("method").and_then(Value::as_str) else {
        // A response or an invalid message: an answer only when there is an id.
        let id = msg.get("id").cloned()?;
        return (msg.get("result").is_none() && msg.get("error").is_none())
            .then(|| rpc_error(id, -32600, "Invalid request: method expected"));
    };
    let id = msg.get("id").cloned()?;
    let params = msg.get("params").cloned().unwrap_or_else(|| json!({}));
    let result = match method {
        "initialize" => Ok(initialize(session, &params)),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tools() })),
        "tools/call" => call(session, &params),
        other => Err((-32601, format!("Method not found: {other}"))),
    };
    Some(match result {
        Ok(r) => json!({"jsonrpc": "2.0", "id": id, "result": r}),
        Err((code, message)) => rpc_error(id, code, &message),
    })
}

fn rpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn initialize(session: &Session, params: &Value) -> Value {
    let asked = params.get("protocolVersion").and_then(Value::as_str);
    let version = asked
        .filter(|v| PROTOCOL_VERSIONS.contains(v))
        .unwrap_or(PROTOCOL_VERSIONS[0]);
    json!({
        "protocolVersion": version,
        "capabilities": {"tools": {"listChanged": false}},
        "serverInfo": {
            "name": "cube",
            "title": "cube: data cubes of the University of Lausanne (UNISIS S3)",
            "version": env!("CARGO_PKG_VERSION"),
        },
        "instructions": crate::skill::mcp_instructions(&session.service),
    })
}

fn tool_names() -> Vec<String> {
    spec::mcp_actions().map(ActionSpec::mcp_tool_name).collect()
}

/// Tools: few and always useful, so all are marked to stay loaded.
pub fn tools() -> Vec<Value> {
    spec::mcp_actions()
        .map(|a| {
            json!({
                "name": a.mcp_tool_name(),
                "title": a.summary,
                "description": a.mcp_description(),
                "inputSchema": a.mcp_input_schema(),
                "annotations": {
                    "readOnlyHint": true,
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": false,
                },
                "_meta": {"anthropic/alwaysLoad": true},
            })
        })
        .collect()
}

fn call(session: &Session, params: &Value) -> Result<Value, (i64, String)> {
    let name = params.get("name").and_then(Value::as_str).ok_or((
        -32602,
        "Invalid params: tools/call needs a tool name".to_string(),
    ))?;
    let Some(action) = spec::find_mcp_tool(name) else {
        return Err((
            -32602,
            format!("Unknown tool: {name}. Tools: {}", tool_names().join(", ")),
        ));
    };
    let envelope = match params.get("arguments") {
        None | Some(Value::Null) => command_args(action, &Map::new()),
        Some(Value::Object(args)) => command_args(action, args),
        Some(_) => Err("The arguments of a tool are a JSON object.".to_string()),
    }
    .map(|args| {
        let mut argv = session.globals.clone();
        argv.extend(args);
        (session.runner)(&argv)
    })
    .unwrap_or_else(|message| user_error(action, &message));
    Ok(tool_result(&envelope))
}

/// Tool result: the envelope as text; `isError` when `ok` is false.
pub fn tool_result(envelope: &Value) -> Value {
    let is_error = envelope.get("ok") != Some(&Value::Bool(true));
    json!({
        "content": [{"type": "text", "text": envelope.to_string()}],
        "isError": is_error,
    })
}

/// Usage error envelope, with the fullest example of arguments to imitate.
fn user_error(action: &ActionSpec, message: &str) -> Value {
    let size = |a: &Value| a.as_object().map_or(0, Map::len);
    let example = action
        .examples
        .iter()
        .map(|e| action.example_arguments(e))
        .reduce(|best, a| if size(&a) > size(&best) { a } else { best })
        .map(|a| format!(" Example: {a}"))
        .unwrap_or_default();
    let message = format!("{message}{example}");
    json!({"ok": false, "error": {"code": 1, "kind": "user_error", "message": message}})
}

fn scalar(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Arguments of the command for a tool's arguments: the path, the options as
/// `--name=value` (one per value), then `--` and the positionals in order. Names are
/// those of the options (`group-by`); `group_by` and `--group-by` are accepted.
pub fn command_args(action: &ActionSpec, args: &Map<String, Value>) -> Result<Vec<String>, String> {
    let tool = action.mcp_tool_name();
    let known: Vec<&str> = action.mcp_params().map(|p| p.name).collect();
    let mut options = Vec::new();
    let mut positionals: Map<String, Value> = Map::new();
    for (key, value) in args {
        let name = key.trim_start_matches("--").replace('_', "-");
        let Some(p) = action.mcp_params().find(|p| p.name == name) else {
            let hint = match name.as_str() {
                "dev" | "tst" | "service" => format!(
                    " --{name} holds for the whole session: it is an option of 'cube mcp serve'."
                ),
                "format" => " Every result is the JSON envelope.".to_string(),
                _ => String::new(),
            };
            return Err(format!(
                "Unknown argument '{key}' for tool {tool}.{hint} Arguments: {}.",
                known.join(", ")
            ));
        };
        if value.is_null() {
            continue;
        }
        let values: Vec<String> = match value {
            Value::Array(items) if p.multiple => items
                .iter()
                .map(|v| scalar(v).ok_or(()))
                .collect::<Result<_, _>>()
                .map_err(|_| format!("Argument '{key}' takes an array of strings."))?,
            Value::Array(_) => return Err(format!("Argument '{key}' takes a single value.")),
            v => vec![scalar(v).ok_or_else(|| format!("Argument '{key}' takes a string."))?],
        };
        match p.kind {
            ParamKind::Flag => {
                if values.iter().any(|v| v == "true") {
                    options.push(format!("--{}", p.name));
                }
            }
            ParamKind::Option => {
                for v in values {
                    options.push(format!("--{}={v}", p.name));
                }
            }
            ParamKind::Positional => {
                positionals.insert(p.name.to_string(), json!(values.join(" ")));
            }
        }
    }
    let mut out: Vec<String> = action.path.iter().map(|s| s.to_string()).collect();
    out.extend(options);
    out.push("--".to_string());
    let mut missing: Option<&str> = None;
    for p in action
        .mcp_params()
        .filter(|p| p.kind == ParamKind::Positional)
    {
        match (positionals.get(p.name).and_then(Value::as_str), missing) {
            (Some(_), Some(before)) => {
                return Err(format!("Argument '{}' needs '{before}'.", p.name))
            }
            (Some(v), None) => out.push(v.to_string()),
            (None, _) if p.required => {
                return Err(format!("Missing argument '{}' for tool {tool}.", p.name))
            }
            (None, _) => missing = missing.or(Some(p.name)),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    fn echo(argv: &[String]) -> Value {
        json!({"ok": true, "result": argv})
    }

    fn session() -> Session {
        Session {
            globals: vec!["--dev".into()],
            service: "line DEV, https://x".into(),
            runner: echo,
        }
    }

    fn query() -> &'static ActionSpec {
        spec::find_mcp_tool("query").unwrap()
    }

    #[test]
    fn test_command_args_of_query() {
        let a = command_args(
            query(),
            &args(json!({"cube": "etudiants", "measure": ["etudiants"],
                         "filter": ["semestre=2025A", "faculte=FBM"], "group_by": "faculte",
                         "limit": 5, "arrange": null})),
        )
        .unwrap();
        assert_eq!(
            a,
            [
                "query",
                "--measure=etudiants",
                "--filter=semestre=2025A",
                "--filter=faculte=FBM",
                "--group-by=faculte",
                "--limit=5",
                "--",
                "etudiants"
            ]
        );
    }

    #[test]
    fn test_command_args_positionals_and_errors() {
        let schema = spec::find_mcp_tool("schema").unwrap();
        assert_eq!(command_args(schema, &Map::new()).unwrap(), ["schema", "--"]);
        assert_eq!(
            command_args(
                schema,
                &args(json!({"dimension": "semestre", "cube": "etudiants"}))
            )
            .unwrap(),
            ["schema", "--", "etudiants", "semestre"]
        );
        let e = command_args(schema, &args(json!({"dimension": "semestre"}))).unwrap_err();
        assert!(e.contains("'dimension' needs 'cube'"), "{e}");
        let e = command_args(query(), &args(json!({"measure": ["x"]}))).unwrap_err();
        assert!(e.contains("Missing argument 'cube'"), "{e}");
        let e = command_args(query(), &args(json!({"cube": "x", "dev": true}))).unwrap_err();
        assert!(e.contains("option of 'cube mcp serve'"), "{e}");
        let e = command_args(query(), &args(json!({"cube": "x", "nope": 1}))).unwrap_err();
        assert!(e.contains("Arguments: cube, measure, segment"), "{e}");
        let e = command_args(query(), &args(json!({"cube": ["a", "b"]}))).unwrap_err();
        assert!(e.contains("single value"), "{e}");
    }

    #[test]
    fn test_sql_starting_with_dash_stays_positional() {
        let sql = spec::find_mcp_tool("sql").unwrap();
        assert_eq!(
            command_args(sql, &args(json!({"sql": "--c\nSELECT 1"}))).unwrap(),
            ["sql", "--", "--c\nSELECT 1"]
        );
    }

    fn request(method: &str, params: Value) -> Value {
        json!({"jsonrpc": "2.0", "id": 7, "method": method, "params": params})
    }

    #[test]
    fn test_initialize_negotiates_version_and_sends_skill() {
        let r = handle(
            &session(),
            &request("initialize", json!({"protocolVersion": "2025-06-18"})),
        )
        .unwrap();
        assert_eq!(r["id"], 7);
        assert_eq!(r["result"]["protocolVersion"], "2025-06-18");
        assert_eq!(r["result"]["serverInfo"]["name"], "cube");
        assert!(r["result"]["capabilities"]["tools"].is_object());
        let i = r["result"]["instructions"].as_str().unwrap();
        assert!(i.contains("line DEV, https://x") && i.contains("# cube"));
        let r = handle(
            &session(),
            &request("initialize", json!({"protocolVersion": "1999-01-01"})),
        )
        .unwrap();
        assert_eq!(r["result"]["protocolVersion"], PROTOCOL_VERSIONS[0]);
    }

    #[test]
    fn test_tools_list() {
        let r = handle(&session(), &request("tools/list", json!({}))).unwrap();
        let tools = r["result"]["tools"].as_array().unwrap();
        let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["schema", "query", "sql"]);
        for t in tools {
            assert_eq!(t["annotations"]["readOnlyHint"], true);
            assert_eq!(t["_meta"]["anthropic/alwaysLoad"], true);
            assert_eq!(t["inputSchema"]["type"], "object");
        }
    }

    #[test]
    fn test_tools_call_puts_session_globals_first() {
        let r = handle(
            &session(),
            &request(
                "tools/call",
                json!({"name": "schema", "arguments": {"cube": "etudiants"}}),
            ),
        )
        .unwrap();
        assert_eq!(r["result"]["isError"], false);
        let text = r["result"]["content"][0]["text"].as_str().unwrap();
        let env: Value = serde_json::from_str(text).unwrap();
        assert_eq!(env["result"], json!(["--dev", "schema", "--", "etudiants"]));
    }

    #[test]
    fn test_tools_call_errors() {
        let r = handle(&session(), &request("tools/call", json!({"name": "clean"}))).unwrap();
        assert_eq!(r["error"]["code"], -32602);
        assert!(r["error"]["message"]
            .as_str()
            .unwrap()
            .contains("schema, query, sql"));
        let r = handle(
            &session(),
            &request("tools/call", json!({"name": "query", "arguments": {}})),
        )
        .unwrap();
        assert_eq!(r["result"]["isError"], true);
        let env: Value =
            serde_json::from_str(r["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(env["error"]["kind"], "user_error");
        let msg = env["error"]["message"].as_str().unwrap();
        assert!(
            msg.contains("Missing argument 'cube'") && msg.contains("Example: {"),
            "{msg}"
        );
    }

    #[test]
    fn test_notifications_responses_and_unknown_methods() {
        let s = session();
        assert!(handle(
            &s,
            &json!({"jsonrpc": "2.0", "method": "notifications/initialized"})
        )
        .is_none());
        assert!(handle(&s, &json!({"jsonrpc": "2.0", "id": 1, "result": {}})).is_none());
        let r = handle(&s, &request("resources/list", json!({}))).unwrap();
        assert_eq!(r["error"]["code"], -32601);
        let r = handle(
            &s,
            &json!([request("ping", json!({})), {"jsonrpc": "2.0", "method": "x"}]),
        )
        .unwrap();
        assert_eq!(r.as_array().unwrap().len(), 1);
    }
}
