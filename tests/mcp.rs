//! `cube mcp serve` against the fake `semantic` service (`common`): protocol, tool
//! calls, errors, session options and token read at each call.

mod common;

use assert_cmd::Command;
use common::*;
use serde_json::{json, Value};

fn request(id: u64, method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

fn call(id: u64, tool: &str, arguments: Value) -> Value {
    request(
        id,
        "tools/call",
        json!({"name": tool, "arguments": arguments}),
    )
}

/// Session: `initialize`, `notifications/initialized`, then the messages. Returns the
/// answers by id; stdout holds JSON-RPC messages only.
fn session(cmd: &mut Command, messages: &[Value]) -> Vec<Value> {
    let mut input = vec![
        request(
            0,
            "initialize",
            json!({"protocolVersion": "2025-06-18", "capabilities": {},
                   "clientInfo": {"name": "test", "version": "0"}}),
        ),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
    ];
    input.extend(messages.iter().cloned());
    let stdin: String = input.iter().map(|m| format!("{m}\n")).collect();
    let output = cmd
        .args(["mcp", "serve"])
        .write_stdin(stdin)
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    let mut answers: Vec<Value> = stdout
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("not JSON-RPC ({e}): {l}")))
        .collect();
    answers.sort_by_key(|a| a["id"].as_u64());
    assert_eq!(answers.len(), messages.len() + 1, "{answers:?}");
    for (i, a) in answers.iter().enumerate() {
        assert_eq!(a["jsonrpc"], "2.0");
        assert_eq!(a["id"], i as u64);
    }
    answers
}

/// Envelope carried by a tool result, and its `isError`.
fn envelope(answer: &Value) -> (Value, bool) {
    let r = &answer["result"];
    assert_eq!(r["content"][0]["type"], "text");
    let env = serde_json::from_str(r["content"][0]["text"].as_str().unwrap()).unwrap();
    (env, r["isError"].as_bool().unwrap())
}

#[test]
fn test_mcp_initialize_and_tools_list() {
    let svc = nominal();
    let a = session(&mut svc.cmd(), &[request(1, "tools/list", json!({}))]);
    let init = &a[0]["result"];
    assert_eq!(init["protocolVersion"], "2025-06-18");
    assert_eq!(init["serverInfo"]["name"], "cube");
    assert_eq!(init["capabilities"]["tools"]["listChanged"], false);
    let instructions = init["instructions"].as_str().unwrap();
    assert!(instructions.contains(&svc.url), "{instructions}");
    assert!(instructions.contains("- query {cube, measure?"));
    assert!(instructions.contains("demander cette valeur"), "the skill");

    let tools = a[1]["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(names, ["schema", "query", "sql"]);
    let query = &tools[1];
    assert_eq!(query["inputSchema"]["required"], json!(["cube"]));
    assert_eq!(
        query["inputSchema"]["properties"]["group-by"]["type"],
        "array"
    );
    assert!(query["inputSchema"]["properties"].get("format").is_none());
    assert!(query["description"]
        .as_str()
        .unwrap()
        .contains(r#""group-by":["faculte"]"#));
    assert!(
        svc.requests().is_empty(),
        "no service call before a tool call"
    );
}

#[test]
fn test_mcp_tools_call_success() {
    let svc = nominal();
    let a = session(
        &mut svc.cmd(),
        &[
            call(1, "schema", json!({"cube": "etudiants"})),
            call(
                2,
                "query",
                json!({"cube": "etudiants", "measure": ["effectif_rg"],
                       "filter": ["semestre=2025A"], "group_by": "faculte"}),
            ),
            call(3, "schema", json!({})),
        ],
    );
    let (env, is_error) = envelope(&a[1]);
    assert!(!is_error);
    assert_eq!(env["ok"], true);
    assert_eq!(
        env["result"]["examples"][0],
        "cube query etudiants --measure effectif_rg --filter semestre=2025P"
    );
    assert!(env["result"]["instructions"].is_array());

    let (env, is_error) = envelope(&a[2]);
    assert!(!is_error);
    assert_eq!(env["result"]["row_count"], 2);
    assert_eq!(
        env["result"]["rows"][0],
        json!({"faculte": "SSP", "effectif_rg": 120})
    );
    let q = svc
        .requests()
        .into_iter()
        .find(|r| r.path == "/query")
        .unwrap();
    let body: Value = serde_json::from_str(&q.body).unwrap();
    assert_eq!(body["dimensions"], json!(["etudiants.faculte"]));
    assert_eq!(body["filters"][0]["values"], json!(["2025A"]));

    let (env, _) = envelope(&a[3]);
    assert_eq!(env["result"][0]["name"], "etudiants");
}

#[test]
fn test_mcp_tools_call_errors_keep_the_corrective_message() {
    let svc = nominal();
    let a = session(
        &mut svc.cmd(),
        &[
            call(
                1,
                "query",
                json!({"cube": "etudiants", "measure": ["effectif_rg"]}),
            ),
            call(2, "query", json!({"cube": "etudiants", "mesure": ["x"]})),
            call(3, "schema", json!({"cube": "etudiant"})),
            call(4, "feedback", json!({"message": "hi"})),
        ],
    );
    let (env, is_error) = envelope(&a[1]);
    assert!(is_error);
    assert_eq!(env["ok"], false);
    let msg = env["error"]["message"].as_str().unwrap();
    assert!(msg.contains("Missing required filter"), "{msg}");
    assert!(
        msg.contains("Command to complete: cube query etudiants --measure effectif_rg --filter \"semestre=<value>\""),
        "{msg}"
    );

    let (env, is_error) = envelope(&a[2]);
    assert!(is_error);
    assert_eq!(env["error"]["kind"], "user_error");
    let msg = env["error"]["message"].as_str().unwrap();
    assert!(
        msg.contains("Unknown argument 'mesure'") && msg.contains("Example: {"),
        "{msg}"
    );

    let (env, is_error) = envelope(&a[3]);
    assert!(is_error);
    assert_eq!(env["error"]["kind"], "not_found");
    assert!(env["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Corrected command: cube schema etudiants"));

    assert_eq!(a[4]["error"]["code"], -32602);
    assert!(svc.requests().iter().all(|r| r.path != "/query"));
}

#[test]
fn test_mcp_service_error_is_a_tool_error() {
    let svc = FakeService::start(|_| (403, json!({"error": "refusé"}).to_string()));
    let a = session(
        &mut svc.cmd(),
        &[call(1, "sql", json!({"sql": "SELECT 1"}))],
    );
    let (env, is_error) = envelope(&a[1]);
    assert!(is_error);
    assert_eq!(env["error"]["code"], 403);
    assert_eq!(env["error"]["kind"], "forbidden");
}

#[test]
fn test_mcp_session_options_hold_for_every_call() {
    let svc = nominal();
    let mut cmd = Command::cargo_bin("cube").unwrap();
    cmd.env_remove("CUBE_SERVICE_URL")
        .env("CUBE_SERVICE_TOKEN", TOKEN)
        .args(["--service", &svc.url]);
    let a = session(&mut cmd, &[call(1, "schema", json!({"cube": "etudiants"}))]);
    let (env, is_error) = envelope(&a[1]);
    assert!(!is_error, "{env}");
    assert!(env["result"]["examples"][0]
        .as_str()
        .unwrap()
        .starts_with(&format!("cube --service {} query", svc.url)));
    assert!(a[0]["result"]["instructions"]
        .as_str()
        .unwrap()
        .contains(&format!("--service {}", svc.url)));
}

#[cfg(unix)]
#[test]
fn test_mcp_token_is_read_at_each_call() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let gcloud = dir.path().join("gcloud");
    // A new token at each run: the shell's process id.
    std::fs::write(&gcloud, "#!/bin/sh\necho \"tok-$$\"\n").unwrap();
    std::fs::set_permissions(&gcloud, std::fs::Permissions::from_mode(0o755)).unwrap();
    let svc = nominal();
    let mut cmd = Command::cargo_bin("cube").unwrap();
    cmd.env("CUBE_SERVICE_URL", &svc.url)
        .env_remove("CUBE_SERVICE_TOKEN")
        .env("PATH", dir.path())
        .env("HOME", "/nonexistent-home");
    let a = session(
        &mut cmd,
        &[call(1, "schema", json!({})), call(2, "schema", json!({}))],
    );
    assert!(!envelope(&a[1]).1 && !envelope(&a[2]).1);
    let tokens: Vec<String> = svc
        .requests()
        .into_iter()
        .map(|r| r.authorization.unwrap())
        .collect();
    assert_eq!(tokens.len(), 2);
    assert!(tokens.iter().all(|t| t.starts_with("Bearer tok-")));
    assert_ne!(tokens[0], tokens[1]);
}
