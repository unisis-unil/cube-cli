//! `schema`, `query` and `sql` against a fake local `semantic` service (`common`).

mod common;

use assert_cmd::Command;
use common::*;
use serde_json::{json, Value};
use std::net::TcpListener;

/// JSON envelope on stdout.
fn envelope(output: &std::process::Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "enveloppe JSON attendue ({e}) : {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

/// Error of the envelope, with a non-zero exit code.
fn error_of(output: &std::process::Output) -> Value {
    assert!(!output.status.success());
    let env = envelope(output);
    assert_eq!(env["ok"], false);
    env["error"].clone()
}

fn result_of(output: &std::process::Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let env = envelope(output);
    assert_eq!(env["ok"], true);
    env["result"].clone()
}

fn query_body(svc: &FakeService) -> Value {
    let q = svc
        .requests()
        .into_iter()
        .find(|r| r.path == "/query")
        .expect("POST /query");
    serde_json::from_str(&q.body).unwrap()
}

// --- query ---

#[test]
fn test_service_query_sends_translated_body() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args([
            "query",
            "etudiants",
            "--measure",
            "effectif_rg",
            "--group-by",
            "faculte",
            "--filter",
            "semestre=2025A",
            "faculte=FBM",
            "faculte=SSP",
            "annee=2024",
            "--exclude",
            "faculte=HEC",
            "--segment",
            "reguliers",
            "--arrange",
            "effectif_rg:desc",
            "--limit",
            "5",
        ])
        .output()
        .unwrap();
    let result = result_of(&output);

    let reqs = svc.requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(
        (reqs[0].method.as_str(), reqs[0].path.as_str()),
        ("GET", "/cubes/etudiants")
    );
    assert_eq!(
        reqs[1].authorization.as_deref(),
        Some("Bearer jeton-de-test")
    );
    assert_eq!(
        query_body(&svc),
        json!({
            "cube": "etudiants",
            "measures": ["etudiants.effectif_rg"],
            "dimensions": ["etudiants.faculte"],
            "filters": [
                {"member": "etudiants.semestre", "operator": "equals", "values": ["2025A"]},
                {"member": "etudiants.faculte", "operator": "equals", "values": ["FBM", "SSP"]},
                {"member": "etudiants.annee", "operator": "equals", "values": [2024]},
                {"member": "etudiants.faculte", "operator": "notEquals", "values": ["HEC"]}
            ],
            "segments": ["etudiants.reguliers"],
            "order": [{"member": "etudiants.effectif_rg", "direction": "desc"}],
            "limit": 5
        })
    );
    assert_eq!(result["row_count"], 2);
    assert_eq!(
        result["rows"][0],
        json!({"faculte": "SSP", "effectif_rg": 120})
    );
    assert!(result.get("warnings").is_none());
}

#[test]
fn test_service_query_titles_are_accepted_as_names() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args([
            "query",
            "etudiants",
            "--measure",
            "Inscriptions",
            "--group-by",
            "Faculté",
            "--filter",
            "semestre=2025A",
            "--segment",
            "Étudiants réguliers",
        ])
        .output()
        .unwrap();
    result_of(&output);
    let body = query_body(&svc);
    assert_eq!(body["measures"], json!(["etudiants.inscriptions"]));
    assert_eq!(body["dimensions"], json!(["etudiants.faculte"]));
    assert_eq!(body["segments"], json!(["etudiants.reguliers"]));
}

#[test]
fn test_service_query_prefixed_members_and_plain_columns() {
    let svc = contract();
    let output = svc
        .cmd()
        .args([
            "query",
            "etudiants",
            "--measure",
            "Étudiants (règle RG)",
            "--group-by",
            "Faculté",
            "--filter",
            "semestre=2025A",
        ])
        .output()
        .unwrap();
    let result = result_of(&output);
    assert_eq!(
        result["rows"],
        json!([{"faculte": "SSP", "effectif_rg": 120}])
    );
    let body = query_body(&svc);
    assert_eq!(body["filters"][0]["member"], "etudiants.semestre");
}

#[test]
fn test_service_query_default_measure_and_csv() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args([
            "query",
            "etudiants",
            "--group-by",
            "faculte",
            "--filter",
            "semestre=2025A",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("first measure of the cube, effectif_rg"));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.starts_with("faculte,effectif_rg\n"));
    assert!(stdout.contains("SSP,120"));
    assert_eq!(
        query_body(&svc)["measures"],
        json!(["etudiants.effectif_rg"])
    );
}

#[test]
fn test_service_query_default_measure_note_in_result() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args(["query", "etudiants", "--filter", "semestre=2025A"])
        .output()
        .unwrap();
    let result = result_of(&output);
    assert!(result["warnings"][0]["message"]
        .as_str()
        .unwrap()
        .contains("effectif_rg"));
}

#[test]
fn test_service_query_table_output() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args([
            "query",
            "etudiants",
            "--measure",
            "effectif_rg",
            "--group-by",
            "faculte",
            "--filter",
            "semestre=2025A",
            "--format",
            "table",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("SSP") && stdout.contains('|'));
}

#[test]
fn test_service_query_refuses_missing_required_filter() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args([
            "query",
            "etudiants",
            "--measure",
            "effectif_rg",
            "--group-by",
            "faculte",
        ])
        .output()
        .unwrap();
    let err = error_of(&output);
    assert_eq!(err["code"], 1);
    assert_eq!(err["kind"], "user_error");
    let msg = err["message"].as_str().unwrap();
    assert!(msg.contains("ask the user for it"), "{msg}");
    assert!(
        msg.contains("Recent values of semestre: 2025A, 2025P"),
        "{msg}"
    );
    assert!(msg.contains("--filter \"semestre=<value>\""), "{msg}");
    // Refused before calling /query
    assert!(svc.requests().iter().all(|r| r.path != "/query"));
}

#[test]
fn test_service_query_unknown_name_uses_cli_suggestions() {
    let svc = FakeService::start(|r| match r.path.as_str() {
        "/cubes/etudiants" => (200, cube_json()),
        _ => (
            400,
            json!({"error": "unknown dimension: niveau"}).to_string(),
        ),
    });
    let output = svc
        .cmd()
        .args([
            "query",
            "etudiants",
            "--measure",
            "effectif_rg",
            "--group-by",
            "niveau",
            "--filter",
            "semestre=2025A",
        ])
        .output()
        .unwrap();
    let err = error_of(&output);
    assert_eq!(err["kind"], "user_error");
    let msg = err["message"].as_str().unwrap();
    assert!(msg.contains("unknown dimension 'niveau'"), "{msg}");
    assert!(msg.contains("niveau_rg (Niveau d'étude)"), "{msg}");
    assert!(msg.contains(
        "Corrected command: cube query etudiants --measure effectif_rg \
         --filter semestre=2025A --group-by niveau_rg"
    ));
    // The unknown name is sent as is: the service decides.
    assert_eq!(query_body(&svc)["dimensions"], json!(["etudiants.niveau"]));
}

#[test]
fn test_service_query_unknown_name_uses_service_suggestions() {
    let svc = contract();
    let output = svc
        .cmd()
        .args([
            "query",
            "etudiants",
            "--group-by",
            "niveau",
            "--filter",
            "semestre=2025A",
        ])
        .output()
        .unwrap();
    let err = error_of(&output);
    assert_eq!(err["kind"], "user_error");
    let msg = err["message"].as_str().unwrap();
    assert!(
        msg.contains(
            "unknown dimension 'niveau'; nearest names: niveau_faculte (Niveau (faculté)), \
             niveau_rg (Niveau d'étude)"
        ),
        "{msg}"
    );
    assert!(
        msg.contains("Corrected command: cube query etudiants --measure effectif_rg --filter semestre=2025A --group-by niveau_faculte"),
        "{msg}"
    );
}

#[test]
fn test_service_query_empty_result_warns_on_unknown_value() {
    let svc = FakeService::start(|r| match (r.method.as_str(), r.path.as_str()) {
        ("GET", "/cubes/etudiants") => (200, cube_json()),
        ("GET", p) if p.starts_with("/cubes/etudiants/dimensions/semestre") => {
            (200, semestre_values())
        }
        _ => (
            200,
            json!({"columns": [{"name": "effectif_rg"}], "data": [{"effectif_rg": 0}],
                   "rows": 1, "truncated": false})
            .to_string(),
        ),
    });
    let output = svc
        .cmd()
        .args([
            "query",
            "etudiants",
            "--measure",
            "effectif_rg",
            "--filter",
            "semestre=2025-A",
        ])
        .output()
        .unwrap();
    let result = result_of(&output);
    let w = &result["warnings"][0];
    assert_eq!(
        (w["dimension"].clone(), w["value"].clone()),
        (json!("semestre"), json!("2025-A"))
    );
    assert_eq!(w["suggestions"][0], "2025A");
    let m = w["message"].as_str().unwrap();
    assert!(
        m.contains("value '2025-A' of filter semestre does not exist"),
        "{m}"
    );
}

#[test]
fn test_service_query_relays_service_warning_without_level2() {
    let svc = contract();
    let output = svc
        .cmd()
        .args(["query", "etudiants", "--filter", "semestre=2025-A"])
        .output()
        .unwrap();
    let result = result_of(&output);
    assert_eq!(
        result["warnings"][0],
        json!({"dimension": "semestre", "value": "2025-A", "message": "value not in the cube: no row has semestre = 2025-A",
               "suggestions": ["2025A", "2025P"]})
    );
    assert!(svc
        .requests()
        .iter()
        .all(|r| !r.path.contains("/dimensions/")));
}

#[test]
fn test_service_query_unknown_cube_suggests() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args(["query", "etudiant", "--filter", "semestre=2025A"])
        .output()
        .unwrap();
    let err = error_of(&output);
    assert_eq!(
        (err["code"].clone(), err["kind"].clone()),
        (json!(404), json!("not_found"))
    );
    let msg = err["message"].as_str().unwrap();
    assert!(
        msg.contains("Nearest cubes: etudiants (Étudiants)"),
        "{msg}"
    );
    assert!(
        msg.contains("Corrected command: cube query etudiants --filter semestre=2025A"),
        "{msg}"
    );
}

#[test]
fn test_service_flag_instead_of_env() {
    let svc = nominal();
    let output = Command::cargo_bin("cube")
        .unwrap()
        .env_remove("CUBE_SERVICE_URL")
        .env("CUBE_SERVICE_TOKEN", TOKEN)
        .args(["--service", &svc.url, "schema", "etudiants"])
        .output()
        .unwrap();
    let result = result_of(&output);
    assert_eq!(svc.requests()[0].path, "/cubes/etudiants");
    // Commands to copy keep the option that selects the service.
    assert!(result["examples"][0]
        .as_str()
        .unwrap()
        .starts_with(&format!("cube --service {} query etudiants", svc.url)));
}

// --- schema ---

#[test]
fn test_service_schema_catalog_with_search() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args(["schema", "--search", "étud"])
        .output()
        .unwrap();
    let cubes = result_of(&output);
    assert_eq!(
        cubes,
        json!([{"name": "etudiants", "title": "Étudiants", "description": "Inscriptions", "domain": "etu"}])
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("snapshot 42"));
}

#[test]
fn test_service_schema_cube_level1() {
    let svc = nominal();
    let output = svc.cmd().args(["schema", "etudiants"]).output().unwrap();
    let s = result_of(&output);
    for gone in [
        "cube",
        "cube_description",
        "measure",
        "measure_description",
        "derived_from",
    ] {
        assert!(s.get(gone).is_none(), "{gone}");
    }
    assert_eq!(s["measures"][0]["additivity"], "non_additive");
    assert_eq!(s["measures"][0]["non_additive_dimension"], "semestre");
    assert_eq!(s["measures"][0]["unit"], "personnes");
    assert_eq!(s["pitfalls"].as_array().unwrap().len(), 1);
    assert_eq!(s["sample_questions"].as_array().unwrap().len(), 1);
    assert_eq!(s["dimensions"][0]["filter"], "required");
    assert_eq!(
        s["filters"]["required"],
        json!([{"name": "semestre", "title": "Semestre", "distinct_count": 2,
                "values": ["2025A", "2025P"]}])
    );
    assert_eq!(
        s["instructions"],
        json!(["If the question does not give the value of a required filter, ask the user for this value."])
    );
    assert_eq!(
        s["examples"],
        json!([
            "cube query etudiants --measure effectif_rg --filter semestre=2025P",
            "cube query etudiants --measure effectif_rg --filter semestre=2025P --group-by faculte"
        ])
    );
    assert_eq!(s["dimensions"][2]["parent"], "faculte");
    // Fallback: the required filter's values come from level 2.
    assert!(svc
        .requests()
        .iter()
        .any(|r| r.path.starts_with("/cubes/etudiants/dimensions/semestre")));
}

#[test]
fn test_service_schema_cube_level1_uses_service_extract() {
    let svc = contract();
    let output = svc.cmd().args(["schema", "etudiants"]).output().unwrap();
    let s = result_of(&output);
    assert_eq!(s["base_filter"], "Périmètre du cube");
    assert_eq!(
        s["filters"]["required"][0],
        json!({"name": "semestre", "title": "Semestre", "distinct_count": 33,
               "first_values": ["2010A", "2011A"], "last_values": ["2026A", "2026P"]})
    );
    assert_eq!(s["dimensions"][4]["max"], 2025);
    assert!(s.get("segments").is_none());
    assert!(s["examples"][0]
        .as_str()
        .unwrap()
        .ends_with("--filter semestre=2026P"));
    assert_eq!(svc.requests().len(), 1, "no call to level 2");
}

#[test]
fn test_service_schema_dimension_values() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args(["schema", "etudiants", "semestre"])
        .output()
        .unwrap();
    let v = result_of(&output);
    assert_eq!(v["dimension"], "semestre");
    assert_eq!(v["distinct_count"], 2);
    assert_eq!(v["values"], json!(["2025A", "2025P"]));
    assert!(svc.requests()[0].path.contains("limit="));
}

#[test]
fn test_service_schema_dimension_by_title_and_unknown() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args(["schema", "etudiants", "Semestre"])
        .output()
        .unwrap();
    assert_eq!(result_of(&output)["dimension"], "semestre");

    let output = svc
        .cmd()
        .args(["schema", "etudiants", "niveau"])
        .output()
        .unwrap();
    let err = error_of(&output);
    let msg = err["message"].as_str().unwrap();
    assert!(
        msg.contains("Nearest names: niveau_rg (Niveau d'étude)"),
        "{msg}"
    );
    assert!(
        msg.contains("Corrected command: cube schema etudiants niveau_rg"),
        "{msg}"
    );
}

#[test]
fn test_service_schema_dimension_unknown_uses_service_suggestions() {
    let svc = FakeService::start(|r| match r.path.as_str() {
        "/cubes/etudiants" => (200, cube_json()),
        _ => (
            400,
            json!({"error": "unknown dimension: niv; similar names: niveau_rg (Niveau d'étude)",
                   "suggestions": [{"name": "niveau_rg", "title": "Niveau d'étude"}]})
            .to_string(),
        ),
    });
    let output = svc
        .cmd()
        .args(["schema", "etudiants", "niv"])
        .output()
        .unwrap();
    let msg = error_of(&output)["message"].as_str().unwrap().to_string();
    assert!(
        msg.contains(
            "Unknown dimension 'niv' in cube etudiants. Nearest names: niveau_rg (Niveau d'étude)."
        ),
        "{msg}"
    );
    assert!(
        msg.ends_with("Corrected command: cube schema etudiants niveau_rg"),
        "{msg}"
    );
}

#[test]
fn test_service_schema_text_format() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args(["schema", "etudiants", "--format", "text"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let v: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(v["name"], "etudiants");
    assert!(String::from_utf8_lossy(&output.stdout).contains("\n  \"name\""));
}

// --- sql ---

#[test]
fn test_service_sql_without_cube() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args([
            "sql",
            "SELECT count(*) AS n FROM etu.inscriptions",
            "--format",
            "csv",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("n\n7\n"));
    let body: Value = serde_json::from_str(&svc.requests()[0].body).unwrap();
    assert_eq!(
        body,
        json!({"sql": "SELECT count(*) AS n FROM etu.inscriptions"})
    );
}

#[test]
fn test_service_sql_envelope_with_cube_note() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args(["sql", "etudiants", "SELECT 7 AS n"])
        .output()
        .unwrap();
    let result = result_of(&output);
    assert_eq!(result["rows"], json!([{"n": 7}]));
    assert!(result["warnings"][0]["message"]
        .as_str()
        .unwrap()
        .contains("'etudiants' is ignored"));
}

// --- HTTP errors ---

fn failing(status: u16, msg: &'static str) -> FakeService {
    FakeService::start(move |_| (status, json!({ "error": msg }).to_string()))
}

#[test]
fn test_service_401_names_gcloud_or_env() {
    let svc = failing(401, "authentification refusée");
    let output = svc.cmd().args(["schema"]).output().unwrap();
    let err = error_of(&output);
    assert_eq!(err["code"], 401);
    assert_eq!(err["kind"], "auth_error");
    assert!(err["message"]
        .as_str()
        .unwrap()
        .contains("CUBE_SERVICE_TOKEN"));
}

#[test]
fn test_service_403() {
    let svc = failing(
        403,
        "free SQL is reserved for the group that reads everything",
    );
    let output = svc.cmd().args(["sql", "SELECT 1"]).output().unwrap();
    let err = error_of(&output);
    assert_eq!(err["code"], 403);
    assert_eq!(err["kind"], "forbidden");
    let msg = err["message"].as_str().unwrap();
    assert!(msg.contains("free SQL is reserved"));
    assert!(msg.contains("turn on the UNIL VPN") && msg.contains("ducklake@unisis.ch"));
}

#[test]
fn test_service_404_unknown_cube_without_catalog() {
    let svc = failing(404, "unknown cube: zzz");
    let output = svc.cmd().args(["schema", "zzz"]).output().unwrap();
    let err = error_of(&output);
    assert_eq!(err["code"], 404);
    assert_eq!(err["kind"], "not_found");
    assert!(err["message"]
        .as_str()
        .unwrap()
        .contains("unknown cube: zzz"));
}

#[test]
fn test_service_error_in_body_after_200() {
    let svc = FakeService::start(|_| {
        (
            200,
            json!({"columns": [], "data": [], "error": "Conversion Error", "rows": 0, "truncated": false})
                .to_string(),
        )
    });
    let output = svc.cmd().args(["sql", "SELECT 1"]).output().unwrap();
    let err = error_of(&output);
    assert_eq!(err["kind"], "service_error");
    assert!(err["message"]
        .as_str()
        .unwrap()
        .contains("Conversion Error"));
}

#[test]
fn test_service_without_token_and_without_gcloud() {
    let svc = nominal();
    let output = Command::cargo_bin("cube")
        .unwrap()
        .env("CUBE_SERVICE_URL", &svc.url)
        .env_remove("CUBE_SERVICE_TOKEN")
        .env("PATH", "/nonexistent")
        .env("HOME", "/nonexistent-home")
        .args(["schema"])
        .output()
        .unwrap();
    let err = error_of(&output);
    assert_eq!(err["code"], 401);
    assert!(err["message"]
        .as_str()
        .unwrap()
        .contains("gcloud auth login"));
    assert!(svc.requests().is_empty());
}

#[test]
fn test_service_unreachable() {
    let url = closed_port_url();
    let output = Command::cargo_bin("cube")
        .unwrap()
        .env_remove("CUBE_SERVICE_URL")
        .env("CUBE_SERVICE_TOKEN", TOKEN)
        .args(["--service", &url, "schema"])
        .output()
        .unwrap();
    let err = error_of(&output);
    assert_eq!(err["code"], 503);
    assert_eq!(err["kind"], "unreachable");
    let msg = err["message"].as_str().unwrap();
    assert!(msg.contains(&format!("--service {url}")));
    assert!(msg.contains("turn on the UNIL VPN"));
}

// --- precedence of --service and CUBE_SERVICE_URL over the line ---

/// Closed port: bind a port, then release it.
fn closed_port_url() -> String {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    format!("http://127.0.0.1:{port}")
}

#[test]
fn test_service_flag_beats_env_and_line() {
    let svc = nominal();
    let output = Command::cargo_bin("cube")
        .unwrap()
        .env("CUBE_SERVICE_URL", closed_port_url())
        .env("CUBE_SERVICE_TOKEN", TOKEN)
        .args(["--dev", "--service", &svc.url, "schema", "etudiants"])
        .output()
        .unwrap();
    result_of(&output);
    assert_eq!(svc.requests()[0].path, "/cubes/etudiants");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(&format!(
        "--dev has no effect: the URL comes from --service {}",
        svc.url
    )));
}

#[test]
fn test_service_env_beats_line() {
    let svc = nominal();
    let output = svc.cmd().args(["--dev", "schema"]).output().unwrap();
    result_of(&output);
    assert_eq!(svc.requests()[0].path, "/catalog");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--dev has no effect"));
    assert!(stderr.contains(&format!("CUBE_SERVICE_URL={}, snapshot 42", svc.url)));
}

#[test]
fn test_service_empty_flag_falls_back_to_env() {
    let svc = nominal();
    let output = svc
        .cmd()
        .args(["--service", "", "schema", "etudiants"])
        .output()
        .unwrap();
    result_of(&output);
    assert_eq!(svc.requests()[0].path, "/cubes/etudiants");
}

#[test]
fn test_service_no_line_note_without_line_flag() {
    let svc = nominal();
    let output = svc.cmd().args(["schema", "etudiants"]).output().unwrap();
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("has no effect"));
}

/// Signed-looking identity tokens that expire in 2100.
#[cfg(unix)]
const JWT_A: &str = "eyJhbGciOiJSUzI1NiJ9.eyJleHAiOjQxMDI0NDQ4MDAsIm4iOiJhIn0.sig";
#[cfg(unix)]
const JWT_B: &str = "eyJhbGciOiJSUzI1NiJ9.eyJleHAiOjQxMDI0NDQ4MDAsIm4iOiJiIn0.sig";

/// Fake gcloud that prints `token` and counts its runs in `<dir>/runs`.
#[cfg(unix)]
fn fake_gcloud(dir: &std::path::Path, token: &str) {
    use std::os::unix::fs::PermissionsExt;
    let gcloud = dir.join("gcloud");
    let script = format!(
        "#!/bin/sh\necho x >> '{}/runs'\necho '{token}'\n",
        dir.display()
    );
    std::fs::write(&gcloud, script).unwrap();
    std::fs::set_permissions(&gcloud, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[cfg(unix)]
fn gcloud_runs(dir: &std::path::Path) -> usize {
    std::fs::read_to_string(dir.join("runs"))
        .map(|s| s.lines().count())
        .unwrap_or(0)
}

#[cfg(unix)]
#[test]
fn test_service_token_cached_between_runs() {
    use std::os::unix::fs::PermissionsExt;
    let bin = tempfile::tempdir().unwrap();
    let home = tempfile::tempdir().unwrap();
    fake_gcloud(bin.path(), JWT_A);
    let svc = nominal();
    for _ in 0..2 {
        let output = Command::cargo_bin("cube")
            .unwrap()
            .env("CUBE_SERVICE_URL", &svc.url)
            .env_remove("CUBE_SERVICE_TOKEN")
            .env("PATH", bin.path())
            .env("HOME", home.path())
            .args(["schema"])
            .output()
            .unwrap();
        assert!(output.status.success());
    }
    assert_eq!(gcloud_runs(bin.path()), 1);
    let bearer = format!("Bearer {JWT_A}");
    assert!(svc
        .requests()
        .iter()
        .all(|r| r.authorization.as_deref() == Some(bearer.as_str())));
    let cache = home.path().join(".unisis-cube").join("identity-token");
    let mode = std::fs::metadata(&cache).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}

#[cfg(unix)]
#[test]
fn test_service_refused_cached_token_is_replaced() {
    let bin = tempfile::tempdir().unwrap();
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join(".unisis-cube");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("identity-token"), JWT_A).unwrap();
    fake_gcloud(bin.path(), JWT_B);
    let refused = format!("Bearer {JWT_A}");
    let ok = catalog_json();
    let svc = FakeService::start(move |r| {
        if r.authorization.as_deref() == Some(refused.as_str()) {
            (401, json!({"error": "token expired"}).to_string())
        } else {
            (200, ok.clone())
        }
    });
    let output = Command::cargo_bin("cube")
        .unwrap()
        .env("CUBE_SERVICE_URL", &svc.url)
        .env_remove("CUBE_SERVICE_TOKEN")
        .env("PATH", bin.path())
        .env("HOME", home.path())
        .args(["schema"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let auth: Vec<String> = svc
        .requests()
        .into_iter()
        .map(|r| r.authorization.unwrap())
        .collect();
    assert_eq!(
        auth,
        vec![format!("Bearer {JWT_A}"), format!("Bearer {JWT_B}")]
    );
    assert_eq!(gcloud_runs(bin.path()), 1);
    assert_eq!(
        std::fs::read_to_string(dir.join("identity-token")).unwrap(),
        JWT_B
    );
}
