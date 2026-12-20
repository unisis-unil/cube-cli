//! Interface without a service: help, envelope of usage errors, choice of line,
//! `skill`, `clean`, `feedback`.

use assert_cmd::Command;
use predicates::prelude::*;
use serde_json::Value;

const PROD_URL: &str = "https://semantic.unisis.ch";
const DEV_URL: &str = "https://semantic-dev.unisis.ch";
const TST_URL: &str = "https://semantic-tst.unisis.ch";

fn cube() -> Command {
    let mut c = Command::cargo_bin("cube").unwrap();
    c.env_remove("CUBE_SERVICE_URL")
        .env_remove("CUBE_SERVICE_TOKEN")
        .env("HOME", "/nonexistent-home");
    c
}

fn envelope(output: &std::process::Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "enveloppe JSON attendue ({e}) : {}",
            String::from_utf8_lossy(&output.stdout)
        )
    })
}

fn error_of(output: &std::process::Output) -> Value {
    assert!(!output.status.success());
    let env = envelope(output);
    assert_eq!(env["ok"], false);
    env["error"].clone()
}

/// Message of the 401 error without token nor gcloud: it happens before any network call
/// and names the targeted service.
fn unauthorized_message(cmd: &mut Command) -> String {
    let output = cmd
        .env("PATH", "/nonexistent")
        .args(["schema"])
        .output()
        .unwrap();
    let err = error_of(&output);
    assert_eq!(err["code"], 401);
    assert_eq!(err["kind"], "auth_error");
    err["message"].as_str().unwrap().to_string()
}

// --- Help ---

#[test]
fn test_help_points_agents_to_schema_and_skill() {
    cube()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("MESSAGE FOR LLM / AI AGENTS"))
        .stdout(predicate::str::contains("'cube schema'"))
        .stdout(predicate::str::contains("'cube skill show'"))
        .stdout(predicate::str::contains("query"))
        .stdout(predicate::str::contains("skill"))
        .stdout(predicate::str::contains("sync").not())
        .stdout(predicate::str::contains("snapshots").not());
}

#[test]
fn test_help_lists_lines() {
    cube()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("--dev"))
        .stdout(predicate::str::contains("--tst"))
        .stdout(predicate::str::contains("--service"))
        .stdout(predicate::str::contains(PROD_URL))
        .stdout(predicate::str::contains(DEV_URL))
        .stdout(predicate::str::contains(TST_URL));
}

#[test]
fn test_no_args_prints_help() {
    cube()
        .assert()
        .success()
        .stdout(predicate::str::contains("MESSAGE FOR LLM"))
        .stdout(predicate::str::contains(PROD_URL));
}

#[test]
fn test_version_is_text() {
    cube()
        .arg("--version")
        .assert()
        .success()
        .stdout(format!("cube {}\n", env!("CARGO_PKG_VERSION")));
}

#[test]
fn test_query_help_from_spec() {
    cube()
        .args(["query", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--measure"))
        .stdout(predicate::str::contains("EXAMPLES"))
        .stdout(predicate::str::contains(
            "cube query etudiants --measure etudiants --filter semestre=2025A",
        ))
        .stdout(predicate::str::contains("EFFECTS"))
        .stdout(predicate::str::contains("--select").not())
        .stdout(predicate::str::contains("effectif_rg").not());
}

#[test]
fn test_actions_catalog_is_hidden_but_available() {
    cube()
        .args(["schema", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("--actions").not());
    let output = cube().args(["schema", "--actions"]).output().unwrap();
    assert!(output.status.success());
    let env = envelope(&output);
    let actions = env["result"].as_array().unwrap();
    let names: Vec<&str> = actions
        .iter()
        .map(|a| a["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "schema",
            "query",
            "sql",
            "feedback",
            "clean",
            "skill show",
            "skill install",
            "mcp serve"
        ]
    );
    assert_eq!(actions[1]["input_schema"]["required"][0], "cube");
    let tools: Vec<&str> = actions
        .iter()
        .filter_map(|a| a["mcp_tool_name"].as_str())
        .collect();
    assert_eq!(tools, ["schema", "query", "sql"]);
}

#[test]
fn test_help_names_mcp_serve() {
    cube()
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("'cube mcp serve'"));
    cube()
        .args(["mcp", "serve", "--help"])
        .assert()
        .success()
        .stdout(predicate::str::contains("schema, query and sql"))
        .stdout(predicate::str::contains(
            "claude mcp add cube -- cube mcp serve",
        ))
        .stdout(predicate::str::contains("--dev"));
}

// --- Usage errors ---

#[test]
fn test_usage_error_is_an_envelope_with_example() {
    let output = cube()
        .args(["query", "etudiants", "--mesure", "x"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let err = envelope(&output)["error"].clone();
    assert_eq!(err["kind"], "user_error");
    assert_eq!(err["code"], 1);
    let msg = err["message"].as_str().unwrap();
    assert!(msg.contains("--measure"), "{msg}");
    assert!(msg.contains("Example: cube query etudiants"), "{msg}");
}

#[test]
fn test_removed_commands_are_unknown() {
    for cmd in ["sync", "key", "snapshots"] {
        let output = cube().arg(cmd).output().unwrap();
        let err = error_of(&output);
        assert!(err["message"]
            .as_str()
            .unwrap()
            .contains("unrecognized subcommand"));
    }
}

#[test]
fn test_removed_query_flags_are_unknown() {
    for flag in ["--select", "--no-aggregate", "--indicator"] {
        let output = cube()
            .args(["query", "etudiants", flag, "x"])
            .output()
            .unwrap();
        let err = error_of(&output);
        assert!(err["message"]
            .as_str()
            .unwrap()
            .contains("unexpected argument"));
    }
}

#[test]
fn test_unknown_format_is_refused() {
    let output = cube().args(["schema", "--format", "csv"]).output().unwrap();
    let err = error_of(&output);
    assert!(err["message"].as_str().unwrap().contains("json"));
}

// --- Choice of line ---

#[test]
fn test_line_default_is_prod() {
    let msg = unauthorized_message(&mut cube());
    assert!(msg.contains(&format!("line PROD, {PROD_URL}")), "{msg}");
}

#[test]
fn test_line_dev() {
    let msg = unauthorized_message(cube().arg("--dev"));
    assert!(msg.contains(&format!("line DEV, {DEV_URL}")), "{msg}");
}

#[test]
fn test_line_tst() {
    let msg = unauthorized_message(cube().arg("--tst"));
    assert!(msg.contains(&format!("line TST, {TST_URL}")), "{msg}");
}

#[test]
fn test_line_flag_after_subcommand() {
    let output = cube()
        .env("PATH", "/nonexistent")
        .args(["schema", "--tst"])
        .output()
        .unwrap();
    let msg = error_of(&output)["message"].as_str().unwrap().to_string();
    assert!(msg.contains("line TST"), "{msg}");
}

#[test]
fn test_line_dev_and_tst_conflict() {
    let output = cube().args(["--dev", "--tst", "schema"]).output().unwrap();
    let err = error_of(&output);
    assert!(err["message"]
        .as_str()
        .unwrap()
        .contains("cannot be used with"));
}

#[test]
fn test_line_empty_env_url_is_absent() {
    let msg = unauthorized_message(cube().env("CUBE_SERVICE_URL", ""));
    assert!(msg.contains(&format!("line PROD, {PROD_URL}")), "{msg}");
}

#[test]
fn test_line_empty_service_flag_is_absent() {
    let msg = unauthorized_message(cube().args(["--dev", "--service", ""]));
    assert!(msg.contains(&format!("line DEV, {DEV_URL}")), "{msg}");
}

#[test]
fn test_line_env_url_named_in_error() {
    let msg = unauthorized_message(cube().env("CUBE_SERVICE_URL", "https://ailleurs.example"));
    assert!(
        msg.contains("CUBE_SERVICE_URL=https://ailleurs.example"),
        "{msg}"
    );
}

// --- Skill ---

#[test]
fn test_skill_show_is_text_by_default() {
    let output = cube().args(["skill", "show"]).output().unwrap();
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.starts_with("---\nname: cube\n"));
    assert!(text.contains(&format!("version: \"{}\"", env!("CARGO_PKG_VERSION"))));
    assert!(text.lines().count() <= 50);
}

#[test]
fn test_skill_show_json() {
    let output = cube()
        .args(["skill", "show", "--format", "json"])
        .output()
        .unwrap();
    let env = envelope(&output);
    assert_eq!(env["ok"], true);
    assert_eq!(env["result"]["name"], "cube");
    assert_eq!(env["result"]["version"], env!("CARGO_PKG_VERSION"));
    assert!(env["result"]["markdown"]
        .as_str()
        .unwrap()
        .contains("`cube schema`"));
}

#[test]
fn test_skill_install_for_claude_in_temp_home() {
    let home = tempfile::tempdir().unwrap();
    let output = cube()
        .env("HOME", home.path())
        .args(["skill", "install", "--for", "claude-code"])
        .output()
        .unwrap();
    let env = envelope(&output);
    assert_eq!(env["ok"], true);
    assert_eq!(env["result"]["agent"], "claude");
    let path = home.path().join(".claude/skills/cube/SKILL.md");
    assert_eq!(env["result"]["path"], path.display().to_string());
    let written = std::fs::read_to_string(&path).unwrap();
    let shown = cube().args(["skill", "show"]).output().unwrap().stdout;
    assert_eq!(
        written,
        String::from_utf8(shown).unwrap().trim_end().to_string() + "\n"
    );
}

#[test]
fn test_skill_install_other_agents_and_unknown() {
    let home = tempfile::tempdir().unwrap();
    for (agent, rel) in [
        ("codex", ".codex/skills/cube/SKILL.md"),
        ("pi", ".pi/agent/skills/cube/SKILL.md"),
    ] {
        cube()
            .env("HOME", home.path())
            .args(["skill", "install", "--for", agent, "--format", "text"])
            .assert()
            .success()
            .stdout(predicate::str::contains("Installed the cube skill"));
        assert!(home.path().join(rel).exists(), "{rel}");
    }
    let output = cube()
        .env("HOME", home.path())
        .args(["skill", "install", "--for", "vim"])
        .output()
        .unwrap();
    let err = error_of(&output);
    assert_eq!(err["kind"], "user_error");
    assert!(err["message"]
        .as_str()
        .unwrap()
        .contains("Example: cube skill install --for claude"));
}

// --- Clean ---

#[test]
fn test_clean_removes_all_legacy_caches() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join(".unisis-cube");
    let caches: Vec<_> = ["cache", "cache-dev", "cache-tst"]
        .iter()
        .map(|d| root.join(d))
        .collect();
    for c in &caches {
        std::fs::create_dir_all(c).unwrap();
        std::fs::write(c.join("etudiants.sqlite"), b"en clair").unwrap();
    }
    std::fs::write(root.join(".version_check.json"), b"{}").unwrap();

    let output = cube()
        .env("HOME", home.path())
        .args(["clean", "--yes"])
        .output()
        .unwrap();
    let env = envelope(&output);
    assert_eq!(env["result"]["removed"].as_array().unwrap().len(), 3);
    for c in &caches {
        assert!(!c.exists(), "{}", c.display());
    }
    assert!(root.join(".version_check.json").exists());
}

#[test]
fn test_clean_asks_for_confirmation() {
    let home = tempfile::tempdir().unwrap();
    let cache = home.path().join(".unisis-cube").join("cache-dev");
    std::fs::create_dir_all(&cache).unwrap();
    std::fs::write(cache.join("x.sqlite"), b"en clair").unwrap();

    cube()
        .env("HOME", home.path())
        .arg("clean")
        .write_stdin("n\n")
        .assert()
        .success()
        .stdout(predicate::str::contains("\"cancelled\":true"))
        .stderr(predicate::str::contains("Confirm deletion"));
    assert!(cache.exists());
}

#[test]
fn test_clean_nothing_to_do() {
    let home = tempfile::tempdir().unwrap();
    cube()
        .env("HOME", home.path())
        .args(["clean", "--yes", "--format", "text"])
        .assert()
        .success()
        .stdout(predicate::str::contains("Nothing to clean"));
}

// --- Feedback ---

#[test]
fn test_feedback_without_message() {
    let output = cube().arg("feedback").write_stdin("").output().unwrap();
    let err = error_of(&output);
    assert_eq!(err["kind"], "user_error");
    assert!(err["message"].as_str().unwrap().contains("Empty message"));
}
