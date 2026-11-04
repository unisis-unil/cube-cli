//! Fake local `semantic` service (TcpListener in a thread) that records the requests
//! it receives and returns fixed responses; shared by the `service` and `mcp` tests.
#![allow(dead_code)]

use assert_cmd::Command;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;

pub const TOKEN: &str = "jeton-de-test";

#[derive(Clone, Debug)]
pub struct Recorded {
    pub method: String,
    pub path: String,
    pub authorization: Option<String>,
    pub body: String,
}

pub type Responder = dyn Fn(&Recorded) -> (u16, String) + Send + Sync;

pub struct FakeService {
    pub url: String,
    requests: Arc<Mutex<Vec<Recorded>>>,
}

impl FakeService {
    pub fn start(responder: impl Fn(&Recorded) -> (u16, String) + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        let responder: Arc<Responder> = Arc::new(responder);
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let Some(req) = read_request(&mut stream) else {
                    continue;
                };
                let (status, body) = responder(&req);
                recorded.lock().unwrap().push(req);
                let resp = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json; charset=utf-8\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        });
        FakeService { url, requests }
    }

    pub fn requests(&self) -> Vec<Recorded> {
        self.requests.lock().unwrap().clone()
    }

    pub fn cmd(&self) -> Command {
        let mut c = Command::cargo_bin("cube").unwrap();
        c.env("CUBE_SERVICE_URL", &self.url)
            .env("CUBE_SERVICE_TOKEN", TOKEN);
        c
    }
}

pub fn read_request(stream: &mut std::net::TcpStream) -> Option<Recorded> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let mut length = 0usize;
    let mut authorization = None;
    loop {
        let mut h = String::new();
        reader.read_line(&mut h).ok()?;
        let h = h.trim_end();
        if h.is_empty() {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            match k.trim().to_ascii_lowercase().as_str() {
                "content-length" => length = v.trim().parse().unwrap_or(0),
                "authorization" => authorization = Some(v.trim().to_string()),
                _ => {}
            }
        }
    }
    let mut body = vec![0u8; length];
    reader.read_exact(&mut body).ok()?;
    Some(Recorded {
        method,
        path,
        authorization,
        body: String::from_utf8_lossy(&body).to_string(),
    })
}

/// Raw level 1 of cube `etudiants`, in the shape of the service's GET /cubes/{cube}:
/// `semestre` required, no extract of values (the service leaves out the extract of a
/// dimension whose computation fails).
pub fn cube_value() -> Value {
    json!({
        "name": "etudiants", "title": "Étudiants",
        "description": "Inscriptions des étudiants, par semestre.",
        "domain": "etu", "table": "etu.inscriptions", "source": "SISE",
        "derived_from": "",
        "grain": "une inscription par personne et par semestre",
        "pitfalls": ["effectif_rg compte des personnes : ne pas le sommer sur plusieurs semestres."],
        "sample_questions": ["Combien d'étudiants en FDL au semestre 2025A ?"],
        "file": "etu/etudiants.yml",
        "measures": [
            {"name": "effectif_rg", "title": "Étudiants (règle RG)", "type": "count_distinct",
             "unit": "personnes", "additivity": "non_additive", "non_additive_dimension": "semestre"},
            {"name": "inscriptions", "title": "Inscriptions", "type": "count", "unit": "inscriptions"}
        ],
        "dimensions": [
            {"name": "semestre", "title": "Semestre", "type": "string", "filter": "required"},
            {"name": "faculte", "title": "Faculté", "type": "string"},
            {"name": "division", "title": "Division", "type": "string"},
            {"name": "niveau_rg", "title": "Niveau d'étude", "type": "string"},
            {"name": "annee", "type": "number"}
        ],
        "segments": [{"name": "reguliers", "title": "Étudiants réguliers"}],
        "hierarchies": [{"name": "structure", "levels": ["faculte", "division"]}]
    })
}

pub fn cube_json() -> String {
    cube_value().to_string()
}

pub fn query_json() -> String {
    json!({
        "columns": [{"name": "faculte", "type": "VARCHAR"}, {"name": "effectif_rg", "type": "BIGINT"}],
        "data": [{"faculte": "SSP", "effectif_rg": 120}, {"faculte": "FBM", "effectif_rg": 80}],
        "rows": 2, "truncated": false
    })
    .to_string()
}

/// Level 2 (GET /cubes/{cube}/dimensions/{dim}): columns `value` and `rows`.
pub fn semestre_values() -> String {
    json!({"columns": [{"name": "value", "type": "VARCHAR"}, {"name": "rows", "type": "BIGINT"}],
           "data": [{"value": "2025A", "rows": 10}, {"value": "2025P", "rows": 8}],
           "rows": 2, "truncated": false})
    .to_string()
}

/// GET /catalog: `group` of the token's owner, `domains`, `cubes`, `tables`.
pub fn catalog_json() -> String {
    json!({"snapshot": "42", "group": "unisis",
        "domains": [{"domain": "etu", "title": "Étudiants"}, {"domain": "pers", "title": "Personnel"}],
        "cubes": [
            {"name": "etudiants", "title": "Étudiants", "description": "Inscriptions", "domain": "etu"},
            {"name": "personnel", "title": "Personnel", "description": "Collaborateurs", "domain": "pers"}
        ],
        "tables": [{"table": "etu.inscriptions", "description": "Inscriptions", "cubes": ["etudiants"]}]
    })
    .to_string()
}

/// Nominal service: cube `etudiants`, catalogue, values, /query and /sql.
pub fn nominal() -> FakeService {
    FakeService::start(|r| match (r.method.as_str(), r.path.as_str()) {
        ("GET", "/catalog") => (200, catalog_json()),
        ("GET", "/cubes/etudiants") => (200, cube_json()),
        ("GET", p) if p.starts_with("/cubes/etudiants/dimensions/semestre") => {
            (200, semestre_values())
        }
        ("GET", p) if p.starts_with("/cubes/etudiants/dimensions/") => {
            let dim = p["/cubes/etudiants/dimensions/".len()..]
                .split('?')
                .next()
                .unwrap_or_default();
            (
                400,
                json!({"error": format!("unknown dimension: {dim}"), "suggestions": []})
                    .to_string(),
            )
        }
        ("GET", p) if p.starts_with("/cubes/") => (
            404,
            json!({"error": format!("unknown cube: {}", &p["/cubes/".len()..])}).to_string(),
        ),
        ("POST", "/query") => (200, query_json()),
        ("POST", "/sql") => (
            200,
            json!({"columns": [{"name": "n"}], "data": [{"n": 7}], "rows": 1, "truncated": false})
                .to_string(),
        ),
        _ => (
            404,
            json!({"error": format!("unknown route: {}", r.path)}).to_string(),
        ),
    })
}

/// Service whose level 1 carries the extracts: `base_filter`, extract of values on
/// each dimension, `warnings` for an unknown text value, 400 with `suggestions` for an
/// unknown name. Level 2 answers 500: the CLI must not need it.
pub fn contract() -> FakeService {
    FakeService::start(|r| match (r.method.as_str(), r.path.as_str()) {
        ("GET", "/cubes/etudiants") => {
            let mut c = cube_value();
            c["base_filter"] = json!("Périmètre du cube");
            c["segments"] = json!([]);
            c["dimensions"][0]["distinct_count"] = json!(33);
            c["dimensions"][0]["first_values"] = json!(["2010A", "2011A"]);
            c["dimensions"][0]["last_values"] = json!(["2026A", "2026P"]);
            c["dimensions"][1]["distinct_count"] = json!(2);
            c["dimensions"][1]["values"] = json!(["FBM", "SSP"]);
            c["dimensions"][4]["distinct_count"] = json!(23);
            c["dimensions"][4]["min"] = json!(2003);
            c["dimensions"][4]["max"] = json!(2025);
            (200, c.to_string())
        }
        ("POST", "/query") => {
            let body: Value = serde_json::from_str(&r.body).unwrap();
            if body["dimensions"] == json!(["etudiants.niveau"]) {
                return (
                    400,
                    json!({"error": "unknown dimension: niveau; similar names: niveau_faculte (Niveau (faculté)), niveau_rg (Niveau d'étude)",
                           "suggestions": [{"name": "niveau_faculte", "title": "Niveau (faculté)"},
                                           {"name": "niveau_rg", "title": "Niveau d'étude"}]})
                    .to_string(),
                );
            }
            if body["filters"][0]["values"] == json!(["2025-A"]) {
                return (
                    200,
                    json!({"columns": [{"name": "effectif_rg"}], "data": [{"effectif_rg": 0}],
                           "rows": 1, "truncated": false,
                           "warnings": [{"dimension": "semestre", "value": "2025-A",
                                         "message": "value not in the cube: no row has semestre = 2025-A",
                                         "suggestions": ["2025A", "2025P"]}]})
                    .to_string(),
                );
            }
            // Members must carry the cube prefix; columns come back prefixed.
            let all_prefixed = body["measures"]
                .as_array()
                .unwrap()
                .iter()
                .chain(body["dimensions"].as_array().into_iter().flatten())
                .all(|m| m.as_str().unwrap().starts_with("etudiants."));
            if !all_prefixed {
                return (400, json!({"error": "missing cube"}).to_string());
            }
            (
                200,
                json!({
                    "columns": [{"name": "etudiants.faculte"}, {"name": "etudiants.effectif_rg"}],
                    "data": [{"etudiants.faculte": "SSP", "etudiants.effectif_rg": 120}],
                    "rows": 1, "truncated": false
                })
                .to_string(),
            )
        }
        _ => (500, json!({"error": "unexpected"}).to_string()),
    })
}
