//! Readers of the `semantic` service contract (ducklake 6c241cd3) that older services
//! lack: the per-dimension extract of values (GET /cubes/{cube}), the `warnings` of a
//! query (POST /query) and the `suggestions` of a 400 error. Each reader returns
//! nothing when the field is absent, so the CLI falls back on its own logic.

use serde_json::{json, Map, Value};

use crate::error::CubeError;

/// Names of the service's fields that are not English yet, in one place: cube reads
/// them (and publishes the level-1 filter lists) only through these constants.
pub mod field {
    /// Catalogue: domain of a cube, group of the token's owner.
    pub const DOMAIN: &str = "domaine";
    pub const GROUP: &str = "groupe";
    /// Level 1: pitfalls of a cube, sample questions.
    pub const PITFALLS: &str = "pieges";
    pub const SAMPLE_QUESTIONS: &str = "questions_types";
    /// Level 1: filter role of a dimension (mandatory or recommended).
    pub const FILTER: &str = "filtre";
    pub const MANDATORY: &str = "obligatoire";
    pub const RECOMMENDED: &str = "conseille";
    /// Level 1 as cube publishes it: mandatory and recommended filters, with their values.
    pub const MANDATORY_FILTERS: &str = "filtres_obligatoires";
    pub const RECOMMENDED_FILTERS: &str = "filtres_conseilles";
    /// Level 2: columns of a dimension's values (value, number of rows).
    pub const VALUE: &str = "valeur";
    pub const ROWS: &str = "lignes";
}

/// Filter role of a dimension (`field::MANDATORY`, `field::RECOMMENDED`), if any.
pub fn filter_role(dim: &Value) -> Option<&str> {
    dim.get(field::FILTER).and_then(Value::as_str)
}

/// Whether a dimension is a mandatory filter.
pub fn is_mandatory(dim: &Value) -> bool {
    filter_role(dim) == Some(field::MANDATORY)
}

/// Extract fields of a dimension, in output order. Number and time dimensions carry
/// `min`, `max`, `distinct_count`; the others `distinct_count`, then `values` (up to 20)
/// or `first_values` and `last_values` (10 each).
pub const EXTRACT_FIELDS: [&str; 6] = [
    "distinct_count",
    "min",
    "max",
    "values",
    "first_values",
    "last_values",
];
/// Size of the extract lists, for the CLI fallback built from level 2.
pub const EXTRACT_ALL_MAX: usize = 20;
pub const EXTRACT_EDGE: usize = 10;

/// Extract of a level-1 dimension, fields taken as is; `None` when the service gives
/// none (a count alone is not an extract).
pub fn extract_of(dim: &Value) -> Option<Map<String, Value>> {
    let o = dim.as_object()?;
    let out: Map<String, Value> = EXTRACT_FIELDS
        .iter()
        .filter_map(|k| {
            o.get(*k)
                .filter(|v| !v.is_null())
                .map(|v| (k.to_string(), v.clone()))
        })
        .collect();
    out.keys().any(|k| k != "distinct_count").then_some(out)
}

/// Extract built by the CLI from all the values of a dimension (level 2), in the
/// service's shape.
pub fn extract_from_values(dim_type: Option<&str>, all: &[Value]) -> Map<String, Value> {
    let all: Vec<&Value> = all.iter().filter(|v| !v.is_null()).collect();
    let mut out = Map::new();
    out.insert("distinct_count".into(), json!(all.len()));
    if matches!(dim_type, Some("number" | "time")) {
        if let (Some(first), Some(last)) = (all.first(), all.last()) {
            out.insert("min".into(), (*first).clone());
            out.insert("max".into(), (*last).clone());
        }
    } else if all.len() <= EXTRACT_ALL_MAX {
        out.insert("values".into(), json!(all));
    } else {
        out.insert("first_values".into(), json!(all[..EXTRACT_EDGE]));
        out.insert("last_values".into(), json!(all[all.len() - EXTRACT_EDGE..]));
    }
    out
}

/// Most recent value of an extract: last of `last_values` or `values`, else `max`.
pub fn last_value(extract: &Map<String, Value>) -> Option<Value> {
    ["last_values", "values"]
        .iter()
        .find_map(|k| {
            extract
                .get(*k)?
                .as_array()?
                .iter()
                .rev()
                .find(|v| !v.is_null())
                .cloned()
        })
        .or_else(|| extract.get("max").cloned())
}

/// `warnings` of a query response: `[{dimension, value, message, suggestions}]`.
pub fn service_warnings(resp: &Value) -> Vec<Value> {
    resp.get("warnings")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .map(|w| match w {
                    Value::String(s) => json!({ "message": s }),
                    other => other.clone(),
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Message of a warning, for stderr.
pub fn warning_message(w: &Value) -> String {
    match w.get("message").and_then(Value::as_str) {
        Some(m) => m.to_string(),
        None => w.to_string(),
    }
}

/// `(name, title)` pairs of a body's `suggestions`.
pub fn suggestions_of(body: &Value) -> Vec<(String, Option<String>)> {
    body.get("suggestions")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|s| match s {
                    Value::String(n) => Some((n.clone(), None)),
                    Value::Object(m) => Some((
                        m.get("name")?.as_str()?.to_string(),
                        m.get("title").and_then(Value::as_str).map(str::to_string),
                    )),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default()
}

/// `name (title)` labels of suggestions.
pub fn suggestion_labels(s: &[(String, Option<String>)]) -> Vec<String> {
    s.iter()
        .map(|(n, t)| match t {
            Some(t) if !t.is_empty() && t != n => format!("{n} ({t})"),
            _ => n.clone(),
        })
        .collect()
}

/// Suggestions carried by a service error (400 on an unknown name).
pub fn error_suggestions(err: &anyhow::Error) -> Vec<(String, Option<String>)> {
    err.downcast_ref::<CubeError>()
        .and_then(|ce| ce.detail.as_ref())
        .map(suggestions_of)
        .unwrap_or_default()
}

/// Raw message of a service error (the body's `error`), when there is one.
pub fn error_text(err: &anyhow::Error) -> Option<String> {
    err.downcast_ref::<CubeError>()?
        .detail
        .as_ref()?
        .get("error")?
        .as_str()
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Kind;

    #[test]
    fn test_extract_text_and_number() {
        let d = json!({"name": "semestre", "distinct_count": 34,
                       "first_values": ["2010A"], "last_values": ["2025P", "2026A"]});
        let e = extract_of(&d).unwrap();
        assert_eq!(e["distinct_count"], 34);
        assert_eq!(last_value(&e), Some(json!("2026A")));

        let d = json!({"name": "annee", "type": "number", "min": 2003, "max": 2025, "distinct_count": 23});
        assert_eq!(last_value(&extract_of(&d).unwrap()), Some(json!(2025)));

        assert!(extract_of(&json!({"name": "x", "distinct_count": 3})).is_none());
        assert!(extract_of(&json!({"name": "x", "title": "X"})).is_none());
    }

    #[test]
    fn test_extract_from_values_matches_service_shape() {
        let few: Vec<Value> = vec![json!("A"), json!("B"), Value::Null];
        let e = extract_from_values(Some("string"), &few);
        assert_eq!(
            Value::Object(e),
            json!({"distinct_count": 2, "values": ["A", "B"]})
        );

        let many: Vec<Value> = (0..25).map(|i| json!(format!("v{i:02}"))).collect();
        let e = extract_from_values(None, &many);
        assert_eq!(e["first_values"].as_array().unwrap().len(), 10);
        assert_eq!(e["last_values"][9], "v24");
        assert!(e.get("values").is_none());

        let years: Vec<Value> = (2003..2026).map(|y| json!(y)).collect();
        let e = extract_from_values(Some("number"), &years);
        assert_eq!(
            Value::Object(e),
            json!({"distinct_count": 23, "min": 2003, "max": 2025})
        );
    }

    #[test]
    fn test_service_warnings() {
        let w = json!({"dimension": "semestre", "value": "2025-A", "message": "m",
                       "suggestions": ["2025A"]});
        assert_eq!(
            service_warnings(&json!({"data": [], "warnings": [w.clone()]})),
            [w]
        );
        assert!(service_warnings(&json!({"data": []})).is_empty());
        assert_eq!(warning_message(&json!({"message": "m"})), "m");
    }

    #[test]
    fn test_error_suggestions() {
        let mut e = CubeError::coded(400, Kind::UserError, "x");
        e.downcast_mut::<CubeError>().unwrap().detail = Some(json!({
            "error": "dimension inconnue : niveau",
            "suggestions": [{"name": "niveau_rg", "title": "Niveau d'étude"}, {"name": "niveau_rg_fin"}]
        }));
        let s = error_suggestions(&e);
        assert_eq!(
            suggestion_labels(&s),
            ["niveau_rg (Niveau d'étude)", "niveau_rg_fin"]
        );
        assert_eq!(
            error_text(&e).as_deref(),
            Some("dimension inconnue : niveau")
        );
        assert!(error_suggestions(&CubeError::user("y")).is_empty());
    }
}
