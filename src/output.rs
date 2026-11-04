//! Action output: JSON envelope `{"ok": true, "result": …}` by default, or
//! `table`, `csv`, `text` on request.

use anyhow::Result;
use serde_json::{json, Map, Value};

use crate::error::CubeError;
use crate::formatter;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Json,
    Text,
    Table,
    Csv,
}

impl Format {
    /// Requested format, or the first format the action accepts.
    pub fn resolve(raw: Option<&str>, allowed: &[&str]) -> Result<Format> {
        let name = raw.unwrap_or(allowed[0]).trim().to_lowercase();
        if !allowed.contains(&name.as_str()) {
            return Err(CubeError::user(format!(
                "Unknown format: '{name}'. Accepted formats: {}. Example: --format {}",
                allowed.join(", "),
                allowed[0]
            )));
        }
        Ok(match name.as_str() {
            "text" => Format::Text,
            "table" => Format::Table,
            "csv" => Format::Csv,
            _ => Format::Json,
        })
    }
}

/// Tabular result of an action (columns in the service's order).
pub struct Table {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

impl Table {
    /// Rows as JSON objects, keys in column order.
    pub fn json_rows(&self) -> Vec<Value> {
        self.rows
            .iter()
            .map(|row| {
                let mut m = Map::new();
                for (i, c) in self.columns.iter().enumerate() {
                    m.insert(c.clone(), row.get(i).cloned().unwrap_or(Value::Null));
                }
                Value::Object(m)
            })
            .collect()
    }
}

/// What an action returns: the envelope's `result`, and its other renderings.
pub struct Outcome {
    pub result: Value,
    /// `table` / `csv` rendering (queries).
    pub table: Option<Table>,
    /// `text` rendering, when it differs from indented JSON.
    pub text: Option<String>,
    /// Notes, already in `result`; written to stderr outside JSON.
    pub notes: Vec<String>,
}

impl Outcome {
    pub fn json(result: Value) -> Self {
        Outcome {
            result,
            table: None,
            text: None,
            notes: Vec::new(),
        }
    }
}

/// Success envelope, on one line.
pub fn envelope(result: &Value) -> String {
    json!({"ok": true, "result": result}).to_string()
}

pub fn print(outcome: &Outcome, format: Format) -> Result<()> {
    if format == Format::Json {
        println!("{}", envelope(&outcome.result));
        return Ok(());
    }
    for n in &outcome.notes {
        eprintln!("cube: {n}");
    }
    match (format, &outcome.table, &outcome.text) {
        (Format::Table, Some(t), _) | (Format::Text, Some(t), None) => {
            formatter::output(&t.columns, &t.rows, "table")
        }
        (Format::Csv, Some(t), _) => formatter::output(&t.columns, &t.rows, "csv"),
        (_, _, Some(text)) => {
            println!("{}", text.trim_end());
            Ok(())
        }
        _ => {
            println!("{}", serde_json::to_string_pretty(&outcome.result)?);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_default_and_allowed() {
        assert_eq!(
            Format::resolve(None, &["json", "text"]).unwrap(),
            Format::Json
        );
        assert_eq!(
            Format::resolve(Some("CSV"), &["json", "table", "csv"]).unwrap(),
            Format::Csv
        );
        let e = Format::resolve(Some("xml"), &["json", "text"]).unwrap_err();
        assert!(e.to_string().contains("Accepted formats: json, text"));
    }

    #[test]
    fn test_envelope_is_one_line() {
        let s = envelope(&json!({"a": [1, 2]}));
        assert_eq!(s, r#"{"ok":true,"result":{"a":[1,2]}}"#);
    }

    #[test]
    fn test_json_rows_keep_column_order() {
        let t = Table {
            columns: vec!["z".into(), "a".into()],
            rows: vec![vec![json!(1), json!(2)]],
        };
        let rows = t.json_rows();
        let keys: Vec<&String> = rows[0].as_object().unwrap().keys().collect();
        assert_eq!(keys, ["z", "a"]);
    }
}
