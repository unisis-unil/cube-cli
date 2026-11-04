//! Parsing of the repeatable options of `cube query` (`--filter`, `--group-by`, `--arrange`…).

use anyhow::Result;
use std::collections::HashMap;

use crate::error::CubeError;

#[derive(Debug)]
pub(crate) struct Filter {
    pub column: String,
    pub values: Vec<String>,
}

/// `col=val` filters grouped by column, in order of first appearance.
pub(crate) fn parse_filters(raw: &[String]) -> Result<Vec<Filter>> {
    let mut order: Vec<String> = Vec::new();
    let mut map: HashMap<String, Vec<String>> = HashMap::new();

    for f in raw {
        let Some((column, value)) = f.split_once('=') else {
            return Err(CubeError::user(format!(
                "Invalid filter: '{f}'. Expected form: dimension=value, for example --filter semestre=2025A"
            )));
        };
        if !map.contains_key(column) {
            order.push(column.to_string());
        }
        map.entry(column.to_string())
            .or_default()
            .push(value.to_string());
    }

    Ok(order
        .into_iter()
        .map(|column| {
            let values = map.remove(&column).unwrap_or_default();
            Filter { column, values }
        })
        .collect())
}

/// Repeated or comma-separated arguments, flattened in order.
/// E.g. ["faculte,sexe", "type"] → ["faculte", "sexe", "type"]
pub(crate) fn flatten_args(args: &[String]) -> Vec<String> {
    args.iter()
        .flat_map(|s| s.split(','))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn test_parse_filters_single_value() {
        let filters = parse_filters(&s(&["Faculté=FBM"])).unwrap();
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].column, "Faculté");
        assert_eq!(filters[0].values, vec!["FBM"]);
    }

    #[test]
    fn test_parse_filters_repeated_column_merges() {
        let filters = parse_filters(&s(&["Faculté=SSP", "Faculté=HEC", "Faculté=FBM"])).unwrap();
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].values, vec!["SSP", "HEC", "FBM"]);
    }

    #[test]
    fn test_parse_filters_preserves_order() {
        let filters = parse_filters(&s(&["Type=Bureau", "Faculté=FBM", "Type=Labo"])).unwrap();
        assert_eq!(filters.len(), 2);
        assert_eq!(filters[0].column, "Type");
        assert_eq!(filters[0].values, vec!["Bureau", "Labo"]);
        assert_eq!(filters[1].column, "Faculté");
    }

    #[test]
    fn test_parse_filters_value_with_comma_or_equals() {
        let filters = parse_filters(&s(&["col=hello, world", "autre=a=b"])).unwrap();
        assert_eq!(filters[0].values, vec!["hello, world"]);
        assert_eq!(filters[1].column, "autre");
        assert_eq!(filters[1].values, vec!["a=b"]);
    }

    #[test]
    fn test_parse_filters_invalid() {
        let err = parse_filters(&s(&["invalid-filter"])).unwrap_err();
        assert!(err.to_string().contains("Invalid filter"));
    }

    #[test]
    fn test_parse_filters_empty() {
        assert!(parse_filters(&[]).unwrap().is_empty());
    }

    #[test]
    fn test_flatten_args() {
        assert_eq!(flatten_args(&s(&["Faculté"])), vec!["Faculté"]);
        assert_eq!(flatten_args(&s(&["Faculté,Sexe"])), vec!["Faculté", "Sexe"]);
        assert_eq!(
            flatten_args(&s(&["Faculté, Sexe", "Type", ""])),
            vec!["Faculté", "Sexe", "Type"]
        );
    }
}
