//! `cube schema`: catalogue (level 0), description of a cube (level 1), values of a
//! dimension (level 2).

use anyhow::Result;
use serde_json::{json, Map, Value};

use super::compat::{self, field};
use super::names::{self, key, Member, Resolution};
use super::Service;
use crate::error::{CubeError, Kind};
use crate::output::Outcome;

/// Maximum number of values returned at level 2.
const VALUES_LIMIT: usize = 10_000;
/// Maximum number of examples at level 1.
const MAX_EXAMPLES: usize = 3;
/// Segment of the base filter, which the service applies to every query: the examples
/// leave it out.
pub const BASE_SEGMENT: &str = "detail";
/// Level-1 instruction when the cube has mandatory filters.
pub const ASK_MANDATORY: &str =
    "If the question does not give the value of a mandatory filter, ask the user for this value.";

/// Key order of level 1; the service's other keys follow.
const LEVEL1_ORDER: [&str; 17] = [
    "name",
    "title",
    "description",
    field::DOMAIN,
    "table",
    "grain",
    "base_filter",
    field::PITFALLS,
    field::MANDATORY_FILTERS,
    field::RECOMMENDED_FILTERS,
    "instructions",
    "examples",
    field::SAMPLE_QUESTIONS,
    "measures",
    "segments",
    "dimensions",
    "hierarchies",
];

/// Lowercase without accents, for a search that ignores both.
pub(crate) fn normalize_for_search(s: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    s.nfd()
        .filter(|c| !unicode_normalization::char::is_combining_mark(*c))
        .collect::<String>()
        .to_lowercase()
}

pub fn run(
    svc: &Service,
    cube: Option<&str>,
    dimension: Option<&str>,
    search: Option<&str>,
) -> Result<Outcome> {
    let result = match (cube, dimension) {
        (None, _) => {
            let catalog = svc.get(&["catalog"], &[])?;
            note_snapshot(svc, &catalog);
            Value::Array(filter_catalog(catalog_entries(&catalog), search)?)
        }
        (Some(c), None) => {
            let (name, model) = get_cube(svc, c, |n| format!("{} schema {n}", svc.prefix()))?;
            let values = filter_values(svc, &name, &model);
            cube_schema(&model, &values, svc.prefix())
        }
        (Some(c), Some(d)) => level2(svc, c, d)?,
    };
    Ok(Outcome::json(result))
}

fn note_snapshot(svc: &Service, catalog: &Value) {
    let snapshot = catalog
        .get("snapshot")
        .and_then(Value::as_str)
        .unwrap_or("?");
    let group = catalog
        .get(field::GROUP)
        .and_then(Value::as_str)
        .unwrap_or("?");
    eprintln!("cube: {}, snapshot {snapshot}, group {group}", svc.label());
}

/// Raw level 1 of a cube. An unknown name is looked up in the catalogue: a name or a
/// title naming a single cube replaces it, otherwise the error quotes the nearest
/// cubes and the corrected command (`fix` builds it from a cube name).
pub(crate) fn get_cube(
    svc: &Service,
    name: &str,
    fix: impl Fn(&str) -> String,
) -> Result<(String, Value)> {
    let err = match svc.get(&["cubes", name], &[]) {
        Ok(v) => return Ok((name.to_string(), v)),
        Err(e) => e,
    };
    if !is_status(&err, 404) {
        return Err(err);
    }
    let suggested = compat::error_suggestions(&err);
    if let Some((best, _)) = suggested.first() {
        return Err(CubeError::coded(
            404,
            Kind::NotFound,
            format!(
                "Unknown cube '{name}'. Nearest cubes: {}. Corrected command: {}",
                compat::suggestion_labels(&suggested).join(", "),
                fix(best)
            ),
        ));
    }
    let Ok(catalog) = svc.get(&["catalog"], &[]) else {
        return Err(err);
    };
    let members = names::members(&catalog, "cubes");
    match names::resolve(&members, name) {
        Resolution::Found(other) if other != name => {
            let v = svc.get(&["cubes", &other], &[])?;
            Ok((other, v))
        }
        _ => {
            let near = names::nearest(&members, name, 3);
            let mut msg = format!("Unknown cube '{name}'.");
            if let Some(best) = near.first() {
                msg.push_str(&format!(
                    " Nearest cubes: {}. Corrected command: {}",
                    labels(&near),
                    fix(best.name)
                ));
            }
            Err(CubeError::coded(404, Kind::NotFound, msg))
        }
    }
}

pub(crate) fn is_status(err: &anyhow::Error, code: u16) -> bool {
    err.downcast_ref::<CubeError>()
        .is_some_and(|e| e.code == code)
}

pub(crate) fn labels(members: &[&Member]) -> String {
    members
        .iter()
        .map(|m| m.label())
        .collect::<Vec<_>>()
        .join(", ")
}

/// All values of a dimension (raw level 2).
pub(crate) fn fetch_values(svc: &Service, cube: &str, dim: &str) -> Result<Value> {
    svc.get(
        &["cubes", cube, "dimensions", dim],
        &[("limit", VALUES_LIMIT.to_string())],
    )
}

/// Values of a level-2 response, in the service's (ascending) order.
pub(crate) fn values_of(resp: &Value) -> Vec<Value> {
    resp.get("data")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .map(|r| r.get(field::VALUE).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .unwrap_or_default()
}

/// Values of the `filtres_obligatoires` and `filtres_conseilles` dimensions. A dimension
/// whose read fails is left without values. Fallback, only for dimensions whose
/// level 1 gives no extract of values.
fn filter_values(svc: &Service, cube: &str, model: &Value) -> Map<String, Value> {
    let mut out = Map::new();
    for d in model
        .get("dimensions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let role = compat::filter_role(d);
        if !(role == Some(field::MANDATORY) || role == Some(field::RECOMMENDED)) {
            continue;
        }
        let Some(name) = d.get("name").and_then(Value::as_str) else {
            continue;
        };
        if compat::extract_of(d).is_some() {
            continue;
        }
        if let Ok(resp) = fetch_values(svc, cube, name) {
            out.insert(name.to_string(), Value::Array(values_of(&resp)));
        }
    }
    out
}

/// Level 2, accepting a cube or dimension given by its title, with
/// nearest names when the dimension is unknown.
fn level2(svc: &Service, cube: &str, dim: &str) -> Result<Value> {
    let err = match fetch_values(svc, cube, dim) {
        Ok(resp) => return Ok(dimension_values(dim, &resp)),
        Err(e) => e,
    };
    if !(is_status(&err, 400) || is_status(&err, 404)) {
        return Err(err);
    }
    let suggested = compat::error_suggestions(&err);
    let (cube_name, model) = get_cube(svc, cube, |n| format!("{} schema {n} {dim}", svc.prefix()))?;
    let members = names::members(&model, "dimensions");
    match names::resolve(&members, dim) {
        Resolution::Found(d) if d != dim || cube_name != cube => {
            let resp = fetch_values(svc, &cube_name, &d)?;
            Ok(dimension_values(&d, &resp))
        }
        Resolution::Found(_) => Err(err),
        Resolution::Ambiguous(found) => Err(CubeError::user(format!(
            "Several dimensions of cube {cube_name} have the title '{dim}': {}. \
             Corrected command: {} schema {cube_name} {}",
            found.join(", "),
            svc.prefix(),
            found[0]
        ))),
        Resolution::Unknown => {
            // The service's suggestions come first; the CLI's own otherwise.
            let (near, best) = match suggested.first() {
                Some((best, _)) => (compat::suggestion_labels(&suggested), Some(best.clone())),
                None => {
                    let near = names::nearest(&members, dim, 3);
                    let best = near.first().map(|m| m.name.to_string());
                    (near.iter().map(|m| m.label()).collect(), best)
                }
            };
            let mut msg = format!("Unknown dimension '{dim}' in cube {cube_name}.");
            if let Some(best) = best {
                msg.push_str(&format!(
                    " Nearest names: {}. Corrected command: {} schema {cube_name} {best}",
                    near.join(", "),
                    svc.prefix(),
                ));
            }
            Err(CubeError::user(msg))
        }
    }
}

/// Recursively removes `null` and empty strings, lists and objects.
pub(crate) fn prune(v: Value) -> Option<Value> {
    match v {
        Value::Null => None,
        Value::String(s) if s.trim().is_empty() => None,
        Value::Array(a) => {
            let a: Vec<Value> = a.into_iter().filter_map(prune).collect();
            (!a.is_empty()).then_some(Value::Array(a))
        }
        Value::Object(o) => {
            let o: Map<String, Value> = o
                .into_iter()
                .filter_map(|(k, v)| prune(v).map(|v| (k, v)))
                .collect();
            (!o.is_empty()).then_some(Value::Object(o))
        }
        other => Some(other),
    }
}

/// Level 0: one entry per cube (`name`, `title`, `description`, `domaine`, `grain`).
pub(crate) fn catalog_entries(catalog: &Value) -> Vec<Value> {
    catalog
        .get("cubes")
        .and_then(Value::as_array)
        .map(|cubes| {
            cubes
                .iter()
                .filter_map(|c| {
                    let mut e = Map::new();
                    for k in ["name", "title", "description", field::DOMAIN, "grain"] {
                        e.insert(k.into(), c.get(k).cloned().unwrap_or(Value::Null));
                    }
                    prune(Value::Object(e))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// `--search` filter: regex on name, title and description, ignoring case and accents.
pub(crate) fn filter_catalog(mut entries: Vec<Value>, search: Option<&str>) -> Result<Vec<Value>> {
    let Some(pat) = search else {
        return Ok(entries);
    };
    let re = regex::Regex::new(&normalize_for_search(pat)).map_err(|e| {
        CubeError::user(format!(
            "Invalid regular expression '{pat}': {e}. Example: --search \"réussite|cohorte\""
        ))
    })?;
    entries.retain(|e| {
        let haystack = format!(
            "{} {} {}",
            e["name"].as_str().unwrap_or(""),
            e["title"].as_str().unwrap_or(""),
            e["description"].as_str().unwrap_or(""),
        );
        re.is_match(&normalize_for_search(&haystack))
    });
    Ok(entries)
}

/// Text of a value, for a command or a comparison.
pub(crate) fn value_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Entry of `filtres_obligatoires` / `filtres_conseilles`: name, title and the service's
/// extract of values; otherwise the same extract built from the values read at level 2.
fn filter_entry(dim: &Value, values: Option<&Value>) -> Value {
    let mut e = Map::new();
    e.insert(
        "name".into(),
        dim.get("name").cloned().unwrap_or(Value::Null),
    );
    e.insert(
        "title".into(),
        dim.get("title").cloned().unwrap_or(Value::Null),
    );
    if let Some(extract) = compat::extract_of(dim) {
        e.extend(extract);
    } else if let Some(all) = values.and_then(Value::as_array) {
        let dim_type = dim.get("type").and_then(Value::as_str);
        e.extend(compat::extract_from_values(dim_type, all));
    }
    Value::Object(e)
}

/// Segment quoted in the cube's `pieges` (first found), except the base-filter segment.
fn segment_in_pieges(model: &Value) -> Option<String> {
    let pieges: Vec<String> = model
        .get(field::PITFALLS)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|p| format!("_{}_", key(p)))
        .collect();
    names::members(model, "segments")
        .into_iter()
        .filter(|s| s.name != BASE_SEGMENT)
        .find(|s| {
            let k = format!("_{}_", key(s.name));
            pieges.iter().any(|p| p.contains(&k))
        })
        .map(|s| s.name.to_string())
}

/// Hierarchy roots: the faculty structure first, then the deepest.
fn hierarchy_roots(model: &Value, skip: &[String]) -> Vec<String> {
    let dims = names::members(model, "dimensions");
    let title_of = |n: &str| {
        dims.iter()
            .find(|d| d.name == n)
            .and_then(|d| d.title)
            .unwrap_or("")
            .to_string()
    };
    let mut hs: Vec<(bool, usize, usize, String)> = model
        .get("hierarchies")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(i, h)| {
            let levels = h.get("levels")?.as_array()?;
            let root = levels.first()?.as_str()?.to_string();
            let faculty = key(&title_of(&root)).split('_').any(|w| w == "faculte");
            Some((faculty, levels.len(), i, root))
        })
        .collect();
    hs.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)).then(a.2.cmp(&b.2)));
    let mut roots: Vec<String> = Vec::new();
    for (_, _, _, r) in hs {
        if !roots.contains(&r) && !skip.contains(&r) {
            roots.push(r);
        }
    }
    roots
}

/// `cube query` commands to copy: first measure, segment quoted in `pieges` (except the
/// base filter), each mandatory
/// filter with its most recent value, then a breakdown by hierarchy
/// root.
pub(crate) fn examples(model: &Value, values: &Map<String, Value>, prefix: &str) -> Vec<String> {
    let Some(cube) = model.get("name").and_then(Value::as_str) else {
        return Vec::new();
    };
    let mut base = format!("{prefix} query {cube}");
    if let Some(m) = names::members(model, "measures").first() {
        base.push_str(&format!(" --measure {}", m.name));
    }
    if let Some(s) = segment_in_pieges(model) {
        base.push_str(&format!(" --segment {s}"));
    }
    let mandatory: Vec<&Value> = model
        .get("dimensions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|d| compat::is_mandatory(d))
        .collect();
    let mandatory_names: Vec<String> = mandatory
        .iter()
        .filter_map(|d| d.get("name").and_then(Value::as_str).map(str::to_string))
        .collect();
    for (dim, d) in mandatory.iter().zip(&mandatory_names) {
        let value = compat::extract_of(dim)
            .and_then(|e| compat::last_value(&e))
            .or_else(|| {
                values
                    .get(d)
                    .and_then(Value::as_array)
                    .and_then(|a| a.iter().rev().find(|v| !v.is_null()))
                    .cloned()
            })
            .map(|v| value_text(&v))
            .unwrap_or_else(|| "<value>".to_string());
        base.push_str(&format!(
            " --filter {}",
            names::shell_word(&format!("{d}={value}"))
        ));
    }
    let mut out = vec![base.clone()];
    for root in hierarchy_roots(model, &mandatory_names) {
        if out.len() >= MAX_EXAMPLES {
            break;
        }
        out.push(format!("{base} --group-by {root}"));
    }
    out
}

/// Level 1: the service's model, ordered and without empty fields, with the `parent` of
/// each dimension, `filtres_obligatoires` and `filtres_conseilles` (with their values),
/// `instructions` and `examples`.
pub(crate) fn cube_schema(model: &Value, values: &Map<String, Value>, prefix: &str) -> Value {
    let raw: Map<String, Value> = model.as_object().cloned().unwrap_or_default();

    // Parent of a dimension: the previous level in a hierarchy.
    let mut parents: Map<String, Value> = Map::new();
    for h in raw
        .get("hierarchies")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(levels) = h.get("levels").and_then(Value::as_array) {
            for pair in levels.windows(2) {
                if let (Some(parent), Some(child)) = (pair[0].as_str(), pair[1].as_str()) {
                    parents
                        .entry(child.to_string())
                        .or_insert_with(|| json!(parent));
                }
            }
        }
    }
    let mut dims: Vec<Value> = raw
        .get("dimensions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for d in dims.iter_mut() {
        let name = d.get("name").and_then(Value::as_str).unwrap_or("");
        if let (Some(p), Some(obj)) = (parents.get(name).cloned(), d.as_object_mut()) {
            obj.entry("parent").or_insert(p);
        }
    }
    let filters = |kind: &str| -> Value {
        Value::Array(
            dims.iter()
                .filter(|d| compat::filter_role(d) == Some(kind))
                .map(|d| {
                    let name = d.get("name").and_then(Value::as_str).unwrap_or("");
                    filter_entry(d, values.get(name))
                })
                .collect(),
        )
    };
    let obligatoires = filters(field::MANDATORY);
    let conseilles = filters(field::RECOMMENDED);

    let mut computed = Map::new();
    let has_mandatory = obligatoires.as_array().is_some_and(|a| !a.is_empty());
    computed.insert(field::MANDATORY_FILTERS.into(), obligatoires);
    computed.insert(field::RECOMMENDED_FILTERS.into(), conseilles);
    if has_mandatory {
        computed.insert("instructions".into(), json!([ASK_MANDATORY]));
    }
    computed.insert("examples".into(), json!(examples(model, values, prefix)));
    computed.insert("dimensions".into(), Value::Array(dims));

    let mut out = Map::new();
    for k in LEVEL1_ORDER {
        if let Some(v) = computed.get(k).or_else(|| raw.get(k)) {
            out.insert(k.to_string(), v.clone());
        }
    }
    for (k, v) in &raw {
        if !out.contains_key(k) {
            out.insert(k.clone(), v.clone());
        }
    }
    prune(Value::Object(out)).unwrap_or_else(|| json!({}))
}

/// Level 2: `{dimension, distinct_count, values, counts}`, plus `truncated` when the
/// service cut the list.
pub(crate) fn dimension_values(dimension: &str, resp: &Value) -> Value {
    let data: Vec<Value> = resp
        .get("data")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let values = values_of(resp);
    let counts: Vec<Value> = data
        .iter()
        .map(|r| {
            let mut c = Map::new();
            c.insert(
                "value".into(),
                r.get(field::VALUE).cloned().unwrap_or(Value::Null),
            );
            c.insert(
                field::ROWS.into(),
                r.get(field::ROWS).cloned().unwrap_or(Value::Null),
            );
            Value::Object(c)
        })
        .collect();
    let mut out = json!({
        "dimension": dimension,
        "distinct_count": values.len(),
        "values": values,
        "counts": counts,
    });
    if resp.get("truncated").and_then(Value::as_bool) == Some(true) {
        out["truncated"] = json!(true);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cube_fixture() -> Value {
        json!({
            "name": "etudiants", "title": "Étudiants",
            "description": "Inscriptions des étudiants, par semestre.",
            "domaine": "etu", "table": "etu.inscriptions", "grain": "une inscription par semestre",
            "derive_de": "",
            "pieges": [
                "Toujours appliquer le segment detail, qui reprend le filtre de base du cube.",
                "Pour les seuls étudiants réguliers, appliquer le segment reguliers."
            ],
            "questions_types": [],
            "measures": [
                {"name": "effectif_rg", "title": "Étudiants (règle RG)", "type": "count_distinct",
                 "unite": "personnes", "additivite": "non_additive", "description": ""},
                {"name": "inscriptions", "type": "count"}
            ],
            "dimensions": [
                {"name": "semestre", "title": "Semestre", "type": "string", "filtre": "obligatoire"},
                {"name": "type_semestre", "type": "string", "filtre": "conseille"},
                {"name": "faculte", "title": "Faculté", "type": "string"},
                {"name": "division", "type": "string"},
                {"name": "niveau", "title": "Niveau", "type": "string"},
                {"name": "cursus", "type": "string"},
                {"name": "plan", "type": "string"}
            ],
            "segments": [{"name": "tout"}, {"name": "detail"}, {"name": "reguliers"}],
            "hierarchies": [
                {"name": "etudes", "levels": ["niveau", "cursus", "plan"]},
                {"name": "structure", "levels": ["faculte", "division"]}
            ]
        })
    }

    fn values() -> Map<String, Value> {
        let sem: Vec<Value> = (2000..2040).map(|y| json!(format!("{y}A"))).collect();
        let mut m = Map::new();
        m.insert("semestre".into(), Value::Array(sem));
        m.insert("type_semestre".into(), json!(["Automne", "Printemps"]));
        m
    }

    #[test]
    fn test_normalize_for_search() {
        assert_eq!(normalize_for_search("Réussite"), "reussite");
        assert_eq!(normalize_for_search("BACHELOR"), "bachelor");
    }

    #[test]
    fn test_catalog_entries_drop_empty_fields() {
        let cat = json!({"snapshot": "1", "cubes": [
            {"name": "etudiants", "title": "Étudiants", "description": "Inscriptions", "domaine": "etu", "grain": null},
            {"name": "grades", "title": ""}
        ]});
        let e = catalog_entries(&cat);
        assert_eq!(
            e[0],
            json!({"name": "etudiants", "title": "Étudiants", "description": "Inscriptions", "domaine": "etu"})
        );
        assert_eq!(e[1], json!({"name": "grades"}));
    }

    #[test]
    fn test_filter_catalog_accent_insensitive() {
        let cat = json!({"cubes": [
            {"name": "etudiants", "title": "Étudiants"},
            {"name": "personnel", "title": "Personnel"}
        ]});
        let e = filter_catalog(catalog_entries(&cat), Some("étud")).unwrap();
        assert_eq!(e.len(), 1);
        assert_eq!(e[0]["name"], "etudiants");
        assert!(filter_catalog(vec![], Some("(")).is_err());
    }

    #[test]
    fn test_cube_schema_order_and_no_duplicates() {
        let s = cube_schema(&cube_fixture(), &values(), "cube");
        let keys: Vec<&String> = s.as_object().unwrap().keys().collect();
        assert_eq!(
            keys,
            [
                "name",
                "title",
                "description",
                "domaine",
                "table",
                "grain",
                "pieges",
                "filtres_obligatoires",
                "filtres_conseilles",
                "instructions",
                "examples",
                "measures",
                "segments",
                "dimensions",
                "hierarchies"
            ]
        );
        for gone in [
            "cube",
            "cube_description",
            "measure",
            "measure_description",
            "aggregation",
            "derive_de",
            "questions_types",
        ] {
            assert!(s.get(gone).is_none(), "{gone}");
        }
        assert!(s["measures"][0].get("description").is_none());
        assert_eq!(s["instructions"], json!([ASK_MANDATORY]));
        let dims = s["dimensions"].as_array().unwrap();
        assert_eq!(dims[3]["parent"], "faculte");
    }

    #[test]
    fn test_cube_schema_filter_values() {
        let s = cube_schema(&cube_fixture(), &values(), "cube");
        let ob = &s["filtres_obligatoires"][0];
        assert_eq!(ob["name"], "semestre");
        assert_eq!(ob["title"], "Semestre");
        // Fallback extract, in the service's shape.
        assert_eq!(ob["distinct_count"], 40);
        assert_eq!(ob["first_values"][0], "2000A");
        assert_eq!(ob["last_values"][9], "2039A");
        assert!(ob.get("values").is_none());
        let co = &s["filtres_conseilles"][0];
        assert_eq!(co["values"], json!(["Automne", "Printemps"]));
        assert_eq!(co["distinct_count"], 2);
    }

    #[test]
    fn test_examples_from_model() {
        let e = examples(&cube_fixture(), &values(), "cube --dev");
        assert_eq!(
            e,
            [
                "cube --dev query etudiants --measure effectif_rg --segment reguliers --filter semestre=2039A",
                "cube --dev query etudiants --measure effectif_rg --segment reguliers --filter semestre=2039A --group-by faculte",
                "cube --dev query etudiants --measure effectif_rg --segment reguliers --filter semestre=2039A --group-by niveau",
            ]
        );
    }

    #[test]
    fn test_examples_quote_values_and_skip_absent_parts() {
        let model = json!({
            "name": "epreuves", "measures": [{"name": "moyenne"}],
            "dimensions": [{"name": "faculte", "filtre": "obligatoire"}]
        });
        let mut v = Map::new();
        v.insert(
            "faculte".into(),
            json!(["10 - FTSR", "Toutes les facultés", null]),
        );
        assert_eq!(
            examples(&model, &v, "cube"),
            ["cube query epreuves --measure moyenne --filter \"faculte=Toutes les facultés\""]
        );
        assert!(cube_schema(&model, &v, "cube")
            .get("instructions")
            .is_some());
        let no_values = examples(&model, &Map::new(), "cube");
        assert!(no_values[0].contains("\"faculte=<value>\""));
    }

    #[test]
    fn test_examples_never_carry_base_segment() {
        let model = json!({
            "name": "turnover", "measures": [{"name": "departs"}],
            "pieges": ["Toujours appliquer le segment detail."],
            "segments": [{"name": "detail"}]
        });
        assert_eq!(
            examples(&model, &Map::new(), "cube"),
            ["cube query turnover --measure departs"]
        );
    }

    #[test]
    fn test_cube_schema_takes_service_extract_without_level2() {
        let model = json!({
            "name": "personnel", "measures": [{"name": "ept"}],
            "dimensions": [{"name": "annee", "title": "Année civile", "type": "number",
                            "filtre": "obligatoire", "distinct_count": 23, "min": 2003, "max": 2025}]
        });
        let s = cube_schema(&model, &Map::new(), "cube");
        let ob = &s["filtres_obligatoires"][0];
        assert_eq!(ob["distinct_count"], 23);
        assert_eq!(
            (ob["min"].clone(), ob["max"].clone()),
            (json!(2003), json!(2025))
        );
        assert!(ob.get("first_values").is_none());
        assert_eq!(
            s["examples"][0],
            "cube query personnel --measure ept --filter annee=2025"
        );
    }

    #[test]
    fn test_cube_schema_without_mandatory_has_no_instructions() {
        let model =
            json!({"name": "x", "measures": [{"name": "n"}], "dimensions": [{"name": "a"}]});
        let s = cube_schema(&model, &Map::new(), "cube");
        assert!(s.get("instructions").is_none());
        assert!(s.get("filtres_obligatoires").is_none());
        assert_eq!(s["examples"], json!(["cube query x --measure n"]));
    }

    #[test]
    fn test_dimension_values_shape() {
        let resp = json!({
            "columns": [{"name": "valeur"}, {"name": "lignes"}],
            "data": [{"valeur": "2025A", "lignes": 10}, {"valeur": "2025P", "lignes": 7}],
            "rows": 2, "truncated": true
        });
        let v = dimension_values("semestre", &resp);
        assert_eq!(v["dimension"], "semestre");
        assert_eq!(v["distinct_count"], 2);
        assert_eq!(v["values"], json!(["2025A", "2025P"]));
        assert_eq!(v["counts"][1]["lignes"], 7);
        assert_eq!(v["truncated"], true);
    }
}
