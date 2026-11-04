//! `cube query`: names resolved on the cube's level 1, then the `POST /query` body.

use anyhow::Result;
use serde_json::{json, Map, Value};

use super::args::{flatten_args, parse_filters};
use super::compat;
use super::names::{self, Member, Resolution};
use super::schema::{self, value_text};
use super::Service;
use crate::error::CubeError;
use crate::output::Outcome;

/// Name of cube 1.x's indicator column, accepted in `--arrange` for the
/// first measure.
const LEGACY_INDICATOR: &str = "indicateur";
/// Values quoted in the "missing required filter" error.
const RECENT_VALUES: usize = 5;

/// Options of `cube query`.
pub struct QueryOptions<'a> {
    pub cube: &'a str,
    pub measures: &'a [String],
    pub group_by: &'a [String],
    pub filter: &'a [String],
    pub exclude: &'a [String],
    pub segments: &'a [String],
    pub arrange: &'a [String],
    pub limit: Option<usize>,
}

/// Query in the model's names; renders as a command to copy.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Canon {
    pub cube: String,
    pub measures: Vec<String>,
    pub segments: Vec<String>,
    pub filters: Vec<(String, Vec<String>)>,
    pub excludes: Vec<(String, Vec<String>)>,
    pub dimensions: Vec<String>,
    pub order: Vec<(String, &'static str)>,
    pub limit: Option<usize>,
}

impl Canon {
    /// The options as given, without name resolution.
    fn raw(cube: &str, opts: &QueryOptions) -> Canon {
        let pairs = |raw: &[String]| {
            parse_filters(raw)
                .map(|fs| fs.into_iter().map(|f| (f.column, f.values)).collect())
                .unwrap_or_default()
        };
        Canon {
            cube: cube.to_string(),
            measures: flatten_args(opts.measures),
            segments: flatten_args(opts.segments),
            filters: pairs(opts.filter),
            excludes: pairs(opts.exclude),
            dimensions: flatten_args(opts.group_by),
            order: flatten_args(opts.arrange)
                .iter()
                .map(|s| split_arrange(s))
                .collect(),
            limit: opts.limit,
        }
    }

    /// Every model name of the query.
    fn names(&self) -> Vec<String> {
        let mut n: Vec<String> = Vec::new();
        n.extend(self.measures.iter().cloned());
        n.extend(self.segments.iter().cloned());
        n.extend(self.dimensions.iter().cloned());
        n.extend(self.filters.iter().map(|(d, _)| d.clone()));
        n.extend(self.excludes.iter().map(|(d, _)| d.clone()));
        n.extend(self.order.iter().map(|(m, _)| m.clone()));
        n
    }

    pub fn command(&self, prefix: &str) -> String {
        let mut c = format!("{prefix} query {}", self.cube);
        if !self.measures.is_empty() {
            c.push_str(&format!(" --measure {}", self.measures.join(" ")));
        }
        if !self.segments.is_empty() {
            c.push_str(&format!(" --segment {}", self.segments.join(" ")));
        }
        for (flag, list) in [("--filter", &self.filters), ("--exclude", &self.excludes)] {
            for (dim, values) in list {
                for v in values {
                    c.push_str(&format!(
                        " {flag} {}",
                        names::shell_word(&format!("{dim}={v}"))
                    ));
                }
            }
        }
        if !self.dimensions.is_empty() {
            c.push_str(&format!(" --group-by {}", self.dimensions.join(" ")));
        }
        if !self.order.is_empty() {
            let specs: Vec<String> = self.order.iter().map(|(m, d)| format!("{m}:{d}")).collect();
            c.push_str(&format!(" --arrange {}", specs.join(" ")));
        }
        if let Some(l) = self.limit {
            c.push_str(&format!(" --limit {l}"));
        }
        c
    }
}

/// Query body, canonical query, notes, missing required filters, and names
/// unknown to level 1 (sent as is to the service, which decides).
pub(crate) struct Translated {
    pub body: Value,
    pub canon: Canon,
    pub notes: Vec<String>,
    pub missing: Vec<String>,
    problems: Vec<Problem>,
}

impl Translated {
    /// Error for unknown names, with nearest names and the corrected command.
    pub fn names_error(&self, prefix: &str) -> Option<anyhow::Error> {
        Self::build_names_error(&self.canon, &self.problems, prefix)
    }

    fn build_names_error(
        canon: &Canon,
        problems: &[Problem],
        prefix: &str,
    ) -> Option<anyhow::Error> {
        if problems.is_empty() {
            return None;
        }
        let mut fixed = canon.clone();
        for p in problems {
            p.apply(&mut fixed);
        }
        Some(names_error(&canon.cube, problems, &fixed.command(prefix)))
    }

    /// Error for a 400 of the service: built from its `suggestions` when it gives
    /// some, else from the CLI's own suggestions; `None` to relay the service error.
    pub fn service_names_error(&self, err: &anyhow::Error, prefix: &str) -> Option<anyhow::Error> {
        let suggested = compat::error_suggestions(err);
        let Some((best, _)) = suggested.first() else {
            return self.names_error(prefix);
        };
        // The rejected name, without the similar names the service appends.
        let text = compat::error_text(err).unwrap_or_default();
        let text = text.split("; similar names:").next().unwrap_or_default();
        let labels = compat::suggestion_labels(&suggested);
        let mut problems: Vec<Problem> = self.problems.iter().map(Problem::clone).collect();
        // The name the service rejects: a CLI problem it quotes, or any requested name
        // it quotes (the longest), or the first CLI problem.
        let quoted = |n: &str| !n.is_empty() && text.contains(n);
        let target = problems
            .iter()
            .position(|p| quoted(&p.input))
            .or_else(|| (!problems.is_empty()).then_some(0));
        match target {
            Some(i) => {
                problems[i].near = labels;
                problems[i].best = best.clone();
                problems[i].ambiguous = false;
            }
            None => {
                let input = self
                    .canon
                    .names()
                    .into_iter()
                    .filter(|n| quoted(n))
                    .max_by_key(|n| n.len())?;
                problems.push(Problem {
                    what: "name",
                    input,
                    best: best.clone(),
                    near: labels,
                    ambiguous: false,
                });
            }
        }
        Self::build_names_error(&self.canon, &problems, prefix)
    }
}

pub fn run(svc: &Service, opts: &QueryOptions) -> Result<Outcome> {
    let prefix = svc.prefix();
    let (cube, model) = schema::get_cube(svc, opts.cube, |c| Canon::raw(c, opts).command(prefix))?;
    let t = translate(&model, &cube, opts, prefix)?;
    if t.problems.is_empty() && !t.missing.is_empty() {
        return Err(missing_required_error(svc, &t));
    }
    let resp = match svc.post(&["query"], &t.body) {
        Ok(r) => strip_cube_prefix(r, &cube),
        Err(e) if schema::is_status(&e, 400) => {
            return Err(t.service_names_error(&e, prefix).unwrap_or(e))
        }
        Err(e) => return Err(e),
    };
    // The service's warnings first; the CLI's fallback only when it gives none.
    let mut warnings = compat::service_warnings(&resp);
    if warnings.is_empty() {
        warnings = empty_result_warnings(svc, &t.canon, &resp);
    }
    warnings.extend(t.notes.iter().map(|n| json!({ "message": n })));
    Ok(super::table_outcome(&resp, warnings))
}

/// Column names of a query response without the `<cube>.` prefix: the result shows
/// the model's names.
fn strip_cube_prefix(mut resp: Value, cube: &str) -> Value {
    let head = format!("{cube}.");
    let strip = |k: &str| k.strip_prefix(&head).unwrap_or(k).to_string();
    if let Some(cols) = resp.get_mut("columns").and_then(Value::as_array_mut) {
        for c in cols.iter_mut() {
            match c {
                Value::String(s) => *s = strip(s),
                Value::Object(o) => {
                    if let Some(Value::String(n)) = o.get_mut("name") {
                        *n = strip(n);
                    }
                }
                _ => {}
            }
        }
    }
    if let Some(rows) = resp.get_mut("data").and_then(Value::as_array_mut) {
        for r in rows.iter_mut() {
            if let Value::Object(o) = r {
                *o = std::mem::take(o)
                    .into_iter()
                    .map(|(k, v)| (strip(&k), v))
                    .collect();
            }
        }
    }
    resp
}

/// "Missing required filter" error: the instruction, recent values and the command
/// to complete.
fn missing_required_error(svc: &Service, t: &Translated) -> anyhow::Error {
    let c = &t.canon;
    let mut msg = format!(
        "Missing required filter on cube {}: {}. If the question does not give this value, \
         ask the user for it.",
        c.cube,
        t.missing.join(", ")
    );
    let mut fixed = c.clone();
    for d in &t.missing {
        if let Ok(resp) = schema::fetch_values(svc, &c.cube, d) {
            let all: Vec<String> = schema::values_of(&resp)
                .iter()
                .filter(|v| !v.is_null())
                .map(value_text)
                .collect();
            let recent = &all[all.len().saturating_sub(RECENT_VALUES)..];
            if !recent.is_empty() {
                msg.push_str(&format!(" Recent values of {d}: {}.", recent.join(", ")));
            }
        }
        fixed.filters.push((d.clone(), vec!["<value>".to_string()]));
    }
    msg.push_str(&format!(
        " Command to complete: {}",
        fixed.command(svc.prefix())
    ));
    CubeError::user(msg)
}

/// Fallback when the service attaches no warning: on an empty result (no row, or
/// every measure null or 0) with `--filter`, names each filter value missing from its
/// dimension and quotes the nearest values.
fn empty_result_warnings(svc: &Service, canon: &Canon, resp: &Value) -> Vec<Value> {
    if canon.filters.is_empty() {
        return Vec::new();
    }
    let data = resp.get("data").and_then(Value::as_array);
    let no_rows = data.is_none_or(|d| d.is_empty());
    let all_zero = data.is_some_and(|rows| {
        rows.iter().all(|r| {
            canon.measures.iter().all(|m| match r.get(m) {
                None | Some(Value::Null) => true,
                Some(v) => v.as_f64() == Some(0.0),
            })
        })
    });
    if !(no_rows || (all_zero && !canon.measures.is_empty())) {
        return Vec::new();
    }
    let mut out = Vec::new();
    for (dim, wanted) in &canon.filters {
        let Ok(r) = schema::fetch_values(svc, &canon.cube, dim) else {
            continue;
        };
        let known: Vec<String> = schema::values_of(&r)
            .iter()
            .filter(|v| !v.is_null())
            .map(value_text)
            .collect();
        out.extend(absent_value_warnings(
            &canon.cube,
            dim,
            wanted,
            &known,
            svc.prefix(),
        ));
    }
    if out.is_empty() && no_rows {
        out.push(json!({
            "message": "No rows: every --filter value exists, but their combination matches no rows."
        }));
    }
    out
}

pub(crate) fn absent_value_warnings(
    cube: &str,
    dim: &str,
    wanted: &[String],
    known: &[String],
    prefix: &str,
) -> Vec<Value> {
    wanted
        .iter()
        .filter(|v| !known.contains(v))
        .map(|v| {
            let near = names::nearest_values(known, v, 5);
            let message = format!(
                "Empty or zero result: value '{v}' of filter {dim} does not exist. Nearest values: \
                 {} (all: {prefix} schema {cube} {dim}).",
                near.join(", ")
            );
            json!({"dimension": dim, "value": v, "message": message, "suggestions": near})
        })
        .collect()
}

/// Filter value typed after the dimension: number for `number`, boolean for
/// `boolean`, text otherwise (or when the value does not parse in that type).
fn typed_value(dim_type: Option<&str>, raw: &str) -> Value {
    match dim_type {
        Some("number") => {
            if let Ok(i) = raw.trim().parse::<i64>() {
                return json!(i);
            }
            if let Some(n) = raw
                .trim()
                .parse::<f64>()
                .ok()
                .and_then(serde_json::Number::from_f64)
            {
                return Value::Number(n);
            }
            json!(raw)
        }
        Some("boolean") => match raw.trim().to_lowercase().as_str() {
            "true" => json!(true),
            "false" => json!(false),
            _ => json!(raw),
        },
        _ => json!(raw),
    }
}

/// Local name of a member: without the "<cube>." prefix the service also accepts.
fn local(cube_names: &[&str], member: &str) -> String {
    for c in cube_names {
        if let Some(rest) = member.strip_prefix(c).and_then(|r| r.strip_prefix('.')) {
            return rest.to_string();
        }
    }
    member.to_string()
}

/// Sort spec `member[:asc|desc]`; the suffix is kept only when it is asc or desc,
/// to keep a member name that contains ':'.
fn split_arrange(spec: &str) -> (String, &'static str) {
    let s = spec.trim();
    if let Some(pos) = s.rfind(':') {
        match s[pos + 1..].trim().to_lowercase().as_str() {
            "asc" => return (s[..pos].trim().to_string(), "asc"),
            "desc" => return (s[..pos].trim().to_string(), "desc"),
            _ => {}
        }
    }
    (s.to_string(), "asc")
}

/// Unknown or ambiguous name, and what replaces it in the corrected command.
#[derive(Clone)]
struct Problem {
    what: &'static str,
    input: String,
    best: String,
    near: Vec<String>,
    ambiguous: bool,
}

impl Problem {
    /// Replaces the faulty name with the nearest one in the query.
    fn apply(&self, c: &mut Canon) {
        let swap = |n: &mut String| {
            if *n == self.input {
                *n = self.best.clone();
            }
        };
        match self.what {
            "measure" => c.measures.iter_mut().for_each(swap),
            "segment" => c.segments.iter_mut().for_each(swap),
            "dimension" => {
                c.dimensions.iter_mut().for_each(swap);
                c.filters.iter_mut().for_each(|(d, _)| swap(d));
                c.excludes.iter_mut().for_each(|(d, _)| swap(d));
            }
            "--arrange member" => c.order.iter_mut().for_each(|(m, _)| swap(m)),
            _ => {
                c.measures.iter_mut().for_each(swap);
                c.segments.iter_mut().for_each(swap);
                c.dimensions.iter_mut().for_each(swap);
                c.filters.iter_mut().for_each(|(d, _)| swap(d));
                c.excludes.iter_mut().for_each(|(d, _)| swap(d));
                c.order.iter_mut().for_each(|(m, _)| swap(m));
            }
        }
    }
}

/// Resolves the names of a list; an unknown name is recorded with its nearest match.
struct Resolver<'v> {
    measures: Vec<Member<'v>>,
    dimensions: Vec<Member<'v>>,
    segments: Vec<Member<'v>>,
    problems: Vec<Problem>,
}

impl<'v> Resolver<'v> {
    fn one(&mut self, what: &'static str, input: &str) -> String {
        let list = match what {
            "measure" => &self.measures,
            "segment" => &self.segments,
            _ => &self.dimensions,
        };
        match names::resolve(list, input) {
            Resolution::Found(n) => n,
            Resolution::Ambiguous(found) => {
                let labels: Vec<String> = found
                    .iter()
                    .filter_map(|n| list.iter().find(|m| m.name == n))
                    .map(|m| m.label())
                    .collect();
                self.problems.push(Problem {
                    what,
                    input: input.to_string(),
                    best: found[0].clone(),
                    near: labels,
                    ambiguous: true,
                });
                input.to_string()
            }
            Resolution::Unknown => {
                let near = names::nearest(list, input, 3);
                let best = near
                    .first()
                    .map(|m| m.name.to_string())
                    .unwrap_or_else(|| input.to_string());
                let labels = near.iter().map(|m| m.label()).collect();
                self.problems.push(Problem {
                    what,
                    input: input.to_string(),
                    best,
                    near: labels,
                    ambiguous: false,
                });
                input.to_string()
            }
        }
    }

    fn many(&mut self, what: &'static str, inputs: &[String]) -> Vec<String> {
        inputs.iter().map(|i| self.one(what, i)).collect()
    }
}

/// Error message for unknown names: nearest names and corrected command.
fn names_error(cube: &str, problems: &[Problem], fixed: &str) -> anyhow::Error {
    let describe = |p: &Problem| {
        if p.ambiguous {
            format!(
                "title '{}' matches several {}s: {}",
                p.input,
                p.what,
                p.near.join(", ")
            )
        } else if p.near.is_empty() {
            format!("unknown {} '{}'", p.what, p.input)
        } else {
            format!(
                "unknown {} '{}'; nearest names: {}",
                p.what,
                p.input,
                p.near.join(", ")
            )
        }
    };
    let parts: Vec<String> = problems.iter().map(describe).collect();
    let mut msg = format!("Cube {cube}: {}.", parts.join("; "));
    if problems.iter().any(|p| !p.near.is_empty()) {
        msg.push_str(&format!(" Corrected command: {fixed}"));
    }
    CubeError::user(msg)
}

/// Translates the options of `cube query` into a `POST /query` body, using the cube's
/// level 1. Each name is taken as is when it exists, otherwise by its title (ignoring
/// case and accents).
pub(crate) fn translate(
    model: &Value,
    cube: &str,
    opts: &QueryOptions,
    prefix: &str,
) -> Result<Translated> {
    let cubes = [cube, opts.cube];
    let locals = |raw: &[String]| -> Vec<String> {
        flatten_args(raw).iter().map(|m| local(&cubes, m)).collect()
    };
    let mut r = Resolver {
        measures: names::members(model, "measures"),
        dimensions: names::members(model, "dimensions"),
        segments: names::members(model, "segments"),
        problems: Vec::new(),
    };
    let mut notes = Vec::new();

    let mut measures = r.many("measure", &locals(opts.measures));
    if measures.is_empty() {
        match r.measures.first() {
            Some(first) => {
                notes.push(format!(
                    "No --measure: first measure of the cube, {}. The others: '{prefix} \
                     schema {cube}'.",
                    first.label()
                ));
                measures.push(first.name.to_string());
            }
            None if opts.group_by.is_empty() => {
                return Err(CubeError::user(format!(
                    "Cube {cube} has no measure: give --group-by. Example: \
                     {prefix} query {cube} --group-by <dimension>"
                )));
            }
            None => {}
        }
    }
    let dimensions = r.many("dimension", &locals(opts.group_by));
    let segments = r.many("segment", &locals(opts.segments));

    let mut pairs = |raw: &[String]| -> Result<Vec<(String, Vec<String>)>> {
        Ok(parse_filters(raw)?
            .into_iter()
            .map(|f| (r.one("dimension", &local(&cubes, &f.column)), f.values))
            .collect())
    };
    let filters = pairs(opts.filter)?;
    let excludes = pairs(opts.exclude)?;

    let mut order = Vec::new();
    for spec in flatten_args(opts.arrange) {
        let (member, direction) = split_arrange(&spec);
        let member = local(&cubes, &member);
        let requested: Vec<Member> = measures
            .iter()
            .chain(dimensions.iter())
            .filter_map(|n| {
                r.measures
                    .iter()
                    .chain(r.dimensions.iter())
                    .find(|m| m.name == n)
                    .copied()
            })
            .collect();
        let name = match names::resolve(&requested, &member) {
            Resolution::Found(n) => n,
            _ if member == LEGACY_INDICATOR && !measures.is_empty() => {
                notes.push(format!(
                    "--arrange {LEGACY_INDICATOR} sorted on measure {}.",
                    measures[0]
                ));
                measures[0].clone()
            }
            _ => {
                let all: Vec<Member> = r
                    .measures
                    .iter()
                    .chain(r.dimensions.iter())
                    .copied()
                    .collect();
                match names::resolve(&all, &member) {
                    Resolution::Found(n) => n,
                    _ => {
                        let near = names::nearest(&requested, &member, 3);
                        let best = near
                            .first()
                            .map(|m| m.name.to_string())
                            .unwrap_or_else(|| member.clone());
                        r.problems.push(Problem {
                            what: "--arrange member",
                            input: member.clone(),
                            best,
                            near: near.iter().map(|m| m.label()).collect(),
                            ambiguous: false,
                        });
                        member.clone()
                    }
                }
            }
        };
        order.push((name, direction));
    }

    let canon = Canon {
        cube: cube.to_string(),
        measures,
        segments,
        filters,
        excludes,
        dimensions,
        order,
        limit: opts.limit,
    };
    // Required filters: each flagged dimension needs a --filter.
    let missing: Vec<String> = model
        .get("dimensions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|d| compat::is_required(d))
        .filter_map(|d| d.get("name").and_then(Value::as_str))
        .filter(|name| !canon.filters.iter().any(|(c, _)| c == name))
        .map(str::to_string)
        .collect();

    let body = body_of(model, &canon);
    Ok(Translated {
        body,
        canon,
        notes,
        missing,
        problems: r.problems,
    })
}

/// Body of `POST /query`. The service requires every member with its cube prefix
/// (`etudiants.semestre`).
fn body_of(model: &Value, c: &Canon) -> Value {
    let q = |n: &String| format!("{}.{n}", c.cube);
    let qs = |l: &[String]| -> Vec<String> { l.iter().map(q).collect() };
    let dim_type = |name: &str| -> Option<String> {
        model
            .get("dimensions")
            .and_then(Value::as_array)?
            .iter()
            .find(|d| d.get("name").and_then(Value::as_str) == Some(name))?
            .get("type")?
            .as_str()
            .map(str::to_string)
    };
    let mut filters = Vec::new();
    for (list, operator) in [(&c.filters, "equals"), (&c.excludes, "notEquals")] {
        for (member, values) in list {
            let t = dim_type(member);
            let values: Vec<Value> = values
                .iter()
                .map(|v| typed_value(t.as_deref(), v))
                .collect();
            filters.push(json!({"member": q(member), "operator": operator, "values": values}));
        }
    }
    let mut body = Map::new();
    body.insert("cube".into(), json!(c.cube));
    body.insert("measures".into(), json!(qs(&c.measures)));
    if !c.dimensions.is_empty() {
        body.insert("dimensions".into(), json!(qs(&c.dimensions)));
    }
    if !filters.is_empty() {
        body.insert("filters".into(), Value::Array(filters));
    }
    if !c.segments.is_empty() {
        body.insert("segments".into(), json!(qs(&c.segments)));
    }
    if !c.order.is_empty() {
        let order: Vec<Value> = c
            .order
            .iter()
            .map(|(m, d)| json!({"member": q(m), "direction": d}))
            .collect();
        body.insert("order".into(), Value::Array(order));
    }
    if let Some(l) = c.limit {
        body.insert("limit".into(), json!(l));
    }
    Value::Object(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cube() -> Value {
        json!({
            "name": "etudiants",
            "measures": [
                {"name": "effectif_rg", "title": "Étudiants (règle RG)", "type": "count_distinct"},
                {"name": "inscriptions", "title": "Inscriptions", "type": "count"}
            ],
            "dimensions": [
                {"name": "semestre", "title": "Semestre", "type": "string", "filter": "required"},
                {"name": "faculte", "title": "Faculté", "type": "string"},
                {"name": "niveau_rg", "title": "Niveau d'étude", "type": "string"},
                {"name": "niveau_rg_fin", "title": "Niveau d'étude (fin)", "type": "string"},
                {"name": "annee", "title": "Année", "type": "number"},
                {"name": "actif", "type": "boolean"}
            ],
            "segments": [{"name": "reguliers", "title": "Étudiants réguliers"}]
        })
    }

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    struct Args {
        measures: Vec<String>,
        group_by: Vec<String>,
        filter: Vec<String>,
        exclude: Vec<String>,
        segments: Vec<String>,
        arrange: Vec<String>,
        limit: Option<usize>,
    }

    impl Default for Args {
        fn default() -> Self {
            Args {
                measures: vec![],
                group_by: vec![],
                filter: s(&["semestre=2025A"]),
                exclude: vec![],
                segments: vec![],
                arrange: vec![],
                limit: None,
            }
        }
    }

    fn run_translate(a: &Args) -> Result<Translated> {
        translate(
            &cube(),
            "etudiants",
            &QueryOptions {
                cube: "etudiants",
                measures: &a.measures,
                group_by: &a.group_by,
                filter: &a.filter,
                exclude: &a.exclude,
                segments: &a.segments,
                arrange: &a.arrange,
                limit: a.limit,
            },
            "cube",
        )
    }

    fn user_message(a: &Args) -> String {
        let t = run_translate(a).unwrap();
        let e = t.names_error("cube").expect("unknown names");
        let ce = e.downcast_ref::<CubeError>().unwrap();
        assert_eq!((ce.code, ce.kind.as_str()), (1, "user_error"));
        ce.message.clone()
    }

    #[test]
    fn test_translate_full() {
        let a = Args {
            measures: s(&["effectif_rg", "inscriptions"]),
            group_by: s(&["faculte"]),
            filter: s(&["semestre=2025A", "faculte=FBM", "faculte=SSP"]),
            exclude: s(&["faculte=HEC"]),
            segments: s(&["reguliers"]),
            arrange: s(&["effectif_rg:desc", "faculte"]),
            limit: Some(5),
        };
        let t = run_translate(&a).unwrap();
        assert_eq!(
            t.body,
            json!({
                "cube": "etudiants",
                "measures": ["etudiants.effectif_rg", "etudiants.inscriptions"],
                "dimensions": ["etudiants.faculte"],
                "filters": [
                    {"member": "etudiants.semestre", "operator": "equals", "values": ["2025A"]},
                    {"member": "etudiants.faculte", "operator": "equals", "values": ["FBM", "SSP"]},
                    {"member": "etudiants.faculte", "operator": "notEquals", "values": ["HEC"]}
                ],
                "segments": ["etudiants.reguliers"],
                "order": [
                    {"member": "etudiants.effectif_rg", "direction": "desc"},
                    {"member": "etudiants.faculte", "direction": "asc"}
                ],
                "limit": 5
            })
        );
        assert!(t.notes.is_empty() && t.missing.is_empty());
        assert_eq!(
            t.canon.command("cube"),
            "cube query etudiants --measure effectif_rg inscriptions --segment reguliers \
             --filter semestre=2025A --filter faculte=FBM --filter faculte=SSP \
             --exclude faculte=HEC --group-by faculte --arrange effectif_rg:desc faculte:asc \
             --limit 5"
        );
    }

    #[test]
    fn test_translate_titles_are_hidden_aliases() {
        let a = Args {
            measures: s(&["Inscriptions"]),
            group_by: s(&["Faculté"]),
            filter: s(&["SEMESTRE=2025A", "faculte=FBM"]),
            segments: s(&["étudiants réguliers"]),
            arrange: s(&["Faculte:desc"]),
            ..Args::default()
        };
        let t = run_translate(&a).unwrap();
        assert_eq!(t.body["measures"], json!(["etudiants.inscriptions"]));
        assert_eq!(t.body["dimensions"], json!(["etudiants.faculte"]));
        assert_eq!(t.body["filters"][0]["member"], "etudiants.semestre");
        assert_eq!(t.body["segments"], json!(["etudiants.reguliers"]));
        assert_eq!(t.body["order"][0]["member"], "etudiants.faculte");
        assert!(t.notes.is_empty());
    }

    #[test]
    fn test_translate_unknown_names_suggest_and_correct() {
        let a = Args {
            measures: s(&["effectif_rg"]),
            group_by: s(&["niveau"]),
            ..Args::default()
        };
        let t = run_translate(&a).unwrap();
        assert_eq!(
            t.body["dimensions"],
            json!(["etudiants.niveau"]),
            "sent as is to the service"
        );
        let msg = user_message(&a);
        assert!(msg.contains("unknown dimension 'niveau'"), "{msg}");
        assert!(msg.contains("niveau_rg (Niveau d'étude)"), "{msg}");
        assert!(msg.contains(
            "Corrected command: cube query etudiants --measure effectif_rg \
             --filter semestre=2025A --group-by niveau_rg"
        ));

        let a = Args {
            measures: s(&["effectif"]),
            segments: s(&["total"]),
            ..Args::default()
        };
        let msg = user_message(&a);
        assert!(
            msg.contains("unknown measure 'effectif'; nearest names: effectif_rg"),
            "{msg}"
        );
        assert!(msg.contains("unknown segment 'total'"), "{msg}");
        assert!(
            msg.contains("--measure effectif_rg --segment reguliers"),
            "{msg}"
        );
    }

    #[test]
    fn test_translate_default_measure() {
        let t = run_translate(&Args::default()).unwrap();
        assert_eq!(t.body["measures"], json!(["etudiants.effectif_rg"]));
        assert!(t.body.get("dimensions").is_none());
        assert!(t.notes[0].contains("effectif_rg (Étudiants (règle RG))"));
    }

    #[test]
    fn test_translate_missing_required_filter() {
        let a = Args {
            measures: s(&["effectif_rg"]),
            group_by: s(&["semestre"]),
            filter: vec![],
            exclude: s(&["semestre=2025A"]),
            ..Args::default()
        };
        let t = run_translate(&a).unwrap();
        assert_eq!(t.missing, ["semestre"]);
    }

    #[test]
    fn test_translate_typed_values() {
        let a = Args {
            measures: s(&["effectif_rg"]),
            filter: s(&[
                "semestre=2025A",
                "annee=2024",
                "annee=2024.5",
                "annee=x",
                "actif=true",
            ]),
            ..Args::default()
        };
        let f = &run_translate(&a).unwrap().body["filters"];
        assert_eq!(f[0]["values"], json!(["2025A"]));
        assert_eq!(f[1]["values"], json!([2024, 2024.5, "x"]));
        assert_eq!(f[2]["values"], json!([true]));
    }

    #[test]
    fn test_translate_legacy_indicator_arrange() {
        let a = Args {
            measures: s(&["inscriptions"]),
            arrange: s(&["indicateur:desc"]),
            ..Args::default()
        };
        let t = run_translate(&a).unwrap();
        assert_eq!(
            t.body["order"],
            json!([{"member": "etudiants.inscriptions", "direction": "desc"}])
        );
        assert!(t.notes.iter().any(|n| n.contains("indicateur")));
    }

    #[test]
    fn test_translate_invalid_filter() {
        let a = Args {
            filter: s(&["semestre"]),
            ..Args::default()
        };
        assert!(run_translate(&a).is_err());
    }

    #[test]
    fn test_translate_strips_cube_prefix() {
        let a = Args {
            measures: s(&["etudiants.effectif_rg"]),
            group_by: s(&["etudiants.faculte"]),
            filter: s(&["etudiants.semestre=2025A", "etudiants.annee=2024"]),
            arrange: s(&["etudiants.effectif_rg:desc"]),
            ..Args::default()
        };
        let t = run_translate(&a).unwrap();
        assert_eq!(t.body["measures"], json!(["etudiants.effectif_rg"]));
        assert_eq!(t.body["dimensions"], json!(["etudiants.faculte"]));
        assert_eq!(t.body["filters"][0]["member"], "etudiants.semestre");
        assert_eq!(t.body["filters"][1]["values"], json!([2024]));
        assert_eq!(t.body["order"][0]["member"], "etudiants.effectif_rg");
        assert!(t.notes.is_empty());
    }

    #[test]
    fn test_absent_value_warnings() {
        let known = s(&["2024-01", "2025-01", "2025-06"]);
        let w = absent_value_warnings("e", "session", &s(&["2025-1", "2024-01"]), &known, "cube");
        assert_eq!(w.len(), 1);
        assert_eq!(w[0]["dimension"], "session");
        assert_eq!(w[0]["value"], "2025-1");
        assert_eq!(w[0]["suggestions"][0], "2025-01");
        let m = w[0]["message"].as_str().unwrap();
        assert!(m.contains("value '2025-1' of filter session does not exist"));
        assert!(m.contains("Nearest values: 2025-01"));
        assert!(m.contains("cube schema e session"));
    }

    #[test]
    fn test_canon_quotes_values() {
        let c = Canon {
            cube: "etudiants".into(),
            measures: s(&["etudiants"]),
            filters: vec![("nouveau_unil".into(), s(&["Nouveau à l'UNIL"]))],
            ..Canon::default()
        };
        assert_eq!(
            c.command("cube"),
            "cube query etudiants --measure etudiants --filter \"nouveau_unil=Nouveau à l'UNIL\""
        );
    }

    #[test]
    fn test_split_arrange() {
        assert_eq!(split_arrange("a:DESC"), ("a".to_string(), "desc"));
        assert_eq!(split_arrange("a"), ("a".to_string(), "asc"));
        assert_eq!(split_arrange("a:b"), ("a:b".to_string(), "asc"));
    }
}
