//! Model names: tolerant resolution (`name`, or `title` ignoring case and accents),
//! nearest names for errors, and rendering of a command to copy.

use serde_json::Value;
use unicode_normalization::UnicodeNormalization;

/// Comparison key: lowercase, no accents, each run of non-alphanumeric characters
/// reduced to `_`: "Niveau d'étude" becomes `niveau_d_etude`.
pub(crate) fn key(s: &str) -> String {
    let plain: String = s
        .nfd()
        .filter(|c| !unicode_normalization::char::is_combining_mark(*c))
        .collect::<String>()
        .to_lowercase();
    let mut out = String::with_capacity(plain.len());
    for c in plain.chars() {
        if c.is_alphanumeric() {
            out.push(c);
        } else if !out.ends_with('_') {
            out.push('_');
        }
    }
    out.trim_matches('_').to_string()
}

/// Model member (measure, dimension, segment).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Member<'v> {
    pub name: &'v str,
    pub title: Option<&'v str>,
}

impl Member<'_> {
    /// `name (title)`, for lists of nearest names.
    pub fn label(&self) -> String {
        match self.title {
            Some(t) if !t.is_empty() && t != self.name => format!("{} ({t})", self.name),
            _ => self.name.to_string(),
        }
    }
}

/// Members of a model list (`measures`, `dimensions`, `segments`).
pub(crate) fn members<'v>(cube: &'v Value, list: &str) -> Vec<Member<'v>> {
    cube.get(list)
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|m| {
                    Some(Member {
                        name: m.get("name")?.as_str()?,
                        title: m.get("title").and_then(Value::as_str),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

#[derive(Debug, PartialEq)]
pub(crate) enum Resolution {
    Found(String),
    /// Several members share this title.
    Ambiguous(Vec<String>),
    Unknown,
}

/// Exact name, then name or title ignoring case and accents.
pub(crate) fn resolve(members: &[Member], input: &str) -> Resolution {
    if let Some(m) = members.iter().find(|m| m.name == input) {
        return Resolution::Found(m.name.to_string());
    }
    let k = key(input);
    if k.is_empty() {
        return Resolution::Unknown;
    }
    if let Some(m) = members.iter().find(|m| key(m.name) == k) {
        return Resolution::Found(m.name.to_string());
    }
    let by_title: Vec<&Member> = members
        .iter()
        .filter(|m| m.title.is_some_and(|t| key(t) == k))
        .collect();
    match by_title.len() {
        0 => Resolution::Unknown,
        1 => Resolution::Found(by_title[0].name.to_string()),
        _ => Resolution::Ambiguous(by_title.iter().map(|m| m.name.to_string()).collect()),
    }
}

fn levenshtein(a: &[char], b: &[char]) -> usize {
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.iter().enumerate() {
        let mut cur = vec![i + 1; b.len() + 1];
        for (j, cb) in b.iter().enumerate() {
            let cost = usize::from(ca != cb);
            cur[j + 1] = (prev[j] + cost).min(prev[j + 1] + 1).min(cur[j] + 1);
        }
        prev = cur;
    }
    prev[b.len()]
}

/// Similarity of two texts, between 0 and 1, on their keys.
pub(crate) fn similarity(a: &str, b: &str) -> f64 {
    let (ka, kb) = (key(a), key(b));
    if ka.is_empty() || kb.is_empty() {
        return 0.0;
    }
    if ka == kb {
        return 1.0;
    }
    let ca: Vec<char> = ka.chars().filter(|c| *c != '_').collect();
    let cb: Vec<char> = kb.chars().filter(|c| *c != '_').collect();
    let longest = ca.len().max(cb.len()).max(1);
    let lev = 1.0 - levenshtein(&ca, &cb) as f64 / longest as f64;
    let mut score = lev;

    let (sa, sb): (String, String) = (ca.iter().collect(), cb.iter().collect());
    if sa == sb {
        return 0.99;
    }
    if sb.contains(&sa) || sa.contains(&sb) {
        let ratio = sa.len().min(sb.len()) as f64 / sa.len().max(sb.len()) as f64;
        score = score.max(0.6 + 0.35 * ratio);
    }

    // Input words found (or as prefix) in the candidate.
    let wa: Vec<&str> = ka.split('_').filter(|w| w.len() >= 2).collect();
    let wb: Vec<&str> = kb.split('_').filter(|w| w.len() >= 2).collect();
    if !wa.is_empty() && !wb.is_empty() {
        let hits = wa
            .iter()
            .filter(|w| {
                wb.iter().any(|v| {
                    v == *w
                        || (w.len() >= 3 && v.len() >= 3 && (v.starts_with(*w) || w.starts_with(v)))
                })
            })
            .count();
        if hits > 0 {
            score = score.max(0.4 + 0.5 * hits as f64 / wa.len() as f64);
        }
    }
    // Edit distance breaks ties between candidates with the same score.
    0.85 * score + 0.15 * lev
}

/// The `n` members nearest to `input`, by name or by title.
pub(crate) fn nearest<'m, 'v>(
    members: &'m [Member<'v>],
    input: &str,
    n: usize,
) -> Vec<&'m Member<'v>> {
    let mut scored: Vec<(f64, &Member)> = members
        .iter()
        .map(|m| {
            let s =
                similarity(input, m.name).max(m.title.map(|t| similarity(input, t)).unwrap_or(0.0));
            (s, m)
        })
        .collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.name.cmp(b.1.name)));
    scored.into_iter().take(n).map(|(_, m)| m).collect()
}

/// The `n` values nearest to `input`.
pub(crate) fn nearest_values(values: &[String], input: &str, n: usize) -> Vec<String> {
    let mut scored: Vec<(f64, &String)> =
        values.iter().map(|v| (similarity(input, v), v)).collect();
    scored.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(b.1)));
    scored.into_iter().take(n).map(|(_, v)| v.clone()).collect()
}

/// Shell word: bare if it only holds safe characters, otherwise double-quoted.
pub(crate) fn shell_word(s: &str) -> String {
    let safe = !s.is_empty()
        && s.chars()
            .all(|c| c.is_alphanumeric() || "_-.:=,/+@%".contains(c));
    if safe {
        return s.to_string();
    }
    let mut out = String::from("\"");
    for c in s.chars() {
        if matches!(c, '"' | '\\' | '$' | '`') {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cube() -> Value {
        json!({"dimensions": [
            {"name": "semestre", "title": "Semestre"},
            {"name": "faculte", "title": "Faculté"},
            {"name": "niveau_rg", "title": "Niveau d'étude (grossier)"},
            {"name": "niveau_rg_fin", "title": "Niveau d'étude (fin)"},
            {"name": "us_unisis_30_sdn", "title": "Faculté (structure)"},
            {"name": "pubopenaccess_b", "title": "Publication en open access"},
            {"name": "a", "title": "Doublon"},
            {"name": "b", "title": "doublon"}
        ]})
    }

    #[test]
    fn test_key() {
        assert_eq!(key("Niveau d'étude"), "niveau_d_etude");
        assert_eq!(key("  Faculté "), "faculte");
        assert_eq!(key("us_unisis_30_sdn"), "us_unisis_30_sdn");
    }

    #[test]
    fn test_resolve_name_title_case_accents() {
        let c = cube();
        let m = members(&c, "dimensions");
        assert_eq!(resolve(&m, "faculte"), Resolution::Found("faculte".into()));
        assert_eq!(resolve(&m, "Faculté"), Resolution::Found("faculte".into()));
        assert_eq!(resolve(&m, "FACULTE"), Resolution::Found("faculte".into()));
        assert_eq!(
            resolve(&m, "niveau d'etude (fin)"),
            Resolution::Found("niveau_rg_fin".into())
        );
        assert_eq!(
            resolve(&m, "Doublon"),
            Resolution::Ambiguous(vec!["a".into(), "b".into()])
        );
        assert_eq!(resolve(&m, "niveau"), Resolution::Unknown);
    }

    #[test]
    fn test_nearest_finds_prefix_and_inner_words() {
        let c = cube();
        let m = members(&c, "dimensions");
        let n: Vec<&str> = nearest(&m, "niveau", 2).iter().map(|m| m.name).collect();
        assert_eq!(n, ["niveau_rg", "niveau_rg_fin"]);
        assert_eq!(nearest(&m, "open_access", 1)[0].name, "pubopenaccess_b");
        assert_eq!(nearest(&m, "fac", 1)[0].name, "faculte");
    }

    #[test]
    fn test_nearest_values() {
        let v: Vec<String> = ["2024-01", "2025-01", "2025-06", "2025-11"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(nearest_values(&v, "2025-1", 1), ["2025-01"]);
        let s: Vec<String> = ["2025A", "2025P", "2024A"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(nearest_values(&s, "2025-A", 1), ["2025A"]);
    }

    #[test]
    fn test_shell_word() {
        assert_eq!(shell_word("semestre=2025A"), "semestre=2025A");
        assert_eq!(shell_word("faculte=Faculté"), "faculte=Faculté");
        assert_eq!(
            shell_word("nouveau_unil=Nouveau à l'UNIL"),
            "\"nouveau_unil=Nouveau à l'UNIL\""
        );
        assert_eq!(shell_word("a\"b$"), "\"a\\\"b\\$\"");
    }
}
