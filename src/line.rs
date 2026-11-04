//! Lines of the UNISIS lake (PROD, DEV, TST): each has its `semantic` service and its bucket.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Line {
    Prod,
    Dev,
    Tst,
}

pub struct LineSpec {
    pub line: Line,
    pub name: &'static str,
    /// Global flag that selects the line (none for the default line).
    pub flag: Option<&'static str>,
    /// Default URL of the `semantic` service.
    pub url: &'static str,
    /// GCS bucket (Mailgun key of `cube feedback`).
    pub bucket: &'static str,
}

/// Table of lines: the only place to change a URL or a bucket.
pub const LINES: [LineSpec; 3] = [
    LineSpec {
        line: Line::Prod,
        name: "PROD",
        flag: None,
        url: "https://semantic.unisis.ch",
        bucket: "unisis-data.unisis.ch",
    },
    LineSpec {
        line: Line::Dev,
        name: "DEV",
        flag: Some("--dev"),
        url: "https://semantic-dev.unisis.ch",
        bucket: "unisis-data-dev.unisis.ch",
    },
    LineSpec {
        line: Line::Tst,
        name: "TST",
        flag: Some("--tst"),
        url: "https://semantic-tst.unisis.ch",
        bucket: "unisis-data-tst.unisis.ch",
    },
];

impl Line {
    /// Line selected by the global flags (`--dev` and `--tst` exclude each other; clap checks it).
    pub fn from_flags(dev: bool, tst: bool) -> Line {
        match (dev, tst) {
            (true, _) => Line::Dev,
            (_, true) => Line::Tst,
            _ => Line::Prod,
        }
    }

    fn spec(self) -> &'static LineSpec {
        LINES
            .iter()
            .find(|s| s.line == self)
            .expect("chaque ligne figure dans LINES")
    }

    pub fn name(self) -> &'static str {
        self.spec().name
    }

    pub fn flag(self) -> Option<&'static str> {
        self.spec().flag
    }

    pub fn default_url(self) -> &'static str {
        self.spec().url
    }

    pub fn bucket(self) -> &'static str {
        self.spec().bucket
    }
}

/// LINES section of `cube --help`, built from the table.
pub fn help() -> String {
    let mut out = String::from("LINES (lake data, one 'semantic' service each):\n");
    for s in &LINES {
        let how = s.flag.unwrap_or("default");
        out.push_str(&format!("    {:<5} {:<32} ({how})\n", s.name, s.url));
    }
    out.push_str(
        "    --service <URL>, then CUBE_SERVICE_URL, replace the URL of the line\n    \
         (an empty value counts as absent).",
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_every_line_has_a_spec() {
        for line in [Line::Prod, Line::Dev, Line::Tst] {
            assert!(line.default_url().starts_with("https://"));
            assert!(!line.bucket().is_empty());
        }
    }

    #[test]
    fn test_from_flags() {
        assert_eq!(Line::from_flags(false, false), Line::Prod);
        assert_eq!(Line::from_flags(true, false), Line::Dev);
        assert_eq!(Line::from_flags(false, true), Line::Tst);
    }

    #[test]
    fn test_help_lists_every_line() {
        let h = help();
        for s in &LINES {
            assert!(h.contains(s.name) && h.contains(s.url));
        }
        assert!(h.contains("--tst"));
    }
}
