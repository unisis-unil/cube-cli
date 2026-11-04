//! Single description of cube's actions: name, summary, parameters, examples, effects.
//! It provides the `--help` texts (applied to the clap command) and the tools of the
//! MCP server (`cube mcp serve`: `mcp_tool_name`, `mcp_input_schema`).

use clap::builder::PossibleValuesParser;
use serde_json::{json, Map, Value};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ParamKind {
    /// Positional argument.
    Positional,
    /// Option with a value (`--name value`).
    Option,
    /// Option without a value (`--name`).
    Flag,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ValueKind {
    Text,
    Integer,
    Boolean,
    Enum(&'static [&'static str]),
}

#[derive(Debug)]
pub struct Param {
    /// Long name (`group-by`); the clap id replaces `-` with `_`.
    pub name: &'static str,
    pub kind: ParamKind,
    pub value: ValueKind,
    pub multiple: bool,
    pub required: bool,
    pub default: Option<&'static str>,
    pub help: &'static str,
}

impl Param {
    pub fn id(&self) -> String {
        self.name.replace('-', "_")
    }
}

#[derive(Debug)]
pub struct ActionSpec {
    /// Command path (`["skill", "install"]`).
    pub path: &'static [&'static str],
    pub summary: &'static str,
    /// Non-obvious semantics, for `--help`.
    pub discussion: &'static str,
    pub params: &'static [Param],
    /// Complete invocations, to copy.
    pub examples: &'static [&'static str],
    /// Effects on the world, described without prescription.
    pub effects: &'static [&'static str],
    pub destructive: bool,
    /// Served as a tool by `cube mcp serve`: the read-only actions on the service.
    pub mcp: bool,
}

const fn text_opt(name: &'static str, help: &'static str) -> Param {
    Param {
        name,
        kind: ParamKind::Option,
        value: ValueKind::Text,
        multiple: false,
        required: false,
        default: None,
        help,
    }
}

const fn list_opt(name: &'static str, help: &'static str) -> Param {
    Param {
        multiple: true,
        ..text_opt(name, help)
    }
}

const fn format_opt(values: &'static [&'static str], default: &'static str) -> Param {
    Param {
        name: "format",
        kind: ParamKind::Option,
        value: ValueKind::Enum(values),
        multiple: false,
        required: false,
        default: Some(default),
        help: "Output format",
    }
}

const TABLE_FORMATS: &[&str] = &["json", "table", "csv", "text"];
const TEXT_FORMATS: &[&str] = &["json", "text"];

/// Agents for which `cube skill install --for` writes the skill.
pub const SKILL_AGENTS: &[&str] = &[
    "claude", "cursor", "cline", "codex", "gemini", "windsurf", "copilot", "pi",
];

/// Global options: lake line and service.
pub static GLOBALS: &[Param] = &[
    Param {
        kind: ParamKind::Flag,
        value: ValueKind::Boolean,
        ..text_opt("dev", "Read the DEV line of the lake instead of PROD")
    },
    Param {
        kind: ParamKind::Flag,
        value: ValueKind::Boolean,
        ..text_opt("tst", "Read the TST line of the lake instead of PROD")
    },
    text_opt(
        "service",
        "URL of the 'semantic' service (https://host:port); replaces the URL of the line. \
         Default: CUBE_SERVICE_URL, then the URL of the line",
    ),
];

pub static ACTIONS: &[ActionSpec] = &[
    ActionSpec {
        path: &["schema"],
        summary: "Describe the cubes: catalogue, level 1 of a cube, values of a dimension",
        discussion: "\
Three levels, from the widest to the most precise:
  cube schema                       catalogue (name, title, description, domain)
  cube schema --search \"réussite\"   filtered catalogue (regex, ignoring case and accents)
  cube schema etudiants             level 1: pitfalls, mandatory filters and their values,
                                    instructions, examples to copy, measures, segments,
                                    dimensions, hierarchies
  cube schema etudiants semestre    level 2: every value of a dimension",
        params: &[
            Param {
                kind: ParamKind::Positional,
                ..text_opt("cube", "Cube name (e.g. etudiants)")
            },
            Param {
                kind: ParamKind::Positional,
                ..text_opt("dimension", "Dimension whose values to list (e.g. semestre)")
            },
            text_opt(
                "search",
                "Catalogue filter: regex on name, title and description (e.g. \"réussite|cohorte\")",
            ),
            format_opt(TEXT_FORMATS, "json"),
        ],
        examples: &[
            "cube schema",
            "cube schema --search \"réussite|cohorte\"",
            "cube schema etudiants",
            "cube schema etudiants semestre",
        ],
        effects: &[
            "Reads the catalogue (GET /catalog), the model of a cube (GET /cubes/{cube}) or \
             the values of a dimension (GET /cubes/{cube}/dimensions/{dimension}).",
        ],
        destructive: false,
        mcp: true,
    },
    ActionSpec {
        path: &["query"],
        summary: "Compute the measures of a cube, broken down and filtered",
        discussion: "\
Names are those of level 1 ('cube schema <cube>'); its examples can be copied as is.
  --filter on the same dimension: OR; on different dimensions: AND.
  --exclude follows the same logic (none of the values).
  Each mandatory filter of level 1 needs a --filter.
  A list option takes several values: --group-by faculte sexe.
The result holds the rows and, when relevant, warnings (unknown filter value, truncated
result, measure chosen by default).",
        params: &[
            Param {
                kind: ParamKind::Positional,
                required: true,
                ..text_opt("cube", "Cube name (e.g. etudiants)")
            },
            list_opt(
                "measure",
                "Measures to compute (e.g. etudiants); default: first measure of the cube",
            ),
            list_opt("segment", "Named segments of the cube to apply"),
            list_opt(
                "filter",
                "Filter dimension=value (e.g. semestre=2025A); same dimension: OR, \
                 different dimensions: AND",
            ),
            list_opt(
                "exclude",
                "Exclusion dimension=value (e.g. faculte=FCUE), same logic as --filter",
            ),
            list_opt("group-by", "Dimensions to break down by (e.g. faculte)"),
            list_opt(
                "arrange",
                "Sort member or member:asc|desc on a requested measure or dimension \
                 (e.g. etudiants:desc)",
            ),
            Param {
                value: ValueKind::Integer,
                ..text_opt("limit", "Maximum number of rows (e.g. 10)")
            },
            format_opt(TABLE_FORMATS, "json"),
        ],
        examples: &[
            "cube query etudiants --measure etudiants --filter semestre=2025A",
            "cube query etudiants --measure etudiants --filter semestre=2025A --group-by faculte",
            "cube query etudiants --measure etudiants --filter semestre=2025A --filter faculte=FBM faculte=SSP --group-by niveau_rg",
            "cube query personnel --measure ept --filter annee=2024 --group-by faculte --arrange ept:desc --limit 5 --format table",
        ],
        effects: &[
            "Reads the model of the cube (GET /cubes/{cube}), then computes the result (POST /query).",
            "On an empty result with --filter, reads the values of the filtered dimensions \
             (GET /cubes/{cube}/dimensions/{dimension}).",
        ],
        destructive: false,
        mcp: true,
    },
    ActionSpec {
        path: &["sql"],
        summary: "Read-only SQL on the lake tables (UNISIS group)",
        discussion: "\
cube query answers most questions; cube sql covers what its options cannot express.
The SQL reads the lake tables (FROM <domain>.<table>); the table field of level 1 gives
the table of a cube. Reserved to the UNISIS group.",
        params: &[
            Param {
                kind: ParamKind::Positional,
                required: true,
                ..text_opt("sql", "SQL query (SELECT …)")
            },
            format_opt(TABLE_FORMATS, "json"),
        ],
        examples: &[
            "cube sql \"SELECT count(*) AS n FROM etu.etu_inscriptions_head_edge_union\"",
            "cube sql \"SELECT * FROM etu.etu_inscriptions_head_edge_union LIMIT 5\" --format table",
        ],
        effects: &["Runs the query read-only on the service (POST /sql)."],
        destructive: false,
        mcp: true,
    },
    ActionSpec {
        path: &["feedback"],
        summary: "Send a comment about cube to the UNISIS team",
        discussion: "\
The message comes from the argument or from standard input. Requires
'gcloud auth application-default login'.",
        params: &[
            Param {
                kind: ParamKind::Positional,
                ..text_opt("message", "Message (or through standard input)")
            },
            format_opt(TEXT_FORMATS, "json"),
        ],
        examples: &[
            "cube feedback \"The query command is very handy!\"",
            "echo \"My detailed feedback\" | cube feedback",
        ],
        effects: &[
            "Sends an e-mail to unisis@unil.ch with the message, the author's Google address \
             and the cube version.",
        ],
        destructive: true,
        mcp: false,
    },
    ActionSpec {
        path: &["clean"],
        summary: "Delete the plain SQLite cubes left by cube 1.x",
        discussion: "\
cube 1.x kept SQLite copies of the cubes in ~/.unisis-cube/cache/, cache-dev/ and
cache-tst/. A confirmation is asked, unless --yes is given.",
        params: &[
            Param {
                kind: ParamKind::Flag,
                value: ValueKind::Boolean,
                ..text_opt("yes", "Delete without asking for confirmation")
            },
            format_opt(TEXT_FORMATS, "json"),
        ],
        examples: &["cube clean", "cube clean --yes"],
        effects: &["Deletes the directories ~/.unisis-cube/cache, cache-dev and cache-tst."],
        destructive: true,
        mcp: false,
    },
    ActionSpec {
        path: &["skill", "show"],
        summary: "Print the cube skill (SKILL.md, frontmatter included)",
        discussion: "\
Prints the SKILL.md that 'cube skill install' writes: frontmatter (name, description,
version) and hinge. Text by default, for redirection.",
        params: &[format_opt(&["text", "json"], "text")],
        examples: &["cube skill show", "cube skill show --format json"],
        effects: &[],
        destructive: false,
        mcp: false,
    },
    ActionSpec {
        path: &["skill", "install"],
        summary: "Install the cube skill into an agent's skills directory",
        discussion: "\
Writes SKILL.md into the user's skills directory of the chosen agent:
  claude     ~/.claude/skills/cube/SKILL.md
  cursor     ~/.cursor/skills/cube/SKILL.md
  cline      ~/.cline/skills/cube/SKILL.md
  codex      ~/.codex/skills/cube/SKILL.md
  gemini     ~/.gemini/skills/cube/SKILL.md
  windsurf   ~/.windsurf/skills/cube/SKILL.md
  copilot    ~/.copilot/skills/cube/SKILL.md
  pi         ~/.pi/agent/skills/cube/SKILL.md",
        params: &[
            Param {
                value: ValueKind::Enum(SKILL_AGENTS),
                required: true,
                ..text_opt("for", "Agent: claude, cursor, cline, codex, gemini, windsurf, copilot or pi")
            },
            format_opt(TEXT_FORMATS, "json"),
        ],
        examples: &["cube skill install --for claude", "cube skill install --for codex"],
        effects: &[
            "Writes SKILL.md into the agent's skills directory, creates the directory if \
             needed and replaces an existing cube skill.",
        ],
        destructive: true,
        mcp: false,
    },
    ActionSpec {
        path: &["mcp", "serve"],
        summary: "Serve schema, query and sql as MCP tools over standard input and output",
        discussion: "\
MCP server (Model Context Protocol, JSON-RPC 2.0, one message per line) for agents that
take their tools from MCP. The tools schema, query and sql come from the same description
as the commands: an argument carries the name of the option (\"group-by\"), a list option
takes an array, and a result is the command's JSON envelope, as text. An error sets
isError and keeps the corrective message. The skill is sent as the server instructions.
--dev, --tst and --service hold for the whole session; the token is read at each call.
Claude Code: claude mcp add cube -- cube mcp serve",
        params: &[],
        examples: &[
            "cube mcp serve",
            "cube mcp serve --dev",
            "cube mcp serve --service https://semantic.internal",
        ],
        effects: &[
            "Reads JSON-RPC requests on standard input and answers on standard output, until \
             standard input closes.",
            "Each tool call reads the service like the command of the same name.",
        ],
        destructive: false,
        mcp: false,
    },
];

/// Description of every action (`cube schema --actions`, hidden).
pub fn catalog() -> Value {
    Value::Array(ACTIONS.iter().map(ActionSpec::to_json).collect())
}

/// Actions served as tools by `cube mcp serve`.
pub fn mcp_actions() -> impl Iterator<Item = &'static ActionSpec> {
    ACTIONS.iter().filter(|a| a.mcp)
}

/// Action served as the MCP tool of this name.
pub fn find_mcp_tool(name: &str) -> Option<&'static ActionSpec> {
    mcp_actions().find(|a| a.mcp_tool_name() == name)
}

/// Words of a command line: blanks separate them, double quotes group them.
fn shell_words(line: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let (mut quoted, mut started) = (false, false);
    for c in line.chars() {
        match c {
            '"' => {
                quoted = !quoted;
                started = true;
            }
            c if c.is_whitespace() && !quoted => {
                if started {
                    words.push(std::mem::take(&mut word));
                    started = false;
                }
            }
            c => {
                word.push(c);
                started = true;
            }
        }
    }
    if started {
        words.push(word);
    }
    words
}

/// Action by its path.
pub fn find(path: &[&str]) -> Option<&'static ActionSpec> {
    ACTIONS.iter().find(|a| a.path == path)
}

/// Formats an action accepts, default first.
pub fn formats(spec: &ActionSpec) -> Vec<&'static str> {
    spec.params
        .iter()
        .find(|p| p.name == "format")
        .map(|p| {
            let ValueKind::Enum(values) = p.value else {
                return vec!["json"];
            };
            let default = p.default.unwrap_or(values[0]);
            let mut v = vec![default];
            v.extend(values.iter().copied().filter(|x| *x != default));
            v
        })
        .unwrap_or_else(|| vec!["json"])
}

/// Example to imitate for an action, quoted in usage errors.
pub fn first_example(path: &[&str]) -> Option<&'static str> {
    find(path).and_then(|a| a.examples.first().copied())
}

fn param_schema(p: &Param) -> Value {
    let item = match p.value {
        ValueKind::Text => json!({"type": "string"}),
        ValueKind::Integer => json!({"type": "integer", "minimum": 0}),
        ValueKind::Boolean => json!({"type": "boolean"}),
        ValueKind::Enum(values) => json!({"type": "string", "enum": values}),
    };
    let mut s = if p.multiple {
        json!({"type": "array", "items": item})
    } else {
        item
    };
    s["description"] = json!(p.help);
    if p.kind == ParamKind::Positional {
        s["x-positional"] = json!(true);
    }
    if let Some(d) = p.default {
        s["default"] = json!(d);
    }
    s
}

impl ActionSpec {
    /// MCP tool name: the path joined with `_`.
    pub fn mcp_tool_name(&self) -> String {
        self.path.join("_")
    }

    /// JSON Schema of the parameters (global options included).
    pub fn input_schema(&self) -> Value {
        let mut props = Map::new();
        let mut required = Vec::new();
        for p in self.params.iter().chain(GLOBALS.iter()) {
            props.insert(p.name.to_string(), param_schema(p));
            if p.required {
                required.push(p.name);
            }
        }
        json!({"type": "object", "properties": props, "required": required})
    }

    /// Full description, for an action catalogue; `mcp_tool_name` only for the actions
    /// `cube mcp serve` serves.
    pub fn to_json(&self) -> Value {
        let mut j = json!({
            "name": self.path.join(" "),
            "summary": self.summary,
            "input_schema": self.input_schema(),
            "examples": self.examples,
            "effects": self.effects,
            "destructive": self.destructive,
        });
        if self.mcp {
            j["mcp_tool_name"] = json!(self.mcp_tool_name());
        }
        j
    }

    /// Parameters of the MCP tool: the action's own, without `format` (a tool returns
    /// the JSON envelope). The global options hold for the whole server session.
    pub fn mcp_params(&self) -> impl Iterator<Item = &'static Param> {
        self.params.iter().filter(|p| p.name != "format")
    }

    /// JSON Schema of the MCP tool's arguments.
    pub fn mcp_input_schema(&self) -> Value {
        let mut props = Map::new();
        let mut required = Vec::new();
        for p in self.mcp_params() {
            let mut s = param_schema(p);
            if let Some(o) = s.as_object_mut() {
                o.remove("x-positional");
            }
            props.insert(p.name.to_string(), s);
            if p.required {
                required.push(p.name);
            }
        }
        json!({"type": "object", "properties": props, "required": required})
    }

    /// Description of the MCP tool: summary, discussion, and the examples as arguments.
    pub fn mcp_description(&self) -> String {
        let mut s = format!(
            "{}\n\n{}\n\nEXAMPLES (arguments):\n",
            self.summary, self.discussion
        );
        for e in self.examples {
            s.push_str(&format!("    {}\n", self.example_arguments(e)));
        }
        s.trim_end().to_string()
    }

    /// MCP arguments equivalent to an example of the command (`cube query x --limit 5`
    /// gives `{"cube": "x", "limit": 5}`); `format` is left out.
    pub fn example_arguments(&self, example: &str) -> Value {
        let words = shell_words(example);
        let mut args = Map::new();
        let mut positionals = self
            .params
            .iter()
            .filter(|p| p.kind == ParamKind::Positional);
        let mut current: Option<&Param> = None;
        for w in words.iter().skip(1 + self.path.len()) {
            if let Some(name) = w.strip_prefix("--") {
                current = self.params.iter().find(|p| p.name == name);
                if let Some(p) = current.filter(|p| p.kind == ParamKind::Flag) {
                    args.insert(p.name.to_string(), json!(true));
                    current = None;
                }
                continue;
            }
            let Some(p) = current.or_else(|| positionals.next()) else {
                continue;
            };
            let value = match p.value {
                ValueKind::Integer => w.parse::<u64>().map(Value::from).unwrap_or(json!(w)),
                _ => json!(w),
            };
            if p.multiple {
                let list = args.entry(p.name.to_string()).or_insert_with(|| json!([]));
                if let Some(a) = list.as_array_mut() {
                    a.push(value);
                }
            } else {
                args.insert(p.name.to_string(), value);
                current = None;
            }
        }
        args.remove("format");
        Value::Object(args)
    }

    /// `--help` footer: examples and effects.
    fn after_help(&self) -> String {
        let mut s = String::from("EXAMPLES:\n");
        for e in self.examples {
            s.push_str(&format!("    {e}\n"));
        }
        if !self.effects.is_empty() {
            s.push_str("\nEFFECTS:\n");
            for e in self.effects {
                s.push_str(&format!("    {e}\n"));
            }
        }
        s.trim_end().to_string()
    }
}

fn apply_action(cmd: clap::Command, spec: &ActionSpec) -> clap::Command {
    let mut cmd = cmd
        .about(spec.summary)
        .long_about(format!("{}\n\n{}", spec.summary, spec.discussion))
        .after_help(spec.after_help());
    for p in spec.params {
        let id = p.id();
        let help = p.help;
        // clap checks the format; the `--for` agent also accepts aliases.
        let enum_values = match p.value {
            ValueKind::Enum(v) if p.name == "format" => Some(v),
            _ => None,
        };
        cmd = cmd.mut_arg(id, move |a| {
            let a = a.help(help);
            match enum_values {
                Some(v) => a
                    .value_parser(PossibleValuesParser::new(v.iter().copied()))
                    .ignore_case(true),
                None => a,
            }
        });
    }
    cmd
}

/// Applies summaries, help texts, examples and effects of the description to the clap command.
pub fn apply(mut cmd: clap::Command) -> clap::Command {
    // Global options are listed after each command's own options.
    for (i, g) in GLOBALS.iter().enumerate() {
        let help = g.help;
        cmd = cmd.mut_arg(g.id(), move |a| a.help(help).display_order(1000 + i));
    }
    for spec in ACTIONS {
        cmd = match spec.path {
            [name] => cmd.mut_subcommand(*name, |c| apply_action(c, spec)),
            [parent, name] => cmd.mut_subcommand(*parent, |c| {
                c.mut_subcommand(*name, |c| apply_action(c, spec))
            }),
            _ => cmd,
        };
    }
    cmd
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_input_schema_of_query() {
        let q = find(&["query"]).unwrap();
        assert_eq!(q.mcp_tool_name(), "query");
        let s = q.input_schema();
        assert_eq!(s["required"], json!(["cube"]));
        assert_eq!(s["properties"]["group-by"]["type"], "array");
        assert_eq!(s["properties"]["limit"]["type"], "integer");
        assert_eq!(s["properties"]["format"]["default"], "json");
        assert_eq!(s["properties"]["dev"]["type"], "boolean");
    }

    #[test]
    fn test_skill_install_tool() {
        let a = find(&["skill", "install"]).unwrap();
        assert_eq!(a.mcp_tool_name(), "skill_install");
        assert!(a.destructive);
        let j = a.to_json();
        assert_eq!(j["name"], "skill install");
        assert_eq!(j["input_schema"]["properties"]["for"]["enum"][0], "claude");
    }

    #[test]
    fn test_mcp_tools_are_the_read_actions() {
        let names: Vec<String> = mcp_actions().map(|a| a.mcp_tool_name()).collect();
        assert_eq!(names, ["schema", "query", "sql"]);
        assert!(mcp_actions().all(|a| !a.destructive));
        assert!(find_mcp_tool("feedback").is_none() && find_mcp_tool("clean").is_none());
        assert!(find(&["feedback"])
            .unwrap()
            .to_json()
            .get("mcp_tool_name")
            .is_none());
        assert_eq!(find(&["sql"]).unwrap().to_json()["mcp_tool_name"], "sql");
    }

    #[test]
    fn test_mcp_input_schema_has_no_format_nor_globals() {
        let s = find(&["query"]).unwrap().mcp_input_schema();
        let props = s["properties"].as_object().unwrap();
        for gone in ["format", "dev", "tst", "service"] {
            assert!(!props.contains_key(gone), "{gone}");
        }
        assert_eq!(s["required"], json!(["cube"]));
        assert_eq!(props["filter"]["type"], "array");
        assert!(props["cube"].get("x-positional").is_none());
    }

    #[test]
    fn test_example_arguments() {
        let q = find(&["query"]).unwrap();
        assert_eq!(
            q.example_arguments(q.examples[2]),
            json!({"cube": "etudiants", "measure": ["etudiants"],
                   "filter": ["semestre=2025A", "faculte=FBM", "faculte=SSP"],
                   "group-by": ["niveau_rg"]})
        );
        assert_eq!(q.example_arguments(q.examples[3])["limit"], 5);
        assert!(q.example_arguments(q.examples[3]).get("format").is_none());
        let s = find(&["schema"]).unwrap();
        assert_eq!(
            s.example_arguments(s.examples[1]),
            json!({"search": "réussite|cohorte"})
        );
        assert_eq!(
            s.example_arguments(s.examples[3]),
            json!({"cube": "etudiants", "dimension": "semestre"})
        );
        let sql = find(&["sql"]).unwrap();
        assert_eq!(
            sql.example_arguments(sql.examples[1]),
            json!({"sql": "SELECT * FROM etu.etu_inscriptions_head_edge_union LIMIT 5"})
        );
        assert!(sql.mcp_description().contains("EXAMPLES (arguments):"));
    }

    #[test]
    fn test_formats_put_default_first() {
        assert_eq!(formats(find(&["skill", "show"]).unwrap()), ["text", "json"]);
        assert_eq!(
            formats(find(&["query"]).unwrap()),
            ["json", "table", "csv", "text"]
        );
    }

    #[test]
    fn test_every_action_has_examples_starting_with_its_path() {
        for a in ACTIONS {
            assert!(!a.examples.is_empty(), "{:?}", a.path);
            let head = format!("cube {}", a.path.join(" "));
            assert!(
                a.examples
                    .iter()
                    .all(|e| e.starts_with(&head) || e.contains(&format!("| {head}"))),
                "{:?}",
                a.path
            );
        }
    }
}
