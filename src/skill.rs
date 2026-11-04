//! Embedded skill (`cube-skill/SKILL.md`): `cube skill show` and `cube skill install --for`.

use anyhow::Result;
use serde_json::json;
use std::path::{Path, PathBuf};

use crate::error::CubeError;
use crate::output::Outcome;
use crate::spec::SKILL_AGENTS;

/// Full SKILL.md (frontmatter and hinge), same version as the binary.
pub const MARKDOWN: &str = include_str!("../cube-skill/SKILL.md");
pub const NAME: &str = "cube";

/// Skill directory under the user's HOME, for a canonical agent.
fn directory(agent: &str) -> &'static [&'static str] {
    match agent {
        "claude" => &[".claude", "skills", NAME],
        "cursor" => &[".cursor", "skills", NAME],
        "cline" => &[".cline", "skills", NAME],
        "codex" => &[".codex", "skills", NAME],
        "gemini" => &[".gemini", "skills", NAME],
        "windsurf" => &[".windsurf", "skills", NAME],
        "copilot" => &[".copilot", "skills", NAME],
        _ => &[".pi", "agent", "skills", NAME],
    }
}

/// Canonical agent; usual aliases are accepted without being published.
pub fn parse_agent(raw: &str) -> Result<&'static str> {
    let k = raw.trim().to_lowercase();
    let canonical = match k.as_str() {
        "claude-code" | "claudecode" | "claude code" => "claude",
        "codex-cli" => "codex",
        "gemini-cli" => "gemini",
        "github-copilot" | "github" => "copilot",
        other => other,
    };
    SKILL_AGENTS
        .iter()
        .find(|a| **a == canonical)
        .copied()
        .ok_or_else(|| {
            CubeError::user(format!(
                "Unknown agent '{raw}'. --for accepts {}. Example: cube skill install --for claude",
                SKILL_AGENTS.join(", ")
            ))
        })
}

pub fn destination(home: &Path, agent: &str) -> PathBuf {
    let mut p = home.to_path_buf();
    for c in directory(agent) {
        p.push(c);
    }
    p.join("SKILL.md")
}

/// Skill without its frontmatter.
pub fn body() -> &'static str {
    MARKDOWN
        .strip_prefix("---\n")
        .and_then(|rest| rest.split_once("\n---\n"))
        .map_or(MARKDOWN, |(_, body)| body.trim_start())
}

/// Instructions of the MCP server (`initialize`): the tools, how the skill's commands
/// map onto them, then the skill. `service` names the line and URL of the session.
pub fn mcp_instructions(service: &str) -> String {
    let tools: String = crate::spec::mcp_actions()
        .map(|a| {
            let args: Vec<String> = a
                .mcp_params()
                .map(|p| match p.required {
                    true => p.name.to_string(),
                    false => format!("{}?", p.name),
                })
                .collect();
            format!(
                "- {} {{{}}}: {} (`cube {}`).\n",
                a.mcp_tool_name(),
                args.join(", "),
                a.summary,
                a.path.join(" ")
            )
        })
        .collect();
    format!(
        "\
cube serves the data cubes of the University of Lausanne (UNISIS S3), read from the
service {service}, through read-only tools:
{tools}
The skill below speaks of the commands. Commands quoted in results (examples of level 1,
corrected commands of errors) translate one to one: each --option is the argument of the
same name, a list option takes an array, and the input schema of each tool replaces
--help. A result is the JSON envelope of the command; an error has isError and gives the
corrected command.

{}",
        body()
    )
}

pub fn show() -> Outcome {
    Outcome {
        result: json!({"name": NAME, "version": env!("CARGO_PKG_VERSION"), "markdown": MARKDOWN}),
        table: None,
        text: Some(MARKDOWN.to_string()),
        notes: Vec::new(),
    }
}

pub fn install(raw_agent: &str) -> Result<Outcome> {
    let agent = parse_agent(raw_agent)?;
    let home =
        dirs::home_dir().ok_or_else(|| CubeError::user("HOME directory not found: set HOME."))?;
    let path = destination(&home, agent);
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)
            .map_err(|e| CubeError::user(format!("Cannot create {}: {e}", dir.display())))?;
    }
    std::fs::write(&path, MARKDOWN)
        .map_err(|e| CubeError::user(format!("Cannot write {}: {e}", path.display())))?;
    let path = path.display().to_string();
    Ok(Outcome {
        text: Some(format!("Installed the cube skill for {agent} at {path}")),
        result: json!({"agent": agent, "path": path, "version": env!("CARGO_PKG_VERSION")}),
        table: None,
        notes: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_skill_version_matches_binary() {
        let line = format!("version: \"{}\"", env!("CARGO_PKG_VERSION"));
        assert!(MARKDOWN.contains(&line), "SKILL.md doit porter {line}");
    }

    #[test]
    fn test_skill_is_a_short_hinge() {
        assert!(MARKDOWN.starts_with("---\nname: cube\n"));
        assert!(MARKDOWN.lines().count() <= 50);
        assert!(MARKDOWN.contains("`cube schema`") && MARKDOWN.contains("--help"));
        assert!(MARKDOWN.contains("demander cette valeur"));
        assert!(!MARKDOWN.contains("--measure") && !MARKDOWN.contains("--filter"));
        assert!(!MARKDOWN.contains("detail"));
        let description: String = MARKDOWN
            .split("description: >")
            .nth(1)
            .unwrap()
            .split("user-invocable")
            .next()
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(description.len() <= 1024);
    }

    #[test]
    fn test_mcp_instructions_carry_the_skill_body() {
        let i = mcp_instructions("line PROD, https://x");
        assert!(i.contains("line PROD, https://x"));
        assert!(i.contains("# cube") && i.contains("demander cette valeur"));
        assert!(!i.contains("user-invocable"));
        assert!(body().starts_with("# cube"));
    }

    #[test]
    fn test_parse_agent_aliases() {
        assert_eq!(parse_agent("Claude-Code").unwrap(), "claude");
        assert_eq!(parse_agent("codex").unwrap(), "codex");
        let e = parse_agent("vim").unwrap_err();
        assert!(e.to_string().contains("--for accepts claude, cursor"));
    }

    #[test]
    fn test_destination() {
        let home = Path::new("/h");
        assert_eq!(
            destination(home, "claude"),
            Path::new("/h/.claude/skills/cube/SKILL.md")
        );
        assert_eq!(
            destination(home, "pi"),
            Path::new("/h/.pi/agent/skills/cube/SKILL.md")
        );
    }
}
