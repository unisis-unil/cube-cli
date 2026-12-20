mod commands;
mod error;
mod formatter;
mod line;
mod mcp;
mod output;
mod service;
mod skill;
mod spec;
mod version;

use chrono::Local;
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use serde_json::{json, Value};
use std::process::ExitCode;

use line::Line;
use output::{Format, Outcome};
use service::Target;

const ABOUT: &str =
    "Data cubes of the University of Lausanne (UNISIS S3): students, staff, finance, research";

const LONG_ABOUT: &str = "\
cube: data cubes of the University of Lausanne (UNISIS S3, Statistiques en Self-Service),
read from the UNISIS DuckLake lake through the 'semantic' HTTP service.

MESSAGE FOR LLM / AI AGENTS
    Start with 'cube schema': the catalogue, then the level 1 of a cube, which gives its
    pitfalls, its required filters and examples to copy. 'cube skill show'
    prints the skill: when to use cube, and its rules. --help is a syntax reminder.
    'cube mcp serve' serves schema, query and sql as MCP tools.

AUTHENTICATION:
    Token: CUBE_SERVICE_TOKEN, else 'gcloud auth print-identity-token'
    (run 'gcloud auth login' with your UNIL account first). The gcloud token is
    kept in ~/.unisis-cube/identity-token (mode 600) until 5 minutes before it expires.";

/// Help texts (summaries, options, examples, effects) come from `spec::ACTIONS`.
#[derive(Parser)]
#[command(name = "cube", version, about = ABOUT, long_about = LONG_ABOUT)]
struct Cli {
    #[arg(long, global = true, conflicts_with = "tst")]
    dev: bool,

    #[arg(long, global = true)]
    tst: bool,

    #[arg(long, global = true, value_name = "URL")]
    service: Option<String>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    Schema {
        cube: Option<String>,
        dimension: Option<String>,
        #[arg(long, value_name = "PATTERN")]
        search: Option<String>,
        // Hidden: description of every action, for a future MCP server.
        #[arg(long, hide = true)]
        actions: bool,
        #[arg(long, value_name = "FMT")]
        format: Option<String>,
    },
    Query {
        cube: String,
        #[arg(long, num_args = 1.., value_name = "MEASURE")]
        measure: Vec<String>,
        #[arg(long, num_args = 1.., value_name = "SEGMENT")]
        segment: Vec<String>,
        #[arg(long, num_args = 1.., value_name = "DIM=VAL")]
        filter: Vec<String>,
        #[arg(long, num_args = 1.., value_name = "DIM=VAL")]
        exclude: Vec<String>,
        #[arg(long, num_args = 1.., value_name = "DIM")]
        group_by: Vec<String>,
        #[arg(long, num_args = 1.., value_name = "SPEC")]
        arrange: Vec<String>,
        #[arg(long, value_name = "N")]
        limit: Option<usize>,
        #[arg(long, value_name = "FMT")]
        format: Option<String>,
    },
    Sql {
        // A cube name (ignored) may precede the SQL.
        #[arg(value_name = "SQL", num_args = 1..=2, required = true)]
        sql: Vec<String>,
        #[arg(long, value_name = "FMT")]
        format: Option<String>,
    },
    Feedback {
        message: Option<String>,
        #[arg(long, value_name = "FMT")]
        format: Option<String>,
    },
    Clean {
        #[arg(long, short = 'y')]
        yes: bool,
        #[arg(long, value_name = "FMT")]
        format: Option<String>,
    },
    #[command(about = "Show or install the cube skill for an agent")]
    Skill {
        #[command(subcommand)]
        action: SkillAction,
    },
    #[command(about = "Serve cube to agents over MCP (Model Context Protocol)")]
    Mcp {
        #[command(subcommand)]
        action: McpAction,
    },
}

#[derive(Subcommand)]
enum McpAction {
    Serve,
}

#[derive(Subcommand)]
enum SkillAction {
    Show {
        #[arg(long, value_name = "FMT")]
        format: Option<String>,
    },
    Install {
        #[arg(long = "for", id = "for", value_name = "AGENT")]
        agent: String,
        #[arg(long, value_name = "FMT")]
        format: Option<String>,
    },
}

/// clap command, with the `spec` texts applied and the table of lines as help footer.
fn cli_command() -> clap::Command {
    spec::apply(Cli::command()).after_help(line::help())
}

impl Commands {
    /// Path of the action in `spec::ACTIONS`, and requested format.
    fn path_and_format(&self) -> (&'static [&'static str], Option<&str>) {
        match self {
            Commands::Schema { format, .. } => (&["schema"], format.as_deref()),
            Commands::Query { format, .. } => (&["query"], format.as_deref()),
            Commands::Sql { format, .. } => (&["sql"], format.as_deref()),
            Commands::Feedback { format, .. } => (&["feedback"], format.as_deref()),
            Commands::Clean { format, .. } => (&["clean"], format.as_deref()),
            Commands::Skill {
                action: SkillAction::Show { format },
            } => (&["skill", "show"], format.as_deref()),
            Commands::Skill {
                action: SkillAction::Install { format, .. },
            } => (&["skill", "install"], format.as_deref()),
            Commands::Mcp {
                action: McpAction::Serve,
            } => (&["mcp", "serve"], None),
        }
    }

    fn uses_service(&self) -> bool {
        matches!(
            self,
            Commands::Schema { .. } | Commands::Query { .. } | Commands::Sql { .. }
        )
    }
}

/// Action on the `semantic` service (schema, query, sql).
fn run_data(target: &Target, command: Commands) -> anyhow::Result<Outcome> {
    let svc = service::Service::connect(target)?;
    match command {
        Commands::Schema {
            cube,
            dimension,
            search,
            ..
        } => service::schema::run(
            &svc,
            cube.as_deref(),
            dimension.as_deref(),
            search.as_deref(),
        ),
        Commands::Query {
            cube,
            measure,
            segment,
            filter,
            exclude,
            group_by,
            arrange,
            limit,
            ..
        } => service::query::run(
            &svc,
            &service::query::QueryOptions {
                cube: &cube,
                measures: &measure,
                group_by: &group_by,
                filter: &filter,
                exclude: &exclude,
                segments: &segment,
                arrange: &arrange,
                limit,
            },
        ),
        Commands::Sql { sql, .. } => match sql.as_slice() {
            [cube, q] => service::run_sql(&svc, Some(cube), q),
            [q, ..] => service::run_sql(&svc, None, q),
            [] => unreachable!("clap requires the SQL"),
        },
        _ => unreachable!("run_data only handles schema, query and sql"),
    }
}

fn run(cli: Cli, command: Commands) -> anyhow::Result<(Outcome, Format)> {
    let (path, raw_format) = command.path_and_format();
    let action = spec::find(path).expect("every command is in spec::ACTIONS");
    let format = Format::resolve(raw_format, &spec::formats(action))?;
    let line = Line::from_flags(cli.dev, cli.tst);
    let outcome = match command {
        Commands::Feedback { message, .. } => commands::feedback::run(message.as_deref(), line)?,
        Commands::Clean { yes, .. } => commands::clean::run(yes)?,
        Commands::Schema { actions: true, .. } => Outcome::json(spec::catalog()),
        Commands::Skill { action } => match action {
            SkillAction::Show { .. } => skill::show(),
            SkillAction::Install { agent, .. } => skill::install(&agent)?,
        },
        Commands::Mcp { .. } => unreachable!("main serves MCP before run"),
        cmd => {
            let target = Target::resolve(line, cli.service.as_deref());
            if let Some(warning) = target.ignored_line_flag() {
                eprintln!("{warning}");
            }
            run_data(&target, cmd)?
        }
    };
    Ok((outcome, format))
}

/// Argument parsing error: JSON envelope with clap's message and an example
/// of the targeted action. Help and version stay plain text.
fn usage_error(e: clap::Error) -> ExitCode {
    use clap::error::ErrorKind;
    if matches!(
        e.kind(),
        ErrorKind::DisplayHelp
            | ErrorKind::DisplayVersion
            | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
    ) {
        e.exit();
    }
    let args: Vec<String> = std::env::args().skip(1).collect();
    println!("{}", usage_envelope(&e, &args));
    ExitCode::from(2)
}

/// Envelope of an argument parsing error, with an example of the targeted action.
fn usage_envelope(e: &clap::Error, args: &[String]) -> Value {
    let mut message = e.render().to_string().trim().to_string();
    let words: Vec<&str> = args
        .iter()
        .map(String::as_str)
        .filter(|a| !a.starts_with('-'))
        .collect();
    let example = words
        .windows(2)
        .find_map(|w| spec::first_example(&[w[0], w[1]]))
        .or_else(|| words.iter().find_map(|w| spec::first_example(&[w])));
    if let Some(ex) = example {
        message.push_str(&format!("\nExample: {ex}"));
    }
    json!({"ok": false, "error": {"code": 1, "kind": "user_error", "message": message}})
}

/// Runs a command from its arguments (program name excluded) and returns its JSON
/// envelope: the path of an MCP tool call, through the CLI's parsing and dispatch.
fn run_args(args: &[String]) -> Value {
    let argv = std::iter::once("cube".to_string()).chain(args.iter().cloned());
    let parsed = cli_command()
        .try_get_matches_from(argv)
        .and_then(|m| Cli::from_arg_matches(&m));
    let mut cli = match parsed {
        Ok(cli) => cli,
        Err(e) => return usage_envelope(&e, args),
    };
    let Some(command) = cli.command.take() else {
        return json!({"ok": false, "error": {"code": 1, "kind": "user_error", "message": "No command."}});
    };
    match run(cli, command) {
        Ok((outcome, _)) => json!({"ok": true, "result": outcome.result}),
        Err(e) => error::envelope(&e),
    }
}

/// `cube mcp serve`: the global options of the invocation hold for the whole session.
fn serve_mcp(cli: &Cli) -> ExitCode {
    let mut globals = Vec::new();
    if cli.dev {
        globals.push("--dev".to_string());
    }
    if cli.tst {
        globals.push("--tst".to_string());
    }
    if let Some(url) = &cli.service {
        globals.push(format!("--service={url}"));
    }
    let target = Target::resolve(Line::from_flags(cli.dev, cli.tst), cli.service.as_deref());
    if let Some(warning) = target.ignored_line_flag() {
        eprintln!("{warning}");
    }
    let session = mcp::Session {
        globals,
        service: target.label(),
        runner: run_args,
    };
    match mcp::serve(session) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("cube mcp: {e}");
            ExitCode::FAILURE
        }
    }
}

fn main() -> ExitCode {
    let matches = match cli_command().try_get_matches() {
        Ok(m) => m,
        Err(e) => return usage_error(e),
    };
    let mut cli = match Cli::from_arg_matches(&matches) {
        Ok(cli) => cli,
        Err(e) => return usage_error(e),
    };

    let Some(command) = cli.command.take() else {
        // No command: print help, like `cube --help`.
        cli_command().print_long_help().ok();
        println!();
        return ExitCode::SUCCESS;
    };
    if matches!(command, Commands::Mcp { .. }) {
        return serve_mcp(&cli);
    }
    let is_data_command = command.uses_service();

    match run(cli, command) {
        Ok((outcome, format)) => {
            if let Err(e) = output::print(&outcome, format) {
                println!("{}", error::envelope(&e));
                return ExitCode::FAILURE;
            }
            // Current date and time, as temporal context for LLM agents.
            if is_data_command {
                let now = Local::now();
                eprintln!(
                    "cube: today is {} ({}), {} UTC{}",
                    now.format("%Y-%m-%d"),
                    now.format("%A"),
                    now.format("%H:%M"),
                    now.format("%:z"),
                );
            }
            version::check_for_new_version();
            ExitCode::SUCCESS
        }
        Err(e) => {
            println!("{}", error::envelope(&e));
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clap_command_is_consistent() {
        cli_command().debug_assert();
    }

    /// Every visible option of an action is in its description, and vice versa.
    #[test]
    fn test_spec_matches_clap_arguments() {
        let root = cli_command();
        for action in spec::ACTIONS {
            let mut cmd = &root;
            for p in action.path {
                cmd = cmd.find_subcommand(p).expect("command of the spec");
            }
            let mut clap_ids: Vec<String> = cmd
                .get_arguments()
                .filter(|a| !a.is_hide_set() && !a.is_global_set())
                .map(|a| a.get_id().to_string())
                .filter(|id| id != "help" && id != "version")
                .collect();
            let mut spec_ids: Vec<String> = action.params.iter().map(|p| p.id()).collect();
            clap_ids.sort();
            spec_ids.sort();
            assert_eq!(clap_ids, spec_ids, "{:?}", action.path);
        }
    }
}
