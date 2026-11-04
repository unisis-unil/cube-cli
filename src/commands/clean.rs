use anyhow::{Context, Result};
use console::style;
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::error::CubeError;
use crate::output::Outcome;
use serde_json::json;

/// Caches of cube 1.x, which kept the SQLite cubes in plain text.
const LEGACY_CACHES: [&str; 3] = ["cache", "cache-dev", "cache-tst"];

/// Run the `cube clean` command — removes the SQLite caches left by cube 1.x.
pub fn run(yes: bool) -> Result<Outcome> {
    let home =
        dirs::home_dir().ok_or_else(|| CubeError::user("HOME directory not found: set HOME."))?;
    let root = home.join(".unisis-cube");
    let caches: Vec<PathBuf> = LEGACY_CACHES
        .iter()
        .map(|d| root.join(d))
        .filter(|p| p.exists())
        .collect();

    if caches.is_empty() {
        eprintln!("No cube 1.x cache in {}, nothing to clean.", root.display());
        return Ok(text_outcome(json!({"removed": []}), "Nothing to clean."));
    }

    for cache in &caches {
        let (file_count, total_size) = cache_stats(cache);
        eprintln!(
            "Cache to delete: {} ({} file{}, {})",
            cache.display(),
            file_count,
            if file_count > 1 { "s" } else { "" },
            format_size(total_size)
        );
    }

    if !yes {
        eprint!("Confirm deletion? [y/N] ");
        std::io::stderr().flush().ok();
        let mut input = String::new();
        std::io::stdin().read_line(&mut input)?;
        let answer = input.trim().to_lowercase();
        if answer != "y" && answer != "yes" && answer != "o" && answer != "oui" {
            eprintln!("Cancelled.");
            return Ok(text_outcome(
                json!({"removed": [], "cancelled": true}),
                "Cancelled.",
            ));
        }
    }

    for cache in &caches {
        std::fs::remove_dir_all(cache)
            .with_context(|| format!("Cannot delete {}", cache.display()))?;
        eprintln!(
            "{} Deleted cache: {}",
            style("✓").green().bold(),
            cache.display()
        );
    }
    let removed: Vec<String> = caches.iter().map(|c| c.display().to_string()).collect();
    let text = format!("Deleted: {}", removed.join(", "));
    Ok(text_outcome(json!({ "removed": removed }), &text))
}

fn text_outcome(result: serde_json::Value, text: &str) -> Outcome {
    Outcome {
        result,
        table: None,
        text: Some(text.to_string()),
        notes: Vec::new(),
    }
}

fn cache_stats(cache: &Path) -> (usize, u64) {
    let mut count = 0usize;
    let mut total = 0u64;
    if let Ok(entries) = std::fs::read_dir(cache) {
        for entry in entries.flatten() {
            if let Ok(meta) = entry.metadata() {
                if meta.is_file() {
                    count += 1;
                    total += meta.len();
                }
            }
        }
    }
    (count, total)
}

fn format_size(bytes: u64) -> String {
    if bytes < 1024 {
        format!("{bytes} B")
    } else if bytes < 1024 * 1024 {
        format!("{:.0} KB", bytes as f64 / 1024.0)
    } else if bytes < 1024 * 1024 * 1024 {
        format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
    } else {
        format!("{:.2} GB", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
    }
}
