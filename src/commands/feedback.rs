use anyhow::{bail, Context, Result};
use reqwest::blocking::Client;
use serde::Deserialize;
use std::io::{IsTerminal, Read};
use std::process::Command;

use crate::error::{CubeError, Kind};
use crate::line::Line;
use crate::output::Outcome;
use serde_json::json;

const GCS_API: &str = "https://storage.googleapis.com/storage/v1";
const MAILGUN_KEY_OBJECT: &str = "mailgun-key.json";
const MAILGUN_ENDPOINT: &str = "https://api.eu.mailgun.net/v3/mailgun.unisis.ch/messages";
const RECIPIENT: &str = "unisis@unil.ch";

#[derive(Deserialize)]
struct MailgunKey {
    api_key: String,
}

#[derive(Deserialize)]
struct GoogleUserInfo {
    email: String,
}

/// GCP access token of the application default credentials (ADC).
fn get_access_token() -> Result<String> {
    let output = Command::new("gcloud")
        .args(["auth", "application-default", "print-access-token"])
        .stderr(std::process::Stdio::piped())
        .output()
        .map_err(|_| {
            CubeError::coded(
                401,
                Kind::AuthError,
                "gcloud not found. Install the Google Cloud SDK and run \
                 'gcloud auth application-default login'.",
            )
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(CubeError::coded(
            401,
            Kind::AuthError,
            format!(
                "Cannot get an access token. Run \
                 'gcloud auth application-default login'. {}",
                stderr.trim()
            ),
        ));
    }

    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// Fetch user email from Google userinfo endpoint.
fn get_user_email(token: &str) -> Result<String> {
    let client = Client::new();
    let resp = client
        .get("https://www.googleapis.com/oauth2/v3/userinfo")
        .bearer_auth(token)
        .send()
        .context("Cannot reach the Google userinfo API")?;

    if !resp.status().is_success() {
        bail!(
            "Cannot get the user information (HTTP {}). \
             Run 'gcloud auth application-default login'.",
            resp.status()
        );
    }

    let info: GoogleUserInfo = resp.json().context("Invalid userinfo response")?;

    Ok(info.email)
}

/// Fetch the Mailgun API key from GCS bucket.
fn fetch_mailgun_key(bucket: &str, token: &str) -> Result<String> {
    let client = Client::new();
    let encoded = urlencoding::encode(MAILGUN_KEY_OBJECT);
    let url = format!("{GCS_API}/b/{bucket}/o/{encoded}?alt=media");

    let resp = client.get(&url).bearer_auth(token).send()?;

    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        bail!(
            "Mailgun configuration not found in gs://{bucket}/{MAILGUN_KEY_OBJECT}. \
             Contact the UNISIS team."
        );
    }

    let key: MailgunKey = resp
        .error_for_status()?
        .json()
        .context("Invalid format for mailgun-key.json")?;

    Ok(key.api_key)
}

/// Send feedback email via Mailgun.
fn send_mailgun(api_key: &str, from: &str, subject: &str, body: &str) -> Result<()> {
    let client = Client::new();
    let resp = client
        .post(MAILGUN_ENDPOINT)
        .basic_auth("api", Some(api_key))
        .form(&[
            ("from", from),
            ("to", RECIPIENT),
            ("subject", subject),
            ("text", body),
        ])
        .send()
        .context("Cannot reach the Mailgun API")?;

    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().unwrap_or_default();
        bail!("Mailgun error (HTTP {status}): {text}");
    }

    Ok(())
}

/// Collect the feedback message from argument, stdin, or interactive prompt.
fn collect_message(message: Option<&str>) -> Result<String> {
    if let Some(msg) = message {
        return Ok(msg.to_string());
    }

    let stdin = std::io::stdin();
    if !stdin.is_terminal() {
        // Read from pipe
        let mut buf = String::new();
        stdin.lock().read_to_string(&mut buf)?;
        let trimmed = buf.trim().to_string();
        if trimmed.is_empty() {
            return Err(CubeError::user(
                "Empty message. Example: cube feedback \"The query command is very handy!\"",
            ));
        }
        return Ok(trimmed);
    }

    Err(CubeError::user(
        "No message. Example: cube feedback \"Your message\", or \
         echo \"Your message\" | cube feedback",
    ))
}

/// Run the `cube feedback` command.
pub fn run(message: Option<&str>, line: Line) -> Result<Outcome> {
    let body = collect_message(message)?;

    // 1. Authenticate via GCP
    eprintln!("Checking GCP authentication...");
    let token = get_access_token()?;

    // 2. Get user identity
    let email = get_user_email(&token)?;
    eprintln!("Authenticated as {email}");

    // 3. Fetch Mailgun API key from GCS
    let bucket = line.bucket();
    let api_key = fetch_mailgun_key(bucket, &token)?;

    // 4. Send feedback
    let version = env!("CARGO_PKG_VERSION");
    let subject = format!("[cube-cli v{version}] Feedback from {email}");
    let full_body = format!("From: {email}\nVersion: cube-cli v{version}\n\n{body}");

    eprintln!("Sending feedback...");
    send_mailgun(&api_key, &email, &subject, &full_body)?;

    eprintln!("Feedback sent to {RECIPIENT}. Thank you!");
    Ok(Outcome {
        result: json!({"sent_to": RECIPIENT, "from": email}),
        table: None,
        text: Some(format!("Feedback sent to {RECIPIENT}. Thank you!")),
        notes: Vec::new(),
    })
}
