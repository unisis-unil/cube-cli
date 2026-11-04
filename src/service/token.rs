//! On-disk cache of the Google identity token that gcloud prints.
//!
//! The token stays in `~/.unisis-cube/identity-token` (mode 600) and is used again while
//! more than `MARGIN` seconds remain before the `exp` claim of the JWT. A token without a
//! readable `exp` is never cached.

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

const FILE: &str = "identity-token";
const MARGIN: i64 = 300;

fn path() -> Option<PathBuf> {
    Some(dirs::home_dir()?.join(".unisis-cube").join(FILE))
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Cached token, if it is still valid for more than `MARGIN` seconds.
pub fn read() -> Option<String> {
    read_from(&path()?, now())
}

fn read_from(path: &Path, now: i64) -> Option<String> {
    let token = std::fs::read_to_string(path).ok()?.trim().to_string();
    (expiry(&token)? - now > MARGIN).then_some(token)
}

/// Keeps the token for the next runs. Failures are ignored: the cache is optional.
pub fn write(token: &str) {
    if let Some(p) = path() {
        write_to(&p, token, now());
    }
}

fn write_to(path: &Path, token: &str, now: i64) {
    if expiry(token).is_none_or(|exp| exp - now <= MARGIN) {
        return;
    }
    let Some(dir) = path.parent() else { return };
    if std::fs::create_dir_all(dir).is_err() {
        return;
    }
    let tmp = dir.join(format!("{FILE}.{}", std::process::id()));
    if private_write(&tmp, token).is_ok() {
        if std::fs::rename(&tmp, path).is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
    } else {
        let _ = std::fs::remove_file(&tmp);
    }
}

#[cfg(unix)]
fn private_write(path: &Path, token: &str) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    f.write_all(token.as_bytes())
}

#[cfg(not(unix))]
fn private_write(path: &Path, token: &str) -> std::io::Result<()> {
    std::fs::write(path, token)
}

/// Removes the cached token, after the service refused it.
pub fn clear() {
    if let Some(p) = path() {
        let _ = std::fs::remove_file(p);
    }
}

/// `exp` claim of a JWT, in seconds since the epoch.
fn expiry(token: &str) -> Option<i64> {
    let payload = token.split('.').nth(1)?;
    let claims: Value = serde_json::from_slice(&base64url(payload)?).ok()?;
    claims.get("exp")?.as_i64()
}

fn base64url(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let (mut acc, mut bits) = (0u32, 0u32);
    for c in s.trim_end_matches('=').bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'-' | b'+' => 62,
            b'_' | b'/' => 63,
            _ => return None,
        } as u32;
        acc = (acc << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    Some(out)
}

#[cfg(test)]
pub(crate) fn jwt(exp: i64) -> String {
    let enc = |b: &[u8]| -> String {
        const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let mut s = String::new();
        for ch in b.chunks(3) {
            let n = ch.iter().fold(0u32, |a, &x| (a << 8) | x as u32) << (8 * (3 - ch.len()));
            for i in 0..=ch.len() {
                s.push(A[((n >> (18 - 6 * i)) & 63) as usize] as char);
            }
        }
        s
    };
    format!(
        "{}.{}.sig",
        enc(br#"{"alg":"RS256"}"#),
        enc(format!(r#"{{"exp":{exp}}}"#).as_bytes())
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_expiry_of_jwt() {
        assert_eq!(expiry(&jwt(1_900_000_000)), Some(1_900_000_000));
        assert_eq!(expiry("not-a-jwt"), None);
        assert_eq!(expiry("a.!!.c"), None);
    }

    #[test]
    fn test_cache_round_trip_and_margin() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("sub").join(FILE);
        let t = jwt(10_000);
        write_to(&p, &t, 1_000);
        assert_eq!(read_from(&p, 1_000).as_deref(), Some(t.as_str()));
        assert_eq!(read_from(&p, 10_000 - MARGIN), None);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&p).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn test_token_without_exp_is_not_cached() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join(FILE);
        write_to(&p, "tok-123", 1_000);
        assert!(!p.exists());
        write_to(&p, &jwt(1_100), 1_000);
        assert!(!p.exists());
    }
}
