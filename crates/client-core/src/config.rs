//! Persistent client settings (currently the signaling server address).
//!
//! Stored as JSON so the address configured in the UI is remembered on the
//! next launch. Windows uses `%APPDATA%\udp-punch\config.json`; other systems
//! fall back to `~/.config/udp-punch/config.json`. `UDP_PUNCH_CONFIG_DIR` can
//! override the directory (handy for portable installs and tests).

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::i18n::{self, Lang};

pub const DEFAULT_SERVER_URL: &str = "ws://127.0.0.1:9700/ws";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedConfig {
    #[serde(default = "default_server_url")]
    pub server_url: String,
    /// Directory chosen in the UI for received files. `None` means the
    /// default (`<cwd>/received`) or the `--download-dir` argument.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_dir: Option<PathBuf>,
    /// UI language chosen in the client. `None` keeps the default (Chinese).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<Lang>,
}

impl Default for PersistedConfig {
    fn default() -> Self {
        Self {
            server_url: default_server_url(),
            download_dir: None,
            language: None,
        }
    }
}

fn default_server_url() -> String {
    DEFAULT_SERVER_URL.to_string()
}

/// Directory holding `config.json`.
pub fn config_dir() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("UDP_PUNCH_CONFIG_DIR") {
        if !dir.is_empty() {
            return Some(PathBuf::from(dir));
        }
    }
    #[cfg(windows)]
    if let Some(appdata) = std::env::var_os("APPDATA") {
        if !appdata.is_empty() {
            return Some(PathBuf::from(appdata).join("udp-punch"));
        }
    }
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .filter(|home| !home.is_empty())
        .map(|home| PathBuf::from(home).join(".config").join("udp-punch"))
}

pub fn config_path() -> Option<PathBuf> {
    config_dir().map(|dir| dir.join("config.json"))
}

/// Load the saved configuration. Missing or corrupt files yield defaults so a
/// bad config can never prevent the client from starting.
pub fn load() -> PersistedConfig {
    match config_path() {
        Some(path) => load_from(&path).unwrap_or_default(),
        None => PersistedConfig::default(),
    }
}

/// Save the configuration, creating the directory if needed. Returns the path written.
pub fn save(cfg: &PersistedConfig) -> io::Result<PathBuf> {
    let path = config_path().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            i18n::tr(
                "无法确定配置目录（APPDATA/HOME 均未设置）",
                "Cannot determine config directory (APPDATA/HOME not set)",
            ),
        )
    })?;
    save_to(&path, cfg)?;
    Ok(path)
}

fn load_from(path: &Path) -> Option<PersistedConfig> {
    let text = fs::read_to_string(path).ok()?;
    let mut cfg: PersistedConfig = serde_json::from_str(&text).ok()?;
    cfg.server_url = normalize_server_url(&cfg.server_url).ok()?;
    Some(cfg)
}

fn save_to(path: &Path, cfg: &PersistedConfig) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(cfg)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    // Write-then-rename keeps the old file intact if writing fails midway.
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, &json)?;
    if fs::rename(&tmp, path).is_err() {
        // Windows can refuse to replace an existing file; fall back to a direct write.
        let _ = fs::remove_file(&tmp);
        fs::write(path, &json)?;
    }
    Ok(())
}

/// Check `host`, `host:port`, `[v6]` or `[v6]:port`.
fn valid_authority(authority: &str) -> bool {
    if authority.is_empty() {
        return false;
    }
    let (host, port_part) = if let Some(stripped) = authority.strip_prefix('[') {
        let Some(end) = stripped.find(']') else { return false };
        let host = &stripped[..end];
        let rest = &stripped[end + 1..];
        let port = if rest.is_empty() {
            None
        } else if let Some(p) = rest.strip_prefix(':') {
            Some(p)
        } else {
            return false;
        };
        if host.is_empty()
            || !host
                .chars()
                .all(|c| c.is_ascii_hexdigit() || c == ':' || c == '.')
        {
            return false;
        }
        (host, port)
    } else {
        if authority.matches(':').count() > 1 {
            return false;
        }
        match authority.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        }
    };
    if host.is_empty()
        || !host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        || !host.chars().any(|c| c.is_ascii_alphanumeric())
    {
        return false;
    }
    if let Some(port) = port_part {
        if port.is_empty() || !port.chars().all(|c| c.is_ascii_digit()) {
            return false;
        }
        match port.parse::<u32>() {
            Ok(p) if (1..=65535).contains(&p) => {}
            _ => return false,
        }
    }
    true
}

/// Normalize a user-entered signaling address.
///
/// * `host:port` becomes `ws://host:port/ws`
/// * `http://` / `https://` map to `ws://` / `wss://`
/// * an empty path or `/` becomes `/ws` (the server's WebSocket route)
pub fn normalize_server_url(input: &str) -> Result<String, String> {
    let raw = input.trim();
    if raw.is_empty() {
        return Err(i18n::tr(
            "请填写信令服务器地址",
            "Please enter the signaling server address",
        )
        .into());
    }
    if raw.chars().any(|c| c.is_whitespace()) {
        return Err(i18n::tr(
            "服务器地址不能包含空格",
            "The server address must not contain spaces",
        )
        .into());
    }
    let lower = raw.to_ascii_lowercase();
    let (scheme, rest) = if lower.starts_with("wss://") {
        ("wss", &raw[6..])
    } else if lower.starts_with("ws://") {
        ("ws", &raw[5..])
    } else if lower.starts_with("https://") {
        ("wss", &raw[8..])
    } else if lower.starts_with("http://") {
        ("ws", &raw[7..])
    } else {
        ("ws", raw)
    };
    if rest.is_empty() {
        return Err(i18n::tr(
            "服务器地址缺少主机名",
            "The server address is missing a host name",
        )
        .into());
    }
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    if authority.is_empty() {
        return Err(i18n::tr(
            "服务器地址缺少主机名",
            "The server address is missing a host name",
        )
        .into());
    }
    if !valid_authority(authority) {
        return Err(i18n::tr(
            "服务器地址格式不正确（示例：ws://example.com:9700/ws）",
            "Invalid server address format (example: ws://example.com:9700/ws)",
        )
        .into());
    }
    let path = if path.is_empty() || path == "/" {
        "/ws"
    } else {
        path
    };
    Ok(format!("{scheme}://{authority}{path}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_common_addresses() {
        assert_eq!(
            normalize_server_url("example.com:9700").unwrap(),
            "ws://example.com:9700/ws"
        );
        assert_eq!(
            normalize_server_url("  ws://127.0.0.1:9700  ").unwrap(),
            "ws://127.0.0.1:9700/ws"
        );
        assert_eq!(
            normalize_server_url("wss://example.com/punch").unwrap(),
            "wss://example.com/punch"
        );
        assert_eq!(
            normalize_server_url("https://example.com/").unwrap(),
            "wss://example.com/ws"
        );
        assert_eq!(
            normalize_server_url("http://example.com:8080").unwrap(),
            "ws://example.com:8080/ws"
        );
        assert!(normalize_server_url("").is_err());
        assert!(normalize_server_url("ws://").is_err());
        assert!(normalize_server_url("ws://bad host:9700").is_err());
        assert!(normalize_server_url("ws://host:abc").is_err());
    }

    #[test]
    fn saves_and_loads_roundtrip() {
        let dir = std::env::temp_dir().join(format!(
            "udp-punch-config-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let path = dir.join("config.json");
        let cfg = PersistedConfig {
            server_url: "ws://example.com:9700/ws".into(),
            download_dir: Some(PathBuf::from(r"D:\received")),
            language: Some(Lang::En),
        };
        save_to(&path, &cfg).unwrap();
        assert_eq!(load_from(&path), Some(cfg.clone()));
        // Saving again must replace the existing file (Windows rename edge case).
        let cfg2 = PersistedConfig {
            server_url: "ws://127.0.0.1:9701/ws".into(),
            download_dir: None,
            language: None,
        };
        save_to(&path, &cfg2).unwrap();
        assert_eq!(load_from(&path), Some(cfg2));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_config_falls_back_to_default() {
        let dir = std::env::temp_dir().join(format!(
            "udp-punch-config-bad-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.json");
        fs::write(&path, "{not json").unwrap();
        assert!(load_from(&path).is_none());
        let _ = fs::remove_dir_all(&dir);
    }
}
