use std::collections::HashMap;
use thiserror::Error;

use crate::brand;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallMode {
    /// Install triggers on startup for explicitly declared `tables` (default).
    Boot,
    /// Never run DDL; assume DBA/migrations ran `pgliven sql`.
    Off,
    /// Dev-only: lazily install triggers on first subscribe (requires dev_mode = true).
    Lazy,
}

impl InstallMode {
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "boot" => Ok(Self::Boot),
            "off" => Ok(Self::Off),
            "lazy" => Ok(Self::Lazy),
            other => Err(ConfigError::InvalidValue {
                field: "PGLIVEN_INSTALL_MODE",
                detail: format!("expected 'boot', 'off', or 'lazy', got '{other}'"),
            }),
        }
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("missing required configuration: {0}")]
    Missing(&'static str),
    #[error("invalid configuration for {field}: {detail}")]
    InvalidValue { field: &'static str, detail: String },
}

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub admin_database_url: Option<String>,
    /// Optional least-privilege runtime DB role name used by `pgliven sql` to emit GRANT statements.
    pub runtime_role: Option<String>,
    /// Bind address for the public WebSocket server (default `127.0.0.1` in dev, `0.0.0.0` in prod).
    pub bind_addr: String,
    pub port: u16,
    pub admin_port: Option<u16>,
    /// Bind address for the optional internal admin server (default `127.0.0.1`).
    pub admin_bind: String,
    /// Ordered list of (kid, key_bytes) for AEAD ticket decryption; first key is active for encryption.
    pub ticket_keys: HashMap<String, Vec<u8>>,
    pub primary_kid: String,
    pub admin_secret: String,
    pub install_mode: InstallMode,
    pub dev_mode: bool,
    pub tables: Vec<String>,
    /// Explicitly allowlisted Postgres roles for optional `rls.role` switching. Defaults to empty (deny all).
    pub allowed_rls_roles: Vec<String>,
    /// Allowed dotted custom GUC prefixes for `rls.claims`.
    pub allowed_rls_prefixes: Vec<String>,
    /// Polling floor in milliseconds while at least 1 authenticated subscription is active.
    pub poll_interval_ms: u64,
    /// Per-query re-evaluation debounce window in milliseconds (0 = immediate first run; bursts coalesce via RunningDirty).
    pub debounce_ms: u64,
    /// Seconds to keep the global gate open after the last active subscriber disconnects.
    pub gate_cooldown_secs: u64,
    /// Lease TTL in seconds for leader & gate.
    pub lease_ttl_secs: u64,
    /// Hard upper bound on a single ticket lifetime (`exp - iat`) in seconds.
    pub max_ticket_ttl_secs: i64,
    /// Hard upper bound on total renewal session age (`now - orig_iat`) in seconds.
    /// Revocations are retained at least this long so continuous renewal can never outlive revocation.
    pub max_session_age_secs: i64,
    pub max_query_rows: usize,
    pub max_concurrent_queries: usize,
    pub statement_timeout_ms: u64,
    pub max_sockets_per_ip: usize,
    pub max_subs_per_socket: usize,
    pub bulk_distinct_key_threshold: usize,
}

/// Minimal DB-only config subset for `pgliven sql` and `pgliven uninstall` (no ticket/admin secrets needed).
#[derive(Debug, Clone)]
pub struct DbCommandConfig {
    pub database_url: String,
    pub admin_database_url: Option<String>,
    pub runtime_role: Option<String>,
    pub tables: Vec<String>,
    pub bulk_distinct_key_threshold: usize,
}

impl DbCommandConfig {
    pub fn from_lookup<F>(get: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let database_url = trimmed_non_empty(&get, "DATABASE_URL")
            .ok_or(ConfigError::Missing("DATABASE_URL"))?;
        let admin_database_url = trimmed_non_empty(&get, "PGLIVEN_ADMIN_DATABASE_URL");
        let runtime_role = trimmed_non_empty(&get, "PGLIVEN_RUNTIME_ROLE");
        let tables = parse_csv_with(&get, "PGLIVEN_TABLES");
        let bulk_distinct_key_threshold = env_parse_with(&get, "PGLIVEN_BULK_THRESHOLD", 500)?;
        Ok(Self {
            database_url,
            admin_database_url,
            runtime_role,
            tables,
            bulk_distinct_key_threshold,
        })
    }

    pub fn setup_database_url(&self) -> &str {
        self.admin_database_url
            .as_deref()
            .unwrap_or(self.database_url.as_str())
    }
}

/// Minimal ticket-only config subset for `pgliven explain <ticket>` (no `DATABASE_URL` needed).
#[derive(Debug, Clone)]
pub struct TicketKeysConfig {
    pub primary_kid: String,
    pub ticket_keys: HashMap<String, Vec<u8>>,
    pub max_ticket_ttl_secs: i64,
    pub max_session_age_secs: i64,
}

impl TicketKeysConfig {
    pub fn from_lookup<F>(get: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let dev_mode = is_truthy(get("PGLIVEN_DEV").as_deref());
        let (primary_kid, ticket_keys) = parse_ticket_keys_with(&get, dev_mode)?;
        let max_ticket_ttl_secs: i64 = env_parse_with(&get, "PGLIVEN_MAX_TICKET_TTL_SECS", 3600)?;
        if max_ticket_ttl_secs < 60 {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_MAX_TICKET_TTL_SECS",
                detail: "must be at least 60 seconds".into(),
            });
        }
        let max_session_age_secs: i64 =
            env_parse_with(&get, "PGLIVEN_MAX_SESSION_AGE_SECS", 86_400)?;
        if max_session_age_secs < max_ticket_ttl_secs {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_MAX_SESSION_AGE_SECS",
                detail: format!("must be at least PGLIVEN_MAX_TICKET_TTL_SECS ({max_ticket_ttl_secs})"),
            });
        }
        Ok(Self {
            primary_kid,
            ticket_keys,
            max_ticket_ttl_secs,
            max_session_age_secs,
        })
    }
}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    pub fn from_lookup<F>(get: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let dev_mode = is_truthy(get("PGLIVEN_DEV").as_deref());

        let database_url = trimmed_non_empty(&get, "DATABASE_URL")
            .ok_or(ConfigError::Missing("DATABASE_URL"))?;
        let admin_database_url = trimmed_non_empty(&get, "PGLIVEN_ADMIN_DATABASE_URL");
        let runtime_role = trimmed_non_empty(&get, "PGLIVEN_RUNTIME_ROLE");

        let default_bind = if dev_mode { "127.0.0.1" } else { "0.0.0.0" };
        let bind_addr =
            trimmed_non_empty(&get, "PGLIVEN_BIND").unwrap_or_else(|| default_bind.to_string());
        let port = env_parse_with(&get, "PGLIVEN_PORT", brand::DEFAULT_PORT)?;

        let admin_port = match trimmed_non_empty(&get, "PGLIVEN_ADMIN_PORT") {
            Some(v) => Some(v.parse::<u16>().map_err(|e| ConfigError::InvalidValue {
                field: "PGLIVEN_ADMIN_PORT",
                detail: e.to_string(),
            })?),
            None => None,
        };
        let admin_bind =
            trimmed_non_empty(&get, "PGLIVEN_ADMIN_BIND").unwrap_or_else(|| "127.0.0.1".to_string());

        let (primary_kid, ticket_keys) = parse_ticket_keys_with(&get, dev_mode)?;

        let admin_secret = trimmed_non_empty(&get, "PGLIVEN_ADMIN_SECRET")
            .or_else(|| {
                if dev_mode {
                    trimmed_non_empty(&get, "PGLIVEN_SECRET")
                } else {
                    None
                }
            })
            .ok_or(ConfigError::Missing("PGLIVEN_ADMIN_SECRET"))?;

        if !dev_mode && admin_secret.len() < 32 {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_ADMIN_SECRET",
                detail: "admin secret must be at least 32 bytes in production".into(),
            });
        }

        let default_install_mode = if dev_mode { "lazy" } else { "boot" };
        let install_mode_raw = trimmed_non_empty(&get, "PGLIVEN_INSTALL_MODE")
            .unwrap_or_else(|| default_install_mode.to_string());
        let install_mode = InstallMode::parse(&install_mode_raw)?;
        if install_mode == InstallMode::Lazy && !dev_mode {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_INSTALL_MODE",
                detail: "'lazy' runtime DDL is forbidden in production (use `pgliven dev`)".into(),
            });
        }

        let tables = parse_csv_with(&get, "PGLIVEN_TABLES");
        let allowed_rls_roles = parse_csv_with(&get, "PGLIVEN_ALLOWED_RLS_ROLES");
        let allowed_rls_prefixes = {
            let custom = parse_csv_with(&get, "PGLIVEN_ALLOWED_RLS_PREFIXES");
            if custom.is_empty() {
                vec!["request.".to_string(), "app.".to_string()]
            } else {
                custom
            }
        };

        let max_ticket_ttl_secs: i64 = env_parse_with(&get, "PGLIVEN_MAX_TICKET_TTL_SECS", 3600)?;
        if max_ticket_ttl_secs < 60 {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_MAX_TICKET_TTL_SECS",
                detail: "must be at least 60 seconds".into(),
            });
        }

        let max_session_age_secs: i64 =
            env_parse_with(&get, "PGLIVEN_MAX_SESSION_AGE_SECS", 86_400)?;
        if max_session_age_secs < max_ticket_ttl_secs {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_MAX_SESSION_AGE_SECS",
                detail: format!("must be at least PGLIVEN_MAX_TICKET_TTL_SECS ({max_ticket_ttl_secs})"),
            });
        }

        Ok(Self {
            database_url,
            admin_database_url,
            runtime_role,
            bind_addr,
            port,
            admin_port,
            admin_bind,
            ticket_keys,
            primary_kid,
            admin_secret,
            install_mode,
            dev_mode,
            tables,
            allowed_rls_roles,
            allowed_rls_prefixes,
            poll_interval_ms: env_parse_with(&get, "PGLIVEN_POLL_INTERVAL_MS", 500)?,
            debounce_ms: env_parse_with(&get, "PGLIVEN_DEBOUNCE_MS", 0)?,
            gate_cooldown_secs: env_parse_with(&get, "PGLIVEN_GATE_COOLDOWN_SECS", 180)?,
            lease_ttl_secs: env_parse_with(&get, "PGLIVEN_LEASE_TTL_SECS", 30)?,
            max_ticket_ttl_secs,
            max_session_age_secs,
            max_query_rows: env_parse_with(&get, "PGLIVEN_MAX_QUERY_ROWS", 5_000)?,
            max_concurrent_queries: env_parse_with(&get, "PGLIVEN_MAX_CONCURRENT_QUERIES", 32)?,
            statement_timeout_ms: env_parse_with(&get, "PGLIVEN_STATEMENT_TIMEOUT_MS", 5_000)?,
            max_sockets_per_ip: env_parse_with(&get, "PGLIVEN_MAX_SOCKETS_PER_IP", 100)?,
            max_subs_per_socket: env_parse_with(&get, "PGLIVEN_MAX_SUBS_PER_SOCKET", 64)?,
            bulk_distinct_key_threshold: env_parse_with(&get, "PGLIVEN_BULK_THRESHOLD", 500)?,
        })
    }

    pub fn setup_database_url(&self) -> &str {
        self.admin_database_url
            .as_deref()
            .unwrap_or(self.database_url.as_str())
    }
}

fn is_truthy(val: Option<&str>) -> bool {
    matches!(val.map(str::trim), Some("1" | "true" | "TRUE" | "yes"))
}

fn trimmed_non_empty<F>(get: &F, name: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    get(name)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_parse_with<F, T>(get: &F, name: &'static str, default: T) -> Result<T, ConfigError>
where
    F: Fn(&str) -> Option<String>,
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    match get(name) {
        Some(v) if !v.trim().is_empty() => v.trim().parse::<T>().map_err(|e| ConfigError::InvalidValue {
            field: name,
            detail: e.to_string(),
        }),
        _ => Ok(default),
    }
}

fn parse_csv_with<F>(get: &F, name: &str) -> Vec<String>
where
    F: Fn(&str) -> Option<String>,
{
    get(name)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

pub fn parse_ticket_key_spec(
    spec: &str,
    min_secret_len: usize,
) -> Result<(String, HashMap<String, Vec<u8>>), ConfigError> {
    let mut keys = HashMap::new();
    let mut primary: Option<String> = None;

    for entry in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (kid, secret) = entry.split_once(':').ok_or_else(|| ConfigError::InvalidValue {
            field: "PGLIVEN_TICKET_KEYS",
            detail: format!("each entry must be 'kid:secret', got '{entry}'"),
        })?;
        let kid = kid.trim();
        let secret = secret.trim();
        if kid.is_empty() || secret.len() < min_secret_len {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_TICKET_KEYS",
                detail: format!("kid must be non-empty and secret at least {min_secret_len} bytes"),
            });
        }
        if keys.contains_key(kid) {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_TICKET_KEYS",
                detail: format!("duplicate key id '{kid}'"),
            });
        }
        if primary.is_none() {
            primary = Some(kid.to_string());
        }
        keys.insert(kid.to_string(), secret.as_bytes().to_vec());
    }

    let primary = primary.ok_or(ConfigError::Missing("PGLIVEN_TICKET_KEYS"))?;
    Ok((primary, keys))
}

fn parse_ticket_keys_with<F>(
    get: &F,
    dev_mode: bool,
) -> Result<(String, HashMap<String, Vec<u8>>), ConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let min_len = if dev_mode { 16 } else { 32 };
    if let Some(spec) = trimmed_non_empty(get, "PGLIVEN_TICKET_KEYS") {
        return parse_ticket_key_spec(&spec, min_len);
    }
    if dev_mode && let Some(single) = trimmed_non_empty(get, "PGLIVEN_SECRET") {
        if single.len() < min_len {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_SECRET",
                detail: format!("must be at least {min_len} bytes (run `pgliven keygen`)"),
            });
        }
        let mut keys = HashMap::new();
        keys.insert("default".to_string(), single.as_bytes().to_vec());
        return Ok(("default".to_string(), keys));
    }
    Err(ConfigError::Missing(if dev_mode {
        "PGLIVEN_SECRET (or PGLIVEN_TICKET_KEYS)"
    } else {
        "PGLIVEN_TICKET_KEYS"
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multiple_rotatable_keys_and_rejects_duplicates() {
        let (primary, map) = parse_ticket_key_spec(
            "k2:super-secret-key-number-two-32bytes!,k1:old-secret-key-number-one-32bytes!!",
            32,
        )
        .unwrap();
        assert_eq!(primary, "k2");
        assert_eq!(map.len(), 2);
        assert!(map.contains_key("k1"));
        assert!(map.contains_key("k2"));

        assert!(
            parse_ticket_key_spec(
                "k1:super-secret-key-number-one-32bytes!,k1:super-secret-key-number-two-32bytes!",
                32
            )
            .is_err()
        );
    }

    #[test]
    fn rejects_short_secrets_and_trims_admin_secret() {
        assert!(parse_ticket_key_spec("k1:short", 16).is_err());
        assert!(parse_ticket_key_spec("k1:only-twenty-bytes!!!", 32).is_err());

        let env = HashMap::from([
            ("DATABASE_URL", "postgres://localhost/test"),
            ("PGLIVEN_DEV", "1"),
            ("PGLIVEN_SECRET", "short"),
        ]);
        let err = Config::from_lookup(|k| env.get(k).map(|v| (*v).to_string())).unwrap_err();
        assert!(err.to_string().contains("PGLIVEN_SECRET"), "got: {err}");

        let ok_env = HashMap::from([
            ("DATABASE_URL", "postgres://localhost/test"),
            ("PGLIVEN_DEV", "1"),
            ("PGLIVEN_SECRET", "  dev-secret-at-least-16-bytes! \n"),
            ("PGLIVEN_INSTALL_MODE", "   "),
            ("PGLIVEN_ADMIN_PORT", " 4401 \n"),
        ]);
        let cfg = Config::from_lookup(|k| ok_env.get(k).map(|v| (*v).to_string())).unwrap();
        assert_eq!(cfg.bind_addr, "127.0.0.1");
        assert_eq!(cfg.admin_secret, "dev-secret-at-least-16-bytes!");
        assert_eq!(cfg.admin_port, Some(4401));
        assert_eq!(cfg.install_mode, InstallMode::Lazy);
    }
}
