use std::collections::HashMap;
use thiserror::Error;

use crate::brand;
use crate::ticket::derive_master_secret_keys;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallMode {
    /// Automatically install triggers on first subscribe (with short lock_timeout + background retry)
    /// and re-check previously installed tables on boot (default).
    Auto,
    /// Install triggers only at startup for explicitly declared `PGLIVEN_TABLES`; reject unlisted tables.
    Boot,
    /// Never run DDL; assume DBA/migrations ran `pgliven sql`.
    Off,
}

impl InstallMode {
    pub fn parse(raw: &str) -> Result<Self, ConfigError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" | "lazy" => Ok(Self::Auto),
            "boot" => Ok(Self::Boot),
            "off" => Ok(Self::Off),
            other => Err(ConfigError::InvalidValue {
                field: "PGLIVEN_INSTALL_MODE",
                detail: format!("expected 'auto', 'boot', or 'off', got '{other}'"),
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
    /// Allowed schemas for `InstallMode::Auto` trigger installation (defaults to `["public"]`; `"*"` allows all user schemas).
    pub allowed_schemas: Vec<String>,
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
    /// Hard upper ceiling on per-query `max_rows` overrides inside signed tickets (default 100,000).
    pub max_query_rows_hard_limit: usize,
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

        let min_secret_len = if dev_mode { 16 } else { 32 };
        let admin_secret = if let Some(explicit) = trimmed_non_empty(&get, "PGLIVEN_ADMIN_SECRET") {
            if !dev_mode && explicit.len() < 32 {
                return Err(ConfigError::InvalidValue {
                    field: "PGLIVEN_ADMIN_SECRET",
                    detail: "admin secret must be at least 32 bytes in production".into(),
                });
            }
            explicit
        } else if let Some(single) = trimmed_non_empty(&get, "PGLIVEN_SECRET") {
            if single.len() < min_secret_len {
                return Err(ConfigError::InvalidValue {
                    field: "PGLIVEN_SECRET",
                    detail: format!(
                        "must be at least {min_secret_len} bytes (run `pgliven keygen`)"
                    ),
                });
            }
            derive_master_secret_keys(&single).admin_secret
        } else {
            return Err(ConfigError::Missing(
                "PGLIVEN_SECRET (or PGLIVEN_ADMIN_SECRET)",
            ));
        };

        let install_mode_raw =
            trimmed_non_empty(&get, "PGLIVEN_INSTALL_MODE").unwrap_or_else(|| "auto".to_string());
        let install_mode = InstallMode::parse(&install_mode_raw)?;

        let tables = parse_csv_with(&get, "PGLIVEN_TABLES");
        let allowed_schemas = {
            let custom = parse_csv_with(&get, "PGLIVEN_SCHEMAS");
            if custom.is_empty() {
                vec!["public".to_string()]
            } else {
                custom
            }
        };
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

        let max_query_rows: usize = env_parse_with(&get, "PGLIVEN_MAX_QUERY_ROWS", 5_000)?;
        let max_query_rows_hard_limit: usize =
            env_parse_with(&get, "PGLIVEN_MAX_QUERY_ROWS_HARD_LIMIT", 100_000)?
                .max(max_query_rows)
                .max(1);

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
            allowed_schemas,
            allowed_rls_roles,
            allowed_rls_prefixes,
            poll_interval_ms: env_parse_with(&get, "PGLIVEN_POLL_INTERVAL_MS", 500)?,
            debounce_ms: env_parse_with(&get, "PGLIVEN_DEBOUNCE_MS", 0)?,
            gate_cooldown_secs: env_parse_with(&get, "PGLIVEN_GATE_COOLDOWN_SECS", 180)?,
            lease_ttl_secs: env_parse_with(&get, "PGLIVEN_LEASE_TTL_SECS", 30)?,
            max_ticket_ttl_secs,
            max_session_age_secs,
            max_query_rows,
            max_query_rows_hard_limit,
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

    pub fn is_auto_install_schema_allowed(&self, schema: &str) -> bool {
        if matches!(
            schema,
            "pg_catalog" | "information_schema" | "pg_toast" | brand::SCHEMA_NAME
        ) || schema.starts_with("pg_temp_")
            || schema.starts_with("pg_toast_temp_")
        {
            return false;
        }
        self.allowed_schemas
            .iter()
            .any(|s| s == "*" || s == schema)
    }

    /// Resolves the effective row cap for a single query, honoring a backend-signed `ticket.max_rows`
    /// override while clamping it safely within `1..=max_query_rows_hard_limit`.
    pub fn resolve_max_query_rows(&self, ticket_override: Option<usize>) -> usize {
        let ceiling = self.max_query_rows_hard_limit.max(self.max_query_rows).max(1);
        match ticket_override {
            Some(requested) => requested.clamp(1, ceiling),
            None => self.max_query_rows.max(1),
        }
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
    if let Some(single) = trimmed_non_empty(get, "PGLIVEN_SECRET") {
        if single.len() < min_len {
            return Err(ConfigError::InvalidValue {
                field: "PGLIVEN_SECRET",
                detail: format!("must be at least {min_len} bytes (run `pgliven keygen`)"),
            });
        }
        let derived = derive_master_secret_keys(&single);
        let mut keys = HashMap::new();
        keys.insert(derived.kid.clone(), derived.ticket_key.to_vec());
        return Ok((derived.kid, keys));
    }
    Err(ConfigError::Missing(
        "PGLIVEN_SECRET (or PGLIVEN_TICKET_KEYS)",
    ))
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
    fn rejects_short_secrets_and_derives_separate_hkdf_keys() {
        assert!(parse_ticket_key_spec("k1:short", 16).is_err());
        assert!(parse_ticket_key_spec("k1:only-twenty-bytes!!!", 32).is_err());

        // Short PGLIVEN_SECRET rejected in dev (<16) and prod (<32)
        let env = HashMap::from([
            ("DATABASE_URL", "postgres://localhost/test"),
            ("PGLIVEN_DEV", "1"),
            ("PGLIVEN_SECRET", "short"),
        ]);
        let err = Config::from_lookup(|k| env.get(k).map(|v| (*v).to_string())).unwrap_err();
        assert!(err.to_string().contains("PGLIVEN_SECRET"), "got: {err}");

        let short_prod = HashMap::from([
            ("DATABASE_URL", "postgres://localhost/test"),
            ("PGLIVEN_SECRET", "dev-secret-at-least-16-bytes!"),
        ]);
        let prod_err =
            Config::from_lookup(|k| short_prod.get(k).map(|v| (*v).to_string())).unwrap_err();
        assert!(
            prod_err.to_string().contains("32 bytes"),
            "got: {prod_err}"
        );

        // Single PGLIVEN_SECRET works in production (>= 32 bytes) and defaults to Auto mode
        let prod_single = HashMap::from([
            ("DATABASE_URL", "postgres://localhost/test"),
            ("PGLIVEN_SECRET", "prod-master-secret-at-least-32-bytes-long!"),
        ]);
        let prod_cfg =
            Config::from_lookup(|k| prod_single.get(k).map(|v| (*v).to_string())).unwrap();
        assert_eq!(prod_cfg.bind_addr, "0.0.0.0");
        assert_eq!(prod_cfg.install_mode, InstallMode::Auto);
        assert!(prod_cfg.primary_kid.starts_with("s_"));
        assert_eq!(prod_cfg.primary_kid.len(), 10);
        // Derived admin secret is distinct from raw PGLIVEN_SECRET and from the ticket key
        assert_ne!(
            prod_cfg.admin_secret,
            "prod-master-secret-at-least-32-bytes-long!"
        );
        assert_eq!(prod_cfg.admin_secret.len(), 43);
        assert!(prod_cfg.is_auto_install_schema_allowed("public"));
        assert!(!prod_cfg.is_auto_install_schema_allowed("pg_catalog"));
        assert!(!prod_cfg.is_auto_install_schema_allowed("pgliven"));
        assert!(!prod_cfg.is_auto_install_schema_allowed("billing"));

        // Dev mode trims whitespace and supports legacy `lazy` alias
        let ok_env = HashMap::from([
            ("DATABASE_URL", "postgres://localhost/test"),
            ("PGLIVEN_DEV", "1"),
            ("PGLIVEN_SECRET", "  dev-secret-at-least-16-bytes! \n"),
            ("PGLIVEN_INSTALL_MODE", "   "),
            ("PGLIVEN_ADMIN_PORT", " 4401 \n"),
        ]);
        let cfg = Config::from_lookup(|k| ok_env.get(k).map(|v| (*v).to_string())).unwrap();
        assert_eq!(cfg.bind_addr, "127.0.0.1");
        assert_eq!(
            cfg.admin_secret,
            derive_master_secret_keys("dev-secret-at-least-16-bytes!").admin_secret
        );
        assert_eq!(cfg.admin_port, Some(4401));
        assert_eq!(cfg.install_mode, InstallMode::Auto);
        assert_eq!(InstallMode::parse("lazy").unwrap(), InstallMode::Auto);

        // Per-query max_rows override resolves cleanly and clamps safely to hard ceiling
        assert_eq!(cfg.resolve_max_query_rows(None), 5_000);
        assert_eq!(cfg.resolve_max_query_rows(Some(20_000)), 20_000);
        assert_eq!(cfg.resolve_max_query_rows(Some(0)), 1);
        assert_eq!(cfg.resolve_max_query_rows(Some(9_999_999)), 100_000);
    }

    #[test]
    fn normalizes_sslrootcert_system_without_touching_custom_paths() {
        use std::str::FromStr as _;

        // PlanetScale / libpq 16+ style URL
        let pscale = "postgresql://postgres.abc:pw@gcp-europe-west4-1.pg.psdb.cloud:5432/postgres?sslmode=verify-full&sslrootcert=system";
        let normalized = normalize_pg_url(pscale);
        assert_eq!(
            normalized,
            "postgresql://postgres.abc:pw@gcp-europe-west4-1.pg.psdb.cloud:5432/postgres?sslmode=verify-full"
        );
        // Must parse cleanly in sqlx without treating "system" as a file path
        let opts = sqlx::postgres::PgConnectOptions::from_str(&normalized).unwrap();
        assert!(matches!(
            opts.get_ssl_mode(),
            sqlx::postgres::PgSslMode::VerifyFull
        ));

        // Sole query param removed cleanly (no dangling '?')
        assert_eq!(
            normalize_pg_url("postgres://u:p@host:5432/db?sslrootcert=SYSTEM"),
            "postgres://u:p@host:5432/db"
        );

        // Preserves fragment and other params
        assert_eq!(
            normalize_pg_url(
                "postgres://u:p@host:5432/db?sslrootcert=system&sslmode=require&application_name=app#frag"
            ),
            "postgres://u:p@host:5432/db?sslmode=require&application_name=app#frag"
        );

        // Preserves explicit certificate file paths untouched
        let custom = "postgres://u:p@host:5432/db?sslmode=verify-full&sslrootcert=/etc/ssl/custom-ca.pem";
        assert_eq!(normalize_pg_url(custom), custom);

        // Untouched when no query string
        assert_eq!(
            normalize_pg_url("postgres://localhost/dev"),
            "postgres://localhost/dev"
        );
    }
}

/// Normalizes libpq 16+ Postgres URLs for `sqlx`:
/// strips `sslrootcert=system` (case-insensitive) because `sqlx` 0.8 treats `sslrootcert`
/// as a literal filesystem path, whereas PGLiven already bundles webpki root CAs for
/// `sslmode=verify-ca` / `sslmode=verify-full`. Custom certificate paths (e.g.
/// `sslrootcert=/path/to/ca.pem`) are preserved untouched.
pub fn normalize_pg_url(raw: &str) -> String {
    if !raw.contains("://") {
        return raw.to_string();
    }
    let Some((base, rest)) = raw.split_once('?') else {
        return raw.to_string();
    };
    let (query, fragment) = match rest.split_once('#') {
        Some((q, f)) => (q, Some(f)),
        None => (rest, None),
    };

    let kept: Vec<&str> = query
        .split('&')
        .filter(|pair| {
            if pair.is_empty() {
                return false;
            }
            match pair.split_once('=') {
                Some((k, v))
                    if k.eq_ignore_ascii_case("sslrootcert")
                        && v.eq_ignore_ascii_case("system") =>
                {
                    false
                }
                _ => true,
            }
        })
        .collect();

    let mut out = String::with_capacity(raw.len());
    out.push_str(base);
    if !kept.is_empty() {
        out.push('?');
        out.push_str(&kept.join("&"));
    }
    if let Some(frag) = fragment {
        out.push('#');
        out.push_str(frag);
    }
    out
}
