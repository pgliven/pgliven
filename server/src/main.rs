use std::collections::HashMap;
use std::io::{self, IsTerminal as _, Write as _};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::str::FromStr as _;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use chrono::Utc;
use clap::{Parser, Subcommand};
use pgliven::{
    brand, catalog,
    config::{Config, DbCommandConfig, InstallMode, TicketKeysConfig, normalize_pg_url},
    engine::LiveQueryEngine,
    http::{self, AppState, BootHandle, NoDelayListener, PeerAddr},
    ingest::{RevocationStore, TriggerInbox},
    setup, sql_parse,
    ticket::TicketCodec,
};
use rand::RngCore as _;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tracing::{error, info, warn};

#[derive(Debug, Parser)]
#[command(
    name = brand::APP_NAME,
    version,
    about = "Live SQL query server for pure Postgres"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the live query server (production defaults: binds 0.0.0.0, strict keys)
    Serve {
        /// Override listening port (defaults to PGLIVEN_PORT or 4400)
        #[arg(short, long)]
        port: Option<u16>,
        /// Override bind IP address (defaults to PGLIVEN_BIND or 0.0.0.0)
        #[arg(long)]
        host: Option<String>,
    },
    /// Run in local dev mode (loads .env/.env.local, binds 127.0.0.1, auto triggers)
    Dev {
        /// Override listening port (defaults to PGLIVEN_PORT or 4400)
        #[arg(short, long)]
        port: Option<u16>,
        /// Override bind IP address (defaults to PGLIVEN_BIND or 127.0.0.1)
        #[arg(long)]
        host: Option<String>,
        /// Extra .env file to load (in addition to .env / .env.local)
        #[arg(long)]
        env_file: Option<PathBuf>,
    },
    /// Generate strong 32-byte secrets ready to paste into .env or production config
    Keygen {
        /// Emit separate PGLIVEN_TICKET_KEYS + PGLIVEN_ADMIN_SECRET pair for manual key rotation
        #[arg(long, alias = "split")]
        prod: bool,
    },
    /// Print idempotent SQL to install the private schema and triggers for PGLIVEN_TABLES
    Sql {
        /// Optional .env file to load DATABASE_URL and PGLIVEN_TABLES from
        #[arg(long)]
        env_file: Option<PathBuf>,
    },
    /// Remove the private schema, triggers, and revocations table from Postgres
    Uninstall {
        /// Skip interactive confirmation prompt (required in non-interactive shells)
        #[arg(long)]
        yes: bool,
        /// Print what would be removed without executing any SQL
        #[arg(long)]
        dry_run: bool,
        /// Optional .env file to load DATABASE_URL from
        #[arg(long)]
        env_file: Option<PathBuf>,
    },
    /// Inspect how an encrypted Watch Ticket or raw SELECT query is parsed and indexed
    Explain {
        /// Encrypted Watch Ticket (conflicts with --sql)
        #[arg(conflicts_with = "sql")]
        ticket: Option<String>,
        /// Explain a raw SELECT statement without needing a ticket or secrets
        #[arg(long, conflicts_with = "ticket")]
        sql: Option<String>,
        /// Allow inspecting expired tickets
        #[arg(long)]
        allow_expired: bool,
        /// Optional .env file to load ticket keys from
        #[arg(long)]
        env_file: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() {
    // Always log to stderr so stdout remains clean for `pgliven sql > install.sql` and `pgliven keygen`.
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_ansi(io::stderr().is_terminal())
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "pgliven=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let res = match cli.command.unwrap_or(Command::Serve {
        port: None,
        host: None,
    }) {
        Command::Serve { port, host } => run_serve(false, port, host, None).await,
        Command::Dev {
            port,
            host,
            env_file,
        } => run_serve(true, port, host, env_file).await,
        Command::Keygen { prod } => {
            run_keygen(prod);
            Ok(())
        }
        Command::Sql { env_file } => run_sql(env_file.as_deref()).await,
        Command::Uninstall {
            yes,
            dry_run,
            env_file,
        } => run_uninstall(yes, dry_run, env_file.as_deref()).await,
        Command::Explain {
            ticket,
            sql,
            allow_expired,
            env_file,
        } => run_explain(
            ticket.as_deref(),
            sql.as_deref(),
            allow_expired,
            env_file.as_deref(),
        ),
    };

    if let Err(e) = res {
        error!(error = %e, "fatal error");
        std::process::exit(1);
    }
}

struct LoadedDotenv {
    values: HashMap<String, String>,
    files: Vec<String>,
}

fn load_env_map(
    load_dev_files: bool,
    extra_env_file: Option<&Path>,
) -> Result<LoadedDotenv, Box<dyn std::error::Error>> {
    let mut values = HashMap::new();
    let mut files = Vec::new();

    if load_dev_files {
        for name in [".env", ".env.development", ".env.local", ".env.development.local"] {
            let path = Path::new(name);
            if let Ok(contents) = std::fs::read_to_string(path) {
                parse_dotenv_str(&contents, &mut values);
                files.push(name.to_string());
            }
        }
    }

    if let Some(extra) = extra_env_file {
        let contents = std::fs::read_to_string(extra)
            .map_err(|e| format!("failed to read --env-file '{}': {e}", extra.display()))?;
        parse_dotenv_str(&contents, &mut values);
        files.push(extra.display().to_string());
    }

    Ok(LoadedDotenv { values, files })
}

fn lookup_with_dotenv(
    dotenv: &HashMap<String, String>,
    key: &str,
) -> Option<String> {
    if let Ok(val) = std::env::var(key) {
        return Some(val);
    }
    dotenv.get(key).cloned()
}

fn load_serve_config(
    dev_shortcut: bool,
    port_override: Option<u16>,
    host_override: Option<&str>,
    env_file: Option<&Path>,
) -> Result<(Config, Vec<String>), Box<dyn std::error::Error>> {
    let dotenv = load_env_map(dev_shortcut, env_file)?;

    let config = Config::from_lookup(|key| {
        if dev_shortcut && key == "PGLIVEN_DEV" {
            // `pgliven dev` always runs in dev mode even if PGLIVEN_DEV=0 is set in the shell.
            return Some("1".to_string());
        }
        if let Some(port) = port_override
            && key == "PGLIVEN_PORT"
        {
            return Some(port.to_string());
        }
        if let Some(host) = host_override
            && key == "PGLIVEN_BIND"
        {
            return Some(host.to_string());
        }
        lookup_with_dotenv(&dotenv.values, key)
    })?;

    Ok((config, dotenv.files))
}

/// Parses `.env` content matching standard dotenv/Next.js rules:
/// - Strips leading UTF-8 BOM
/// - Ignores blank lines & `#` comments, strips optional `export `
/// - Handles single/double quoted values (preserving `#` inside quotes, ignoring trailing `# comment`)
/// - Unescapes `\n`, `\r`, `\t`, `\"`, `\\` inside double quotes
/// - Strips inline `# comment` on unquoted values
fn parse_dotenv_str(contents: &str, out: &mut HashMap<String, String>) {
    let stripped = contents.strip_prefix('\u{feff}').unwrap_or(contents);
    for raw_line in stripped.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim();
        let Some((raw_key, raw_val)) = line.split_once('=') else {
            continue;
        };
        let key = raw_key.trim();
        if key.is_empty() {
            continue;
        }
        let val = parse_dotenv_value(raw_val.trim());
        out.insert(key.to_string(), val);
    }
}

fn parse_dotenv_value(val: &str) -> String {
    if let Some(rest) = val.strip_prefix('"') {
        let mut out = String::new();
        let mut chars = rest.chars();
        while let Some(c) = chars.next() {
            match c {
                '\\' => match chars.next() {
                    Some('n') => out.push('\n'),
                    Some('r') => out.push('\r'),
                    Some('t') => out.push('\t'),
                    Some('"') => out.push('"'),
                    Some('\\') => out.push('\\'),
                    Some(other) => {
                        out.push('\\');
                        out.push(other);
                    }
                    None => out.push('\\'),
                },
                '"' => break,
                other => out.push(other),
            }
        }
        return out;
    }

    if let Some(rest) = val.strip_prefix('\'') {
        if let Some(end) = rest.find('\'') {
            return rest[..end].to_string();
        }
        return rest.to_string();
    }

    // Unquoted value: strip inline `# comment` (at start or preceded by whitespace).
    let mut prev_ws = true;
    for (idx, ch) in val.char_indices() {
        if ch == '#' && prev_ws {
            return val[..idx].trim_end().to_string();
        }
        prev_ws = ch.is_whitespace();
    }
    val.trim().to_string()
}

/// Redacts credentials from a Postgres connection string for safe logging / confirmation prompts.
fn redact_db_url(raw: &str) -> String {
    let Some(scheme_end) = raw.find("://") else {
        return "<database>".to_string();
    };
    let rest = &raw[scheme_end + 3..];
    let after_auth = match rest.rfind('@') {
        Some(at) => &rest[at + 1..],
        None => rest,
    };
    let before_query = after_auth.split('?').next().unwrap_or(after_auth);
    format!("{}://{before_query}", &raw[..scheme_end])
}

fn generate_secret_32() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn run_keygen(prod: bool) {
    if prod {
        let ticket_secret = generate_secret_32();
        let admin_secret = generate_secret_32();
        println!("PGLIVEN_TICKET_KEYS=k1:{ticket_secret}");
        println!("PGLIVEN_ADMIN_SECRET={admin_secret}");
    } else {
        let dev_secret = generate_secret_32();
        println!("PGLIVEN_SECRET={dev_secret}");
    }
}

/// Connects a PgBouncer transaction-mode safe pool (`statement_cache_capacity(0)` disables
/// named prepared statements like `sqlx_s_1` across Neon `-pooler`, Supavisor, and PgBouncer).
///
/// Probes a single `PgConnection` first so connection/auth/branch errors surface immediately
/// (~50ms) instead of being swallowed by `PgPool`'s internal retry loop until `acquire_timeout`.
async fn connect_pg_pool(url: &str, max_connections: u32) -> Result<sqlx::PgPool, sqlx::Error> {
    use sqlx::Connection as _;

    let normalized = normalize_pg_url(url);
    let opts = PgConnectOptions::from_str(&normalized)?.statement_cache_capacity(0);
    let probe = tokio::time::timeout(
        Duration::from_secs(10),
        sqlx::PgConnection::connect_with(&opts),
    )
    .await
    .map_err(|_| sqlx::Error::PoolTimedOut)??;
    let _ = probe.close().await;

    Ok(PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(15))
        .idle_timeout(Some(Duration::from_secs(30)))
        .connect_lazy_with(opts))
}

async fn bootstrap_postgres(
    config: Arc<Config>,
    boot_id: String,
) -> Result<Arc<AppState>, Box<dyn std::error::Error + Send + Sync>> {
    info!(database = %redact_db_url(&config.database_url), "connecting to Postgres");
    let pool = connect_pg_pool(
        &config.database_url,
        (config.max_concurrent_queries as u32 + 8).min(64),
    )
    .await?;

    let setup_pool = if let Some(admin_url) = &config.admin_database_url {
        connect_pg_pool(admin_url, 4).await?
    } else {
        pool.clone()
    };

    // Base schema & boot/auto table trigger installation (re-checks previously auto-installed tables on boot).
    let mut preloaded = std::collections::HashMap::new();
    if config.install_mode != InstallMode::Off {
        setup::ensure_base_schema(&setup_pool).await?;
        let mut tables = catalog::load_tables(&setup_pool, &config.tables).await?;
        if config.install_mode == InstallMode::Auto {
            let known = setup::list_installed_tables(&setup_pool).await?;
            for (old_relid, schema, name) in known {
                if tables.contains_key(&old_relid) {
                    continue;
                }
                match catalog::resolve_table(&setup_pool, Some(&schema), &name).await {
                    Ok(info) => {
                        tables.entry(info.relid).or_insert(info);
                    }
                    Err(catalog::CatalogError::TableNotFound(_)) => {
                        warn!(
                            relid = old_relid,
                            table = %format!("{schema}.{name}"),
                            "pruning stale trigger_meta entry for dropped table"
                        );
                        let _ = setup::delete_trigger_meta(&setup_pool, old_relid).await;
                    }
                    Err(e) => {
                        warn!(
                            relid = old_relid,
                            table = %format!("{schema}.{name}"),
                            error = %e,
                            "skipping previously tracked table during boot re-check"
                        );
                    }
                }
            }
        }
        for t in tables.values() {
            setup::ensure_table_triggers(&setup_pool, t, config.bulk_distinct_key_threshold).await?;
        }
        preloaded = tables;
    }

    // Fail-closed: refuse to serve if durable revocations cannot be loaded from Postgres!
    // Retain revocations at least `max_session_age_secs` so continuous renewal can never outlive revocation.
    let rev_retention_secs = config.max_session_age_secs.max(config.max_ticket_ttl_secs);
    let revocations = Arc::new(RevocationStore::with_min_ttl(
        pool.clone(),
        rev_retention_secs,
    ));
    let loaded_rev = revocations.load_from_db().await?;
    info!(loaded_revocations = loaded_rev, "loaded revocations");

    let inbox = Arc::new(TriggerInbox::new(
        pool.clone(),
        config.lease_ttl_secs,
        config.gate_cooldown_secs,
    ));
    inbox.claim_leadership().await?;

    let engine = Arc::new(LiveQueryEngine::new(
        pool.clone(),
        setup_pool,
        Arc::clone(&config),
        Arc::clone(&inbox) as Arc<dyn pgliven::traits::ChangeSource>,
    ));
    engine.preload_tables(preloaded);

    let codec = Arc::new(
        TicketCodec::new(config.primary_kid.clone(), config.ticket_keys.clone())
            .with_max_ttl(config.max_ticket_ttl_secs)
            .with_max_session_age(config.max_session_age_secs),
    );
    Ok(AppState::new_with_boot_id(
        boot_id,
        config,
        codec,
        inbox,
        revocations,
        engine,
    ))
}

async fn run_serve(
    dev_shortcut: bool,
    port_override: Option<u16>,
    host_override: Option<String>,
    env_file: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (config, loaded_files) = match load_serve_config(
        dev_shortcut,
        port_override,
        host_override.as_deref(),
        env_file.as_deref(),
    ) {
        Ok(ok) => ok,
        Err(e) => {
            if e.to_string().contains("PGLIVEN_SECRET") {
                let sample = generate_secret_32();
                return Err(format!(
                    "{e}\n\nSet one shared secret on both PGLiven and your app, e.g.:\n  PGLIVEN_SECRET={sample}\n(or run `pgliven keygen`)"
                )
                .into());
            }
            return Err(e);
        }
    };
    let config = Arc::new(config);

    if !loaded_files.is_empty() {
        info!(files = ?loaded_files, "loaded environment files");
    }
    if !dev_shortcut && config.dev_mode {
        warn!("PGLIVEN_DEV=1 is active under `pgliven serve`; use `pgliven dev` locally and unset PGLIVEN_DEV in production");
    }

    // Validate Postgres URL syntax upfront so malformed URLs fail immediately with a clear error.
    let normalized_db = normalize_pg_url(&config.database_url);
    PgConnectOptions::from_str(&normalized_db)
        .map_err(|e| format!("invalid DATABASE_URL: {e}"))?;
    if let Some(admin_url) = &config.admin_database_url {
        let normalized_admin = normalize_pg_url(admin_url);
        PgConnectOptions::from_str(&normalized_admin)
            .map_err(|e| format!("invalid PGLIVEN_ADMIN_DATABASE_URL: {e}"))?;
    }

    // Bind TCP listeners BEFORE running DDL or claiming leadership so a second accidental
    // instance fails immediately on "Address already in use" without deposing the live leader!
    let pub_ip: IpAddr = config
        .bind_addr
        .parse()
        .map_err(|e| format!("invalid PGLIVEN_BIND '{}': {e}", config.bind_addr))?;
    let pub_addr = SocketAddr::new(pub_ip, config.port);
    let pub_listener = NoDelayListener(tokio::net::TcpListener::bind(pub_addr).await?);

    let admin_listener = if let Some(admin_port) = config.admin_port {
        let admin_ip: IpAddr = config
            .admin_bind
            .parse()
            .map_err(|e| format!("invalid PGLIVEN_ADMIN_BIND '{}': {e}", config.admin_bind))?;
        let admin_addr = SocketAddr::new(admin_ip, admin_port);
        let listener = NoDelayListener(tokio::net::TcpListener::bind(admin_addr).await?);
        Some((admin_addr, listener))
    } else {
        None
    };

    // Start the HTTP server immediately in `connecting` state (returning 503 on `/health` and `/ws`)
    // and retry Postgres startup with backoff so container orchestrators (Dokploy/Swarm/Docker)
    // keep logs attached instead of 50ms crash-looping/rolling back on transient DB or setup errors.
    let boot = BootHandle::connecting(Arc::clone(&config));
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    });

    let boot_task_handle = Arc::clone(&boot);
    let boot_config = Arc::clone(&config);
    let mut boot_shutdown = shutdown_rx.clone();
    tokio::spawn(async move {
        let redacted = redact_db_url(&boot_config.database_url);
        let mut attempt: u64 = 0;
        loop {
            let res = tokio::select! {
                biased;
                _ = boot_shutdown.wait_for(|v| *v) => return,
                res = bootstrap_postgres(
                    Arc::clone(&boot_config),
                    boot_task_handle.boot_id().to_string(),
                ) => res,
            };
            match res {
                Ok(state) => {
                    http::spawn_ingest_loop(Arc::clone(&state));
                    boot_task_handle.mark_ready(state);
                    info!(
                        %pub_addr,
                        dev_mode = boot_config.dev_mode,
                        install_mode = ?boot_config.install_mode,
                        "ready and serving live queries"
                    );
                    return;
                }
                Err(e) => {
                    attempt += 1;
                    let backoff_secs = (1u64 << (attempt - 1).min(4)).min(10);
                    error!(
                        attempt,
                        retry_in_secs = backoff_secs,
                        database = %redacted,
                        error = %e,
                        "Postgres startup failed; retrying"
                    );
                    boot_task_handle.record_attempt_error(attempt, e.to_string());
                    tokio::select! {
                        biased;
                        _ = boot_shutdown.wait_for(|v| *v) => return,
                        _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    }
                }
            }
        }
    });

    let separate_admin = admin_listener.is_some();
    let pub_router = http::boot_public_router(Arc::clone(&boot), !separate_admin);
    info!(
        %pub_addr,
        dev_mode = config.dev_mode,
        install_mode = ?config.install_mode,
        "listening for WebSockets"
    );

    if let Some((admin_addr, listener)) = admin_listener {
        let admin_app = http::boot_admin_router(Arc::clone(&boot));
        let mut admin_shutdown = shutdown_rx.clone();
        info!(%admin_addr, "listening for internal admin (/poke, /revoke)");
        tokio::spawn(async move {
            let _ = axum::serve(listener, admin_app)
                .with_graceful_shutdown(async move {
                    let _ = admin_shutdown.wait_for(|v| *v).await;
                })
                .await;
        });
    }

    let mut pub_shutdown = shutdown_rx;
    axum::serve(
        pub_listener,
        pub_router.into_make_service_with_connect_info::<PeerAddr>(),
    )
    .with_graceful_shutdown(async move {
        let _ = pub_shutdown.wait_for(|v| *v).await;
    })
    .await?;

    Ok(())
}

async fn run_sql(env_file: Option<&Path>) -> Result<(), Box<dyn std::error::Error>> {
    let dotenv = load_env_map(false, env_file)?;
    let config = DbCommandConfig::from_lookup(|k| lookup_with_dotenv(&dotenv.values, k))?;
    let pool = connect_pg_pool(config.setup_database_url(), 2).await?;
    let map = catalog::load_tables(&pool, &config.tables).await?;
    let mut tables: Vec<_> = map.into_values().collect();
    tables.sort_by_key(|t| t.relid);
    print!(
        "{}",
        setup::generate_full_install_sql(
            &tables,
            config.bulk_distinct_key_threshold,
            config.runtime_role.as_deref(),
        )
    );
    Ok(())
}

async fn run_uninstall(
    yes: bool,
    dry_run: bool,
    env_file: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    let dotenv = load_env_map(false, env_file)?;
    let config = DbCommandConfig::from_lookup(|k| lookup_with_dotenv(&dotenv.values, k))?;
    let target_url = redact_db_url(config.setup_database_url());

    if dry_run {
        println!(
            "Dry run: would drop all {} triggers and `DROP SCHEMA IF EXISTS {} CASCADE` (including durable revocations) on {target_url}.",
            brand::APP_NAME,
            brand::SCHEMA_NAME,
        );
        return Ok(());
    }

    if !yes {
        if !io::stdin().is_terminal() {
            return Err(format!(
                "refusing to uninstall {} schema on {target_url} without --yes in non-interactive shell",
                brand::SCHEMA_NAME
            )
            .into());
        }
        eprint!(
            "WARNING: This will drop all {} triggers and schema '{}' (including active revocations) on {target_url}.\nType 'uninstall' to confirm: ",
            brand::APP_NAME,
            brand::SCHEMA_NAME,
        );
        io::stderr().flush()?;
        let mut input = String::new();
        io::stdin().read_line(&mut input)?;
        if input.trim() != "uninstall" {
            return Err("aborted uninstall".into());
        }
    }

    let pool = connect_pg_pool(config.setup_database_url(), 2).await?;
    setup::uninstall_all(&pool).await?;
    println!(
        "Uninstalled {} schema and triggers on {target_url}.",
        brand::SCHEMA_NAME
    );
    Ok(())
}

fn run_explain(
    ticket: Option<&str>,
    raw_sql: Option<&str>,
    allow_expired: bool,
    env_file: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(sql_text) = raw_sql {
        let parsed = sql_parse::parse_and_validate_select(sql_text)?;
        println!("SQL: {sql_text}");
        print_parsed_tables(&parsed);
        return Ok(());
    }

    let Some(ticket) = ticket else {
        return Err("provide a <ticket> or --sql \"<SELECT ...>\"".into());
    };

    let dotenv = load_env_map(false, env_file)?;
    let config = TicketKeysConfig::from_lookup(|k| lookup_with_dotenv(&dotenv.values, k))?;
    let codec = TicketCodec::new(config.primary_kid, config.ticket_keys)
        .with_max_ttl(config.max_ticket_ttl_secs)
        .with_max_session_age(config.max_session_age_secs);
    let payload = if allow_expired {
        codec.decrypt_allow_expired(ticket)?
    } else {
        codec.decrypt_and_verify(ticket, Utc::now().timestamp())?
    };
    let parsed = sql_parse::parse_and_validate_select(&payload.sql)?;
    println!("SQL: {}", payload.sql);
    println!("Params: {:?}", payload.params);
    println!("PK: {:?}", payload.pk);
    println!("Tags: {:?}", payload.tags);
    println!("RLS: {:?}", payload.rls);
    print_parsed_tables(&parsed);
    Ok(())
}

fn print_parsed_tables(parsed: &sql_parse::ParsedQuery) {
    let by_table = sql_parse::resolve_filter_tables(parsed);
    for (idx, t) in parsed.tables.iter().enumerate() {
        let mode = match by_table.get(&idx) {
            Some(filters) if !filters.is_empty() => format!("KEYED ({filters:?})"),
            _ => "WILDCARD".to_string(),
        };
        println!(
            "  table {}.{} (alias {}) -> {}",
            t.schema.as_deref().unwrap_or("<search_path>"),
            t.name,
            t.alias,
            mode
        );
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => info!("received SIGINT; shutting down"),
        _ = terminate => info!("received SIGTERM; shutting down"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dotenv_parser_handles_bom_comments_and_quotes() {
        let raw = "\u{feff}# leading comment\n\
            DATABASE_URL=\"postgres://u:p#1@localhost:5432/db\" # trailing comment\n\
            PGLIVEN_PORT=4400 # inline comment\n\
            PGLIVEN_SECRET='single # quoted' # comment\n\
            export MULTI=\"line1\\nline2\"\n";
        let mut map = HashMap::new();
        parse_dotenv_str(raw, &mut map);
        assert_eq!(
            map.get("DATABASE_URL").map(String::as_str),
            Some("postgres://u:p#1@localhost:5432/db")
        );
        assert_eq!(map.get("PGLIVEN_PORT").map(String::as_str), Some("4400"));
        assert_eq!(
            map.get("PGLIVEN_SECRET").map(String::as_str),
            Some("single # quoted")
        );
        assert_eq!(map.get("MULTI").map(String::as_str), Some("line1\nline2"));
    }

    #[test]
    fn redacts_database_credentials() {
        assert_eq!(
            redact_db_url("postgres://user:supersecret@db.internal:5432/prod?sslmode=require"),
            "postgres://db.internal:5432/prod"
        );
        assert_eq!(
            redact_db_url("postgresql://localhost/dev"),
            "postgresql://localhost/dev"
        );
    }
}
