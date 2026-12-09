use std::time::Duration;

use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use thiserror::Error;
use tracing::info;

use crate::brand;
use crate::catalog::{CapturedColumn, TableInfo};

const MAX_CAPTURED_VAL_BYTES: usize = 256;
/// Advisory lock namespace prefix ("pgln" = 0x70676c6e) combined with relid (or 0 for base schema).
const PGLIVEN_ADVISORY_LOCK_PREFIX: i64 = 0x7067_6c6e_i64 << 32;
/// Base of 4 rotating transaction-scoped advisory locks (`base + 0..=3`) used to coalesce
/// `pg_notify('pgliven_wake', '')` to at most ~1 call per 10 ms under concurrent writes.
const PGLIVEN_WAKE_LOCK_BASE: i64 = PGLIVEN_ADVISORY_LOCK_PREFIX | 0xFFFF_FFF0_i64;
/// Minimum interval (ms) between trigger-emitted `pg_notify` wakeups.
const PGLIVEN_WAKE_THROTTLE_MS: i64 = 10;

#[derive(Debug, Error)]
pub enum SetupError {
    #[error("database error during setup: {0}")]
    Db(#[from] sqlx::Error),
}

impl SetupError {
    /// Returns `true` when Postgres aborted DDL due to `lock_timeout` (SQLSTATE `55P03`).
    pub fn is_lock_timeout(&self) -> bool {
        match self {
            SetupError::Db(sqlx::Error::Database(db_err)) => {
                db_err.code().as_deref() == Some("55P03")
            }
            _ => false,
        }
    }
}

/// Generates idempotent SQL to create the private `pgliven` schema, `pgliven.gate` sequence (PG14+ compatible),
/// `UNLOGGED` state/changes tables, and logged `revocations` / `trigger_meta` tables.
pub fn base_schema_sql() -> String {
    let s = brand::SCHEMA_NAME;
    format!(
        r#"
CREATE SCHEMA IF NOT EXISTS {s};
REVOKE ALL ON SCHEMA {s} FROM PUBLIC;

-- Plain sequence (compatible with Postgres 14+, non-transactional across MVCC snapshots,
-- only updated once per lease renewal = negligible WAL).
CREATE SEQUENCE IF NOT EXISTS {s}.gate
    START WITH 0
    MINVALUE 0
    NO MAXVALUE;

-- Plain sequence storing the last pg_notify wake timestamp (ms since Unix epoch) so high-concurrency
-- writers coalesce wakeups to at most ~1 per 10 ms instead of serializing on Postgres's NotifyQueueLock.
CREATE SEQUENCE IF NOT EXISTS {s}.wake_ts
    START WITH 0
    MINVALUE 0
    NO MAXVALUE;

CREATE UNLOGGED TABLE IF NOT EXISTS {s}.state (
    id               pg_catalog.int2 PRIMARY KEY CHECK (id = 1),
    epoch_id         pg_catalog.text NOT NULL,
    leader_id        pg_catalog.text NOT NULL,
    fence_token      pg_catalog.int8 NOT NULL DEFAULT 1,
    lease_expires_at pg_catalog.timestamptz NOT NULL
);

CREATE UNLOGGED TABLE IF NOT EXISTS {s}.changes (
    id           BIGSERIAL PRIMARY KEY,
    relid        pg_catalog.oid NOT NULL,
    keys         pg_catalog.jsonb,
    unknown_cols pg_catalog.text[],
    is_bulk      pg_catalog.bool NOT NULL DEFAULT FALSE
) WITH (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 50,
    fillfactor = 70
);

CREATE TABLE IF NOT EXISTS {s}.revocations (
    tag            pg_catalog.text PRIMARY KEY,
    revoked_before pg_catalog.int8 NOT NULL,
    expires_at     pg_catalog.int8 NOT NULL
);

CREATE TABLE IF NOT EXISTS {s}.trigger_meta (
    relid         pg_catalog.oid PRIMARY KEY,
    schema_name   pg_catalog.text NOT NULL,
    table_name    pg_catalog.text NOT NULL,
    version_hash  pg_catalog.text NOT NULL,
    captured_cols pg_catalog.text[] NOT NULL DEFAULT ARRAY[]::pg_catalog.text[],
    installed_at  pg_catalog.timestamptz NOT NULL DEFAULT pg_catalog.now()
);
"#
    )
}

/// Generates least-privilege grants for a dedicated runtime role (`PGLIVEN_RUNTIME_ROLE`).
pub fn runtime_role_grants_sql(runtime_role: &str, tables: &[TableInfo]) -> String {
    let s = brand::SCHEMA_NAME;
    let role = quote_ident(runtime_role);
    let mut out = format!(
        r#"
GRANT USAGE ON SCHEMA {s} TO {role};
GRANT SELECT, INSERT, UPDATE, DELETE ON {s}.changes, {s}.state, {s}.revocations, {s}.trigger_meta TO {role};
GRANT USAGE, SELECT, UPDATE ON SEQUENCE {s}.gate, {s}.wake_ts TO {role};
"#
    );
    for t in tables {
        out.push_str(&format!(
            "GRANT USAGE ON SCHEMA {} TO {role};\nGRANT SELECT ON {} TO {role};\n",
            quote_ident(&t.schema),
            t.qualified_ident()
        ));
    }
    out
}

/// Stable function prefix derived from `(schema, table)` so dump/restore with new OIDs
/// does not leave triggers pointing at stale OID-named functions.
pub fn table_fn_slug(table: &TableInfo) -> String {
    let mut h = Sha256::new();
    h.update(table.schema.as_bytes());
    h.update(b"\0");
    h.update(table.name.as_bytes());
    let digest = hex::encode(h.finalize());
    digest[..16].to_string()
}

/// Computes a stable hash of the table's trigger definition so we skip `CREATE OR REPLACE TRIGGER`
/// when triggers are already up to date.
pub fn table_trigger_hash(table: &TableInfo, bulk_threshold: usize) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"pgliven-trg-v5:");
    hasher.update(table.schema.as_bytes());
    hasher.update(b".");
    hasher.update(table.name.as_bytes());
    hasher.update(b":");
    hasher.update(bulk_threshold.to_le_bytes());
    for col in &table.captured_cols {
        hasher.update(col.name.as_bytes());
        hasher.update(b":");
        hasher.update(col.pg_type.as_bytes());
        hasher.update(b";");
    }
    hex::encode(hasher.finalize())
}

fn col_to_canonical_text_expr(col: &CapturedColumn) -> String {
    let qcol = quote_ident(&col.name);
    if col.pg_type.eq_ignore_ascii_case("date") {
        format!("pg_catalog.to_char({qcol}, 'YYYY-MM-DD')")
    } else {
        format!("({qcol})::pg_catalog.text")
    }
}

/// Generates lock-free `CREATE OR REPLACE FUNCTION` SQL for a table's 4 statement triggers.
///
/// Security & Performance Invariants (hardened after Mythos 5.2 audit):
/// 1. `SECURITY DEFINER SET search_path = pg_catalog, pgliven, pg_temp` + every type qualified
///    with `pg_catalog.*` -> immune to `pg_temp` Trojan-type privilege escalation!
/// 2. Unique dollar-quote tag `$pgliven_fn$` -> immune to column names containing `$$`.
/// 3. Gate check & empty transition-table check run BEFORE any `BEGIN...EXCEPTION` block:
///    - Closed gate -> instant no-op with 0 subtransaction IDs burned.
///    - 0-row `UPDATE`/`DELETE` or `ON CONFLICT DO NOTHING` -> instant no-op (no spurious bulk wake!).
/// 4. Row-count fast path (`> bulk_threshold` rows touched -> 1 bulk marker in ~2 ms on 5k rows)
///    and single-pass `jsonb_build_object` for 1-row writes (~2.5x faster!).
/// 5. Per-column distinct-key overflow (not cumulative across columns), so a 250-row update
///    inside 1 org stays cleanly keyed on `org_id`!
pub fn table_trigger_functions_sql(table: &TableInfo, bulk_threshold: usize) -> String {
    let s = brand::SCHEMA_NAME;
    let slug = table_fn_slug(table);
    let wake_lock_base = PGLIVEN_WAKE_LOCK_BASE;
    let wake_throttle_ms = PGLIVEN_WAKE_THROTTLE_MS;
    // Coalesce `pg_notify` to at most ~1 call per `PGLIVEN_WAKE_THROTTLE_MS` across all writers
    // so concurrent transactions don't serialize on Postgres's global `NotifyQueueLock`.
    // Uses 4 rotating `xact` advisory locks (auto-released on commit/rollback/cancel, immune to
    // long-running transaction stalls because the slot advances every 10 ms).
    let throttled_wake_sql = format!(
        "IF _now_ms - (SELECT last_value FROM {s}.wake_ts) >= {wake_throttle_ms} \
         AND pg_catalog.pg_try_advisory_xact_lock({wake_lock_base} + ((_now_ms / {wake_throttle_ms}) & 3)) THEN \
         IF _now_ms - (SELECT last_value FROM {s}.wake_ts) >= {wake_throttle_ms} THEN \
         PERFORM pg_catalog.setval('{s}.wake_ts', _now_ms, true); \
         PERFORM pg_catalog.pg_notify('{s}_wake', ''); \
         END IF; \
         END IF;"
    );

    let build_body = |sources: &[&str]| -> String {
        let empty_check = if sources.len() == 1 {
            format!(
                "IF NOT EXISTS (SELECT 1 FROM {} LIMIT 1) THEN RETURN NULL; END IF;",
                sources[0]
            )
        } else {
            format!(
                "IF NOT EXISTS (SELECT 1 FROM {} LIMIT 1) AND NOT EXISTS (SELECT 1 FROM {} LIMIT 1) THEN RETURN NULL; END IF;",
                sources[0], sources[1]
            )
        };

        if table.captured_cols.is_empty() {
            return format!(
                r#"
    DECLARE
        _now_ms pg_catalog.int8;
    BEGIN
        _now_ms := pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()) * 1000)::pg_catalog.int8;
        IF (SELECT last_value FROM {s}.gate) < (_now_ms / 1000) THEN
            RETURN NULL;
        END IF;
        {empty_check}
        INSERT INTO {s}.changes (relid, is_bulk) VALUES (TG_RELID, TRUE);
        {throttled_wake_sql}
        RETURN NULL;
    END;
"#
            );
        }

        // Row-count cap check: for single-row writes (`_rc = 1`) take a single-pass fast path;
        // for huge batches (`_rc > bulk_threshold`) check fast bulk exit.
        let count_check_sql = if sources.len() == 1 {
            format!(
                "SELECT pg_catalog.count(*) INTO _rc FROM (SELECT 1 FROM {} LIMIT {}) _c;",
                sources[0],
                bulk_threshold + 1
            )
        } else {
            // For UPDATE, old_t and new_t have identical row count.
            format!(
                "SELECT pg_catalog.count(*) INTO _rc FROM (SELECT 1 FROM {} LIMIT {}) _c;",
                sources[1],
                bulk_threshold + 1
            )
        };

        // Fast single-row path: 1 scan of new_t (and 1 of old_t on UPDATE) building keys directly!
        let mut single_row_pairs = Vec::new();
        for col in &table.captured_cols {
            let expr = col_to_canonical_text_expr(col);
            let lit_col = quote_literal(&col.name);
            let src_array = if sources.len() == 1 {
                format!(
                    "(SELECT CASE WHEN {q} IS NULL THEN NULL \
                     WHEN pg_catalog.octet_length({expr}) > {MAX_CAPTURED_VAL_BYTES} THEN ARRAY['__pgliven_unknown__']::pg_catalog.text[] \
                     ELSE ARRAY[{expr}]::pg_catalog.text[] END FROM {src} LIMIT 1)",
                    q = quote_ident(&col.name),
                    src = sources[0]
                )
            } else {
                format!(
                    "(SELECT pg_catalog.array_agg(DISTINCT v) FROM (\
                        SELECT CASE WHEN pg_catalog.octet_length({expr}) > {MAX_CAPTURED_VAL_BYTES} THEN '__pgliven_unknown__' ELSE {expr} END AS v FROM {s0} WHERE {q} IS NOT NULL \
                        UNION ALL \
                        SELECT CASE WHEN pg_catalog.octet_length({expr}) > {MAX_CAPTURED_VAL_BYTES} THEN '__pgliven_unknown__' ELSE {expr} END AS v FROM {s1} WHERE {q} IS NOT NULL\
                     ) _u)",
                    q = quote_ident(&col.name),
                    s0 = sources[0],
                    s1 = sources[1]
                )
            };
            single_row_pairs.push(format!(
                r#"
                _vals := {src_array};
                IF _vals IS NOT NULL AND pg_catalog.cardinality(_vals) > 0 THEN
                    IF '__pgliven_unknown__' = ANY(_vals) THEN
                        _unknown := pg_catalog.array_append(_unknown, {lit_col});
                    ELSE
                        _keys := _keys || pg_catalog.jsonb_build_object({lit_col}, pg_catalog.to_jsonb(_vals));
                    END IF;
                END IF;"#
            ));
        }

        // Multi-row path (`2..=bulk_threshold`): per-column distinct aggregation with per-column overflow!
        let mut multi_parts = Vec::new();
        for col in &table.captured_cols {
            let qcol = quote_ident(&col.name);
            let expr = col_to_canonical_text_expr(col);
            let lit_col = quote_literal(&col.name);
            let union_queries: Vec<String> = sources
                .iter()
                .map(|src| {
                    format!(
                        "SELECT CASE WHEN pg_catalog.octet_length({expr}) > {MAX_CAPTURED_VAL_BYTES} \
                         THEN '__pgliven_unknown__' ELSE {expr} END AS v FROM {src} WHERE {qcol} IS NOT NULL"
                    )
                })
                .collect();
            let union_sql = union_queries.join(" UNION ");
            multi_parts.push(format!(
                r#"
                SELECT pg_catalog.array_agg(v), pg_catalog.count(*)
                INTO _vals, _cnt
                FROM (SELECT DISTINCT v FROM ({union_sql}) _u LIMIT {limit}) _d;
                IF _cnt > 0 THEN
                    IF _cnt > {bulk_threshold} OR '__pgliven_unknown__' = ANY(_vals) THEN
                        _unknown := pg_catalog.array_append(_unknown, {lit_col});
                    ELSE
                        _keys := _keys || pg_catalog.jsonb_build_object({lit_col}, pg_catalog.to_jsonb(_vals));
                    END IF;
                END IF;"#,
                limit = bulk_threshold + 1
            ));
        }

        format!(
            r#"
    DECLARE
        _keys pg_catalog.jsonb := '{{}}'::pg_catalog.jsonb;
        _unknown pg_catalog.text[] := ARRAY[]::pg_catalog.text[];
        _vals pg_catalog.text[];
        _cnt pg_catalog.int8;
        _rc pg_catalog.int8;
        _now_ms pg_catalog.int8;
        _is_bulk pg_catalog.bool := FALSE;
    BEGIN
        _now_ms := pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()) * 1000)::pg_catalog.int8;
        IF (SELECT last_value FROM {s}.gate) < (_now_ms / 1000) THEN
            RETURN NULL;
        END IF;
        {count_check_sql}
        IF _rc = 0 THEN
            RETURN NULL;
        END IF;
        IF _rc > {bulk_threshold} THEN
            INSERT INTO {s}.changes (relid, is_bulk) VALUES (TG_RELID, TRUE);
            {throttled_wake_sql}
            RETURN NULL;
        END IF;

        -- Strictly read-only inside BEGIN..EXCEPTION so Postgres assigns 0 subtransaction XIDs
        -- (avoids PGPROC 64-subXID overflow / SubtransControlLock on batch transactions!).
        BEGIN
            IF _rc = 1 THEN
                {single_body}
            ELSE
                {multi_body}
            END IF;
        EXCEPTION WHEN OTHERS THEN
            _is_bulk := TRUE;
        END;

        IF NOT _is_bulk AND (_keys <> '{{}}'::pg_catalog.jsonb OR pg_catalog.cardinality(_unknown) > 0) THEN
            INSERT INTO {s}.changes (relid, keys, unknown_cols, is_bulk)
            VALUES (TG_RELID, _keys, CASE WHEN pg_catalog.cardinality(_unknown) > 0 THEN _unknown ELSE NULL END, FALSE);
        ELSE
            INSERT INTO {s}.changes (relid, is_bulk) VALUES (TG_RELID, TRUE);
        END IF;
        {throttled_wake_sql}
        RETURN NULL;
    END;
"#,
            single_body = single_row_pairs.join("\n"),
            multi_body = multi_parts.join("\n")
        )
    };

    let ins_body = build_body(&["new_t"]);
    let upd_body = build_body(&["old_t", "new_t"]);
    let del_body = build_body(&["old_t"]);

    format!(
        r#"
CREATE OR REPLACE FUNCTION {s}.trg_{slug}_ins()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, {s}, pg_temp
AS $pgliven_fn$
{ins_body}
$pgliven_fn$;

CREATE OR REPLACE FUNCTION {s}.trg_{slug}_upd()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, {s}, pg_temp
AS $pgliven_fn$
{upd_body}
$pgliven_fn$;

CREATE OR REPLACE FUNCTION {s}.trg_{slug}_del()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, {s}, pg_temp
AS $pgliven_fn$
{del_body}
$pgliven_fn$;

CREATE OR REPLACE FUNCTION {s}.trg_{slug}_trunc()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, {s}, pg_temp
AS $pgliven_fn$
DECLARE
    _now_ms pg_catalog.int8;
BEGIN
    _now_ms := pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()) * 1000)::pg_catalog.int8;
    IF (SELECT last_value FROM {s}.gate) < (_now_ms / 1000) THEN
        RETURN NULL;
    END IF;
    INSERT INTO {s}.changes (relid, is_bulk) VALUES (TG_RELID, TRUE);
    {throttled_wake_sql}
    RETURN NULL;
END;
$pgliven_fn$;
"#
    )
}

/// Generates `CREATE OR REPLACE TRIGGER` DDL (PG 14+ — only acquires `SHARE ROW EXCLUSIVE`,
/// avoiding `DROP TRIGGER`'s `ACCESS EXCLUSIVE`!) with `ENABLE ALWAYS`.
pub fn table_triggers_ddl_sql(table: &TableInfo) -> String {
    let s = brand::SCHEMA_NAME;
    let slug = table_fn_slug(table);
    let tbl = table.qualified_ident();
    format!(
        r#"
CREATE OR REPLACE TRIGGER {s}_ins
    AFTER INSERT ON {tbl}
    REFERENCING NEW TABLE AS new_t
    FOR EACH STATEMENT
    EXECUTE FUNCTION {s}.trg_{slug}_ins();
ALTER TABLE {tbl} ENABLE ALWAYS TRIGGER {s}_ins;

CREATE OR REPLACE TRIGGER {s}_upd
    AFTER UPDATE ON {tbl}
    REFERENCING OLD TABLE AS old_t NEW TABLE AS new_t
    FOR EACH STATEMENT
    EXECUTE FUNCTION {s}.trg_{slug}_upd();
ALTER TABLE {tbl} ENABLE ALWAYS TRIGGER {s}_upd;

CREATE OR REPLACE TRIGGER {s}_del
    AFTER DELETE ON {tbl}
    REFERENCING OLD TABLE AS old_t
    FOR EACH STATEMENT
    EXECUTE FUNCTION {s}.trg_{slug}_del();
ALTER TABLE {tbl} ENABLE ALWAYS TRIGGER {s}_del;

CREATE OR REPLACE TRIGGER {s}_trunc
    BEFORE TRUNCATE ON {tbl}
    FOR EACH STATEMENT
    EXECUTE FUNCTION {s}.trg_{slug}_trunc();
ALTER TABLE {tbl} ENABLE ALWAYS TRIGGER {s}_trunc;
"#
    )
}

/// Installs the base private schema idempotently under a transaction-scoped advisory lock
/// so simultaneous multi-replica boots never race on `CREATE SCHEMA IF NOT EXISTS`.
pub async fn ensure_base_schema(pool: &PgPool) -> Result<(), SetupError> {
    let mut conn = pool.acquire().await?;
    sqlx::Executor::execute(&mut *conn, "BEGIN").await?;
    let res = ensure_base_schema_in_tx(&mut conn).await;
    match res {
        Ok(()) => {
            sqlx::Executor::execute(&mut *conn, "COMMIT").await?;
            Ok(())
        }
        Err(e) => {
            let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
            Err(e.into())
        }
    }
}

async fn ensure_base_schema_in_tx(conn: &mut sqlx::PgConnection) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_catalog.pg_advisory_xact_lock($1)")
        .persistent(false)
        .bind(PGLIVEN_ADVISORY_LOCK_PREFIX)
        .execute(&mut *conn)
        .await?;
    let base_sql = base_schema_sql();
    sqlx::Executor::execute(&mut *conn, base_sql.as_str()).await?;
    Ok(())
}

/// Lists all tables previously recorded in `pgliven.trigger_meta` so `InstallMode::Auto`
/// can re-check their trigger hashes at boot (picking up schema migrations automatically).
pub async fn list_installed_tables(pool: &PgPool) -> Result<Vec<(u32, String, String)>, SetupError> {
    let s = brand::SCHEMA_NAME;
    let rows = sqlx::query(&format!(
        "SELECT relid::bigint AS relid, schema_name, table_name
         FROM {s}.trigger_meta
         ORDER BY schema_name, table_name"
    ))
    .persistent(false)
    .fetch_all(pool)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let relid = r.try_get::<i64, _>("relid")? as u32;
        let schema: String = r.try_get("schema_name")?;
        let name: String = r.try_get("table_name")?;
        out.push((relid, schema, name));
    }
    Ok(out)
}

/// Removes a stale `pgliven.trigger_meta` row for a table that was dropped.
pub async fn delete_trigger_meta(pool: &PgPool, relid: u32) -> Result<(), SetupError> {
    let s = brand::SCHEMA_NAME;
    sqlx::query(&format!("DELETE FROM {s}.trigger_meta WHERE relid = $1::oid"))
        .persistent(false)
        .bind(relid as i64)
        .execute(pool)
        .await?;
    Ok(())
}

/// Installs or updates triggers on a single table with the default 2s `lock_timeout` (boot/CLI path).
pub async fn ensure_table_triggers(
    pool: &PgPool,
    table: &TableInfo,
    bulk_threshold: usize,
) -> Result<bool, SetupError> {
    ensure_table_triggers_with_timeout(pool, table, bulk_threshold, Duration::from_secs(2)).await
}

/// Installs or updates triggers on a single table and records `captured_cols` in `pgliven.trigger_meta`.
/// Serialized per-table via `pg_advisory_xact_lock` so concurrent replicas/subscribes never hit
/// `tuple concurrently updated`, and always rolls back cleanly if `lock_timeout` fires.
pub async fn ensure_table_triggers_with_timeout(
    pool: &PgPool,
    table: &TableInfo,
    bulk_threshold: usize,
    lock_timeout: Duration,
) -> Result<bool, SetupError> {
    let s = brand::SCHEMA_NAME;
    let desired_hash = table_trigger_hash(table, bulk_threshold);

    // Fast lock-free read-only check before taking any write transaction or advisory lock.
    let (existing_hash, trigger_count) = {
        let mut conn = pool.acquire().await?;
        sqlx::Executor::execute(&mut *conn, "BEGIN TRANSACTION READ ONLY").await?;
        let res: Result<(Option<String>, i64), SetupError> = async {
            let existing_hash: Option<String> = sqlx::query_scalar(&format!(
                "SELECT version_hash FROM {s}.trigger_meta WHERE relid = $1::oid"
            ))
            .persistent(false)
            .bind(table.relid as i64)
            .fetch_optional(&mut *conn)
            .await?;
            let trigger_count =
                installed_always_trigger_count_on_conn(&mut conn, table.relid).await?;
            Ok((existing_hash, trigger_count))
        }
        .await;
        let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
        res?
    };

    if existing_hash.as_deref() == Some(desired_hash.as_str()) && trigger_count == 4 {
        return Ok(false);
    }

    let captured_names: Vec<String> = table.captured_cols.iter().map(|c| c.name.clone()).collect();
    let lock_key = PGLIVEN_ADVISORY_LOCK_PREFIX | (table.relid as i64 & 0xffff_ffff);
    let timeout_ms = lock_timeout.as_millis().clamp(50, 60_000);

    let mut conn = pool.acquire().await?;
    sqlx::Executor::execute(&mut *conn, "BEGIN").await?;
    let tx_res = ensure_table_triggers_in_tx(
        &mut conn,
        table,
        bulk_threshold,
        &desired_hash,
        &captured_names,
        lock_key,
        timeout_ms,
    )
    .await;

    match tx_res {
        Ok(installed) => {
            sqlx::Executor::execute(&mut *conn, "COMMIT").await?;
            if installed {
                info!(
                    relid = table.relid,
                    table = %table.qualified_ident(),
                    captured_cols = captured_names.len(),
                    "installed triggers"
                );
            }
            Ok(installed)
        }
        Err(e) => {
            let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
            Err(e)
        }
    }
}

async fn ensure_table_triggers_in_tx(
    conn: &mut sqlx::PgConnection,
    table: &TableInfo,
    bulk_threshold: usize,
    desired_hash: &str,
    captured_names: &[String],
    lock_key: i64,
    timeout_ms: u128,
) -> Result<bool, SetupError> {
    let s = brand::SCHEMA_NAME;

    // Serialize concurrent replicas/subscribes on this exact table OID.
    sqlx::query("SELECT pg_catalog.pg_advisory_xact_lock($1)")
        .persistent(false)
        .bind(lock_key)
        .execute(&mut *conn)
        .await?;

    // Re-check inside advisory lock (double-checked locking eliminates redundant DDL!).
    let locked_hash: Option<String> = sqlx::query_scalar(&format!(
        "SELECT version_hash FROM {s}.trigger_meta WHERE relid = $1::oid"
    ))
    .persistent(false)
    .bind(table.relid as i64)
    .fetch_optional(&mut *conn)
    .await?;
    let locked_trigger_count =
        installed_always_trigger_count_on_conn(&mut *conn, table.relid).await?;

    if locked_hash.as_deref() == Some(desired_hash) && locked_trigger_count == 4 {
        return Ok(false);
    }

    // Lock-free trigger function install/refresh first.
    let fn_sql = table_trigger_functions_sql(table, bulk_threshold);
    sqlx::Executor::execute(&mut *conn, fn_sql.as_str()).await?;

    // Only acquire table locks if triggers are missing or not ENABLE ALWAYS.
    if locked_trigger_count < 4 {
        let set_timeout = format!("SET LOCAL lock_timeout = '{timeout_ms}ms'");
        sqlx::Executor::execute(&mut *conn, set_timeout.as_str()).await?;
        let ddl = table_triggers_ddl_sql(table);
        for stmt in ddl.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            sqlx::Executor::execute(&mut *conn, stmt).await?;
        }
    }

    sqlx::query(&format!(
        "INSERT INTO {s}.trigger_meta (relid, schema_name, table_name, version_hash, captured_cols, installed_at)
         VALUES ($1::oid, $2, $3, $4, $5, pg_catalog.now())
         ON CONFLICT (relid) DO UPDATE
         SET schema_name = EXCLUDED.schema_name,
             table_name = EXCLUDED.table_name,
             version_hash = EXCLUDED.version_hash,
             captured_cols = EXCLUDED.captured_cols,
             installed_at = pg_catalog.now()"
    ))
    .persistent(false)
    .bind(table.relid as i64)
    .bind(&table.schema)
    .bind(&table.name)
    .bind(desired_hash)
    .bind(captured_names)
    .execute(&mut *conn)
    .await?;

    Ok(true)
}

async fn installed_always_trigger_count_on_conn(
    conn: &mut sqlx::PgConnection,
    relid: u32,
) -> Result<i64, SetupError> {
    let s = brand::SCHEMA_NAME;
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_catalog.pg_trigger
         WHERE tgrelid = $1::oid AND NOT tgisinternal
           AND tgenabled = 'A'
           AND tgname IN ($2, $3, $4, $5)",
    )
    .persistent(false)
    .bind(relid as i64)
    .bind(format!("{s}_ins"))
    .bind(format!("{s}_upd"))
    .bind(format!("{s}_del"))
    .bind(format!("{s}_trunc"))
    .fetch_one(conn)
    .await?;
    Ok(count)
}

/// Checks whether a table has all 4 ENABLE ALWAYS triggers installed AND returns the exact
/// `captured_cols` list frozen inside the installed trigger (preventing schema-drift missed wakes!).
pub async fn get_installed_captured_cols(
    pool: &PgPool,
    relid: u32,
) -> Result<Option<Vec<String>>, SetupError> {
    let s = brand::SCHEMA_NAME;
    let mut conn = pool.acquire().await?;
    sqlx::Executor::execute(&mut *conn, "BEGIN TRANSACTION READ ONLY").await?;
    let res: Result<Option<Vec<String>>, SetupError> = async {
        if installed_always_trigger_count_on_conn(&mut conn, relid).await? < 4 {
            return Ok(None);
        }
        let cols: Option<Vec<String>> = sqlx::query_scalar(&format!(
            "SELECT captured_cols FROM {s}.trigger_meta WHERE relid = $1::oid"
        ))
        .persistent(false)
        .bind(relid as i64)
        .fetch_optional(&mut *conn)
        .await?;
        Ok(cols)
    }
    .await;
    let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
    res
}

/// Generates complete standalone SQL for `pgliven sql` (DBA / migration workflow).
pub fn generate_full_install_sql(
    tables: &[TableInfo],
    bulk_threshold: usize,
    runtime_role: Option<&str>,
) -> String {
    let mut out = String::new();
    out.push_str("-- Generated by pgliven sql (idempotent)\n");
    out.push_str("SET lock_timeout = '2s';\n");
    out.push_str(&base_schema_sql());
    let s = brand::SCHEMA_NAME;
    for tbl in tables {
        out.push_str(&table_trigger_functions_sql(tbl, bulk_threshold));
        out.push_str(&table_triggers_ddl_sql(tbl));
        let hash = table_trigger_hash(tbl, bulk_threshold);
        let cols_arr: Vec<String> = tbl
            .captured_cols
            .iter()
            .map(|c| quote_literal(&c.name))
            .collect();
        let cols_sql = if cols_arr.is_empty() {
            "ARRAY[]::pg_catalog.text[]".to_string()
        } else {
            format!("ARRAY[{}]::pg_catalog.text[]", cols_arr.join(", "))
        };
        let regclass_lit = quote_literal(&tbl.qualified_ident());
        out.push_str(&format!(
            "INSERT INTO {s}.trigger_meta (relid, schema_name, table_name, version_hash, captured_cols, installed_at) \
             VALUES ({regclass_lit}::pg_catalog.regclass::pg_catalog.oid, {}, {}, {}, {cols_sql}, pg_catalog.now()) \
             ON CONFLICT (relid) DO UPDATE SET schema_name = EXCLUDED.schema_name, table_name = EXCLUDED.table_name, \
             version_hash = EXCLUDED.version_hash, captured_cols = EXCLUDED.captured_cols, installed_at = pg_catalog.now();\n",
            quote_literal(&tbl.schema),
            quote_literal(&tbl.name),
            quote_literal(&hash),
        ));
    }
    if let Some(role) = runtime_role {
        out.push_str(&runtime_role_grants_sql(role, tables));
    }
    out
}

/// Cleanly removes all PGLiven triggers and drops the private schema (`pgliven uninstall`).
pub async fn uninstall_all(pool: &PgPool) -> Result<(), SetupError> {
    let s = brand::SCHEMA_NAME;
    let rows = sqlx::query(
        "SELECT n.nspname, c.relname, t.tgname
         FROM pg_catalog.pg_trigger t
         JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
         WHERE NOT t.tgisinternal
           AND t.tgname IN ($1, $2, $3, $4)",
    )
    .persistent(false)
    .bind(format!("{s}_ins"))
    .bind(format!("{s}_upd"))
    .bind(format!("{s}_del"))
    .bind(format!("{s}_trunc"))
    .fetch_all(pool)
    .await?;

    let mut conn = pool.acquire().await?;
    sqlx::query("BEGIN")
        .persistent(false)
        .execute(&mut *conn)
        .await?;
    let res: Result<(), sqlx::Error> = async {
        sqlx::query("SET LOCAL lock_timeout = '2s'")
            .persistent(false)
            .execute(&mut *conn)
            .await?;
        for r in rows {
            let nsp: String = r.try_get("nspname")?;
            let rel: String = r.try_get("relname")?;
            let tg: String = r.try_get("tgname")?;
            let drop_sql = format!(
                "DROP TRIGGER IF EXISTS {} ON {}.{}",
                quote_ident(&tg),
                quote_ident(&nsp),
                quote_ident(&rel)
            );
            sqlx::query(&drop_sql)
                .persistent(false)
                .execute(&mut *conn)
                .await?;
        }
        sqlx::query(&format!("DROP SCHEMA IF EXISTS {s} CASCADE"))
            .persistent(false)
            .execute(&mut *conn)
            .await?;
        Ok(())
    }
    .await;
    match res {
        Ok(()) => {
            sqlx::query("COMMIT")
                .persistent(false)
                .execute(&mut *conn)
                .await?;
            Ok(())
        }
        Err(e) => {
            let _ = sqlx::query("ROLLBACK")
                .persistent(false)
                .execute(&mut *conn)
                .await;
            Err(e.into())
        }
    }
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn quote_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_schema_and_triggers_coalesce_pg_notify() {
        let base = base_schema_sql();
        assert!(base.contains("CREATE SEQUENCE IF NOT EXISTS pgliven.wake_ts"));

        let grants = runtime_role_grants_sql("pgliven_runtime", &[]);
        assert!(grants.contains("pgliven.wake_ts"));

        let table = TableInfo {
            relid: 12345,
            schema: "public".into(),
            name: "tasks".into(),
            relkind: "r".into(),
            pk_cols: vec!["id".into()],
            captured_cols: vec![CapturedColumn {
                name: "org_id".into(),
                pg_type: "text".into(),
                type_oid: 25,
            }],
        };
        let fn_sql = table_trigger_functions_sql(&table, 500);
        assert!(fn_sql.contains("pgliven.wake_ts"));
        assert!(fn_sql.contains("pg_try_advisory_xact_lock"));
        assert!(fn_sql.contains("pg_catalog.setval('pgliven.wake_ts'"));
        assert!(fn_sql.contains("pg_catalog.pg_notify('pgliven_wake', '')"));
    }
}
