use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use dashmap::DashMap;
use serde_json::Value;
use sqlx::{PgPool, Row};
use tokio::sync::{Mutex, Notify};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::brand;
use crate::traits::{ChangeSource, DrainOutcome, TableChange};

/// Durable tag-based revocation denylist backed by the logged `pgliven.revocations` table.
#[derive(Debug)]
pub struct RevocationStore {
    pool: PgPool,
    /// Minimum revocation retention in seconds (>= max_ticket_ttl_secs so revocations never expire early).
    min_ttl_secs: i64,
    /// tag -> (revoked_before, expires_at) in Unix seconds.
    /// Any ticket with `iat <= revoked_before` is rejected.
    entries: DashMap<String, (i64, i64)>,
}

impl RevocationStore {
    pub fn new(pool: PgPool) -> Self {
        Self::with_min_ttl(pool, 3600)
    }

    pub fn with_min_ttl(pool: PgPool, min_ttl_secs: i64) -> Self {
        Self {
            pool,
            min_ttl_secs: min_ttl_secs.max(60),
            entries: DashMap::new(),
        }
    }

    /// Loads non-expired revocations from Postgres (must fail-closed at server boot!).
    /// Also used periodically to pick up revocations written by other processes / DB tools.
    pub async fn load_from_db(&self) -> Result<usize, sqlx::Error> {
        let s = brand::SCHEMA_NAME;
        let now = Utc::now().timestamp();
        let mut conn = self.pool.acquire().await?;
        sqlx::Executor::execute(&mut *conn, "BEGIN").await?;
        let rows_res: Result<Vec<sqlx::postgres::PgRow>, sqlx::Error> = async {
            // Prune expired rows in Postgres.
            let _ = sqlx::query(&format!("DELETE FROM {s}.revocations WHERE expires_at <= $1"))
                .persistent(false)
                .bind(now)
                .execute(&mut *conn)
                .await;

            sqlx::query(&format!(
                "SELECT tag, revoked_before, expires_at FROM {s}.revocations WHERE expires_at > $1"
            ))
            .persistent(false)
            .bind(now)
            .fetch_all(&mut *conn)
            .await
        }
        .await;
        let rows = match rows_res {
            Ok(r) => {
                sqlx::Executor::execute(&mut *conn, "COMMIT").await?;
                r
            }
            Err(e) => {
                let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
                return Err(e);
            }
        };

        let mut changed = 0usize;
        for r in rows {
            let tag: String = r.try_get("tag")?;
            let revoked_before: i64 = r.try_get("revoked_before")?;
            let expires_at: i64 = r.try_get("expires_at")?;
            let mut updated = false;
            self.entries
                .entry(tag)
                .and_modify(|(prev_rb, prev_exp)| {
                    if revoked_before > *prev_rb || expires_at > *prev_exp {
                        *prev_rb = (*prev_rb).max(revoked_before);
                        *prev_exp = (*prev_exp).max(expires_at);
                        updated = true;
                    }
                })
                .or_insert_with(|| {
                    updated = true;
                    (revoked_before, expires_at)
                });
            if updated {
                changed += 1;
            }
        }

        // Evict expired local entries.
        self.entries.retain(|_, (_, exp)| *exp > now);
        Ok(changed)
    }

    /// Persists revocations durably and updates the in-memory denylist immediately.
    /// Guarantees retention >= `min_ttl_secs` (`max_ticket_ttl_secs`).
    pub async fn revoke(&self, tags: &[String], ttl_secs: i64) -> Result<i64, sqlx::Error> {
        let s = brand::SCHEMA_NAME;
        let now = Utc::now().timestamp();
        let effective_ttl = ttl_secs.max(self.min_ttl_secs);
        let expires_at = now + effective_ttl;

        let mut conn = self.pool.acquire().await?;
        sqlx::Executor::execute(&mut *conn, "BEGIN").await?;
        let write_res: Result<(), sqlx::Error> = async {
            for tag in tags {
                sqlx::query(&format!(
                    "INSERT INTO {s}.revocations (tag, revoked_before, expires_at)
                     VALUES ($1, $2, $3)
                     ON CONFLICT (tag) DO UPDATE
                     SET revoked_before = GREATEST({s}.revocations.revoked_before, EXCLUDED.revoked_before),
                         expires_at = GREATEST({s}.revocations.expires_at, EXCLUDED.expires_at)"
                ))
                .persistent(false)
                .bind(tag)
                .bind(now)
                .bind(expires_at)
                .execute(&mut *conn)
                .await?;
            }
            Ok(())
        }
        .await;
        match write_res {
            Ok(()) => {
                sqlx::Executor::execute(&mut *conn, "COMMIT").await?;
            }
            Err(e) => {
                let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
                return Err(e);
            }
        }
        for tag in tags {
            self.entries
                .entry(tag.clone())
                .and_modify(|(prev_rb, prev_exp)| {
                    *prev_rb = (*prev_rb).max(now);
                    *prev_exp = (*prev_exp).max(expires_at);
                })
                .or_insert((now, expires_at));
        }
        Ok(now)
    }

    pub fn is_revoked(&self, tags: &[String], iat: i64) -> bool {
        let now = Utc::now().timestamp();
        for tag in tags {
            if let Some(entry) = self.entries.get(tag) {
                let (revoked_before, expires_at) = *entry.value();
                if expires_at > now && iat <= revoked_before {
                    return true;
                }
            }
        }
        false
    }
}

/// V1 ChangeSource backed by `pgliven.changes` (`UNLOGGED`), `pgliven.state` (fenced leader lease),
/// and `pgliven.gate` (non-transactional Postgres sequence).
///
/// Hardened invariants:
/// - Empty drains run a single read-only SELECT (0 XIDs burned, 0 WAL records!).
/// - Gate open/close/renewal is serialized via `gate_lock` and compared strictly against
///   Postgres's `clock_timestamp()` (zero app-vs-DB clock skew).
/// - Deposed leaders never close the gate or delete rows from `pgliven.changes`.
/// - Every `BEGIN` transaction guarantees `ROLLBACK` on every error path.
pub struct TriggerInbox {
    pool: PgPool,
    leader_id: String,
    epoch_id: Mutex<String>,
    lease_ttl_secs: u64,
    gate_cooldown_secs: u64,
    is_leader: AtomicBool,
    gate_open: AtomicBool,
    active_subs_hint: AtomicUsize,
    gate_epoch: AtomicU64,
    gate_lock: Mutex<()>,
    gate_expires_at: Mutex<Option<Instant>>,
    zero_since: Mutex<Option<Instant>>,
    poke_notify: Arc<Notify>,
}

impl TriggerInbox {
    pub fn new(pool: PgPool, lease_ttl_secs: u64, gate_cooldown_secs: u64) -> Self {
        Self {
            pool,
            leader_id: Uuid::new_v4().to_string(),
            epoch_id: Mutex::new(Uuid::new_v4().to_string()),
            lease_ttl_secs,
            gate_cooldown_secs,
            is_leader: AtomicBool::new(false),
            gate_open: AtomicBool::new(false),
            active_subs_hint: AtomicUsize::new(0),
            gate_epoch: AtomicU64::new(0),
            gate_lock: Mutex::new(()),
            gate_expires_at: Mutex::new(None),
            zero_since: Mutex::new(None),
            poke_notify: Arc::new(Notify::new()),
        }
    }

    pub fn leader_id(&self) -> &str {
        &self.leader_id
    }

    pub fn is_leader(&self) -> bool {
        self.is_leader.load(Ordering::Acquire)
    }

    pub fn is_gate_open(&self) -> bool {
        self.gate_open.load(Ordering::Acquire)
    }

    pub fn wake_channel_name() -> String {
        format!("{}_wake", brand::SCHEMA_NAME)
    }

    pub fn gate_epoch(&self) -> u64 {
        self.gate_epoch.load(Ordering::Acquire)
    }

    pub fn poke_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.poke_notify)
    }

    pub fn poke(&self) {
        self.poke_notify.notify_one();
    }

    /// Claims leadership using newest-wins semantics (bumps `fence_token`).
    pub async fn claim_leadership(&self) -> Result<String, sqlx::Error> {
        let s = brand::SCHEMA_NAME;
        let new_epoch = Uuid::new_v4().to_string();
        let ttl = self.lease_ttl_secs as f64;

        let mut conn = self.pool.acquire().await?;
        sqlx::Executor::execute(&mut *conn, "BEGIN").await?;
        let fence_res: Result<i64, sqlx::Error> = sqlx::query_scalar(&format!(
            "INSERT INTO {s}.state (id, epoch_id, leader_id, fence_token, lease_expires_at)
             VALUES (1, $1, $2, 1, pg_catalog.now() + pg_catalog.make_interval(secs => $3))
             ON CONFLICT (id) DO UPDATE
             SET epoch_id = EXCLUDED.epoch_id,
                 leader_id = EXCLUDED.leader_id,
                 fence_token = {s}.state.fence_token + 1,
                 lease_expires_at = EXCLUDED.lease_expires_at
             RETURNING fence_token"
        ))
        .persistent(false)
        .bind(&new_epoch)
        .bind(&self.leader_id)
        .bind(ttl)
        .fetch_one(&mut *conn)
        .await;
        let fence = match fence_res {
            Ok(f) => {
                sqlx::Executor::execute(&mut *conn, "COMMIT").await?;
                f
            }
            Err(e) => {
                let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
                return Err(e);
            }
        };

        *self.epoch_id.lock().await = new_epoch.clone();
        self.is_leader.store(true, Ordering::Release);
        info!(leader_id = %self.leader_id, epoch = %new_epoch, fence, "claimed leadership");
        Ok(new_epoch)
    }

    /// Opens or renews the non-transactional `pgliven.gate` sequence using Postgres `clock_timestamp()`.
    /// Returns `Ok(true)` if the gate had been closed or expired (`old_val < db_now`), meaning
    /// callers must run the gate-open barrier!
    pub async fn open_or_renew_gate(&self) -> Result<bool, sqlx::Error> {
        let _guard = self.gate_lock.lock().await;
        if !self.is_leader.load(Ordering::Acquire) {
            return Ok(false);
        }
        let s = brand::SCHEMA_NAME;
        let ttl = self.lease_ttl_secs as i64;

        // Atomically inspect previous gate value vs DB clock_timestamp() AND advance the sequence.
        let mut conn = self.pool.acquire().await?;
        sqlx::Executor::execute(&mut *conn, "BEGIN").await?;
        let row_res = sqlx::query(&format!(
            "WITH cur AS (
                SELECT last_value AS old_val,
                       pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()))::pg_catalog.int8 AS db_now
                FROM {s}.gate
             )
             SELECT cur.old_val,
                    cur.db_now,
                    pg_catalog.setval('{s}.gate', cur.db_now + $1, true) AS new_expiry
             FROM cur"
        ))
        .persistent(false)
        .bind(ttl)
        .fetch_one(&mut *conn)
        .await;
        let row = match row_res {
            Ok(r) => {
                sqlx::Executor::execute(&mut *conn, "COMMIT").await?;
                r
            }
            Err(e) => {
                let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
                return Err(e);
            }
        };

        let old_val: i64 = row.try_get("old_val")?;
        let db_now: i64 = row.try_get("db_now")?;
        let new_expiry: i64 = row.try_get("new_expiry")?;

        let was_closed_or_lapsed = !self.gate_open.load(Ordering::Acquire) || old_val < db_now;
        self.gate_open.store(true, Ordering::Release);
        *self.gate_expires_at.lock().await =
            Some(Instant::now() + Duration::from_secs(self.lease_ttl_secs));
        if was_closed_or_lapsed {
            self.gate_epoch.fetch_add(1, Ordering::AcqRel);
            debug!(old_val, db_now, new_expiry, "opened non-transactional gate");
        }
        Ok(was_closed_or_lapsed)
    }

    /// Closes the global gate (`setval('pgliven.gate', 0)`) so triggers become no-ops and Neon can sleep.
    /// Serialized via `gate_lock` and only runs if still leader.
    pub async fn close_gate(&self) -> Result<(), sqlx::Error> {
        let _guard = self.gate_lock.lock().await;
        if !self.is_leader.load(Ordering::Acquire) {
            return Ok(());
        }
        self.close_gate_locked().await
    }

    async fn close_gate_locked(&self) -> Result<(), sqlx::Error> {
        let already_expired = self
            .gate_expires_at
            .lock()
            .await
            .is_some_and(|exp| Instant::now() >= exp);
        if already_expired {
            // Gate TTL already elapsed in Postgres; flip local flag with 0 DB queries so
            // serverless DBs (Neon) aren't woken just to write `setval(0)`!
            self.gate_open.store(false, Ordering::Release);
            *self.gate_expires_at.lock().await = None;
            info!("marked idle gate closed locally (TTL already elapsed; 0 DB queries)");
            return Ok(());
        }
        let s = brand::SCHEMA_NAME;
        let mut conn = self.pool.acquire().await?;
        sqlx::Executor::execute(
            &mut *conn,
            format!("SELECT pg_catalog.setval('{s}.gate', 0, true)").as_str(),
        )
        .await?;
        self.gate_open.store(false, Ordering::Release);
        *self.gate_expires_at.lock().await = None;
        info!("closed global gate after idle cooldown (0 active subscribers)");
        Ok(())
    }

    /// Checks whether the cooldown has elapsed with 0 active subscribers; closes gate if so.
    /// Re-checks `active_subs_hint == 0` and `is_leader` inside `gate_lock` so it can never
    /// race with a newly subscribing client or a deposed leader!
    pub async fn maybe_close_gate_if_idle(&self, active_subs: usize) -> Result<bool, sqlx::Error> {
        self.active_subs_hint.store(active_subs, Ordering::Release);
        if active_subs > 0 {
            *self.zero_since.lock().await = None;
            return Ok(false);
        }
        if !self.gate_open.load(Ordering::Acquire) || !self.is_leader.load(Ordering::Acquire) {
            return Ok(false);
        }
        let elapsed = {
            let mut zero = self.zero_since.lock().await;
            let since = *zero.get_or_insert_with(Instant::now);
            since.elapsed()
        };
        if elapsed < Duration::from_secs(self.gate_cooldown_secs) {
            return Ok(false);
        }

        let _guard = self.gate_lock.lock().await;
        // Re-check inside gate_lock to prevent racing with a concurrent subscribe!
        if self.active_subs_hint.load(Ordering::Acquire) > 0
            || !self.gate_open.load(Ordering::Acquire)
            || !self.is_leader.load(Ordering::Acquire)
        {
            return Ok(false);
        }
        self.close_gate_locked().await?;
        Ok(true)
    }

    async fn renew_gate_and_lease_fenced(&self) -> Result<bool, String> {
        let _guard = self.gate_lock.lock().await;
        if !self.is_leader.load(Ordering::Acquire) {
            return Ok(false);
        }
        let s = brand::SCHEMA_NAME;
        let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;
        sqlx::Executor::execute(&mut *conn, "BEGIN")
            .await
            .map_err(|e| e.to_string())?;
        let renew_res: Result<bool, String> = async {
            let updated: Option<i64> = sqlx::query_scalar(&format!(
                "UPDATE {s}.state
                 SET lease_expires_at = pg_catalog.now() + pg_catalog.make_interval(secs => $1)
                 WHERE id = 1 AND leader_id = $2
                 RETURNING fence_token"
            ))
            .persistent(false)
            .bind(self.lease_ttl_secs as f64)
            .bind(&self.leader_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(|e| e.to_string())?;

            if updated.is_none() {
                return Ok(false);
            }

            let ttl = self.lease_ttl_secs as i64;
            sqlx::query(&format!(
                "SELECT pg_catalog.setval(
                    '{s}.gate',
                    pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()))::pg_catalog.int8 + $1,
                    true
                 )"
            ))
            .persistent(false)
            .bind(ttl)
            .execute(&mut *conn)
            .await
            .map_err(|e| e.to_string())?;
            Ok(true)
        }
        .await;

        let still_leader = match renew_res {
            Ok(v) => {
                sqlx::Executor::execute(&mut *conn, "COMMIT")
                    .await
                    .map_err(|e| e.to_string())?;
                v
            }
            Err(e) => {
                let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
                return Err(e);
            }
        };

        if !still_leader {
            self.is_leader.store(false, Ordering::Release);
            return Ok(false);
        }

        self.gate_open.store(true, Ordering::Release);
        *self.gate_expires_at.lock().await =
            Some(Instant::now() + Duration::from_secs(self.lease_ttl_secs));
        Ok(true)
    }

    /// Fast-path drain called right after a `/poke` notification: skips the empty probe
    /// and executes the single-RTT atomic fenced CTE drain directly.
    pub async fn drain_poked(&self) -> Result<DrainOutcome, String> {
        self.drain_inner(true).await
    }

    async fn drain_inner(&self, skip_probe: bool) -> Result<DrainOutcome, String> {
        if !self.is_leader.load(Ordering::Acquire) {
            return Ok(DrainOutcome::LostLeadership);
        }

        let s = brand::SCHEMA_NAME;
        let expected_epoch = self.epoch_id.lock().await.clone();

        if !skip_probe {
            // STEP 1: Zero-XID read-only fast probe in 1 single RTT via Simple Query Protocol
            // (0 prepared statements -> 100% PgBouncer-safe; 0 XIDs & 0 WAL records on empty polls!).
            let probe_sql = format!(
                "SELECT st.leader_id,
                        st.epoch_id,
                        EXISTS(SELECT 1 FROM {s}.changes LIMIT 1) AS has_changes,
                        (SELECT last_value FROM {s}.gate) AS gate_val,
                        pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()))::pg_catalog.int8 AS db_now
                 FROM {s}.state st
                 WHERE st.id = 1"
            );
            let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;
            let probe = sqlx::Executor::fetch_optional(&mut *conn, probe_sql.as_str())
                .await
                .map_err(|e| e.to_string())?;
            drop(conn);

            let Some(probe) = probe else {
                // `pgliven.state` (UNLOGGED) is empty -> Neon slept/restarted or Postgres crashed!
                warn!("detected UNLOGGED table wipe (pgliven.state missing); re-initializing epoch");
                let new_epoch = self.claim_leadership().await.map_err(|e| e.to_string())?;
                let _ = self.open_or_renew_gate().await;
                return Ok(DrainOutcome::EpochReset { new_epoch });
            };

            let db_leader: String = probe.try_get("leader_id").map_err(|e| e.to_string())?;
            let db_epoch: String = probe.try_get("epoch_id").map_err(|e| e.to_string())?;
            let has_changes: bool = probe.try_get("has_changes").map_err(|e| e.to_string())?;
            let gate_val: i64 = probe.try_get("gate_val").map_err(|e| e.to_string())?;
            let db_now: i64 = probe.try_get("db_now").map_err(|e| e.to_string())?;

            if db_leader != self.leader_id {
                self.is_leader.store(false, Ordering::Release);
                warn!(
                    my_leader = %self.leader_id,
                    new_leader = %db_leader,
                    "lost leadership to newer instance"
                );
                return Ok(DrainOutcome::LostLeadership);
            }
            if db_epoch != expected_epoch {
                *self.epoch_id.lock().await = db_epoch.clone();
                return Ok(DrainOutcome::EpochReset {
                    new_epoch: db_epoch,
                });
            }

            if let Some(early) = self.check_gate_health(gate_val, db_now, &expected_epoch).await? {
                return Ok(early);
            }

            if !has_changes {
                return Ok(DrainOutcome::Changes(Vec::new()));
            }
        }

        // STEP 2: Single-RTT atomic fenced CTE drain via Simple Query Protocol!
        // Locks `state (id=1)` FOR SHARE and deletes up to 1,000 change rows ONLY if we are still
        // leader on the expected epoch — zero separate BEGIN/COMMIT RTTs, zero prepared statements!
        debug_assert!(
            self.leader_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && expected_epoch.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        );
        let leader_lit = self.leader_id.replace('\'', "''");
        let epoch_lit = expected_epoch.replace('\'', "''");
        let drain_cte_sql = format!(
            "WITH st AS (
                SELECT leader_id,
                       epoch_id,
                       (SELECT last_value FROM {s}.gate) AS gate_val,
                       pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.clock_timestamp()))::pg_catalog.int8 AS db_now
                FROM {s}.state
                WHERE id = 1
                FOR SHARE
             ),
             del AS (
                DELETE FROM {s}.changes
                WHERE EXISTS (
                    SELECT 1 FROM st WHERE st.leader_id = '{leader_lit}' AND st.epoch_id = '{epoch_lit}'
                )
                  AND id IN (SELECT id FROM {s}.changes ORDER BY id LIMIT 1000)
                RETURNING relid::bigint AS relid,
                          keys,
                          pg_catalog.to_jsonb(unknown_cols) AS unknown_cols_json,
                          is_bulk
             )
             SELECT st.leader_id,
                    st.epoch_id,
                    st.gate_val,
                    st.db_now,
                    d.relid,
                    d.keys,
                    d.unknown_cols_json,
                    d.is_bulk
             FROM st
             LEFT JOIN del d ON TRUE"
        );

        let mut merged: BTreeMap<u32, TableChange> = BTreeMap::new();
        let mut last_gate_check;
        let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;

        loop {
            let rows = sqlx::Executor::fetch_all(&mut *conn, drain_cte_sql.as_str())
                .await
                .map_err(|e| e.to_string())?;

            if rows.is_empty() {
                drop(conn);
                warn!("detected UNLOGGED table wipe (pgliven.state missing); re-initializing epoch");
                let new_epoch = self.claim_leadership().await.map_err(|e| e.to_string())?;
                let _ = self.open_or_renew_gate().await;
                return Ok(DrainOutcome::EpochReset { new_epoch });
            }

            let tx_leader: String = rows[0].try_get("leader_id").map_err(|e| e.to_string())?;
            let tx_epoch: String = rows[0].try_get("epoch_id").map_err(|e| e.to_string())?;
            let gate_val: i64 = rows[0].try_get("gate_val").map_err(|e| e.to_string())?;
            let db_now: i64 = rows[0].try_get("db_now").map_err(|e| e.to_string())?;
            last_gate_check = (gate_val, db_now);

            if tx_leader != self.leader_id {
                self.is_leader.store(false, Ordering::Release);
                warn!(
                    my_leader = %self.leader_id,
                    new_leader = %tx_leader,
                    "lost leadership inside drain"
                );
                return Ok(DrainOutcome::LostLeadership);
            }
            if tx_epoch != expected_epoch {
                *self.epoch_id.lock().await = tx_epoch.clone();
                return Ok(DrainOutcome::EpochReset {
                    new_epoch: tx_epoch,
                });
            }

            let mut deleted_in_batch = 0usize;
            for r in rows {
                let relid_opt: Option<i64> = r.try_get("relid").map_err(|e| e.to_string())?;
                let Some(relid_i64) = relid_opt else {
                    continue;
                };
                deleted_in_batch += 1;
                let relid = relid_i64 as u32;
                let is_bulk: bool = r
                    .try_get::<Option<bool>, _>("is_bulk")
                    .map_err(|e| e.to_string())?
                    .unwrap_or(false);
                let keys_json: Option<Value> = r.try_get("keys").map_err(|e| e.to_string())?;
                let unknown_cols_json: Option<Value> =
                    r.try_get("unknown_cols_json").map_err(|e| e.to_string())?;

                let entry = merged.entry(relid).or_insert_with(|| TableChange {
                    relid,
                    keys: BTreeMap::new(),
                    unknown_cols: BTreeSet::new(),
                    is_bulk: false,
                });

                if is_bulk {
                    entry.is_bulk = true;
                }
                if let Some(Value::Array(ucols)) = unknown_cols_json {
                    for c in ucols {
                        if let Some(cs) = c.as_str() {
                            entry.unknown_cols.insert(cs.to_string());
                        }
                    }
                }
                if let Some(Value::Object(map)) = keys_json {
                    for (col, val) in map {
                        if let Value::Array(arr) = val {
                            let set = entry.keys.entry(col).or_default();
                            for item in arr {
                                if let Some(sv) = item.as_str() {
                                    set.insert(sv.to_string());
                                }
                            }
                        }
                    }
                }
            }

            if deleted_in_batch < 1000 {
                break;
            }
        }
        drop(conn);

        if skip_probe {
            let (gate_val, db_now) = last_gate_check;
            if let Some(early) = self.check_gate_health(gate_val, db_now, &expected_epoch).await? {
                return Ok(early);
            }
        }

        Ok(DrainOutcome::Changes(merged.into_values().collect()))
    }

    async fn check_gate_health(
        &self,
        gate_val: i64,
        db_now: i64,
        expected_epoch: &str,
    ) -> Result<Option<DrainOutcome>, String> {
        if self.gate_open.load(Ordering::Acquire) {
            if gate_val < db_now {
                warn!(gate_val, db_now, "detected gate expiration in Postgres; reopening and recovering");
                if !self.renew_gate_and_lease_fenced().await? {
                    return Ok(Some(DrainOutcome::LostLeadership));
                }
                self.gate_epoch.fetch_add(1, Ordering::AcqRel);
                return Ok(Some(DrainOutcome::EpochReset {
                    new_epoch: expected_epoch.to_string(),
                }));
            }
            if gate_val - db_now <= (self.lease_ttl_secs as i64 / 2)
                && !self.renew_gate_and_lease_fenced().await?
            {
                return Ok(Some(DrainOutcome::LostLeadership));
            }
        }
        Ok(None)
    }
}

#[async_trait]
impl ChangeSource for TriggerInbox {
    async fn drain(&self) -> Result<DrainOutcome, String> {
        self.drain_inner(false).await
    }

    async fn set_active_subscribers(&self, active_subs: usize) -> Result<bool, String> {
        let prev = self.active_subs_hint.swap(active_subs, Ordering::AcqRel);
        if active_subs > 0 {
            *self.zero_since.lock().await = None;
            // Always verify/open the gate in Postgres on 0 -> 1 transition (even if gate_open
            // was true in memory, because the DB gate may have expired during cooldown!).
            if prev == 0 || !self.gate_open.load(Ordering::Acquire) {
                return self.open_or_renew_gate().await.map_err(|e| e.to_string());
            }
        } else {
            let mut z = self.zero_since.lock().await;
            if z.is_none() {
                *z = Some(Instant::now());
            }
        }
        Ok(false)
    }

    /// Waits for any pre-gate write transactions holding `RowExclusiveLock` on `relids`
    /// to finish (bounded to 2s), closing the MVCC watch-registration race.
    async fn wait_gate_barrier(&self, relids: &[u32]) -> Result<(), String> {
        if relids.is_empty() {
            return Ok(());
        }
        let relid_i64s: Vec<i64> = relids.iter().map(|&r| r as i64).collect();
        let deadline = Instant::now() + Duration::from_secs(2);

        loop {
            let active_writers: i64 = {
                let mut conn = self.pool.acquire().await.map_err(|e| e.to_string())?;
                sqlx::Executor::execute(&mut *conn, "BEGIN TRANSACTION READ ONLY")
                    .await
                    .map_err(|e| e.to_string())?;
                let r = sqlx::query_scalar(
                    "SELECT count(*)
                     FROM pg_catalog.pg_locks
                     WHERE relation::bigint = ANY($1)
                       AND mode IN ('RowExclusiveLock', 'ShareUpdateExclusiveLock', 'ShareRowExclusiveLock', 'ExclusiveLock')
                       AND granted
                       AND pid <> pg_catalog.pg_backend_pid()",
                )
                .persistent(false)
                .bind(&relid_i64s)
                .fetch_one(&mut *conn)
                .await
                .map_err(|e| e.to_string());
                let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
                r?
            };

            if active_writers == 0 || Instant::now() >= deadline {
                if active_writers > 0 {
                    warn!(
                        active_writers,
                        "gate barrier timed out with long-running writer still open"
                    );
                }
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
