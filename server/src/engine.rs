use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use dashmap::{DashMap, DashSet};
use futures_util::StreamExt;
use serde_json::Value;
use sqlx::{Column, PgPool, Row};
use thiserror::Error;
use tokio::sync::{Mutex, Notify, Semaphore, broadcast};
use tracing::{debug, info, warn};

use crate::canonical::canonical_hash_rows;
use crate::catalog::{self, TableInfo};
use crate::config::{Config, InstallMode};
pub use crate::diff::build_diff_event;
use crate::index::{QueryIndex, TableBinding, compute_query_id};
pub use crate::pg_codec::decode_pg_row_canonical;
use crate::pg_codec::{
    PreEncodedParam, bind_pre_encoded_params, pre_encode_params_for_sql,
};
use crate::setup;
use crate::sql_parse::{self, FilterValueSource};
use crate::ticket::{RlsClaims, TicketPayload};
use crate::traits::{
    ChangeSource, EncodedQueryEvent, FanoutBus, QueryEngine, QueryEvent, QueryId, TableChange,
};

/// Monotonic global version counter so version numbers never reset to 1 when a QueryEntry
/// is evicted and recreated (prevents stale reconnect version collisions!).
static GLOBAL_VERSION: AtomicU64 = AtomicU64::new(1);

const TABLE_CACHE_TTL: Duration = Duration::from_secs(30);
/// Short `lock_timeout` on the request path so `InstallMode::Auto` never stalls writes on a hot table.
const AUTO_INSTALL_LOCK_TIMEOUT: Duration = Duration::from_millis(200);

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("SQL validation failed: {0}")]
    Sql(#[from] sql_parse::SqlParseError),
    #[error("catalog error: {0}")]
    Catalog(#[from] catalog::CatalogError),
    #[error("setup error: {0}")]
    Setup(#[from] setup::SetupError),
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("table '{0}' does not have live triggers installed (add it to PGLIVEN_TABLES or run `pgliven sql`)")]
    TableNotInstalled(String),
    #[error("table '{0}' is in a schema not allowed for auto trigger install (add the schema to PGLIVEN_SCHEMAS or add the table to PGLIVEN_TABLES)")]
    SchemaNotAllowed(String),
    #[error("RLS role '{0}' is not in PGLIVEN_ALLOWED_RLS_ROLES")]
    DisallowedRlsRole(String),
    #[error("RLS setting '{0}' is not in PGLIVEN_ALLOWED_RLS_PREFIXES")]
    DisallowedRlsSetting(String),
    #[error("parameter binding error for ${index} ({pg_type}): {detail}")]
    ParamBind {
        index: usize,
        pg_type: String,
        detail: String,
    },
    #[error("unsupported result column type '{0}'")]
    UnsupportedColumnType(String),
    #[error("query returned more than max allowed rows ({0})")]
    RowLimitExceeded(usize),
    #[error("RLS claims require an explicit allowlisted `rls.role`")]
    MissingRlsRole,
    #[error("query execution failed: {0}")]
    QueryFailed(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunState {
    Idle,
    Running,
    RunningDirty,
}

struct QueryEntry {
    query_id: QueryId,
    sql: String,
    pre_encoded_params: Vec<PreEncodedParam>,
    pk_spec: Vec<String>,
    rls: Option<RlsClaims>,
    max_rows: usize,
    relids: Vec<u32>,
    has_order_by: bool,
    tx: broadcast::Sender<Arc<EncodedQueryEvent>>,
    state: Mutex<QueryMutableState>,
    done_notify: Notify,
    subscribers: AtomicU64,
}

#[derive(Debug, Clone)]
enum CachedQueryError {
    RowLimitExceeded(usize),
    UnsupportedColumnType(String),
    Other(String),
}

impl CachedQueryError {
    fn from_engine(err: &EngineError) -> Self {
        match err {
            EngineError::RowLimitExceeded(n) => Self::RowLimitExceeded(*n),
            EngineError::UnsupportedColumnType(t) => Self::UnsupportedColumnType(t.clone()),
            other => Self::Other(other.to_string()),
        }
    }

    fn into_engine(self) -> EngineError {
        match self {
            Self::RowLimitExceeded(n) => EngineError::RowLimitExceeded(n),
            Self::UnsupportedColumnType(t) => EngineError::UnsupportedColumnType(t),
            Self::Other(msg) => EngineError::QueryFailed(msg),
        }
    }
}

struct QueryMutableState {
    run_state: RunState,
    /// Monotonically increases each time a single-flight execution finishes (Ok or final Err).
    generation: u64,
    cached_rows: Option<Vec<Vec<Value>>>,
    cached_col_names: Vec<String>,
    cached_hash: Option<String>,
    version: u64,
    last_error: Option<CachedQueryError>,
}

struct CachedTable {
    info: TableInfo,
    installed_captured_cols: HashSet<String>,
    cached_at: Instant,
}

/// Result returned to the WebSocket handler upon subscribing.
pub enum SubscribeResponse {
    /// Browser's initial SSR hash (when `client_version` is None) or reconnect version matched -> 0 redundant rows.
    UpToDate {
        query_id: QueryId,
        version: u64,
        rx: broadcast::Receiver<Arc<EncodedQueryEvent>>,
    },
    /// First watcher or hash/version mismatch -> fresh rows returned immediately.
    Snapshot {
        query_id: QueryId,
        version: u64,
        rows: Vec<Vec<Value>>,
        rx: broadcast::Receiver<Arc<EncodedQueryEvent>>,
    },
}

/// V1 In-memory FanoutBus implementation with pre-serialized `Arc<EncodedQueryEvent>` fan-out.
pub struct InMemoryFanoutBus {
    channels: DashMap<QueryId, broadcast::Sender<Arc<EncodedQueryEvent>>>,
}

impl InMemoryFanoutBus {
    pub fn new() -> Self {
        Self {
            channels: DashMap::new(),
        }
    }

    pub fn register_channel(
        &self,
        query_id: QueryId,
        tx: broadcast::Sender<Arc<EncodedQueryEvent>>,
    ) {
        self.channels.insert(query_id, tx);
    }

    pub fn remove_channel(&self, query_id: &QueryId) {
        self.channels.remove(query_id);
    }
}

impl Default for InMemoryFanoutBus {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl FanoutBus for InMemoryFanoutBus {
    async fn publish(&self, query_id: &QueryId, event: QueryEvent) {
        if let Some(tx) = self.channels.get(query_id) {
            let encoded = Arc::new(EncodedQueryEvent::from_event(&event));
            let _ = tx.send(encoded);
        }
    }
}

/// V1 QueryEngine: unified single-flight dirty-flag debounced read-only Postgres re-query + diff engine.
pub struct LiveQueryEngine {
    pool: PgPool,
    setup_pool: PgPool,
    config: Arc<Config>,
    index: Arc<QueryIndex>,
    fanout: Arc<InMemoryFanoutBus>,
    change_source: Arc<dyn ChangeSource>,
    /// Short-held mutex guarding atomic `QueryEntry` attach + insert + remove (never held across `.await`).
    entries: std::sync::Mutex<HashMap<QueryId, Arc<QueryEntry>>>,
    /// Per-`QueryId` initialization mutex so N simultaneous first-subscribers coalesce to 1 DB setup!
    init_locks: DashMap<QueryId, Arc<Mutex<()>>>,
    /// Cached table metadata + installed trigger `captured_cols` keyed by `(schema, name)`.
    table_cache: DashMap<(Option<String>, String), CachedTable>,
    /// Deduplicates background trigger install retries after a request-path `lock_timeout`.
    pending_trigger_installs: DashSet<u32>,
    concurrency: Arc<Semaphore>,
}

impl LiveQueryEngine {
    pub fn new(
        pool: PgPool,
        setup_pool: PgPool,
        config: Arc<Config>,
        change_source: Arc<dyn ChangeSource>,
    ) -> Self {
        let max_conc = config.max_concurrent_queries.max(1);
        Self {
            pool,
            setup_pool,
            config,
            index: Arc::new(QueryIndex::new()),
            fanout: Arc::new(InMemoryFanoutBus::new()),
            change_source,
            entries: std::sync::Mutex::new(HashMap::new()),
            init_locks: DashMap::new(),
            table_cache: DashMap::new(),
            pending_trigger_installs: DashSet::new(),
            concurrency: Arc::new(Semaphore::new(max_conc)),
        }
    }

    pub fn query_relids(&self, query_id: &QueryId) -> Vec<u32> {
        let guard = self.entries.lock().unwrap();
        guard
            .get(query_id)
            .map(|e| e.relids.clone())
            .unwrap_or_default()
    }

    pub fn all_active_relids(&self) -> Vec<u32> {
        let guard = self.entries.lock().unwrap();
        let mut set = HashSet::new();
        for e in guard.values() {
            for &r in &e.relids {
                set.insert(r);
            }
        }
        set.into_iter().collect()
    }

    pub fn active_query_count(&self) -> usize {
        self.entries.lock().unwrap().len()
    }

    pub fn preload_tables(&self, tables: HashMap<u32, TableInfo>) {
        let now = Instant::now();
        for (_, info) in tables {
            let captured: HashSet<String> = info
                .captured_cols
                .iter()
                .map(|c| c.name.clone())
                .collect();
            let entry = CachedTable {
                info: info.clone(),
                installed_captured_cols: captured,
                cached_at: now,
            };
            self.table_cache
                .insert((Some(info.schema.clone()), info.name.clone()), entry);
        }
    }

    /// Invalidates cached table metadata (e.g., on schema change or wipe recovery).
    pub fn clear_table_cache(&self) {
        self.table_cache.clear();
    }

    /// Atomically tries to attach to an existing `QueryEntry` without touching Postgres catalog.
    fn try_attach_existing(
        &self,
        query_id: &QueryId,
    ) -> Option<(Arc<QueryEntry>, broadcast::Receiver<Arc<EncodedQueryEvent>>)> {
        let guard = self.entries.lock().unwrap();
        if let Some(existing) = guard.get(query_id) {
            existing.subscribers.fetch_add(1, Ordering::AcqRel);
            let rx = existing.tx.subscribe();
            Some((Arc::clone(existing), rx))
        } else {
            None
        }
    }

    /// Validates a ticket, registers it in the index BEFORE initial SELECT, and returns
    /// either `UpToDate` (when SSR hash or reconnect version matches) or a fresh `Snapshot`.
    pub async fn subscribe(
        self: &Arc<Self>,
        ticket: &TicketPayload,
        client_version: Option<u64>,
        fresh: bool,
    ) -> Result<SubscribeResponse, EngineError> {
        self.validate_rls(&ticket.rls)?;
        let parsed = sql_parse::parse_and_validate_select(&ticket.sql)?;

        let rls_role = ticket.rls.as_ref().and_then(|r| r.role.as_deref());
        let rls_claims = ticket.rls.as_ref().map(|r| &r.claims);
        let effective_max_rows = self.config.resolve_max_query_rows(ticket.max_rows);
        let query_id = compute_query_id(
            &ticket.sql,
            &ticket.params,
            &ticket.pk,
            rls_role,
            rls_claims,
            ticket.max_rows.map(|_| effective_max_rows),
        );

        // FAST PATH 1: Query already active -> 0 catalog queries, 0 lock contention!
        if let Some((existing, rx)) = self.try_attach_existing(&query_id) {
            return self
                .complete_existing_subscribe(query_id, existing, rx, ticket, client_version, fresh)
                .await;
        }

        // SLOW PATH (first subscriber for this QueryId):
        // Serialize concurrent first-subscribers for the SAME QueryId via per-QueryId mutex
        // so 50 simultaneous cold subscribers share 1 catalog resolve, 1 describe, 1 QueryEntry, 1 SELECT!
        struct InitLockCleanup<'a> {
            locks: &'a DashMap<QueryId, Arc<Mutex<()>>>,
            query_id: QueryId,
        }
        impl Drop for InitLockCleanup<'_> {
            fn drop(&mut self) {
                self.locks
                    .remove_if(&self.query_id, |_, lock| Arc::strong_count(lock) == 1);
            }
        }
        // Declared BEFORE `init_lock` and `_init_guard` so it drops LAST when strong_count == 1!
        let _init_cleanup = InitLockCleanup {
            locks: &self.init_locks,
            query_id: query_id.clone(),
        };
        let init_lock = self
            .init_locks
            .entry(query_id.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let _init_guard = init_lock.lock().await;

        // Re-check inside per-QueryId init lock (subscribers 2..=50 hit this immediately!).
        if let Some((existing, rx)) = self.try_attach_existing(&query_id) {
            drop(_init_guard);
            return self
                .complete_existing_subscribe(query_id, existing, rx, ticket, client_version, fresh)
                .await;
        }

        // Resolve all referenced tables (using short-TTL cache when available) and verify
        // installed triggers + frozen `captured_cols` (prevents schema-drift missed wakes!).
        let mut resolved_tables: Vec<(TableInfo, HashSet<String>)> =
            Vec::with_capacity(parsed.tables.len());
        for tref in &parsed.tables {
            let (info, installed_cols) = self
                .resolve_and_verify_table(tref.schema.as_deref(), &tref.name)
                .await?;
            resolved_tables.push((info, installed_cols));
        }

        // 1. Infer parameter OIDs & pre-encode binary parameter bytes in ONE pinned read-only tx
        //    (100% PgBouncer / Neon `-pooler` / Supavisor safe — zero `sqlx_s_N` prepared statements!).
        let pre_encoded_params =
            pre_encode_params_for_sql(&self.pool, &ticket.sql, &ticket.params).await?;

        // 2. Build sound table bindings using ONLY columns actually captured by the installed trigger,
        //    selecting the highest-selectivity column as primary index key + extra conjuncts!
        let filters_by_table = sql_parse::resolve_filter_tables(&parsed);
        let mut bindings: Vec<(u32, TableBinding)> = Vec::new();
        let mut relids = Vec::new();

        // Count resolved relids so mixed-qualification self-joins (`tasks t1 JOIN public.tasks t2`)
        // force Wildcard cleanly instead of overwriting `extra_conjuncts` for the same relid!
        let mut relid_counts: HashMap<u32, usize> = HashMap::new();
        for (tinfo, _) in &resolved_tables {
            *relid_counts.entry(tinfo.relid).or_insert(0) += 1;
        }
        let mut seen_relids: HashSet<u32> = HashSet::new();

        for (tidx, (tinfo, installed_cols)) in resolved_tables.iter().enumerate() {
            if !seen_relids.insert(tinfo.relid) {
                continue;
            }
            relids.push(tinfo.relid);
            if relid_counts.get(&tinfo.relid).copied().unwrap_or(0) > 1 {
                bindings.push((tinfo.relid, TableBinding::Wildcard));
                continue;
            }
            let mut candidates: Vec<(u8, usize, String, Vec<String>)> = Vec::new();

            if let Some(tfilters) = filters_by_table.get(&tidx) {
                for f in tfilters {
                    // Schema-drift guard: column must be BOTH statically capturable AND actually
                    // captured inside the installed trigger (`trigger_meta.captured_cols`)!
                    if !installed_cols.contains(&f.column) {
                        continue;
                    }
                    let Some(captured) = tinfo.captured_col(&f.column) else {
                        continue;
                    };
                    let mut norm_vals = Vec::new();
                    let mut all_ok = true;
                    for src in &f.values {
                        let raw_opt = match src {
                            FilterValueSource::Literal(s) => Some(s.as_str()),
                            FilterValueSource::Param(one_based) => ticket
                                .params
                                .get(one_based.saturating_sub(1))
                                .and_then(|o| o.as_deref()),
                        };
                        let Some(raw) = raw_opt else {
                            all_ok = false;
                            break;
                        };
                        match catalog::normalize_param_for_type(&self.pool, &captured.pg_type, raw)
                            .await
                        {
                            Ok(norm) => norm_vals.push(norm),
                            Err(_) => {
                                all_ok = false;
                                break;
                            }
                        }
                    }
                    if all_ok && !norm_vals.is_empty() {
                        let rank = catalog::column_selectivity_rank(&captured.pg_type);
                        candidates.push((rank, norm_vals.len(), f.column.clone(), norm_vals));
                    }
                }
            }

            let binding = if candidates.is_empty() {
                TableBinding::Wildcard
            } else {
                // Sort by selectivity DESC, then value count ASC (single `=` beats `IN (10 vals)`).
                candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
                let mut iter = candidates.into_iter();
                let (_, _, primary_col, primary_vals) = iter.next().unwrap();
                let mut extra_filters = Vec::new();
                let mut seen_cols = HashSet::from([primary_col.clone()]);
                for (_, _, col, vals) in iter {
                    if seen_cols.insert(col.clone()) {
                        extra_filters.push((col, vals.into_iter().collect()));
                    }
                }
                TableBinding::Keyed {
                    column: primary_col,
                    values: primary_vals,
                    extra_filters,
                }
            };

            bindings.push((tinfo.relid, binding));
        }

        let (tx, rx) = broadcast::channel(64);
        let entry = Arc::new(QueryEntry {
            query_id: query_id.clone(),
            sql: ticket.sql.clone(),
            pre_encoded_params,
            pk_spec: ticket.pk.clone(),
            rls: ticket.rls.clone(),
            max_rows: effective_max_rows,
            relids,
            has_order_by: parsed.has_order_by,
            tx: tx.clone(),
            state: Mutex::new(QueryMutableState {
                run_state: RunState::Idle,
                generation: 0,
                cached_rows: None,
                cached_col_names: Vec::new(),
                cached_hash: None,
                version: 0,
                last_error: None,
            }),
            done_notify: Notify::new(),
            subscribers: AtomicU64::new(1),
        });

        // CRITICAL INVARIANT: register in fanout, entries, & index BEFORE running initial SELECT
        // so any concurrent write committing mid-SELECT sets RunningDirty!
        {
            let mut guard = self.entries.lock().unwrap();
            self.fanout.register_channel(query_id.clone(), tx);
            guard.insert(query_id.clone(), Arc::clone(&entry));
            self.index.register(query_id.clone(), bindings);
        }

        // Run initial query through the UNIFIED single-flight path (immediate=true).
        let (version, rows) = match self.ensure_fresh_snapshot(&entry).await {
            Ok(v) => v,
            Err(e) => {
                self.unsubscribe(&query_id);
                return Err(e);
            }
        };

        // Release init_guard now that entry has a populated snapshot (subscribers 2..=50 can attach!).
        drop(_init_guard);

        // Only compare SSR hash on fresh initial hydration (`client_version.is_none() && !fresh`).
        if !fresh
            && client_version.is_none()
            && let Some(ssr_hash) = &ticket.hash
        {
            let state = entry.state.lock().await;
            if state.cached_hash.as_deref() == Some(ssr_hash.as_str()) {
                return Ok(SubscribeResponse::UpToDate {
                    query_id,
                    version,
                    rx,
                });
            }
        }

        Ok(SubscribeResponse::Snapshot {
            query_id,
            version,
            rows,
            rx,
        })
    }

    async fn complete_existing_subscribe(
        self: &Arc<Self>,
        query_id: QueryId,
        existing: Arc<QueryEntry>,
        rx: broadcast::Receiver<Arc<EncodedQueryEvent>>,
        ticket: &TicketPayload,
        client_version: Option<u64>,
        fresh: bool,
    ) -> Result<SubscribeResponse, EngineError> {
        {
            let state = existing.state.lock().await;
            if let (Some(rows), Some(cached_hash)) = (&state.cached_rows, &state.cached_hash) {
                if fresh {
                    // Explicit fresh snapshot requested (e.g. after bootId change or resync) ->
                    // NEVER honor original SSR hash (fixes A -> B -> A stale-state bug!).
                } else if let Some(cv) = client_version {
                    if cv == state.version {
                        return Ok(SubscribeResponse::UpToDate {
                            query_id,
                            version: state.version,
                            rx,
                        });
                    }
                } else if let Some(ssr_hash) = &ticket.hash {
                    if ssr_hash == cached_hash {
                        return Ok(SubscribeResponse::UpToDate {
                            query_id,
                            version: state.version,
                            rx,
                        });
                    }
                } else {
                    return Ok(SubscribeResponse::Snapshot {
                        query_id,
                        version: state.version,
                        rows: rows.clone(),
                        rx,
                    });
                }
            }
        }

        // Hash or reconnect version mismatch: run a fresh query through the unified single-flight path.
        // If it fails, ALWAYS decrement the subscriber count we just incremented!
        match self.ensure_fresh_snapshot(&existing).await {
            Ok((version, rows)) => Ok(SubscribeResponse::Snapshot {
                query_id,
                version,
                rows,
                rx,
            }),
            Err(e) => {
                self.unsubscribe(&query_id);
                Err(e)
            }
        }
    }

    /// Spawns a non-blocking gate-open confirmation barrier for newly activated tables.
    pub fn spawn_gate_confirmation(self: &Arc<Self>, relids: Vec<u32>) {
        if relids.is_empty() {
            return;
        }
        let engine = Arc::clone(self);
        tokio::spawn(async move {
            if let Err(e) = engine.change_source.wait_gate_barrier(&relids).await {
                warn!(error = %e, "gate barrier failed");
                return;
            }
            let changes: Vec<TableChange> = relids
                .into_iter()
                .map(|relid| TableChange {
                    relid,
                    keys: BTreeMap::new(),
                    unknown_cols: Default::default(),
                    is_bulk: true,
                })
                .collect();
            engine.notify_changes(changes).await;
        });
    }

    /// Atomically decrements subscriber count and removes the entry if it hits 0.
    pub fn unsubscribe(&self, query_id: &QueryId) {
        let mut guard = self.entries.lock().unwrap();
        let should_remove = if let Some(entry) = guard.get(query_id) {
            let prev = entry.subscribers.fetch_sub(1, Ordering::AcqRel);
            prev <= 1
        } else {
            false
        };

        if should_remove {
            guard.remove(query_id);
            self.index.unregister(query_id);
            self.fanout.remove_channel(query_id);
            drop(guard);
            // Clean up init_lock if nobody else is holding it.
            self.init_locks
                .remove_if(query_id, |_, lock| Arc::strong_count(lock) == 1);
        }
    }

    /// Re-validates a renewal ticket: ensures exact same `QueryId` without re-running SQL!
    pub fn verify_renewal_matches(
        &self,
        existing_query_id: &QueryId,
        new_ticket: &TicketPayload,
    ) -> Result<bool, EngineError> {
        self.validate_rls(&new_ticket.rls)?;
        let rls_role = new_ticket.rls.as_ref().and_then(|r| r.role.as_deref());
        let rls_claims = new_ticket.rls.as_ref().map(|r| &r.claims);
        let effective_max_rows = self.config.resolve_max_query_rows(new_ticket.max_rows);
        let new_qid = compute_query_id(
            &new_ticket.sql,
            &new_ticket.params,
            &new_ticket.pk,
            rls_role,
            rls_claims,
            new_ticket.max_rows.map(|_| effective_max_rows),
        );
        Ok(&new_qid == existing_query_id)
    }

    async fn resolve_and_verify_table(
        self: &Arc<Self>,
        schema: Option<&str>,
        name: &str,
    ) -> Result<(TableInfo, HashSet<String>), EngineError> {
        let cache_key = (schema.map(ToOwned::to_owned), name.to_string());
        if let Some(cached) = self.table_cache.get(&cache_key)
            && cached.cached_at.elapsed() < TABLE_CACHE_TTL
        {
            return Ok((cached.info.clone(), cached.installed_captured_cols.clone()));
        }

        let info = catalog::resolve_table(&self.pool, schema, name).await?;
        let (installed_cols, cacheable) = self.ensure_table_ready(&info).await?;
        if cacheable {
            let now = Instant::now();
            self.table_cache.insert(
                cache_key,
                CachedTable {
                    info: info.clone(),
                    installed_captured_cols: installed_cols.clone(),
                    cached_at: now,
                },
            );
            self.table_cache.insert(
                (Some(info.schema.clone()), info.name.clone()),
                CachedTable {
                    info: info.clone(),
                    installed_captured_cols: installed_cols.clone(),
                    cached_at: now,
                },
            );
        }
        Ok((info, installed_cols))
    }

    async fn ensure_table_ready(
        self: &Arc<Self>,
        table: &TableInfo,
    ) -> Result<(HashSet<String>, bool), EngineError> {
        if let Some(cols) = setup::get_installed_captured_cols(&self.pool, table.relid).await? {
            return Ok((cols.into_iter().collect(), true));
        }
        if self.config.install_mode == InstallMode::Auto {
            if !self.config.is_auto_install_schema_allowed(&table.schema) {
                return Err(EngineError::SchemaNotAllowed(table.qualified_ident()));
            }
            match setup::ensure_table_triggers_with_timeout(
                &self.setup_pool,
                table,
                self.config.bulk_distinct_key_threshold,
                AUTO_INSTALL_LOCK_TIMEOUT,
            )
            .await
            {
                Ok(_) => {
                    return Ok((
                        table.captured_cols.iter().map(|c| c.name.clone()).collect(),
                        true,
                    ));
                }
                Err(e) if e.is_lock_timeout() => {
                    warn!(
                        relid = table.relid,
                        table = %table.qualified_ident(),
                        "table busy during auto trigger install (lock_timeout); serving subscribe and retrying in background"
                    );
                    self.spawn_trigger_install_retry(table.clone());
                    // Register unkeyed/bulk listener and skip caching until background install lands.
                    return Ok((HashSet::new(), false));
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(EngineError::TableNotInstalled(table.qualified_ident()))
    }

    fn spawn_trigger_install_retry(self: &Arc<Self>, table: TableInfo) {
        if !self.pending_trigger_installs.insert(table.relid) {
            return;
        }
        let engine = Arc::clone(self);
        tokio::spawn(async move {
            let backoffs_ms = [500_u64, 1_000, 2_000, 4_000, 8_000, 15_000];
            for delay_ms in backoffs_ms {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                match setup::ensure_table_triggers_with_timeout(
                    &engine.setup_pool,
                    &table,
                    engine.config.bulk_distinct_key_threshold,
                    Duration::from_millis(500),
                )
                .await
                {
                    Ok(_) => {
                        info!(
                            relid = table.relid,
                            table = %table.qualified_ident(),
                            "background auto trigger install succeeded"
                        );
                        engine.clear_table_cache();
                        engine.pending_trigger_installs.remove(&table.relid);
                        // Catch up all active subscribers on this table after trigger lands.
                        engine
                            .notify_changes(vec![TableChange {
                                relid: table.relid,
                                keys: BTreeMap::new(),
                                unknown_cols: Default::default(),
                                is_bulk: true,
                            }])
                            .await;
                        return;
                    }
                    Err(e) if e.is_lock_timeout() => {
                        debug!(
                            relid = table.relid,
                            table = %table.qualified_ident(),
                            delay_ms,
                            "background trigger install hit lock_timeout, will retry"
                        );
                    }
                    Err(e) => {
                        warn!(
                            relid = table.relid,
                            table = %table.qualified_ident(),
                            error = %e,
                            "background auto trigger install failed"
                        );
                        break;
                    }
                }
            }
            engine.pending_trigger_installs.remove(&table.relid);
        });
    }

    fn validate_rls(&self, rls: &Option<RlsClaims>) -> Result<(), EngineError> {
        let Some(rls) = rls else {
            return Ok(());
        };
        if !rls.claims.is_empty() && rls.role.is_none() {
            return Err(EngineError::MissingRlsRole);
        }
        if let Some(role) = &rls.role
            && !self.config.allowed_rls_roles.iter().any(|r| r == role)
        {
            return Err(EngineError::DisallowedRlsRole(role.clone()));
        }
        for key in rls.claims.keys() {
            let allowed = self
                .config
                .allowed_rls_prefixes
                .iter()
                .any(|prefix| key.starts_with(prefix) && key.contains('.'));
            if !allowed {
                return Err(EngineError::DisallowedRlsSetting(key.clone()));
            }
        }
        Ok(())
    }

    /// Requests a fresh single-flight execution and awaits its completion.
    /// Guarantees a SELECT started AFTER this call completes and returns its `(version, rows)`.
    async fn ensure_fresh_snapshot(
        &self,
        entry: &Arc<QueryEntry>,
    ) -> Result<(u64, Vec<Vec<Value>>), EngineError> {
        let target_gen = {
            let mut st = entry.state.lock().await;
            match st.run_state {
                RunState::Idle => {
                    st.run_state = RunState::Running;
                    let target = st.generation + 1;
                    self.spawn_single_flight_worker(Arc::clone(entry), true);
                    target
                }
                RunState::Running => {
                    // An older run is already in-flight; mark dirty so a fresh run executes right after!
                    st.run_state = RunState::RunningDirty;
                    st.generation + 2
                }
                RunState::RunningDirty => {
                    // A fresh follow-up run is already queued after the current in-flight run.
                    st.generation + 2
                }
            }
        };

        loop {
            let notified = entry.done_notify.notified();
            {
                let st = entry.state.lock().await;
                if st.generation >= target_gen || st.run_state == RunState::Idle {
                    if let Some(err) = &st.last_error {
                        return Err(err.clone().into_engine());
                    }
                    if let Some(rows) = &st.cached_rows {
                        return Ok((st.version, rows.clone()));
                    }
                    return Err(EngineError::QueryFailed("query produced no result".into()));
                }
            }
            notified.await;
        }
    }

    /// Schedules a debounced/immediate single-flight re-evaluation for an active query.
    fn request_reeval(&self, entry: Arc<QueryEntry>, immediate: bool) {
        let pool = self.pool.clone();
        let config = Arc::clone(&self.config);
        let fanout = Arc::clone(&self.fanout);
        let concurrency = Arc::clone(&self.concurrency);

        tokio::spawn(async move {
            let should_spawn = {
                let mut st = entry.state.lock().await;
                match st.run_state {
                    RunState::Idle => {
                        st.run_state = RunState::Running;
                        true
                    }
                    RunState::Running => {
                        st.run_state = RunState::RunningDirty;
                        false
                    }
                    RunState::RunningDirty => false,
                }
            };

            if should_spawn {
                run_single_flight_loop(pool, config, fanout, concurrency, entry, immediate).await;
            }
        });
    }

    fn spawn_single_flight_worker(&self, entry: Arc<QueryEntry>, immediate: bool) {
        let pool = self.pool.clone();
        let config = Arc::clone(&self.config);
        let fanout = Arc::clone(&self.fanout);
        let concurrency = Arc::clone(&self.concurrency);

        tokio::spawn(async move {
            run_single_flight_loop(pool, config, fanout, concurrency, entry, immediate).await;
        });
    }
}

/// THE single unified query execution loop per `QueryEntry` (`Idle -> Running -> RunningDirty`).
/// Guarantees that at most ONE SQL execution is ever in flight for a given `QueryId`,
/// preventing older slow queries from overwriting newer state, and keeping successful retries!
async fn run_single_flight_loop(
    pool: PgPool,
    config: Arc<Config>,
    fanout: Arc<InMemoryFanoutBus>,
    concurrency: Arc<Semaphore>,
    entry: Arc<QueryEntry>,
    immediate_first: bool,
) {
    let debounce = Duration::from_millis(config.debounce_ms);
    if !immediate_first && !debounce.is_zero() {
        tokio::time::sleep(debounce).await;
    }

    let mut is_first_iter = true;
    loop {
        if !is_first_iter && !debounce.is_zero() {
            tokio::time::sleep(debounce).await;
        }
        is_first_iter = false;

        let exec_res = match execute_readonly_standalone(&pool, &config, &concurrency, &entry).await
        {
            Ok(res) => Ok(res),
            Err(e) => {
                // Retry transient DB errors once (skip retry on deterministic errors like RowLimitExceeded).
                let retryable = matches!(e, EngineError::Db(_));
                if retryable {
                    warn!(
                        query_id = %entry.query_id.0,
                        error = %e,
                        "re-query failed; retrying once after 250ms backoff"
                    );
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    execute_readonly_standalone(&pool, &config, &concurrency, &entry).await
                } else {
                    Err(e)
                }
            }
        };

        match exec_res {
            Ok((col_names, new_rows)) => {
                let new_hash = canonical_hash_rows(&new_rows);
                let (maybe_event, run_again) = {
                    let mut st = entry.state.lock().await;
                    let changed = st.cached_hash.as_deref() != Some(new_hash.as_str());
                    let ev = if changed {
                        let next_ver = GLOBAL_VERSION.fetch_add(1, Ordering::AcqRel);
                        st.version = next_ver;
                        let ev = st.cached_rows.as_ref().map(|old_rows| {
                            build_diff_event(
                                next_ver,
                                old_rows,
                                &new_rows,
                                &col_names,
                                &entry.pk_spec,
                                entry.has_order_by,
                            )
                        });
                        st.cached_rows = Some(new_rows);
                        st.cached_col_names = col_names;
                        st.cached_hash = Some(new_hash);
                        ev
                    } else {
                        None
                    };
                    st.last_error = None;
                    st.generation += 1;

                    if st.run_state == RunState::RunningDirty {
                        st.run_state = RunState::Running;
                        (ev, true)
                    } else {
                        st.run_state = RunState::Idle;
                        (ev, false)
                    }
                };

                if let Some(ev) = maybe_event {
                    fanout.publish(&entry.query_id, ev).await;
                }
                entry.done_notify.notify_waiters();

                if !run_again {
                    break;
                }
            }
            Err(e) => {
                warn!(query_id = %entry.query_id.0, error = %e, "query execution failed");
                let had_cached = {
                    let mut st = entry.state.lock().await;
                    let had = st.cached_rows.is_some();
                    st.last_error = Some(CachedQueryError::from_engine(&e));
                    st.generation += 1;
                    st.run_state = RunState::Idle;
                    had
                };
                entry.done_notify.notify_waiters();
                if had_cached {
                    fanout
                        .publish(
                            &entry.query_id,
                            QueryEvent::Resync {
                                reason: "query_error".into(),
                            },
                        )
                        .await;
                }
                break;
            }
        }
    }
}

#[async_trait]
impl QueryEngine for LiveQueryEngine {
    async fn notify_changes(&self, changes: Vec<TableChange>) {
        if changes.is_empty() {
            return;
        }
        let affected = self.index.match_changes(&changes);
        debug!(
            changes = changes.len(),
            affected_queries = affected.len(),
            "matched drained changes"
        );
        let entries_to_run: Vec<Arc<QueryEntry>> = {
            let guard = self.entries.lock().unwrap();
            affected
                .into_iter()
                .filter_map(|qid| guard.get(&qid).map(Arc::clone))
                .collect()
        };
        for entry in entries_to_run {
            self.request_reeval(entry, false);
        }
    }

    async fn recover_all_after_wipe(&self) {
        self.clear_table_cache();
        let entries_to_run: Vec<Arc<QueryEntry>> = {
            let guard = self.entries.lock().unwrap();
            guard.values().map(Arc::clone).collect()
        };
        let mut all_relids = HashSet::new();
        for entry in &entries_to_run {
            for &r in &entry.relids {
                all_relids.insert(r);
            }
        }
        let relid_vec: Vec<u32> = all_relids.into_iter().collect();
        let _ = self.change_source.wait_gate_barrier(&relid_vec).await;
        for entry in entries_to_run {
            self.request_reeval(entry, true);
        }
    }
}

async fn execute_readonly_standalone(
    pool: &PgPool,
    config: &Config,
    concurrency: &Semaphore,
    entry: &QueryEntry,
) -> Result<(Vec<String>, Vec<Vec<Value>>), EngineError> {
    let _permit = concurrency
        .acquire()
        .await
        .expect("concurrency semaphore never closed");

    let mut conn = pool.acquire().await?;
    // Single Simple Query batch: opens read-only tx + sets canonical session GUCs in 1 RTT (PgBouncer-safe!).
    let begin_sql = format!(
        "BEGIN TRANSACTION READ ONLY; \
         SET LOCAL statement_timeout = '{}ms'; \
         SET LOCAL TimeZone = 'UTC'; \
         SET LOCAL DateStyle = 'ISO'; \
         SET LOCAL IntervalStyle = 'postgres'; \
         SET LOCAL extra_float_digits = '1'",
        config.statement_timeout_ms
    );
    sqlx::Executor::execute(&mut *conn, begin_sql.as_str()).await?;

    // Every single statement after BEGIN is inside the ROLLBACK-guarded async block
    // so an error can NEVER return a connection in an aborted transaction to PgPool!
    let result: Result<(Vec<String>, Vec<Vec<Value>>), EngineError> = async {
        if let Some(rls) = &entry.rls {
            // Fold `role` + all RLS claims into ONE Postgres RTT (instead of 1 + K RTTs per re-query!).
            let mut settings: Vec<(&str, &str)> = Vec::with_capacity(
                usize::from(rls.role.is_some()) + rls.claims.len(),
            );
            if let Some(role) = &rls.role {
                settings.push(("role", role.as_str()));
            }
            for (k, v) in &rls.claims {
                settings.push((k.as_str(), v.as_str()));
            }
            if !settings.is_empty() {
                let mut exprs = Vec::with_capacity(settings.len());
                for i in 0..settings.len() {
                    let k_idx = i * 2 + 1;
                    let v_idx = i * 2 + 2;
                    exprs.push(format!("pg_catalog.set_config(${k_idx}, ${v_idx}, true)"));
                }
                let sql = format!("SELECT {}", exprs.join(", "));
                let mut q = sqlx::query(&sql).persistent(false);
                for (k, v) in settings {
                    q = q.bind(k).bind(v);
                }
                q.execute(&mut *conn).await?;
            }
        }

        let args = bind_pre_encoded_params(&entry.pre_encoded_params)?;
        let mut col_names: Vec<String> = Vec::new();
        let mut canonical_rows: Vec<Vec<Value>> = Vec::new();

        // Stream rows so exceeding `entry.max_rows` aborts early without OOMing!
        {
            let mut stream = sqlx::query_with(&entry.sql, args)
                .persistent(false)
                .fetch(&mut *conn);
            while let Some(row_res) = stream.next().await {
                let row = row_res?;
                if canonical_rows.len() >= entry.max_rows {
                    return Err(EngineError::RowLimitExceeded(entry.max_rows));
                }
                if col_names.is_empty() {
                    col_names = row
                        .columns()
                        .iter()
                        .map(|c| c.name().to_string())
                        .collect();
                }
                canonical_rows.push(decode_pg_row_canonical(&row)?);
            }
        }

        Ok((col_names, canonical_rows))
    }
    .await;

    // ALWAYS end with ROLLBACK to guarantee zero session-state leakage & clean pool connections!
    let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;

    result
}
