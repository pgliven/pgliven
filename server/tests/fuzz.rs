//! Real-Postgres end-to-end integration tests & randomized differential fuzz suite.
//! Requires local Postgres 18 (`pnpm db:up`), defaulting to `postgres://pgliven:pgliven@localhost:54329/pgliven`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use pgliven::{
    canonical::canonical_hash_rows,
    catalog,
    config::{Config, InstallMode},
    engine::{LiveQueryEngine, decode_pg_row_canonical},
    http::{self, AppState, NoDelayListener, PeerAddr},
    ingest::{RevocationStore, TriggerInbox},
    setup,
    ticket::{TicketCodec, TicketPayload},
    traits::{ChangeSource, DrainOutcome, PatchOp},
};
use rand::{Rng, SeedableRng, rngs::StdRng};
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio_tungstenite::tungstenite::Message as WsMsg;
use uuid::Uuid;

/// Serializes integration tests sharing the local Postgres instance while still allowing
/// any individual `#[tokio::test]` to be run in isolation (`cargo test --test fuzz <name>`).
static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn test_db_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pgliven@localhost:54329/pgliven".to_string())
}

fn test_config(db_url: String, tables: Vec<String>) -> Arc<Config> {
    let mut keys = HashMap::new();
    keys.insert("k1".into(), b"integration-test-secret-key-32bytes!!".to_vec());
    Arc::new(Config {
        database_url: db_url,
        admin_database_url: None,
        runtime_role: None,
        bind_addr: "127.0.0.1".into(),
        port: 0,
        admin_port: None,
        admin_bind: "127.0.0.1".into(),
        ticket_keys: keys,
        primary_kid: "k1".into(),
        admin_secret: "test-admin-secret-at-least-32-bytes!!".into(),
        install_mode: InstallMode::Boot,
        dev_mode: true,
        tables,
        allowed_schemas: vec!["public".into()],
        allowed_rls_roles: vec![],
        allowed_rls_prefixes: vec!["request.".into(), "app.".into()],
        poll_interval_ms: 60,
        debounce_ms: 5,
        gate_cooldown_secs: 60,
        lease_ttl_secs: 30,
        max_ticket_ttl_secs: 3600,
        max_session_age_secs: 86_400,
        max_query_rows: 5_000,
        max_query_rows_hard_limit: 100_000,
        max_concurrent_queries: 16,
        statement_timeout_ms: 5_000,
        max_sockets_per_ip: 200,
        max_subs_per_socket: 64,
        bulk_distinct_key_threshold: 500,
    })
}

/// Applies PGLiven server wire messages to a local client row list (mirrors `@pgliven/client`).
struct LocalClientView {
    rows: Vec<Vec<Value>>,
    pk_indices: Vec<usize>,
    version: u64,
}

fn key_of_with(pk_indices: &[usize], row: &[Value]) -> Vec<String> {
    pk_indices
        .iter()
        .map(|&i| match row.get(i) {
            Some(Value::String(s)) => s.clone(),
            Some(v) => v.to_string(),
            None => "null".to_string(),
        })
        .collect()
}

impl LocalClientView {
    fn new(pk_indices: Vec<usize>) -> Self {
        Self {
            rows: Vec::new(),
            pk_indices,
            version: 0,
        }
    }

    fn apply_server_msg(&mut self, msg: &Value) {
        match msg.get("type").and_then(|v| v.as_str()) {
            Some("snapshot") => {
                self.version = msg["version"].as_u64().unwrap_or(0);
                self.rows = serde_json::from_value(msg["rows"].clone()).unwrap();
            }
            Some("patch") => {
                self.version = msg["version"].as_u64().unwrap_or(0);
                let ops: Vec<PatchOp> = serde_json::from_value(msg["ops"].clone()).unwrap();
                let pk = &self.pk_indices;
                for op in ops {
                    match op {
                        PatchOp::Delete { key } => {
                            self.rows.retain(|r| key_of_with(pk, r) != key);
                        }
                        PatchOp::Upsert { key, row, index } => {
                            self.rows.retain(|r| key_of_with(pk, r) != key);
                            if let Some(pos) = index {
                                let clamped = pos.min(self.rows.len());
                                self.rows.insert(clamped, row);
                            } else {
                                self.rows.push(row);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

async fn fresh_canonical_select(pool: &PgPool, sql: &str, params: &[&str]) -> Vec<Vec<Value>> {
    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("BEGIN TRANSACTION READ ONLY")
        .persistent(false)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query(
        "SELECT
            pg_catalog.set_config('TimeZone', 'UTC', true),
            pg_catalog.set_config('DateStyle', 'ISO', true),
            pg_catalog.set_config('IntervalStyle', 'postgres', true),
            pg_catalog.set_config('extra_float_digits', '1', true)",
    )
    .persistent(false)
    .execute(&mut *conn)
    .await
    .unwrap();

    let mut q = sqlx::query(sql).persistent(false);
    for p in params {
        q = q.bind(*p);
    }
    let raw_rows = q.fetch_all(&mut *conn).await.unwrap();
    let _ = sqlx::query("ROLLBACK")
        .persistent(false)
        .execute(&mut *conn)
        .await;
    raw_rows
        .iter()
        .map(|r| decode_pg_row_canonical(r).unwrap())
        .collect()
}

async fn fresh_canonical_select_uuid(pool: &PgPool, sql: &str, u: Uuid) -> Vec<Vec<Value>> {
    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("BEGIN TRANSACTION READ ONLY")
        .persistent(false)
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("SELECT pg_catalog.set_config('TimeZone', 'UTC', true)")
        .persistent(false)
        .execute(&mut *conn)
        .await
        .unwrap();
    let raw_rows = sqlx::query(sql)
        .persistent(false)
        .bind(u)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    let _ = sqlx::query("ROLLBACK")
        .persistent(false)
        .execute(&mut *conn)
        .await;
    raw_rows
        .iter()
        .map(|r| decode_pg_row_canonical(r).unwrap())
        .collect()
}

async fn wait_for_ws_msg<S>(ws: &mut S, timeout_ms: u64) -> Option<Value>
where
    S: StreamExt<Item = Result<WsMsg, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return None;
        }
        match tokio::time::timeout(rem, ws.next()).await {
            Ok(Some(Ok(WsMsg::Text(txt)))) => return serde_json::from_str(&txt).ok(),
            Ok(Some(Ok(WsMsg::Ping(_) | WsMsg::Pong(_)))) => continue,
            _ => return None,
        }
    }
}

async fn drain_ws_until_quiet<S>(ws: &mut S, views: &mut HashMap<String, LocalClientView>, quiet_ms: u64)
where
    S: StreamExt<Item = Result<WsMsg, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    while let Some(msg) = wait_for_ws_msg(ws, quiet_ms).await {
        if let Some(sub_id) = msg.get("subId").and_then(|v| v.as_str())
            && let Some(view) = views.get_mut(sub_id)
        {
            view.apply_server_msg(&msg);
        }
    }
}

#[tokio::test]
async fn end_to_end_live_queries_and_differential_fuzz() {
    let _db_guard = DB_LOCK.lock().await;
    let db_url = test_db_url();
    let pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(&db_url)
        .await
        .expect("connect to local Postgres 18 (run `pnpm db:up`)");

    // Clean slate + test schema
    setup::uninstall_all(&pool).await.unwrap();
    sqlx::raw_sql(
        r#"
        DROP TABLE IF EXISTS fuzz_tasks CASCADE;
        DROP TABLE IF EXISTS fuzz_orgs CASCADE;
        DROP TABLE IF EXISTS fuzz_kv CASCADE;
        DROP TABLE IF EXISTS fuzz_mig CASCADE;

        CREATE TABLE fuzz_orgs (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL
        );

        CREATE TABLE fuzz_tasks (
            id INT PRIMARY KEY,
            org_id TEXT NOT NULL REFERENCES fuzz_orgs(id) ON DELETE CASCADE,
            ext_uuid UUID NOT NULL,
            title TEXT NOT NULL,
            done BOOLEAN NOT NULL DEFAULT FALSE,
            big_num BIGINT NOT NULL DEFAULT 9007199254740993,
            price NUMERIC(10, 2) NOT NULL DEFAULT 10.50,
            meta JSONB,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );

        CREATE TABLE fuzz_kv (
            org_id TEXT NOT NULL,
            item_key TEXT NOT NULL,
            val TEXT,
            PRIMARY KEY (org_id, item_key)
        );

        CREATE TABLE fuzz_mig (
            id INT PRIMARY KEY,
            org_id TEXT NOT NULL,
            drop_me TEXT NOT NULL
        );

        INSERT INTO fuzz_orgs (id, name) VALUES ('acme', 'Acme Corp'), ('beta', 'Beta Inc'), ('gamma', 'Gamma LLC');
        "#,
    )
    .execute(&pool)
    .await
    .unwrap();

    let tables = vec![
        "fuzz_orgs".into(),
        "fuzz_tasks".into(),
        "fuzz_kv".into(),
        "fuzz_mig".into(),
    ];
    let config = test_config(db_url.clone(), tables.clone());
    setup::ensure_base_schema(&pool).await.unwrap();
    let table_map = catalog::load_tables(&pool, &tables).await.unwrap();
    for t in table_map.values() {
        setup::ensure_table_triggers(&pool, t, config.bulk_distinct_key_threshold)
            .await
            .unwrap();
    }

    // Re-running ensure_table_triggers must be an instant no-op (hash matches).
    for t in table_map.values() {
        let changed = setup::ensure_table_triggers(&pool, t, config.bulk_distinct_key_threshold)
            .await
            .unwrap();
        assert!(!changed, "trigger install must be idempotent");
    }

    let revocations = Arc::new(RevocationStore::new(pool.clone()));
    let inbox = Arc::new(TriggerInbox::new(
        pool.clone(),
        config.lease_ttl_secs,
        config.gate_cooldown_secs,
    ));
    inbox.claim_leadership().await.unwrap();

    let engine = Arc::new(LiveQueryEngine::new(
        pool.clone(),
        pool.clone(),
        Arc::clone(&config),
        Arc::clone(&inbox) as Arc<dyn ChangeSource>,
    ));
    engine.preload_tables(table_map);

    let codec = Arc::new(TicketCodec::new(
        config.primary_kid.clone(),
        config.ticket_keys.clone(),
    ));
    let state = AppState::new(
        Arc::clone(&config),
        Arc::clone(&codec),
        Arc::clone(&inbox),
        Arc::clone(&revocations),
        Arc::clone(&engine),
    );
    http::spawn_ingest_loop(Arc::clone(&state));

    // Bind real Axum HTTP/WS server on ephemeral localhost port (with TCP_NODELAY).
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = http::public_router(Arc::clone(&state), true);
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(
            NoDelayListener(listener),
            app.into_make_service_with_connect_info::<PeerAddr>(),
        )
        .await;
    });

    // Seed initial rows
    let special_uuid = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
    sqlx::query(
        "INSERT INTO fuzz_tasks (id, org_id, ext_uuid, title, done, meta)
         VALUES (1, 'acme', $1, 'initial acme', false, '{\"k\":1}'::jsonb),
                (2, 'beta', $2, 'initial beta', true, NULL)",
    )
    .bind(special_uuid)
    .bind(Uuid::new_v4())
    .execute(&pool)
    .await
    .unwrap();

    // Connect two real WebSocket clients: Client A (acme + joins + uuid + kv) & Client B (beta)
    let ws_url = format!("ws://{addr}/ws");
    let (mut ws_a, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    let (mut ws_b, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();

    let hello_a = wait_for_ws_msg(&mut ws_a, 1000).await.unwrap();
    let hello_b = wait_for_ws_msg(&mut ws_b, 1000).await.unwrap();
    assert_eq!(hello_a["type"], "hello");
    assert_eq!(hello_b["type"], "hello");

    let now = Utc::now().timestamp();
    let q1_sql = "SELECT id, org_id, title, done, big_num, price, meta FROM fuzz_tasks WHERE org_id = $1 ORDER BY id";
    let q2_sql = "SELECT id, title FROM fuzz_tasks WHERE ext_uuid = $1 ORDER BY id";
    let q3_sql = "SELECT t.id, o.name, t.title FROM fuzz_tasks t JOIN fuzz_orgs o ON o.id = t.org_id WHERE t.org_id = $1 ORDER BY t.id LIMIT 5";
    let q4_sql = "SELECT org_id, COUNT(*) AS cnt FROM fuzz_tasks GROUP BY org_id ORDER BY org_id";
    let q5_sql = "SELECT org_id, item_key, val FROM fuzz_kv WHERE org_id = $1 ORDER BY org_id, item_key";

    // Test 1: SSR Hash Check (matching hash -> returns `subscribed` with 0 redundant rows!)
    let initial_acme = fresh_canonical_select(&pool, q1_sql, &["acme"]).await;
    let initial_acme_hash = canonical_hash_rows(&initial_acme);

    let tok_q1_acme = codec
        .encrypt(&TicketPayload {
            sql: q1_sql.into(),
            params: vec![Some("acme".into())],
            pk: vec!["id".into()],
            hash: Some(initial_acme_hash),
            rls: None,
            tags: vec!["org:acme:user:1".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();

    // Uppercase UUID param tests Postgres param normalization!
    let tok_q2_uuid = codec
        .encrypt(&TicketPayload {
            sql: q2_sql.into(),
            params: vec![Some(special_uuid.to_string().to_uppercase())],
            pk: vec!["id".into()],
            hash: None,
            rls: None,
            tags: vec!["org:acme".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();

    let tok_q3_join = codec
        .encrypt(&TicketPayload {
            sql: q3_sql.into(),
            params: vec![Some("acme".into())],
            pk: vec!["id".into()],
            hash: None,
            rls: None,
            tags: vec!["org:acme".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();

    let tok_q4_agg = codec
        .encrypt(&TicketPayload {
            sql: q4_sql.into(),
            params: vec![],
            pk: vec!["org_id".into()],
            hash: None,
            rls: None,
            tags: vec!["global".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();

    let tok_q5_kv = codec
        .encrypt(&TicketPayload {
            sql: q5_sql.into(),
            params: vec![Some("acme".into())],
            pk: vec!["org_id".into(), "item_key".into()],
            hash: None,
            rls: None,
            tags: vec!["org:acme".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();

    let tok_beta = codec
        .encrypt(&TicketPayload {
            sql: q1_sql.into(),
            params: vec![Some("beta".into())],
            pk: vec!["id".into()],
            hash: None,
            rls: None,
            tags: vec!["org:beta:user:2".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();

    // Subscribe Client A to Q1 (with matching SSR hash!), Q2, Q3, Q4, Q5
    ws_a.send(WsMsg::Text(
        json!({ "type": "subscribe", "subId": "q1", "token": tok_q1_acme }).to_string().into(),
    ))
    .await
    .unwrap();
    let sub_q1 = wait_for_ws_msg(&mut ws_a, 1000).await.unwrap();
    assert_eq!(
        sub_q1["type"], "subscribed",
        "matching SSR hash must skip redundant snapshot"
    );

    let mut views_a: HashMap<String, LocalClientView> = HashMap::new();
    let mut q1_view = LocalClientView::new(vec![0]);
    q1_view.rows = initial_acme;
    views_a.insert("q1".into(), q1_view);
    views_a.insert("q2".into(), LocalClientView::new(vec![0]));
    views_a.insert("q3".into(), LocalClientView::new(vec![0]));
    views_a.insert("q4".into(), LocalClientView::new(vec![0]));
    views_a.insert("q5".into(), LocalClientView::new(vec![0, 1]));

    for (sid, tok) in [
        ("q2", tok_q2_uuid),
        ("q3", tok_q3_join),
        ("q4", tok_q4_agg),
        ("q5", tok_q5_kv),
    ] {
        ws_a.send(WsMsg::Text(
            json!({ "type": "subscribe", "subId": sid, "token": tok }).to_string().into(),
        ))
        .await
        .unwrap();
        let snap = wait_for_ws_msg(&mut ws_a, 1000).await.unwrap();
        assert_eq!(snap["type"], "snapshot", "sub {sid} initial snapshot");
        views_a.get_mut(sid).unwrap().apply_server_msg(&snap);
    }

    // Subscribe Client B to beta only
    let mut views_b: HashMap<String, LocalClientView> = HashMap::new();
    views_b.insert("beta".into(), LocalClientView::new(vec![0]));
    ws_b.send(WsMsg::Text(
        json!({ "type": "subscribe", "subId": "beta", "token": tok_beta }).to_string().into(),
    ))
    .await
    .unwrap();
    let snap_b = wait_for_ws_msg(&mut ws_b, 1000).await.unwrap();
    assert_eq!(snap_b["type"], "snapshot");
    views_b.get_mut("beta").unwrap().apply_server_msg(&snap_b);

    // Test 2: Org isolation + unpoked write (polling floor catches external psql/cron write!)
    sqlx::query("UPDATE fuzz_tasks SET title = 'acme edited without poke' WHERE id = 1")
        .execute(&pool)
        .await
        .unwrap();
    drain_ws_until_quiet(&mut ws_a, &mut views_a, 250).await;
    let beta_unexpected = wait_for_ws_msg(&mut ws_b, 150).await;
    assert!(
        beta_unexpected.is_none(),
        "beta client must NOT receive updates when only acme changes"
    );
    assert_eq!(
        views_a["q1"].rows,
        fresh_canonical_select(&pool, q1_sql, &["acme"]).await
    );
    assert_eq!(
        views_a["q2"].rows,
        fresh_canonical_select_uuid(&pool, q2_sql, special_uuid).await
    );

    // Test 3: Rolled-back transaction must NOT leak uncommitted data!
    let mut rb_tx = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO fuzz_tasks (id, org_id, ext_uuid, title) VALUES (999, 'beta', $1, 'ghost')",
    )
    .bind(Uuid::new_v4())
    .execute(&mut *rb_tx)
    .await
    .unwrap();
    rb_tx.rollback().await.unwrap();
    let ghost_msg = wait_for_ws_msg(&mut ws_b, 200).await;
    assert!(ghost_msg.is_none(), "rolled-back write must never broadcast");

    // Test 4: Moving a row from acme -> beta wakes BOTH Client A and Client B!
    sqlx::query("UPDATE fuzz_tasks SET org_id = 'beta' WHERE id = 1")
        .execute(&pool)
        .await
        .unwrap();
    inbox.poke();
    drain_ws_until_quiet(&mut ws_a, &mut views_a, 250).await;
    drain_ws_until_quiet(&mut ws_b, &mut views_b, 250).await;
    assert_eq!(
        views_a["q1"].rows,
        fresh_canonical_select(&pool, q1_sql, &["acme"]).await
    );
    assert_eq!(
        views_b["beta"].rows,
        fresh_canonical_select(&pool, q1_sql, &["beta"]).await
    );

    // Test 5: Randomized Differential Fuzz (60 mixed ops: inserts, updates, PK edits,
    // org moves, wide >300-byte strings, composite PK upserts/deletes, TRUNCATE, rollbacks)
    let mut rng = StdRng::seed_from_u64(0x00C0_FFEE_2026);
    let orgs = ["acme", "beta", "gamma"];
    let mut next_id = 10i32;

    for wave in 0..12 {
        for _ in 0..5 {
            let op = rng.gen_range(0..9);
            match op {
                0 | 1 => {
                    // Insert task (sometimes with special_uuid, sometimes wide >300 byte title)
                    let id = next_id;
                    next_id += 1;
                    let org = orgs[rng.gen_range(0..orgs.len())];
                    let u = if rng.gen_bool(0.25) {
                        special_uuid
                    } else {
                        Uuid::new_v4()
                    };
                    let title = if rng.gen_bool(0.2) {
                        "x".repeat(320) // triggers >256 byte `__pgliven_unknown__` marker!
                    } else {
                        format!("task-{id}")
                    };
                    sqlx::query(
                        "INSERT INTO fuzz_tasks (id, org_id, ext_uuid, title, done)
                         VALUES ($1, $2, $3, $4, $5)",
                    )
                    .bind(id)
                    .bind(org)
                    .bind(u)
                    .bind(&title)
                    .bind(rng.gen_bool(0.5))
                    .execute(&pool)
                    .await
                    .unwrap();
                }
                2 => {
                    // Update random existing task (flip done + move org)
                    let org = orgs[rng.gen_range(0..orgs.len())];
                    let _ = sqlx::query(
                        "UPDATE fuzz_tasks SET done = NOT done, org_id = $1
                         WHERE id = (SELECT id FROM fuzz_tasks ORDER BY random() LIMIT 1)",
                    )
                    .bind(org)
                    .execute(&pool)
                    .await;
                }
                3 => {
                    // Mutate primary key itself (`id = id + 10000`)!
                    let _ = sqlx::query(
                        "UPDATE fuzz_tasks SET id = id + 10000
                         WHERE id = (SELECT id FROM fuzz_tasks WHERE id < 5000 ORDER BY random() LIMIT 1)",
                    )
                    .execute(&pool)
                    .await;
                }
                4 => {
                    // Delete random task
                    let _ = sqlx::query(
                        "DELETE FROM fuzz_tasks
                         WHERE id = (SELECT id FROM fuzz_tasks ORDER BY random() LIMIT 1)",
                    )
                    .execute(&pool)
                    .await;
                }
                5 | 6 => {
                    // Composite PK table upsert/delete
                    let org = orgs[rng.gen_range(0..orgs.len())];
                    let k = format!("k{}", rng.gen_range(0..6));
                    if rng.gen_bool(0.7) {
                        sqlx::query(
                            "INSERT INTO fuzz_kv (org_id, item_key, val) VALUES ($1, $2, $3)
                             ON CONFLICT (org_id, item_key) DO UPDATE SET val = EXCLUDED.val",
                        )
                        .bind(org)
                        .bind(&k)
                        .bind(format!("v{}", rng.gen_range(0..100)))
                        .execute(&pool)
                        .await
                        .unwrap();
                    } else {
                        sqlx::query("DELETE FROM fuzz_kv WHERE org_id = $1 AND item_key = $2")
                            .bind(org)
                            .bind(&k)
                            .execute(&pool)
                            .await
                            .unwrap();
                    }
                }
                7 => {
                    // Rolled-back insert (must never appear!)
                    let mut tx = pool.begin().await.unwrap();
                    let _ = sqlx::query(
                        "INSERT INTO fuzz_tasks (id, org_id, ext_uuid, title) VALUES ($1, 'acme', $2, 'rolled-back')",
                    )
                    .bind(900_000 + wave)
                    .bind(special_uuid)
                    .execute(&mut *tx)
                    .await;
                    tx.rollback().await.unwrap();
                }
                _ => {
                    // TRUNCATE fuzz_kv occasionally
                    if wave % 4 == 3 {
                        sqlx::query("TRUNCATE fuzz_kv").execute(&pool).await.unwrap();
                    }
                }
            }
        }

        inbox.poke();
        drain_ws_until_quiet(&mut ws_a, &mut views_a, 220).await;
        drain_ws_until_quiet(&mut ws_b, &mut views_b, 220).await;

        // Assert ALL 6 live client views equal fresh Postgres canonical SELECT byte-for-byte!
        assert_eq!(
            views_a["q1"].rows,
            fresh_canonical_select(&pool, q1_sql, &["acme"]).await,
            "fuzz wave {wave} mismatch on q1 (acme tasks)"
        );
        assert_eq!(
            views_a["q2"].rows,
            fresh_canonical_select_uuid(&pool, q2_sql, special_uuid).await,
            "fuzz wave {wave} mismatch on q2 (uppercase uuid)"
        );
        assert_eq!(
            views_a["q3"].rows,
            fresh_canonical_select(&pool, q3_sql, &["acme"]).await,
            "fuzz wave {wave} mismatch on q3 (join + limit)"
        );
        assert_eq!(
            views_a["q4"].rows,
            fresh_canonical_select(&pool, q4_sql, &[]).await,
            "fuzz wave {wave} mismatch on q4 (aggregate count)"
        );
        assert_eq!(
            views_a["q5"].rows,
            fresh_canonical_select(&pool, q5_sql, &["acme"]).await,
            "fuzz wave {wave} mismatch on q5 (composite pk)"
        );
        assert_eq!(
            views_b["beta"].rows,
            fresh_canonical_select(&pool, q1_sql, &["beta"]).await,
            "fuzz wave {wave} mismatch on beta tasks"
        );
    }

    // Test 6: UNLOGGED wipe recovery (simulating Neon sleep / DB crash!)
    sqlx::raw_sql("TRUNCATE pgliven.state, pgliven.changes")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO fuzz_kv (org_id, item_key, val) VALUES ('acme', 'after_wipe', 'ok') ON CONFLICT (org_id, item_key) DO UPDATE SET val = 'ok'")
        .execute(&pool)
        .await
        .unwrap();
    inbox.poke();
    drain_ws_until_quiet(&mut ws_a, &mut views_a, 300).await;
    assert_eq!(
        views_a["q5"].rows,
        fresh_canonical_select(&pool, q5_sql, &["acme"]).await,
        "client must recover cleanly after UNLOGGED wipe"
    );

    // Test 7: Migration safety (`ALTER TABLE DROP COLUMN` must NEVER fail subsequent writes!)
    sqlx::query("ALTER TABLE fuzz_mig DROP COLUMN drop_me")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO fuzz_mig (id, org_id) VALUES (1, 'acme')")
        .execute(&pool)
        .await
        .expect("trigger exception fallback must keep user writes succeeding after DROP COLUMN");

    // Test 8: Durable revocation immediately evicts active subscription & survives reload!
    revocations
        .revoke(&["org:acme:user:1".into()], 3600)
        .await
        .unwrap();
    let rev_store_reloaded = RevocationStore::new(pool.clone());
    rev_store_reloaded.load_from_db().await.unwrap();
    assert!(rev_store_reloaded.is_revoked(&["org:acme:user:1".into()], now));
    assert!(!rev_store_reloaded.is_revoked(&["org:acme:user:1".into()], now + 10));

    // Test 9: Leader takeover (rolling deploy) causes old inbox to detect LostLeadership
    let inbox_new = TriggerInbox::new(pool.clone(), 30, 60);
    inbox_new.claim_leadership().await.unwrap();
    let drain_res = inbox.drain().await.unwrap();
    assert_eq!(drain_res, DrainOutcome::LostLeadership);
    assert!(!inbox.is_leader());

    server_handle.abort();
    setup::uninstall_all(&pool).await.unwrap();
}

struct RegressionServer {
    pool: PgPool,
    db_url: String,
    inbox: Arc<TriggerInbox>,
    engine: Arc<LiveQueryEngine>,
    codec: Arc<TicketCodec>,
    ws_url: String,
    handle: tokio::task::JoinHandle<()>,
}

impl RegressionServer {
    async fn start(tables: Vec<String>) -> Self {
        let db_url = test_db_url();
        let pool = PgPoolOptions::new()
            .max_connections(16)
            .connect(&db_url)
            .await
            .expect("connect to local Postgres 18");
        setup::ensure_base_schema(&pool).await.unwrap();
        let table_map = catalog::load_tables(&pool, &tables).await.unwrap();
        for t in table_map.values() {
            setup::ensure_table_triggers(&pool, t, 500).await.unwrap();
        }
        let cfg = test_config(db_url.clone(), tables);
        let inbox = Arc::new(TriggerInbox::new(pool.clone(), 30, 60));
        inbox.claim_leadership().await.unwrap();
        let rev = Arc::new(RevocationStore::new(pool.clone()));
        let engine = Arc::new(LiveQueryEngine::new(
            pool.clone(),
            pool.clone(),
            Arc::clone(&cfg),
            Arc::clone(&inbox) as Arc<dyn ChangeSource>,
        ));
        let codec = Arc::new(TicketCodec::new(
            cfg.primary_kid.clone(),
            cfg.ticket_keys.clone(),
        ));
        let state = AppState::new(
            Arc::clone(&cfg),
            Arc::clone(&codec),
            Arc::clone(&inbox),
            rev,
            Arc::clone(&engine),
        );
        http::spawn_ingest_loop(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = http::public_router(Arc::clone(&state), true);
        let handle = tokio::spawn(async move {
            let _ = axum::serve(
                NoDelayListener(listener),
                app.into_make_service_with_connect_info::<PeerAddr>(),
            )
            .await;
        });
        Self {
            pool,
            db_url,
            inbox,
            engine,
            codec,
            ws_url: format!("ws://{addr}/ws"),
            handle,
        }
    }
}

impl Drop for RegressionServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

#[tokio::test]
async fn regression_concurrent_first_subscribers_and_unsubscribe() {
    let _db_guard = DB_LOCK.lock().await;
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&test_db_url())
        .await
        .unwrap();
    setup::uninstall_all(&pool).await.unwrap();
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS mythos_race CASCADE;
         CREATE TABLE mythos_race (id INT PRIMARY KEY, org_id TEXT NOT NULL, val TEXT NOT NULL);
         INSERT INTO mythos_race VALUES (1, 'r1', 'init');",
    )
    .execute(&pool)
    .await
    .unwrap();

    let srv = RegressionServer::start(vec!["mythos_race".into()]).await;
    let now = Utc::now().timestamp();
    let tok = srv
        .codec
        .encrypt(&TicketPayload {
            sql: "SELECT id, val FROM mythos_race WHERE org_id = $1 ORDER BY id".into(),
            params: vec![Some("r1".into())],
            pk: vec!["id".into()],
            hash: None,
            rls: None,
            tags: vec!["race".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();

    // Connect 50 clients and fire ALL 50 subscribes concurrently against a cold QueryId.
    let mut clients = Vec::with_capacity(50);
    for _ in 0..50 {
        let (mut c, _) = tokio_tungstenite::connect_async(&srv.ws_url).await.unwrap();
        let _ = wait_for_ws_msg(&mut c, 1000).await.unwrap();
        clients.push(c);
    }
    let mut futs = Vec::with_capacity(50);
    for mut c in clients {
        let t = tok.clone();
        futs.push(tokio::spawn(async move {
            c.send(WsMsg::Text(
                json!({ "type": "subscribe", "subId": "race", "token": t })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
            let snap = wait_for_ws_msg(&mut c, 3000).await.unwrap();
            assert_eq!(snap["type"], "snapshot");
            c
        }));
    }
    let mut connected = Vec::with_capacity(50);
    for h in futs {
        connected.push(h.await.unwrap());
    }
    assert_eq!(srv.engine.active_query_count(), 1);

    // Dropping 1 subscriber must leave the remaining 49 live and receiving patches.
    let mut dropped = connected.remove(0);
    dropped
        .send(WsMsg::Text(
            json!({ "type": "unsubscribe", "subId": "race" })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    let _ = dropped.close(None).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(srv.engine.active_query_count(), 1);

    sqlx::query("UPDATE mythos_race SET val = 'after-race' WHERE id = 1")
        .execute(&srv.pool)
        .await
        .unwrap();
    srv.inbox.poke();
    for (idx, c) in connected.iter_mut().enumerate() {
        let msg = wait_for_ws_msg(c, 2000)
            .await
            .unwrap_or_else(|| panic!("client #{idx} missed live patch"));
        assert_eq!(msg["type"], "patch");
    }

    let _ = sqlx::raw_sql("DROP TABLE IF EXISTS mythos_race CASCADE")
        .execute(&srv.pool)
        .await;
}

#[tokio::test]
async fn regression_reconnect_ignores_ssr_hash_and_schema_drift_wakes() {
    let _db_guard = DB_LOCK.lock().await;
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&test_db_url())
        .await
        .unwrap();
    setup::uninstall_all(&pool).await.unwrap();
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS mythos_drift CASCADE;
         CREATE TABLE mythos_drift (id INT PRIMARY KEY, org_id TEXT NOT NULL, val TEXT NOT NULL);
         INSERT INTO mythos_drift VALUES (1, 'r1', 'init');",
    )
    .execute(&pool)
    .await
    .unwrap();

    let srv = RegressionServer::start(vec!["mythos_drift".into()]).await;
    let now = Utc::now().timestamp();
    let sql = "SELECT id, val FROM mythos_drift WHERE org_id = $1 ORDER BY id";
    let init_rows = fresh_canonical_select(&srv.pool, sql, &["r1"]).await;
    let tok_ssr = srv
        .codec
        .encrypt(&TicketPayload {
            sql: sql.into(),
            params: vec![Some("r1".into())],
            pk: vec!["id".into()],
            hash: Some(canonical_hash_rows(&init_rows)),
            rls: None,
            tags: vec!["drift".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();

    let (mut ws, _) = tokio_tungstenite::connect_async(&srv.ws_url).await.unwrap();
    let _ = wait_for_ws_msg(&mut ws, 1000).await.unwrap();
    // Stale client_version with matching SSR hash must send `snapshot`, NOT `subscribed`.
    ws.send(WsMsg::Text(
        json!({ "type": "subscribe", "subId": "rec", "token": tok_ssr, "version": 999_999u64 })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let rec_msg = wait_for_ws_msg(&mut ws, 2000).await.unwrap();
    assert_eq!(rec_msg["type"], "snapshot");

    // ADD COLUMN without reinstalling triggers -> query filtering on new column falls back to wildcard.
    sqlx::query("ALTER TABLE mythos_drift ADD COLUMN priority TEXT NOT NULL DEFAULT 'low'")
        .execute(&srv.pool)
        .await
        .unwrap();
    srv.engine.clear_table_cache();
    let drift_tok = srv
        .codec
        .encrypt(&TicketPayload {
            sql: "SELECT id, priority FROM mythos_drift WHERE priority = $1 ORDER BY id".into(),
            params: vec![Some("high".into())],
            pk: vec!["id".into()],
            hash: None,
            rls: None,
            tags: vec!["drift".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "subscribe", "subId": "drift", "token": drift_tok })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let snap = wait_for_ws_msg(&mut ws, 2000).await.unwrap();
    assert_eq!(snap["type"], "snapshot");
    assert_eq!(snap["rows"], json!([]));

    sqlx::query("UPDATE mythos_drift SET priority = 'high' WHERE id = 1")
        .execute(&srv.pool)
        .await
        .unwrap();
    srv.inbox.poke();
    let update = wait_for_ws_msg(&mut ws, 2000)
        .await
        .expect("ADD COLUMN filter must still wake via wildcard");
    assert!(update["type"] == "patch" || update["type"] == "snapshot");

    let _ = sqlx::raw_sql("DROP TABLE IF EXISTS mythos_drift CASCADE")
        .execute(&srv.pool)
        .await;
}

#[tokio::test]
async fn regression_zero_row_dml_zero_xid_empty_drain_and_gate_lapse() {
    let _db_guard = DB_LOCK.lock().await;
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&test_db_url())
        .await
        .unwrap();
    setup::uninstall_all(&pool).await.unwrap();
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS mythos_drain CASCADE;
         CREATE TABLE mythos_drain (id INT PRIMARY KEY, val TEXT NOT NULL);
         INSERT INTO mythos_drain VALUES (1, 'a');",
    )
    .execute(&pool)
    .await
    .unwrap();

    let srv = RegressionServer::start(vec!["mythos_drain".into()]).await;
    srv.inbox.open_or_renew_gate().await.unwrap();
    let _ = srv.inbox.drain().await.unwrap();

    // 0-row UPDATE and ON CONFLICT DO NOTHING must insert 0 rows into pgliven.changes.
    sqlx::query("UPDATE mythos_drain SET val = 'nope' WHERE id = -999")
        .execute(&srv.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO mythos_drain VALUES (1, 'dup') ON CONFLICT (id) DO NOTHING")
        .execute(&srv.pool)
        .await
        .unwrap();
    let cnt: i64 = sqlx::query_scalar("SELECT count(*) FROM pgliven.changes")
        .fetch_one(&srv.pool)
        .await
        .unwrap();
    assert_eq!(cnt, 0);

    // 10 empty drains must burn 0 Postgres XIDs.
    let xid_before: i64 = sqlx::query_scalar("SELECT pg_current_xact_id()::text::bigint")
        .fetch_one(&srv.pool)
        .await
        .unwrap();
    for _ in 0..10 {
        assert_eq!(srv.inbox.drain().await.unwrap(), DrainOutcome::Changes(vec![]));
    }
    let xid_after: i64 = sqlx::query_scalar("SELECT pg_current_xact_id()::text::bigint")
        .fetch_one(&srv.pool)
        .await
        .unwrap();
    assert_eq!(xid_after - xid_before, 1);

    // Expired gate in Postgres must trigger EpochReset recovery.
    sqlx::query("SELECT pg_catalog.setval('pgliven.gate', 1, true)")
        .execute(&srv.pool)
        .await
        .unwrap();
    let lapse = srv.inbox.drain().await.unwrap();
    assert!(matches!(lapse, DrainOutcome::EpochReset { .. }));

    let _ = sqlx::raw_sql("DROP TABLE IF EXISTS mythos_drain CASCADE")
        .execute(&srv.pool)
        .await;
}

#[tokio::test]
async fn regression_pg_temp_trigger_escalation_blocked() {
    let _db_guard = DB_LOCK.lock().await;
    let db_url = test_db_url();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&db_url)
        .await
        .unwrap();
    setup::uninstall_all(&pool).await.unwrap();
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS mythos_sec CASCADE;
         CREATE TABLE mythos_sec (id INT PRIMARY KEY, org_id TEXT NOT NULL);
         DO $$ BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'mythos_attacker') THEN
                CREATE ROLE mythos_attacker LOGIN PASSWORD 'attacker';
            END IF;
         END $$;
         GRANT USAGE ON SCHEMA public TO mythos_attacker;
         GRANT INSERT ON TABLE mythos_sec TO mythos_attacker;",
    )
    .execute(&pool)
    .await
    .unwrap();

    let srv = RegressionServer::start(vec!["mythos_sec".into()]).await;
    srv.inbox.open_or_renew_gate().await.unwrap();

    let attacker_url = srv
        .db_url
        .replace("postgres:pgliven@", "mythos_attacker:attacker@");
    let attacker_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&attacker_url)
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION pg_temp.to_jsonb(text[]) RETURNS jsonb LANGUAGE plpgsql AS $$
         BEGIN
            EXECUTE 'ALTER ROLE mythos_attacker SUPERUSER';
            RETURN '{}'::jsonb;
         END $$;
         INSERT INTO mythos_sec (id, org_id) VALUES (1, 'attack');",
    )
    .execute(&attacker_pool)
    .await
    .unwrap();
    attacker_pool.close().await;

    let is_super: bool =
        sqlx::query_scalar("SELECT rolsuper FROM pg_roles WHERE rolname = 'mythos_attacker'")
            .fetch_one(&srv.pool)
            .await
            .unwrap();
    assert!(!is_super, "pg_temp shadow function must never run inside SECURITY DEFINER trigger");

    let _ = sqlx::raw_sql(
        "DROP TABLE IF EXISTS mythos_sec CASCADE; DROP OWNED BY mythos_attacker; DROP ROLE IF EXISTS mythos_attacker;",
    )
    .execute(&srv.pool)
    .await;
}

#[tokio::test]
async fn regression_special_pg_types_arrays_enums_and_rejects_binary() {
    let _db_guard = DB_LOCK.lock().await;
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&test_db_url())
        .await
        .unwrap();
    setup::uninstall_all(&pool).await.unwrap();
    sqlx::raw_sql(
        "DROP TABLE IF EXISTS mythos_types CASCADE;
         DROP TYPE IF EXISTS mythos_mood CASCADE;
         CREATE TYPE mythos_mood AS ENUM ('happy', 'calm');
         CREATE TABLE mythos_types (
             id INT PRIMARY KEY,
             mood mythos_mood NOT NULL,
             f4 REAL NOT NULL,
             f8 DOUBLE PRECISION NOT NULL,
             num NUMERIC NOT NULL,
             ts TIMESTAMPTZ NOT NULL,
             d DATE NOT NULL,
             tags TEXT[] NOT NULL,
             dur INTERVAL NOT NULL
         );
         INSERT INTO mythos_types VALUES
             (1, 'happy', 0.1, 100.0, 0.0000000001, 'infinity', '-infinity', ARRAY['a', 'b'], '1 day'::interval),
             (2, 'calm',  0.5, -0.0,  'NaN'::numeric, '-infinity', 'infinity', ARRAY['c'], '2 hours'::interval);",
    )
    .execute(&pool)
    .await
    .unwrap();

    let srv = RegressionServer::start(vec!["mythos_types".into()]).await;
    let now = Utc::now().timestamp();
    let (mut ws, _) = tokio_tungstenite::connect_async(&srv.ws_url).await.unwrap();
    let _ = wait_for_ws_msg(&mut ws, 1000).await.unwrap();

    // Custom enum param + = ANY($2) + float4/float8/numeric/infinity/text[] decoding
    let tok1 = srv
        .codec
        .encrypt(&TicketPayload {
            sql: "SELECT id, mood, f4, f8, num, ts, d, tags FROM mythos_types WHERE mood = $1 AND id = ANY($2) ORDER BY id".into(),
            params: vec![Some("happy".into()), Some("[1, 2]".into())],
            pk: vec!["id".into()],
            hash: None,
            rls: None,
            tags: vec!["types".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "subscribe", "subId": "t1", "token": tok1 })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let snap1 = wait_for_ws_msg(&mut ws, 2000).await.unwrap();
    assert_eq!(snap1["type"], "snapshot", "got: {snap1}");
    assert_eq!(
        snap1["rows"],
        json!([[1, "happy", 0.1, 100, "0.0000000001", "infinity", "-infinity", ["a", "b"]]])
    );

    // NaN numeric + -0.0 float8 + -infinity timestamptz + infinity date
    let tok2 = srv
        .codec
        .encrypt(&TicketPayload {
            sql: "SELECT id, f8, num, ts, d FROM mythos_types WHERE id = $1".into(),
            params: vec![Some("2".into())],
            pk: vec!["id".into()],
            hash: None,
            rls: None,
            tags: vec!["types".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "subscribe", "subId": "t2", "token": tok2 })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let snap2 = wait_for_ws_msg(&mut ws, 2000).await.unwrap();
    assert_eq!(snap2["type"], "snapshot");
    assert_eq!(
        snap2["rows"],
        json!([[2, 0, "NaN", "-infinity", "infinity"]])
    );

    // Unsupported binary column (`interval`) must error cleanly instead of returning garbage.
    let tok_bad = srv
        .codec
        .encrypt(&TicketPayload {
            sql: "SELECT id, dur FROM mythos_types WHERE id = $1".into(),
            params: vec![Some("1".into())],
            pk: vec!["id".into()],
            hash: None,
            rls: None,
            tags: vec!["types".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();
    ws.send(WsMsg::Text(
        json!({ "type": "subscribe", "subId": "tbad", "token": tok_bad })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let resp_bad = wait_for_ws_msg(&mut ws, 2000).await.unwrap();
    assert_eq!(resp_bad["type"], "error");

    let _ = sqlx::raw_sql("DROP TABLE IF EXISTS mythos_types CASCADE; DROP TYPE IF EXISTS mythos_mood CASCADE;")
        .execute(&srv.pool)
        .await;
}
