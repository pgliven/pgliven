//! Real-Postgres performance & overhead benchmark for PGLiven V1.
//! Run with: `cargo test --manifest-path server/Cargo.toml --release --test bench -- --ignored --nocapture`

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use pgliven::{
    catalog,
    config::{Config, InstallMode},
    engine::LiveQueryEngine,
    http::{self, AppState, NoDelayListener, PeerAddr},
    ingest::{RevocationStore, TriggerInbox},
    setup,
    ticket::{TicketCodec, TicketPayload},
    traits::ChangeSource,
};
use serde_json::{Value, json};
use sqlx::{Row, postgres::PgPoolOptions};
use tokio_tungstenite::tungstenite::Message as WsMsg;

fn db_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:pgliven@localhost:54329/pgliven".to_string())
}

fn bench_config(url: String, tables: Vec<String>) -> Arc<Config> {
    let mut keys = HashMap::new();
    keys.insert("k1".into(), b"bench-secret-key-at-least-32-bytes!!!!".to_vec());
    Arc::new(Config {
        database_url: url,
        admin_database_url: None,
        runtime_role: None,
        bind_addr: "127.0.0.1".into(),
        port: 0,
        admin_port: None,
        admin_bind: "127.0.0.1".into(),
        ticket_keys: keys,
        primary_kid: "k1".into(),
        admin_secret: "bench-admin-secret-at-least-32-bytes!".into(),
        install_mode: InstallMode::Boot,
        dev_mode: true,
        tables,
        allowed_schemas: vec!["public".into()],
        allowed_rls_roles: vec![],
        allowed_rls_prefixes: vec!["request.".into(), "app.".into()],
        poll_interval_ms: 500,
        debounce_ms: 0, // immediate first run (bursts coalesce via RunningDirty)
        gate_cooldown_secs: 60,
        lease_ttl_secs: 30,
        max_ticket_ttl_secs: 3600,
        max_session_age_secs: 86_400,
        max_query_rows: 5_000,
        max_query_rows_hard_limit: 100_000,
        max_concurrent_queries: 32,
        statement_timeout_ms: 5_000,
        max_sockets_per_ip: 500,
        max_subs_per_socket: 64,
        bulk_distinct_key_threshold: 500,
    })
}

#[tokio::test]
#[ignore]
async fn benchmark_write_overhead_latency_and_fanout() {
    let url = db_url();
    let pool = PgPoolOptions::new()
        .max_connections(32)
        .connect(&url)
        .await
        .expect("connect to local Postgres 18");

    setup::uninstall_all(&pool).await.unwrap();
    sqlx::raw_sql(
        r#"
        DROP TABLE IF EXISTS bench_items CASCADE;
        CREATE TABLE bench_items (
            id INT PRIMARY KEY,
            org_id TEXT NOT NULL,
            title TEXT NOT NULL,
            done BOOLEAN NOT NULL DEFAULT FALSE,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        INSERT INTO bench_items (id, org_id, title)
        SELECT g, 'org_' || (g % 20), 'item ' || g FROM generate_series(1, 5000) g;
        "#,
    )
    .execute(&pool)
    .await
    .unwrap();

    const N_UPDATES: i32 = 1000;

    // 1. Baseline: NO triggers installed
    let t0 = Instant::now();
    for i in 1..=N_UPDATES {
        sqlx::query("UPDATE bench_items SET done = NOT done WHERE id = $1")
            .persistent(false)
            .bind((i % 500) + 1)
            .execute(&pool)
            .await
            .unwrap();
    }
    let baseline_single = t0.elapsed();

    let t0 = Instant::now();
    sqlx::query("UPDATE bench_items SET done = NOT done WHERE id <= 5000")
        .persistent(false)
        .execute(&pool)
        .await
        .unwrap();
    let baseline_bulk = t0.elapsed();

    // Install PGLiven triggers
    let tables = vec!["bench_items".to_string()];
    let config = bench_config(url.clone(), tables.clone());
    setup::ensure_base_schema(&pool).await.unwrap();
    let table_map = catalog::load_tables(&pool, &tables).await.unwrap();
    for t in table_map.values() {
        setup::ensure_table_triggers(&pool, t, config.bulk_distinct_key_threshold)
            .await
            .unwrap();
    }

    let inbox = Arc::new(TriggerInbox::new(pool.clone(), 30, 60));
    inbox.claim_leadership().await.unwrap();
    inbox.close_gate().await.unwrap();

    // 2. PGLiven installed, GATE CLOSED (0 active users)
    let t0 = Instant::now();
    for i in 1..=N_UPDATES {
        sqlx::query("UPDATE bench_items SET done = NOT done WHERE id = $1")
            .persistent(false)
            .bind((i % 500) + 1)
            .execute(&pool)
            .await
            .unwrap();
    }
    let gate_closed_single = t0.elapsed();

    let t0 = Instant::now();
    sqlx::query("UPDATE bench_items SET done = NOT done WHERE id <= 5000")
        .persistent(false)
        .execute(&pool)
        .await
        .unwrap();
    let gate_closed_bulk = t0.elapsed();

    let closed_inbox_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM pgliven.changes")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(closed_inbox_rows, 0, "closed gate must insert 0 rows");

    // 3. PGLiven installed, GATE OPEN (users actively watching)
    inbox.open_or_renew_gate().await.unwrap();
    let t0 = Instant::now();
    for i in 1..=N_UPDATES {
        sqlx::query("UPDATE bench_items SET done = NOT done WHERE id = $1")
            .persistent(false)
            .bind((i % 500) + 1)
            .execute(&pool)
            .await
            .unwrap();
    }
    let gate_open_single = t0.elapsed();

    // Drain & check bulk 5000-row update with gate open
    let _ = inbox.drain().await.unwrap();
    let t0 = Instant::now();
    sqlx::query("UPDATE bench_items SET done = NOT done WHERE id <= 5000")
        .persistent(false)
        .execute(&pool)
        .await
        .unwrap();
    let gate_open_bulk = t0.elapsed();
    let _ = inbox.drain().await.unwrap();

    let after_drain_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM pgliven.changes")
        .fetch_one(&pool)
        .await
        .unwrap();
    let repl_slots: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_replication_slots")
        .fetch_one(&pool)
        .await
        .unwrap();
    let changes_bytes: i64 =
        sqlx::query_scalar("SELECT pg_total_relation_size('pgliven.changes')::bigint")
            .fetch_one(&pool)
            .await
            .unwrap();

    // 4. End-to-End Live Latency (50 sequential writes -> WS patch received)
    let revocations = Arc::new(RevocationStore::new(pool.clone()));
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
        revocations,
        Arc::clone(&engine),
    );
    http::spawn_ingest_loop(Arc::clone(&state));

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

    let ws_url = format!("ws://{addr}/ws");
    let now = Utc::now().timestamp();
    let sql = "SELECT id, org_id, title, done FROM bench_items WHERE org_id = $1 ORDER BY id LIMIT 20";
    let token = codec
        .encrypt(&TicketPayload {
            sql: sql.into(),
            params: vec![Some("org_1".into())],
            pk: vec!["id".into()],
            hash: None,
            rls: None,
            tags: vec!["org:org_1".into()],
            max_rows: None,
            iat: now,
            orig_iat: None,
            exp: now + 900,
        })
        .unwrap();

    let (mut ws, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
    let _ = ws.next().await; // hello
    ws.send(WsMsg::Text(
        json!({ "type": "subscribe", "subId": "s1", "token": token })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let _ = ws.next().await; // initial snapshot

    let mut latencies_us = Vec::with_capacity(50);
    for i in 0..50 {
        let start = Instant::now();
        sqlx::query("UPDATE bench_items SET title = $1 WHERE id = 1")
            .persistent(false)
            .bind(format!("live-{i}"))
            .execute(&pool)
            .await
            .unwrap();
        inbox.poke();
        let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let elapsed = start.elapsed();
        let WsMsg::Text(txt) = msg else { panic!("expected text") };
        let v: Value = serde_json::from_str(&txt).unwrap();
        assert_eq!(v["type"], "patch");
        latencies_us.push(elapsed.as_micros() as u64);
    }
    latencies_us.sort_unstable();
    let p50_ms = latencies_us[latencies_us.len() / 2] as f64 / 1000.0;
    let p95_ms = latencies_us[(latencies_us.len() * 95) / 100] as f64 / 1000.0;
    let p99_ms = latencies_us[(latencies_us.len() * 99) / 100] as f64 / 1000.0;

    // 5. Fan-Out Benchmark: 100 simultaneous WebSocket clients watching the SAME query!
    let mut clients = Vec::with_capacity(100);
    for _ in 0..100 {
        let (mut c, _) = tokio_tungstenite::connect_async(&ws_url).await.unwrap();
        let _ = c.next().await; // hello
        c.send(WsMsg::Text(
            json!({ "type": "subscribe", "subId": "fan", "token": token })
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let _ = c.next().await; // snapshot
        clients.push(c);
    }
    assert_eq!(
        engine.active_query_count(),
        1,
        "101 sockets watching the same query must deduplicate to 1 QueryId!"
    );

    let fan_start = Instant::now();
    sqlx::query("UPDATE bench_items SET title = 'fanout-burst' WHERE id = 1")
        .persistent(false)
        .execute(&pool)
        .await
        .unwrap();
    inbox.poke();

    for c in &mut clients {
        let msg = tokio::time::timeout(Duration::from_secs(2), c.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let WsMsg::Text(txt) = msg else { panic!("expected text") };
        let v: Value = serde_json::from_str(&txt).unwrap();
        assert_eq!(v["type"], "patch");
    }
    let fanout_100_ms = fan_start.elapsed().as_secs_f64() * 1000.0;

    // Check WAL size
    let wal_info = sqlx::query("SELECT pg_size_pretty(pg_database_size(current_database())) AS db_size")
        .fetch_one(&pool)
        .await
        .unwrap();
    let db_size: String = wal_info.try_get("db_size").unwrap();

    let b_ms = baseline_single.as_secs_f64() * 1000.0 / N_UPDATES as f64;
    let c_ms = gate_closed_single.as_secs_f64() * 1000.0 / N_UPDATES as f64;
    let o_ms = gate_open_single.as_secs_f64() * 1000.0 / N_UPDATES as f64;

    println!("\n================ PGLIVEN V1 REAL-POSTGRES BENCHMARK ================");
    println!("Single-row UPDATE ({N_UPDATES} writes):");
    println!("  Baseline (no triggers):  {:.3} ms/write  ({:.0} writes/sec)", b_ms, 1000.0 / b_ms);
    println!("  PGLiven gate CLOSED (0u):  {:.3} ms/write  ({:.0} writes/sec)  [{:+.1}%]", c_ms, 1000.0 / c_ms, (c_ms - b_ms) / b_ms * 100.0);
    println!("  PGLiven gate OPEN (live):  {:.3} ms/write  ({:.0} writes/sec)  [{:+.1}%]", o_ms, 1000.0 / o_ms, (o_ms - b_ms) / b_ms * 100.0);
    println!();
    println!("Bulk 5,000-row UPDATE (single statement):");
    println!("  Baseline (no triggers):  {:.2} ms", baseline_bulk.as_secs_f64() * 1000.0);
    println!("  PGLiven gate CLOSED (0u):  {:.2} ms", gate_closed_bulk.as_secs_f64() * 1000.0);
    println!("  PGLiven gate OPEN (live):  {:.2} ms", gate_open_bulk.as_secs_f64() * 1000.0);
    println!();
    println!("End-to-end Live Update Latency (UPDATE -> poke -> WS patch):");
    println!("  p50 = {:.2} ms | p95 = {:.2} ms | p99 = {:.2} ms", p50_ms, p95_ms, p99_ms);
    println!();
    println!("Fan-out (100 simultaneous WS clients on same query, deduplicated to 1 DB query):");
    println!("  1 write -> ALL 100 clients updated in {:.2} ms", fanout_100_ms);
    println!();
    println!("Storage & WAL Safety:");
    println!("  Active replication slots: {repl_slots}");
    println!("  pgliven.changes rows after drain: {after_drain_rows} ({changes_bytes} bytes)");
    println!("  Total DB size: {db_size}");
    println!("==================================================================\n");

    server_handle.abort();
    setup::uninstall_all(&pool).await.unwrap();
}
