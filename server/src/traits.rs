use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Uniquely identifies a deduplicated live query inside the engine.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QueryId(pub String);

/// A single row-level or bulk change drained from a ChangeSource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableChange {
    /// Postgres relation OID (`pg_class.oid` / `TG_RELID`).
    pub relid: u32,
    /// Distinct captured column values across OLD ∪ NEW (keyed by column name).
    /// Values are normalized text strings matching Postgres's canonical `::text` output.
    pub keys: BTreeMap<String, BTreeSet<String>>,
    /// Columns whose runtime values exceeded capture limits and must wildcard-match.
    pub unknown_cols: BTreeSet<String>,
    /// True when the statement exceeded the bulk distinct-key threshold, was a TRUNCATE,
    /// or degraded via exception handler — wakes all queries on `relid`.
    pub is_bulk: bool,
}

/// Outcome of a single drain cycle from a ChangeSource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DrainOutcome {
    /// Normal drained changes (may be empty).
    Changes(Vec<TableChange>),
    /// The ephemeral `UNLOGGED` tables were wiped (e.g., Neon sleep or DB crash)
    /// or the gate lapsed in Postgres. Engine must wait barrier and re-run all cached queries once.
    EpochReset { new_epoch: String },
    /// Another newer instance took leadership during a rolling deploy.
    /// This instance must stop draining and gracefully close client sockets (code 1012).
    LostLeadership,
}

/// Event broadcast from the QueryEngine through a FanoutBus to WebSocket subscribers.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum QueryEvent {
    Snapshot {
        version: u64,
        rows: Vec<Vec<Value>>,
    },
    Patch {
        version: u64,
        ops: Vec<PatchOp>,
    },
    Resync {
        reason: String,
    },
}

/// Pre-serialized broadcast frame shared across all N subscribers to the same `QueryId`.
/// Eliminates per-socket deep cloning and `serde_json` traversal during fan-out!
#[derive(Debug, Clone)]
pub struct EncodedQueryEvent {
    /// Message `"type"` literal (`"snapshot"`, `"patch"`, or `"resync"`).
    pub msg_type: &'static str,
    /// Monotonic query version (`Some(v)` for snapshot/patch, `None` for resync).
    pub version: Option<u64>,
    /// Pre-serialized JSON tail starting with `,` and ending with `}`, e.g.
    /// `,"version":42,"ops":[...]}`.
    pub json_tail: Arc<str>,
}

impl EncodedQueryEvent {
    pub fn from_event(event: &QueryEvent) -> Self {
        match event {
            QueryEvent::Snapshot { version, rows } => {
                let rows_json = serde_json::to_string(rows).unwrap_or_else(|_| "[]".into());
                let tail = format!(r#","version":{version},"rows":{rows_json}}}"#);
                Self {
                    msg_type: "snapshot",
                    version: Some(*version),
                    json_tail: Arc::from(tail),
                }
            }
            QueryEvent::Patch { version, ops } => {
                let ops_json = serde_json::to_string(ops).unwrap_or_else(|_| "[]".into());
                let tail = format!(r#","version":{version},"ops":{ops_json}}}"#);
                Self {
                    msg_type: "patch",
                    version: Some(*version),
                    json_tail: Arc::from(tail),
                }
            }
            QueryEvent::Resync { reason } => {
                let reason_json = serde_json::to_string(reason).unwrap_or_else(|_| "\"resync\"".into());
                let tail = format!(r#","reason":{reason_json}}}"#);
                Self {
                    msg_type: "resync",
                    version: None,
                    json_tail: Arc::from(tail),
                }
            }
        }
    }

    /// Assembles the exact wire JSON string for one subscriber using a pre-escaped `sub_id_json`.
    pub fn format_for_sub(&self, sub_id_json: &str) -> String {
        let mut out = String::with_capacity(28 + sub_id_json.len() + self.json_tail.len());
        out.push_str(r#"{"type":""#);
        out.push_str(self.msg_type);
        out.push_str(r#"","subId":"#);
        out.push_str(sub_id_json);
        out.push_str(&self.json_tail);
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum PatchOp {
    Upsert {
        key: Vec<String>,
        row: Vec<Value>,
        #[serde(skip_serializing_if = "Option::is_none")]
        index: Option<usize>,
    },
    Delete {
        key: Vec<String>,
    },
}

/// Seam 1: Pluggable change-capture backend.
/// V1: TriggerInbox (`pgliven.changes` UNLOGGED table + non-transactional gate).
/// Post-V1: Temporary logical replication slot or native `pgrx` extension.
#[async_trait]
pub trait ChangeSource: Send + Sync {
    async fn drain(&self) -> Result<DrainOutcome, String>;
    async fn set_active_subscribers(&self, active_subs: usize) -> Result<bool, String>;
    async fn wait_gate_barrier(&self, relids: &[u32]) -> Result<(), String>;
}

/// Seam 2: Pluggable fan-out transport.
/// V1: In-process broadcast channels (50k-100k sockets on 1 Rust node).
/// Post-V1: Redis / NATS fan-out across N stateless Rust WebSocket nodes.
#[async_trait]
pub trait FanoutBus: Send + Sync {
    async fn publish(&self, query_id: &QueryId, event: QueryEvent);
}

/// Seam 3: Pluggable query evaluation engine.
/// V1: Debounced, single-flight, read-only Postgres re-query + composite-PK/ordered diff.
/// Post-V1: Read-replica routing or embedded DBSP incremental maintenance.
#[async_trait]
pub trait QueryEngine: Send + Sync {
    async fn notify_changes(&self, changes: Vec<TableChange>);
    async fn recover_all_after_wipe(&self);
}
