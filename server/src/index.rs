use std::collections::{BTreeMap, HashMap, HashSet};

use dashmap::DashMap;

use crate::traits::{QueryId, TableChange};

/// How a single live query is indexed on one referenced table (`relid`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableBinding {
    /// Query has one or more exact conjunctive `col = val` / `col IN (vals)` predicates on
    /// installed, trigger-captured columns.
    ///
    /// `column` / `values` is the highest-selectivity primary index key (used for O(1) lookup).
    /// `extra_filters` are additional conjunctive captured predicates on the SAME table that
    /// must also match the statement's OLD ∪ NEW key union (or `unknown_cols`), preventing
    /// false wakes without ever missing a real match.
    Keyed {
        column: String,
        values: Vec<String>,
        extra_filters: Vec<(String, HashSet<String>)>,
    },
    /// Query has no sound indexable equality predicate on this table (ranges, OR, secondary join table, etc.).
    Wildcard,
}

#[derive(Debug, Default)]
struct TableBucket {
    /// column -> normalized_value -> QueryIds
    keyed: HashMap<String, HashMap<String, HashSet<QueryId>>>,
    /// Per-query extra conjunctive filters on this table (`extra_filters` from `TableBinding::Keyed`).
    extra_conjuncts: HashMap<QueryId, Vec<(String, HashSet<String>)>>,
    /// Queries that wake on ANY change to this table.
    wildcard: HashSet<QueryId>,
}

/// In-memory filing cabinet mapping `(relid, column, value)` -> affected deduplicated `QueryId`s.
#[derive(Debug, Default)]
pub struct QueryIndex {
    tables: DashMap<u32, TableBucket>,
    /// Reverse map for O(1) unregister when the last subscriber leaves a QueryId.
    reverse: DashMap<QueryId, Vec<(u32, TableBinding)>>,
}

impl QueryIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a deduplicated query's table bindings. Safe to call before the initial SELECT!
    pub fn register(&self, query_id: QueryId, bindings: Vec<(u32, TableBinding)>) {
        if self.reverse.contains_key(&query_id) {
            return;
        }
        for (relid, binding) in &bindings {
            let mut bucket = self.tables.entry(*relid).or_default();
            match binding {
                TableBinding::Wildcard => {
                    bucket.wildcard.insert(query_id.clone());
                }
                TableBinding::Keyed {
                    column,
                    values,
                    extra_filters,
                } => {
                    let col_map = bucket.keyed.entry(column.clone()).or_default();
                    for val in values {
                        col_map
                            .entry(val.clone())
                            .or_default()
                            .insert(query_id.clone());
                    }
                    if !extra_filters.is_empty() {
                        bucket
                            .extra_conjuncts
                            .insert(query_id.clone(), extra_filters.clone());
                    }
                }
            }
        }
        self.reverse.insert(query_id, bindings);
    }

    pub fn unregister(&self, query_id: &QueryId) {
        let Some((_, bindings)) = self.reverse.remove(query_id) else {
            return;
        };
        for (relid, binding) in bindings {
            if let Some(mut bucket) = self.tables.get_mut(&relid) {
                match binding {
                    TableBinding::Wildcard => {
                        bucket.wildcard.remove(query_id);
                    }
                    TableBinding::Keyed { column, values, .. } => {
                        if let Some(col_map) = bucket.keyed.get_mut(&column) {
                            for val in values {
                                if let Some(set) = col_map.get_mut(&val) {
                                    set.remove(query_id);
                                    if set.is_empty() {
                                        col_map.remove(&val);
                                    }
                                }
                            }
                            if col_map.is_empty() {
                                bucket.keyed.remove(&column);
                            }
                        }
                        bucket.extra_conjuncts.remove(query_id);
                    }
                }
            }
        }
    }

    /// Matches a batch of drained `TableChange`s against all active queries.
    pub fn match_changes(&self, changes: &[TableChange]) -> HashSet<QueryId> {
        let mut affected = HashSet::new();

        for change in changes {
            let Some(bucket) = self.tables.get(&change.relid) else {
                continue;
            };

            // Wildcard queries on this table always wake up on any change.
            for qid in &bucket.wildcard {
                affected.insert(qid.clone());
            }

            if change.is_bulk {
                // Bulk change / TRUNCATE / migration fallback wakes every keyed query on this table.
                for col_map in bucket.keyed.values() {
                    for qset in col_map.values() {
                        for qid in qset {
                            affected.insert(qid.clone());
                        }
                    }
                }
                continue;
            }

            let mut candidates: HashSet<QueryId> = HashSet::new();

            // Columns whose runtime value exceeded capture limit must wildcard-match that column.
            for ucol in &change.unknown_cols {
                if let Some(col_map) = bucket.keyed.get(ucol) {
                    for qset in col_map.values() {
                        for qid in qset {
                            candidates.insert(qid.clone());
                        }
                    }
                }
            }

            // Sound keyed lookup: every value in `change.keys` (which already unions OLD ∪ NEW).
            for (col, vals) in &change.keys {
                if let Some(col_map) = bucket.keyed.get(col) {
                    for val in vals {
                        if let Some(qset) = col_map.get(val) {
                            for qid in qset {
                                candidates.insert(qid.clone());
                            }
                        }
                    }
                }
            }

            // Verify any extra conjunctive captured predicates on the same table.
            for qid in candidates {
                if let Some(extras) = bucket.extra_conjuncts.get(&qid)
                    && !extra_conjuncts_match(extras, change)
                {
                    continue;
                }
                affected.insert(qid);
            }
        }

        affected
    }

    pub fn all_query_ids(&self) -> Vec<QueryId> {
        self.reverse.iter().map(|e| e.key().clone()).collect()
    }

    pub fn active_query_count(&self) -> usize {
        self.reverse.len()
    }
}

fn extra_conjuncts_match(extras: &[(String, HashSet<String>)], change: &TableChange) -> bool {
    for (col, wanted) in extras {
        if change.unknown_cols.contains(col) {
            continue;
        }
        let Some(present) = change.keys.get(col) else {
            return false;
        };
        if !wanted.iter().any(|w| present.contains(w)) {
            return false;
        }
    }
    true
}

/// Deterministic deduplication key: exact `(sql, params, pk, rls_role, sorted_rls_claims, max_rows)`.
/// Never uses `pg_query` fingerprints (which strip constants and would leak across tenants!),
/// and includes `pk` and `max_rows` so two clients with different PK specs or row caps never share conflicting state.
pub fn compute_query_id(
    sql: &str,
    params: &[Option<String>],
    pk: &[String],
    rls_role: Option<&str>,
    rls_claims: Option<&BTreeMap<String, String>>,
    max_rows: Option<usize>,
) -> QueryId {
    use sha2::{Digest, Sha256};
    let payload = serde_json::json!({
        "sql": sql,
        "params": params,
        "pk": pk,
        "role": rls_role,
        "claims": rls_claims,
        "max_rows": max_rows,
    });
    let bytes = serde_json::to_vec(&payload).expect("dedup key serializes");
    QueryId(hex::encode(Sha256::digest(&bytes)))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn isolates_orgs_and_wakes_both_sides_on_org_move() {
        let idx = QueryIndex::new();
        let q_acme = QueryId("acme".into());
        let q_beta = QueryId("beta".into());
        let q_gamma = QueryId("gamma".into());
        let q_wild = QueryId("wild".into());

        idx.register(
            q_acme.clone(),
            vec![(
                100,
                TableBinding::Keyed {
                    column: "org_id".into(),
                    values: vec!["acme".into()],
                    extra_filters: vec![],
                },
            )],
        );
        idx.register(
            q_beta.clone(),
            vec![(
                100,
                TableBinding::Keyed {
                    column: "org_id".into(),
                    values: vec!["beta".into()],
                    extra_filters: vec![],
                },
            )],
        );
        idx.register(
            q_gamma.clone(),
            vec![(
                100,
                TableBinding::Keyed {
                    column: "org_id".into(),
                    values: vec!["gamma".into()],
                    extra_filters: vec![],
                },
            )],
        );
        idx.register(q_wild.clone(), vec![(100, TableBinding::Wildcard)]);

        // Move a row from acme -> beta (trigger emits union {acme, beta})
        let mut keys = BTreeMap::new();
        keys.insert(
            "org_id".into(),
            BTreeSet::from(["acme".to_string(), "beta".to_string()]),
        );
        let matched = idx.match_changes(&[TableChange {
            relid: 100,
            keys,
            unknown_cols: BTreeSet::new(),
            is_bulk: false,
        }]);

        assert!(matched.contains(&q_acme));
        assert!(matched.contains(&q_beta));
        assert!(matched.contains(&q_wild));
        assert!(!matched.contains(&q_gamma));
    }

    #[test]
    fn extra_conjunctive_filters_reduce_false_wakes_soundly() {
        let idx = QueryIndex::new();
        let q_open = QueryId("acme-open".into());
        idx.register(
            q_open.clone(),
            vec![(
                100,
                TableBinding::Keyed {
                    column: "org_id".into(),
                    values: vec!["acme".into()],
                    extra_filters: vec![("done".into(), HashSet::from(["f".to_string()]))],
                },
            )],
        );

        // Editing an already-done row in acme does NOT wake the `done = false` query
        let mut keys_done = BTreeMap::new();
        keys_done.insert("org_id".into(), BTreeSet::from(["acme".to_string()]));
        keys_done.insert("done".into(), BTreeSet::from(["t".to_string()]));
        let m1 = idx.match_changes(&[TableChange {
            relid: 100,
            keys: keys_done,
            unknown_cols: BTreeSet::new(),
            is_bulk: false,
        }]);
        assert!(!m1.contains(&q_open));

        // Flipping done f -> t puts {"f", "t"} in union -> DOES wake!
        let mut keys_flip = BTreeMap::new();
        keys_flip.insert("org_id".into(), BTreeSet::from(["acme".to_string()]));
        keys_flip.insert(
            "done".into(),
            BTreeSet::from(["f".to_string(), "t".to_string()]),
        );
        let m2 = idx.match_changes(&[TableChange {
            relid: 100,
            keys: keys_flip,
            unknown_cols: BTreeSet::new(),
            is_bulk: false,
        }]);
        assert!(m2.contains(&q_open));
    }

    #[test]
    fn bulk_and_unknown_cols_wake_keyed_queries() {
        let idx = QueryIndex::new();
        let q_acme = QueryId("acme".into());
        idx.register(
            q_acme.clone(),
            vec![(
                100,
                TableBinding::Keyed {
                    column: "org_id".into(),
                    values: vec!["acme".into()],
                    extra_filters: vec![],
                },
            )],
        );

        let matched_unknown = idx.match_changes(&[TableChange {
            relid: 100,
            keys: BTreeMap::new(),
            unknown_cols: BTreeSet::from(["org_id".to_string()]),
            is_bulk: false,
        }]);
        assert!(matched_unknown.contains(&q_acme));

        let matched_bulk = idx.match_changes(&[TableChange {
            relid: 100,
            keys: BTreeMap::new(),
            unknown_cols: BTreeSet::new(),
            is_bulk: true,
        }]);
        assert!(matched_bulk.contains(&q_acme));
    }

    #[test]
    fn compute_query_id_distinguishes_pk_specs() {
        let q1 = compute_query_id("SELECT id, org_id FROM t", &[], &["id".into()], None, None, None);
        let q2 = compute_query_id("SELECT id, org_id FROM t", &[], &["org_id".into()], None, None, None);
        let q3 = compute_query_id("SELECT id, org_id FROM t", &[], &["id".into()], None, None, Some(20_000));
        assert_ne!(q1, q2);
        assert_ne!(q1, q3);
    }
}
