use std::collections::{HashMap, HashSet};

use serde_json::Value;

use crate::traits::{PatchOp, QueryEvent};

type PkKey = Vec<String>;
type RowIndexMap<'a> = HashMap<PkKey, (usize, &'a Vec<Value>)>;

/// Computes a minimal, 100%-exact composite-PK diff between `old_rows` and `new_rows`.
///
/// For ordered queries (`has_order_by == true`), computes the Longest Increasing Subsequence (LIS)
/// of `old_idx` over retained keys:
/// 1. Emits `Delete` for all old keys NOT in the LIS (removed + moved rows).
/// 2. Emits `Upsert { key, row, index: Some(new_idx) }` in strictly ascending `new_idx` order
///    for all rows NOT in the LIS (new + moved rows) and for LIS rows whose content changed.
///
/// Guarantees:
/// - Zero ordering bugs across all permutations, inserts, deletes, and updates.
/// - O(1) ops for head-insert or middle-insert on a large ordered list.
/// - Automatic fallback to `Snapshot` if PKs are missing/duplicate or ops > 50% of rows.
pub fn build_diff_event(
    version: u64,
    old_rows: &[Vec<Value>],
    new_rows: &[Vec<Value>],
    col_names: &[String],
    pk_spec: &[String],
    has_order_by: bool,
) -> QueryEvent {
    let Some(pk_indices) = resolve_pk_indices(pk_spec, col_names) else {
        return QueryEvent::Snapshot {
            version,
            rows: new_rows.to_vec(),
        };
    };

    let Some(old_map) = index_by_unique_pk(old_rows, &pk_indices) else {
        return QueryEvent::Snapshot {
            version,
            rows: new_rows.to_vec(),
        };
    };
    let Some(new_map) = index_by_unique_pk(new_rows, &pk_indices) else {
        return QueryEvent::Snapshot {
            version,
            rows: new_rows.to_vec(),
        };
    };

    let mut ops = Vec::new();

    if !has_order_by {
        for key in old_map.keys() {
            if !new_map.contains_key(key) {
                ops.push(PatchOp::Delete { key: key.clone() });
            }
        }
        for row in new_rows {
            let key = extract_key(row, &pk_indices);
            match old_map.get(&key) {
                Some((_, old_row)) if *old_row == row => {}
                _ => ops.push(PatchOp::Upsert {
                    key,
                    row: row.clone(),
                    index: None,
                }),
            }
        }
    } else {
        let mut seq: Vec<(usize, PkKey)> = Vec::new();
        let mut new_keys: Vec<PkKey> = Vec::with_capacity(new_rows.len());
        for row in new_rows {
            let key = extract_key(row, &pk_indices);
            if let Some(&(old_idx, _)) = old_map.get(&key) {
                seq.push((old_idx, key.clone()));
            }
            new_keys.push(key);
        }

        let lis_keys = compute_lis_keys(&seq);

        // Step A: Delete every old key not in `lis_keys` (removed + moved rows).
        for row in old_rows {
            let key = extract_key(row, &pk_indices);
            if !lis_keys.contains(&key) {
                ops.push(PatchOp::Delete { key });
            }
        }

        // Step B: Upsert in strictly ascending `new_idx` order.
        for (new_idx, (row, key)) in new_rows.iter().zip(new_keys).enumerate() {
            if lis_keys.contains(&key)
                && let Some(&(_, old_row)) = old_map.get(&key)
                && old_row == row
            {
                continue;
            }
            ops.push(PatchOp::Upsert {
                key,
                row: row.clone(),
                index: Some(new_idx),
            });
        }
    }

    if new_rows.len() >= 10 && ops.len() > new_rows.len() / 2 {
        return QueryEvent::Snapshot {
            version,
            rows: new_rows.to_vec(),
        };
    }

    QueryEvent::Patch { version, ops }
}

/// O(N log N) Longest Increasing Subsequence of `old_idx`, returning the exact set of anchor keys.
fn compute_lis_keys(seq: &[(usize, PkKey)]) -> HashSet<PkKey> {
    let n = seq.len();
    if n == 0 {
        return HashSet::new();
    }
    let mut tails_val: Vec<usize> = Vec::with_capacity(n);
    let mut tails_pos: Vec<usize> = Vec::with_capacity(n);
    let mut prev: Vec<Option<usize>> = vec![None; n];

    for (i, (val, _)) in seq.iter().enumerate() {
        let pos = tails_val.partition_point(|&x| x < *val);
        if pos > 0 {
            prev[i] = Some(tails_pos[pos - 1]);
        }
        if pos == tails_val.len() {
            tails_val.push(*val);
            tails_pos.push(i);
        } else {
            tails_val[pos] = *val;
            tails_pos[pos] = i;
        }
    }

    let mut out = HashSet::with_capacity(tails_pos.len());
    let mut cur = tails_pos.last().copied();
    while let Some(idx) = cur {
        out.insert(seq[idx].1.clone());
        cur = prev[idx];
    }
    out
}

fn resolve_pk_indices(pk_spec: &[String], col_names: &[String]) -> Option<Vec<usize>> {
    if pk_spec.is_empty() {
        return None;
    }
    let mut indices = Vec::with_capacity(pk_spec.len());
    for spec in pk_spec {
        if let Ok(pos) = spec.parse::<usize>() {
            indices.push(pos);
        } else {
            let pos = col_names.iter().position(|c| c == spec)?;
            indices.push(pos);
        }
    }
    Some(indices)
}

fn extract_key(row: &[Value], pk_indices: &[usize]) -> PkKey {
    pk_indices
        .iter()
        .map(|&i| match row.get(i) {
            Some(Value::String(s)) => s.clone(),
            Some(v) => v.to_string(),
            None => "null".to_string(),
        })
        .collect()
}

fn index_by_unique_pk<'a>(rows: &'a [Vec<Value>], pk_indices: &[usize]) -> Option<RowIndexMap<'a>> {
    let mut map = HashMap::with_capacity(rows.len());
    for (idx, row) in rows.iter().enumerate() {
        let key = extract_key(row, pk_indices);
        if map.insert(key, (idx, row)).is_some() {
            return None;
        }
    }
    Some(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn apply_patch_ops(
        old: &[Vec<Value>],
        ops: &[PatchOp],
        pk_indices: &[usize],
    ) -> Vec<Vec<Value>> {
        let mut rows = old.to_vec();
        for op in ops {
            match op {
                PatchOp::Delete { key } => {
                    rows.retain(|r| &extract_key(r, pk_indices) != key);
                }
                PatchOp::Upsert { key, row, index } => {
                    rows.retain(|r| &extract_key(r, pk_indices) != key);
                    if let Some(pos) = index {
                        let clamped = (*pos).min(rows.len());
                        rows.insert(clamped, row.clone());
                    } else {
                        rows.push(row.clone());
                    }
                }
            }
        }
        rows
    }

    #[test]
    fn diff_emits_minimal_upsert_and_delete() {
        let cols = vec!["id".into(), "title".into()];
        let old = vec![
            vec![json!(1), json!("a")],
            vec![json!(2), json!("b")],
            vec![json!(3), json!("c")],
        ];
        let new = vec![
            vec![json!(1), json!("a")],
            vec![json!(3), json!("c-edited")],
            vec![json!(4), json!("d")],
        ];
        let ev = build_diff_event(2, &old, &new, &cols, &["id".into()], true);
        let QueryEvent::Patch { version, ops } = ev else {
            panic!("expected Patch");
        };
        assert_eq!(version, 2);
        assert_eq!(apply_patch_ops(&old, &ops, &[0]), new);
        assert_eq!(ops.len(), 3);
    }

    #[test]
    fn head_insert_on_ordered_list_is_one_op() {
        let cols = vec!["id".into(), "title".into()];
        let old: Vec<Vec<Value>> = (1..=50)
            .map(|i| vec![json!(i), json!(format!("r{i}"))])
            .collect();
        let mut new = vec![vec![json!(0), json!("head")]];
        new.extend(old.iter().cloned());

        let ev = build_diff_event(2, &old, &new, &cols, &["id".into()], true);
        let QueryEvent::Patch { ops, .. } = ev else {
            panic!("expected Patch, not Snapshot");
        };
        assert_eq!(ops.len(), 1, "head-insert must emit exactly 1 op via LIS!");
        assert_eq!(apply_patch_ops(&old, &ops, &[0]), new);
    }

    #[test]
    fn exhaustive_small_ordered_diff_is_100_percent_exact() {
        let cols = vec!["id".into(), "v".into()];
        let mut lists: Vec<Vec<i32>> = vec![vec![]];
        let keys = [1, 2, 3, 4];
        for &a in &keys {
            lists.push(vec![a]);
            for &b in &keys {
                if b == a {
                    continue;
                }
                lists.push(vec![a, b]);
                for &c in &keys {
                    if c == a || c == b {
                        continue;
                    }
                    lists.push(vec![a, b, c]);
                    for &d in &keys {
                        if d == a || d == b || d == c {
                            continue;
                        }
                        lists.push(vec![a, b, c, d]);
                    }
                }
            }
        }
        lists.push(vec![4, 2, 5, 1]);
        lists.push(vec![5, 2, 4, 1]);
        lists.push(vec![1, 5, 3, 2]);

        let mut tested = 0usize;
        for old_ids in &lists {
            let old_rows: Vec<Vec<Value>> = old_ids
                .iter()
                .map(|&id| vec![json!(id), json!(format!("old-{id}"))])
                .collect();
            for new_ids in &lists {
                for modify_even in [false, true] {
                    let new_rows: Vec<Vec<Value>> = new_ids
                        .iter()
                        .map(|&id| {
                            let val = if modify_even && id % 2 == 0 {
                                format!("new-{id}")
                            } else {
                                format!("old-{id}")
                            };
                            vec![json!(id), json!(val)]
                        })
                        .collect();

                    let ev = build_diff_event(2, &old_rows, &new_rows, &cols, &["id".into()], true);
                    let applied = match ev {
                        QueryEvent::Patch { ops, .. } => apply_patch_ops(&old_rows, &ops, &[0]),
                        QueryEvent::Snapshot { rows, .. } => rows,
                        QueryEvent::Resync { .. } => panic!("unexpected resync"),
                    };
                    assert_eq!(
                        applied, new_rows,
                        "ordered diff mismatch for old={old_ids:?} -> new={new_ids:?} (modify_even={modify_even})"
                    );
                    tested += 1;
                }
            }
        }
        assert!(tested > 9_000);
    }

    #[test]
    fn diff_falls_back_to_snapshot_on_duplicate_keys() {
        let cols = vec!["id".into(), "tag".into()];
        let old = vec![vec![json!(1), json!("x")]];
        let new = vec![vec![json!(1), json!("x")], vec![json!(1), json!("y")]];
        let ev = build_diff_event(2, &old, &new, &cols, &["id".into()], false);
        assert!(matches!(ev, QueryEvent::Snapshot { .. }));
    }
}
