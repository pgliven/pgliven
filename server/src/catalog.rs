use std::collections::HashMap;

use sqlx::{PgPool, Row};
use thiserror::Error;

#[derive(Debug, Clone)]
pub struct CapturedColumn {
    pub name: String,
    pub pg_type: String,
    pub type_oid: u32,
}

#[derive(Debug, Clone)]
pub struct TableInfo {
    pub relid: u32,
    pub schema: String,
    pub name: String,
    pub relkind: String,
    pub pk_cols: Vec<String>,
    pub captured_cols: Vec<CapturedColumn>,
}

impl TableInfo {
    pub fn qualified_ident(&self) -> String {
        format!(
            "\"{}\".\"{}\"",
            self.schema.replace('"', "\"\""),
            self.name.replace('"', "\"\"")
        )
    }

    pub fn captured_col(&self, col_name: &str) -> Option<&CapturedColumn> {
        self.captured_cols.iter().find(|c| c.name == col_name)
    }
}

#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("database error while inspecting catalog: {0}")]
    Db(#[from] sqlx::Error),
    #[error("table '{0}' was not found in Postgres catalog")]
    TableNotFound(String),
    #[error("relation '{name}' (relkind='{relkind}') is not a plain table; views, foreign tables, and partitioned parent tables are unsupported in V1")]
    NotPlainTable { name: String, relkind: String },
}

/// Statically decides whether a column's type/collation is safe for exact-key index capture.
/// Excludes `citext`, nondeterministic collations, wide/binary types, `numeric`, `timestamptz`, etc.
pub fn is_capturable_type(
    type_name: &str,
    typtype: &str,
    coll_is_deterministic: bool,
    coll_name: Option<&str>,
) -> bool {
    if !coll_is_deterministic {
        return false;
    }
    let ty = type_name.to_ascii_lowercase();
    if ty == "citext" {
        return false;
    }
    if typtype == "e" {
        return true; // Postgres enum
    }
    match ty.as_str() {
        "int2" | "int4" | "int8" | "bool" | "uuid" | "date" => true,
        "text" | "varchar" | "bpchar" | "name" => {
            // Only allow standard / default / C / POSIX collations for exact byte equality.
            matches!(
                coll_name,
                None | Some("default") | Some("C") | Some("POSIX") | Some("C.UTF-8") | Some("ucs_basic")
            )
        }
        _ => false,
    }
}

/// Selectivity score for choosing the best conjunctive index column when a query has multiple
/// `AND col = $N` filters (e.g. `done = false AND org_id = $1` -> strongly prefer `org_id` over `done`!).
pub fn column_selectivity_rank(pg_type: &str) -> u8 {
    match pg_type.to_ascii_lowercase().as_str() {
        "uuid" => 100,
        "int8" | "bigint" => 90,
        "text" | "varchar" | "bpchar" | "name" => 80,
        "int4" | "integer" => 70,
        "int2" | "smallint" | "date" => 50,
        "bool" | "boolean" => 10,
        _ => 60, // enums etc.
    }
}

/// Resolves a table reference `(optional_schema, table_name)` into its catalog metadata.
/// Runs inside a single pinned read-only transaction (PgBouncer / Neon `-pooler` safe).
pub async fn resolve_table(
    pool: &PgPool,
    schema: Option<&str>,
    table_name: &str,
) -> Result<TableInfo, CatalogError> {
    let mut conn = pool.acquire().await?;
    sqlx::Executor::execute(&mut *conn, "BEGIN TRANSACTION READ ONLY").await?;

    let res: Result<TableInfo, CatalogError> = async {
        let row = if let Some(sch) = schema {
            sqlx::query(
                "SELECT c.oid::bigint AS relid, n.nspname, c.relname, c.relkind::text AS relkind
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = $1 AND c.relname = $2
                 LIMIT 1",
            )
            .persistent(false)
            .bind(sch)
            .bind(table_name)
            .fetch_optional(&mut *conn)
            .await?
        } else {
            sqlx::query(
                "SELECT c.oid::bigint AS relid, n.nspname, c.relname, c.relkind::text AS relkind
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                 WHERE c.relname = $1
                   AND n.nspname = ANY(pg_catalog.current_schemas(false))
                 ORDER BY array_position(pg_catalog.current_schemas(false), n.nspname)
                 LIMIT 1",
            )
            .persistent(false)
            .bind(table_name)
            .fetch_optional(&mut *conn)
            .await?
        };

        let Some(row) = row else {
            let display = match schema {
                Some(s) => format!("{s}.{table_name}"),
                None => table_name.to_string(),
            };
            return Err(CatalogError::TableNotFound(display));
        };

        let relid: u32 = row.try_get::<i64, _>("relid")? as u32;
        let resolved_schema: String = row.try_get("nspname")?;
        let resolved_name: String = row.try_get("relname")?;
        let relkind: String = row.try_get("relkind")?;

        // Only plain ordinary tables ('r') in V1; partitioned tables ('p') skip parent triggers on direct child writes.
        if relkind != "r" {
            return Err(CatalogError::NotPlainTable {
                name: format!("{resolved_schema}.{resolved_name}"),
                relkind,
            });
        }

        // Discover composite primary key columns in exact key order.
        let pk_rows = sqlx::query(
            "SELECT a.attname
             FROM pg_catalog.pg_index i
             JOIN unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON TRUE
             JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
             WHERE i.indrelid = $1::oid AND i.indisprimary
             ORDER BY k.ord",
        )
        .persistent(false)
        .bind(relid as i64)
        .fetch_all(&mut *conn)
        .await?;
        let pk_cols: Vec<String> = pk_rows
            .into_iter()
            .map(|r| r.try_get::<String, _>("attname"))
            .collect::<Result<_, _>>()?;

        // Discover statically capturable columns (resolving domains to their base type).
        let col_rows = sqlx::query(
            "SELECT a.attname,
                    COALESCE(bt.typname, t.typname) AS base_typname,
                    COALESCE(bt.typtype, t.typtype)::text AS base_typtype,
                    COALESCE(bt.oid, t.oid)::bigint AS base_type_oid,
                    COALESCE(col.collisdeterministic, TRUE) AS coll_det,
                    col.collname
             FROM pg_catalog.pg_attribute a
             JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
             LEFT JOIN pg_catalog.pg_type bt ON t.typtype = 'd' AND bt.oid = t.typbasetype
             LEFT JOIN pg_catalog.pg_collation col ON col.oid = a.attcollation AND a.attcollation <> 0
             WHERE a.attrelid = $1::oid
               AND a.attnum > 0
               AND NOT a.attisdropped
             ORDER BY a.attnum",
        )
        .persistent(false)
        .bind(relid as i64)
        .fetch_all(&mut *conn)
        .await?;

        let mut captured_cols = Vec::new();
        for r in col_rows {
            let col_name: String = r.try_get("attname")?;
            let base_typname: String = r.try_get("base_typname")?;
            let base_typtype: String = r.try_get("base_typtype")?;
            let base_type_oid: u32 = r.try_get::<i64, _>("base_type_oid")? as u32;
            let coll_det: bool = r.try_get("coll_det")?;
            let coll_name: Option<String> = r.try_get("collname")?;

            if is_capturable_type(&base_typname, &base_typtype, coll_det, coll_name.as_deref()) {
                captured_cols.push(CapturedColumn {
                    name: col_name,
                    pg_type: base_typname,
                    type_oid: base_type_oid,
                });
            }
        }

        Ok(TableInfo {
            relid,
            schema: resolved_schema,
            name: resolved_name,
            relkind,
            pk_cols,
            captured_cols,
        })
    }
    .await;

    let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
    res
}

/// Resolves a comma/dot table specification like `"settings"` or `"billing.invoices"`.
pub async fn resolve_table_spec(pool: &PgPool, spec: &str) -> Result<TableInfo, CatalogError> {
    let trimmed = spec.trim();
    if let Some((sch, tbl)) = trimmed.split_once('.') {
        resolve_table(pool, Some(sch.trim()), tbl.trim()).await
    } else {
        resolve_table(pool, None, trimmed).await
    }
}

/// Fast local normalization for built-in Postgres types (0 DB RTTs!), returning `None`
/// to fall back to Postgres for enums, `bpchar`, or non-ISO date inputs.
fn try_normalize_builtin_locally(pg_type: &str, raw: &str) -> Option<String> {
    let t = raw.trim();
    match pg_type {
        "text" | "varchar" | "name" => Some(raw.to_string()),
        "int2" => t.parse::<i16>().ok().map(|v| v.to_string()),
        "int4" => t.parse::<i32>().ok().map(|v| v.to_string()),
        "int8" => t.parse::<i64>().ok().map(|v| v.to_string()),
        "bool" => match t.to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" | "y" | "on" => Some("true".to_string()),
            "false" | "f" | "0" | "no" | "n" | "off" => Some("false".to_string()),
            _ => None,
        },
        "uuid" => uuid::Uuid::parse_str(t)
            .ok()
            .map(|u| u.hyphenated().to_string()),
        "date" => chrono::NaiveDate::parse_from_str(t, "%Y-%m-%d")
            .ok()
            .map(|d| d.format("%Y-%m-%d").to_string()),
        _ => None,
    }
}

/// Normalizes a bound parameter text value for a specific column type
/// so that e.g. uppercase UUIDs match Postgres's canonical lowercase `::text` output
/// and `date` values always use ISO `YYYY-MM-DD` regardless of session `DateStyle`.
pub async fn normalize_param_for_type(
    pool: &PgPool,
    pg_type: &str,
    raw_value: &str,
) -> Result<String, CatalogError> {
    if let Some(local) = try_normalize_builtin_locally(pg_type, raw_value) {
        return Ok(local);
    }
    let cast_sql = if pg_type.eq_ignore_ascii_case("date") {
        "SELECT pg_catalog.to_char(($1::pg_catalog.text)::pg_catalog.date, 'YYYY-MM-DD') AS norm"
            .to_string()
    } else {
        format!(
            "SELECT (($1::pg_catalog.text)::{})::pg_catalog.text AS norm",
            sanitize_type_ident(pg_type)
        )
    };
    let mut conn = pool.acquire().await?;
    sqlx::Executor::execute(&mut *conn, "BEGIN TRANSACTION READ ONLY").await?;
    let row = sqlx::query(&cast_sql)
        .persistent(false)
        .bind(raw_value)
        .fetch_one(&mut *conn)
        .await;
    let _ = sqlx::Executor::execute(&mut *conn, "ROLLBACK").await;
    Ok(row?.try_get("norm")?)
}

fn sanitize_type_ident(pg_type: &str) -> String {
    format!("\"{}\"", pg_type.replace('"', "\"\""))
}

/// Fetches a map of relid -> TableInfo for a list of table specs.
pub async fn load_tables(
    pool: &PgPool,
    specs: &[String],
) -> Result<HashMap<u32, TableInfo>, CatalogError> {
    let mut map = HashMap::new();
    for spec in specs {
        let info = resolve_table_spec(pool, spec).await?;
        map.insert(info.relid, info);
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capturable_type_allowlist_is_sound() {
        assert!(is_capturable_type("int4", "b", true, None));
        assert!(is_capturable_type("uuid", "b", true, None));
        assert!(is_capturable_type("bool", "b", true, None));
        assert!(is_capturable_type("my_status_enum", "e", true, None));
        assert!(is_capturable_type("text", "b", true, Some("default")));

        assert!(!is_capturable_type("citext", "b", true, None));
        assert!(!is_capturable_type("text", "b", false, Some("nd_icu")));
        assert!(!is_capturable_type("jsonb", "b", true, None));
        assert!(!is_capturable_type("bytea", "b", true, None));
        assert!(!is_capturable_type("numeric", "b", true, None));
        assert!(!is_capturable_type("timestamptz", "b", true, None));
    }
}
