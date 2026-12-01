use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use serde_json::Value;
use sqlx::{
    Arguments, Column, Encode, Executor as _, PgPool, Postgres, Row, Type, TypeInfo, ValueRef,
    encode::IsNull,
    postgres::{PgArgumentBuffer, PgArguments, PgRow, PgTypeInfo, types::Oid},
};
use uuid::Uuid;

use crate::canonical::{encode_f32, encode_f64, format_utc_micros};
use crate::engine::EngineError;

/// Binary Postgres parameter pre-encoded ONCE at subscribe time by Postgres's own type input
/// function (`SELECT ($1::pg_catalog.text)::<described_type>`).
///
/// Guarantees 100% parity with `node-postgres` across ALL Postgres types (`bytea`, `timestamp`,
/// `timestamptz`, `date`, `time`, `inet`, `interval`, `numeric[]`, `bigint[]`, custom enums, domains)
/// AND eliminates per-re-query parsing overhead!
#[derive(Debug, Clone)]
pub struct PreEncodedParam {
    pub type_info: PgTypeInfo,
    pub bytes: Option<Vec<u8>>,
}

impl Type<Postgres> for PreEncodedParam {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_name("text")
    }

    fn compatible(_ty: &PgTypeInfo) -> bool {
        true
    }
}

impl<'q> Encode<'q, Postgres> for PreEncodedParam {
    fn encode_by_ref(
        &self,
        buf: &mut PgArgumentBuffer,
    ) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
        match &self.bytes {
            None => Ok(IsNull::Yes),
            Some(b) => {
                buf.extend_from_slice(b);
                Ok(IsNull::No)
            }
        }
    }

    fn produces(&self) -> Option<PgTypeInfo> {
        Some(self.type_info.clone())
    }
}

/// Converts a JSON array string like `[1, "a,b", null]` into a Postgres array literal `{"1","a,b",NULL}`
/// when the target parameter type is an array and the caller supplied JSON array syntax.
fn json_array_to_pg_literal(raw: &str) -> Result<String, String> {
    let vals: Vec<Value> = serde_json::from_str(raw).map_err(|e| e.to_string())?;
    let mut out = String::from("{");
    for (idx, v) in vals.into_iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        match v {
            Value::Null => out.push_str("NULL"),
            Value::String(s) => {
                out.push('"');
                for ch in s.chars() {
                    if ch == '\\' || ch == '"' {
                        out.push('\\');
                    }
                    out.push(ch);
                }
                out.push('"');
            }
            other => {
                let s = other.to_string();
                out.push('"');
                for ch in s.chars() {
                    if ch == '\\' || ch == '"' {
                        out.push('\\');
                    }
                    out.push(ch);
                }
                out.push('"');
            }
        }
    }
    out.push('}');
    Ok(out)
}

/// Infers parameter OIDs and pre-encodes every text parameter into Postgres's exact native
/// wire-binary bytes inside ONE pinned read-only transaction (100% PgBouncer / Neon `-pooler` safe,
/// zero `sqlx::Executor::describe` named protocol statements!).
pub async fn pre_encode_params_for_sql(
    pool: &PgPool,
    sql: &str,
    params: &[Option<String>],
) -> Result<Vec<PreEncodedParam>, EngineError> {
    if params.is_empty() {
        return Ok(Vec::new());
    }

    let mut conn = pool.acquire().await?;
    conn.execute("BEGIN TRANSACTION READ ONLY").await?;

    let prep_name = format!("_pgliven_d_{}", Uuid::new_v4().simple());
    let pre_res: Result<Vec<PreEncodedParam>, EngineError> = async {
        // 1. Let Postgres infer exact parameter OIDs & schema-qualified type names via SQL PREPARE
        //    (Simple Query Protocol — never triggers sqlx's `sqlx_s_N` prepared-statement cache!).
        let prepare_sql = format!("PREPARE {prep_name} AS {sql}");
        conn.execute(prepare_sql.as_str()).await?;

        let meta_res = sqlx::query(
            "SELECT
                ARRAY(
                    SELECT t::oid::bigint
                    FROM pg_catalog.unnest(parameter_types) WITH ORDINALITY AS u(t, ord)
                    ORDER BY ord
                ) AS param_oids,
                ARRAY(
                    SELECT pg_catalog.format_type(t::oid, NULL)
                    FROM pg_catalog.unnest(parameter_types) WITH ORDINALITY AS u(t, ord)
                    ORDER BY ord
                ) AS param_fmts
             FROM pg_catalog.pg_prepared_statements
             WHERE name = $1",
        )
        .persistent(false)
        .bind(&prep_name)
        .fetch_optional(&mut *conn)
        .await;

        let dealloc_sql = format!("DEALLOCATE {prep_name}");
        let _ = conn.execute(dealloc_sql.as_str()).await;

        let meta_row = meta_res?;
        let (param_oids, param_fmts): (Vec<i64>, Vec<String>) = match meta_row {
            Some(r) => (
                r.try_get::<Option<Vec<i64>>, _>("param_oids")?
                    .unwrap_or_default(),
                r.try_get::<Option<Vec<String>>, _>("param_fmts")?
                    .unwrap_or_default(),
            ),
            None => (Vec::new(), Vec::new()),
        };

        let mut non_null_indices: Vec<usize> = Vec::new();
        let mut select_exprs: Vec<String> = Vec::new();
        let mut text_binds: Vec<String> = Vec::new();
        let mut resolved_types: Vec<(PgTypeInfo, String)> = Vec::with_capacity(params.len());

        for (i, raw_opt) in params.iter().enumerate() {
            let ty = param_oids
                .get(i)
                .map(|&oid| PgTypeInfo::with_oid(Oid(oid as u32)))
                .unwrap_or_else(|| PgTypeInfo::with_name("text"));
            let sql_type = param_fmts
                .get(i)
                .cloned()
                .unwrap_or_else(|| "text".to_string());
            resolved_types.push((ty, sql_type.clone()));

            if let Some(raw) = raw_opt {
                let bind_idx = text_binds.len() + 1;
                let normalized_raw = if sql_type.ends_with("[]") && raw.trim_start().starts_with('[') {
                    json_array_to_pg_literal(raw.trim()).map_err(|detail| EngineError::ParamBind {
                        index: i + 1,
                        pg_type: sql_type.clone(),
                        detail,
                    })?
                } else {
                    raw.clone()
                };
                non_null_indices.push(i);
                select_exprs.push(format!("(${bind_idx}::pg_catalog.text)::{sql_type}"));
                text_binds.push(normalized_raw);
            }
        }

        let mut out: Vec<PreEncodedParam> = resolved_types
            .iter()
            .map(|(ty, _)| PreEncodedParam {
                type_info: ty.clone(),
                bytes: None,
            })
            .collect();

        if select_exprs.is_empty() {
            return Ok(out);
        }

        sqlx::query(
            "SELECT
                pg_catalog.set_config('TimeZone', 'UTC', true),
                pg_catalog.set_config('DateStyle', 'ISO', true),
                pg_catalog.set_config('IntervalStyle', 'postgres', true),
                pg_catalog.set_config('extra_float_digits', '1', true)",
        )
        .persistent(false)
        .execute(&mut *conn)
        .await?;

        let cast_sql = format!("SELECT {}", select_exprs.join(", "));
        let mut q = sqlx::query(&cast_sql).persistent(false);
        for val in &text_binds {
            q = q.bind(val);
        }
        let row = q.fetch_one(&mut *conn).await.map_err(|e| EngineError::ParamBind {
            index: 1,
            pg_type: "params".into(),
            detail: e.to_string(),
        })?;

        for (col_idx, &param_idx) in non_null_indices.iter().enumerate() {
            let raw_ref = row.try_get_raw(col_idx)?;
            let bytes = raw_ref
                .as_bytes()
                .map_err(|e| EngineError::ParamBind {
                    index: param_idx + 1,
                    pg_type: resolved_types[param_idx].1.clone(),
                    detail: e.to_string(),
                })?
                .to_vec();
            out[param_idx].bytes = Some(bytes);
        }

        Ok(out)
    }
    .await;

    let _ = conn.execute("ROLLBACK").await;
    pre_res
}

/// Binds already pre-encoded Postgres binary parameters into `PgArguments` with zero parsing.
pub fn bind_pre_encoded_params(params: &[PreEncodedParam]) -> Result<PgArguments, EngineError> {
    let mut args = PgArguments::default();
    for (i, p) in params.iter().enumerate() {
        args.add(p.clone()).map_err(|e| EngineError::ParamBind {
            index: i + 1,
            pg_type: p.type_info.name().to_string(),
            detail: e.to_string(),
        })?;
    }
    Ok(args)
}

/// Decodes a `sqlx::postgres::PgRow` into PGLiven's canonical JSON representation.
/// Never panics on `'infinity'` timestamps/dates, never emits control-character garbage
/// for unsupported binary types, and preserves exact Postgres `numeric` display scale (`dscale`).
pub fn decode_pg_row_canonical(row: &PgRow) -> Result<Vec<Value>, EngineError> {
    let mut out = Vec::with_capacity(row.len());
    for (idx, col) in row.columns().iter().enumerate() {
        let raw = row.try_get_raw(idx)?;
        if raw.is_null() {
            out.push(Value::Null);
            continue;
        }
        let ty = col.type_info().name().to_ascii_lowercase();
        let val = match ty.as_str() {
            "bool" => Value::Bool(row.try_get::<bool, _>(idx)?),
            "int2" => Value::from(row.try_get::<i16, _>(idx)?),
            "int4" => Value::from(row.try_get::<i32, _>(idx)?),
            "int8" => Value::String(row.try_get::<i64, _>(idx)?.to_string()),
            "oid" => Value::from(row.try_get::<Oid, _>(idx)?.0),
            "float4" => encode_f32(row.try_get::<f32, _>(idx)?),
            "float8" => encode_f64(row.try_get::<f64, _>(idx)?),
            "numeric" => {
                // Postgres binary numeric header:
                // 0..2: ndigits, 2..4: weight, 4..6: sign, 6..8: dscale (display scale).
                let mut dscale: Option<i64> = None;
                if let Ok(bytes) = raw.as_bytes()
                    && bytes.len() >= 8
                {
                    let sign = u16::from_be_bytes([bytes[4], bytes[5]]);
                    if sign == 0xC000 {
                        out.push(Value::String("NaN".into()));
                        continue;
                    } else if sign == 0xD000 {
                        out.push(Value::String("Infinity".into()));
                        continue;
                    } else if sign == 0xF000 {
                        out.push(Value::String("-Infinity".into()));
                        continue;
                    }
                    dscale = Some(u16::from_be_bytes([bytes[6], bytes[7]]) as i64);
                }
                let bd: BigDecimal = row.try_get(idx)?;
                let formatted = match dscale {
                    Some(ds) => bd.with_scale(ds).to_plain_string(),
                    None => bd.to_plain_string(),
                };
                Value::String(formatted)
            }
            "uuid" => Value::String(row.try_get::<Uuid, _>(idx)?.hyphenated().to_string()),
            "timestamptz" => {
                if let Ok(bytes) = raw.as_bytes()
                    && bytes.len() == 8
                {
                    let micros = i64::from_be_bytes(bytes.try_into().unwrap());
                    if micros == i64::MAX {
                        out.push(Value::String("infinity".into()));
                        continue;
                    } else if micros == i64::MIN {
                        out.push(Value::String("-infinity".into()));
                        continue;
                    }
                }
                Value::String(format_utc_micros(row.try_get::<DateTime<Utc>, _>(idx)?))
            }
            "timestamp" => {
                if let Ok(bytes) = raw.as_bytes()
                    && bytes.len() == 8
                {
                    let micros = i64::from_be_bytes(bytes.try_into().unwrap());
                    if micros == i64::MAX {
                        out.push(Value::String("infinity".into()));
                        continue;
                    } else if micros == i64::MIN {
                        out.push(Value::String("-infinity".into()));
                        continue;
                    }
                }
                let dt: NaiveDateTime = row.try_get(idx)?;
                Value::String(dt.format("%Y-%m-%dT%H:%M:%S%.6f").to_string())
            }
            "date" => {
                if let Ok(bytes) = raw.as_bytes()
                    && bytes.len() == 4
                {
                    let days = i32::from_be_bytes(bytes.try_into().unwrap());
                    if days == i32::MAX {
                        out.push(Value::String("infinity".into()));
                        continue;
                    } else if days == i32::MIN {
                        out.push(Value::String("-infinity".into()));
                        continue;
                    }
                }
                let d: NaiveDate = row.try_get(idx)?;
                Value::String(d.format("%Y-%m-%d").to_string())
            }
            "time" => {
                let t: NaiveTime = row.try_get(idx)?;
                Value::String(t.format("%H:%M:%S%.6f").to_string())
            }
            "json" | "jsonb" => row.try_get::<Value, _>(idx)?,
            "bytea" => {
                let bytes: Vec<u8> = row.try_get(idx)?;
                Value::String(format!("\\x{}", hex::encode(bytes)))
            }
            "text" | "varchar" | "bpchar" | "name" | "citext" | "char" | "unknown" => {
                Value::String(row.try_get::<String, _>(idx)?)
            }
            // Common 1D arrays
            "_text" | "_varchar" | "_bpchar" | "_name" | "text[]" | "varchar[]" | "bpchar[]"
            | "name[]" => {
                let arr: Vec<Option<String>> = row.try_get(idx)?;
                Value::Array(
                    arr.into_iter()
                        .map(|o| o.map(Value::String).unwrap_or(Value::Null))
                        .collect(),
                )
            }
            "_int2" | "int2[]" => {
                let arr: Vec<Option<i16>> = row.try_get(idx)?;
                Value::Array(
                    arr.into_iter()
                        .map(|o| o.map(Value::from).unwrap_or(Value::Null))
                        .collect(),
                )
            }
            "_int4" | "int4[]" => {
                let arr: Vec<Option<i32>> = row.try_get(idx)?;
                Value::Array(
                    arr.into_iter()
                        .map(|o| o.map(Value::from).unwrap_or(Value::Null))
                        .collect(),
                )
            }
            "_int8" | "int8[]" => {
                let arr: Vec<Option<i64>> = row.try_get(idx)?;
                Value::Array(
                    arr.into_iter()
                        .map(|o| o.map(|n| Value::String(n.to_string())).unwrap_or(Value::Null))
                        .collect(),
                )
            }
            "_bool" | "bool[]" => {
                let arr: Vec<Option<bool>> = row.try_get(idx)?;
                Value::Array(
                    arr.into_iter()
                        .map(|o| o.map(Value::Bool).unwrap_or(Value::Null))
                        .collect(),
                )
            }
            "_uuid" | "uuid[]" => {
                let arr: Vec<Option<Uuid>> = row.try_get(idx)?;
                Value::Array(
                    arr.into_iter()
                        .map(|o| {
                            o.map(|u| Value::String(u.hyphenated().to_string()))
                                .unwrap_or(Value::Null)
                        })
                        .collect(),
                )
            }
            "_float4" | "float4[]" => {
                let arr: Vec<Option<f32>> = row.try_get(idx)?;
                Value::Array(
                    arr.into_iter()
                        .map(|o| o.map(encode_f32).unwrap_or(Value::Null))
                        .collect(),
                )
            }
            "_float8" | "float8[]" => {
                let arr: Vec<Option<f64>> = row.try_get(idx)?;
                Value::Array(
                    arr.into_iter()
                        .map(|o| o.map(encode_f64).unwrap_or(Value::Null))
                        .collect(),
                )
            }
            // Reject known binary-encoded built-in types cleanly instead of producing UTF-8 garbage.
            "inet" | "cidr" | "macaddr" | "macaddr8" | "timetz" | "interval" | "money" | "bit"
            | "varbit" | "point" | "line" | "lseg" | "box" | "path" | "polygon" | "circle"
            | "int4range" | "int8range" | "numrange" | "tsrange" | "tstzrange" | "daterange"
            | "int4multirange" | "int8multirange" | "nummultirange" | "tsmultirange"
            | "tstzmultirange" | "datemultirange" | "tsvector" | "tsquery" | "regclass"
            | "regtype" | "regproc" | "xid" | "xid8" | "cid" | "tid" | "pg_lsn" | "record" => {
                return Err(EngineError::UnsupportedColumnType(ty));
            }
            other if other.starts_with('_') || other.ends_with("[]") => {
                return Err(EngineError::UnsupportedColumnType(ty));
            }
            _ => {
                // Custom Postgres enums send plain UTF-8 labels (no NUL bytes) even in binary mode.
                let bytes = raw
                    .as_bytes()
                    .map_err(|_| EngineError::UnsupportedColumnType(ty.clone()))?;
                if bytes.contains(&0) {
                    return Err(EngineError::UnsupportedColumnType(ty));
                }
                let s = std::str::from_utf8(bytes)
                    .map_err(|_| EngineError::UnsupportedColumnType(ty.clone()))?;
                Value::String(s.to_string())
            }
        };
        out.push(val);
    }
    Ok(out)
}
