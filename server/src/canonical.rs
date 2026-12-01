use std::str::FromStr;

use bigdecimal::BigDecimal;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde_json::{Number, Value};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum CanonicalError {
    #[error("failed to encode value for Postgres type '{pg_type}': {detail}")]
    Encode { pg_type: String, detail: String },
}

/// Encodes a single Postgres text-format cell value into PGLiven's canonical JSON representation.
/// Both Rust (`server/`) and TypeScript (`@pgliven/core`) implement this exact specification
/// and verify byte-for-byte parity against `test-vectors/canonical.json`.
pub fn encode_pg_text_value(pg_type: &str, raw: Option<&str>) -> Result<Value, CanonicalError> {
    let Some(s) = raw else {
        return Ok(Value::Null);
    };

    let ty = pg_type.trim().to_ascii_lowercase();
    match ty.as_str() {
        "bool" | "boolean" => match s {
            "t" | "true" | "TRUE" | "1" => Ok(Value::Bool(true)),
            "f" | "false" | "FALSE" | "0" => Ok(Value::Bool(false)),
            other => Err(CanonicalError::Encode {
                pg_type: ty,
                detail: format!("unexpected bool literal '{other}'"),
            }),
        },
        "int2" | "smallint" | "int4" | "integer" | "oid" => {
            let n = s.parse::<i64>().map_err(|e| CanonicalError::Encode {
                pg_type: ty,
                detail: e.to_string(),
            })?;
            Ok(Value::Number(Number::from(n)))
        }
        // int8 (bigint) and numeric/decimal stay exact strings to prevent JS >2^53 precision loss.
        "int8" | "bigint" => {
            let _ = s.parse::<i64>().map_err(|e| CanonicalError::Encode {
                pg_type: ty,
                detail: e.to_string(),
            })?;
            Ok(Value::String(s.to_string()))
        }
        "numeric" | "decimal" => {
            if matches!(s, "NaN" | "Infinity" | "-Infinity" | "infinity" | "-infinity") {
                return Ok(Value::String(s.to_string()));
            }
            let d = BigDecimal::from_str(s).map_err(|e| CanonicalError::Encode {
                pg_type: ty,
                detail: e.to_string(),
            })?;
            Ok(Value::String(d.to_plain_string()))
        }
        "float4" | "real" => {
            let f = s.parse::<f32>().map_err(|e| CanonicalError::Encode {
                pg_type: ty,
                detail: e.to_string(),
            })?;
            Ok(encode_f32(f))
        }
        "float8" | "double precision" => {
            let f = s.parse::<f64>().map_err(|e| CanonicalError::Encode {
                pg_type: ty,
                detail: e.to_string(),
            })?;
            Ok(encode_f64(f))
        }
        "uuid" => {
            let u = Uuid::parse_str(s).map_err(|e| CanonicalError::Encode {
                pg_type: ty,
                detail: e.to_string(),
            })?;
            Ok(Value::String(u.hyphenated().to_string()))
        }
        "timestamptz" | "timestamp with time zone" => {
            if matches!(s, "infinity" | "-infinity") {
                return Ok(Value::String(s.to_string()));
            }
            let dt = parse_pg_timestamptz(s).map_err(|detail| CanonicalError::Encode {
                pg_type: ty,
                detail,
            })?;
            Ok(Value::String(format_utc_micros(dt)))
        }
        "timestamp" | "timestamp without time zone" => {
            if matches!(s, "infinity" | "-infinity") {
                return Ok(Value::String(s.to_string()));
            }
            let dt = parse_pg_timestamp(s).map_err(|detail| CanonicalError::Encode {
                pg_type: ty,
                detail,
            })?;
            Ok(Value::String(dt.format("%Y-%m-%dT%H:%M:%S%.6f").to_string()))
        }
        "date" => {
            if matches!(s, "infinity" | "-infinity") {
                return Ok(Value::String(s.to_string()));
            }
            let d = NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|e| CanonicalError::Encode {
                pg_type: ty,
                detail: e.to_string(),
            })?;
            Ok(Value::String(d.format("%Y-%m-%d").to_string()))
        }
        "json" | "jsonb" => {
            let v: Value = serde_json::from_str(s).map_err(|e| CanonicalError::Encode {
                pg_type: ty,
                detail: e.to_string(),
            })?;
            Ok(v)
        }
        "bytea" => {
            if let Some(hex_part) = s.strip_prefix("\\x").or_else(|| s.strip_prefix("\\X")) {
                Ok(Value::String(format!("\\x{}", hex_part.to_ascii_lowercase())))
            } else {
                Ok(Value::String(format!("\\x{}", hex::encode(s.as_bytes()))))
            }
        }
        // text, varchar, bpchar, name, enums, intervals, etc.
        _ => Ok(Value::String(s.to_string())),
    }
}

/// Encodes `f32` using shortest decimal representation (so `0.1f32` -> `0.1`, not `0.10000000149011612`),
/// matching JS `JSON.stringify` for integral floats (`100.0` -> `100`).
pub fn encode_f32(f: f32) -> Value {
    if f.is_nan() {
        return Value::String("NaN".to_string());
    }
    if f.is_infinite() {
        return Value::String(if f.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        });
    }
    if f == 0.0 {
        return Value::Number(Number::from(0));
    }
    let s = f.to_string();
    if let Ok(d) = s.parse::<f64>() {
        return encode_f64(d);
    }
    Value::String(s)
}

/// Encodes `f64` with JS-compatible integral normalization (`100.0` -> `100`, `-0.0` -> `0`),
/// guaranteeing Rust and JS `JSON.stringify` produce identical bytes for SSR hashing.
pub fn encode_f64(f: f64) -> Value {
    if f.is_nan() {
        Value::String("NaN".to_string())
    } else if f.is_infinite() {
        Value::String(if f.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        })
    } else if f == 0.0 {
        Value::Number(Number::from(0))
    } else if f.fract() == 0.0
        && (-9007199254740991.0_f64..=9007199254740991.0_f64).contains(&f)
    {
        Value::Number(Number::from(f as i64))
    } else {
        Number::from_f64(f)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(f.to_string()))
    }
}

pub fn format_utc_micros(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

fn parse_pg_timestamptz(s: &str) -> Result<DateTime<Utc>, String> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    let normalized = normalize_pg_iso_tz(s);
    DateTime::parse_from_rfc3339(&normalized)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| format!("invalid timestamptz '{s}': {e}"))
}

fn parse_pg_timestamp(s: &str) -> Result<NaiveDateTime, String> {
    let normalized = s.replacen(' ', "T", 1);
    NaiveDateTime::parse_from_str(&normalized, "%Y-%m-%dT%H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(&normalized, "%Y-%m-%dT%H:%M:%S"))
        .map_err(|e| format!("invalid timestamp '{s}': {e}"))
}

fn normalize_pg_iso_tz(s: &str) -> String {
    let mut out = s.trim().replacen(' ', "T", 1);
    let bytes = out.as_bytes();
    if bytes.len() >= 3 {
        let sign_pos = bytes.len() - 3;
        if (bytes[sign_pos] == b'+' || bytes[sign_pos] == b'-')
            && bytes[sign_pos + 1].is_ascii_digit()
            && bytes[sign_pos + 2].is_ascii_digit()
        {
            out.push_str(":00");
        }
    }
    out
}

/// Deterministic SHA-256 hex digest over canonical positional rows.
/// Identical to `sha256(JSON.stringify(rows))` in `@pgliven/core`.
pub fn canonical_hash_rows(rows: &[Vec<Value>]) -> String {
    let serialized = serde_json::to_string(rows).expect("canonical JSON values always serialize");
    let digest = Sha256::digest(serialized.as_bytes());
    hex::encode(digest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct VectorFile {
        vectors: Vec<VectorCase>,
    }

    #[derive(Deserialize)]
    struct VectorCase {
        name: String,
        pg_types: Vec<String>,
        raw_text: Vec<Option<String>>,
        expected_json: Vec<Value>,
    }

    #[test]
    fn passes_shared_golden_vectors() {
        let raw = include_str!("../../test-vectors/canonical.json");
        let file: VectorFile = serde_json::from_str(raw).unwrap();
        for case in file.vectors {
            let actual: Vec<Value> = case
                .pg_types
                .iter()
                .zip(case.raw_text.iter())
                .map(|(ty, val)| encode_pg_text_value(ty, val.as_deref()).unwrap())
                .collect();
            assert_eq!(actual, case.expected_json, "mismatch on vector {}", case.name);
        }
    }

    #[test]
    fn canonical_hash_is_deterministic() {
        let rows = vec![vec![Value::from(1), Value::from("acme"), Value::from(true)]];
        let h1 = canonical_hash_rows(&rows);
        let h2 = canonical_hash_rows(&rows);
        assert_eq!(h1, h2);
        assert_eq!(h1.len(), 64);
    }

    #[test]
    fn float_integral_and_f32_match_js_json() {
        assert_eq!(serde_json::to_string(&encode_f64(100.0)).unwrap(), "100");
        assert_eq!(serde_json::to_string(&encode_f64(-0.0)).unwrap(), "0");
        assert_eq!(serde_json::to_string(&encode_f32(0.1_f32)).unwrap(), "0.1");
    }
}
