/**
 * Canonical Postgres-to-JSON value encoder and SHA-256 row hasher.
 * Must stay 100% byte-for-byte identical to `server/src/canonical.rs` and `server/src/pg_codec.rs`
 * (verified continuously against `/test-vectors/canonical.json`).
 */

const PG_OID_TO_TYPE: Record<number, string> = {
  16: "bool",
  17: "bytea",
  18: "char",
  19: "name",
  20: "int8",
  21: "int2",
  23: "int4",
  25: "text",
  26: "oid",
  114: "json",
  700: "float4",
  701: "float8",
  705: "unknown",
  1042: "bpchar",
  1043: "varchar",
  1082: "date",
  1083: "time",
  1114: "timestamp",
  1184: "timestamptz",
  1700: "numeric",
  2950: "uuid",
  3802: "jsonb",
  // 1D arrays
  1000: "_bool",
  1003: "_name",
  1005: "_int2",
  1007: "_int4",
  1009: "_text",
  1014: "_bpchar",
  1015: "_varchar",
  1016: "_int8",
  1021: "_float4",
  1022: "_float8",
  2951: "_uuid",
};

/** Built-in binary Postgres OIDs rejected by the Rust server's canonical decoder. */
const UNSUPPORTED_RESULT_OIDS: Record<number, string> = {
  650: "cidr",
  790: "money",
  829: "macaddr",
  774: "macaddr8",
  869: "inet",
  1186: "interval",
  1266: "timetz",
  1560: "bit",
  1562: "varbit",
  600: "point",
  628: "line",
  601: "lseg",
  603: "box",
  602: "path",
  604: "polygon",
  718: "circle",
  3614: "tsvector",
  3615: "tsquery",
  3904: "int4range",
  3906: "numrange",
  3908: "tsrange",
  3910: "tstzrange",
  3912: "daterange",
  3926: "int8range",
  1182: "_date",
  1185: "_timestamptz",
  1115: "_timestamp",
  1231: "_numeric",
  199: "_json",
  3807: "_jsonb",
};

/** Returns the unsupported type name if the Rust server will reject this result column OID. */
export function unsupportedPgResultOid(oid: number): string | undefined {
  return UNSUPPORTED_RESULT_OIDS[oid];
}

/** Maps a Postgres `dataTypeID` OID to its canonical type name (defaults to `"text"` for enums/custom strings). */
export function pgOidToTypeName(oid: number): string {
  return PG_OID_TO_TYPE[oid] ?? "text";
}

/**
 * Encodes a single Postgres wire-text cell value into PGLiven's canonical JSON value.
 */
export function encodePgTextValue(pgType: string, raw: string | null | undefined): unknown {
  if (raw === null || raw === undefined) {
    return null;
  }

  const ty = pgType.toLowerCase();

  switch (ty) {
    case "bool":
    case "boolean": {
      if (raw === "t" || raw === "true" || raw === "TRUE" || raw === "1") return true;
      if (raw === "f" || raw === "false" || raw === "FALSE" || raw === "0") return false;
      throw new Error(`Invalid Postgres bool: '${raw}'`);
    }
    case "int2":
    case "int4":
    case "smallint":
    case "integer":
    case "oid": {
      const n = Number.parseInt(raw, 10);
      if (!Number.isFinite(n)) throw new Error(`Invalid Postgres ${ty}: '${raw}'`);
      return n;
    }
    case "int8":
    case "bigint":
      return raw;
    case "float4":
    case "real":
    case "float8":
    case "double precision":
      return encodeCanonicalFloat(raw);
    case "numeric":
    case "decimal": {
      const low = raw.toLowerCase();
      if (low === "nan") return "NaN";
      if (low === "infinity" || low === "+infinity") return "Infinity";
      if (low === "-infinity") return "-Infinity";
      return raw;
    }
    case "uuid":
      return raw.toLowerCase();
    case "timestamptz":
    case "timestamp with time zone":
      return encodeTimestamptz(raw);
    case "timestamp":
    case "timestamp without time zone":
      return encodeTimestamp(raw);
    case "date": {
      const low = raw.toLowerCase();
      if (low === "infinity" || low === "-infinity") return low;
      return raw;
    }
    case "time":
    case "time without time zone":
      return encodeTime(raw);
    case "json":
    case "jsonb":
      return JSON.parse(raw);
    case "bytea":
      return raw.startsWith("\\x") || raw.startsWith("\\X")
        ? `\\x${raw.slice(2).toLowerCase()}`
        : raw;
    case "_text":
    case "_varchar":
    case "_bpchar":
    case "_name":
    case "text[]":
    case "varchar[]":
    case "bpchar[]":
    case "name[]":
      return parsePgArrayText(raw).map((el) => (el === null ? null : el));
    case "_int2":
    case "int2[]":
      return parsePgArrayText(raw).map((el) => encodePgTextValue("int2", el));
    case "_int4":
    case "int4[]":
      return parsePgArrayText(raw).map((el) => encodePgTextValue("int4", el));
    case "_int8":
    case "int8[]":
      return parsePgArrayText(raw).map((el) => encodePgTextValue("int8", el));
    case "_bool":
    case "bool[]":
      return parsePgArrayText(raw).map((el) => encodePgTextValue("bool", el));
    case "_uuid":
    case "uuid[]":
      return parsePgArrayText(raw).map((el) => encodePgTextValue("uuid", el));
    case "_float4":
    case "float4[]":
      return parsePgArrayText(raw).map((el) => encodePgTextValue("float4", el));
    case "_float8":
    case "float8[]":
      return parsePgArrayText(raw).map((el) => encodePgTextValue("float8", el));
    default:
      return raw;
  }
}

function encodeCanonicalFloat(raw: string): number | string {
  const low = raw.toLowerCase();
  if (low === "nan") return "NaN";
  if (low === "infinity" || low === "+infinity") return "Infinity";
  if (low === "-infinity") return "-Infinity";
  const f = Number(raw);
  if (Number.isNaN(f)) return "NaN";
  if (!Number.isFinite(f)) return f > 0 ? "Infinity" : "-Infinity";
  if (Object.is(f, -0) || f === 0) return 0;
  return f;
}

function padMicros(frac: string | undefined): string {
  if (!frac) return "000000";
  return frac.length >= 6 ? frac.slice(0, 6) : frac.padEnd(6, "0");
}

function encodeTimestamptz(raw: string): string {
  const low = raw.toLowerCase();
  if (low === "infinity" || low === "-infinity") return low;

  // Match standard ISO timestamptz (4+ digit years; BC dates pass through without crashing).
  const m =
    /^(\d{4,}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}(?::?\d{2})?)$/i.exec(
      raw.trim(),
    );
  if (!m) {
    return raw.trim();
  }
  const [, datePart, timePart, fracPart, tzPart] = m;
  const micros = padMicros(fracPart);

  if (/^(Z|[+-]00(?::?00)?)$/i.test(tzPart)) {
    return `${datePart}T${timePart}.${micros}Z`;
  }

  const isoOffset =
    tzPart.length === 3
      ? `${tzPart}:00`
      : tzPart.length === 5 && !tzPart.includes(":")
        ? `${tzPart.slice(0, 3)}:${tzPart.slice(3)}`
        : tzPart;
  const ms = Date.parse(`${datePart}T${timePart}.${micros.slice(0, 3)}${isoOffset}`);
  if (Number.isNaN(ms)) {
    return raw.trim();
  }
  const subMsMicros = micros.slice(3);
  const utcIso = new Date(ms).toISOString();
  return `${utcIso.slice(0, -1)}${subMsMicros}Z`;
}

function encodeTimestamp(raw: string): string {
  const low = raw.toLowerCase();
  if (low === "infinity" || low === "-infinity") return low;

  const m = /^(\d{4,}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\.(\d+))?$/.exec(raw.trim());
  if (!m) {
    return raw.trim();
  }
  const [, datePart, timePart, fracPart] = m;
  return `${datePart}T${timePart}.${padMicros(fracPart)}`;
}

function encodeTime(raw: string): string {
  const m = /^(\d{2}:\d{2}:\d{2})(?:\.(\d+))?$/.exec(raw.trim());
  if (!m) return raw;
  return `${m[1]}.${padMicros(m[2])}`;
}

/** Parses a Postgres 1D text array literal like `{a,"b,c",NULL}` into `(string | null)[]`. */
export function parsePgArrayText(raw: string): Array<string | null> {
  const trimmed = raw.trim();
  if (!trimmed.startsWith("{") || !trimmed.endsWith("}")) {
    throw new Error(`Invalid Postgres array literal: '${raw}'`);
  }
  const inner = trimmed.slice(1, -1);
  if (inner.length === 0) return [];

  const out: Array<string | null> = [];
  let i = 0;
  while (i < inner.length) {
    if (inner[i] === '"') {
      i++;
      let elem = "";
      while (i < inner.length) {
        const ch = inner[i++];
        if (ch === "\\" && i < inner.length) {
          elem += inner[i++];
        } else if (ch === '"') {
          break;
        } else {
          elem += ch;
        }
      }
      out.push(elem);
      if (inner[i] === ",") i++;
    } else {
      let elem = "";
      while (i < inner.length && inner[i] !== ",") {
        elem += inner[i++];
      }
      if (inner[i] === ",") i++;
      out.push(elem.toUpperCase() === "NULL" ? null : elem);
    }
  }
  return out;
}

function formatPgArrayElement(val: unknown): string {
  if (val === null || val === undefined) return "NULL";
  const str = formatParamForTicket(val);
  if (str === null) return "NULL";
  const escaped = str.replace(/\\/g, "\\\\").replace(/"/g, '\\"');
  return `"${escaped}"`;
}

/**
 * Formats a JS parameter value into a Postgres wire-text string used consistently for BOTH
 * `node-postgres` SSR execution and the Rust server's `pre_encode_params_via_postgres`.
 * Safely handles `BigInt`, `Buffer`/`Uint8Array`, `Date`, 1D arrays (including `bigint[]`), and objects!
 */
export function formatParamForTicket(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "bigint" || typeof value === "number") return String(value);
  if (typeof value === "string") return value;
  if (value instanceof Uint8Array) {
    let hex = "\\x";
    for (const b of value) {
      hex += b.toString(16).padStart(2, "0");
    }
    return hex;
  }
  if (Array.isArray(value)) {
    return `{${value.map(formatPgArrayElement).join(",")}}`;
  }
  if (typeof value === "object") {
    return JSON.stringify(value, (_k, v) => (typeof v === "bigint" ? v.toString() : v));
  }
  return String(value);
}

/**
 * Computes the canonical SHA-256 hex digest over canonical positional rows.
 * Matches `server/src/canonical.rs::canonical_hash_rows` byte-for-byte!
 */
export async function canonicalHashRows(rows: unknown[][]): Promise<string> {
  const json = JSON.stringify(rows);
  const bytes = new TextEncoder().encode(json);
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  return bytesToHex(new Uint8Array(digest));
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (const b of bytes) {
    out += b.toString(16).padStart(2, "0");
  }
  return out;
}
