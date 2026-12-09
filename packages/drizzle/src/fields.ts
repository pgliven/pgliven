import type { ColumnDescriptor, RelationDescriptor } from "@pgliven/core";

const SYM_IS_TABLE = Symbol.for("drizzle:IsDrizzleTable");
const SYM_COLUMNS = Symbol.for("drizzle:Columns");
const SYM_EXTRA_CONFIG_BUILDER = Symbol.for("drizzle:ExtraConfigBuilder");
const SYM_TABLE_NAME = Symbol.for("drizzle:Name");
const SYM_ENTITY_KIND = Symbol.for("drizzle:entityKind");

function getEntityKind(val: unknown): string | undefined {
  if (!val || typeof val !== "object") return undefined;
  const ctor = (val as { constructor?: unknown }).constructor;
  if (!ctor || (typeof ctor !== "function" && typeof ctor !== "object")) return undefined;
  const kind = (ctor as Record<symbol, unknown>)[SYM_ENTITY_KIND];
  return typeof kind === "string" ? kind : undefined;
}

const IDENTITY_ARROW_RE =
  /^(?:\(\s*([A-Za-z_$][\w$]*)\s*\)|([A-Za-z_$][\w$]*))\s*=>\s*(?:\{\s*(?:["']use strict["']\s*;\s*)?return(?:\s+\1\2|\s*\(\s*\1\2\s*\))\s*;?\s*\}|\(\s*\1\2\s*\)|\1\2)$/;
const IDENTITY_FN_RE =
  /^(?:function(?:\s+[A-Za-z_$][\w$]*)?|[A-Za-z_$][\w$]*)\s*\(\s*([A-Za-z_$][\w$]*)\s*\)\s*\{\s*(?:["']use strict["']\s*;\s*)?return(?:\s+\1|\s*\(\s*\1\s*\))\s*;?\s*\}$/;

/** Minimal structural shape of a Drizzle `PgColumn` entry. */
interface DrizzleColumnLike {
  name?: string;
  dataType?: string;
  columnType?: string;
  withTimezone?: boolean;
  primary?: boolean;
  table?: unknown;
}

interface DrizzleJoinLike {
  joinType?: string;
  table?: unknown;
}

interface DrizzleRelationalSelectionItem {
  dbKey: string;
  tsKey: string;
  field: unknown;
  relationTableTsKey?: string;
  isJson: boolean;
  selection: DrizzleRelationalSelectionItem[];
}

interface DrizzleRelationalTableConfig {
  relations?: Record<string, { constructor?: { name?: string } }>;
}

/** Minimal structural shape of a Drizzle `SELECT` query builder (`db.select().from(...)`). */
export interface DrizzleSelectQueryLike<TResult = unknown[]> {
  toSQL(): { sql: string; params: unknown[] };
  config?: {
    fields?: Record<string, unknown>;
    joins?: DrizzleJoinLike[];
  };
  readonly _?: {
    readonly result?: TResult;
  };
}

/** Minimal structural shape of a Drizzle relational query (`db.query.*.findMany()` / `findFirst()`). */
export interface DrizzleRelationalQueryLike {
  toSQL(): { sql: string; params: unknown[] };
  _getQuery(): {
    tableTsKey?: string;
    selection: DrizzleRelationalSelectionItem[];
  };
  schema?: Record<string, DrizzleRelationalTableConfig>;
  tableConfig?: DrizzleRelationalTableConfig;
  mode?: "many" | "first";
}

export type DrizzleLiveQueryLike = DrizzleSelectQueryLike | DrizzleRelationalQueryLike;

export function isDrizzleRelationalQuery(query: unknown): query is DrizzleRelationalQueryLike {
  return (
    query !== null &&
    typeof query === "object" &&
    "_getQuery" in query &&
    typeof (query as { _getQuery?: unknown })._getQuery === "function" &&
    "toSQL" in query &&
    typeof (query as { toSQL?: unknown }).toSQL === "function"
  );
}

export interface ExtractedDrizzleMeta {
  columns: ColumnDescriptor[];
  /** Auto-discovered positional primary key indices (both `.primaryKey()` and composite `primaryKey({ columns })`). */
  autoPkIndices: number[];
}

function isDrizzleTable(val: unknown): val is Record<symbol, unknown> {
  return val !== null && typeof val === "object" && (val as Record<symbol, unknown>)[SYM_IS_TABLE] === true;
}

function isDrizzleColumn(val: unknown): val is DrizzleColumnLike {
  return (
    val !== null &&
    typeof val === "object" &&
    ("columnType" in val || "dataType" in val) &&
    "table" in val
  );
}

function isDrizzleSqlExpr(val: unknown): val is {
  decoder?: { mapFromDriverValue?: unknown };
  queryChunks?: unknown;
  getSQL?: unknown;
} {
  return (
    val !== null &&
    typeof val === "object" &&
    ("queryChunks" in val || "decoder" in val || "getSQL" in val)
  );
}

function inferColumnJsMode(col: DrizzleColumnLike): ColumnDescriptor["jsMode"] {
  if (col.columnType === "PgCustomColumn") {
    throw new Error(
      `Column '${col.name ?? "unknown"}' uses Drizzle customType(), which is not supported in PGLiven V1 because custom JS decoders cannot run on live wire patches.`,
    );
  }
  if (col.dataType === "date") {
    // Drizzle's `timestamp()` (default: without timezone, mode: "date") interprets naive timestamps as UTC!
    if (col.columnType === "PgTimestamp" && col.withTimezone === false) {
      return "date_utc";
    }
    return "date";
  }
  if (
    col.columnType === "PgBigInt53" ||
    col.columnType === "PgBigSerial53" ||
    col.columnType === "PgNumericNumber"
  ) {
    return "number";
  }
  if (col.dataType === "number") {
    return "default";
  }
  if (col.columnType === "PgBigInt64" || col.dataType === "bigint") {
    return "bigint";
  }
  return "default";
}

function inferSqlExprJsMode(
  expr: { decoder?: { mapFromDriverValue?: unknown } },
  fieldName: string,
): ColumnDescriptor["jsMode"] {
  const fn = expr.decoder?.mapFromDriverValue;
  if (!fn || fn === String || fn === Boolean) {
    return "default";
  }
  if (fn === Number) {
    return "number";
  }
  if (fn === BigInt) {
    return "bigint";
  }
  // Drizzle's built-in noopDecoder returns its argument unchanged; match minification-safe identity forms
  // without invoking unknown user `.mapWith()` decoders.
  if (typeof fn === "function") {
    const src = Function.prototype.toString.call(fn).trim();
    if (IDENTITY_ARROW_RE.test(src) || IDENTITY_FN_RE.test(src)) {
      return "default";
    }
    throw new Error(
      `SQL expression '${fieldName}' uses a custom .mapWith() decoder which is not supported in PGLiven V1 (supported: Number, BigInt, String, Boolean).`,
    );
  }
  return "default";
}

/** Collects composite PK columns declared via `pgTable(..., (t) => [primaryKey({ columns: [...] })])`. */
function getCompositePkColumns(table: unknown): Set<unknown> {
  const pks = new Set<unknown>();
  if (!table || typeof table !== "object") return pks;
  const builder = (table as Record<symbol, unknown>)[SYM_EXTRA_CONFIG_BUILDER];
  if (typeof builder !== "function") return pks;

  try {
    const extra = builder(table);
    const items = Array.isArray(extra)
      ? extra
      : extra && typeof extra === "object"
        ? Object.values(extra)
        : [];
    for (const item of items) {
      if (
        item &&
        typeof item === "object" &&
        "columns" in item &&
        Array.isArray((item as { columns?: unknown }).columns)
      ) {
        const kind = getEntityKind(item);
        const isPkBuilder =
          kind === "PgPrimaryKeyBuilder" ||
          kind === "PrimaryKeyBuilder" ||
          (kind === undefined &&
            (item as { constructor?: { name?: string } }).constructor?.name ===
              "PrimaryKeyBuilder");
        if (isPkBuilder) {
          for (const col of (item as { columns: unknown[] }).columns) {
            pks.add(col);
          }
        }
      }
    }
  } catch {
    // Ignore custom extra-config builders that require runtime context.
  }
  return pks;
}

function resolveRelationMode(
  tableConfig: DrizzleRelationalTableConfig | undefined,
  relKey: string,
): "one" | "many" {
  const rel = tableConfig?.relations?.[relKey];
  if (!rel || typeof rel !== "object") return "many";
  const kind = getEntityKind(rel);
  if (kind === "One") return "one";
  if (kind === "Many") return "many";
  if ("isNullable" in rel || rel.constructor?.name === "One") return "one";
  return "many";
}

function extractRelationalSelection(
  selection: DrizzleRelationalSelectionItem[],
  tableConfig: DrizzleRelationalTableConfig | undefined,
  schema: Record<string, DrizzleRelationalTableConfig> | undefined,
  compositePkCache: Map<unknown, Set<unknown>>,
  collectAutoPk: boolean,
): ExtractedDrizzleMeta {
  const columns: ColumnDescriptor[] = [];
  const autoPkIndices: number[] = [];

  const isPkColumn = (col: DrizzleColumnLike): boolean => {
    if (col.primary === true) return true;
    if (!col.table) return false;
    let set = compositePkCache.get(col.table);
    if (!set) {
      set = getCompositePkColumns(col.table);
      compositePkCache.set(col.table, set);
    }
    return set.has(col);
  };

  for (let i = 0; i < selection.length; i++) {
    const item = selection[i]!;
    if (item.isJson) {
      const mode = resolveRelationMode(tableConfig, item.tsKey);
      const childTableConfig = item.relationTableTsKey
        ? schema?.[item.relationTableTsKey]
        : undefined;
      const nested = extractRelationalSelection(
        item.selection ?? [],
        childTableConfig,
        schema,
        compositePkCache,
        false,
      );
      const relation: RelationDescriptor = {
        mode,
        columns: nested.columns,
      };
      columns.push({
        index: i,
        path: [item.tsKey],
        pgType: "json",
        relation,
      });
    } else if (isDrizzleColumn(item.field)) {
      columns.push({
        index: i,
        path: [item.tsKey],
        pgType: "",
        jsMode: inferColumnJsMode(item.field),
      });
      if (collectAutoPk && isPkColumn(item.field)) {
        autoPkIndices.push(i);
      }
    } else if (
      item.field &&
      typeof item.field === "object" &&
      "sql" in item.field &&
      isDrizzleSqlExpr((item.field as { sql?: unknown }).sql)
    ) {
      const sqlExpr = (item.field as { sql: { decoder?: { mapFromDriverValue?: unknown } } }).sql;
      columns.push({
        index: i,
        path: [item.tsKey],
        pgType: "",
        jsMode: inferSqlExprJsMode(sqlExpr, item.tsKey),
      });
    } else if (isDrizzleSqlExpr(item.field)) {
      columns.push({
        index: i,
        path: [item.tsKey],
        pgType: "",
        jsMode: inferSqlExprJsMode(item.field, item.tsKey),
      });
    } else {
      columns.push({
        index: i,
        path: [item.tsKey],
        pgType: "",
        jsMode: "default",
      });
    }
  }

  return { columns, autoPkIndices };
}

/**
 * Walks Drizzle's query metadata in exact SQL projection order, producing positional
 * `ColumnDescriptor`s for BOTH:
 * - `db.select().from(...)` (flat selects, joins, `LEFT JOIN` nullable groups, `.mapWith(...)`)
 * - `db.query.*.findMany({ with: ... })` / `findFirst()` (arbitrarily nested `one` & `many` relations!)
 *
 * Also auto-discovers both `.primaryKey()` and composite `primaryKey({ columns })`!
 */
export function extractDrizzleColumns(query: DrizzleLiveQueryLike): ExtractedDrizzleMeta {
  if (isDrizzleRelationalQuery(query)) {
    const built = query._getQuery();
    const rootTableConfig =
      query.tableConfig ?? (built.tableTsKey ? query.schema?.[built.tableTsKey] : undefined);
    return extractRelationalSelection(
      built.selection ?? [],
      rootTableConfig,
      query.schema,
      new Map(),
      true,
    );
  }

  const fields = query.config?.fields;
  if (!fields || typeof fields !== "object") {
    return { columns: [], autoPkIndices: [] };
  }

  // Track tables introduced via outer joins so unmatched rows become `null` instead of `{ id: null, ... }`.
  const outerJoinedTables = new Set<unknown>();
  const outerJoinedTableNames = new Set<string>();
  for (const join of query.config?.joins ?? []) {
    if (join.joinType === "left" || join.joinType === "right" || join.joinType === "full") {
      if (join.table) {
        outerJoinedTables.add(join.table);
        const tname = (join.table as Record<symbol, unknown>)[SYM_TABLE_NAME];
        if (typeof tname === "string") {
          outerJoinedTableNames.add(tname);
        }
      }
    }
  }

  const compositePkCache = new Map<unknown, Set<unknown>>();
  function isPkColumn(col: DrizzleColumnLike): boolean {
    if (col.primary === true) return true;
    if (!col.table) return false;
    let set = compositePkCache.get(col.table);
    if (!set) {
      set = getCompositePkColumns(col.table);
      compositePkCache.set(col.table, set);
    }
    return set.has(col);
  }

  const columns: ColumnDescriptor[] = [];
  const autoPkIndices: number[] = [];

  function walk(obj: Record<string, unknown>, prefix: string[], groupNullable: string | undefined) {
    for (const [key, val] of Object.entries(obj)) {
      if (isDrizzleTable(val)) {
        const tableCols = val[SYM_COLUMNS] as Record<string, unknown> | undefined;
        if (tableCols && typeof tableCols === "object") {
          const isOuter =
            outerJoinedTables.has(val) ||
            (typeof val[SYM_TABLE_NAME] === "string" &&
              outerJoinedTableNames.has(val[SYM_TABLE_NAME] as string));
          const nextNullable = prefix.length === 0 && isOuter ? key : groupNullable;
          walk(tableCols, [...prefix, key], nextNullable);
        }
      } else if (isDrizzleColumn(val)) {
        const index = columns.length;
        const isOuterCol =
          prefix.length === 1 &&
          val.table !== undefined &&
          (outerJoinedTables.has(val.table) ||
            (typeof (val.table as Record<symbol, unknown>)[SYM_TABLE_NAME] === "string" &&
              outerJoinedTableNames.has(
                (val.table as Record<symbol, unknown>)[SYM_TABLE_NAME] as string,
              )));
        const nullableGroup = groupNullable ?? (isOuterCol ? prefix[0] : undefined);
        columns.push({
          index,
          path: [...prefix, key],
          pgType: "",
          jsMode: inferColumnJsMode(val),
          ...(nullableGroup ? { nullableGroup } : {}),
        });
        if (isPkColumn(val)) {
          autoPkIndices.push(index);
        }
      } else if (isDrizzleSqlExpr(val)) {
        const index = columns.length;
        columns.push({
          index,
          path: [...prefix, key],
          pgType: "",
          jsMode: inferSqlExprJsMode(val, [...prefix, key].join(".")),
          ...(groupNullable ? { nullableGroup: groupNullable } : {}),
        });
      } else if (val !== null && typeof val === "object") {
        walk(val as Record<string, unknown>, [...prefix, key], groupNullable);
      }
    }
  }

  walk(fields, [], undefined);
  return { columns, autoPkIndices };
}

/**
 * Validates that the supplied object is a supported Drizzle live query builder
 * (`db.select().from(...)` or `db.query.*.findMany()` / `findFirst()`).
 */
export function assertSupportedDrizzleQuery(
  query: unknown,
): asserts query is DrizzleLiveQueryLike {
  if (!query || typeof query !== "object") {
    throw new Error(
      "pgliven.query() expects a Drizzle query builder (e.g. `db.select().from(table)` or `db.query.table.findMany()`)",
    );
  }

  if (
    !("toSQL" in query) ||
    typeof (query as { toSQL?: unknown }).toSQL !== "function"
  ) {
    throw new Error(
      "pgliven.query() expects a Drizzle query with `.toSQL()` (e.g. `db.select().from(table)` or `db.query.table.findMany()`).",
    );
  }
}
