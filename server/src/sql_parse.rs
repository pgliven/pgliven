use std::collections::{HashMap, HashSet};

use pg_query::protobuf::{
    AExprKind, BoolExprType, Node, RangeVar, SelectStmt, a_const::Val, node::Node as Inner,
};
use thiserror::Error;

use crate::brand;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableRef {
    pub schema: Option<String>,
    pub name: String,
    pub alias: String,
    /// True only when this table reference is a direct top-level `FROM` `RangeVar`
    /// (not inside a subquery/CTE/UNION) and can safely own top-level `WHERE` conjuncts.
    pub is_top_level_direct: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterValueSource {
    /// 1-based `$N` parameter reference.
    Param(usize),
    /// Constant SQL literal.
    Literal(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConjunctiveFilter {
    /// Target table alias (resolved to top-level direct TableRef).
    pub table_alias: Option<String>,
    pub column: String,
    /// One or more candidate values (`col = $1` has 1, `col IN ($1, $2)` has N).
    pub values: Vec<FilterValueSource>,
}

#[derive(Debug, Clone)]
pub struct ParsedQuery {
    pub tables: Vec<TableRef>,
    /// True if any base table `(schema, name)` appears more than once (e.g., self-join or subquery).
    pub duplicate_base_tables: HashSet<(Option<String>, String)>,
    /// True if top-level FROM includes any non-base-table source (subquery/CTE/function) that could shadow unqualified columns.
    pub top_level_has_non_base_from: bool,
    /// Top-level `AND`-conjunctive `col = val` / `col IN (...)` predicates.
    pub filters: Vec<ConjunctiveFilter>,
    pub has_order_by: bool,
    pub has_limit: bool,
    pub has_group_by: bool,
    pub has_distinct: bool,
}

#[derive(Debug, Error)]
pub enum SqlParseError {
    #[error("SQL parse error: {0}")]
    Parse(String),
    #[error("ticket SQL must contain exactly one statement")]
    MultipleStatements,
    #[error("only read-only SELECT statements are allowed")]
    NotSelect,
    #[error("SELECT INTO is not allowed")]
    SelectIntoForbidden,
    #[error("locking clauses (FOR UPDATE / FOR SHARE) are not allowed")]
    LockingClauseForbidden,
    #[error("write CTEs (INSERT/UPDATE/DELETE inside WITH) are not allowed")]
    WriteCteForbidden,
    #[error("VALUES queries without base tables are not allowed")]
    ValuesForbidden,
    #[error("queries cannot reference internal schema '{0}'")]
    InternalSchemaForbidden(String),
    #[error("function '{0}' is not allowlisted for live queries")]
    DisallowedFunction(String),
    #[error("time-varying literal '{0}' is not allowed in live queries")]
    TimeVaryingLiteral(String),
    #[error("unsupported SQL construct '{0}' is rejected by default-deny validator")]
    UnsupportedNode(String),
    #[error("query references no base tables")]
    NoTables,
}

const ALLOWED_FUNCTIONS: &[&str] = &[
    // Aggregates
    "count",
    "sum",
    "avg",
    "min",
    "max",
    "bool_and",
    "bool_or",
    "array_agg",
    "string_agg",
    "json_agg",
    "jsonb_agg",
    "json_object_agg",
    "jsonb_object_agg",
    // Window
    "row_number",
    "rank",
    "dense_rank",
    "lag",
    "lead",
    "first_value",
    "last_value",
    // String / Scalar
    "lower",
    "upper",
    "trim",
    "btrim",
    "ltrim",
    "rtrim",
    "length",
    "char_length",
    "octet_length",
    "substring",
    "substr",
    "left",
    "right",
    "concat",
    "concat_ws",
    "replace",
    "split_part",
    "initcap",
    "md5",
    // Math
    "abs",
    "ceil",
    "ceiling",
    "floor",
    "round",
    "trunc",
    "mod",
    "power",
    "sqrt",
    "sign",
    // Date / Time (pure extraction/truncation only)
    "date_trunc",
    "date_part",
    "extract",
    // JSON / Array
    "json_build_object",
    "jsonb_build_object",
    "json_build_array",
    "jsonb_build_array",
    "jsonb_extract_path",
    "jsonb_extract_path_text",
    "jsonb_array_length",
    "array_length",
    "cardinality",
    "unnest",
    // Conditional / Misc
    "coalesce",
    "nullif",
    "greatest",
    "least",
    "to_char",
];

pub fn parse_and_validate_select(sql: &str) -> Result<ParsedQuery, SqlParseError> {
    let parsed = pg_query::parse(sql).map_err(|e| SqlParseError::Parse(e.to_string()))?;
    if parsed.protobuf.stmts.len() != 1 {
        return Err(SqlParseError::MultipleStatements);
    }

    let raw_stmt = parsed.protobuf.stmts[0]
        .stmt
        .as_ref()
        .and_then(|n| n.node.as_ref())
        .ok_or(SqlParseError::NotSelect)?;

    let Inner::SelectStmt(select) = raw_stmt else {
        return Err(SqlParseError::NotSelect);
    };

    let mut ctx = WalkCtx::default();
    validate_select_stmt(select, &mut ctx, true)?;

    if ctx.tables.is_empty() {
        return Err(SqlParseError::NoTables);
    }

    Ok(ParsedQuery {
        tables: ctx.tables,
        duplicate_base_tables: ctx.duplicate_base_tables,
        top_level_has_non_base_from: ctx.top_level_has_non_base_from,
        filters: ctx.filters,
        has_order_by: !select.sort_clause.is_empty(),
        has_limit: select.limit_count.is_some() || select.limit_offset.is_some(),
        has_group_by: !select.group_clause.is_empty(),
        has_distinct: !select.distinct_clause.is_empty(),
    })
}

#[derive(Default)]
struct WalkCtx {
    tables: Vec<TableRef>,
    base_table_counts: HashMap<(Option<String>, String), usize>,
    duplicate_base_tables: HashSet<(Option<String>, String)>,
    top_level_has_non_base_from: bool,
    cte_names: HashSet<String>,
    filters: Vec<ConjunctiveFilter>,
}

fn validate_select_stmt(
    select: &SelectStmt,
    ctx: &mut WalkCtx,
    is_top_level: bool,
) -> Result<(), SqlParseError> {
    if select.into_clause.is_some() {
        return Err(SqlParseError::SelectIntoForbidden);
    }
    if !select.locking_clause.is_empty() {
        return Err(SqlParseError::LockingClauseForbidden);
    }
    if !select.values_lists.is_empty() {
        return Err(SqlParseError::ValuesForbidden);
    }

    // Validate CTEs BEFORE adding each CTE name to `cte_names` (so `WITH tasks AS (SELECT * FROM tasks)`
    // properly tracks the real base table `tasks` inside its definition!).
    let mut newly_added_ctes = Vec::new();
    if let Some(with) = &select.with_clause {
        for cte_node in &with.ctes {
            let Some(Inner::CommonTableExpr(cte)) = cte_node.node.as_ref() else {
                return Err(SqlParseError::UnsupportedNode("non-CTE in WITH".into()));
            };
            match cte.ctequery.as_ref().and_then(|q| q.node.as_ref()) {
                Some(Inner::SelectStmt(sub)) => validate_select_stmt(sub, ctx, false)?,
                _ => return Err(SqlParseError::WriteCteForbidden),
            }
            if !cte.ctename.is_empty() && ctx.cte_names.insert(cte.ctename.clone()) {
                newly_added_ctes.push(cte.ctename.clone());
            }
        }
    }

    // Set operations (UNION / INTERSECT / EXCEPT).
    if let Some(larg) = &select.larg {
        validate_select_stmt(larg, ctx, false)?;
    }
    if let Some(rarg) = &select.rarg {
        validate_select_stmt(rarg, ctx, false)?;
    }

    // Walk FROM clause to collect tables.
    for from in &select.from_clause {
        walk_from_node(from, ctx, is_top_level && select.larg.is_none() && select.rarg.is_none())?;
    }

    // Walk EVERY clause with strict default-deny expression validator!
    for n in &select.distinct_clause {
        walk_expr(n, ctx)?;
    }
    for n in &select.target_list {
        walk_expr(n, ctx)?;
    }
    if let Some(where_node) = &select.where_clause {
        walk_expr(where_node, ctx)?;
        if is_top_level
            && select.larg.is_none()
            && select.rarg.is_none()
            && !ctx.top_level_has_non_base_from
        {
            extract_conjunctive_filters(where_node, &mut ctx.filters);
        }
    }
    for n in &select.group_clause {
        walk_expr(n, ctx)?;
    }
    if let Some(having) = &select.having_clause {
        walk_expr(having, ctx)?;
    }
    for n in &select.window_clause {
        walk_expr(n, ctx)?;
    }
    for n in &select.sort_clause {
        walk_expr(n, ctx)?;
    }
    if let Some(lim) = &select.limit_count {
        walk_expr(lim, ctx)?;
    }
    if let Some(off) = &select.limit_offset {
        walk_expr(off, ctx)?;
    }

    // Remove scoped CTE names when exiting this SELECT scope.
    for name in newly_added_ctes {
        ctx.cte_names.remove(&name);
    }

    Ok(())
}

fn walk_from_node(
    node: &Node,
    ctx: &mut WalkCtx,
    is_top_level_direct: bool,
) -> Result<(), SqlParseError> {
    let Some(inner) = node.node.as_ref() else {
        return Ok(());
    };
    match inner {
        Inner::RangeVar(rv) => register_range_var(rv, ctx, is_top_level_direct)?,
        Inner::JoinExpr(je) => {
            if let Some(l) = &je.larg {
                walk_from_node(l, ctx, is_top_level_direct)?;
            }
            if let Some(r) = &je.rarg {
                walk_from_node(r, ctx, is_top_level_direct)?;
            }
            if let Some(q) = &je.quals {
                walk_expr(q, ctx)?;
            }
        }
        Inner::RangeSubselect(sub) => {
            if is_top_level_direct {
                ctx.top_level_has_non_base_from = true;
            }
            if let Some(Inner::SelectStmt(s)) = sub.subquery.as_ref().and_then(|q| q.node.as_ref())
            {
                validate_select_stmt(s, ctx, false)?;
            } else {
                return Err(SqlParseError::NotSelect);
            }
        }
        Inner::RangeFunction(rf) => {
            if is_top_level_direct {
                ctx.top_level_has_non_base_from = true;
            }
            for fn_node in &rf.functions {
                walk_expr(fn_node, ctx)?;
            }
        }
        Inner::RangeTableSample(rts) => {
            if is_top_level_direct {
                ctx.top_level_has_non_base_from = true;
            }
            if let Some(rel) = &rts.relation {
                walk_from_node(rel, ctx, false)?;
            }
            for arg in &rts.args {
                walk_expr(arg, ctx)?;
            }
            if let Some(rep) = &rts.repeatable {
                walk_expr(rep, ctx)?;
            }
        }
        other => {
            return Err(SqlParseError::UnsupportedNode(format!(
                "FROM {:?}",
                std::mem::discriminant(other)
            )));
        }
    }
    Ok(())
}

fn register_range_var(
    rv: &RangeVar,
    ctx: &mut WalkCtx,
    is_top_level_direct: bool,
) -> Result<(), SqlParseError> {
    let schema = if rv.schemaname.is_empty() {
        None
    } else {
        Some(rv.schemaname.clone())
    };
    if let Some(s) = &schema
        && s.eq_ignore_ascii_case(brand::SCHEMA_NAME)
    {
        return Err(SqlParseError::InternalSchemaForbidden(s.clone()));
    }
    // Skip CTE references — mark top-level non-base so CTE column aliases aren't mistaken for base columns.
    if schema.is_none() && ctx.cte_names.contains(&rv.relname) {
        if is_top_level_direct {
            ctx.top_level_has_non_base_from = true;
        }
        return Ok(());
    }

    let base_key = (schema.clone(), rv.relname.clone());
    let cnt = ctx.base_table_counts.entry(base_key.clone()).or_insert(0);
    *cnt += 1;
    if *cnt > 1 {
        ctx.duplicate_base_tables.insert(base_key);
    }

    let alias = rv
        .alias
        .as_ref()
        .map(|a| a.aliasname.clone())
        .filter(|a| !a.is_empty())
        .unwrap_or_else(|| rv.relname.clone());

    ctx.tables.push(TableRef {
        schema,
        name: rv.relname.clone(),
        alias,
        is_top_level_direct,
    });
    Ok(())
}

/// Strict DEFAULT-DENY expression walker: every allowed AST node is explicitly handled
/// and recursed into; unknown node types are rejected so dangerous functions cannot hide inside wrappers!
fn walk_expr(node: &Node, ctx: &mut WalkCtx) -> Result<(), SqlParseError> {
    let Some(inner) = node.node.as_ref() else {
        return Ok(());
    };
    match inner {
        // Safe leaf nodes
        Inner::ColumnRef(_)
        | Inner::AConst(_)
        | Inner::ParamRef(_)
        | Inner::AStar(_)
        | Inner::String(_)
        | Inner::Integer(_)
        | Inner::Float(_)
        | Inner::Boolean(_)
        | Inner::TypeName(_) => Ok(()),

        Inner::FuncCall(fc) => {
            let name = extract_func_name(&fc.funcname);
            if !ALLOWED_FUNCTIONS.contains(&name.as_str()) {
                return Err(SqlParseError::DisallowedFunction(name));
            }
            for arg in &fc.args {
                walk_expr(arg, ctx)?;
            }
            if let Some(filter) = &fc.agg_filter {
                walk_expr(filter, ctx)?;
            }
            for ord in &fc.agg_order {
                walk_expr(ord, ctx)?;
            }
            if let Some(over) = &fc.over {
                walk_window_def(over, ctx)?;
            }
            Ok(())
        }
        Inner::WindowDef(wd) => walk_window_def(wd, ctx),
        Inner::SqlvalueFunction(svf) => {
            Err(SqlParseError::DisallowedFunction(format!("{:?}", svf.op())))
        }
        Inner::SubLink(sl) => {
            if let Some(test) = &sl.testexpr {
                walk_expr(test, ctx)?;
            }
            match sl.subselect.as_ref().and_then(|q| q.node.as_ref()) {
                Some(Inner::SelectStmt(sub)) => validate_select_stmt(sub, ctx, false),
                _ => Err(SqlParseError::NotSelect),
            }
        }
        Inner::ResTarget(rt) => {
            if let Some(v) = &rt.val {
                walk_expr(v, ctx)?;
            }
            Ok(())
        }
        Inner::SortBy(sb) => {
            if let Some(n) = &sb.node {
                walk_expr(n, ctx)?;
            }
            Ok(())
        }
        Inner::AExpr(ae) => {
            if let Some(l) = &ae.lexpr {
                walk_expr(l, ctx)?;
            }
            if let Some(r) = &ae.rexpr {
                walk_expr(r, ctx)?;
            }
            Ok(())
        }
        Inner::BoolExpr(be) => {
            for arg in &be.args {
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::NullTest(nt) => {
            if let Some(arg) = &nt.arg {
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::BooleanTest(bt) => {
            if let Some(arg) = &bt.arg {
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::CoalesceExpr(ce) => {
            for arg in &ce.args {
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::MinMaxExpr(mm) => {
            for arg in &mm.args {
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::RowExpr(re) => {
            for arg in &re.args {
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::RowCompareExpr(rce) => {
            for arg in &rce.largs {
                walk_expr(arg, ctx)?;
            }
            for arg in &rce.rargs {
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::CollateClause(cc) => {
            if let Some(arg) = &cc.arg {
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::NamedArgExpr(nae) => {
            if let Some(arg) = &nae.arg {
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::CaseExpr(ce) => {
            if let Some(arg) = &ce.arg {
                walk_expr(arg, ctx)?;
            }
            for w in &ce.args {
                walk_expr(w, ctx)?;
            }
            if let Some(def) = &ce.defresult {
                walk_expr(def, ctx)?;
            }
            Ok(())
        }
        Inner::CaseWhen(cw) => {
            if let Some(e) = &cw.expr {
                walk_expr(e, ctx)?;
            }
            if let Some(r) = &cw.result {
                walk_expr(r, ctx)?;
            }
            Ok(())
        }
        Inner::TypeCast(tc) => {
            // Reject time-varying special date/timestamp string literals like `'now'::timestamptz`!
            if let Some(arg) = &tc.arg {
                if is_temporal_type_cast(tc.type_name.as_ref())
                    && let Some(lit) = extract_string_const(arg)
                {
                    let lower = lit.trim().to_ascii_lowercase();
                    if matches!(lower.as_str(), "now" | "today" | "tomorrow" | "yesterday") {
                        return Err(SqlParseError::TimeVaryingLiteral(lit));
                    }
                }
                walk_expr(arg, ctx)?;
            }
            Ok(())
        }
        Inner::List(l) => {
            for item in &l.items {
                walk_expr(item, ctx)?;
            }
            Ok(())
        }
        Inner::AArrayExpr(arr) => {
            for elem in &arr.elements {
                walk_expr(elem, ctx)?;
            }
            Ok(())
        }
        Inner::AIndirection(ind) => {
            if let Some(arg) = &ind.arg {
                walk_expr(arg, ctx)?;
            }
            for sub in &ind.indirection {
                walk_expr(sub, ctx)?;
            }
            Ok(())
        }
        Inner::AIndices(idx) => {
            if let Some(l) = &idx.lidx {
                walk_expr(l, ctx)?;
            }
            if let Some(u) = &idx.uidx {
                walk_expr(u, ctx)?;
            }
            Ok(())
        }
        Inner::JsonObjectConstructor(joc) => {
            for e in &joc.exprs {
                walk_expr(e, ctx)?;
            }
            Ok(())
        }
        Inner::JsonKeyValue(jkv) => {
            if let Some(k) = &jkv.key {
                walk_expr(k, ctx)?;
            }
            if let Some(v) = &jkv.value {
                if let Some(raw) = &v.raw_expr {
                    walk_expr(raw, ctx)?;
                }
                if let Some(fmt) = &v.formatted_expr {
                    walk_expr(fmt, ctx)?;
                }
            }
            Ok(())
        }
        Inner::JsonValueExpr(jve) => {
            if let Some(e) = &jve.raw_expr {
                walk_expr(e, ctx)?;
            }
            if let Some(fmt) = &jve.formatted_expr {
                walk_expr(fmt, ctx)?;
            }
            Ok(())
        }
        Inner::GroupingSet(gs) => {
            for c in &gs.content {
                walk_expr(c, ctx)?;
            }
            Ok(())
        }
        other => Err(SqlParseError::UnsupportedNode(format!(
            "EXPR {:?}",
            std::mem::discriminant(other)
        ))),
    }
}

fn walk_window_def(
    wd: &pg_query::protobuf::WindowDef,
    ctx: &mut WalkCtx,
) -> Result<(), SqlParseError> {
    for p in &wd.partition_clause {
        walk_expr(p, ctx)?;
    }
    for o in &wd.order_clause {
        walk_expr(o, ctx)?;
    }
    if let Some(s) = &wd.start_offset {
        walk_expr(s, ctx)?;
    }
    if let Some(e) = &wd.end_offset {
        walk_expr(e, ctx)?;
    }
    Ok(())
}

fn is_temporal_type_cast(tn: Option<&pg_query::protobuf::TypeName>) -> bool {
    let Some(tn) = tn else {
        return false;
    };
    let name = extract_func_name(&tn.names);
    matches!(
        name.as_str(),
        "date" | "time" | "timetz" | "timestamp" | "timestamptz" | "interval"
    )
}

fn extract_string_const(node: &Node) -> Option<String> {
    if let Some(Inner::AConst(ac)) = node.node.as_ref()
        && !ac.isnull
        && let Some(Val::Sval(s)) = ac.val.as_ref()
    {
        return Some(s.sval.clone());
    }
    None
}

fn extract_func_name(names: &[Node]) -> String {
    let parts: Vec<String> = names
        .iter()
        .filter_map(|n| match n.node.as_ref() {
            Some(Inner::String(s)) => Some(s.sval.to_ascii_lowercase()),
            _ => None,
        })
        .collect();
    if parts.len() == 2 && parts[0] == "pg_catalog" {
        parts[1].clone()
    } else {
        parts.join(".")
    }
}

/// Extracts ONLY top-level `AND`-conjunctive `col = param/literal` and `col IN (...)` predicates.
/// Never descends into `OR`, `NOT`, or casts (e.g., `$1::varchar(3)` falls back safely to Wildcard!).
fn extract_conjunctive_filters(node: &Node, out: &mut Vec<ConjunctiveFilter>) {
    let Some(inner) = node.node.as_ref() else {
        return;
    };
    match inner {
        Inner::BoolExpr(be) if be.boolop() == BoolExprType::AndExpr => {
            for arg in &be.args {
                extract_conjunctive_filters(arg, out);
            }
        }
        Inner::AExpr(ae) => match ae.kind() {
            AExprKind::AexprOp => {
                let op = extract_op_name(&ae.name);
                if op == "="
                    && let (Some(l), Some(r)) = (&ae.lexpr, &ae.rexpr)
                {
                    if let (Some((alias, col)), Some(val)) =
                        (extract_column_ref(l), extract_value_source(r))
                    {
                        out.push(ConjunctiveFilter {
                            table_alias: alias,
                            column: col,
                            values: vec![val],
                        });
                    } else if let (Some(val), Some((alias, col))) =
                        (extract_value_source(l), extract_column_ref(r))
                    {
                        out.push(ConjunctiveFilter {
                            table_alias: alias,
                            column: col,
                            values: vec![val],
                        });
                    }
                }
            }
            AExprKind::AexprIn => {
                let op = extract_op_name(&ae.name);
                if op == "="
                    && let (Some(l), Some(r)) = (&ae.lexpr, &ae.rexpr)
                    && let Some((alias, col)) = extract_column_ref(l)
                    && let Some(Inner::List(list)) = r.node.as_ref()
                {
                    let mut vals = Vec::new();
                    let mut all_valid = !list.items.is_empty();
                    for item in &list.items {
                        if let Some(v) = extract_value_source(item) {
                            vals.push(v);
                        } else {
                            all_valid = false;
                            break;
                        }
                    }
                    if all_valid {
                        out.push(ConjunctiveFilter {
                            table_alias: alias,
                            column: col,
                            values: vals,
                        });
                    }
                }
            }
            _ => {}
        },
        _ => {}
    }
}

fn extract_op_name(nodes: &[Node]) -> String {
    nodes
        .iter()
        .filter_map(|n| match n.node.as_ref() {
            Some(Inner::String(s)) => Some(s.sval.as_str()),
            _ => None,
        })
        .next_back()
        .unwrap_or("")
        .to_string()
}

fn extract_column_ref(node: &Node) -> Option<(Option<String>, String)> {
    let Inner::ColumnRef(cr) = node.node.as_ref()? else {
        return None;
    };
    let parts: Vec<String> = cr
        .fields
        .iter()
        .filter_map(|f| match f.node.as_ref() {
            Some(Inner::String(s)) => Some(s.sval.clone()),
            _ => None,
        })
        .collect();
    match parts.len() {
        1 => Some((None, parts[0].clone())),
        2 => Some((Some(parts[0].clone()), parts[1].clone())),
        _ => None,
    }
}

/// Only extracts bare `$N` params or plain non-cast literals (never unwraps narrowing/lossy casts!).
fn extract_value_source(node: &Node) -> Option<FilterValueSource> {
    match node.node.as_ref()? {
        Inner::ParamRef(p) if p.number > 0 => Some(FilterValueSource::Param(p.number as usize)),
        Inner::AConst(ac) if !ac.isnull => match ac.val.as_ref()? {
            Val::Ival(i) => Some(FilterValueSource::Literal(i.ival.to_string())),
            Val::Sval(s) => Some(FilterValueSource::Literal(s.sval.clone())),
            Val::Boolval(b) => Some(FilterValueSource::Literal(
                if b.boolval { "true" } else { "false" }.to_string(),
            )),
            _ => None,
        },
        _ => None,
    }
}

/// Maps extracted filters ONLY to top-level direct base tables that appear once in the entire query.
/// Any table appearing in a subquery, self-join, or CTE falls back cleanly to Wildcard!
pub fn resolve_filter_tables<'a>(
    parsed: &'a ParsedQuery,
) -> HashMap<usize, Vec<&'a ConjunctiveFilter>> {
    let mut by_table: HashMap<usize, Vec<&'a ConjunctiveFilter>> = HashMap::new();
    let direct_count = parsed
        .tables
        .iter()
        .filter(|t| t.is_top_level_direct)
        .count();

    for f in &parsed.filters {
        let idx_opt = if let Some(alias) = &f.table_alias {
            parsed
                .tables
                .iter()
                .position(|t| t.is_top_level_direct && &t.alias == alias)
        } else if direct_count == 1 && !parsed.top_level_has_non_base_from {
            parsed.tables.iter().position(|t| t.is_top_level_direct)
        } else {
            None
        };

        if let Some(idx) = idx_opt {
            let t = &parsed.tables[idx];
            if !parsed
                .duplicate_base_tables
                .contains(&(t.schema.clone(), t.name.clone()))
            {
                by_table.entry(idx).or_default().push(f);
            }
        }
    }
    by_table
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_simple_select_and_extracts_conjuncts() {
        let q = parse_and_validate_select(
            "SELECT id, dark_mode FROM org_settings WHERE org_id = $1 AND active = true",
        )
        .unwrap();
        assert_eq!(q.tables.len(), 1);
        assert_eq!(q.filters.len(), 2);
    }

    #[test]
    fn does_not_extract_or_predicates_or_casts() {
        let q1 = parse_and_validate_select(
            "SELECT id FROM tasks WHERE org_id = $1 OR assigned_to = $2",
        )
        .unwrap();
        assert!(q1.filters.is_empty());

        let q2 = parse_and_validate_select("SELECT id FROM tasks WHERE org_id = $1::varchar(3)")
            .unwrap();
        assert!(q2.filters.is_empty());
    }

    #[test]
    fn blocks_all_mythos_reproduced_bypasses() {
        let blocked = [
            "SELECT ROW(pg_sleep(1)) FROM tasks",
            "SELECT GREATEST(pg_sleep(1), pg_sleep(1)) FROM tasks",
            "SELECT (pg_read_file('/etc/passwd')) COLLATE \"C\" FROM tasks",
            "SELECT (ARRAY[pg_sleep(1)])[1] FROM tasks",
            "SELECT count(*) OVER (ORDER BY pg_sleep(1)) FROM tasks",
            "SELECT DISTINCT ON (pg_sleep(1)) id FROM tasks",
            "SELECT * FROM tasks WINDOW w AS (ORDER BY pg_sleep(1))",
            "SELECT * FROM pgliven.changes TABLESAMPLE SYSTEM (10)",
            "SELECT * FROM tasks WHERE created_at > 'now'::timestamptz",
            "VALUES (pg_sleep(1))",
        ];
        for sql in blocked {
            assert!(
                parse_and_validate_select(sql).is_err(),
                "expected query to be rejected: {sql}"
            );
        }
    }

    #[test]
    fn mythos_parser_soundness_repros_stay_safe() {
        // Subquery alias shadowing must NOT key on inner table
        let q1 = parse_and_validate_select(
            "SELECT * FROM (SELECT id, lower(email) AS email FROM users) u WHERE email = $1",
        )
        .unwrap();
        assert!(resolve_filter_tables(&q1).is_empty());

        // Same table referenced in subquery must fall back to wildcard
        let q2 = parse_and_validate_select(
            "SELECT * FROM tasks WHERE org_id = $1 AND id IN (SELECT parent_id FROM tasks)",
        )
        .unwrap();
        assert!(resolve_filter_tables(&q2).is_empty());

        // Self-shadowing CTE must still track real base table `tasks`!
        let q3 = parse_and_validate_select(
            "WITH tasks AS (SELECT id FROM tasks) SELECT * FROM tasks",
        )
        .unwrap();
        assert_eq!(q3.tables.len(), 1);
        assert_eq!(q3.tables[0].name, "tasks");
        assert!(resolve_filter_tables(&q3).is_empty());
    }
}
