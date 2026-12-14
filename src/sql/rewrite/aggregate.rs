//! Let DuckDB do the final grouping, ordering and limiting. Only replace a
//! scan if every predicate can be answered exactly by the pinned indexes.
use super::{DESERIALIZE, arguments, name_is, same_except, select_node, serialize};
use crate::sql::{Binding, Connection, Owned};
use crate::sql_index::{AggregatePlan, COLUMNS, Column, Measure, Partial, Scope};
use anyhow::{Context, Result};
use serde_json::{Value, json};

const TEMPLATE: &str = "select count(*), coalesce(sum(__memex_n), 0)::bigint from memex.events";
const LEGACY_MAX_MEASURES: usize = 17;

struct Plan {
    sql: String,
    aggregate: AggregatePlan,
    sessions: bool,
}

pub(in crate::sql) fn partial_aggregates(
    connection: &Connection,
    sql: &str,
    sources: &[Binding],
) -> Result<Option<Owned>> {
    if !["count", "min", "max", "sum"].iter().any(|op| {
        sql.as_bytes()
            .windows(op.len())
            .any(|word| word.eq_ignore_ascii_case(op.as_bytes()))
    }) {
        return Ok(None);
    }
    let Some(plan) = plan(connection, sql, sources) else {
        return Ok(None);
    };
    let aggregate = |binding: &Binding| -> Result<Option<Vec<Partial>>> {
        if plan.sessions {
            return Ok(Some(vec![Partial::count(binding.source.session_count()?)]));
        }
        binding.source.aggregate(&plan.aggregate)
    };
    let results = if sources.len() == 1 {
        vec![aggregate(&sources[0])?]
    } else {
        std::thread::scope(|scope| {
            let tasks = sources
                .iter()
                .map(|binding| scope.spawn(move || aggregate(binding)))
                .collect::<Vec<_>>();
            tasks
                .into_iter()
                .map(|task| {
                    task.join()
                        .map_err(|_| anyhow::anyhow!("SQL aggregate worker panicked"))?
                })
                .collect::<Result<Vec<_>>>()
        })?
    };
    let mut partials = Vec::new();
    for (binding, rows) in sources.iter().zip(results) {
        // No partial answer is published. A declined plan falls back on the
        // same snapshots, whereas an actual transport or index error fails.
        let Some(rows) = rows else { return Ok(None) };
        for partial in rows {
            if partial.rows > 0 {
                partials.push(json!({
                    "machine": binding.machine,
                    "keys": partial.keys,
                    "__memex_n": partial.rows,
                    "__memex_values": partial.values,
                }));
            }
        }
    }
    let input = serde_json::to_string(&partials)?;
    connection
        .execute_text(&plan.sql, &input)
        .context("merging partial SQL aggregates")
        .map(Some)
}

fn plan(connection: &Connection, sql: &str, sources: &[Binding]) -> Option<Plan> {
    let mut tree = serialize(connection, sql)?;
    select_node(&tree)?;
    let node = tree.pointer_mut("/statements/0/node")?;
    let template = serialize(connection, TEMPLATE)?;
    let defaults = select_node(&template)?;
    if !same_except(
        node,
        defaults,
        &[
            "select_list",
            "from_table",
            "where_clause",
            "group_expressions",
            "group_sets",
            "aggregate_handling",
            "modifiers",
        ],
    ) || !matches!(
        node["aggregate_handling"].as_str()?,
        "STANDARD_HANDLING" | "FORCE_AGGREGATES"
    ) || node["group_sets"].as_array()?.len() > 1
    {
        return None;
    }
    let count = &defaults["select_list"][0];
    let sum = &defaults["select_list"][1];
    let from = &node["from_table"];
    let mut aggregate = AggregatePlan::default();
    let sessions = name_is(from, &["memex", "sessions"]);
    if from["type"] == "TABLE_FUNCTION" {
        let search = serialize(connection, "select * from memex_search('x')")?;
        if !same_except(from, &select_node(&search)?["from_table"], &["function"]) {
            return None;
        }
        let args = arguments(&from["function"], count, "memex_search", false)?;
        let [arg] = args.as_slice() else { return None };
        let query = literal(arg, "STRING")?;
        if query.trim().is_empty() {
            return None;
        }
        aggregate.fts = Some(query.to_owned());
    } else if !same_except(
        from,
        &defaults["from_table"],
        &["table_name", "qualified_name"],
    ) || !(sessions || name_is(from, &["memex", "events"]))
    {
        return None;
    }
    if sessions
        && (sources.iter().any(|b| b.source.catalog_error().is_some())
            || !node["where_clause"].is_null())
    {
        return None;
    }
    if !node["where_clause"].is_null() {
        predicate(&node["where_clause"], &mut aggregate.scope, sources)?;
        node["where_clause"] = Value::Null;
    }

    let projection = if node["select_list"]
        .as_array()?
        .iter()
        .any(|expr| expr["type"] == "FUNCTION" && !same_except(expr, count, &["alias"]))
    {
        // Local DuckDB can already parallelize scalar scans without SSH.
        if sessions
            || !sources
                .iter()
                .any(|b| matches!(b.source, crate::sql::federation::Source::Remote(_)))
            || !node["group_expressions"].as_array()?.is_empty()
            || !node["group_sets"].as_array()?.is_empty()
        {
            return None;
        }
        rewrite_measures(connection, node, &template, &mut aggregate.measures)?;
        // Original protocol 2 peers allow at most 17 measures and cannot
        // decode MessageOrigin. Let DuckDB aggregate the projected NULLs.
        if sources.iter().any(|b| !b.source.supports_message_origin())
            && (aggregate.measures.len() > LEGACY_MAX_MEASURES
                || aggregate
                    .measures
                    .iter()
                    .any(|m| matches!(m, Measure::SumLength(Column::MessageOrigin))))
        {
            return None;
        }
        "__memex_n, __memex_values".to_owned()
    } else {
        rewrite_groups(node, count, sum, sessions, &mut aggregate.groups)?
    };
    rewrite_modifiers(node, count, sum)?;
    let relation = serialize(connection, "select * from partial_aggregates")?;
    node["from_table"] = select_node(&relation)?["from_table"].clone();
    let select = connection
        .scalar_text(DESERIALIZE, &tree.to_string())
        .ok()?;
    // All peer-supplied strings travel as bound data, never SQL syntax.
    let sql = format!(
        "with partial_aggregates as (
        select {projection} from (select unnest(?::json::struct(
            machine varchar, keys varchar[], __memex_n ubigint, __memex_values ubigint[])[], recursive:=true))
        ) {select}"
    );
    Some(Plan {
        sql,
        aggregate,
        sessions,
    })
}

// Preserve column labels, positional grouping and GROUP BY ALL. DuckDB
// still binds the group expressions and checks that the SELECT is legal.
fn rewrite_groups(
    node: &mut Value,
    count: &Value,
    sum: &Value,
    sessions: bool,
    groups: &mut Vec<Column>,
) -> Option<String> {
    let mut projection = String::from("machine, __memex_n");
    let mut add_key = |expr: &Value| -> Option<()> {
        if column_name(expr)?.eq_ignore_ascii_case("machine") {
            return Some(());
        }
        let (name, key) = column(expr)?;
        if sessions || !matches!(key, Column::Role | Column::Project | Column::Source) {
            return None;
        }
        if !groups.contains(&key) {
            groups.push(key);
            projection.push_str(&format!(", keys[{}] as {name}", groups.len()));
        }
        Some(())
    };
    let mut found = false;
    for expr in node["select_list"].as_array_mut()? {
        if same_except(expr, count, &["alias"]) {
            let alias = expr["alias"].as_str()?;
            let alias = if alias.is_empty() {
                "count_star()"
            } else {
                alias
            };
            let mut replacement = sum.clone();
            replacement["alias"] = json!(alias);
            *expr = replacement;
            found = true;
        } else {
            add_key(expr)?;
        }
    }
    if !found {
        return None;
    }
    for expr in node["group_expressions"].as_array()? {
        if integer(expr).is_none() {
            add_key(expr)?;
        }
    }
    Some(projection)
}

// Decompose only exact scalar aggregates. Each machine returns a single
// nullable integer per measure. DuckDB computes the final MIN, MAX or SUM.
fn rewrite_measures(
    connection: &Connection,
    node: &mut Value,
    template: &Value,
    measures: &mut Vec<Measure>,
) -> Option<()> {
    let defaults = select_node(template)?;
    let count = &defaults["select_list"][0];
    for expr in node["select_list"].as_array_mut()? {
        let alias = expr["alias"].take();
        expr["alias"] = json!("");
        if same_except(expr, count, &[]) {
            *expr = defaults["select_list"][1].clone();
            expr["alias"] = if alias == "" {
                json!("count_star()")
            } else {
                alias
            };
            continue;
        }
        let op = expr["function_name"].as_str()?;
        if !matches!(op, "min" | "max" | "sum") || measures.len() >= COLUMNS.len() {
            return None;
        }
        let args = arguments(expr, count, op, false)?;
        let [arg] = args.as_slice() else { return None };
        let measure = if let Some((_, col)) = column(arg) {
            col.number()?;
            match op {
                "min" => Measure::Min(col),
                "max" => Measure::Max(col),
                _ => Measure::Sum(col),
            }
        } else if op == "sum" {
            let args = arguments(arg, count, "length", false)?;
            let [text] = args.as_slice() else { return None };
            let (_, col) = column(text)?;
            if col.number().is_some() {
                return None;
            }
            Measure::SumLength(col)
        } else {
            return None;
        };
        measures.push(measure);
        let alias = if alias == "" {
            // Use DuckDB's spelling, including quotes around keyword columns.
            let mut single = template.clone();
            single["statements"][0]["node"]["select_list"] = json!([expr]);
            let sql = connection
                .scalar_text(DESERIALIZE, &single.to_string())
                .ok()?;
            json!(
                sql.strip_prefix("SELECT ")?
                    .strip_suffix(" FROM memex.events")?
            )
        } else {
            alias
        };
        let merge = serialize(
            connection,
            &format!("select {op}(__memex_values[{}])", measures.len()),
        )?;
        *expr = select_node(&merge)?["select_list"][0].clone();
        expr["alias"] = alias;
    }
    Some(())
}

fn rewrite_modifiers(node: &mut Value, count: &Value, sum: &Value) -> Option<()> {
    for modifier in node["modifiers"].as_array_mut()? {
        match modifier["type"].as_str()? {
            "ORDER_MODIFIER" => {
                for order in modifier["orders"].as_array_mut()? {
                    let expr = &mut order["expression"];
                    if same_except(expr, count, &[]) {
                        *expr = sum.clone();
                    } else if integer(expr).is_none()
                        && column_name(expr).is_none_or(|name| {
                            // DuckDB's default function labels aren't aliases until
                            // we synthesize them. Don't let those names bind here.
                            name.contains('(')
                                || name.eq_ignore_ascii_case("__memex_n")
                                || name.eq_ignore_ascii_case("__memex_values")
                        })
                    {
                        return None;
                    }
                }
            }
            "LIMIT_MODIFIER" => {
                for key in ["limit", "offset"] {
                    if !modifier[key].is_null() && integer(&modifier[key])? == 0 && key == "limit" {
                        return None;
                    }
                }
            }
            _ => return None,
        }
    }
    Some(())
}

fn column_name(expr: &Value) -> Option<&str> {
    let [name] = expr["column_names"].as_array()?.as_slice() else {
        return None;
    };
    if expr["type"] != "COLUMN_REF" {
        return None;
    }
    name.as_str()
}

fn column(expr: &Value) -> Option<(&'static str, Column)> {
    let name = column_name(expr)?;
    COLUMNS
        .iter()
        .copied()
        .find(|(candidate, _)| name.eq_ignore_ascii_case(candidate))
}

fn literal<'a>(expr: &'a Value, kind: &str) -> Option<&'a str> {
    if expr["type"] != "VALUE_CONSTANT" || expr["literal"]["kind"] != kind {
        return None;
    }
    expr["literal"]["text"].as_str()
}

fn integer(expr: &Value) -> Option<u64> {
    literal(expr, "INTEGER")?.parse().ok()
}

fn predicate(expr: &Value, scope: &mut Scope, sources: &[Binding]) -> Option<()> {
    let op = expr["type"].as_str()?;
    let indexed = |col| sources.iter().all(|b| b.source.supports_text_equality(col));
    match op {
        "CONJUNCTION_AND" => {
            for child in expr["children"].as_array()? {
                predicate(child, scope, sources)?;
            }
        }
        "COMPARE_IN" => {
            let (key, values) = expr["children"].as_array()?.split_first()?;
            let (_, col) = column(key)?;
            if !indexed(col) || values.is_empty() {
                return None;
            }
            let values = values
                .iter()
                .map(|v| {
                    let value = literal(v, "STRING")?;
                    Scope::indexable_term(value).then(|| value.to_owned())
                })
                .collect::<Option<_>>()?;
            scope.narrow_strings(col, values);
        }
        "COMPARE_BETWEEN" => {
            let (_, col) = column(&expr["input"])?;
            col.number()?;
            scope.narrow(col, integer(&expr["lower"])?, integer(&expr["upper"])?);
        }
        _ => {
            let (_, col) = column(&expr["left"])?;
            let rhs = &expr["right"];
            if op == "COMPARE_EQUAL" && indexed(col) {
                let value = literal(rhs, "STRING")?;
                if !Scope::indexable_term(value) {
                    return None;
                }
                scope.equal(col, value.to_owned());
                return Some(());
            }
            col.number()?;
            let n = integer(rhs)?;
            match op {
                "COMPARE_EQUAL" => scope.narrow(col, n, n),
                "COMPARE_LESSTHANOREQUALTO" => scope.narrow(col, 0, n),
                "COMPARE_GREATERTHANOREQUALTO" => scope.narrow(col, n, u64::MAX),
                "COMPARE_LESSTHAN" if n != 0 => scope.narrow(col, 0, n - 1),
                "COMPARE_GREATERTHAN" if n != u64::MAX => scope.narrow(col, n + 1, u64::MAX),
                "COMPARE_LESSTHAN" | "COMPARE_GREATERTHAN" => scope.exclude_all(),
                _ => return None,
            }
        }
    }
    Some(())
}
