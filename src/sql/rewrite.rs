//! Conservative rewrites using DuckDB's own parsed SQL trees.
mod aggregate;
use super::Connection;
use crate::sql_index::{literal_like, substring_grams};
pub(super) use aggregate::partial_aggregates;
use serde_json::Value;

const SERIALIZE: &str = "SELECT CAST(json_serialize_sql(?) AS VARCHAR)";
const DESERIALIZE: &str = "SELECT json_deserialize_sql(CAST(? AS JSON))";
const COUNT_TEMPLATE: &str = "SELECT (SELECT count(*) FROM memex.events WHERE false)";
const LOCATION: &[&str] = &["query_location", "query_location_length"];

// DuckDB expands table macros into unnamed subqueries. Preserve the public
// table functions' implicit aliases, without touching explicit aliases or
// matching text inside string literals, comments or other identifiers.
pub(super) fn table_aliases(connection: &Connection, sql: &str) -> Option<String> {
    const FUNCTIONS: [&str; 3] = ["memex_events", "memex_search", "memex_session_catalog"];
    fn visit(node: &mut Value, changed: &mut bool) {
        if node["type"] == "TABLE_FUNCTION"
            && node["alias"] == ""
            && let Some(name) = FUNCTIONS
                .iter()
                .find(|name| name_is(&node["function"], &[name]))
        {
            node["alias"] = Value::from(*name);
            *changed = true;
        }
        match node {
            Value::Object(fields) => fields.values_mut().for_each(|child| visit(child, changed)),
            Value::Array(items) => items.iter_mut().for_each(|child| visit(child, changed)),
            _ => {}
        }
    }
    if !sql
        .as_bytes()
        .windows(6)
        .any(|word| word.eq_ignore_ascii_case(b"memex_"))
    {
        return None;
    }
    let (prefix, select) = explain_prefix(sql);
    let mut tree = serialize(connection, select)?;
    let mut changed = false;
    visit(&mut tree, &mut changed);
    if !changed {
        return None;
    }
    let rewritten = connection
        .scalar_text(DESERIALIZE, &tree.to_string())
        .ok()?;
    Some(format!("{prefix}{rewritten}"))
}

pub(super) fn push_substring_counts(connection: &Connection, sql: &str) -> Option<String> {
    if !sql
        .as_bytes()
        .windows(6)
        .any(|word| word.eq_ignore_ascii_case(b"filter"))
    {
        return None;
    }
    let (prefix, select) = explain_prefix(sql);
    // The optional optimization can also run with a DuckDB build that lacks
    // the JSON functions. In that case, execute the user's original SQL.
    let mut tree = serialize(connection, select)?;
    select_node(&tree)?;
    let template = serialize(connection, COUNT_TEMPLATE)?;
    split_counts(&mut tree, &template)?;
    let json = serde_json::to_string(&tree).ok()?;
    let rewritten = connection.scalar_text(DESERIALIZE, &json).ok()?;
    Some(format!("{prefix}{rewritten}"))
}

fn serialize(connection: &Connection, sql: &str) -> Option<Value> {
    let text = connection.scalar_text(SERIALIZE, sql).ok()?;
    serde_json::from_str(&text).ok()
}

fn select_node(tree: &Value) -> Option<&Value> {
    let [statement] = tree.get("statements")?.as_array()?.as_slice() else {
        return None;
    };
    let node = statement.get("node")?;
    (tree["error"] == false
        && statement["named_param_map"].as_array()?.is_empty()
        && node["type"] == "SELECT_NODE")
        .then_some(node)
}

fn split_counts(tree: &mut Value, template: &Value) -> Option<()> {
    let outer = select_node(template)?;
    let scalar = outer.pointer("/select_list/0")?;
    let defaults = scalar.pointer("/subquery/node")?;
    let count_template = defaults.pointer("/select_list/0")?;
    let select = tree.pointer_mut("/statements/0/node")?;
    // Compare with the plain SELECT emitted by this DuckDB version. Other
    // clauses and unfamiliar AST shapes retain their original execution plan.
    if !select["where_clause"].is_null()
        || !same_except(
            select,
            defaults,
            &["select_list", "from_table", "where_clause"],
        )
    {
        return None;
    }
    let from = select.get("from_table")?;
    if !same_except(
        from,
        &defaults["from_table"],
        &["schema_name", "table_name", "qualified_name"],
    ) || !name_is(from, &["memex", "events"])
    {
        return None;
    }

    let mut has_total = false;
    let mut changed = false;
    for count in select.get_mut("select_list")?.as_array_mut()? {
        if !same_except(count, count_template, &["alias", "filter"]) {
            return None;
        }
        if count["filter"].is_null() {
            has_total = true;
            continue;
        }
        if count["alias"].as_str()?.is_empty() || !indexable(&count["filter"], count_template) {
            return None;
        }
        let mut expression = scalar.clone();
        expression["alias"] = count["alias"].take();
        *expression.pointer_mut("/subquery/node/where_clause")? = count["filter"].take();
        *count = expression;
        changed = true;
    }
    if !has_total {
        select["from_table"] = outer["from_table"].clone();
    }
    changed.then_some(())
}

fn indexable(filter: &Value, count_template: &Value) -> bool {
    let operator = filter["is_operator"] == true;
    let function = if operator { "~~" } else { "contains" };
    let Some(args) = arguments(filter, count_template, function, operator) else {
        return false;
    };
    let [text, literal] = args.as_slice() else {
        return false;
    };
    if literal["class"] != "CONSTANT"
        || literal["type"] != "VALUE_CONSTANT"
        || literal["literal"]["kind"] != "STRING"
    {
        return false;
    }
    let Some(literal) = literal["literal"]["text"].as_str() else {
        return false;
    };
    let literal = if operator {
        let Some(literal) = literal_like(literal) else {
            return false;
        };
        literal
    } else {
        literal
    };
    let lower_args = arguments(text, count_template, "lower", false);
    let (text, lower) = match lower_args.as_deref() {
        Some([input]) => (*input, true),
        _ => (*text, false),
    };
    text["type"] == "COLUMN_REF"
        && identifiers_are(&text["column_names"], &["text"])
        && substring_grams(literal, lower).is_some()
}

fn arguments<'a>(
    node: &'a Value,
    template: &Value,
    name: &str,
    operator: bool,
) -> Option<Vec<&'a Value>> {
    if !same_except(
        node,
        template,
        &[
            "arguments",
            "function_name",
            "qualified_name",
            "is_operator",
        ],
    ) || node["is_operator"] != operator
        || !name_is(node, &[name])
    {
        return None;
    }
    node["arguments"]
        .as_array()?
        .iter()
        .map(|arg| {
            if arg["name"] != "" {
                return None;
            }
            arg.get("expression")
        })
        .collect()
}

fn name_is(node: &Value, names: &[&str]) -> bool {
    identifiers_are(&node["qualified_name"]["path"], names)
}

fn identifiers_are(value: &Value, names: &[&str]) -> bool {
    value.as_array().is_some_and(|items| {
        items.len() == names.len()
            && items.iter().zip(names).all(|(item, name)| {
                item.as_str()
                    .is_some_and(|item| item.eq_ignore_ascii_case(name))
            })
    })
}

fn same_except(value: &Value, template: &Value, ignored: &[&str]) -> bool {
    let (Some(value), Some(template)) = (value.as_object(), template.as_object()) else {
        return false;
    };
    value.len() == template.len()
        && value.iter().all(|(key, value)| {
            template.get(key).is_some_and(|expected| {
                ignored.contains(&key.as_str())
                    || LOCATION.contains(&key.as_str())
                    || value == expected
            })
        })
}

fn explain_prefix(sql: &str) -> (&str, &str) {
    let Some(body) = after_keyword(sql, "explain") else {
        return ("", sql);
    };
    let body = after_keyword(body, "analyze").unwrap_or(body);
    sql.split_at(sql.len() - body.len())
}

fn after_keyword<'a>(sql: &'a str, keyword: &str) -> Option<&'a str> {
    let sql = sql.trim_start();
    let prefix = sql.get(..keyword.len())?;
    let suffix = &sql[keyword.len()..];
    (prefix.eq_ignore_ascii_case(keyword) && suffix.starts_with(char::is_whitespace))
        .then(|| suffix.trim_start())
}
