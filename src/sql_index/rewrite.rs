//! Enables substring pushdown for independent scalar counts in a flat SELECT.
use super::{literal_like, substring_grams};
use sqlparser::ast::{
    Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, ObjectName, Query, SelectItem,
    SetExpr, Statement, TableFactor, Value,
};
use sqlparser::dialect::{Dialect, DuckDbDialect, GenericDialect};
use sqlparser::parser::Parser;

pub fn push_substring_counts(sql: &str, duckdb: bool) -> Option<String> {
    let dialect: &dyn Dialect = if duckdb {
        &DuckDbDialect
    } else {
        &GenericDialect
    };
    let mut statements = Parser::parse_sql(dialect, sql).ok()?;
    let [statement] = statements.as_mut_slice() else {
        return None;
    };
    let target = match statement {
        Statement::Explain { statement, .. } => statement.as_mut(),
        statement => statement,
    };
    let Statement::Query(query) = target else {
        return None;
    };
    let replacement = split_counts(query)?;
    let Statement::Query(updated) = Parser::parse_sql(dialect, &replacement).ok()?.pop()? else {
        return None;
    };
    *query = updated;
    Some(statements[0].to_string())
}

fn split_counts(query: &Query) -> Option<String> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let [from] = select.from.as_slice() else {
        return None;
    };
    let TableFactor::Table { name, .. } = &from.relation else {
        return None;
    };
    if !name_is(name, &["memex", "events"]) || from.to_string() != name.to_string() {
        return None;
    }
    let projection = select
        .projection
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    // Restrict this rewrite to a plain, ungrouped SELECT. Clauses such as
    // sampling, WHERE, LIMIT, and CTEs keep their engine-native plans.
    if query.to_string() != format!("SELECT {} FROM {name}", projection.join(", ")) {
        return None;
    }

    let mut unfiltered = false;
    let mut changed = false;
    let mut output = Vec::new();
    for (item, original) in select.projection.iter().zip(projection) {
        let (expr, alias) = match item {
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            SelectItem::UnnamedExpr(expr) => (expr, None),
            _ => return None,
        };
        let Expr::Function(count) = expr else {
            return None;
        };
        let [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] = arguments(count, "count")? else {
            return None;
        };
        if let Some(predicate) = &count.filter {
            let alias = alias?;
            if !indexable(predicate) {
                return None;
            }
            output.push(format!(
                "(SELECT count(*) FROM {name} WHERE {predicate}) AS {alias}"
            ));
            changed = true;
        } else {
            output.push(original);
            unfiltered = true;
        }
    }
    if !changed {
        return None;
    }
    // COUNT(*) over an empty table returns one zero row in either scan.
    let from = if unfiltered {
        format!(" FROM {name}")
    } else {
        String::new()
    };
    Some(format!("SELECT {}{from}", output.join(", ")))
}

fn indexable(predicate: &Expr) -> bool {
    let (text, literal) = match predicate {
        Expr::Function(function) if function.filter.is_none() => {
            let Some(
                [
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(text)),
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(value))),
                ],
            ) = arguments(function, "contains")
            else {
                return false;
            };
            let Value::SingleQuotedString(literal) = &value.value else {
                return false;
            };
            (text, literal.as_str())
        }
        Expr::Like {
            negated: false,
            any: false,
            expr,
            pattern,
            escape_char: None,
        } => {
            let Expr::Value(value) = pattern.as_ref() else {
                return false;
            };
            let Value::SingleQuotedString(pattern) = &value.value else {
                return false;
            };
            let Some(literal) = literal_like(pattern) else {
                return false;
            };
            (expr.as_ref(), literal)
        }
        _ => return false,
    };
    let (text, lower) = if let Expr::Function(function) = text {
        let Some([FunctionArg::Unnamed(FunctionArgExpr::Expr(text))]) =
            arguments(function, "lower")
        else {
            return false;
        };
        if function.filter.is_some() {
            return false;
        }
        (text, true)
    } else {
        (text, false)
    };
    matches!(text, Expr::Identifier(name) if name.value.eq_ignore_ascii_case("text"))
        && substring_grams(literal, lower).is_some()
}

fn arguments<'a>(function: &'a Function, name: &str) -> Option<&'a [FunctionArg]> {
    if !name_is(&function.name, &[name])
        || function.uses_odbc_syntax
        || !matches!(function.parameters, FunctionArguments::None)
        || !function.within_group.is_empty()
        || function.over.is_some()
        || function.null_treatment.is_some()
    {
        return None;
    }
    let FunctionArguments::List(arguments) = &function.args else {
        return None;
    };
    (arguments.duplicate_treatment.is_none() && arguments.clauses.is_empty())
        .then_some(&arguments.args)
}

fn name_is(name: &ObjectName, expected: &[&str]) -> bool {
    name.0.len() == expected.len()
        && name.0.iter().zip(expected).all(|(part, expected)| {
            part.as_ident().is_some_and(|name| {
                if name.quote_style.is_some() {
                    name.value == *expected
                } else {
                    name.value.eq_ignore_ascii_case(expected)
                }
            })
        })
}
