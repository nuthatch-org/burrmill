//! DuckDB's default names for unaliased result columns (roadmap 6.5).
//!
//! They are JSON keys in nuthatch's output, so `SELECT count(*)` must answer `count_star()`. DuckDB
//! prints the parsed expression; this prints the forms measured against it (`burrmill-bench
//! duck-names`) and answers `None` for anything else, which keeps DataFusion's name. Rules, as
//! measured on DuckDB 1.5:
//!
//! - a bare top-level column is its name, unquoted; inside an expression an identifier is quoted
//!   when it is a keyword of any category or is not `[A-Za-z0-9_]`;
//! - binary operators are parenthesised, `LIKE` prints as `~~`, `true` as `CAST('t' AS BOOLEAN)`;
//! - types in a cast are bare when SQL grammar keywords, quoted when catalogue names.

use sqlparser::ast::{
    BinaryOperator, CastKind, DataType, DuplicateTreatment, ExactNumberInfo, Expr, FunctionArg,
    FunctionArgExpr, FunctionArgumentClause, FunctionArguments, OrderByExpr, Query, SelectItem,
    SetExpr, TimezoneInfo, UnaryOperator, Value,
};

#[path = "generated/duckdb_keywords.rs"]
mod keywords;

fn ident(s: &str) -> String {
    let plain = !s.is_empty()
        && !s.starts_with(|c: char| c.is_ascii_digit())
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && keywords::KEYWORDS
            .binary_search(&s.to_ascii_lowercase().as_str())
            .is_err();
    if plain {
        s.to_string()
    } else {
        format!("\"{}\"", s.replace('"', "\"\""))
    }
}

fn ty(t: &DataType) -> Option<String> {
    let decimal = |info: &ExactNumberInfo| match info {
        ExactNumberInfo::None => Some("DECIMAL".to_string()),
        ExactNumberInfo::Precision(p) => Some(format!("DECIMAL({p}, 0)")),
        ExactNumberInfo::PrecisionAndScale(p, s) => Some(format!("DECIMAL({p}, {s})")),
    };
    let quoted = |s: &str| format!("\"{s}\"");
    Some(match t {
        DataType::Decimal(info) | DataType::Numeric(info) | DataType::Dec(info) => decimal(info)?,
        DataType::HugeInt => quoted("HUGEINT"),
        DataType::UHugeInt => quoted("UHUGEINT"),
        DataType::UBigInt => quoted("UBIGINT"),
        DataType::TinyInt(_) => quoted("TINYINT"),
        DataType::SmallInt(_) | DataType::Int2(_) => "SMALLINT".into(),
        DataType::Int(_) | DataType::Integer(_) => "INTEGER".into(),
        DataType::BigInt(_) => "BIGINT".into(),
        DataType::Double(_) | DataType::DoublePrecision | DataType::Float8 => quoted("DOUBLE"),
        DataType::Float(_) | DataType::Real => "FLOAT".into(),
        DataType::Varchar(_) | DataType::Text | DataType::String(_) => "VARCHAR".into(),
        DataType::Boolean | DataType::Bool => "BOOLEAN".into(),
        DataType::Date => quoted("DATE"),
        DataType::Time(..) => "TIME".into(),
        DataType::Timestamp(_, TimezoneInfo::WithTimeZone | TimezoneInfo::Tz) => {
            quoted("TIMESTAMP WITH TIME ZONE")
        }
        DataType::Timestamp(_, _) => "TIMESTAMP".into(),
        DataType::Interval { .. } => "INTERVAL".into(),
        DataType::Blob(_) | DataType::Bytea => quoted("BLOB"),
        DataType::Uuid => quoted("UUID"),
        _ => return None,
    })
}

fn op(o: &BinaryOperator) -> Option<&'static str> {
    use BinaryOperator::*;
    Some(match o {
        Plus => "+",
        Minus => "-",
        Multiply => "*",
        Divide => "/",
        DuckIntegerDivide => "//",
        Modulo => "%",
        StringConcat => "||",
        Eq => "=",
        NotEq => "!=",
        Lt => "<",
        Gt => ">",
        LtEq => "<=",
        GtEq => ">=",
        And => "AND",
        Or => "OR",
        PGLikeMatch => "~~",
        PGILikeMatch => "~~*",
        PGNotLikeMatch => "!~~",
        PGNotILikeMatch => "!~~*",
        _ => return None,
    })
}

/// DuckDB's name for an unaliased expression, if the printer knows its shape.
pub(crate) fn printed(e: &Expr) -> Option<String> {
    print(e)
}

fn print(e: &Expr) -> Option<String> {
    Some(match e {
        Expr::Identifier(i) => ident(&i.value),
        Expr::CompoundIdentifier(v) => v
            .iter()
            .map(|i| ident(&i.value))
            .collect::<Vec<_>>()
            .join("."),
        Expr::Nested(x) => print(x)?,
        Expr::Value(v) => match &v.value {
            Value::Number(n, _) => match n.parse::<f64>() {
                Ok(f) if n.contains(['e', 'E']) && f.is_finite() => format!("{f:?}"),
                _ if n.contains(['e', 'E']) => return None,
                _ => n.clone(),
            },
            Value::SingleQuotedString(s) | Value::EscapedStringLiteral(s) => {
                format!("'{}'", s.replace('\'', "''"))
            }
            Value::Boolean(b) => format!("CAST('{}' AS BOOLEAN)", if *b { "t" } else { "f" }),
            Value::Null => "NULL".into(),
            _ => return None,
        },
        Expr::TypedString(t) => format!(
            "CAST({} AS {})",
            print(&Expr::Value(t.value.clone()))?,
            ty(&t.data_type)?
        ),
        // DuckDB keeps the string spelling for a plain interval literal, and rewrites a bare
        // `INTERVAL n UNIT` into a to_days/to_hours call the printer does not follow.
        Expr::Interval(iv)
            if iv.leading_field.is_none()
                && iv.last_field.is_none()
                && iv.leading_precision.is_none()
                && iv.fractional_seconds_precision.is_none() =>
        {
            format!("CAST({} AS INTERVAL)", print(&iv.value)?)
        }
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            Expr::Value(v) if matches!(v.value, Value::Number(..)) => format!("-{}", print(expr)?),
            _ => format!("-({})", print(expr)?),
        },
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => format!("+({})", print(expr)?),
        // DuckDB folds a negated comparison before naming it: `NOT (a > b)` is `(a <= b)`.
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr,
        } => {
            let mut inner = expr.as_ref();
            while let Expr::Nested(x) = inner {
                inner = x;
            }
            use BinaryOperator::*;
            match inner {
                Expr::BinaryOp {
                    left,
                    op: o @ (Gt | Lt | GtEq | LtEq | Eq | NotEq),
                    right,
                } => {
                    let flipped = match o {
                        Gt => LtEq,
                        Lt => GtEq,
                        GtEq => Lt,
                        LtEq => Gt,
                        Eq => NotEq,
                        _ => Eq,
                    };
                    format!("({} {} {})", print(left)?, op(&flipped)?, print(right)?)
                }
                _ => format!("(NOT {})", print(expr)?),
            }
        }
        Expr::BinaryOp { left, op: o, right } => {
            format!("({} {} {})", print(left)?, op(o)?, print(right)?)
        }
        Expr::IsNull(x) => format!("({} IS NULL)", print(x)?),
        Expr::IsNotNull(x) => format!("({} IS NOT NULL)", print(x)?),
        Expr::IsDistinctFrom(a, b) => {
            format!("({} IS DISTINCT FROM {})", print(a)?, print(b)?)
        }
        Expr::IsNotDistinctFrom(a, b) => {
            format!("({} IS NOT DISTINCT FROM {})", print(a)?, print(b)?)
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => format!(
            "({} {}BETWEEN {} AND {})",
            print(expr)?,
            if *negated { "NOT " } else { "" },
            print(low)?,
            print(high)?
        ),
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let l: Option<Vec<String>> = list.iter().map(print).collect();
            format!(
                "({} {}IN ({}))",
                print(expr)?,
                if *negated { "NOT " } else { "" },
                l?.join(", ")
            )
        }
        Expr::Like {
            negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        }
        | Expr::ILike {
            negated,
            any: false,
            expr,
            pattern,
            escape_char: None,
        } => {
            let o = match (matches!(e, Expr::ILike { .. }), *negated) {
                (false, false) => "~~",
                (false, true) => "!~~",
                (true, false) => "~~*",
                (true, true) => "!~~*",
            };
            format!("({} {o} {})", print(expr)?, print(pattern)?)
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let mut out = "CASE ".to_string();
            for c in conditions {
                let cond = match operand {
                    Some(op) => format!("({} = {})", print(op)?, print(&c.condition)?),
                    None => print(&c.condition)?,
                };
                out.push_str(&format!(" WHEN ({cond}) THEN ({})", print(&c.result)?));
            }
            out.push_str(" ELSE ");
            match else_result {
                Some(x) => out.push_str(&print(x)?),
                None => out.push_str("NULL"),
            }
            out.push_str(" END");
            out
        }
        Expr::Extract { field, expr, .. } => format!(
            "main.date_part('{}', {})",
            field.to_string().to_ascii_lowercase(),
            print(expr)?
        ),
        Expr::Cast {
            kind,
            expr,
            data_type,
            format: None,
            ..
        } => {
            let f = match kind {
                CastKind::Cast | CastKind::DoubleColon => "CAST",
                CastKind::TryCast | CastKind::SafeCast => "TRY_CAST",
            };
            format!("{f}({} AS {})", print(expr)?, ty(data_type)?)
        }
        Expr::Function(f) => {
            if !f.within_group.is_empty() {
                return None;
            }
            let name = f.name.0.last()?.as_ident()?.value.to_ascii_lowercase();
            let FunctionArguments::List(list) = &f.args else {
                return None;
            };
            let star = matches!(
                list.args.as_slice(),
                [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
            );
            let mut clauses = String::new();
            for clause in &list.clauses {
                match clause {
                    FunctionArgumentClause::OrderBy(items) => {
                        let items: Option<Vec<String>> =
                            items.iter().map(order_item).collect();
                        clauses.push_str(&format!(" ORDER BY {}", items?.join(", ")));
                    }
                    FunctionArgumentClause::IgnoreOrRespectNulls(t) => match t {
                        sqlparser::ast::NullTreatment::IgnoreNulls => {
                            clauses.push_str(" IGNORE NULLS")
                        }
                        sqlparser::ast::NullTreatment::RespectNulls => {
                            clauses.push_str(" RESPECT NULLS")
                        }
                    },
                    _ => return None,
                }
            }
            let mut out = if name == "count" && star && list.duplicate_treatment.is_none() {
                "count_star()".to_string()
            } else {
                let args: Option<Vec<String>> = list
                    .args
                    .iter()
                    .map(|a| match a {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => print(x),
                        _ => None,
                    })
                    .collect();
                let distinct = match list.duplicate_treatment {
                    Some(DuplicateTreatment::Distinct) => "DISTINCT ",
                    _ => "",
                };
                let name = if matches!(name.as_str(), "coalesce" | "ifnull") {
                    "COALESCE".to_string()
                } else {
                    ident(&name)
                };
                format!("{name}({distinct}{}{clauses})", args?.join(", "))
            };
            if let Some(filter) = &f.filter {
                out.push_str(&format!(" FILTER (WHERE {})", print(filter)?));
            }
            if let Some(over) = &f.over {
                out.push_str(&format!(" OVER ({})", window(over)?));
            }
            out
        }
        _ => return None,
    })
}

fn order_item(o: &OrderByExpr) -> Option<String> {
    let mut item = print(&o.expr)?;
    match o.options.asc {
        Some(true) => item.push_str(" ASC"),
        Some(false) => item.push_str(" DESC"),
        None => {}
    }
    match o.options.nulls_first {
        Some(true) => item.push_str(" NULLS FIRST"),
        Some(false) => item.push_str(" NULLS LAST"),
        None => {}
    }
    Some(item)
}

/// A window specification as DuckDB prints it: `PARTITION BY`, then `ORDER BY`, then the frame as
/// written.
fn window(w: &sqlparser::ast::WindowType) -> Option<String> {
    let sqlparser::ast::WindowType::WindowSpec(spec) = w else {
        return None;
    };
    if spec.window_name.is_some() {
        return None;
    }
    let mut parts = Vec::new();
    if !spec.partition_by.is_empty() {
        let p: Option<Vec<String>> = spec.partition_by.iter().map(print).collect();
        parts.push(format!("PARTITION BY {}", p?.join(", ")));
    }
    if !spec.order_by.is_empty() {
        let items: Option<Vec<String>> = spec.order_by.iter().map(order_item).collect();
        parts.push(format!("ORDER BY {}", items?.join(", ")));
    }
    if let Some(frame) = &spec.window_frame {
        parts.push(match &frame.end_bound {
            Some(end) => format!("{} BETWEEN {} AND {end}", frame.units, frame.start_bound),
            None => format!("{} {}", frame.units, frame.start_bound),
        });
    }
    Some(parts.join(" "))
}

/// The name DuckDB gives each result column of `q`, where this knows it; `None` for an aliased
/// column or a form not covered. Empty when the columns cannot be matched by position.
pub fn default_names(q: &Query) -> Vec<Option<String>> {
    let mut body = q.body.as_ref();
    loop {
        match body {
            SetExpr::Select(s) => {
                let mut out = Vec::with_capacity(s.projection.len());
                for item in &s.projection {
                    match item {
                        SelectItem::UnnamedExpr(e) => out.push(match e {
                            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => None,
                            e => print(e),
                        }),
                        SelectItem::ExprWithAlias { .. } => out.push(None),
                        _ => return vec![],
                    }
                }
                return out;
            }
            SetExpr::SetOperation { left, .. } => body = left,
            SetExpr::Query(inner) => body = inner.body.as_ref(),
            _ => return vec![],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::DuckDbDialect;
    use sqlparser::parser::Parser;

    fn names(sql: &str) -> Vec<Option<String>> {
        let stmt = Parser::parse_sql(&DuckDbDialect {}, sql).unwrap().remove(0);
        let sqlparser::ast::Statement::Query(q) = stmt else {
            panic!()
        };
        default_names(&q)
    }

    // Each expected string is what DuckDB 1.5 printed for the same SQL (`duck-names`).
    #[test]
    fn matches_duckdb() {
        let got = names(
            r#"SELECT count(*), count("from"), sum(block_number), sum(CAST("value" AS HUGEINT)),
                      min(t."from"), max("tokensRewards"), count(DISTINCT "from"),
                      sum(block_number) FILTER (WHERE log_index > 0), block_number + 1,
                      "value"::HUGEINT, lower("from"), "from" || 'x', 7 / 2, COALESCE("from", 'z'),
                      -block_number, block_number // 2, ("from" = 'a'), NOT true,
                      block_number IS NULL, "from" LIKE 'a%', 'it''s', -1, 2.50,
                      CAST(x.plain AS DECIMAL(38,0)), CAST(x.plain AS DOUBLE), abs(x."has space"),
                      abs(x.Upper), TRY_CAST("value" AS DECIMAL(38,0)), block_number, t."to", 1 AS one
               FROM t"#,
        );
        let want = [
            "count_star()",
            "count(\"from\")",
            "sum(block_number)",
            "sum(CAST(\"value\" AS \"HUGEINT\"))",
            "min(t.\"from\")",
            "max(tokensRewards)",
            "count(DISTINCT \"from\")",
            "sum(block_number) FILTER (WHERE (log_index > 0))",
            "(block_number + 1)",
            "CAST(\"value\" AS \"HUGEINT\")",
            "lower(\"from\")",
            "(\"from\" || 'x')",
            "(7 / 2)",
            "COALESCE(\"from\", 'z')",
            "-(block_number)",
            "(block_number // 2)",
            "(\"from\" = 'a')",
            "(NOT CAST('t' AS BOOLEAN))",
            "(block_number IS NULL)",
            "(\"from\" ~~ 'a%')",
            "'it''s'",
            "-1",
            "2.50",
            "CAST(x.plain AS DECIMAL(38, 0))",
            "CAST(x.plain AS \"DOUBLE\")",
            "abs(x.\"has space\")",
            "abs(x.Upper)",
            "TRY_CAST(\"value\" AS DECIMAL(38, 0))",
        ];
        let mut want: Vec<Option<String>> = want.iter().map(|s| Some(s.to_string())).collect();
        want.extend([None, None, None]);
        assert_eq!(got, want);

        let got = names(
            r#"SELECT sum(block_number) OVER (), sum(block_number) OVER (PARTITION BY "from"),
                      row_number() OVER (ORDER BY block_number DESC),
                      lag(block_number) OVER (PARTITION BY "from" ORDER BY block_number),
                      sum(block_number) OVER (ORDER BY block_number ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),
                      rank() OVER (PARTITION BY "from", "to" ORDER BY block_number, log_index ASC NULLS FIRST)
               FROM t"#,
        );
        let want = [
            "sum(block_number) OVER ()",
            "sum(block_number) OVER (PARTITION BY \"from\")",
            "row_number() OVER (ORDER BY block_number DESC)",
            "lag(block_number) OVER (PARTITION BY \"from\" ORDER BY block_number)",
            "sum(block_number) OVER (ORDER BY block_number ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
            "rank() OVER (PARTITION BY \"from\", \"to\" ORDER BY block_number, log_index ASC NULLS FIRST)",
        ];
        assert_eq!(
            got,
            want.iter().map(|s| Some(s.to_string())).collect::<Vec<_>>()
        );
    }

    // DuckDB 1.5's names for ordered aggregates, typed literals, predicates and CASE.
    #[test]
    fn prints_ordered_aggregates_literals_and_predicates() {
        let got = names(
            r#"SELECT string_agg(g, ',' ORDER BY v), string_agg(g, ',' ORDER BY v DESC NULLS FIRST),
                      array_agg(g ORDER BY v ASC), date_trunc('month', DATE '2026-01-02'),
                      TIMESTAMP '2026-01-02 03:04:05', TIME '03:04:05.1',
                      INTERVAL '1 day', CAST('x' AS BLOB), nullif(1, 2), ifnull(NULL, 1),
                      1 IN (1, 2), 1 NOT IN (1, 2), 1 BETWEEN 0 AND 2, 1 NOT BETWEEN 0 AND 2,
                      'a' LIKE 'a%', 'a' ILIKE 'A%', 'a' NOT LIKE 'b%', 'a' NOT ILIKE 'b%',
                      1 IS DISTINCT FROM 2, 1 IS NOT DISTINCT FROM 2, +(1), 1e3,
                      CASE WHEN true THEN 1 WHEN false THEN 2 ELSE 3 END,
                      CASE WHEN true THEN 1 + 2 END, EXTRACT(year FROM DATE '2026-01-02')
               FROM t"#,
        );
        let want = [
            "string_agg(g, ',' ORDER BY v)",
            "string_agg(g, ',' ORDER BY v DESC NULLS FIRST)",
            "array_agg(g ORDER BY v ASC)",
            "date_trunc('month', CAST('2026-01-02' AS \"DATE\"))",
            "CAST('2026-01-02 03:04:05' AS TIMESTAMP)",
            "CAST('03:04:05.1' AS TIME)",
            "CAST('1 day' AS INTERVAL)",
            "CAST('x' AS \"BLOB\")",
            "\"nullif\"(1, 2)",
            "COALESCE(NULL, 1)",
            "(1 IN (1, 2))",
            "(1 NOT IN (1, 2))",
            "(1 BETWEEN 0 AND 2)",
            "(1 NOT BETWEEN 0 AND 2)",
            "('a' ~~ 'a%')",
            "('a' ~~* 'A%')",
            "('a' !~~ 'b%')",
            "('a' !~~* 'b%')",
            "(1 IS DISTINCT FROM 2)",
            "(1 IS NOT DISTINCT FROM 2)",
            "+(1)",
            "1000.0",
            "CASE  WHEN (CAST('t' AS BOOLEAN)) THEN (1) WHEN (CAST('f' AS BOOLEAN)) THEN (2) ELSE 3 END",
            "CASE  WHEN (CAST('t' AS BOOLEAN)) THEN ((1 + 2)) ELSE NULL END",
            "main.date_part('year', CAST('2026-01-02' AS \"DATE\"))",
        ];
        assert_eq!(
            got,
            want.iter().map(|s| Some(s.to_string())).collect::<Vec<_>>()
        );
    }
}
