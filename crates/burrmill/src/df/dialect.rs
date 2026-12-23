//! DuckDB's dialect on DataFusion (roadmap 6.5).
//!
//! Statements parse with sqlparser's DuckDB dialect, so `HUGEINT`, `UBIGINT` and `//` parse at all,
//! and the AST is then rewritten into what DataFusion plans:
//!
//! - `HUGEINT` → `DECIMAL(38,0)`, the same 128 bits; `UHUGEINT` is refused, having no home.
//! - `BIGNUM` → `DECIMAL(38,0)` too: the 38-digit line, refused past it rather than approximated.
//! - `UBIGINT`, `UINTEGER`, `USMALLINT`, `UTINYINT` → DataFusion's `... UNSIGNED` spellings.
//! - `a // b` → `burrmill_intdiv(a, b)`, exact and truncating. Built on `/` it would become a
//!   float, because `/` is DOUBLE in DuckDB and is made so here too.
//! - `(a, b) > (c, d)` → the lexicographic comparison it means.
//!
//! Semantic differences that type checking must see (`/` as DOUBLE) live in [`DuckSemantics`], an
//! analyzer rule, not here.

use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, Decimal128Builder, Int8Builder, Int16Builder, Int32Builder,
    Int64Builder, UInt8Builder, UInt16Builder, UInt32Builder, UInt64Builder,
};
use arrow::datatypes::{
    DataType, Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit, UInt8Type,
    UInt16Type, UInt32Type, UInt64Type,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result as DFResult, ScalarValue, exec_err, plan_err};
use datafusion_expr::{
    BinaryExpr, Cast, ColumnarValue, Expr, ExprSchemable, LogicalPlan, Operator,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TryCast, Volatility,
};
use datafusion_optimizer::analyzer::AnalyzerRule;
use datafusion_sql::parser::{DFParser, Statement as DfStatement};
use sqlparser::ast::{
    self as sq, BinaryOperator, DataType as SqlType, ExactNumberInfo, Expr as SqlExpr, VisitorMut,
};
use sqlparser::dialect::DuckDbDialect;

use crate::error::{BurrmillError, Result};

/// Parse every statement. The depth bounds are applied here and none of the rewrites are.
/// A parse error is [`BurrmillError::Parse`]; the depth check leaves those for the planner.
pub(crate) fn parse_statements(sql: &str) -> Result<Vec<DfStatement>> {
    parse_statements_until(sql, None)
}

/// As [`parse_statements`], stopped as `Cancelled` once `token` is.
pub(crate) fn parse_statements_until(
    sql: &str,
    token: Option<&crate::CancelToken>,
) -> Result<Vec<DfStatement>> {
    // Before the parser: sqlparser rejects `[expr FOR x IN list]`, which the views still write.
    let expanded = crate::listcomp::before_parse(sql);
    super::depth::refuse_deep_tokens(&expanded)?;
    refuse_join_syntax(&expanded)?;
    let expanded = super::exclude::blank(&expanded).map_err(BurrmillError::Parse)?;
    let expanded = super::literals::strip_separators(&expanded);
    let expanded = super::literals::join_adjacent(&expanded)?;
    let (expanded, asof_at) = super::asof::blank(&expanded);
    let parsed = bounded(&expanded, token, || {
        DFParser::parse_sql_with_dialect(expanded.as_str(), &Duck)
    })?
    .map_err(|e| {
        let text = parser_text(&e);
        BurrmillError::Parse(if asof_error(&text) {
            ASOF_REFUSAL.into()
        } else if expanded.to_ascii_lowercase().contains("export_state") {
            // DuckDB's `f(x) EXPORT_STATE`, where sqlparser cannot read it (inside a call, before
            // an alias); where it can, the rewrite refuses it (#421).
            "EXPORT_STATE is not supported here".into()
        } else {
            super::errors::restate(text)
        })
    })?;
    // Before any recursive walk of the tree.
    for stmt in &parsed {
        super::depth::check_df(stmt)?;
    }
    let asof = parsed.iter().any(|s| match s {
        DfStatement::Statement(s) => crate::walk::walk(s.as_ref(), &mut HasAsof).is_break(),
        _ => false,
    });
    if asof {
        return Err(BurrmillError::Parse(ASOF_REFUSAL.into()));
    }
    for s in &parsed {
        if let DfStatement::Statement(s) = s
            && crate::walk::walk(s.as_ref(), &mut OrderedRecursion).is_break()
        {
            return Err(BurrmillError::Parse(
                "ORDER BY, LIMIT and OFFSET are not allowed on a recursive query (Parser Error: recursive query is not allowed)".into(),
            ));
        }
    }
    for s in &parsed {
        if let DfStatement::Statement(s) = s
            && crate::walk::walk(s.as_ref(), &mut Chained).is_break()
        {
            return Err(BurrmillError::Parse(
                "Parser Error: Chained comparisons are not supported, use AND to combine comparisons"
                    .into(),
            ));
        }
    }
    for s in &parsed {
        if let DfStatement::Statement(s) = s
            && crate::walk::walk(s.as_ref(), &mut EmptyColumnAlias).is_break()
        {
            return Err(BurrmillError::Parse(
                "Parser Error: syntax error: column alias cannot be empty".into(),
            ));
        }
    }
    for s in &parsed {
        if let DfStatement::Statement(s) = s
            && crate::walk::walk(s.as_ref(), &mut AmbiguousOrderBy).is_break()
        {
            return Err(BurrmillError::Parse(
                "Binder Error: Ambiguous reference to column name in ORDER BY: qualify it".into(),
            ));
        }
    }
    if string_alias_without_as(&expanded, &parsed) {
        return Err(BurrmillError::Parse(
            "Parser Error: syntax error at or near a string: a string alias needs AS".into(),
        ));
    }
    let mut parsed: Vec<DfStatement> = parsed.into_iter().collect();
    for s in &mut parsed {
        if let DfStatement::Statement(s) = s {
            super::asof::mark(s, &asof_at).map_err(BurrmillError::Parse)?;
        }
    }
    Ok(parsed)
}

/// Prefix expressions one parse may start, per byte of the statement and in all. sqlparser parses a
/// reserved word such as `CAST`, `CEIL` or `NOT (` and, when that fails, parses it again as a
/// function name, so each failing level doubled the work: `CAST(` 48 deep never returned.
const PARSE_PREFIXES_PER_BYTE: usize = 4;
const PARSE_PREFIXES_BASE: usize = 4096;

struct ParseBudget {
    left: usize,
    token: Option<crate::CancelToken>,
    stopped: Option<BurrmillError>,
}

thread_local! {
    static PARSE_BUDGET: std::cell::RefCell<Option<ParseBudget>> =
        const { std::cell::RefCell::new(None) };
}

/// `parse` with [`Duck`] held to a budget of prefix expressions and to `token`. Past either, every
/// later prefix fails at once, so the backtracking above it unwinds in linear time.
fn bounded<T>(
    sql: &str,
    token: Option<&crate::CancelToken>,
    parse: impl FnOnce() -> T,
) -> Result<T> {
    let budget = ParseBudget {
        left: PARSE_PREFIXES_BASE.saturating_add(PARSE_PREFIXES_PER_BYTE.saturating_mul(sql.len())),
        token: token.cloned(),
        stopped: None,
    };
    PARSE_BUDGET.with_borrow_mut(|b| *b = Some(budget));
    let out = parse();
    match PARSE_BUDGET
        .with_borrow_mut(Option::take)
        .and_then(|b| b.stopped)
    {
        Some(e) => Err(e),
        None => Ok(out),
    }
}

/// Whether the parse on this thread has run out of budget or been cancelled.
fn spend_prefix() -> bool {
    PARSE_BUDGET.with_borrow_mut(|budget| {
        let Some(b) = budget else {
            return false;
        };
        if b.stopped.is_none() {
            b.left = b.left.saturating_sub(1);
            if b.left == 0 {
                b.stopped = Some(BurrmillError::NotAllowed(
                    "statement nests too deeply to parse".into(),
                ));
            } else if b.left.is_multiple_of(256)
                && b.token
                    .as_ref()
                    .is_some_and(crate::CancelToken::is_cancelled)
            {
                b.stopped = Some(BurrmillError::Cancelled);
            }
        }
        b.stopped.is_some()
    })
}

/// `sql` parsed by [`Duck`] under the same bounds and budget as a query, but without the
/// rewrites [`parse_statements`] makes before its parse.
pub(crate) fn parse_written(sql: &str) -> Result<Vec<sq::Statement>> {
    super::depth::refuse_deep_tokens(sql)?;
    let parsed = bounded(sql, None, || {
        sqlparser::parser::Parser::parse_sql(&Duck, sql)
    })?
    .map_err(|e| BurrmillError::Parse(e.to_string()))?;
    for s in &parsed {
        super::depth::check_statement(s)?;
    }
    Ok(parsed)
}

/// DuckDB's join syntax sqlparser does not know, refused by name: `POSITIONAL JOIN`, which it read
/// as the left relation's alias `POSITIONAL` and a bare `JOIN`, a cross join of every row with
/// every row; `JOIN BY (TYPE MARK)` and the other explicit join types; and `NEAREST n BY`.
fn refuse_join_syntax(sql: &str) -> Result<()> {
    use sqlparser::keywords::Keyword;
    use sqlparser::tokenizer::{Token, Tokenizer};
    if !may_hold_keyword(sql, &["positional", "nearest", "type", "key"]) {
        return Ok(());
    }
    let Ok(tokens) = Tokenizer::new(&Duck, sql).tokenize() else {
        return Ok(());
    };
    let words: Vec<&Token> = tokens
        .iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    let keyword = |i: usize, k: Keyword| {
        words
            .get(i)
            .is_some_and(|t| matches!(t, Token::Word(w) if w.keyword == k))
    };
    let bare = |i: usize, name: &str| {
        words.get(i).is_some_and(|t| {
            matches!(t, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(name))
        })
    };
    // DuckDB's join types; any other name is its syntax error, and sqlparser's.
    const TYPES: &[&str] = &[
        "inner",
        "left",
        "right",
        "outer",
        "semi",
        "anti",
        "mark",
        "single",
        "right_semi",
        "right_anti",
    ];
    for i in 0..words.len() {
        // `WITH RECURSIVE t(a) USING KEY (a) AS (...)`: the key list sits between the header and `AS`.
        if keyword(i, Keyword::USING)
            && bare(i + 1, "key")
            && matches!(words.get(i + 2), Some(Token::LParen))
            && using_key_header(&words[i + 2..])
        {
            return Err(BurrmillError::Parse(
                "USING KEY is not supported here".into(),
            ));
        }
    }
    for i in 0..words.len() {
        let refused = if bare(i, "positional") && keyword(i + 1, Keyword::JOIN) {
            "POSITIONAL JOIN".to_string()
        } else if keyword(i, Keyword::JOIN)
            && keyword(i + 1, Keyword::BY)
            && matches!(words.get(i + 2), Some(Token::LParen))
            && bare(i + 3, "type")
            && let Some(t) = TYPES.iter().find(|t| bare(i + 4, t))
        {
            if *t == "mark" && mark_condition_refused(&words[i + 5..]) {
                return Err(BurrmillError::Parse(MARK_CONDITIONS.into()));
            }
            format!("JOIN BY (TYPE {})", t.to_uppercase())
        } else if bare(i, "nearest")
            && matches!(words.get(i + 1), Some(Token::Number(..)))
            && keyword(i + 2, Keyword::BY)
            && (bare(i + 3, "distance") || bare(i + 3, "similarity"))
        {
            "NEAREST ... BY".to_string()
        } else {
            continue;
        };
        return Err(BurrmillError::Parse(format!(
            "{refused} is not supported here"
        )));
    }
    Ok(())
}

/// Whether `words`, starting at a `(`, is a balanced list followed by `AS`: a CTE header's key list.
fn using_key_header(words: &[&sqlparser::tokenizer::Token]) -> bool {
    use sqlparser::keywords::Keyword;
    use sqlparser::tokenizer::Token;
    let mut depth = 0i32;
    for (n, t) in words.iter().enumerate() {
        match t {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    return matches!(words.get(n + 1), Some(Token::Word(w)) if w.keyword == Keyword::AS);
                }
            }
            _ => {}
        }
    }
    false
}

/// DuckDB's own words for an explicit MARK join whose condition it cannot plan.
const MARK_CONDITIONS: &str = "Unsupported explicit MARK join conditions";

/// Whether the `ON` condition that follows `JOIN BY (TYPE MARK` is one DuckDB v2.0.1 itself
/// refuses: a conjunction of two or more terms with an ordering comparison (`<`, `<=`, `>`, `>=`,
/// `<>`) or `IS DISTINCT FROM` among them (`a = b AND c > d`), or an `OR` or `NOT` at the top.
/// Every case was run on DuckDB v2.0.1; a condition not matched here is not claimed either way.
/// `words` starts at the `)` that closes the join type.
fn mark_condition_refused(words: &[&sqlparser::tokenizer::Token]) -> bool {
    use sqlparser::keywords::Keyword;
    use sqlparser::tokenizer::Token;
    let kw = |t: &Token, k: Keyword| matches!(t, Token::Word(w) if w.keyword == k);
    // The relation after `)` runs to its `ON`, at depth 0.
    let mut depth = 0i32;
    let mut at = None;
    for (n, t) in words.iter().enumerate().skip(1) {
        match t {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ if depth == 0 && kw(t, Keyword::ON) => {
                at = Some(n + 1);
                break;
            }
            _ => {}
        }
        if depth < 0 {
            return false;
        }
    }
    let Some(at) = at else { return false };
    // The condition runs to the first token that ends it, at depth 0.
    let mut terms: Vec<Vec<&Token>> = vec![Vec::new()];
    depth = 0;
    for t in &words[at..] {
        match t {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            Token::SemiColon | Token::EOF => break,
            _ => {}
        }
        if depth < 0 {
            break;
        }
        if depth == 0
            && [
                Keyword::WHERE,
                Keyword::GROUP,
                Keyword::ORDER,
                Keyword::LIMIT,
                Keyword::HAVING,
                Keyword::UNION,
                Keyword::EXCEPT,
                Keyword::INTERSECT,
                Keyword::JOIN,
                Keyword::LEFT,
                Keyword::RIGHT,
                Keyword::INNER,
                Keyword::FULL,
                Keyword::CROSS,
                Keyword::NATURAL,
                Keyword::WINDOW,
                Keyword::QUALIFY,
            ]
            .iter()
            .any(|k| kw(t, *k))
        {
            break;
        }
        if depth == 0 && kw(t, Keyword::BETWEEN) {
            return false;
        }
        if depth == 0 && kw(t, Keyword::AND) {
            terms.push(Vec::new());
        } else if let Some(last) = terms.last_mut() {
            last.push(t);
        }
    }
    let top = |term: &[&Token], k: Keyword| {
        let mut d = 0i32;
        term.iter().enumerate().any(|(n, t)| {
            match t {
                Token::LParen => d += 1,
                Token::RParen => d -= 1,
                _ => {}
            }
            d == 0 && kw(t, k) && (k != Keyword::NOT || n == 0)
        })
    };
    if terms.iter().any(|t| top(t, Keyword::OR))
        || terms.first().is_some_and(|t| top(t, Keyword::NOT))
    {
        return true;
    }
    let ordering = |term: &Vec<&Token>| {
        let mut d = 0i32;
        let mut found = false;
        for (n, t) in term.iter().enumerate() {
            match t {
                Token::LParen => d += 1,
                Token::RParen => d -= 1,
                Token::Lt | Token::Gt | Token::LtEq | Token::GtEq | Token::Neq if d == 0 => {
                    found = true;
                }
                _ if d == 0
                    && kw(t, Keyword::IS)
                    && term.get(n + 1).is_some_and(|t| kw(t, Keyword::DISTINCT)) =>
                {
                    found = true;
                }
                _ => {}
            }
        }
        found
    };
    terms.len() >= 2 && terms.iter().all(|t| !t.is_empty()) && terms.iter().any(ordering)
}

/// Whether `sql` may hold one of `words` as a keyword: false only for ASCII text that does not
/// contain any of them in any case. Not for other text, since `ı` upper-cases to `I`, and a
/// keyword is matched upper-cased.
pub(crate) fn may_hold_keyword(sql: &str, words: &[&str]) -> bool {
    !sql.is_ascii()
        || words.iter().any(|w| {
            sql.as_bytes()
                .windows(w.len())
                .any(|x| x.eq_ignore_ascii_case(w.as_bytes()))
        })
}

/// The parser's own words, without the span and diagnostic DataFusion wraps around them.
fn parser_text(e: &datafusion_common::DataFusionError) -> String {
    match e.find_root() {
        datafusion_common::DataFusionError::SQL(p, _) => format!("SQL error: {p}"),
        other => other.to_string(),
    }
}

/// `PIVOT` and `UNPIVOT`, as a statement or after `FROM`, are refused by this name.
fn pivot_refusal(pivot: bool) -> String {
    let (word, instead) = if pivot {
        (
            "PIVOT",
            "one aggregate per value, with FILTER (WHERE ...) or CASE, under GROUP BY",
        )
    } else {
        ("UNPIVOT", "one SELECT per column, joined by UNION ALL")
    };
    format!("{word} is not supported here; write {instead}")
}

const ASOF_REFUSAL: &str =
    "ASOF JOIN ... MATCH_CONDITION is Snowflake's; write ASOF [LEFT] JOIN ... ON or USING";

/// sqlparser reads only Snowflake's `ASOF JOIN ... MATCH_CONDITION`, so DuckDB's `ON` or `USING`
/// fails on the missing keyword. That failure, or a `MATCH_CONDITION` that parses, is an `ASOF JOIN`.
fn asof_error(msg: &str) -> bool {
    msg.contains("Expected: MATCH_CONDITION")
}

fn asof_refusal() -> sqlparser::parser::ParserError {
    sqlparser::parser::ParserError::ParserError(ASOF_REFUSAL.into())
}

/// A `WITH RECURSIVE` CTE whose union carries ORDER BY, LIMIT or OFFSET and reads itself: DuckDB
/// refuses it, and DataFusion plans it (test/sql/cte/test_recursive_cte_union_all.test:117).
struct OrderedRecursion;

struct ReadsName<'a>(&'a sq::Ident);

impl sq::Visitor for ReadsName<'_> {
    type Break = ();

    fn pre_visit_relation(&mut self, r: &sq::ObjectName) -> ControlFlow<()> {
        match r.0.as_slice() {
            [sq::ObjectNamePart::Identifier(i)] if i.value.eq_ignore_ascii_case(&self.0.value) => {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        }
    }
}

impl sq::Visitor for OrderedRecursion {
    type Break = ();

    fn pre_visit_query(&mut self, q: &sq::Query) -> ControlFlow<()> {
        let Some(with) = q.with.as_ref().filter(|w| w.recursive) else {
            return ControlFlow::Continue(());
        };
        for cte in &with.cte_tables {
            let q = &cte.query;
            if matches!(q.body.as_ref(), sq::SetExpr::SetOperation { .. })
                && (q.order_by.is_some() || q.limit_clause.is_some())
                && crate::walk::walk(&q.body, &mut ReadsName(&cte.alias.name)).is_break()
            {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }
}

/// A column alias list with an empty name, `t('')` or `WITH x('') AS (...)`: DuckDB refuses it,
/// and DataFusion names the column `""` (test/sql/binder/empty_column_alias.test).
struct EmptyColumnAlias;

impl EmptyColumnAlias {
    fn empty(alias: Option<&sq::TableAlias>) -> ControlFlow<()> {
        if alias.is_some_and(|a| a.columns.iter().any(|c| c.name.value.is_empty())) {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

impl sq::Visitor for EmptyColumnAlias {
    type Break = ();

    fn pre_visit_query(&mut self, q: &sq::Query) -> ControlFlow<()> {
        let Some(with) = q.with.as_ref() else {
            return ControlFlow::Continue(());
        };
        with.cte_tables
            .iter()
            .try_for_each(|c| Self::empty(Some(&c.alias)))
    }

    fn pre_visit_table_factor(&mut self, t: &sq::TableFactor) -> ControlFlow<()> {
        use sq::TableFactor as T;
        match t {
            T::Table { alias, .. }
            | T::Derived { alias, .. }
            | T::TableFunction { alias, .. }
            | T::Function { alias, .. }
            | T::UNNEST { alias, .. }
            | T::NestedJoin { alias, .. } => Self::empty(alias.as_ref()),
            _ => ControlFlow::Continue(()),
        }
    }
}

/// `SELECT a.x, b.x ... ORDER BY x`: two outputs named `x`, each a column of a different table
/// and neither aliased. DuckDB then binds `x` as a column of the FROM clause, which both tables
/// have, and refuses it as ambiguous unless the join merges their copies; DataFusion takes the first output
/// (test/sql/binder/column_ref_as_alias.test).
struct AmbiguousOrderBy;

impl sq::Visitor for AmbiguousOrderBy {
    type Break = ();

    fn pre_visit_query(&mut self, q: &sq::Query) -> ControlFlow<()> {
        let (Some(order), sq::SetExpr::Select(select)) = (q.order_by.as_ref(), q.body.as_ref())
        else {
            return ControlFlow::Continue(());
        };
        let sq::OrderByKind::Expressions(keys) = &order.kind else {
            return ControlFlow::Continue(());
        };
        for key in keys {
            let SqlExpr::Identifier(name) = &key.expr else {
                continue;
            };
            let mut tables: Vec<String> = Vec::new();
            for item in &select.projection {
                match item {
                    sq::SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts))
                        if parts.len() == 2 && parts[1].value.eq_ignore_ascii_case(&name.value) =>
                    {
                        let t = parts[0].value.to_lowercase();
                        if !tables.contains(&t) {
                            tables.push(t);
                        }
                    }
                    sq::SelectItem::ExprWithAlias { alias, .. }
                        if alias.value.eq_ignore_ascii_case(&name.value) =>
                    {
                        // An explicit alias is what DuckDB binds the key to.
                        tables.clear();
                        break;
                    }
                    _ => {}
                }
            }
            if tables.len() >= 2 && !super::usingjoins::share_column(&select.from, &tables, name) {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }
}

/// Counts the aliases written as a single-quoted string, `AS 'x'`, on select items and tables.
/// DuckDB takes such an alias only after `AS`; sqlparser takes it without (`SELECT i 'x'`).
struct StringAliases(usize);

impl StringAliases {
    fn note(&mut self, alias: &sq::Ident) {
        if alias.quote_style == Some('\'') {
            self.0 += 1;
        }
    }
}

impl sq::Visitor for StringAliases {
    type Break = ();

    fn pre_visit_select(&mut self, s: &sq::Select) -> ControlFlow<()> {
        for item in &s.projection {
            if let sq::SelectItem::ExprWithAlias { alias, .. } = item {
                self.note(alias);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, t: &sq::TableFactor) -> ControlFlow<()> {
        use sq::TableFactor as T;
        if let T::Table { alias, .. }
        | T::Derived { alias, .. }
        | T::TableFunction { alias, .. }
        | T::Function { alias, .. }
        | T::UNNEST { alias, .. }
        | T::NestedJoin { alias, .. } = t
            && let Some(a) = alias
        {
            self.note(&a.name);
        }
        ControlFlow::Continue(())
    }
}

/// Whether a statement has a string alias with no `AS` before it: more single-quoted-string
/// aliases in the tree than `AS '...'` in the text. A string after `AS` that is no alias only
/// hides one, so the count errs toward accepting.
fn string_alias_without_as(sql: &str, parsed: &std::collections::VecDeque<DfStatement>) -> bool {
    use sqlparser::keywords::Keyword;
    use sqlparser::tokenizer::{Token, Tokenizer};
    let mut aliases = StringAliases(0);
    for s in parsed {
        if let DfStatement::Statement(s) = s {
            let _ = crate::walk::walk(s.as_ref(), &mut aliases);
        }
    }
    if aliases.0 == 0 {
        return false;
    }
    let Ok(tokens) = Tokenizer::new(&Duck, sql).tokenize() else {
        return false;
    };
    let mut after_as = 0;
    let mut prev_as = false;
    for t in &tokens {
        match t {
            Token::Whitespace(_) => continue,
            Token::SingleQuotedString(_) if prev_as => after_as += 1,
            _ => {}
        }
        prev_as = matches!(t, Token::Word(w) if w.keyword == Keyword::AS);
    }
    aliases.0 > after_as
}

/// An unparenthesised comparison read as an operand of another: `1 < 2 < 3`. DuckDB's grammar
/// does not chain them and refuses at the parse.
struct Chained;

impl Chained {
    fn comparison(op: &BinaryOperator) -> bool {
        matches!(
            op,
            BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
        )
    }
}

impl sq::Visitor for Chained {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &SqlExpr) -> ControlFlow<()> {
        if let SqlExpr::BinaryOp { left, op, right } = e
            && Self::comparison(op)
            && [left, right]
                .iter()
                .any(|x| matches!(x.as_ref(), SqlExpr::BinaryOp { op, .. } if Self::comparison(op)))
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

struct HasAsof;

impl HasAsof {
    fn joins(joins: &[sq::Join]) -> ControlFlow<()> {
        if joins
            .iter()
            .any(|j| matches!(j.join_operator, sq::JoinOperator::AsOf { .. }))
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

impl sq::Visitor for HasAsof {
    type Break = ();

    fn pre_visit_select(&mut self, s: &sq::Select) -> ControlFlow<()> {
        s.from.iter().try_for_each(|t| Self::joins(&t.joins))
    }

    fn pre_visit_table_factor(&mut self, t: &sq::TableFactor) -> ControlFlow<()> {
        match t {
            sq::TableFactor::NestedJoin {
                table_with_joins, ..
            } => Self::joins(&table_with_joins.joins),
            _ => ControlFlow::Continue(()),
        }
    }
}

/// What [`inspect::parse`](crate::inspect) returns: the parse, with an `ASOF JOIN` refused by name.
/// `sql` parsed as the engine parses it: DuckDB's `ASOF [LEFT] JOIN` read as the join it marks.
pub(crate) fn parse_asof(
    sql: &str,
) -> std::result::Result<Vec<sq::Statement>, sqlparser::parser::ParserError> {
    let refused = |e: BurrmillError| sqlparser::parser::ParserError::ParserError(e.to_string());
    super::depth::refuse_deep_tokens(sql).map_err(refused)?;
    let (blanked, at) = super::asof::blank(sql);
    let parsed = bounded(&blanked, None, || {
        sqlparser::parser::Parser::parse_sql(&Duck, &blanked)
    })
    .map_err(refused)?;
    for s in parsed.iter().flatten() {
        super::depth::check_statement(s).map_err(refused)?;
    }
    let mut parsed = refuse_asof(parsed)?;
    for s in &mut parsed {
        super::asof::mark(s, &at).map_err(sqlparser::parser::ParserError::ParserError)?;
    }
    Ok(parsed)
}

fn refuse_asof(
    parsed: std::result::Result<Vec<sq::Statement>, sqlparser::parser::ParserError>,
) -> std::result::Result<Vec<sq::Statement>, sqlparser::parser::ParserError> {
    match parsed {
        Err(e) if asof_error(&e.to_string()) => Err(asof_refusal()),
        Ok(stmts)
            if stmts
                .iter()
                .any(|s| crate::walk::walk(s, &mut HasAsof).is_break()) =>
        {
            Err(asof_refusal())
        }
        other => other,
    }
}

/// Parse with DuckDB's dialect and rewrite into what DataFusion plans. The result columns' DuckDB
/// names come back too, taken from the statement as written, before any rewrite. `served` first
/// refuses what the SQL surface does not serve, as [`crate::inspect::unserved`]
/// would, from the statements as written and this one parse.
pub fn parse(
    sql: &str,
    known: &Known,
    served: bool,
    token: &crate::CancelToken,
) -> Result<(DfStatement, Vec<Option<String>>)> {
    let mut stmts = parse_statements_until(sql, Some(token))?;
    if served {
        fn written<'a>(s: &'a DfStatement, out: &mut Vec<&'a sq::Statement>) {
            match s {
                DfStatement::Statement(s) => out.push(s.as_ref()),
                DfStatement::Explain(e) => written(e.statement.as_ref(), out),
                _ => {}
            }
        }
        let mut all = Vec::new();
        stmts.iter().for_each(|s| written(s, &mut all));
        let query = match stmts.as_slice() {
            [DfStatement::Statement(q)] if matches!(q.as_ref(), sq::Statement::Query(_)) => {
                Some(q.as_ref())
            }
            _ => None,
        };
        if let Some(e) = crate::inspect::unserved_parsed(all, query) {
            return Err(e);
        }
    }
    if stmts.len() > 1 {
        return Err(BurrmillError::NotAllowed(format!(
            "{} statements where one is allowed",
            stmts.len()
        )));
    }
    let Some(mut stmt) = stmts.pop() else {
        return Err(BurrmillError::Parse("empty statement".into()));
    };
    if let DfStatement::Statement(s) = &mut stmt {
        crate::walk::from_first(s.as_mut());
    }
    let mut names = match &stmt {
        DfStatement::Statement(s) => match s.as_ref() {
            sq::Statement::Query(q) => super::names::default_names(q),
            _ => vec![],
        },
        _ => vec![],
    };
    rewrite(&mut stmt, known, &mut names)?;
    Ok((stmt, names))
}

/// Words DuckDB does not take as a column alias without `AS` (bare_label_keyword.list leaves them
/// out): units that trail an interval, and the keywords that trail an expression, a call or a type, but `EXPORT_STATE`, which the rewrite refuses by name.
const NOT_BARE_LABELS: &[&str] = &[
    "year",
    "years",
    "month",
    "months",
    "day",
    "days",
    "hour",
    "hours",
    "minute",
    "minutes",
    "second",
    "seconds",
    "millisecond",
    "milliseconds",
    "microsecond",
    "microseconds",
    "week",
    "weeks",
    "quarter",
    "quarters",
    "decade",
    "decades",
    "century",
    "centuries",
    "millennium",
    "millennia",
    "filter",
    "over",
    "within",
    "ignore",
    "respect",
    "escape",
    "varying",
    "precision",
    "without",
    "exclude",
    "replace",
    "rename",
    "at",
    "asof",
    "positional",
    "window",
];

/// DuckDB's dialect with `IS [NOT] DISTINCT FROM` bound as DuckDB binds it. sqlparser reads its
/// right side as a whole expression, so `a IS DISTINCT FROM b OR c = d` became
/// `a IS DISTINCT FROM (b OR c = d)`; here it stops where `IS` does, as in Postgres.
#[derive(Debug)]
pub(crate) struct Duck;

macro_rules! as_duckdb {
    ($($f:ident),* $(,)?) => {
        $(fn $f(&self) -> bool { DuckDbDialect {}.$f() })*
    };
}

impl sqlparser::dialect::Dialect for Duck {
    fn dialect(&self) -> std::any::TypeId {
        std::any::TypeId::of::<DuckDbDialect>()
    }
    fn is_identifier_start(&self, ch: char) -> bool {
        DuckDbDialect {}.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        DuckDbDialect {}.is_identifier_part(ch)
    }
    as_duckdb!(
        supports_trailing_commas,
        supports_filter_during_aggregation,
        supports_group_by_expr,
        supports_bitwise_shift_operators,
        supports_named_fn_args_with_eq_operator,
        supports_named_fn_args_with_assignment_operator,
        supports_dictionary_syntax,
        support_map_literal_syntax,
        supports_lambda_functions,
        allow_extract_single_quotes,
        supports_explain_with_utility_options,
        supports_load_extension,
        supports_array_typedef_with_brackets,
        supports_from_first_select,
        supports_order_by_all,
        supports_select_wildcard_exclude,
        supports_notnull_operator,
        supports_install,
        supports_detach,
        supports_select_wildcard_replace,
        supports_comma_separated_trim,
    );

    /// DuckDB takes no bare alias that is a word which may follow an expression, a call, a type or
    /// a star: `SELECT 1 year` is a syntax error, `SELECT 1 AS year` and `"year"` are not.
    fn is_select_item_alias(
        &self,
        explicit: bool,
        kw: &sqlparser::keywords::Keyword,
        parser: &mut sqlparser::parser::Parser,
    ) -> bool {
        if explicit {
            return true;
        }
        if let sqlparser::tokenizer::Token::Word(w) = &parser.get_current_token().token
            && w.quote_style.is_none()
            && NOT_BARE_LABELS.contains(&w.value.to_ascii_lowercase().as_str())
        {
            return false;
        }
        // `f(x) EXPORT_STATE` is read as an alias and refused by name afterwards; after anything
        // but a call it is a syntax error.
        if let sqlparser::tokenizer::Token::Word(w) = &parser.get_current_token().token
            && w.quote_style.is_none()
            && w.value.eq_ignore_ascii_case("export_state")
        {
            let mut i = parser.index().saturating_sub(2);
            while i > 0
                && matches!(
                    parser.token_at(i).token,
                    sqlparser::tokenizer::Token::Whitespace(_)
                )
            {
                i -= 1;
            }
            return matches!(
                parser.token_at(i).token,
                sqlparser::tokenizer::Token::RParen
            );
        }
        DuckDbDialect {}.is_select_item_alias(explicit, kw, parser)
    }

    /// `last_value(x IGNORE NULLS)`, as DuckDB spells it; sqlparser's DuckDB dialect only reads it
    /// after the call.
    fn supports_window_function_null_treatment_arg(&self) -> bool {
        true
    }

    /// `INTERVAL 3 DECADES`, `CENTURIES` and `MILLENNIA`: units sqlparser knows only in the
    /// singular, so it read the plural as the column's alias and the interval as 3 seconds.
    fn parse_prefix(
        &self,
        parser: &mut sqlparser::parser::Parser,
    ) -> Option<std::result::Result<SqlExpr, sqlparser::parser::ParserError>> {
        use sqlparser::keywords::Keyword;
        use sqlparser::tokenizer::Token;
        if spend_prefix() {
            return Some(Err(sqlparser::parser::ParserError::RecursionLimitExceeded));
        }
        let [i, v, u] = parser.peek_tokens::<3>();
        let (Token::Word(i), Token::Word(u)) = (i, u) else {
            return None;
        };
        if i.keyword != Keyword::INTERVAL || u.quote_style.is_some() {
            return None;
        }
        let value = match v {
            Token::Number(n, l) => sq::Value::Number(n, l),
            Token::SingleQuotedString(s) => sq::Value::SingleQuotedString(s),
            _ => return None,
        };
        let field = match u.value.to_ascii_lowercase().as_str() {
            "decades" => sq::DateTimeField::Decade,
            "centuries" => sq::DateTimeField::Century,
            "millennia" | "millenniums" => sq::DateTimeField::Millennium,
            _ => return None,
        };
        for _ in 0..3 {
            parser.next_token();
        }
        Some(Ok(SqlExpr::Interval(sq::Interval {
            value: Box::new(SqlExpr::Value(value.into())),
            leading_field: Some(field),
            leading_precision: None,
            last_field: None,
            fractional_seconds_precision: None,
        })))
    }

    /// `PIVOT` and `UNPIVOT` are refused by name rather than as a syntax error.
    fn parse_statement(
        &self,
        parser: &mut sqlparser::parser::Parser,
    ) -> Option<std::result::Result<sq::Statement, sqlparser::parser::ParserError>> {
        use sqlparser::keywords::Keyword;
        match &parser.peek_token().token {
            sqlparser::tokenizer::Token::Word(w)
                if matches!(w.keyword, Keyword::PIVOT | Keyword::UNPIVOT) =>
            {
                Some(Err(sqlparser::parser::ParserError::ParserError(
                    pivot_refusal(w.keyword == Keyword::PIVOT),
                )))
            }
            _ => None,
        }
    }

    /// `^@` and `^` bind as DuckDB binds them; `GLOB` too, so it can be refused by name.
    fn get_next_precedence(
        &self,
        parser: &sqlparser::parser::Parser,
    ) -> Option<std::result::Result<u8, sqlparser::parser::ParserError>> {
        use sqlparser::dialect::Precedence;
        match &parser.peek_token().token {
            sqlparser::tokenizer::Token::CaretAt => Some(Ok(self.prec_value(Precedence::Like))),
            // `^` binds tighter than `*`, as DuckDB's power does.
            sqlparser::tokenizer::Token::Caret => Some(Ok(self.prec_value(Precedence::AtTz))),
            sqlparser::tokenizer::Token::Word(w)
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("glob") =>
            {
                Some(Ok(self.prec_value(Precedence::Like)))
            }
            _ => None,
        }
    }

    fn parse_infix(
        &self,
        parser: &mut sqlparser::parser::Parser,
        expr: &SqlExpr,
        _precedence: u8,
    ) -> Option<std::result::Result<SqlExpr, sqlparser::parser::ParserError>> {
        use sqlparser::dialect::Precedence;
        use sqlparser::keywords::Keyword::{DISTINCT, FROM, IS, NOT};
        match &parser.peek_token().token {
            // `a ^@ b` is `starts_with(a, b)`.
            sqlparser::tokenizer::Token::CaretAt => {
                parser.next_token();
                return Some(
                    parser
                        .parse_subexpr(self.prec_value(Precedence::Like))
                        .map(|b| call("starts_with", vec![expr.clone(), b])),
                );
            }
            sqlparser::tokenizer::Token::Word(w)
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("glob") =>
            {
                return Some(Err(sqlparser::parser::ParserError::ParserError(
                    "GLOB is not supported here; LIKE is, with % for * and _ for ?".into(),
                )));
            }
            _ => {}
        }
        let not = if parser.parse_keywords(&[IS, DISTINCT, FROM]) {
            false
        } else if parser.parse_keywords(&[IS, NOT, DISTINCT, FROM]) {
            true
        } else {
            return None;
        };
        let (a, b) = match parser.parse_subexpr(self.prec_value(Precedence::Is)) {
            Ok(b) => (Box::new(expr.clone()), Box::new(b)),
            Err(e) => return Some(Err(e)),
        };
        Some(Ok(if not {
            SqlExpr::IsNotDistinctFrom(a, b)
        } else {
            SqlExpr::IsDistinctFrom(a, b)
        }))
    }
}

/// Names a statement may refer to: the nest's tables and columns, and the statement's own aliases.
/// DuckDB resolves identifiers without regard to case, quoted or not; DataFusion, as configured
/// here, resolves them exactly.
///
/// The nest's names are built once and shared; a statement's aliases go in a small overlay, so a
/// query neither rebuilds nor copies thousands of names (half a millisecond of every query did).
#[derive(Clone, Default)]
pub struct Known {
    base: Arc<Names>,
    extra: Names,
}

/// Each name counted by the tables that carry it, so a table can be added or taken away without
/// building the rest again.
#[derive(Default, Clone, PartialEq, Debug)]
struct Names {
    exact: std::collections::HashMap<String, usize>,
    folded: std::collections::HashMap<String, std::collections::BTreeMap<String, usize>>,
    /// Each table's and view's columns in order, by lowercased name, for expanding `*`.
    tables: std::collections::HashMap<String, std::collections::BTreeMap<String, Vec<String>>>,
}

impl Names {
    fn add(&mut self, name: &str) {
        *self.exact.entry(name.to_string()).or_default() += 1;
        *self
            .folded
            .entry(name.to_lowercase())
            .or_default()
            .entry(name.to_string())
            .or_default() += 1;
    }

    fn remove(&mut self, name: &str) {
        if let Some(n) = self.exact.get_mut(name) {
            *n -= 1;
            if *n == 0 {
                self.exact.remove(name);
            }
        }
        let lower = name.to_lowercase();
        if let Some(f) = self.folded.get_mut(&lower) {
            if let Some(n) = f.get_mut(name) {
                *n -= 1;
                if *n == 0 {
                    f.remove(name);
                }
            }
            if f.is_empty() {
                self.folded.remove(&lower);
            }
        }
    }
}

impl Known {
    /// The nest's names, from its tables and views and their columns.
    pub fn of_tables<'a>(tables: impl IntoIterator<Item = (&'a str, Vec<String>)>) -> Self {
        let mut k = Known::default();
        for (name, columns) in tables {
            k.add_table(name, columns);
        }
        k
    }

    /// A table or view and its columns, added to the nest's names.
    pub fn add_table(&mut self, name: &str, columns: Vec<String>) {
        let n = Arc::make_mut(&mut self.base);
        n.add(name);
        for c in &columns {
            n.add(c);
        }
        n.tables
            .entry(name.to_lowercase())
            .or_default()
            .insert(name.to_string(), columns);
    }

    /// What [`Known::add_table`] added for `name` and `columns`, taken away again.
    pub fn remove_table(&mut self, name: &str, columns: &[String]) {
        let n = Arc::make_mut(&mut self.base);
        n.remove(name);
        for c in columns {
            n.remove(c);
        }
        let lower = name.to_lowercase();
        if let Some(t) = n.tables.get_mut(&lower) {
            t.remove(name);
            if t.is_empty() {
                n.tables.remove(&lower);
            }
        }
    }

    pub fn columns(&self, lowercased: &str) -> Option<Vec<String>> {
        self.base.tables.get(lowercased)?.values().next().cloned()
    }

    pub fn add(&mut self, name: &str) {
        self.extra.add(name);
    }

    /// An identifier written in another case than the one name it can mean, as that name.
    fn resolve(&self, written: &str) -> Option<&str> {
        if self.base.exact.contains_key(written) || self.extra.exact.contains_key(written) {
            return None;
        }
        let lower = written.to_lowercase();
        let (a, b) = (self.base.folded.get(&lower), self.extra.folded.get(&lower));
        let mut names = a
            .into_iter()
            .flat_map(|m| m.keys())
            .chain(b.into_iter().flat_map(|m| m.keys()));
        let first = names.next()?;
        if names.all(|n| n == first) {
            Some(first.as_str())
        } else {
            None
        }
    }
}

struct Aliases<'a>(&'a mut Known);

impl sq::Visitor for Aliases<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &sq::Query) -> ControlFlow<()> {
        for cte in q.with.iter().flat_map(|w| &w.cte_tables) {
            self.alias(&cte.alias);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &sq::Select) -> ControlFlow<()> {
        for item in &s.projection {
            if let sq::SelectItem::ExprWithAlias { alias, .. } = item {
                self.0.add(&alias.value);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, t: &sq::TableFactor) -> ControlFlow<()> {
        match t {
            sq::TableFactor::Table { alias: Some(a), .. }
            | sq::TableFactor::Derived { alias: Some(a), .. } => self.alias(a),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

impl Aliases<'_> {
    fn alias(&mut self, a: &sq::TableAlias) {
        self.0.add(&a.name.value);
        for c in &a.columns {
            self.0.add(&c.name.value);
        }
    }
}

/// Every column name an expression mentions, lowercased and unqualified.
struct Named<'a>(&'a mut std::collections::HashSet<String>);

impl sq::Visitor for Named<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &SqlExpr) -> ControlFlow<()> {
        match e {
            SqlExpr::Identifier(i) => {
                self.0.insert(i.value.to_lowercase());
            }
            SqlExpr::CompoundIdentifier(v) => {
                self.0.extend(v.last().map(|i| i.value.to_lowercase()));
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

struct CaseFix<'a>(&'a Known);

impl CaseFix<'_> {
    fn fix(&self, i: &mut sq::Ident) {
        if let Some(name) = self.0.resolve(&i.value) {
            i.value = name.to_string();
        }
    }
}

impl VisitorMut for CaseFix<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut SqlExpr) -> ControlFlow<()> {
        match e {
            SqlExpr::Identifier(i) => self.fix(i),
            SqlExpr::CompoundIdentifier(v) => v.iter_mut().for_each(|i| self.fix(i)),
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, r: &mut sq::ObjectName) -> ControlFlow<()> {
        for part in &mut r.0 {
            if let sq::ObjectNamePart::Identifier(i) = part {
                self.fix(i);
            }
        }
        ControlFlow::Continue(())
    }
}

/// Marks a private suffix on a repeated output name; [`strip_dup_suffix`] takes it off the result.
pub const DUP: char = '\u{1}';

/// DuckDB allows two result columns of one name (`SELECT *, value`); DataFusion's projection does
/// not. Repeated top-level items get a private suffix here and lose it again on the result.
fn dedupe_output_names(q: &mut sq::Query, names: &mut [Option<String>], known: &Known) {
    // `ORDER BY s.x` beside `... AS x`: DuckDB sorts by the source column, DataFusion adds it to
    // the projection and then refuses `s.x` beside `x` as ambiguous. The alias is suffixed instead.
    // The same inside an expression: `ORDER BY sum(CAST(x AS HUGEINT))` beside `... AS x` reads the
    // source `x`, as DuckDB and Postgres do, where only a bare `ORDER BY x` means the alias. With no
    // source `x`, as in `ORDER BY -x`, the alias it is.
    let sources = leftmost_select(&q.body).and_then(|s| from_columns(s, q.with.as_ref(), known));
    let mut ordered: std::collections::HashSet<String> = Default::default();
    if let Some(sq::OrderBy {
        kind: sq::OrderByKind::Expressions(items),
        ..
    }) = &q.order_by
    {
        for o in items {
            match &o.expr {
                SqlExpr::Identifier(_) => {}
                SqlExpr::CompoundIdentifier(v) => {
                    ordered.extend(v.last().map(|i| i.value.to_lowercase()));
                }
                e => {
                    let mut named = Default::default();
                    let _ = crate::walk::walk(e, &mut Named(&mut named));
                    ordered.extend(
                        named
                            .into_iter()
                            .filter(|n| sources.as_ref().is_none_or(|s| s.contains(n))),
                    );
                }
            }
        }
    }
    dedupe_set(q.body.as_mut(), names, &ordered, true);
}

fn leftmost_select(b: &sq::SetExpr) -> Option<&sq::Select> {
    match b {
        sq::SetExpr::Select(s) => Some(s),
        sq::SetExpr::SetOperation { left, .. } => leftmost_select(left),
        sq::SetExpr::Query(q) => leftmost_select(&q.body),
        _ => None,
    }
}

/// The columns a select's `FROM` provides, lowercased; `None` where a source's columns cannot be
/// told from the statement and the nest's tables.
fn from_columns(
    s: &sq::Select,
    with: Option<&sq::With>,
    known: &Known,
) -> Option<std::collections::HashSet<String>> {
    fn factor(
        t: &sq::TableFactor,
        with: Option<&sq::With>,
        known: &Known,
        out: &mut std::collections::HashSet<String>,
    ) -> Option<()> {
        let listed = |a: &Option<sq::TableAlias>| {
            a.as_ref().filter(|a| !a.columns.is_empty()).map(|a| {
                a.columns
                    .iter()
                    .map(|c| c.name.value.to_lowercase())
                    .collect::<Vec<_>>()
            })
        };
        match t {
            sq::TableFactor::Table { alias, .. } | sq::TableFactor::Derived { alias, .. }
                if listed(alias).is_some() =>
            {
                out.extend(listed(alias)?);
            }
            sq::TableFactor::Table {
                name, args: None, ..
            } => {
                let sq::ObjectNamePart::Identifier(n) = name.0.last()? else {
                    return None;
                };
                let cte = with
                    .into_iter()
                    .flat_map(|w| &w.cte_tables)
                    .find(|c| c.alias.name.value.eq_ignore_ascii_case(&n.value));
                match cte {
                    Some(c) if !c.alias.columns.is_empty() => {
                        out.extend(c.alias.columns.iter().map(|c| c.name.value.to_lowercase()));
                    }
                    Some(c) => out.extend(output_columns(&c.query, known)?),
                    None => out.extend(
                        known
                            .columns(&n.value.to_lowercase())?
                            .iter()
                            .map(|c| c.to_lowercase()),
                    ),
                }
            }
            sq::TableFactor::Derived { subquery, .. } => {
                out.extend(output_columns(subquery, known)?)
            }
            sq::TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                factor(&table_with_joins.relation, with, known, out)?;
                for j in &table_with_joins.joins {
                    factor(&j.relation, with, known, out)?;
                }
            }
            _ => return None,
        }
        Some(())
    }
    let mut out = std::collections::HashSet::new();
    for t in &s.from {
        factor(&t.relation, with, known, &mut out)?;
        for j in &t.joins {
            factor(&j.relation, with, known, &mut out)?;
        }
    }
    Some(out)
}

/// A query's result columns, lowercased, where the statement tells them.
fn output_columns(q: &sq::Query, known: &Known) -> Option<Vec<String>> {
    let s = leftmost_select(&q.body)?;
    let mut out = Vec::new();
    for item in &s.projection {
        match item {
            sq::SelectItem::ExprWithAlias { alias, .. } => out.push(alias.value.to_lowercase()),
            sq::SelectItem::UnnamedExpr(SqlExpr::Identifier(i)) => out.push(i.value.to_lowercase()),
            sq::SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(v)) => {
                out.push(v.last()?.value.to_lowercase())
            }
            sq::SelectItem::UnnamedExpr(_) => {}
            _ => out.extend(from_columns(s, q.with.as_ref(), known)?),
        }
    }
    Some(out)
}

/// What an unaliased item will be called in the plan: DataFusion names a cast after what it casts,
/// so `CAST(0 AS DECIMAL(38,0))` and a bare `0` beside it are one name there.
fn planned_name(e: &SqlExpr) -> String {
    match e {
        SqlExpr::Cast { expr, .. } | SqlExpr::Nested(expr) => planned_name(expr),
        // A scalar subquery with a filter is `(<subquery>)` there, whatever it selects; one without
        // is named for its column.
        SqlExpr::Subquery(q) if matches!(q.body.as_ref(), sq::SetExpr::Select(s) if s.selection.is_some()) => {
            "(<subquery>)".into()
        }
        e => e.to_string(),
    }
}

struct DedupeInner<'a>(&'a Known);

impl VisitorMut for DedupeInner<'_> {
    type Break = ();
    // A subquery in an expression never shows its names, so a repeat in it is suffixed as DataFusion
    // needs (`EXISTS (SELECT 1, 1 EXCEPT ALL ...)`).
    fn pre_visit_expr(&mut self, e: &mut SqlExpr) -> ControlFlow<()> {
        if let SqlExpr::Exists { subquery: q, .. }
        | SqlExpr::Subquery(q)
        | SqlExpr::InSubquery { subquery: q, .. } = e
        {
            dedupe_output_names(q, &mut [], self.0);
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_query(&mut self, q: &mut sq::Query) -> ControlFlow<()> {
        // Only under a column list: elsewhere a repeat keeps DuckDB's `_1` name, which a query may
        // select by (`subqueries::name`).
        for cte in q.with.iter_mut().flat_map(|w| w.cte_tables.iter_mut()) {
            if !cte.alias.columns.is_empty() {
                dedupe_output_names(&mut cte.query, &mut [], self.0);
            }
        }
        ControlFlow::Continue(())
    }
}

/// The leftmost branch names a set operation's output, so only it keeps `names` and the `ORDER BY`
/// rule; a later branch's repeats are suffixed too, or its projection is refused, and never show.
fn dedupe_set(
    body: &mut sq::SetExpr,
    names: &mut [Option<String>],
    ordered: &std::collections::HashSet<String>,
    leftmost: bool,
) {
    match body {
        sq::SetExpr::Select(sel) if leftmost => dedupe_select(sel, names, ordered),
        sq::SetExpr::Select(sel) => dedupe_select(sel, &mut [], &Default::default()),
        sq::SetExpr::SetOperation { left, right, .. } => {
            dedupe_set(left, names, ordered, leftmost);
            dedupe_set(right, &mut [], &Default::default(), false);
        }
        sq::SetExpr::Query(q) => dedupe_set(q.body.as_mut(), names, ordered, leftmost),
        _ => {}
    }
}

fn dedupe_select(
    sel: &mut sq::Select,
    names: &mut [Option<String>],
    ordered: &std::collections::HashSet<String>,
) {
    let wildcard = sel.projection.iter().any(|i| {
        matches!(
            i,
            sq::SelectItem::Wildcard(_) | sq::SelectItem::QualifiedWildcard(..)
        )
    });
    let mut seen = std::collections::HashSet::new();
    let mut pos = 0usize;
    for (i, item) in sel.projection.iter_mut().enumerate() {
        let collides = match item {
            sq::SelectItem::ExprWithAlias { expr, alias } => {
                ordered.contains(&alias.value.to_lowercase())
                    && !matches!(expr, SqlExpr::CompoundIdentifier(v)
                        if v.last().is_some_and(|l| l.value.eq_ignore_ascii_case(&alias.value)))
            }
            _ => false,
        };
        let (key, display, bare) = match item {
            sq::SelectItem::UnnamedExpr(e) => match e {
                SqlExpr::Identifier(id) => (id.value.to_lowercase(), id.value.clone(), true),
                SqlExpr::CompoundIdentifier(v) => {
                    let last = v.last().map(|x| x.value.clone()).unwrap_or_default();
                    (last.to_lowercase(), last, true)
                }
                e => {
                    let shown = names
                        .get(i)
                        .cloned()
                        .flatten()
                        .unwrap_or_else(|| e.to_string());
                    (planned_name(e), shown, false)
                }
            },
            sq::SelectItem::ExprWithAlias { alias, .. } => {
                (alias.value.to_lowercase(), alias.value.clone(), false)
            }
            _ => continue,
        };
        let repeated = !seen.insert(key) || (wildcard && bare) || collides;
        if repeated {
            let alias = sq::Ident::with_quote('"', format!("{display}{DUP}{pos}"));
            pos += 1;
            *item = match std::mem::replace(item, sq::SelectItem::Wildcard(Default::default())) {
                sq::SelectItem::UnnamedExpr(expr) | sq::SelectItem::ExprWithAlias { expr, .. } => {
                    sq::SelectItem::ExprWithAlias { expr, alias }
                }
                other => other,
            };
            if let Some(n) = names.get_mut(i) {
                *n = None;
            }
        }
    }
}

/// The result's field names without the suffixes [`dedupe_output_names`] added.
pub fn strip_dup_suffix(b: arrow::record_batch::RecordBatch) -> arrow::record_batch::RecordBatch {
    let schema = b.schema();
    if !schema.fields().iter().any(|f| f.name().contains(DUP)) {
        return b;
    }
    let fields: Vec<arrow::datatypes::FieldRef> = schema
        .fields()
        .iter()
        .map(|f| match f.name().split_once(DUP) {
            Some((n, _)) => Arc::new(f.as_ref().clone().with_name(n)),
            None => Arc::clone(f),
        })
        .collect();
    let schema = Arc::new(arrow::datatypes::Schema::new(fields));
    arrow::record_batch::RecordBatch::try_new(schema, b.columns().to_vec()).expect("same columns")
}

/// The rewrites, on a statement or on the one an `EXPLAIN` wraps.
fn rewrite(stmt: &mut DfStatement, known: &Known, names: &mut [Option<String>]) -> Result<()> {
    let s = match stmt {
        DfStatement::Statement(s) => s,
        DfStatement::Explain(e) => return rewrite(e.statement.as_mut(), known, &mut []),
        _ => return Ok(()),
    };
    let mut known = known.clone();
    let _ = crate::walk::walk(s.as_ref(), &mut Aliases(&mut known));
    let _ = crate::walk::walk_mut(s.as_mut(), &mut CaseFix(&known));
    if let sq::Statement::Query(q) = s.as_mut() {
        dedupe_output_names(q, names, &known);
        // A CTE whose column list names its output may repeat an expression, as DuckDB allows.
        let _ = crate::walk::walk_mut(q.as_mut(), &mut DedupeInner(&known));
        super::subqueries::name(q, &known);
    }
    if let sq::Statement::Query(q) = s.as_mut() {
        check_ctes(q, &known)?;
    }
    let mut ctes = std::collections::HashSet::new();
    let _ = crate::walk::walk(s.as_ref(), &mut CteNames(&mut ctes));
    let mut rw = Rewriter {
        refused: None,
        binder: None,
        windows: Vec::new(),
        lambda: vec![],
        known,
        ctes,
        counts: Default::default(),
    };
    let _ = crate::walk::walk_mut(s.as_mut(), &mut rw);
    if let Some(why) = rw.binder {
        return Err(BurrmillError::Plan(why));
    }
    match rw.refused {
        Some(why) => Err(BurrmillError::NotAllowed(why)),
        None => Ok(()),
    }
}

struct Rewriter {
    refused: Option<String>,
    /// An error DuckDB's binder raises, as DuckDB words it.
    binder: Option<String>,
    /// Parameters of the lambdas the walk is inside.
    lambda: Vec<String>,
    known: Known,
    /// Every CTE name in the statement, lowercased: a table of that name may be the CTE.
    ctes: std::collections::HashSet<String>,
    /// The relations of the `SELECT`s the walk is inside, for `COUNT(t.*)`.
    counts: super::rowcounts::Frames,
    /// The named windows of the `SELECT`s the walk is inside, innermost last.
    windows: Vec<super::namedwindow::Scope>,
}

struct CteNames<'a>(&'a mut std::collections::HashSet<String>);

impl sq::Visitor for CteNames<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, q: &sq::Query) -> ControlFlow<()> {
        for c in q.with.iter().flat_map(|w| &w.cte_tables) {
            self.0.insert(c.alias.name.value.to_lowercase());
        }
        ControlFlow::Continue(())
    }
}

/// The rules of a `WITH` that DuckDB's binder holds and DataFusion words otherwise or not at all:
/// a name twice in one `WITH` is a parser error, a non-recursive CTE that reads its own name where
/// no table has it is a circular reference, and a `WITH` in a subquery may use a name an outer one
/// has, which DataFusion refuses, so the inner one is renamed (`cte` reads the outer CTE in its own
/// body and the inner one after it).
fn check_ctes(q: &mut sq::Query, known: &Known) -> Result<()> {
    struct Check<'a> {
        known: &'a Known,
        outer: Vec<Vec<String>>,
        renamed: usize,
        err: Option<String>,
    }
    impl VisitorMut for Check<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, q: &mut sq::Query) -> ControlFlow<()> {
            let mut mine = Vec::new();
            if let Some(w) = q.with.as_mut() {
                for i in 0..w.cte_tables.len() {
                    let name = w.cte_tables[i].alias.name.value.to_lowercase();
                    if mine.contains(&name) {
                        let shown = &w.cte_tables[i].alias.name.value;
                        self.err = Some(format!("Parser Error: Duplicate CTE name \"{shown}\""));
                        return ControlFlow::Break(());
                    }
                    if !w.recursive {
                        let mut own = false;
                        let _ = crate::walk::walk(
                            w.cte_tables[i].query.as_ref(),
                            &mut Reads(&name, &mut own),
                        );
                        let outer = self.outer.iter().flatten().any(|n| *n == name);
                        if own
                            && !outer
                            && !mine.contains(&name)
                            && self.known.columns(&name).is_none()
                        {
                            let shown = &w.cte_tables[i].alias.name.value;
                            self.err = Some(format!(
                                "Binder Error: Circular reference to CTE \"{shown}\", There are two possible solutions. \n1) use a WITH RECURSIVE to use recursive CTEs. \n2) If you want to use the TABLE name \"{shown}\" use a qualified name (e.g. \"memory.main.{shown}\")"
                            ));
                            return ControlFlow::Break(());
                        }
                        if self.outer.iter().flatten().any(|n| *n == name) {
                            self.renamed += 1;
                            let fresh = format!(
                                "{}__inner{}",
                                w.cte_tables[i].alias.name.value, self.renamed
                            );
                            let from = name.clone();
                            w.cte_tables[i].alias.name = sq::Ident::new(fresh.clone());
                            for later in w.cte_tables[i + 1..].iter_mut() {
                                let _ = crate::walk::walk_mut(
                                    later.query.as_mut(),
                                    &mut Retarget(&from, &fresh),
                                );
                            }
                            let _ = crate::walk::walk_mut(
                                q.body.as_mut(),
                                &mut Retarget(&from, &fresh),
                            );
                            let name = fresh.to_lowercase();
                            mine.push(name);
                            continue;
                        }
                    }
                    mine.push(name);
                }
            }
            self.outer.push(mine);
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _: &mut sq::Query) -> ControlFlow<()> {
            self.outer.pop();
            ControlFlow::Continue(())
        }
    }
    struct Reads<'a>(&'a str, &'a mut bool);
    impl sq::Visitor for Reads<'_> {
        type Break = ();
        fn pre_visit_relation(&mut self, r: &sq::ObjectName) -> ControlFlow<()> {
            if r.0.len() == 1 && r.to_string().trim_matches('"').eq_ignore_ascii_case(self.0) {
                *self.1 = true;
            }
            ControlFlow::Continue(())
        }
    }
    struct Retarget<'a>(&'a str, &'a str);
    impl VisitorMut for Retarget<'_> {
        type Break = ();
        fn pre_visit_relation(&mut self, r: &mut sq::ObjectName) -> ControlFlow<()> {
            if r.0.len() == 1 && r.to_string().trim_matches('"').eq_ignore_ascii_case(self.0) {
                r.0[0] = sq::ObjectNamePart::Identifier(sq::Ident::new(self.1));
            }
            ControlFlow::Continue(())
        }
    }
    let mut c = Check {
        known,
        outer: Vec::new(),
        renamed: 0,
        err: None,
    };
    let _ = crate::walk::walk_mut(q, &mut c);
    match c.err {
        Some(e) => Err(BurrmillError::Parse(e)),
        None => Ok(()),
    }
}

/// How many columns a query body outputs, where no wildcard leaves it to the catalog.
fn output_width(b: &sq::SetExpr) -> Option<usize> {
    match b {
        sq::SetExpr::Select(s) => {
            let wild = s.projection.iter().any(|i| {
                matches!(
                    i,
                    sq::SelectItem::Wildcard(_) | sq::SelectItem::QualifiedWildcard(..)
                )
            });
            (!wild).then_some(s.projection.len())
        }
        sq::SetExpr::SetOperation { left, .. } => output_width(left),
        sq::SetExpr::Query(q) => output_width(&q.body),
        _ => None,
    }
}

/// DuckDB sorts NULLs last in both directions unless told otherwise; DataFusion, as Postgres,
/// puts them first under `DESC`. An ordering that does not say is told.
fn nulls_last(v: &mut [sq::OrderByExpr]) {
    for o in v {
        o.options.nulls_first.get_or_insert(false);
    }
}

/// DuckDB refuses a string or non-integer number as an ordering key in a query or an aggregate
/// (though not in a window): it would order nothing.
fn literal_key(v: &[sq::OrderByExpr]) -> Option<String> {
    v.iter()
        .any(|o| non_integer_literal(&o.expr, false))
        .then(|| "Binder Error: ORDER BY non-integer literal has no effect.".to_string())
}

/// A literal DuckDB's binder refuses as an ordering key: a string or a non-integer number, and, in
/// a query's own `ORDER BY` or `DISTINCT ON` (`query`), a boolean or NULL too (#421,
/// test/sql/order/test_order_by_non_ordinal_literal.test:23), which an aggregate's takes.
fn non_integer_literal(e: &SqlExpr, query: bool) -> bool {
    match e {
        SqlExpr::Value(v) => match &v.value {
            sq::Value::SingleQuotedString(_) | sq::Value::DoubleQuotedString(_) => true,
            sq::Value::Number(n, _) => n.parse::<i64>().is_err(),
            sq::Value::Boolean(_) | sq::Value::Null => query,
            _ => false,
        },
        _ => false,
    }
}

/// `arg_max(x, y)`: `x` from the row with the greatest `y`, rows with either NULL passed over, as
/// DuckDB does; `first_value(x ORDER BY y DESC) FILTER (WHERE x IS NOT NULL AND y IS NOT NULL)`.
/// Among equal `y` the row is arbitrary in both engines. The top-n and windowed forms are left.
fn arg_extreme(f: &mut sq::Function, max: bool) {
    let sq::FunctionArguments::List(l) = &mut f.args else {
        return;
    };
    let exprs: Vec<SqlExpr> = l
        .args
        .iter()
        .filter_map(|a| match a {
            sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(e)) => Some(e.clone()),
            _ => None,
        })
        .collect();
    let [x, y] = exprs.as_slice() else {
        return;
    };
    if f.over.is_some() || l.args.len() != 2 || l.duplicate_treatment.is_some() {
        return;
    }
    let not_null = |e: &SqlExpr| SqlExpr::IsNotNull(Box::new(SqlExpr::Nested(Box::new(e.clone()))));
    let both = binop(not_null(x), BinaryOperator::And, not_null(y));
    f.filter = Some(Box::new(match f.filter.take() {
        Some(w) => binop(SqlExpr::Nested(w), BinaryOperator::And, both),
        None => both,
    }));
    l.args = vec![sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(
        x.clone(),
    ))];
    l.clauses
        .push(sq::FunctionArgumentClause::OrderBy(vec![sq::OrderByExpr {
            expr: y.clone(),
            options: sq::OrderByOptions {
                asc: Some(!max),
                nulls_first: Some(false),
            },
            with_fill: None,
        }]));
    f.name = sq::ObjectName::from(vec![sq::Ident::new("first_value")]);
}

/// The DuckDB spellings the dialect rewrites to DataFusion's own and the demo offers the model. A
/// test in burrmill-wasm runs each against a table, so a name here is one the engine answers.
pub const DUCKDB_SPELLINGS: &[&str] = &[
    "if",
    "ifnull",
    "arg_max",
    "arg_min",
    "max_by",
    "min_by",
    "struct_pack",
    "first",
    "last",
    "list_reverse_sort",
    "array_reverse_sort",
    "regexp_matches",
    "regexp_full_match",
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "second",
    "quarter",
    "week",
    "epoch",
    "millisecond",
    "microsecond",
    "isodow",
    "dayofweek",
    "dayofyear",
    "dayofmonth",
    "weekofyear",
];

/// DuckDB's names for functions DataFusion has under another: the date-part shorthands
/// (`year(t)` is `date_part('year', t)`), `regexp_matches`, which is `regexp_like`, and the
/// aggregates `first` and `last`, which are `first_value` and `last_value`, NULLs included.
/// DuckDB types an integer literal by its size: `typeof(-128)` is `INTEGER` and only a magnitude past
/// 2147483647 is `BIGINT`, where every literal here is 64 bits wide. Said for the literal in
/// `typeof` alone, including integer lists on either side of `||`.
fn typeof_literal(f: &mut sq::Function) {
    fn small(e: &SqlExpr) -> bool {
        match e {
            SqlExpr::Nested(e)
            | SqlExpr::UnaryOp {
                op: sq::UnaryOperator::Minus | sq::UnaryOperator::Plus,
                expr: e,
            } => small(e),
            SqlExpr::Value(v) => {
                matches!(&v.value, sq::Value::Number(n, false) if n.parse::<u32>().is_ok_and(|n| n <= i32::MAX as u32))
            }
            _ => false,
        }
    }
    fn narrow(a: &mut SqlExpr) {
        if small(a) {
            *a = SqlExpr::Cast {
                kind: sq::CastKind::Cast,
                expr: Box::new(a.clone()),
                data_type: SqlType::Int(None),
                array: false,
                format: None,
            };
        }
    }
    fn list(e: &mut SqlExpr) {
        match e {
            SqlExpr::BinaryOp {
                left,
                op: BinaryOperator::StringConcat,
                right,
            } => {
                list(left);
                list(right);
            }
            SqlExpr::Array(a) if a.elem.iter().all(small) => a.elem.iter_mut().for_each(narrow),
            _ => {}
        }
    }
    if let sq::FunctionArguments::List(l) = &mut f.args
        && let [sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(a))] = l.args.as_mut_slice()
    {
        narrow(a);
        list(a);
    }
}

/// `IGNORE NULLS` or `RESPECT NULLS` on a call that does not take it, in DuckDB's words: only the
/// value functions of a window do.
fn null_treatment_refusal(f: &sq::Function) -> Option<String> {
    let given = f.null_treatment.is_some()
        || matches!(&f.args, sq::FunctionArguments::List(l)
            if l.clauses.iter().any(|c| matches!(c, sq::FunctionArgumentClause::IgnoreOrRespectNulls(_))));
    if !given {
        return None;
    }
    if f.over.is_none() {
        return Some(
            "Parser Error: RESPECT/IGNORE NULLS is not supported for non-window functions".into(),
        );
    }
    let name = f.name.to_string().to_ascii_lowercase();
    let takes = matches!(
        name.as_str(),
        "first_value" | "last_value" | "first" | "last" | "nth_value" | "lead" | "lag" | "fill"
    );
    (!takes).then(|| {
        "Binder Error: RESPECT/IGNORE NULLS is not supported for windowed aggregates".into()
    })
}

fn rename_function(f: &mut sq::Function) {
    let [sq::ObjectNamePart::Identifier(name)] = f.name.0.as_slice() else {
        return;
    };
    let lower = name.value.to_ascii_lowercase();
    if matches!(lower.as_str(), "arg_max" | "max_by" | "arg_min" | "min_by") {
        arg_extreme(f, lower.ends_with("max") || lower == "max_by");
        return;
    }
    if matches!(lower.as_str(), "length" | "cardinality") {
        let to = if lower == "length" {
            "len"
        } else {
            "burrmill_cardinality"
        };
        f.name = sq::ObjectName::from(vec![sq::Ident::new(to)]);
        return;
    }
    // Unlike ||, list_concat skips NULL lists. An untyped NULL otherwise binds as a
    // scalar BIGINT beside integer lists. Keep typed NULLs for element type coercion.
    if matches!(
        lower.as_str(),
        "list_concat" | "array_concat" | "array_cat" | "list_cat"
    ) && let sq::FunctionArguments::List(l) = &mut f.args
    {
        let bare_null = |arg: &sq::FunctionArg| {
            matches!(arg,
            sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(SqlExpr::Value(v)))
                if matches!(v.value, sq::Value::Null))
        };
        if !l.args.iter().all(bare_null) {
            l.args.retain(|arg| !bare_null(arg));
        }
        return;
    }
    if lower == "typeof" {
        typeof_literal(f);
        return;
    }
    if lower == "struct_pack" {
        struct_pack(f);
        return;
    }
    // DataFusion's unicode planner binds `substr` itself and rejects a negative length.
    // Ours is looked up by name, so the call has to stop being called substr.
    if matches!(lower.as_str(), "substr" | "substring") {
        f.name = sq::ObjectName::from(vec![sq::Ident::new("burrmill_substr")]);
        return;
    }
    let lit = |s: &str| {
        sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(SqlExpr::Value(
            sq::Value::SingleQuotedString(s.into()).into(),
        )))
    };
    if matches!(lower.as_str(), "list_reverse_sort" | "array_reverse_sort") {
        if let sq::FunctionArguments::List(l) = &mut f.args
            && l.args.len() == 1
        {
            l.args.extend([lit("DESC"), lit("NULLS LAST")]);
            f.name = sq::ObjectName::from(vec![sq::Ident::new("array_sort")]);
        }
        return;
    }
    // DuckDB's `split_part(s, d, 0)` is empty, as a part past the end is; DataFusion refuses 0.
    if lower == "split_part" {
        if let sq::FunctionArguments::List(l) = &mut f.args
            && let [_, _, sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(n))] =
                l.args.as_mut_slice()
        {
            let zero = SqlExpr::Value(sq::Value::Number("0".into(), false).into());
            *n = SqlExpr::Case {
                case_token: sq::helpers::attached_token::AttachedToken::empty(),
                end_token: sq::helpers::attached_token::AttachedToken::empty(),
                operand: None,
                conditions: vec![sq::CaseWhen {
                    condition: binop(n.clone(), BinaryOperator::Eq, zero),
                    result: SqlExpr::Value(sq::Value::Number(i64::MAX.to_string(), false).into()),
                }],
                else_result: Some(Box::new(n.clone())),
            };
        }
        return;
    }
    let part = match lower.as_str() {
        "year" | "month" | "day" | "hour" | "minute" | "second" | "quarter" | "week" | "epoch"
        | "millisecond" | "microsecond" | "isodow" | "decade" | "century" | "millennium" => {
            lower.clone()
        }
        "dayofweek" => "dow".into(),
        "dayofyear" => "doy".into(),
        "dayofmonth" => "day".into(),
        "weekofyear" => "week".into(),
        "regexp_matches" => {
            f.name = sq::ObjectName::from(vec![sq::Ident::new("regexp_like")]);
            return;
        }
        "regexp_full_match" => {
            full_match(f);
            return;
        }
        "first" | "last" => {
            f.name = sq::ObjectName::from(vec![sq::Ident::new(format!("{lower}_value"))]);
            return;
        }
        // DataFusion's `ifnull` is `nvl`, which has no DECIMAL and made every number DOUBLE.
        "ifnull" => {
            f.name = sq::ObjectName::from(vec![sq::Ident::new("coalesce")]);
            return;
        }
        _ => return,
    };
    let sq::FunctionArguments::List(l) = &mut f.args else {
        return;
    };
    if l.args.len() != 1 {
        return;
    }
    l.args.insert(
        0,
        sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(SqlExpr::Value(
            sq::Value::SingleQuotedString(part).into(),
        ))),
    );
    f.name = sq::ObjectName::from(vec![sq::Ident::new("date_part")]);
}

/// `regexp_full_match(s, p[, flags])` is `regexp_like` over the whole string: `^(?:p)$`.
fn full_match(f: &mut sq::Function) {
    let sq::FunctionArguments::List(l) = &mut f.args else {
        return;
    };
    let Some(sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(p))) = l.args.get_mut(1) else {
        return;
    };
    let lit = |s: &str| SqlExpr::Value(sq::Value::SingleQuotedString(s.into()).into());
    let literal = match p {
        SqlExpr::Value(v) => match &v.value {
            sq::Value::SingleQuotedString(s) => Some(s.clone()),
            _ => None,
        },
        _ => None,
    };
    *p = match literal {
        Some(s) => lit(&format!("^(?:{s})$")),
        None => binop(
            binop(lit("^(?:"), BinaryOperator::StringConcat, p.clone()),
            BinaryOperator::StringConcat,
            lit(")$"),
        ),
    };
    f.name = sq::ObjectName::from(vec![sq::Ident::new("regexp_like")]);
}

/// `struct_pack(k := v, ...)` is DataFusion's `named_struct('k', v, ...)`. An unnamed argument takes
/// its column's name, as in DuckDB.
fn struct_pack(f: &mut sq::Function) {
    let sq::FunctionArguments::List(l) = &mut f.args else {
        return;
    };
    let mut args = Vec::with_capacity(l.args.len() * 2);
    for a in &l.args {
        let (key, v) = match a {
            sq::FunctionArg::Named {
                name,
                arg: sq::FunctionArgExpr::Expr(v),
                operator: sq::FunctionArgOperator::Assignment,
            } => (name.value.clone(), v.clone()),
            sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(v)) => match v {
                SqlExpr::Identifier(i) => (i.value.clone(), v.clone()),
                SqlExpr::CompoundIdentifier(p) => {
                    (p.last().expect("a part").value.clone(), v.clone())
                }
                _ => return,
            },
            _ => return,
        };
        args.push(SqlExpr::Value(sq::Value::SingleQuotedString(key).into()));
        args.push(v);
    }
    *f = match call("named_struct", args) {
        SqlExpr::Function(g) => g,
        _ => unreachable!(),
    };
}

/// A scalar subquery aggregating a correlated top-N,
/// `(SELECT agg(t.x) FROM (SELECT … FROM r c WHERE c.k = <outer> AND … ORDER BY o LIMIT n) t)`,
/// which DataFusion cannot decorrelate through the limit. Ranked within `c.k` instead, and
/// correlated outside the derived table, where DataFusion pulls an equality up over the aggregate:
/// `(SELECT agg(t.x ORDER BY t.rn) FROM (SELECT …, c.k AS k, row_number() OVER (PARTITION BY c.k
/// ORDER BY o) AS rn FROM r c WHERE …) t WHERE t.k = <outer> AND t.rn > m AND t.rn <= m + n)`.
/// With the correlation an equality on an inner column, a rank per key is a rank per outer row.
/// Whether every column `q` names is qualified by `outer` or by a table `q` itself reads.
fn names_only(q: &sq::Query, outer: &str) -> bool {
    struct Tables(Vec<String>);
    impl sq::Visitor for Tables {
        type Break = ();
        fn pre_visit_table_factor(&mut self, t: &sq::TableFactor) -> ControlFlow<()> {
            match t {
                sq::TableFactor::Table { alias: Some(a), .. }
                | sq::TableFactor::Derived { alias: Some(a), .. } => {
                    self.0.push(a.name.value.clone())
                }
                sq::TableFactor::Table {
                    name, alias: None, ..
                } => {
                    if let Some(i) = name.0.last().and_then(|p| p.as_ident()) {
                        self.0.push(i.value.clone())
                    }
                }
                _ => return ControlFlow::Break(()),
            }
            ControlFlow::Continue(())
        }
    }
    let mut tables = Tables(vec![outer.to_string()]);
    if crate::walk::walk(q, &mut tables).is_break() || q.with.is_some() {
        return false;
    }
    let mut known = true;
    let _ = crate::walk::exprs(q, |x| {
        known &= match x {
            SqlExpr::Identifier(_) => false,
            SqlExpr::CompoundIdentifier(p) => p.len() == 2 && tables.0.contains(&p[0].value),
            _ => true,
        };
        ControlFlow::<()>::Continue(())
    });
    known
}

fn top_n_correlated(q: &mut sq::Query) {
    let _ = try_top_n_correlated(q);
}

fn try_top_n_correlated(q: &mut sq::Query) -> Option<()> {
    const KEY: &str = "__burrmill_k";
    const RANK: &str = "__burrmill_rn";
    if q.with.is_some() || q.order_by.is_some() || q.limit_clause.is_some() || q.fetch.is_some() {
        return None;
    }
    let sq::SetExpr::Select(outer) = q.body.as_mut() else {
        return None;
    };
    if outer.selection.is_some()
        || outer.having.is_some()
        || outer.distinct.is_some()
        || !matches!(&outer.group_by, sq::GroupByExpr::Expressions(g, m) if g.is_empty() && m.is_empty())
    {
        return None;
    }
    let [from] = outer.from.as_mut_slice() else {
        return None;
    };
    if !from.joins.is_empty() {
        return None;
    }
    let sq::TableFactor::Derived {
        lateral: false,
        subquery: inner_q,
        alias: Some(t),
        sample: None,
    } = &mut from.relation
    else {
        return None;
    };
    let t = t.name.clone();
    if inner_q.with.is_some() || inner_q.fetch.is_some() {
        return None;
    }
    let Some(sq::OrderBy {
        kind: sq::OrderByKind::Expressions(order),
        interpolate: None,
    }) = inner_q.order_by.clone()
    else {
        return None;
    };
    let Some(sq::LimitClause::LimitOffset {
        limit: Some(limit),
        offset,
        limit_by,
    }) = inner_q.limit_clause.clone()
    else {
        return None;
    };
    let literal = |e: &SqlExpr| match e {
        SqlExpr::Value(v) => match &v.value {
            sq::Value::Number(n, _) => n.parse::<u64>().ok(),
            _ => None,
        },
        _ => None,
    };
    let n = literal(&limit)?;
    let m = match &offset {
        Some(o) => literal(&o.value)?,
        None => 0,
    };
    if !limit_by.is_empty() {
        return None;
    }
    let sq::SetExpr::Select(inner) = inner_q.body.as_mut() else {
        return None;
    };
    if inner.having.is_some()
        || inner.distinct.is_some()
        || !matches!(&inner.group_by, sq::GroupByExpr::Expressions(g, m) if g.is_empty() && m.is_empty())
    {
        return None;
    }
    let [rel] = inner.from.as_slice() else {
        return None;
    };
    let sq::TableFactor::Table {
        name,
        alias,
        args: None,
        ..
    } = &rel.relation
    else {
        return None;
    };
    if !rel.joins.is_empty() {
        return None;
    }
    let c = match alias {
        Some(a) => a.name.value.clone(),
        None => name.0.last()?.as_ident()?.value.clone(),
    };
    // Every column named must say whose it is; `Some(true)` for the inner relation's alone. A
    // subquery naming only `c` and its own tables, a to-one lookup, counts as the inner relation's.
    let inner_only = |e: &SqlExpr| -> Option<bool> {
        let mut e = e.clone();
        let _ = crate::walk::exprs_mut(&mut e, |x| {
            if let SqlExpr::Subquery(s) = x
                && names_only(s, &c)
            {
                *x = SqlExpr::Value(sq::Value::Null.with_empty_span());
            }
            ControlFlow::<()>::Continue(())
        });
        let mut inside = true;
        let mut unknown = false;
        let _ = crate::walk::exprs(&e, |x| {
            match x {
                SqlExpr::Identifier(_) => unknown = true,
                SqlExpr::CompoundIdentifier(p) if p.len() == 2 => inside &= p[0].value == c,
                SqlExpr::CompoundIdentifier(_)
                | SqlExpr::Subquery(_)
                | SqlExpr::Exists { .. }
                | SqlExpr::InSubquery { .. } => unknown = true,
                _ => {}
            }
            ControlFlow::<()>::Continue(())
        });
        (!unknown).then_some(inside)
    };
    let mut conjuncts = Vec::new();
    if let Some(w) = inner.selection.clone() {
        split_and(w, &mut conjuncts);
    }
    let column = |e: &SqlExpr| matches!(e, SqlExpr::CompoundIdentifier(p) if p.len() == 2 && p[0].value == c);
    let mut key = None;
    let mut plain = Vec::new();
    for x in conjuncts {
        if let SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = &x
            && key.is_none()
        {
            if column(left) && inner_only(right) == Some(false) {
                key = Some(((**left).clone(), (**right).clone()));
                continue;
            }
            if column(right) && inner_only(left) == Some(false) {
                key = Some(((**right).clone(), (**left).clone()));
                continue;
            }
        }
        if inner_only(&x) != Some(true) {
            return None;
        }
        plain.push(x);
    }
    let (inner_key, outer_value) = key?;
    let items_inner = inner.projection.iter().all(|i| match i {
        sq::SelectItem::UnnamedExpr(e) | sq::SelectItem::ExprWithAlias { expr: e, .. } => {
            inner_only(e) == Some(true)
        }
        _ => false,
    });
    if !items_inner || order.iter().any(|o| inner_only(&o.expr) != Some(true)) {
        return None;
    }

    inner.selection = (!plain.is_empty()).then(|| rejoin(plain));
    let mut rank = call("row_number", vec![]);
    if let SqlExpr::Function(f) = &mut rank {
        f.over = Some(sq::WindowType::WindowSpec(sq::WindowSpec {
            window_name: None,
            partition_by: vec![inner_key.clone()],
            order_by: order,
            window_frame: None,
        }));
    }
    inner.projection.push(sq::SelectItem::ExprWithAlias {
        expr: inner_key,
        alias: sq::Ident::new(KEY),
    });
    inner.projection.push(sq::SelectItem::ExprWithAlias {
        expr: rank,
        alias: sq::Ident::new(RANK),
    });
    inner_q.order_by = None;
    inner_q.limit_clause = None;

    let col = |name: &str| SqlExpr::CompoundIdentifier(vec![t.clone(), sq::Ident::new(name)]);
    let num = |v: u64| SqlExpr::Value(sq::Value::Number(v.to_string(), false).into());
    outer.selection = Some(rejoin(vec![
        binop(col(KEY), BinaryOperator::Eq, outer_value),
        binop(col(RANK), BinaryOperator::Gt, num(m)),
        binop(col(RANK), BinaryOperator::LtEq, num(m + n)),
    ]));
    // An aggregate that sees its input's order takes it from the rank now.
    let _ = crate::walk::exprs_mut(&mut outer.projection, |x| {
        if let SqlExpr::Function(f) = x
            && f.over.is_none()
            && let [sq::ObjectNamePart::Identifier(id)] = f.name.0.as_slice()
            && matches!(
                id.value.to_ascii_lowercase().as_str(),
                "list" | "array_agg" | "string_agg" | "group_concat"
            )
            && let sq::FunctionArguments::List(l) = &mut f.args
            && !l
                .clauses
                .iter()
                .any(|c| matches!(c, sq::FunctionArgumentClause::OrderBy(_)))
        {
            l.clauses
                .push(sq::FunctionArgumentClause::OrderBy(vec![sq::OrderByExpr {
                    expr: col(RANK),
                    options: sq::OrderByOptions {
                        asc: None,
                        nulls_first: None,
                    },
                    with_fill: None,
                }]));
        }
        ControlFlow::<()>::Continue(())
    });
    Some(())
}

fn split_and(e: SqlExpr, out: &mut Vec<SqlExpr>) {
    match e {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            split_and(*left, out);
            split_and(*right, out);
        }
        SqlExpr::Nested(x)
            if matches!(
                *x,
                SqlExpr::BinaryOp {
                    op: BinaryOperator::And,
                    ..
                }
            ) =>
        {
            split_and(*x, out)
        }
        e => out.push(e),
    }
}

fn rejoin(v: Vec<SqlExpr>) -> SqlExpr {
    v.into_iter()
        .reduce(|a, b| binop(a, BinaryOperator::And, b))
        .expect("at least one conjunct")
}

/// `YYYY-MM-DD HH:MM`, with a space or a `T`.
fn minutes_only(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 16
        && matches!(b[10], b' ' | b'T')
        && b[13] == b':'
        && b.iter()
            .enumerate()
            .all(|(i, c)| matches!(i, 4 | 7 | 10 | 13) || c.is_ascii_digit())
        && b[4] == b'-'
        && b[7] == b'-'
}

/// DuckDB functions with no counterpart here, refused by name with what to write instead.
fn unsupported_function(f: &sq::Function) -> Option<String> {
    let [sq::ObjectNamePart::Identifier(name)] = f.name.0.as_slice() else {
        return None;
    };
    let instead = match name.value.to_ascii_lowercase().as_str() {
        "approx_count_distinct" => Some("COUNT(DISTINCT ...) gives the exact count"),
        "list_aggregate" | "array_aggregate" => {
            Some("aggregate in a subquery, as (SELECT sum(v) FROM (SELECT unnest(...) AS v))")
        }
        "strptime" => Some("for ISO 8601 text, CAST(... AS TIMESTAMP)"),
        "try_strptime" => Some("for ISO 8601 text, TRY_CAST(... AS TIMESTAMP)"),
        "columns" => Some("name the columns, or use * EXCLUDE (...)"),
        _ => return None,
    };
    Some(match instead {
        Some(instead) => format!("{} is not supported here; {instead}", name.value),
        None => format!("{} is not supported here", name.value),
    })
}

/// `MAP(k, v)` with a NULL literal for either list is NULL in DuckDB; DataFusion built a map of
/// the other list's elements to NULL.
fn null_map(f: &sq::Function) -> Option<SqlExpr> {
    let [sq::ObjectNamePart::Identifier(name)] = f.name.0.as_slice() else {
        return None;
    };
    let sq::FunctionArguments::List(l) = &f.args else {
        return None;
    };
    if !name.value.eq_ignore_ascii_case("map") || f.over.is_some() || f.filter.is_some() {
        return None;
    }
    fn null_literal(e: &SqlExpr) -> bool {
        match e {
            SqlExpr::Value(v) => matches!(v.value, sq::Value::Null),
            SqlExpr::Cast { expr, .. } => null_literal(expr),
            _ => false,
        }
    }
    let null = |a: &sq::FunctionArg| matches!(a, sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(e)) if null_literal(e));
    (l.args.len() == 2 && l.args.iter().any(null)).then(|| SqlExpr::Value(sq::Value::Null.into()))
}

/// `map_extract(m, NULL)` is an empty list in DuckDB; DataFusion answered a list holding a NULL.
fn null_map_key(f: &sq::Function) -> Option<String> {
    let [sq::ObjectNamePart::Identifier(name)] = f.name.0.as_slice() else {
        return None;
    };
    let sq::FunctionArguments::List(l) = &f.args else {
        return None;
    };
    if !matches!(
        name.value.to_ascii_lowercase().as_str(),
        "map_extract" | "element_at"
    ) {
        return None;
    }
    let key_is_null = matches!(
        l.args.get(1),
        Some(sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(SqlExpr::Value(v))))
            if matches!(v.value, sq::Value::Null)
    );
    // A NULL map is NULL whatever the key.
    fn null_map_arg(e: &SqlExpr) -> bool {
        match e {
            SqlExpr::Value(v) => matches!(v.value, sq::Value::Null),
            SqlExpr::Cast { expr, .. } => null_map_arg(expr),
            SqlExpr::Nested(e) => null_map_arg(e),
            SqlExpr::Function(f) => null_map(f).is_some(),
            _ => false,
        }
    }
    let map_is_null = matches!(
        l.args.first(),
        Some(sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(e))) if null_map_arg(e)
    );
    (key_is_null && !map_is_null)
        .then(|| format!("{} of a NULL key is not supported here", name.value))
}

/// `list_filter(x, e -> e IS NOT NULL)`: the elements of `x` that are not NULL.
fn without_nulls(f: &sq::Function, x: &SqlExpr) -> SqlExpr {
    let arg = |e: SqlExpr| sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(e));
    let e = sq::Ident::new("burrmill_e");
    SqlExpr::Function(sq::Function {
        name: sq::ObjectName::from(vec![sq::Ident::new("list_filter")]),
        args: sq::FunctionArguments::List(sq::FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![
                arg(x.clone()),
                arg(SqlExpr::Lambda(sq::LambdaFunction {
                    params: sq::OneOrManyWithParens::One(sq::LambdaFunctionParameter {
                        name: e.clone(),
                        data_type: None,
                    }),
                    body: Box::new(SqlExpr::IsNotNull(Box::new(SqlExpr::Identifier(e)))),
                    syntax: sq::LambdaSyntax::Arrow,
                })),
            ],
            clauses: vec![],
        }),
        ..f.clone()
    })
}

fn case_when(conditions: Vec<(SqlExpr, SqlExpr)>, otherwise: SqlExpr) -> SqlExpr {
    SqlExpr::Case {
        case_token: sq::helpers::attached_token::AttachedToken::empty(),
        end_token: sq::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: conditions
            .into_iter()
            .map(|(condition, result)| sq::CaseWhen { condition, result })
            .collect(),
        else_result: Some(Box::new(otherwise)),
    }
}

/// DuckDB's NULL rules for list functions, which DataFusion's differ from:
/// - `list_has_any(a, b)` and `list_has_all(a, b)` are NULL for a NULL list, and `has_any` takes a
///   NULL element for no match, not for one equal to another;
/// - `list_intersect(a, b)` is NULL for a NULL `a`, empty for a NULL `b`, and leaves out NULLs;
/// - `flatten` leaves out the NULL lists it holds.
///
/// The call inside is marked by a quoted name, so it is not rewritten again.
fn null_list_guard(f: &sq::Function) -> Option<SqlExpr> {
    let [sq::ObjectNamePart::Identifier(name)] = f.name.0.as_slice() else {
        return None;
    };
    let sq::FunctionArguments::List(l) = &f.args else {
        return None;
    };
    if name.quote_style.is_some() || f.over.is_some() || f.filter.is_some() {
        return None;
    }
    let unnamed = |a: &sq::FunctionArg| match a {
        sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(e)) => Some(e.clone()),
        _ => None,
    };
    let args: Vec<SqlExpr> = l.args.iter().map(unnamed).collect::<Option<_>>()?;
    let lower = name.value.to_ascii_lowercase();
    let marked = |inner: &str, args: Vec<SqlExpr>| {
        let mut call = f.clone();
        call.name = sq::ObjectName::from(vec![sq::Ident::with_quote('"', inner)]);
        if let sq::FunctionArguments::List(l) = &mut call.args {
            l.args = args
                .into_iter()
                .map(|e| sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(e)))
                .collect();
        }
        SqlExpr::Function(call)
    };
    let null = || SqlExpr::Value(sq::Value::Null.into());
    match (lower.as_str(), args.as_slice()) {
        ("list_has_any" | "array_has_any", [a, b]) => Some(case_when(
            vec![(binop(is_null(a), BinaryOperator::Or, is_null(b)), null())],
            marked(
                "array_has_any",
                vec![without_nulls(f, a), without_nulls(f, b)],
            ),
        )),
        ("list_has_all" | "array_has_all", [a, b]) => Some(case_when(
            vec![(binop(is_null(a), BinaryOperator::Or, is_null(b)), null())],
            marked("array_has_all", vec![a.clone(), without_nulls(f, b)]),
        )),
        ("list_intersect" | "array_intersect", [a, b]) => {
            let none = {
                // `a` with every element filtered out: an empty list of `a`'s type.
                let mut x = without_nulls(f, a);
                if let SqlExpr::Function(g) = &mut x
                    && let sq::FunctionArguments::List(gl) = &mut g.args
                    && let Some(sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(
                        SqlExpr::Lambda(lam),
                    ))) = gl.args.get_mut(1)
                {
                    *lam.body = SqlExpr::Value(sq::Value::Boolean(false).into());
                }
                x
            };
            Some(case_when(
                vec![(is_null(a), null()), (is_null(b), none)],
                without_nulls(f, &marked("array_intersect", vec![a.clone(), b.clone()])),
            ))
        }
        ("flatten", [a]) => Some(case_when(
            vec![(is_null(a), null())],
            marked("flatten", vec![without_nulls(f, a)]),
        )),
        _ => None,
    }
}

/// DuckDB's `if(c, a, b)`, which is `CASE WHEN c THEN a ELSE b END`.
fn if_as_case(f: &sq::Function) -> Option<SqlExpr> {
    let [sq::ObjectNamePart::Identifier(name)] = f.name.0.as_slice() else {
        return None;
    };
    let sq::FunctionArguments::List(l) = &f.args else {
        return None;
    };
    if !name.value.eq_ignore_ascii_case("if") || f.over.is_some() || f.filter.is_some() {
        return None;
    }
    let [c, a, b] = l.args.as_slice() else {
        return None;
    };
    let arg = |x: &sq::FunctionArg| match x {
        sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(e)) => Some(e.clone()),
        _ => None,
    };
    Some(SqlExpr::Case {
        case_token: sq::helpers::attached_token::AttachedToken::empty(),
        end_token: sq::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: vec![sq::CaseWhen {
            condition: arg(c)?,
            result: arg(a)?,
        }],
        else_result: Some(Box::new(arg(b)?)),
    })
}

/// DuckDB's LIKE has no escape character unless `ESCAPE` names one, which may be any one character;
/// Arrow's always takes `\`. The pattern is respelled for Arrow and the clause dropped.
fn like_pattern(
    pattern: &mut SqlExpr,
    escape: &mut Option<sq::ValueWithSpan>,
) -> std::result::Result<(), String> {
    let esc = match escape.as_ref().map(|v| &v.value) {
        None => None,
        Some(sq::Value::SingleQuotedString(s)) if s.chars().count() <= 1 => s.chars().next(),
        // Refused by the planner as DuckDB refuses it.
        Some(_) => return Ok(()),
    };
    let lit = |s: String| SqlExpr::Value(sq::Value::SingleQuotedString(s).into());
    if let SqlExpr::Value(v) = pattern
        && let sq::Value::SingleQuotedString(p) = &v.value
    {
        let mut out = String::with_capacity(p.len());
        let mut chars = p.chars();
        while let Some(c) = chars.next() {
            if Some(c) == esc {
                let Some(next) = chars.next() else {
                    return Err("Like pattern must not end with escape character!".into());
                };
                out.push('\\');
                out.push(next);
            } else if c == '\\' {
                out.push_str("\\\\");
            } else {
                out.push(c);
            }
        }
        *pattern = lit(out);
    } else {
        match esc {
            None => {
                let p = std::mem::replace(pattern, lit(String::new()));
                *pattern = call("replace", vec![p, lit("\\".into()), lit("\\\\".into())]);
            }
            Some('\\') => return Ok(()),
            Some(c) => {
                return Err(format!(
                    "LIKE ... ESCAPE '{c}' over a pattern that is not a literal is not supported here; ESCAPE '\\' is"
                ));
            }
        }
    }
    *escape = None;
    Ok(())
}

fn call(name: &str, args: Vec<SqlExpr>) -> SqlExpr {
    SqlExpr::Function(sq::Function {
        name: sq::ObjectName::from(vec![sq::Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: sq::FunctionArguments::None,
        args: sq::FunctionArguments::List(sq::FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|a| sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(a)))
                .collect(),
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn binop(l: SqlExpr, op: BinaryOperator, r: SqlExpr) -> SqlExpr {
    SqlExpr::BinaryOp {
        left: Box::new(l),
        op,
        right: Box::new(r),
    }
}

/// `(a1, a2) op (b1, b2)`, lexicographically.
fn tuple_cmp(a: &[SqlExpr], b: &[SqlExpr], op: &BinaryOperator) -> SqlExpr {
    use BinaryOperator::*;
    let strict = if matches!(op, Gt | GtEq) { Gt } else { Lt };
    if a.len() == 1 {
        return binop(a[0].clone(), op.clone(), b[0].clone());
    }
    let head = binop(a[0].clone(), strict, b[0].clone());
    let eq = binop(a[0].clone(), Eq, b[0].clone());
    let tail = tuple_cmp(&a[1..], &b[1..], op);
    binop(head, Or, SqlExpr::Nested(Box::new(binop(eq, And, tail))))
}

/// The elements of a written row, `(a, b)` or `row(a, b)`, of two or more.
fn row_elements(e: &SqlExpr) -> Option<Vec<SqlExpr>> {
    let v = match e {
        SqlExpr::Tuple(v) => v.clone(),
        SqlExpr::Function(f) if f.name.to_string().eq_ignore_ascii_case("row") => {
            let sq::FunctionArguments::List(l) = &f.args else {
                return None;
            };
            l.args
                .iter()
                .map(|a| match a {
                    sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(x)) => Some(x.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?
        }
        _ => return None,
    };
    (v.len() >= 2).then_some(v)
}

/// `a op b` for two rows of the same width: equality column by column, the others in order.
fn row_predicate(a: &[SqlExpr], op: &BinaryOperator, b: &[SqlExpr]) -> Option<SqlExpr> {
    use BinaryOperator::*;
    Some(match op {
        Eq | NotEq => {
            let eq = a
                .iter()
                .zip(b)
                .map(|(x, y)| binop(x.clone(), Eq, y.clone()))
                .reduce(|l, r| binop(l, And, r))?;
            if matches!(op, Eq) {
                eq
            } else {
                SqlExpr::UnaryOp {
                    op: sq::UnaryOperator::Not,
                    expr: Box::new(SqlExpr::Nested(Box::new(eq))),
                }
            }
        }
        Gt | Lt | GtEq | LtEq => tuple_cmp(a, b, op),
        _ => return None,
    })
}

/// The names `__bm_c1..` a subquery of as many columns as the row has is given, and the
/// comparison of the row with a row of those columns, for [`row_quantified`] and [`row_filter`].
fn row_comparison(
    left: &SqlExpr,
    op: &BinaryOperator,
    sub: &sq::Query,
) -> Option<(Vec<String>, SqlExpr)> {
    let a = row_elements(left)?;
    let sq::SetExpr::Select(sel) = sub.body.as_ref() else {
        return None;
    };
    let wild = |i: &sq::SelectItem| {
        matches!(
            i,
            sq::SelectItem::Wildcard(_) | sq::SelectItem::QualifiedWildcard(..)
        )
    };
    let counted = match sel.projection.as_slice() {
        [one] if wild(one) => true,
        items => items.len() == a.len() && !items.iter().any(wild),
    };
    if !counted {
        return None;
    }
    let cols: Vec<String> = (1..=a.len()).map(|i| format!("__bm_c{i}")).collect();
    let b: Vec<SqlExpr> = cols
        .iter()
        .map(|c| SqlExpr::Identifier(sq::Ident::new(c.as_str())))
        .collect();
    let p = row_predicate(&a, op, &b)?;
    Some((cols, p))
}

/// A row `IN`, `ANY` or `ALL` over a subquery that is a condition of its own in a `WHERE`, with the
/// row's columns on the left: `EXISTS` of the subquery's rows that compare true (ANY, IN), or
/// `NOT EXISTS` of those that do not compare true (ALL, NOT IN). Where only true keeps a row, that
/// is the three-valued answer, NULLs on either side included, and the planner makes it a semi or
/// anti join. The scalar subquery [`row_quantified`] makes reads the row's columns from outside,
/// which the physical planner cannot run.
fn row_filter(e: &mut SqlExpr) {
    match e {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            row_filter(left);
            row_filter(right);
        }
        SqlExpr::Nested(inner) => row_filter(inner),
        SqlExpr::InSubquery {
            expr,
            subquery,
            negated,
        } => {
            let op = if *negated {
                BinaryOperator::NotEq
            } else {
                BinaryOperator::Eq
            };
            if let Some(q) = row_exists(expr, &op, subquery, !*negated) {
                *e = q;
            }
        }
        SqlExpr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } => {
            if let SqlExpr::Subquery(sub) = right.as_ref()
                && let Some(q) = row_exists(left, compare_op, sub, true)
            {
                *e = q;
            }
        }
        SqlExpr::AllOp {
            left,
            compare_op,
            right,
        } => {
            if let SqlExpr::Subquery(sub) = right.as_ref()
                && let Some(q) = row_exists(left, compare_op, sub, false)
            {
                *e = q;
            }
        }
        _ => {}
    }
}

fn row_exists(left: &SqlExpr, op: &BinaryOperator, sub: &sq::Query, any: bool) -> Option<SqlExpr> {
    let (cols, p) = row_comparison(left, op, sub)?;
    let wrapped = if any {
        format!(
            "EXISTS (SELECT 1 FROM ({sub}) AS __bm_row({cols}) WHERE {p})",
            cols = cols.join(", ")
        )
    } else {
        format!(
            "NOT EXISTS (SELECT 1 FROM ({sub}) AS __bm_row({cols}) WHERE ({p}) IS NOT TRUE)",
            cols = cols.join(", ")
        )
    };
    let parse = |sql: &str| {
        sqlparser::parser::Parser::new(&Duck)
            .try_with_sql(sql)
            .ok()?
            .parse_expr()
            .ok()
    };
    // A subquery that reads the outer query's columns has them out of reach inside a derived
    // table, so where it only selects columns, the comparison goes into its own WHERE.
    if let Some(pushed) = pushed_into(left, op, sub, any) {
        return parse(&pushed);
    }
    parse(&wrapped)
}

/// `EXISTS (SELECT 1 FROM ... WHERE <its own> AND <row compares>)` for a subquery that is a plain
/// SELECT of columns, or the `NOT EXISTS` of the rows that do not compare true.
fn pushed_into(left: &SqlExpr, op: &BinaryOperator, sub: &sq::Query, any: bool) -> Option<String> {
    let a = row_elements(left)?;
    let sq::SetExpr::Select(sel) = sub.body.as_ref() else {
        return None;
    };
    let plain = sub.with.is_none()
        && sub.order_by.is_none()
        && sub.limit_clause.is_none()
        && sub.fetch.is_none()
        && sub.locks.is_empty()
        && sel.distinct.is_none()
        && sel.top.is_none()
        && sel.into.is_none()
        && sel.having.is_none()
        && sel.qualify.is_none()
        && sel.named_window.is_empty()
        && matches!(&sel.group_by, sq::GroupByExpr::Expressions(g, m) if g.is_empty() && m.is_empty());
    if !plain || sel.projection.len() != a.len() {
        return None;
    }
    // The row now sits inside the subquery's scope, where a bare name or a qualifier its FROM
    // also has would bind to the subquery's own column: only qualified outer names are safe.
    let inside: Vec<String> = sel
        .from
        .iter()
        .flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)))
        .map(|r| match r {
            sq::TableFactor::Table {
                alias: Some(al), ..
            }
            | sq::TableFactor::Derived {
                alias: Some(al), ..
            } => Some(al.name.value.to_lowercase()),
            sq::TableFactor::Table {
                name, alias: None, ..
            } => match name.0.last() {
                Some(sq::ObjectNamePart::Identifier(i)) => Some(i.value.to_lowercase()),
                _ => None,
            },
            _ => None,
        })
        .collect::<Option<_>>()?;
    let mut safe = true;
    for x in &a {
        let _ = sq::visit_expressions(x, |e: &SqlExpr| {
            match e {
                SqlExpr::Value(_) => {}
                SqlExpr::CompoundIdentifier(parts)
                    if parts.len() >= 2 && !inside.contains(&parts[0].value.to_lowercase()) => {}
                SqlExpr::BinaryOp { .. }
                | SqlExpr::Nested(_)
                | SqlExpr::Cast { .. }
                | SqlExpr::UnaryOp { .. } => {}
                _ => safe = false,
            }
            ControlFlow::<()>::Continue(())
        });
    }
    if !safe {
        return None;
    }
    // Columns and constants only: a call might be an aggregate, which the WHERE cannot hold.
    let b = sel
        .projection
        .iter()
        .map(|i| match i {
            sq::SelectItem::UnnamedExpr(x) | sq::SelectItem::ExprWithAlias { expr: x, .. }
                if matches!(
                    x,
                    SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_) | SqlExpr::Value(_)
                ) =>
            {
                Some(x.clone())
            }
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let p = row_predicate(&a, op, &b)?;
    let mut inner = sel.as_ref().clone();
    inner.projection = vec![sq::SelectItem::UnnamedExpr(SqlExpr::Value(
        sq::Value::Number("1".into(), false).into(),
    ))];
    let cond = sqlparser::parser::Parser::new(&Duck)
        .try_with_sql(&if any {
            format!("({p})")
        } else {
            format!("(({p}) IS NOT TRUE)")
        })
        .ok()?
        .parse_expr()
        .ok()?;
    inner.selection = Some(match inner.selection.take() {
        Some(w) => binop(SqlExpr::Nested(Box::new(w)), BinaryOperator::And, cond),
        None => cond,
    });
    Some(format!("{}EXISTS ({inner})", if any { "" } else { "NOT " }))
}

/// `(a, b) op ANY (subquery)` and `op ALL`, `IN` and `NOT IN` among them, over a subquery of as many
/// columns as the row has, as DuckDB answers them: the row compared with each of the subquery's
/// rows (equality column by column, the others in order), ANY true if any comparison is, ALL false
/// if any is, and otherwise NULL if any comparison is NULL. DataFusion takes the subquery for one
/// column and refuses it. A subquery whose columns cannot be counted here is left alone.
fn row_quantified(
    left: &SqlExpr,
    op: &BinaryOperator,
    sub: &sq::Query,
    any: bool,
    negated: bool,
) -> Option<SqlExpr> {
    let (cols, p) = row_comparison(left, op, sub)?;
    // A true comparison decides ANY, and a false one ALL.
    let (decisive, hit, miss) = if any {
        (format!("({p})"), "true", "false")
    } else {
        (format!("NOT ({p})"), "false", "true")
    };
    let sql = format!(
        "(SELECT CASE WHEN count(*) FILTER (WHERE {decisive}) > 0 THEN {hit} \
         WHEN count(*) FILTER (WHERE ({p}) IS NULL) > 0 THEN NULL ELSE {miss} END \
         FROM ({sub}) AS __bm_row({cols}))",
        cols = cols.join(", "),
    );
    let mut e = sqlparser::parser::Parser::new(&Duck)
        .try_with_sql(&sql)
        .ok()?
        .parse_expr()
        .ok()?;
    if negated {
        e = SqlExpr::UnaryOp {
            op: sq::UnaryOperator::Not,
            expr: Box::new(e),
        };
    }
    Some(SqlExpr::Nested(Box::new(e)))
}

/// A `NATURAL JOIN` whose sides have columns named alike but for case, refused: DuckDB joins on
/// them, as it compares names without case, where DataFusion's join matches names exactly and
/// would keep both. Sides whose columns the statement and the nest's tables do not tell are let be.
fn natural_join_case(
    body: &sq::SetExpr,
    known: &Known,
    ctes: &std::collections::HashSet<String>,
) -> Option<String> {
    match body {
        sq::SetExpr::SetOperation { left, right, .. } => {
            natural_join_case(left, known, ctes).or_else(|| natural_join_case(right, known, ctes))
        }
        sq::SetExpr::Select(s) => s
            .from
            .iter()
            .find_map(|t| natural_joins(t, known, ctes).err()),
        _ => None,
    }
}

/// The columns `t` provides, where they can be told, or the refusal of a NATURAL JOIN within it.
fn natural_joins(
    t: &sq::TableWithJoins,
    known: &Known,
    ctes: &std::collections::HashSet<String>,
) -> std::result::Result<Option<Vec<String>>, String> {
    let columns = |t: &sq::TableFactor| -> std::result::Result<Option<Vec<String>>, String> {
        let listed = |a: &Option<sq::TableAlias>| {
            a.as_ref()
                .filter(|a| !a.columns.is_empty())
                .map(|a| a.columns.iter().map(|c| c.name.value.clone()).collect())
        };
        Ok(match t {
            sq::TableFactor::Table { alias, .. } | sq::TableFactor::Derived { alias, .. }
                if listed(alias).is_some() =>
            {
                listed(alias)
            }
            sq::TableFactor::Table {
                name, args: None, ..
            } if name.0.len() == 1 => {
                let sq::ObjectNamePart::Identifier(n) = &name.0[0] else {
                    return Ok(None);
                };
                let n = n.value.to_lowercase();
                if ctes.contains(&n) {
                    None
                } else {
                    known.columns(&n)
                }
            }
            sq::TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } => natural_joins(table_with_joins, known, ctes)?,
            _ => None,
        })
    };
    let mut left = columns(&t.relation)?;
    for j in &t.joins {
        let right = columns(&j.relation)?;
        let natural = matches!(
            &j.join_operator,
            sq::JoinOperator::Join(c)
                | sq::JoinOperator::Inner(c)
                | sq::JoinOperator::Left(c)
                | sq::JoinOperator::LeftOuter(c)
                | sq::JoinOperator::Right(c)
                | sq::JoinOperator::RightOuter(c)
                | sq::JoinOperator::FullOuter(c)
                if matches!(c, sq::JoinConstraint::Natural)
        );
        if natural && let (Some(l), Some(r)) = (&left, &right) {
            for a in l {
                if let Some(b) = r.iter().find(|b| a.eq_ignore_ascii_case(b) && a != *b) {
                    return Err(format!(
                        "a NATURAL JOIN on columns named alike but for case ({a}, {b}) is not \
                         supported here; join with ON"
                    ));
                }
            }
        }
        left = match (left, right) {
            (Some(mut l), Some(r)) => {
                l.extend(r);
                Some(l)
            }
            _ => None,
        };
    }
    Ok(left)
}

fn case(when: Vec<(SqlExpr, SqlExpr)>, otherwise: SqlExpr) -> SqlExpr {
    use sqlparser::ast::helpers::attached_token::AttachedToken;
    SqlExpr::Case {
        case_token: AttachedToken::empty(),
        end_token: AttachedToken::empty(),
        operand: None,
        conditions: when
            .into_iter()
            .map(|(condition, result)| sq::CaseWhen { condition, result })
            .collect(),
        else_result: Some(Box::new(otherwise)),
    }
}

fn boolean(b: Option<bool>) -> SqlExpr {
    SqlExpr::Value(b.map_or(sq::Value::Null, sq::Value::Boolean).into())
}

fn is_null(e: &SqlExpr) -> SqlExpr {
    SqlExpr::IsNull(Box::new(e.clone()))
}

/// `NULL` or `[]`: what DuckDB's quantified comparisons and `list_contains` read as no elements.
fn no_elements(list: &SqlExpr) -> SqlExpr {
    binop(
        is_null(list),
        BinaryOperator::Or,
        binop(
            call("cardinality", vec![list.clone()]),
            BinaryOperator::Eq,
            SqlExpr::Value(sq::Value::Number("0".into(), false).into()),
        ),
    )
}

/// `x op ANY(list)` and `x op ALL(list)` as DuckDB answers them, as the comparison quantified over
/// `SELECT unnest(list)` (#419): a NULL list has no elements, so ANY is false and ALL true; an
/// element that decides the answer decides it whatever NULLs there are; otherwise a NULL `x` or
/// a NULL element makes it NULL. DataFusion's plan answered `4 = ANY([1, 2, 3, NULL])` false and
/// `1 = ANY(NULL)` NULL.
fn quantified(x: &SqlExpr, op: &BinaryOperator, list: &SqlExpr, any: bool) -> Option<SqlExpr> {
    use BinaryOperator::*;
    let min = || call("array_min", vec![list.clone()]);
    let max = || call("array_max", vec![list.clone()]);
    let has = || call("array_has", vec![list.clone(), x.clone()]);
    let not = |e: SqlExpr| SqlExpr::UnaryOp {
        op: sq::UnaryOperator::Not,
        expr: Box::new(SqlExpr::Nested(Box::new(e))),
    };
    let x = || x.clone();
    // For ANY, some non-NULL element makes the comparison true; for ALL, one makes it false.
    let decides = match (op, any) {
        (Eq, true) => has(),
        (NotEq, true) => binop(binop(min(), NotEq, x()), Or, binop(max(), NotEq, x())),
        (Gt, true) => binop(min(), Lt, x()),
        (GtEq, true) => binop(min(), LtEq, x()),
        (Lt, true) => binop(max(), Gt, x()),
        (LtEq, true) => binop(max(), GtEq, x()),
        (Eq, false) => not(binop(binop(min(), Eq, x()), And, binop(max(), Eq, x()))),
        (NotEq, false) => has(),
        (Gt, false) => not(binop(x(), Gt, max())),
        (GtEq, false) => not(binop(x(), GtEq, max())),
        (Lt, false) => not(binop(x(), Lt, min())),
        (LtEq, false) => not(binop(x(), LtEq, min())),
        _ => return None,
    };
    let has_null = SqlExpr::IsNotNull(Box::new(call(
        "array_position",
        vec![
            list.clone(),
            boolean(None),
            SqlExpr::Value(sq::Value::Number("1".into(), false).into()),
        ],
    )));
    Some(SqlExpr::Nested(Box::new(case(
        vec![
            (no_elements(list), boolean(Some(!any))),
            (is_null(&x()), boolean(None)),
            (
                call("coalesce", vec![decides, boolean(Some(false))]),
                boolean(Some(any)),
            ),
            (has_null, boolean(None)),
        ],
        boolean(Some(!any)),
    ))))
}

/// A written list of one element or more, none of them a NULL literal: where DataFusion's
/// `array_has` already answers as DuckDB does, and is left to the rules that read it as `IN`.
fn plain_list(e: &SqlExpr) -> bool {
    matches!(e, SqlExpr::Array(a) if !a.elem.is_empty()
        && !a.elem.iter().any(|x| matches!(x, SqlExpr::Value(v) if v.value == sq::Value::Null)))
}

/// `list_contains(list, x)` as DuckDB answers it (#419): NULL for a NULL list, false for an empty
/// one, NULL for a NULL `x`, and otherwise whether `x` is there, NULL elements aside.
fn list_contains(list: &SqlExpr, x: &SqlExpr) -> SqlExpr {
    SqlExpr::Nested(Box::new(case(
        vec![
            (is_null(list), boolean(None)),
            (no_elements(list), boolean(Some(false))),
            (is_null(x), boolean(None)),
        ],
        call(
            "coalesce",
            vec![
                call("array_has", vec![list.clone(), x.clone()]),
                boolean(Some(false)),
            ],
        ),
    )))
}

/// `INTERVAL '...'` as DuckDB reads it (#419). Without a unit it is DuckDB's cast of the text, which
/// `DuckSemantics` makes [`super::intervals::parse`]; the cast is returned to replace it. With a
/// unit above a millisecond, DuckDB takes the number's whole part (`INTERVAL '1.5' HOUR` is an
/// hour), and a millennium, which DataFusion does not know, is a thousand years.
fn duck_interval(iv: &mut sq::Interval) -> Option<SqlExpr> {
    use sq::DateTimeField as F;
    if iv.last_field.is_some()
        || iv.leading_precision.is_some()
        || iv.fractional_seconds_precision.is_some()
    {
        return None;
    }
    let SqlExpr::Value(v) = iv.value.as_mut() else {
        return None;
    };
    let Some(field) = iv.leading_field.as_ref() else {
        return matches!(v.value, sq::Value::SingleQuotedString(_)).then(|| SqlExpr::Cast {
            kind: sq::CastKind::Cast,
            expr: iv.value.clone(),
            data_type: SqlType::Interval {
                fields: None,
                precision: None,
            },
            array: false,
            format: None,
        });
    };
    let keeps_fraction = matches!(
        field,
        F::Second | F::Seconds | F::Millisecond | F::Milliseconds
    );
    let millennia = matches!(field, F::Millennium | F::Millenium);
    if let sq::Value::SingleQuotedString(s) = &mut v.value
        && !keeps_fraction
    {
        let t = s.trim();
        let (neg, digits) = t.strip_prefix('-').map_or((false, t), |d| (true, d));
        if let Some((int, frac)) = digits.split_once('.')
            && !(int.is_empty() && frac.is_empty())
            && int.bytes().chain(frac.bytes()).all(|c| c.is_ascii_digit())
        {
            let int = if int.is_empty() { "0" } else { int };
            *s = format!("{}{int}", if neg { "-" } else { "" });
        }
    }
    if millennia {
        let n = match &mut v.value {
            sq::Value::SingleQuotedString(s) | sq::Value::Number(s, _) => s,
            _ => return None,
        };
        if let Some(years) = n
            .trim()
            .parse::<i64>()
            .ok()
            .and_then(|n| n.checked_mul(1000))
        {
            *n = years.to_string();
            iv.leading_field = Some(F::Year);
        }
    }
    None
}

/// What DuckDB raises for a type it does not take, as it words it (#419): a FLOAT's bits outside 1
/// to 53, a DECIMAL of no digits, `INTEGER(n)` (a syntax error to DuckDB) and a STRUCT that names
/// a field twice. DataFusion planned each of them. A DECIMAL past 38 digits is not among them: it
/// is this engine's, to 76 (#349).
fn type_error(t: &SqlType) -> Option<String> {
    match t {
        SqlType::Array(
            sq::ArrayElemTypeDef::AngleBracket(e)
            | sq::ArrayElemTypeDef::SquareBracket(e, _)
            | sq::ArrayElemTypeDef::Parenthesis(e),
        ) => type_error(e),
        SqlType::Map(k, v) => type_error(k).or_else(|| type_error(v)),
        SqlType::Struct(fields, _) => {
            let mut seen = std::collections::HashSet::new();
            for f in fields {
                if let Some(n) = &f.field_name
                    && !seen.insert(n.value.to_lowercase())
                {
                    return Some(format!(
                        "Binder Error: Duplicate struct entry name \"{}\"",
                        n.value
                    ));
                }
            }
            fields.iter().find_map(|f| type_error(&f.field_type))
        }
        SqlType::Float(ExactNumberInfo::Precision(0)) => {
            Some("Binder Error: precision for type float must be at least 1 bit".into())
        }
        SqlType::Float(ExactNumberInfo::Precision(p)) if *p > 53 => {
            Some("Binder Error: precision for type float must be less than 54 bits".into())
        }
        SqlType::Decimal(_) | SqlType::Numeric(_) | SqlType::Dec(_) => decimal_error(t),
        SqlType::Timestamp(Some(_), sq::TimezoneInfo::WithTimeZone | sq::TimezoneInfo::Tz) => {
            Some("Parser Error: TIMESTAMP WITH TIME ZONE does not take a precision".into())
        }
        SqlType::Int(Some(_)) | SqlType::Integer(Some(_)) => {
            Some("Parser Error: syntax error at or near \"(\"".into())
        }
        _ => None,
    }
}

/// A written DECIMAL's width and scale outside what this engine holds, as DuckDB words it: width 1
/// to 76 (DuckDB stops at 38, #349) and scale 0 to the width (#476). DataFusion narrows the width to
/// a `u8` and the scale to an `i8` before it checks either, so `DECIMAL(10,255)` became scale -1
/// and `DECIMAL(266,2)` became `DECIMAL(10,2)`; checked here on the numbers as written.
pub(super) fn decimal_error(t: &SqlType) -> Option<String> {
    let (SqlType::Decimal(info) | SqlType::Numeric(info) | SqlType::Dec(info)) = t else {
        return None;
    };
    let (width, scale) = match *info {
        ExactNumberInfo::None => return None,
        ExactNumberInfo::Precision(p) => (p, 0),
        ExactNumberInfo::PrecisionAndScale(p, s) => (p, s),
    };
    if width == 0 {
        // DuckDB's words, though widths past 38 are taken here.
        return Some("Binder Error: DECIMAL type width must be between 1 and 38".into());
    }
    if width > u64::from(arrow::datatypes::DECIMAL256_MAX_PRECISION) {
        return Some(format!(
            "Binder Error: DECIMAL type width must be between 1 and {}",
            arrow::datatypes::DECIMAL256_MAX_PRECISION
        ));
    }
    if scale < 0 {
        return Some("Binder Error: DECIMAL type scale cannot be negative".into());
    }
    if scale.unsigned_abs() > width {
        return Some("Binder Error: DECIMAL type scale cannot be greater than width".into());
    }
    None
}

/// Expressions DuckDB's binder refuses and DataFusion answered (#419): `UNNEST(UNNEST(x))`, a
/// `{...}` that names a key twice (in any case), and `MAP(k, v)` of two scalar literals.
fn binder_error(e: &SqlExpr) -> Option<String> {
    match e {
        SqlExpr::Dictionary(fields) => {
            let mut seen = std::collections::HashSet::new();
            fields.iter().find_map(|f| {
                (!seen.insert(f.key.value.to_lowercase())).then(|| {
                    format!(
                        "Binder Error: Duplicate named argument \"{}\" in function call to \
                         \"struct_pack\"",
                        f.key.value
                    )
                })
            })
        }
        SqlExpr::Function(f) => {
            if is_unnest(e).is_some() && sole_arg(f).and_then(is_unnest).is_some() {
                return Some("Binder Error: Nested UNNEST calls are not supported".into());
            }
            let scalar = |a: &sq::FunctionArg| {
                matches!(
                    a,
                    sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(SqlExpr::Value(v)))
                        if matches!(v.value, sq::Value::Number(..) | sq::Value::SingleQuotedString(_))
                )
            };
            // DuckDB's `count` takes one argument or none; DataFusion's counted the rows where
            // every one of several was set (test/sql/aggregate/aggregates/
            // test_incorrect_aggregate.test:5), and took `COUNT(DISTINCT *)` (test_count.test:49).
            if f.name.0.len() == 1
                && f.name.to_string().eq_ignore_ascii_case("count")
                && let sq::FunctionArguments::List(l) = &f.args
            {
                if l.args.len() > 1 {
                    return Some(format!(
                        "Binder Error: No function matches the given name and argument types \
                         'count' with {} arguments",
                        l.args.len()
                    ));
                }
                if l.duplicate_treatment == Some(sq::DuplicateTreatment::Distinct)
                    && matches!(
                        l.args.as_slice(),
                        [sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Wildcard)]
                    )
                {
                    return Some(
                        "Binder Error: STAR expression is only allowed as the root element of an \
                         expression. Use COLUMNS(*) instead."
                            .into(),
                    );
                }
            }
            if f.name.to_string().eq_ignore_ascii_case("map")
                && let sq::FunctionArguments::List(l) = &f.args
                && l.args.len() == 2
                && l.args.iter().all(scalar)
            {
                return Some(
                    "Binder Error: No function matches the given name and argument types 'map'"
                        .into(),
                );
            }
            None
        }
        _ => None,
    }
}

fn is_unnest(e: &SqlExpr) -> Option<&sq::Function> {
    match e {
        SqlExpr::Function(f)
            if matches!(
                f.name.to_string().to_ascii_lowercase().as_str(),
                "unnest" | "unlist"
            ) =>
        {
            Some(f)
        }
        _ => None,
    }
}

fn sole_arg(f: &sq::Function) -> Option<&SqlExpr> {
    match &f.args {
        sq::FunctionArguments::List(l) => match l.args.as_slice() {
            [sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(a))] => Some(a),
            _ => None,
        },
        _ => None,
    }
}

/// DuckDB's `string_agg(x, NULL)` is NULL: a NULL separator makes every value NULL. DataFusion
/// joined the values with none (test/sql/aggregate/aggregates/test_aggregate_types_scalar.test:132).
fn null_separator(f: &mut sq::Function) {
    let name = f.name.to_string().to_ascii_lowercase();
    if !matches!(name.as_str(), "string_agg" | "group_concat" | "listagg") {
        return;
    }
    let sq::FunctionArguments::List(l) = &mut f.args else {
        return;
    };
    if let [
        sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(x)),
        sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(SqlExpr::Value(sep))),
    ] = l.args.as_mut_slice()
        && matches!(sep.value, sq::Value::Null)
    {
        *x = SqlExpr::Cast {
            kind: sq::CastKind::Cast,
            expr: Box::new(SqlExpr::Value(sq::Value::Null.into())),
            data_type: SqlType::Varchar(None),
            array: false,
            format: None,
        };
    }
}

/// DuckDB names the parameter of `avg` and `sum`, `avg(x := v)` and `sum(arg := v)`; DataFusion's
/// aggregates take no names, so the name is dropped (#421,
/// test/sql/aggregate/aggregates/test_decimal_aggregate_named_argument.test:5).
fn parameter_names(f: &mut sq::Function) {
    // DuckDB's fraction of `percentile_cont(quantile := 0.5) WITHIN GROUP (...)` is DataFusion's
    // `percentile`.
    if f.name.to_string().eq_ignore_ascii_case("percentile_cont")
        && let sq::FunctionArguments::List(l) = &mut f.args
    {
        for a in &mut l.args {
            if let sq::FunctionArg::Named { name, .. } = a
                && name.quote_style.is_none()
                && name.value.eq_ignore_ascii_case("quantile")
            {
                name.value = "percentile".into();
            }
        }
        return;
    }
    let param = match f.name.to_string().to_ascii_lowercase().as_str() {
        "avg" => "x",
        "sum" => "arg",
        _ => return,
    };
    let sq::FunctionArguments::List(l) = &mut f.args else {
        return;
    };
    if let [a] = l.args.as_mut_slice()
        && let sq::FunctionArg::Named {
            name,
            arg,
            operator: sq::FunctionArgOperator::Assignment,
        } = a
        && name.quote_style.is_none()
        && name.value.eq_ignore_ascii_case(param)
    {
        *a = sq::FunctionArg::Unnamed(arg.clone());
    }
}

/// A select item that [`null_separator`] rewrites keeps its name, which two such items would
/// otherwise share.
fn name_null_separators(s: &mut sq::Select) {
    for item in &mut s.projection {
        if let sq::SelectItem::UnnamedExpr(e @ SqlExpr::Function(_)) = item
            && let SqlExpr::Function(f) = &*e
        {
            let mut g = f.clone();
            null_separator(&mut g);
            if g != *f {
                let alias = sq::Ident::with_quote('"', e.to_string());
                *item = sq::SelectItem::ExprWithAlias {
                    expr: e.clone(),
                    alias,
                };
            }
        }
    }
}

/// A `DISTINCT ON` key that is an integer is DuckDB's select item at that position, and one that
/// is another literal its binder error; DataFusion read either as a constant, one row
/// (test/sql/aggregate/distinct/test_distinct_on.test:127, 133). `Err((binder, why))`.
fn distinct_on(s: &mut sq::Select) -> std::result::Result<(), (bool, String)> {
    let Some(sq::Distinct::On(keys)) = &mut s.distinct else {
        return Ok(());
    };
    for k in keys.iter_mut() {
        if non_integer_literal(k, true) {
            return Err((
                true,
                "Binder Error: DISTINCT ON non-integer literal has no effect.".into(),
            ));
        }
        let SqlExpr::Value(v) = k else { continue };
        let sq::Value::Number(n, _) = &v.value else {
            continue;
        };
        let Ok(n) = n.parse::<i64>() else { continue };
        let items: Option<Vec<&SqlExpr>> =
            s.projection
                .iter()
                .map(|i| match i {
                    sq::SelectItem::UnnamedExpr(e)
                    | sq::SelectItem::ExprWithAlias { expr: e, .. } => Some(e),
                    _ => None,
                })
                .collect();
        let Some(items) = items else {
            return Err((
                false,
                "DISTINCT ON a select item's position, over a *, is not supported here".into(),
            ));
        };
        match usize::try_from(n)
            .ok()
            .and_then(|i| items.get(i.checked_sub(1)?))
        {
            Some(e) => *k = (*e).clone(),
            None => {
                return Err((
                    true,
                    format!(
                        "Binder Error: ORDER term out of range - should be between 1 and {}",
                        items.len()
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// DuckDB's `DISTINCT ON (k) ... ORDER BY o` keeps, for each `k`, the first row by `o`, in any
/// order of keys; DataFusion takes only an `ORDER BY` that starts with `k` (#421,
/// test/sql/aggregate/distinct/distinct_on_order_by.test:24). Where it does not, the `DISTINCT ON`
/// is written as `QUALIFY row_number() OVER (PARTITION BY k ORDER BY o) = 1`, which leaves the
/// select list as it is. A position or a select item's alias in `o` is the item's expression, as
/// the window reads neither. Not where the query has a `QUALIFY` of its own, which DuckDB applies
/// first.
fn distinct_on_order(q: &mut sq::Query) -> std::result::Result<(), (bool, String)> {
    let sq::SetExpr::Select(s) = q.body.as_mut() else {
        return Ok(());
    };
    if !matches!(s.distinct, Some(sq::Distinct::On(_))) || s.qualify.is_some() {
        return Ok(());
    }
    let Some(sq::OrderBy {
        kind: sq::OrderByKind::Expressions(order),
        ..
    }) = &q.order_by
    else {
        return Ok(());
    };
    distinct_on(s)?;
    let items: Option<Vec<(Option<&sq::Ident>, &SqlExpr)>> = s
        .projection
        .iter()
        .map(|i| match i {
            sq::SelectItem::UnnamedExpr(e) => Some((None, e)),
            sq::SelectItem::ExprWithAlias { expr, alias } => Some((Some(alias), expr)),
            _ => None,
        })
        .collect();
    let mut resolved = Vec::with_capacity(order.len());
    for o in order {
        let expr = match (&o.expr, &items) {
            (SqlExpr::Value(v), _) if matches!(v.value, sq::Value::Number(..)) => {
                let sq::Value::Number(n, _) = &v.value else {
                    unreachable!()
                };
                // A position needs the items; out of range, DataFusion's own error stands.
                let Some(items) = &items else { return Ok(()) };
                match n
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| items.get(i.checked_sub(1)?))
                {
                    Some((_, e)) => (*e).clone(),
                    None => return Ok(()),
                }
            }
            (SqlExpr::Identifier(id), Some(items)) => items
                .iter()
                .find(|(a, _)| a.is_some_and(|a| a.value.eq_ignore_ascii_case(&id.value)))
                .map_or_else(|| o.expr.clone(), |(_, e)| (*e).clone()),
            (e, _) => e.clone(),
        };
        resolved.push(sq::OrderByExpr {
            expr,
            options: o.options,
            with_fill: None,
        });
    }
    let Some(sq::Distinct::On(keys)) = &s.distinct else {
        return Ok(());
    };
    if keys.iter().zip(&resolved).all(|(k, o)| *k == o.expr) {
        return Ok(());
    }
    let window = SqlExpr::Function(sq::Function {
        name: sq::ObjectName::from(vec![sq::Ident::new("row_number")]),
        uses_odbc_syntax: false,
        parameters: sq::FunctionArguments::None,
        args: sq::FunctionArguments::List(sq::FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![],
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: Some(sq::WindowType::WindowSpec(sq::WindowSpec {
            window_name: None,
            partition_by: keys.clone(),
            order_by: resolved,
            window_frame: None,
        })),
        within_group: vec![],
    });
    s.qualify = Some(binop(
        window,
        BinaryOperator::Eq,
        SqlExpr::Value(sq::Value::Number("1".into(), false).into()),
    ));
    s.distinct = None;
    Ok(())
}

/// DuckDB's `f(x) EXPORT_STATE` answers the aggregate's state, not its value; sqlparser reads the
/// keyword as the column's alias, and the value was answered (#421,
/// test/sql/aggregate/aggregate_state_export/ordered_aggregate_export_state.test:48). Where the
/// state DuckDB exports is the value (`count`, `min`, `max`, `bool_and`, `bool_or`, and `list` in
/// the order rows came), the value is the answer; any other is refused, and over DISTINCT it is
/// DuckDB's binder error. `Err((binder, why))`.
fn export_state(s: &sq::Select) -> std::result::Result<(), (bool, String)> {
    for item in &s.projection {
        let sq::SelectItem::ExprWithAlias {
            expr: SqlExpr::Function(f),
            alias,
        } = item
        else {
            continue;
        };
        if alias.quote_style.is_some() || !alias.value.eq_ignore_ascii_case("export_state") {
            continue;
        }
        let (distinct, ordered) = match &f.args {
            sq::FunctionArguments::List(l) => (
                l.duplicate_treatment == Some(sq::DuplicateTreatment::Distinct),
                l.clauses
                    .iter()
                    .any(|c| matches!(c, sq::FunctionArgumentClause::OrderBy(_))),
            ),
            _ => (false, false),
        };
        if distinct {
            return Err((
                true,
                "Binder Error: EXPORT_STATE is not supported for DISTINCT aggregates".into(),
            ));
        }
        let name = f.name.to_string().to_ascii_lowercase();
        let value = matches!(
            name.as_str(),
            "count" | "min" | "max" | "bool_and" | "bool_or" | "list" | "array_agg"
        );
        if !value || ordered || f.over.is_some() || !f.within_group.is_empty() {
            return Err((
                false,
                format!("{}(...) EXPORT_STATE is not supported here", f.name),
            ));
        }
    }
    Ok(())
}

/// DuckDB's binder errors for UNNEST in a GROUP BY (#419): `GROUP BY ALL` over a select item that
/// is an UNNEST would group on it, and an UNNEST of a struct cannot be grouped on at all. Only
/// what the text shows to be a struct (a `{...}` literal) is caught.
fn unnest_grouping(b: &sq::SetExpr) -> Option<String> {
    match b {
        sq::SetExpr::Select(s) => match &s.group_by {
            sq::GroupByExpr::All(_) => {
                let grouped = s.projection.iter().any(|i| match i {
                    sq::SelectItem::UnnamedExpr(e)
                    | sq::SelectItem::ExprWithAlias { expr: e, .. } => is_unnest(e).is_some(),
                    _ => false,
                });
                grouped
                    .then(|| "Binder Error: Cannot group on an UNNEST or UNLIST clause".to_string())
            }
            sq::GroupByExpr::Expressions(v, _) => {
                struct StructUnnest(bool);
                impl sq::Visitor for StructUnnest {
                    type Break = ();
                    fn pre_visit_expr(&mut self, e: &SqlExpr) -> ControlFlow<()> {
                        if let Some(f) = is_unnest(e)
                            && matches!(sole_arg(f), Some(SqlExpr::Dictionary(_)))
                        {
                            self.0 = true;
                            return ControlFlow::Break(());
                        }
                        ControlFlow::Continue(())
                    }
                }
                let mut found = StructUnnest(false);
                for e in v {
                    let _ = crate::walk::walk(e, &mut found);
                }
                found.0.then(|| {
                    "Binder Error: UNNEST of struct cannot be used in GROUP BY clause".to_string()
                })
            }
        },
        sq::SetExpr::SetOperation { left, right, .. } => {
            unnest_grouping(left).or_else(|| unnest_grouping(right))
        }
        _ => None,
    }
}

/// A parenthesized list of columns next to a ROLLUP, CUBE or GROUPING SETS in a `GROUP BY`:
/// DuckDB reads `GROUP BY GROUPING SETS (a, b), (a, c)` as the product of two grouping items, each
/// of its columns a key, and DataFusion plans `(a, c)` as one struct key, so the sets came out with
/// other columns NULL. Refused.
fn tuple_beside_grouping_sets(b: &sq::SetExpr) -> Option<String> {
    match b {
        sq::SetExpr::Select(s) => {
            let sq::GroupByExpr::Expressions(v, _) = &s.group_by else {
                return None;
            };
            let sets = v.iter().any(|e| {
                matches!(
                    e,
                    SqlExpr::GroupingSets(_) | SqlExpr::Cube(_) | SqlExpr::Rollup(_)
                )
            });
            let tuple = v
                .iter()
                .any(|e| matches!(e, SqlExpr::Tuple(t) if t.len() > 1));
            (sets && tuple).then(|| {
                "a parenthesized list of columns beside ROLLUP, CUBE or GROUPING SETS in GROUP BY \
                 is not supported; write the sets out in one GROUPING SETS"
                    .to_string()
            })
        }
        sq::SetExpr::SetOperation { left, right, .. } => {
            tuple_beside_grouping_sets(left).or_else(|| tuple_beside_grouping_sets(right))
        }
        _ => None,
    }
}

/// DuckDB's binder errors for a window in a `GROUP BY ALL` (#421,
/// test/sql/aggregate/group/group_by_all_window.test:31): a select item with a window that takes a
/// column itself, as an argument or a `PARTITION BY` or `ORDER BY` key, is grouped on, which DuckDB
/// refuses; DataFusion grouped on what it could and answered. Only a bare column counts, so an
/// aggregate this does not know by name is not mistaken for one.
fn window_grouping(b: &sq::SetExpr) -> Option<String> {
    let s = match b {
        sq::SetExpr::Select(s) => s,
        sq::SetExpr::SetOperation { left, right, .. } => {
            return window_grouping(left).or_else(|| window_grouping(right));
        }
        _ => return None,
    };
    if !matches!(s.group_by, sq::GroupByExpr::All(_)) {
        return None;
    }
    let bare = |e: &SqlExpr| matches!(e, SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_));
    struct Windows {
        grouped: bool,
        aggregate: bool,
    }
    impl sq::Visitor for Windows {
        type Break = ();
        fn pre_visit_query(&mut self, _: &sq::Query) -> ControlFlow<()> {
            ControlFlow::Break(())
        }
        fn pre_visit_expr(&mut self, e: &SqlExpr) -> ControlFlow<()> {
            let SqlExpr::Function(f) = e else {
                return ControlFlow::Continue(());
            };
            let bare =
                |e: &SqlExpr| matches!(e, SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_));
            match &f.over {
                Some(sq::WindowType::WindowSpec(w)) => {
                    let args = match &f.args {
                        sq::FunctionArguments::List(l) => l.args.as_slice(),
                        _ => &[],
                    };
                    let arg = args.iter().any(|a| {
                        matches!(a, sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(e)) if bare(e))
                    });
                    if arg
                        || w.partition_by.iter().any(bare)
                        || w.order_by.iter().any(|o| bare(&o.expr))
                    {
                        self.grouped = true;
                    }
                }
                Some(_) => {}
                None => {
                    let name = f.name.to_string().to_ascii_lowercase();
                    if super::subqueries::AGGREGATES.contains(&name.as_str()) {
                        self.aggregate = true;
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    for item in &s.projection {
        let (sq::SelectItem::UnnamedExpr(e) | sq::SelectItem::ExprWithAlias { expr: e, .. }) = item
        else {
            continue;
        };
        if bare(e) {
            continue;
        }
        let mut w = Windows {
            grouped: false,
            aggregate: false,
        };
        let _ = crate::walk::walk(e, &mut w);
        if w.grouped {
            return Some(if w.aggregate {
                "Binder Error: Cannot mix aggregates with non-aggregated columns!".into()
            } else {
                "Binder Error: Cannot group on a window clause".into()
            });
        }
    }
    None
}

/// DuckDB's type names DataFusion does not plan, renamed in place, within a list, struct or map as
/// at the top; `Some` is a refusal.
fn retype(t: &mut SqlType) -> Option<String> {
    match t {
        SqlType::Array(
            sq::ArrayElemTypeDef::AngleBracket(e)
            | sq::ArrayElemTypeDef::SquareBracket(e, _)
            | sq::ArrayElemTypeDef::Parenthesis(e),
        ) => return retype(e),
        SqlType::Struct(fields, _) => {
            return fields.iter_mut().find_map(|f| retype(&mut f.field_type));
        }
        SqlType::Map(k, v) => return retype(k).or_else(|| retype(v)),
        _ => {}
    }
    *t = match t {
        // A bare DECIMAL is DECIMAL(18,3) in DuckDB; DataFusion's is DECIMAL(38,10).
        SqlType::Decimal(ExactNumberInfo::None)
        | SqlType::Numeric(ExactNumberInfo::None)
        | SqlType::Dec(ExactNumberInfo::None) => {
            SqlType::Decimal(ExactNumberInfo::PrecisionAndScale(18, 3))
        }
        SqlType::HugeInt => SqlType::Decimal(ExactNumberInfo::PrecisionAndScale(38, 0)),
        // DuckDB's BLOB is DataFusion's BYTEA.
        SqlType::Blob(None) => SqlType::Bytea,
        // `FLOAT(p)` is FLOAT to 24 bits and DOUBLE from 25 to 53; DataFusion's is always FLOAT.
        SqlType::Float(ExactNumberInfo::Precision(p)) if *p > 24 => {
            SqlType::Double(ExactNumberInfo::None)
        }
        SqlType::UBigInt => SqlType::BigIntUnsigned(None),
        SqlType::UTinyInt => SqlType::TinyIntUnsigned(None),
        SqlType::USmallInt => SqlType::SmallIntUnsigned(None),
        // DuckDB's TIMESTAMP is microseconds; DataFusion's, unqualified, is nanoseconds.
        SqlType::Timestamp(
            None,
            tz @ (sq::TimezoneInfo::None | sq::TimezoneInfo::WithoutTimeZone),
        ) => SqlType::Timestamp(Some(6), *tz),
        SqlType::Datetime(None) => SqlType::Timestamp(Some(6), sq::TimezoneInfo::None),
        // `UINTEGER` and DuckDB's other unsigned spellings reach here as custom type names.
        SqlType::Custom(name, args) if args.is_empty() => {
            match name.to_string().to_ascii_uppercase().as_str() {
                "UINTEGER" | "UINT" | "UINT32" => SqlType::IntUnsigned(None),
                "UINT8" => SqlType::TinyIntUnsigned(None),
                "UINT16" => SqlType::SmallIntUnsigned(None),
                "UINT64" => SqlType::BigIntUnsigned(None),
                // Arbitrary precision in DuckDB; the nest's amounts stop at 38 digits, as
                // `HUGEINT` does here, and the checked arithmetic refuses past it.
                "BIGNUM" | "VARINT" => SqlType::Decimal(ExactNumberInfo::PrecisionAndScale(38, 0)),
                _ => return None,
            }
        }
        SqlType::UHugeInt => {
            return Some(
                "UHUGEINT has no exact home here: DECIMAL(38,0) stops short of 2^128".into(),
            );
        }
        _ => return None,
    };
    None
}

impl VisitorMut for Rewriter {
    type Break = ();

    fn post_visit_expr(&mut self, e: &mut SqlExpr) -> ControlFlow<()> {
        if let SqlExpr::Lambda(l) = e {
            self.lambda.truncate(self.lambda.len() - l.params.len());
        }
        if let SqlExpr::Function(f) = e
            && f.over.is_some()
            && f.name.to_string().eq_ignore_ascii_case("bit_xor")
        {
            // Over a frame with no value DuckDB's bit_xor is NULL; DataFusion's is 0.
            let mut count = f.clone();
            count.name = sq::ObjectName::from(vec![sq::Ident::new("count")]);
            count.filter = f.filter.clone();
            let some = binop(
                SqlExpr::Function(count),
                BinaryOperator::Gt,
                SqlExpr::Value(sq::Value::Number("0".into(), false).into()),
            );
            *e = SqlExpr::Case {
                case_token: sq::helpers::attached_token::AttachedToken::empty(),
                end_token: sq::helpers::attached_token::AttachedToken::empty(),
                operand: None,
                conditions: vec![sq::CaseWhen {
                    condition: some,
                    result: e.clone(),
                }],
                else_result: None,
            };
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, q: &mut sq::Query) -> ControlFlow<()> {
        self.counts.leave_query();
        super::subqueries::distinct_aggregate_names(q);
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, s: &mut sq::Select) -> ControlFlow<()> {
        self.counts.enter_select(s);
        if let Some(w) = s.selection.as_mut() {
            row_filter(w);
        }
        match super::namedwindow::scope(s) {
            Ok(scope) => self.windows.push(scope),
            Err(why) => {
                self.binder = Some(why);
                return ControlFlow::Break(());
            }
        }
        name_null_separators(s);
        match export_state(s).and_then(|()| distinct_on(s)) {
            Ok(()) => {}
            Err((true, why)) => {
                self.binder = Some(why);
                return ControlFlow::Break(());
            }
            Err((false, why)) => {
                self.refused = Some(why);
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _: &mut sq::Select) -> ControlFlow<()> {
        self.counts.leave_select();
        self.windows.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, t: &mut sq::TableFactor) -> ControlFlow<()> {
        let pivot = match t {
            sq::TableFactor::Pivot { .. } => true,
            sq::TableFactor::Unpivot { .. } => false,
            _ => return ControlFlow::Continue(()),
        };
        self.refused = Some(pivot_refusal(pivot));
        ControlFlow::Break(())
    }

    fn pre_visit_query(&mut self, q: &mut sq::Query) -> ControlFlow<()> {
        if let Err(why) = self.counts.enter_query(q) {
            self.refused = Some(why);
            return ControlFlow::Break(());
        }
        if let Some(why) = unnest_grouping(&q.body).or_else(|| window_grouping(&q.body)) {
            self.binder = Some(why);
            return ControlFlow::Break(());
        }
        if let Some(why) = tuple_beside_grouping_sets(&q.body) {
            self.refused = Some(why);
            return ControlFlow::Break(());
        }
        if let Err(why) = super::subqueries::predicates_as_counts(q, &self.known, &self.ctes) {
            self.refused = Some(why);
            return ControlFlow::Break(());
        }
        if let Some(why) = natural_join_case(&q.body, &self.known, &self.ctes) {
            self.refused = Some(why);
            return ControlFlow::Break(());
        }
        let scope = super::usingjoins::Scope::of(q, &self.known, &self.ctes);
        match super::usingjoins::rewrite_query(q, &scope) {
            Ok(()) => {}
            Err(super::usingjoins::Failed::Refused(why)) => {
                self.refused = Some(why);
                return ControlFlow::Break(());
            }
            Err(super::usingjoins::Failed::Binder(why)) => {
                self.binder = Some(why);
                return ControlFlow::Break(());
            }
        }
        for cte in q.with.iter().flat_map(|w| &w.cte_tables) {
            let cols = &cte.alias.columns;
            let mut seen = std::collections::HashSet::new();
            if !cols
                .iter()
                .all(|c| seen.insert(c.name.value.to_lowercase()))
            {
                let list: Vec<&str> = cols.iter().map(|c| c.name.value.as_str()).collect();
                self.refused = Some(format!(
                    "a CTE column list that repeats a name, {}({}), is not supported here",
                    cte.alias.name.value,
                    list.join(", ")
                ));
                return ControlFlow::Break(());
            }
        }
        // DuckDB rounds a fractional `LIMIT` half away from zero.
        if let Some(sq::LimitClause::LimitOffset {
            limit: Some(SqlExpr::Value(v)),
            ..
        }) = q.limit_clause.as_mut()
            && let sq::Value::Number(n, _) = &v.value
            && let Some(rounded) = n
                .contains(['.', 'e', 'E'])
                .then(|| n.parse::<f64>().ok())
                .flatten()
        {
            v.value = sq::Value::Number(format!("{}", rounded.round() as u64), false);
        }
        match distinct_on_order(q) {
            Ok(()) => {}
            Err((true, why)) => {
                self.binder = Some(why);
                return ControlFlow::Break(());
            }
            Err((false, why)) => {
                self.refused = Some(why);
                return ControlFlow::Break(());
            }
        }
        // DataFusion takes `ORDER BY ALL` only over bare columns; DuckDB orders by every output
        // column left to right, which is `ORDER BY 1, ..., n`.
        let width = output_width(&q.body);
        if let (Some(o), Some(n)) = (q.order_by.as_mut(), width)
            && let sq::OrderByKind::All(options) = &o.kind
        {
            let options = *options;
            o.kind = sq::OrderByKind::Expressions(
                (1..=n)
                    .map(|i| sq::OrderByExpr {
                        expr: SqlExpr::Value(sq::Value::Number(i.to_string(), false).into()),
                        options,
                        with_fill: None,
                    })
                    .collect(),
            );
        }
        match q.order_by.as_mut().map(|o| &mut o.kind) {
            Some(sq::OrderByKind::Expressions(v)) => {
                if v.iter().any(|o| non_integer_literal(&o.expr, true)) {
                    self.refused =
                        Some("Binder Error: ORDER BY non-integer literal has no effect.".into());
                    return ControlFlow::Break(());
                }
                nulls_last(v)
            }
            Some(sq::OrderByKind::All(o)) => {
                o.nulls_first.get_or_insert(false);
            }
            None => {}
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut SqlExpr) -> ControlFlow<()> {
        if let Err(why) = self.counts.expr(e) {
            self.refused = Some(why);
            return ControlFlow::Break(());
        }
        if let SqlExpr::Subquery(q) = e {
            top_n_correlated(q);
        }
        if let Some(why) = binder_error(e) {
            self.binder = Some(why);
            return ControlFlow::Break(());
        }
        if let SqlExpr::Function(f) = e {
            if let Some(why) = unsupported_function(f) {
                self.refused = Some(why);
                return ControlFlow::Break(());
            }
            if let Some(why) = null_map_key(f) {
                self.refused = Some(why);
                return ControlFlow::Break(());
            }
            if let Some(null) = null_map(f) {
                *e = null;
            } else if let Some(case) = if_as_case(f) {
                *e = case;
            } else if let Some(case) = null_list_guard(f) {
                *e = case;
            }
        }
        if let SqlExpr::Function(f) = e {
            null_separator(f);
        }
        if let SqlExpr::Function(f) = e {
            if let Some(sq::WindowType::NamedWindow(n)) = &f.over
                && let Some(scope) = self.windows.last()
                && let Err(why) = super::namedwindow::exists(n, scope)
            {
                self.binder = Some(why);
                return ControlFlow::Break(());
            }
            if let Some(sq::WindowType::WindowSpec(w)) = f.over.as_mut() {
                if let Some(scope) = self.windows.last()
                    && let Err(why) = super::namedwindow::merge(w, scope)
                {
                    self.binder = Some(why);
                    return ControlFlow::Break(());
                }
                nulls_last(&mut w.order_by);
                fold_frame_offsets(w);
            }
            if let sq::FunctionArguments::List(l) = &mut f.args {
                for c in l.clauses.iter_mut() {
                    if let sq::FunctionArgumentClause::OrderBy(v) = c {
                        if let Some(why) = literal_key(v) {
                            self.refused = Some(why);
                            return ControlFlow::Break(());
                        }
                        nulls_last(v);
                    }
                }
            }
            nulls_last(&mut f.within_group);
            if let Some(why) = null_treatment_refusal(f) {
                self.binder = Some(why);
                return ControlFlow::Break(());
            }
            parameter_names(f);
            rename_function(f);
            // sqlparser's DuckDB dialect reads `f(flag = 'true')` as a named argument; DuckDB, in an
            // expression, reads a comparison.
            if let sq::FunctionArguments::List(l) = &mut f.args {
                for a in l.args.iter_mut() {
                    if let sq::FunctionArg::Named {
                        name,
                        arg: sq::FunctionArgExpr::Expr(v),
                        operator: sq::FunctionArgOperator::Equals,
                    } = a
                    {
                        // `f('x y' = v)` arrives with the string as the argument's name.
                        let left = if name.quote_style == Some('\'') {
                            SqlExpr::Value(sq::Value::SingleQuotedString(name.value.clone()).into())
                        } else {
                            SqlExpr::Identifier(name.clone())
                        };
                        let cmp = binop(left, BinaryOperator::Eq, v.clone());
                        *a = sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(cmp));
                    }
                }
            }
        }
        match e {
            SqlExpr::Lambda(l) => self
                .lambda
                .extend(l.params.iter().map(|p| p.name.value.clone())),
            // DuckDB types a literal by its spelling: `1e3` is DOUBLE, `0.5` DECIMAL(2,1) and `.5`
            // DECIMAL(1,1), digits as written, and past 38 digits DOUBLE. DataFusion drops the
            // leading zero, so the type is written out here, as a cast of the literal's own text
            // (text, so the walk that descends into the cast finds no number to wrap again).
            SqlExpr::Value(v) if matches!(&v.value, sq::Value::Number(n, _) if n.contains(['e', 'E', '.'])) =>
            {
                let sq::Value::Number(n, _) = &v.value else {
                    unreachable!()
                };
                let data_type = match n.split_once('.') {
                    Some((int, frac))
                        if !n.contains(['e', 'E']) && int.len() + frac.len() <= 38 =>
                    {
                        SqlType::Decimal(ExactNumberInfo::PrecisionAndScale(
                            (int.len() + frac.len()) as u64,
                            frac.len() as i64,
                        ))
                    }
                    _ => SqlType::Double(ExactNumberInfo::None),
                };
                let text = SqlExpr::Value(sq::Value::SingleQuotedString(n.clone()).into());
                *e = SqlExpr::Cast {
                    kind: sq::CastKind::Cast,
                    expr: Box::new(text),
                    data_type,
                    array: false,
                    format: None,
                };
            }
            // DataFusion looks lambda parameters up by bare name only; `acc.rate` would be read as
            // column `rate` of a table `acc`. As a field access on `acc`, it reaches the parameter.
            SqlExpr::CompoundIdentifier(parts)
                if parts.len() > 1 && self.lambda.contains(&parts[0].value) =>
            {
                let root = SqlExpr::Identifier(parts[0].clone());
                let access_chain = parts[1..]
                    .iter()
                    .map(|f| {
                        sq::AccessExpr::Dot(SqlExpr::Value(
                            sq::Value::SingleQuotedString(f.value.clone()).into(),
                        ))
                    })
                    .collect();
                *e = SqlExpr::CompoundFieldAccess {
                    root: Box::new(root),
                    access_chain,
                };
            }
            // DuckDB's `<=>` is the cosine distance of two lists; the parser reads it as a NULL-safe
            // equality, which answered a boolean where DuckDB answers a distance.
            SqlExpr::BinaryOp {
                op: BinaryOperator::Spaceship,
                ..
            } => {
                self.refused = Some(
                    "<=> is the cosine distance of two lists in DuckDB, which is not supported here"
                        .into(),
                );
                return ControlFlow::Break(());
            }
            // DuckDB's `^` is the power of two DOUBLEs; the parser reads it as bitwise XOR.
            SqlExpr::BinaryOp {
                left,
                op: BinaryOperator::BitwiseXor,
                right,
            } => {
                let double = |x: &SqlExpr| SqlExpr::Cast {
                    kind: sq::CastKind::Cast,
                    expr: Box::new(x.clone()),
                    data_type: SqlType::Double(ExactNumberInfo::None),
                    array: false,
                    format: None,
                };
                *e = call("power", vec![double(left), double(right)]);
            }
            // DuckDB's SIMILAR TO is a match of the whole text, and DataFusion's is a search.
            SqlExpr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char: None,
                ..
            } => {
                let text = |t: &str| SqlExpr::Value(sq::Value::SingleQuotedString(t.into()).into());
                let whole = match pattern.as_ref() {
                    SqlExpr::Value(v) => match &v.value {
                        sq::Value::SingleQuotedString(p) => text(&format!("^(?:{p})$")),
                        _ => return ControlFlow::Continue(()),
                    },
                    p => binop(
                        binop(text("^(?:"), BinaryOperator::StringConcat, p.clone()),
                        BinaryOperator::StringConcat,
                        text(")$"),
                    ),
                };
                let kind = if *negated {
                    BinaryOperator::PGRegexNotMatch
                } else {
                    BinaryOperator::PGRegexMatch
                };
                *e = binop(*expr.clone(), kind, whole);
            }
            // As a call, the planner reaches the session's `overlay`, which reads a negative FOR as
            // DuckDB does, and not the planner's own.
            SqlExpr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                let mut args = vec![*expr.clone(), *overlay_what.clone(), *overlay_from.clone()];
                args.extend(overlay_for.as_deref().cloned());
                *e = call("overlay", args);
            }
            SqlExpr::BinaryOp {
                left,
                op: BinaryOperator::DuckIntegerDivide,
                right,
            } => {
                *e = call("burrmill_intdiv", vec![*left.clone(), *right.clone()]);
            }
            // DataFusion's SQL planner type-checks NOT before any analyzer rule could cast text;
            // `x = false` is the same three-valued answer and reaches `DuckComparisons`.
            SqlExpr::UnaryOp {
                op: sq::UnaryOperator::Not,
                expr,
            } => {
                let x = *expr.clone();
                *e = binop(
                    x,
                    BinaryOperator::Eq,
                    SqlExpr::Value(sq::Value::Boolean(false).into()),
                );
            }
            // `SUBSTRING(s FROM n FOR m)` is not a function call, so the rename above misses it,
            // and the unicode planner would bind DataFusion's substr.
            SqlExpr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let mut args = vec![(**expr).clone()];
                match (substring_from, substring_for) {
                    (Some(from), Some(for_)) => {
                        args.push((**from).clone());
                        args.push((**for_).clone());
                    }
                    (Some(from), None) => args.push((**from).clone()),
                    (None, Some(for_)) => {
                        args.push(SqlExpr::Value(sq::Value::Number("1".into(), false).into()));
                        args.push((**for_).clone());
                    }
                    (None, None) => {}
                }
                *e = call("burrmill_substr", args);
            }
            // DuckDB reads a TIMESTAMP literal without its seconds; Arrow does not.
            SqlExpr::TypedString(t) if matches!(t.data_type, SqlType::Timestamp(..)) => {
                if let sq::Value::SingleQuotedString(s) = &mut t.value.value
                    && minutes_only(s)
                {
                    s.push_str(":00");
                }
            }
            SqlExpr::Like {
                any: false,
                pattern,
                escape_char,
                ..
            }
            | SqlExpr::ILike {
                any: false,
                pattern,
                escape_char,
                ..
            } => {
                if let Err(why) = like_pattern(pattern, escape_char) {
                    self.refused = Some(why);
                    return ControlFlow::Break(());
                }
            }
            // `TRIM(x, 'a', 'b')`: DuckDB has no trim of three arguments; DataFusion's planner
            // read the first character list and dropped the rest.
            SqlExpr::Trim {
                trim_characters: Some(chars),
                ..
            } if chars.len() > 1 => {
                self.binder = Some(
                    "Binder Error: No function matches the given name and argument types 'trim()'"
                        .into(),
                );
                return ControlFlow::Break(());
            }
            SqlExpr::Cast { data_type, .. } => {
                if let Some(why) = type_error(data_type) {
                    self.binder = Some(why);
                    return ControlFlow::Break(());
                }
                // BIGNUM is DECIMAL(38,0) here too, and DuckDB rounds a float to it half to even.
                let hugeint = match &*data_type {
                    SqlType::HugeInt => true,
                    SqlType::Custom(name, args) if args.is_empty() => matches!(
                        name.to_string().to_ascii_uppercase().as_str(),
                        "BIGNUM" | "VARINT"
                    ),
                    _ => false,
                };
                if let Some(why) = retype(data_type) {
                    self.refused = Some(why);
                    return ControlFlow::Break(());
                }
                // DuckDB rounds a float to HUGEINT half to even, and to DECIMAL(38,0) half away
                // from zero; both are DECIMAL(38,0) here, so `DuckSemantics` is told which it was.
                if hugeint {
                    *e = call("burrmill_hugeint", vec![e.clone()]);
                }
            }
            SqlExpr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } if !matches!(right.as_ref(), SqlExpr::Subquery(_)) => {
                if let Some(q) = quantified(left, compare_op, right, true) {
                    *e = q;
                }
            }
            SqlExpr::AllOp {
                left,
                compare_op,
                right,
            } if !matches!(right.as_ref(), SqlExpr::Subquery(_)) => {
                if let Some(q) = quantified(left, compare_op, right, false) {
                    *e = q;
                }
            }
            SqlExpr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                if let Some(q) = row_quantified(expr, &BinaryOperator::Eq, subquery, true, *negated)
                {
                    *e = q;
                }
            }
            SqlExpr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } if matches!(right.as_ref(), SqlExpr::Subquery(_)) => {
                if let SqlExpr::Subquery(sub) = right.as_ref()
                    && let Some(q) = row_quantified(left, compare_op, sub, true, false)
                {
                    *e = q;
                }
            }
            SqlExpr::AllOp {
                left,
                compare_op,
                right,
            } if matches!(right.as_ref(), SqlExpr::Subquery(_)) => {
                if let SqlExpr::Subquery(sub) = right.as_ref()
                    && let Some(q) = row_quantified(left, compare_op, sub, false, false)
                {
                    *e = q;
                }
            }
            SqlExpr::Function(f)
                if matches!(
                    f.name.to_string().to_ascii_lowercase().as_str(),
                    "list_contains" | "array_contains" | "list_has"
                ) =>
            {
                if let sq::FunctionArguments::List(l) = &f.args
                    && let [
                        sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(list)),
                        sq::FunctionArg::Unnamed(sq::FunctionArgExpr::Expr(x)),
                    ] = l.args.as_slice()
                    && !plain_list(list)
                {
                    *e = list_contains(list, x);
                }
            }
            SqlExpr::Interval(iv) => {
                if let Some(cast) = duck_interval(iv) {
                    *e = cast;
                }
            }
            // `f(x).field`: DataFusion takes a field name after a dot only as a string.
            SqlExpr::CompoundFieldAccess { access_chain, .. } => {
                for a in access_chain.iter_mut() {
                    if let sq::AccessExpr::Dot(SqlExpr::Identifier(i)) = a {
                        *a = sq::AccessExpr::Dot(SqlExpr::Value(
                            sq::Value::SingleQuotedString(i.value.clone()).into(),
                        ));
                    }
                }
            }
            // DuckDB's JSON operators: `->` is json_extract, `->>` json_extract_string.
            SqlExpr::BinaryOp {
                left,
                op: op @ (BinaryOperator::Arrow | BinaryOperator::LongArrow),
                right,
            } => {
                let f = if matches!(op, BinaryOperator::Arrow) {
                    "json_extract"
                } else {
                    "json_extract_string"
                };
                *e = call(f, vec![*left.clone(), *right.clone()]);
            }
            SqlExpr::BinaryOp { left, op, right } => {
                use BinaryOperator::*;
                if let (SqlExpr::Tuple(a), SqlExpr::Tuple(b)) = (left.as_ref(), right.as_ref())
                    && matches!(op, Gt | Lt | GtEq | LtEq)
                    && a.len() == b.len()
                    && !a.is_empty()
                {
                    *e = tuple_cmp(a, b, op);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// `burrmill_intdiv(a, b)`: DuckDB's `//`, exact and truncating, checked. Integers stay BIGINT;
/// anything decimal is `DECIMAL(38,0)`, as `HUGEINT` is. An exact divisor of zero raises DuckDB's
/// `Division by zero`; in DOUBLE it is NULL, unless the operands were DuckDB DECIMALs
/// ([`decimal_intdiv`]). Where DuckDB might never reach the division it is NULL ([`guard_zero`]).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct IntDiv {
    sig: Signature,
    /// The operands are DuckDB DECIMALs divided in DOUBLE: a zero divisor raises.
    decimal: bool,
    /// The division sits where DuckDB evaluates lazily and DataFusion eagerly: a zero divisor is
    /// NULL, as it was before DuckDB raised.
    guarded: bool,
}

impl IntDiv {
    pub fn udf() -> Arc<ScalarUDF> {
        Self::with(false, false)
    }

    fn with(decimal: bool, guarded: bool) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
            decimal,
            guarded,
        }))
    }

    /// `f` as this UDF, if it is.
    fn of(f: &ScalarUDF) -> Option<&Self> {
        let any: &dyn std::any::Any = super::bound::unwrapped(f).inner().as_ref();
        any.downcast_ref::<Self>()
    }

    fn raises(&self, exact: bool) -> bool {
        !self.guarded && (exact || self.decimal)
    }
}

/// What DuckDB raises for an exact `//` or `%` by zero, as Arrow's kernels raise it, so
/// [`super::errors`] restates both alike.
fn division_by_zero() -> datafusion_common::DataFusionError {
    arrow::error::ArrowError::DivideByZero.into()
}

impl ScalarUDFImpl for IntDiv {
    fn name(&self) -> &str {
        "burrmill_intdiv"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> DFResult<Vec<DataType>> {
        let [a, b] = args else {
            return plan_err!("// takes two operands");
        };
        let exact = |t: &DataType| {
            t.is_integer() || matches!(t, DataType::Decimal128(_, 0) | DataType::Null)
        };
        // Beside a DOUBLE or a scaled DECIMAL, DuckDB's `//` is ordinary division, in DOUBLE.
        if (a.is_numeric() || a.is_null())
            && (b.is_numeric() || b.is_null())
            && (!exact(a) || !exact(b))
        {
            return Ok(vec![DataType::Float64, DataType::Float64]);
        }
        if !exact(a) || !exact(b) {
            return plan_err!("// needs numeric operands, not {a} and {b}");
        }
        // As DuckDB types it: unsigned stays unsigned; unsigned beside signed is their union, BIGINT
        // where a signed type twice the unsigned width fits and HUGEINT past it (a literal having
        // been fitted to its partner already); the rest BIGINT.
        let unsigned = |t: &DataType| t.is_unsigned_integer() || t.is_null();
        let mixed = (a.is_unsigned_integer() && b.is_signed_integer())
            || (a.is_signed_integer() && b.is_unsigned_integer());
        let wide = matches!(a, DataType::Decimal128(..))
            || matches!(b, DataType::Decimal128(..))
            || (mixed && matches!(duck_union(a, b), Some(DataType::Decimal128(..))));
        // Two of one narrow signed type give that type, whose range the quotient can leave:
        // -128 // -1 is past a TINYINT.
        if a == b && matches!(a, DataType::Int8 | DataType::Int16 | DataType::Int32) {
            return Ok(vec![a.clone(), b.clone()]);
        }
        let t = if wide {
            DataType::Decimal128(38, 0)
        } else if unsigned(a) && unsigned(b) && !(a.is_null() && b.is_null()) {
            DataType::UInt64
        } else {
            DataType::Int64
        };
        Ok(vec![t.clone(), t])
    }
    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        Ok(args[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let (a, b) = (&arrays[0], &arrays[1]);
        let n = a.len();
        if let narrow @ (DataType::Int8 | DataType::Int16 | DataType::Int32) = a.data_type() {
            // Divide in BIGINT and fit the quotient back to the type.
            let mut wide = args.clone();
            wide.args = vec![
                ColumnarValue::Array(arrow::compute::cast(a, &DataType::Int64)?),
                ColumnarValue::Array(arrow::compute::cast(b, &DataType::Int64)?),
            ];
            let ColumnarValue::Array(q) = self.invoke_with_args(wide)? else {
                return exec_err!("burrmill_intdiv: expected an array");
            };
            let q = arrow::compute::cast_with_options(
                &q,
                narrow,
                &arrow::compute::CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )
            .map_err(|_| {
                super::errors::overflow("Overflow in division of the type's smallest value by -1")
            })?;
            return Ok(if scalar {
                ColumnarValue::Scalar(datafusion_common::ScalarValue::try_from_array(&q, 0)?)
            } else {
                ColumnarValue::Array(q)
            });
        }
        let out: ArrayRef = match a.data_type() {
            DataType::Float64 => {
                let (a, b) = (
                    a.as_primitive::<arrow::datatypes::Float64Type>(),
                    b.as_primitive::<arrow::datatypes::Float64Type>(),
                );
                let mut o = arrow::array::Float64Builder::with_capacity(n);
                for i in 0..n {
                    if !a.is_null(i) && !b.is_null(i) && b.value(i) == 0.0 && self.raises(false) {
                        return Err(division_by_zero());
                    }
                    if a.is_null(i) || b.is_null(i) || b.value(i) == 0.0 {
                        o.append_null();
                    } else {
                        o.append_value(a.value(i) / b.value(i));
                    }
                }
                std::sync::Arc::new(o.finish())
            }
            DataType::UInt64 => {
                let (a, b) = (
                    a.as_primitive::<UInt64Type>(),
                    b.as_primitive::<UInt64Type>(),
                );
                let mut o = arrow::array::UInt64Builder::with_capacity(n);
                for i in 0..n {
                    if a.is_null(i) || b.is_null(i) || (b.value(i) == 0 && !self.raises(true)) {
                        o.append_null();
                    } else if b.value(i) == 0 {
                        return Err(division_by_zero());
                    } else {
                        o.append_value(a.value(i) / b.value(i));
                    }
                }
                std::sync::Arc::new(o.finish())
            }
            DataType::Int64 => {
                let (a, b) = (a.as_primitive::<Int64Type>(), b.as_primitive::<Int64Type>());
                let mut o = Int64Builder::with_capacity(n);
                for i in 0..n {
                    if a.is_null(i) || b.is_null(i) || (b.value(i) == 0 && !self.raises(true)) {
                        o.append_null();
                    } else if b.value(i) == 0 {
                        return Err(division_by_zero());
                    } else {
                        match a.value(i).checked_div(b.value(i)) {
                            Some(v) => o.append_value(v),
                            None => {
                                return exec_err!(
                                    "Overflow in division of {} // {}",
                                    a.value(i),
                                    b.value(i)
                                );
                            }
                        }
                    }
                }
                std::sync::Arc::new(o.finish())
            }
            _ => {
                let (a, b) = (
                    a.as_primitive::<Decimal128Type>(),
                    b.as_primitive::<Decimal128Type>(),
                );
                let mut o = Decimal128Builder::with_capacity(n);
                for i in 0..n {
                    if a.is_null(i) || b.is_null(i) || (b.value(i) == 0 && !self.raises(true)) {
                        o.append_null();
                    } else if b.value(i) == 0 {
                        return Err(division_by_zero());
                    } else {
                        match a.value(i).checked_div(b.value(i)) {
                            Some(v) => o.append_value(v),
                            None => {
                                return exec_err!(
                                    "Overflow in division of {} // {}",
                                    a.value(i),
                                    b.value(i)
                                );
                            }
                        }
                    }
                }
                std::sync::Arc::new(o.finish().with_precision_and_scale(38, 0)?)
            }
        };
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion_common::ScalarValue::try_from_array(&out, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

/// `a // b` beside a DuckDB DECIMAL, of any scale, is division in DOUBLE: DuckDB's `//` takes
/// integers and HUGEINT only. Both are `DECIMAL(38,0)` here, so which one an operand is comes from
/// what was written, read before coercion adds casts of its own. With no float beside it, a zero
/// divisor raises `Division by zero`, as DuckDB's DECIMAL does.
fn decimal_intdiv(
    e: Expr,
    schema: &DFSchema,
    inputs: &[&LogicalPlan],
) -> DFResult<Transformed<Expr>> {
    let Expr::ScalarFunction(f) = &e else {
        return Ok(Transformed::no(e));
    };
    if f.func.name() != "burrmill_intdiv" || f.args.len() != 2 {
        return Ok(Transformed::no(e));
    }
    let types = f
        .args
        .iter()
        .map(|a| a.get_type(schema))
        .collect::<DFResult<Vec<_>>>()?;
    let scaled = |t: &DataType| matches!(t, DataType::Decimal128(_, s) if *s != 0);
    if !f
        .args
        .iter()
        .zip(&types)
        .any(|(a, t)| scaled(t) || duck_decimal(a, schema, inputs))
    {
        return Ok(Transformed::no(e));
    }
    let args = f
        .args
        .iter()
        .map(|a| a.clone().cast_to(&DataType::Float64, schema))
        .collect::<DFResult<Vec<_>>>()?;
    let exact = types
        .iter()
        .all(|t| t.is_integer() || t.is_null() || matches!(t, DataType::Decimal128(..)));
    let func = if exact {
        IntDiv::with(true, IntDiv::of(&f.func).is_some_and(|d| d.guarded))
    } else {
        Arc::clone(&f.func)
    };
    Ok(Transformed::yes(Expr::ScalarFunction(
        datafusion_expr::expr::ScalarFunction::new_udf(func, args),
    )))
}

/// Whether `e`, a scale-0 DECIMAL here, is a DECIMAL in DuckDB rather than a HUGEINT: a cast not
/// written as HUGEINT, or computed from one. A column is followed to what produced it.
fn duck_decimal(e: &Expr, schema: &DFSchema, inputs: &[&LogicalPlan]) -> bool {
    if !matches!(e.get_type(schema), Ok(DataType::Decimal128(_, 0))) {
        return false;
    }
    let any = |v: Vec<&Expr>| v.into_iter().any(|x| duck_decimal(x, schema, inputs));
    match e {
        Expr::Alias(a) => duck_decimal(&a.expr, schema, inputs),
        Expr::Cast(_) | Expr::TryCast(_) => true,
        Expr::ScalarFunction(f) if f.func.name() == "burrmill_hugeint" => false,
        Expr::ScalarFunction(f) => any(f.args.iter().collect()),
        Expr::AggregateFunction(f) => any(f.params.args.iter().collect()),
        Expr::Negative(x) => duck_decimal(x, schema, inputs),
        Expr::BinaryExpr(b) => any(vec![&b.left, &b.right]),
        Expr::Case(c) => any(c
            .when_then_expr
            .iter()
            .map(|(_, t)| t.as_ref())
            .chain(c.else_expr.as_deref())
            .collect()),
        Expr::Column(c) => inputs.iter().any(|p| {
            p.schema()
                .maybe_index_of_column(c)
                .is_some_and(|i| decimal_output(p, i))
        }),
        Expr::ScalarSubquery(s) => decimal_output(&s.subquery, 0),
        _ => false,
    }
}

/// Whether output column `i` of `p` is a DuckDB DECIMAL, by [`duck_decimal`].
#[recursive::recursive]
fn decimal_output(p: &LogicalPlan, i: usize) -> bool {
    let produced = |e: Option<&Expr>, input: &LogicalPlan| {
        e.is_some_and(|e| duck_decimal(e, input.schema(), &[input]))
    };
    match p {
        LogicalPlan::Projection(x) => produced(x.expr.get(i), &x.input),
        LogicalPlan::Aggregate(x) => {
            if x.group_expr
                .iter()
                .any(|g| matches!(g, Expr::GroupingSet(_)))
            {
                return false;
            }
            let g = x.group_expr.len();
            let e = if i < g {
                x.group_expr.get(i)
            } else {
                x.aggr_expr.get(i - g)
            };
            produced(e, &x.input)
        }
        LogicalPlan::Window(x) => {
            let n = x.input.schema().fields().len();
            if i < n {
                decimal_output(&x.input, i)
            } else {
                produced(x.window_expr.get(i - n), &x.input)
            }
        }
        LogicalPlan::Join(j) => {
            use datafusion_expr::JoinType::*;
            let n = j.left.schema().fields().len();
            match j.join_type {
                RightSemi | RightAnti | RightMark => decimal_output(&j.right, i),
                Inner | Left | Right | Full if i >= n => decimal_output(&j.right, i - n),
                _ => decimal_output(&j.left, i),
            }
        }
        LogicalPlan::Union(u) => u.inputs.iter().any(|x| decimal_output(x, i)),
        LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Distinct(datafusion_expr::Distinct::All(_))
        | LogicalPlan::Repartition(_) => p.inputs().first().is_some_and(|x| decimal_output(x, i)),
        _ => false,
    }
}

/// `xor(a, b)`, bitwise, typed as DuckDB types it: a literal takes its partner's integer type,
/// and mixed signs take the union (`xor` of `BIGINT` and `UBIGINT` is HUGEINT).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Xor {
    sig: Signature,
}

impl Xor {
    pub fn udf() -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
        }))
    }
}

impl ScalarUDFImpl for Xor {
    fn name(&self) -> &str {
        "xor"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> DFResult<Vec<DataType>> {
        let [a, b] = args else {
            return plan_err!("xor takes two integers");
        };
        let exact = |t: &DataType| {
            t.is_integer() || matches!(t, DataType::Decimal128(_, 0) | DataType::Null)
        };
        if !exact(a) || !exact(b) {
            return plan_err!("xor takes two integers, not {a} and {b}");
        }
        // Literals are already fitted to a column partner, so equal inputs stay that width.
        let t = if a.is_null() {
            if b.is_null() {
                DataType::Int32
            } else {
                b.clone()
            }
        } else if b.is_null() || a == b {
            a.clone()
        } else if matches!(a, DataType::Decimal128(..)) || matches!(b, DataType::Decimal128(..)) {
            DataType::Decimal128(38, 0)
        } else {
            duck_union(a, b).unwrap_or(DataType::Int64)
        };
        Ok(vec![t.clone(), t])
    }
    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        Ok(args[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let (a, b) = (&arrays[0], &arrays[1]);
        let n = a.len();
        macro_rules! xor_prim {
            ($ty:ty, $builder:ty) => {{
                let a = a.as_primitive::<$ty>();
                let b = b.as_primitive::<$ty>();
                let mut o = <$builder>::with_capacity(n);
                for i in 0..n {
                    if a.is_null(i) || b.is_null(i) {
                        o.append_null();
                    } else {
                        o.append_value(a.value(i) ^ b.value(i));
                    }
                }
                Arc::new(o.finish()) as ArrayRef
            }};
        }
        let out = match a.data_type() {
            DataType::Int8 => xor_prim!(Int8Type, Int8Builder),
            DataType::Int16 => xor_prim!(Int16Type, Int16Builder),
            DataType::Int32 => xor_prim!(Int32Type, Int32Builder),
            DataType::Int64 => xor_prim!(Int64Type, Int64Builder),
            DataType::UInt8 => xor_prim!(UInt8Type, UInt8Builder),
            DataType::UInt16 => xor_prim!(UInt16Type, UInt16Builder),
            DataType::UInt32 => xor_prim!(UInt32Type, UInt32Builder),
            DataType::UInt64 => xor_prim!(UInt64Type, UInt64Builder),
            DataType::Decimal128(_, _) => {
                let (a, b) = (
                    a.as_primitive::<Decimal128Type>(),
                    b.as_primitive::<Decimal128Type>(),
                );
                let mut o = Decimal128Builder::with_capacity(n);
                for i in 0..n {
                    if a.is_null(i) || b.is_null(i) {
                        o.append_null();
                    } else {
                        o.append_value(a.value(i) ^ b.value(i));
                    }
                }
                Arc::new(o.finish().with_precision_and_scale(38, 0)?) as ArrayRef
            }
            other => return exec_err!("xor has no form for {other}"),
        };
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

/// DuckDB semantics that change a result's type, applied once types are known. `/` between
/// numbers is DOUBLE in DuckDB, where DataFusion divides integers as integers.
#[derive(Debug)]
pub struct DuckSemantics {
    round: Arc<ScalarUDF>,
}

impl Default for DuckSemantics {
    fn default() -> Self {
        Self {
            round: RoundInt::udf(),
        }
    }
}

impl AnalyzerRule for DuckSemantics {
    fn name(&self) -> &str {
        "duck_semantics"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DFResult<LogicalPlan> {
        super::dag::transform_up(plan, |p, _| {
            let keyed = super::intervals::sort_keys_as_duckdb(p)?;
            let (p, keyed) = (keyed.data, keyed.transformed);
            if !super::dag::holds(&p, semantics_may_rewrite) {
                return Ok(Transformed::new_transformed(p, keyed));
            }
            let schema = super::dag::input_schema(&p);
            let names_matter = matches!(
                p,
                LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
            );
            let t = p.map_expressions(|e| {
                super::dag::keeping_name(e, names_matter, |e| {
                    guard_zero(e, false, &schema)?.transform_data(|e| {
                        e.transform_up(|e| {
                            let t = divide_as_double(e, &schema)?;
                            let t = t.transform_data(|e| modulo_common_decimal(e, &schema))?;
                            let t = t.transform_data(|e| modulo_by_zero(e, &schema))?;
                            let t = t.transform_data(|e| concat_of_lists(e, &schema))?;
                            let t = t.transform_data(|e| array_sizes_differ(e, &schema))?;
                            let t = t.transform_data(|e| contains_of_nulls(e, &schema))?;
                            let t = t.transform_data(|e| struct_cast_case(e, &schema))?;
                            let t = t.transform_data(|e| round_decimal_by_column(e, &schema))?;
                            let t = t.transform_data(|e| timestamp_as_duckdb(e, &schema))?;
                            let t = t.transform_data(|e| {
                                round_before_int_cast(e, &schema, &self.round)
                            })?;
                            let t = t.transform_data(|e| timestamp_as_text(e, &schema))?;
                            let t = t.transform_data(|e| dates_as_duckdb(e, &schema))?;
                            let t = t.transform_data(|e| case_nullability(e, &schema))?;
                            let t = t.transform_data(try_as_duckdb)?;
                            let t = t.transform_data(|e| {
                                super::intervals::intervals_as_duckdb(e, &schema)
                            })?;
                            let t =
                                t.transform_data(|e| super::blobs::blobs_as_duckdb(e, &schema))?;
                            let t = t.transform_data(|e| {
                                super::temporal::temporal_as_duckdb(e, &schema)
                            })?;
                            let t =
                                t.transform_data(|e| super::nestedorder::nested_order(e, &schema))?;
                            let t =
                                t.transform_data(|e| hugeint_rounding(e, &schema, &self.round))?;
                            t.transform_data(hugeint_null_test)
                        })
                    })
                })
            })?;
            if t.transformed {
                Ok(Transformed::yes(t.data.recompute_schema()?))
            } else {
                Ok(Transformed::new_transformed(t.data, keyed))
            }
        })
        .map(|t| t.data)
    }
}

/// Whether any of the rewrites [`DuckSemantics`] applies to an expression could match `e`: the
/// shapes its functions open with, so a node with none is passed over without typing anything.
/// Each arm names what a function below matches first; add to it with the function.
fn semantics_may_rewrite(e: &Expr) -> bool {
    match e {
        // `divide_as_double`, `modulo_by_zero` and `dates_as_duckdb`.
        // ... and `nested_order`, with `BETWEEN`.
        Expr::BinaryExpr(b) => matches!(
            b.op,
            Operator::Divide
                | Operator::Modulo
                | Operator::Plus
                | Operator::Minus
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
                // `intervals_as_duckdb`, between intervals.
                | Operator::Eq
                | Operator::NotEq
                | Operator::IsDistinctFrom
                | Operator::IsNotDistinctFrom
        ),
        Expr::Between(_) => true,
        // `timestamp_as_duckdb`, `dates_as_duckdb`, `try_as_duckdb` and `hugeint_rounding`.
        // ... and `guard_zero`.
        Expr::ScalarFunction(f) => matches!(
            f.func.name(),
            "to_timestamp"
                | "date_trunc"
                | "date_part"
                | "try"
                | "burrmill_hugeint"
                | "burrmill_intdiv"
                | "concat"
                | "round"
        ),
        // `round_before_int_cast`, `timestamp_as_text`, `case_nullability`, `hugeint_null_test`.
        Expr::Cast(_) | Expr::TryCast(_) | Expr::Case(_) | Expr::IsNull(_) | Expr::IsNotNull(_) => {
            true
        }
        _ => false,
    }
}

fn rounds_to_whole(e: &Expr) -> bool {
    matches!(e, Expr::ScalarFunction(f) if matches!(f.func.name(), "floor" | "ceil" | "trunc"))
}

/// `floor`, `ceil` and `trunc` of a sum that is a HUGEINT, as DuckDB has them: the first two go by
/// DOUBLE and `trunc` leaves it alone. A sum of integers is typed `DECIMAL(38,0)` from the start
/// (#421), over which these are otherwise refused. Run before coercion, whose casts
/// [`duck_decimal`] would take for written ones.
fn whole_of_hugeint_sum(
    e: Expr,
    schema: &DFSchema,
    inputs: &[&LogicalPlan],
) -> DFResult<Transformed<Expr>> {
    if !rounds_to_whole(&e) {
        return Ok(Transformed::no(e));
    }
    let Expr::ScalarFunction(mut f) = e else {
        return Ok(Transformed::no(e));
    };
    let hugeint = matches!(f.args.as_slice(), [a]
        if matches!(a.get_type(schema)?, DataType::Decimal128(_, 0))
            && from_sum(a, inputs)
            && !duck_decimal(a, schema, inputs));
    if !hugeint {
        return Ok(Transformed::no(Expr::ScalarFunction(f)));
    }
    if f.func.name() == "trunc" {
        return Ok(Transformed::yes(f.args.remove(0)));
    }
    let a = f.args.remove(0);
    f.args
        .push(Expr::Cast(Cast::new(Box::new(a), DataType::Float64)));
    Ok(Transformed::yes(Expr::ScalarFunction(f)))
}

/// Whether `e` is, or is computed from, a `sum`; a column is followed to what produced it.
fn from_sum(e: &Expr, inputs: &[&LogicalPlan]) -> bool {
    use datafusion_expr::expr::WindowFunctionDefinition;
    e.exists(|e| {
        Ok(match e {
            Expr::AggregateFunction(f) => f.func.name() == "sum",
            Expr::WindowFunction(w) => {
                matches!(&w.fun, WindowFunctionDefinition::AggregateUDF(f) if f.name() == "sum")
            }
            Expr::Column(c) => inputs.iter().any(|p| {
                p.schema()
                    .maybe_index_of_column(c)
                    .is_some_and(|i| sum_output(p, i))
            }),
            Expr::ScalarSubquery(s) => sum_output(&s.subquery, 0),
            _ => false,
        })
    })
    .unwrap_or(false)
}

/// Whether output column `i` of `p` comes from a `sum`, by [`from_sum`].
#[recursive::recursive]
fn sum_output(p: &LogicalPlan, i: usize) -> bool {
    let produced = |e: Option<&Expr>, input: &LogicalPlan| e.is_some_and(|e| from_sum(e, &[input]));
    match p {
        LogicalPlan::Projection(x) => produced(x.expr.get(i), &x.input),
        LogicalPlan::Aggregate(x) => {
            if x.group_expr
                .iter()
                .any(|g| matches!(g, Expr::GroupingSet(_)))
            {
                return false;
            }
            let e = match i.checked_sub(x.group_expr.len()) {
                Some(a) => x.aggr_expr.get(a),
                None => x.group_expr.get(i),
            };
            produced(e, &x.input)
        }
        LogicalPlan::Window(x) => match i.checked_sub(x.input.schema().fields().len()) {
            Some(w) => produced(x.window_expr.get(w), &x.input),
            None => sum_output(&x.input, i),
        },
        LogicalPlan::Union(u) => u.inputs.iter().any(|x| sum_output(x, i)),
        LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_) => p.inputs().first().is_some_and(|x| sum_output(x, i)),
        _ => false,
    }
}

/// DuckDB's date arithmetic types: `date_trunc` of a DATE and `DATE ± INTERVAL` are TIMESTAMP (in
/// microseconds, where DataFusion gives nanoseconds or keeps the DATE and drops the hours).
/// `TRY(x)`: a cast becomes `TRY_CAST`, a function call is evaluated with failures as NULL
/// ([`super::duckfns::TryCall`]), and what cannot fail passes through. Anything else is refused:
/// its errors would pass through a `TRY` that promised NULL.
fn try_as_duckdb(e: Expr) -> DFResult<Transformed<Expr>> {
    let Expr::ScalarFunction(f) = &e else {
        return Ok(Transformed::no(e));
    };
    // A wrapped call takes its function's name, so what was rewritten is not rewritten again.
    if f.func.name() != "try" || f.args.len() != 1 {
        return Ok(Transformed::no(e));
    }
    // A function under another of its names arrives aliased (`unhex` is `from_hex`).
    let mut arg = &f.args[0];
    while let Expr::Alias(a) = arg {
        arg = &a.expr;
    }
    Ok(Transformed::yes(match arg {
        x @ (Expr::TryCast(_) | Expr::Column(_) | Expr::Literal(..)) => x.clone(),
        x @ (Expr::Cast(_) | Expr::ScalarFunction(_)) => try_within(x),
        other => {
            return plan_err!(
                "TRY is supported here around a cast or a function call, not {other}"
            );
        }
    }))
}

/// The calls under a `TRY`, each failing to NULL, as far as that is certainly DuckDB's answer: its
/// `TRY` makes the whole expression NULL, which a NULL argument does only through a function that
/// returns NULL for one. So `TRY(CAST(decode(unhex(x)) AS VARCHAR))` is NULL for hex that is not
/// hex; below a function not known to be strict (`coalesce`, a struct) nothing is touched, and an
/// inner cast stays a cast, failing loudly rather than tainting what is summed downstream.
fn try_within(e: &Expr) -> Expr {
    const STRICT: &[&str] = &[
        "decode",
        "from_hex",
        "hex",
        "substr",
        "substring",
        "lower",
        "upper",
        "length",
    ];
    fn call(e: &Expr) -> Expr {
        match e {
            Expr::Alias(a) => call(&a.expr),
            Expr::Cast(Cast { expr, field }) => {
                Expr::Cast(Cast::new(Box::new(call(expr)), field.data_type().clone()))
            }
            Expr::ScalarFunction(inner) => {
                let strict = STRICT.contains(&inner.func.name());
                Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
                    Arc::new(ScalarUDF::from(super::duckfns::TryCall {
                        inner: Arc::clone(&inner.func),
                    })),
                    if strict {
                        inner.args.iter().map(call).collect()
                    } else {
                        inner.args.clone()
                    },
                ))
            }
            other => other.clone(),
        }
    }
    match e {
        Expr::Cast(Cast { expr, field }) => Expr::TryCast(TryCast::new(
            Box::new(call(expr)),
            field.data_type().clone(),
        )),
        e => call(e),
    }
}

/// DataFusion's logical planner proves some `CASE` values never NULL from which branches are
/// reachable (`CASE WHEN m <> k THEN m ELSE 'x' END`); its physical expression cannot, calls the
/// column nullable, and the physical planner then refuses the plan as a schema mismatch whenever
/// that value is grouped or aggregated again. Declaring it nullable makes both say the same.
fn case_nullability(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::Case(c) = &e else {
        return Ok(Transformed::no(e));
    };
    let branch_nullable = c
        .when_then_expr
        .iter()
        .map(|(_, t)| t.as_ref())
        .chain(c.else_expr.as_deref())
        .map(|b| b.nullable(schema))
        .collect::<DFResult<Vec<_>>>()?
        .into_iter()
        .any(|n| n)
        || c.else_expr.is_none();
    if e.nullable(schema)? || !branch_nullable {
        return Ok(Transformed::no(e));
    }
    let f = Arc::new(ScalarUDF::from(super::duckfns::Nullable(
        Signature::user_defined(Volatility::Immutable),
    )));
    Ok(Transformed::yes(Expr::ScalarFunction(
        datafusion_expr::expr::ScalarFunction::new_udf(f, vec![e]),
    )))
}

/// A DATE, or one DataFusion's coercion has already cast to a timestamp.
fn is_date(e: &Expr, schema: &DFSchema) -> bool {
    let date = |t: DataType| matches!(t, DataType::Date32 | DataType::Date64);
    match e {
        Expr::Cast(Cast { expr, .. }) => expr.get_type(schema).is_ok_and(date),
        e => e.get_type(schema).is_ok_and(date),
    }
}

fn dates_as_duckdb(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let micros = |e: Expr| {
        Expr::Cast(Cast::new(
            Box::new(e),
            DataType::Timestamp(TimeUnit::Microsecond, None),
        ))
    };
    match e {
        Expr::ScalarFunction(ref f)
            if f.func.name() == "date_trunc"
                && matches!(
                    e.get_type(schema)?,
                    DataType::Timestamp(TimeUnit::Nanosecond, None)
                )
                && f.args.get(1).is_some_and(|a| is_date(a, schema)) =>
        {
            Ok(Transformed::yes(micros(e)))
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: op @ (Operator::Plus | Operator::Minus),
            right,
        }) => {
            let (lt, rt) = (left.get_type(schema)?, right.get_type(schema)?);
            let date = |t: &DataType| matches!(t, DataType::Date32 | DataType::Date64);
            // `date + 3` arrives as `CAST(CAST(3 * 86400 AS Duration) AS Interval)`, and is a DATE in
            // DuckDB too; only a written interval makes a TIMESTAMP.
            let interval = |t: &DataType, e: &Expr| {
                let mut inner = e;
                while let Expr::Cast(Cast { expr, .. }) = inner {
                    inner = expr;
                }
                matches!(t, DataType::Interval(_))
                    && !inner.get_type(schema).is_ok_and(|t| t.is_integer())
            };
            let (lt, rt) = (lt, rt);
            // Coercion makes those days an interval of nanoseconds, which overflows past 106,751 of
            // them (the year 2262). Days are what a DATE counts, so add them as days.
            let days = |e: &Expr| {
                let mut inner = e;
                while let Expr::Cast(Cast { expr, .. }) = inner {
                    inner = expr;
                }
                match inner {
                    Expr::BinaryExpr(BinaryExpr {
                        left,
                        op: Operator::Multiply,
                        right,
                    }) if matches!(
                        right.as_ref(),
                        Expr::Literal(v, _) if v.to_string() == "86400"
                    ) && left.get_type(schema).is_ok_and(|t| t.is_integer()) =>
                    {
                        Some(left.as_ref().clone())
                    }
                    _ => None,
                }
            };
            let add_days = |date: Expr, op: Operator, n: Expr| {
                let cast = |e: Expr, t: DataType| Expr::Cast(Cast::new(Box::new(e), t));
                let sum = Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(cast(cast(date, DataType::Int32), DataType::Int64)),
                    op,
                    Box::new(cast(n, DataType::Int64)),
                ));
                super::temporal::days_to_date(sum)
            };
            if lt == DataType::Date32
                && matches!(rt, DataType::Interval(_))
                && let Some(n) = days(&right)
            {
                return Ok(Transformed::yes(add_days(*left, op, n)));
            }
            if rt == DataType::Date32
                && matches!(lt, DataType::Interval(_))
                && op == Operator::Plus
                && let Some(n) = days(&left)
            {
                return Ok(Transformed::yes(add_days(*right, op, n)));
            }
            if date(&lt) && interval(&rt, &right) {
                Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(micros(*left)),
                    op,
                    right,
                ))))
            } else if interval(&lt, &left) && date(&rt) && op == Operator::Plus {
                Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    left,
                    op,
                    Box::new(micros(*right)),
                ))))
            } else {
                Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                    left,
                    op,
                    right,
                })))
            }
        }
        e => Ok(Transformed::no(e)),
    }
}

/// A timestamp cast to text in DuckDB's form (`2024-01-01 00:00:00+00`, not arrow's ISO `T`/`Z`).
fn timestamp_as_text(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let (inner, to) = match &e {
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            (expr, field.data_type())
        }
        _ => return Ok(Transformed::no(e)),
    };
    if !is_text(to) || !matches!(inner.get_type(schema)?, DataType::Timestamp(..)) {
        return Ok(Transformed::no(e));
    }
    let f = Arc::new(ScalarUDF::from(super::duckfns::TimestampText(
        Signature::user_defined(Volatility::Immutable),
    )));
    let text = Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
        f,
        vec![inner.as_ref().clone()],
    ));
    Ok(Transformed::yes(if *to == DataType::Utf8 {
        text
    } else {
        Expr::Cast(Cast::new(Box::new(text), to.clone()))
    }))
}

/// `to_timestamp` is TIMESTAMPTZ in DuckDB: microseconds, UTC. DataFusion's is nanoseconds with
/// no zone, which nuthatch's JSON prints differently and `date_trunc` reads differently.
fn timestamp_as_duckdb(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::ScalarFunction(f) = &e else {
        return Ok(Transformed::no(e));
    };
    if f.func.name() != "to_timestamp"
        || !matches!(
            e.get_type(schema)?,
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        )
    {
        return Ok(Transformed::no(e));
    }
    let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Ok(Transformed::yes(Expr::Cast(Cast::new(Box::new(e), utc))))
}

fn numeric(t: &DataType) -> bool {
    t.is_integer()
        || t.is_floating()
        || matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..))
}

/// `//` and `%` by zero where DuckDB might not evaluate them, left NULL as they were before DuckDB
/// raised: under `CASE`, `AND`, `OR`, `COALESCE` and the like, or `TRY`, which DuckDB evaluates
/// lazily and DataFusion eagerly (its simplifier turns a boolean `CASE` into `AND` and `OR`, which
/// evaluate both sides), and in a window function's arguments, which DuckDB evaluates only for the
/// rows that reach the window. Elsewhere an exact `//` or `%` by zero raises.
fn guard_zero(e: Expr, guarded: bool, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let lazy = match &e {
        Expr::Case(_) | Expr::WindowFunction(_) => true,
        Expr::BinaryExpr(b) => matches!(b.op, Operator::And | Operator::Or),
        Expr::ScalarFunction(f) => matches!(
            f.func.name(),
            "coalesce" | "ifnull" | "nvl" | "nvl2" | "nullif" | "try"
        ),
        // A subquery's plan is a node of its own.
        Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => {
            return Ok(Transformed::no(e));
        }
        _ => false,
    };
    let t = e.map_children(|c| guard_zero(c, guarded || lazy, schema))?;
    if !guarded {
        return Ok(t);
    }
    t.transform_data(|e| match e {
        Expr::ScalarFunction(f) if IntDiv::of(&f.func).is_some_and(|d| !d.guarded) => {
            let decimal = IntDiv::of(&f.func).is_some_and(|d| d.decimal);
            Ok(Transformed::yes(Expr::ScalarFunction(
                datafusion_expr::expr::ScalarFunction::new_udf(IntDiv::with(decimal, true), f.args),
            )))
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Modulo,
            right,
        }) => {
            let rt = right.get_type(schema)?;
            let exact = |t: &DataType| numeric(t) && !t.is_floating();
            if !exact(&rt) || !exact(&left.get_type(schema)?) {
                return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                    left,
                    op: Operator::Modulo,
                    right,
                })));
            }
            let divisor = Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
                datafusion_functions::core::nullif(),
                vec![*right, Expr::Literal(ScalarValue::new_zero(&rt)?, None)],
            ));
            Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                left,
                Operator::Modulo,
                Box::new(divisor),
            ))))
        }
        e => Ok(Transformed::no(e)),
    })
}

/// `%` between two DECIMALs is typed as DuckDB types it: both sides widen to the common DECIMAL,
/// whose scale is the larger scale and whose digits before the point are the larger count
/// (`DECIMAL(4,1) % DECIMAL(2,0)` is `DECIMAL(4,1)`). DataFusion's own result is the narrower
/// `DECIMAL(2,1)`. A common type past 38 digits is left to DataFusion.
fn modulo_common_decimal(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Modulo,
        right,
    }) = e
    else {
        return Ok(Transformed::no(e));
    };
    let (lt, rt) = (left.get_type(schema)?, right.get_type(schema)?);
    if let (DataType::Decimal128(lp, ls), DataType::Decimal128(rp, rs)) = (&lt, &rt) {
        let scale = (*ls).max(*rs);
        let digits = (i16::from(*lp) - i16::from(*ls)).max(i16::from(*rp) - i16::from(*rs));
        let precision = digits + i16::from(scale);
        if (1..=38).contains(&precision) && (lt != rt || precision != i16::from(*lp)) {
            let to = DataType::Decimal128(precision as u8, scale);
            let widen = |x: Box<Expr>, t: &DataType| {
                if *t == to {
                    x
                } else {
                    Box::new(Expr::Cast(Cast::new(x, to.clone())))
                }
            };
            return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                widen(left, &lt),
                Operator::Modulo,
                widen(right, &rt),
            ))));
        }
    }
    Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Modulo,
        right,
    })))
}

/// `x % 0` beside a float is NaN, as DuckDB's IEEE default has it, where Arrow's kernel refuses the
/// statement; the divisor becomes `CASE WHEN y = 0 THEN NaN ELSE y END`, and the kernel computes
/// `x % NaN`, which is NaN, and NULL for a NULL `x`. A non-zero literal divisor is left as written.
/// Between exact types the kernel's refusal stands: DuckDB raises `Division by zero` too.
fn modulo_by_zero(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Modulo,
        right,
    }) = e
    else {
        return Ok(Transformed::no(e));
    };
    let rt = right.get_type(schema)?;
    let float = rt.is_floating() || left.get_type(schema)?.is_floating();
    let zero = (float && numeric(&rt))
        .then(|| ScalarValue::new_zero(&rt))
        .transpose()?;
    let Some(zero) = zero.filter(|z| !matches!(right.as_ref(), Expr::Literal(v, _) if v != z))
    else {
        return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Modulo,
            right,
        })));
    };
    let nan = if rt == DataType::Float32 {
        ScalarValue::Float32(Some(f32::NAN))
    } else {
        ScalarValue::Float64(Some(f64::NAN))
    };
    let nan_type = nan.data_type();
    let other = if rt == nan_type {
        (*right).clone()
    } else {
        Expr::Cast(Cast::new(Box::new((*right).clone()), nan_type))
    };
    let divisor = Expr::Case(datafusion_expr::expr::Case::new(
        None,
        vec![(
            Box::new(Expr::BinaryExpr(BinaryExpr::new(
                right,
                Operator::Eq,
                Box::new(Expr::Literal(zero, None)),
            ))),
            Box::new(Expr::Literal(nan, None)),
        )],
        Some(Box::new(other)),
    ));
    Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
        left,
        Operator::Modulo,
        Box::new(divisor),
    ))))
}

/// A cast of a STRUCT to field names that match the source's only apart from case is refused.
/// DuckDB matches names case-insensitively (`{'a': [1]}::STRUCT(A INT[])` is `{'A': [1]}`);
/// Arrow matches them exactly and fills a field it does not find with NULL, so the value was lost.
fn struct_cast_case(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::Cast(c) = &e else {
        return Ok(Transformed::no(e));
    };
    let (DataType::Struct(to), DataType::Struct(from)) =
        (&c.field.data_type(), c.expr.get_type(schema)?)
    else {
        return Ok(Transformed::no(e));
    };
    let differs = to.iter().any(|t| {
        !from.iter().any(|f| f.name() == t.name())
            && from.iter().any(|f| f.name().eq_ignore_ascii_case(t.name()))
    });
    if differs {
        return plan_err!(
            "casting a STRUCT to field names that differ from its own in case is not supported here"
        );
    }
    Ok(Transformed::no(e))
}

/// `round(d, n)` of a DECIMAL with an `n` that is not a constant is refused. DuckDB's result type
/// is fixed by `n` when it binds, so it has no such function (`No function matches`); DataFusion
/// rounded each row to its own `n`.
fn round_decimal_by_column(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::ScalarFunction(f) = &e else {
        return Ok(Transformed::no(e));
    };
    if f.func.name() != "round" || f.args.len() != 2 {
        return Ok(Transformed::no(e));
    }
    let constant = |x: &Expr| {
        let mut x = x;
        while let Expr::Cast(c) = x {
            x = &c.expr;
        }
        matches!(x, Expr::Literal(..))
    };
    if !constant(&f.args[1])
        && matches!(
            f.args[0].get_type(schema)?,
            DataType::Decimal128(..) | DataType::Decimal256(..)
        )
    {
        return plan_err!(
            "round of a DECIMAL to a number of places that is not a constant is not supported here"
        );
    }
    Ok(Transformed::no(e))
}

/// `concat` of a list is refused. DataFusion's `concat` writes each argument as text and joins
/// them (`concat([42], [43])` was `[42][43]`), where DuckDB's joins the lists (`[42, 43]`) and
/// leaves a NULL list out; `list_concat` and `||` join lists.
fn concat_of_lists(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::ScalarFunction(f) = &e else {
        return Ok(Transformed::no(e));
    };
    if f.func.name() != "concat" {
        return Ok(Transformed::no(e));
    }
    for a in &f.args {
        // Coercion has cast a list to text by now; what was written is under the cast.
        let a = match a {
            Expr::Cast(c) => c.expr.as_ref(),
            a => a,
        };
        let list = matches!(
            a.get_type(schema)?,
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)
        );
        if list && f.args.len() == 1 {
            // The one list is the answer, as DuckDB's `concat([42])` is `[42]`.
            return Ok(Transformed::yes(a.clone()));
        }
        if list {
            return plan_err!(
                "concat of a list is not supported here; list_concat or || joins lists"
            );
        }
    }
    Ok(Transformed::no(e))
}

/// Arguments of one function that are ARRAYs of different sizes (`greatest`), or lists of arrays of
/// different sizes, are refused. DuckDB raises a
/// conversion error (`list_concat([[1,2,3]::INT[3]], [[5]::INT[1]])`); coercion here casts the
/// fixed-size lists to one list type and answers. The cast is looked through, as in `concat_of_lists`.
fn array_sizes_differ(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::ScalarFunction(f) = &e else {
        return Ok(Transformed::no(e));
    };
    if f.args.len() < 2 {
        return Ok(Transformed::no(e));
    }
    let (mut whole, mut nested) = (Vec::new(), Vec::new());
    for a in &f.args {
        let a = match a {
            Expr::Cast(c) => c.expr.as_ref(),
            a => a,
        };
        match a.get_type(schema)? {
            DataType::FixedSizeList(_, n) => whole.push(n),
            DataType::List(f) | DataType::LargeList(f) => {
                if let DataType::FixedSizeList(_, n) = f.data_type() {
                    nested.push(*n);
                }
            }
            _ => {}
        }
    }
    // `list_concat([1]::INT[1], [2, 3]::INT[2])` is a list. The sizes matter where the arrays are
    // compared (`greatest`) or sit beside a list of arrays, as its elements.
    let compared = matches!(f.func.name(), "greatest" | "least");
    let mut found = nested.clone();
    if compared || !nested.is_empty() {
        found.extend(whole);
    }
    if found.windows(2).any(|w| w[0] != w[1]) {
        return plan_err!(
            "Conversion Error: arrays of different sizes ({found:?}) in the arguments of {}",
            f.func.name()
        );
    }
    Ok(Transformed::no(e))
}

/// `contains(NULL, NULL)` is refused: DuckDB cannot choose between its string, list and map
/// overloads for two untyped NULLs and raises a binder error, where coercion here picks text and
/// answers NULL. A typed NULL (`contains(s, NULL)`) binds in DuckDB and is left alone.
fn contains_of_nulls(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::ScalarFunction(f) = &e else {
        return Ok(Transformed::no(e));
    };
    if f.func.name() != "contains" || f.args.len() != 2 {
        return Ok(Transformed::no(e));
    }
    let untyped =
        |a: &Expr| -> DFResult<bool> {
            let a = match a {
                Expr::Cast(c) => c.expr.as_ref(),
                a => a,
            };
            Ok(matches!(a, Expr::Literal(v, _) if v.is_null())
                && a.get_type(schema)? == DataType::Null)
        };
    if untyped(&f.args[0])? && untyped(&f.args[1])? {
        return plan_err!(
            "Binder Error: Could not choose a best candidate function for contains(NULL, NULL)"
        );
    }
    Ok(Transformed::no(e))
}

fn divide_as_double(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr {
        left,
        op: Operator::Divide,
        right,
    }) = e
    else {
        return Ok(Transformed::no(e));
    };
    let (lt, rt) = (left.get_type(schema)?, right.get_type(schema)?);
    if !numeric(&lt) || !numeric(&rt) || (lt == DataType::Float64 && rt == DataType::Float64) {
        return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Divide,
            right,
        })));
    }
    let f64 = |x: Box<Expr>, t: &DataType| {
        if *t == DataType::Float64 {
            *x
        } else {
            Expr::Cast(Cast::new(x, DataType::Float64))
        }
    };
    Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
        Box::new(f64(left, &lt)),
        Operator::Divide,
        Box::new(f64(right, &rt)),
    ))))
}

/// DuckDB's comparisons between text and other types, decided before DataFusion's coercion
/// inserts casts that would make a written `CAST` and an implicit one indistinguishable:
///
/// - ordering (`<`, `>`, `<=`, `>=`, `BETWEEN`) between text and a number is refused, as DuckDB
///   refuses it; equality casts, as DuckDB does, and DataFusion already agrees;
/// - text beside a boolean, or under `AND`/`OR`/`NOT`, is cast to BOOLEAN, as DuckDB casts it;
/// - `//` beside a DuckDB DECIMAL divides in DOUBLE ([`decimal_intdiv`]).
#[derive(Debug, Default)]
pub struct DuckComparisons;

impl AnalyzerRule for DuckComparisons {
    fn name(&self) -> &str {
        "duck_comparisons"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DFResult<LogicalPlan> {
        super::dag::transform_up(plan, comparisons).map(|t| t.data)
    }
}

/// One node, bottom-up. A node is re-derived where its own expressions changed or an input's schema
/// did (`below`). A union's schema was fixed when the SQL was planned, from the types before this
/// rule, and `recompute_schema` keeps it while the width is unchanged, so a union under a changed
/// input is rebuilt from its inputs instead.
fn comparisons(p: LogicalPlan, below: bool) -> DFResult<Transformed<LogicalPlan>> {
    let t = if let Some(n) = set_op_types(&p)? {
        Transformed::yes(n)
    } else if let Some(n) = union_floats(&p)? {
        Transformed::yes(n)
    } else if let LogicalPlan::Union(u) = p {
        if below {
            Transformed::yes(LogicalPlan::Union(
                datafusion_expr::logical_plan::Union::try_new_with_loose_types(u.inputs)?,
            ))
        } else {
            Transformed::no(LogicalPlan::Union(u))
        }
    } else {
        let schema = super::dag::input_schema(&p);
        let names_matter = matches!(
            p,
            LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)
        );
        // `//` and the rounding of a sum read what is below this node.
        let mut reads_below = false;
        p.apply_expressions(|e| {
            e.apply(|x| {
                reads_below |= rounds_to_whole(x)
                    || matches!(x, Expr::ScalarFunction(f) if f.func.name() == "burrmill_intdiv");
                Ok(if reads_below {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })
        })?;
        let inputs: Vec<LogicalPlan> = if reads_below {
            p.inputs().into_iter().cloned().collect()
        } else {
            vec![]
        };
        let inputs: Vec<&LogicalPlan> = inputs.iter().collect();
        let t = p.map_expressions(|e| {
            super::dag::keeping_name(e, names_matter, |e| {
                e.transform_up(|e| {
                    compare_as_duckdb(e, &schema)?
                        .transform_data(|e| decimal_intdiv(e, &schema, &inputs))?
                        .transform_data(|e| whole_of_hugeint_sum(e, &schema, &inputs))
                })
            })
        })?;
        if t.transformed || below {
            Transformed::yes(t.data.recompute_schema()?)
        } else {
            t
        }
    };
    Ok(t)
}

const DUP_ROW: &str = "__burrmill_dup";

/// A `UNION` column where a float meets any other number: DOUBLE in DuckDB, where DataFusion's
/// coercion makes a DECIMAL and casts the floats into it, binary error and all.
fn union_floats(p: &LogicalPlan) -> DFResult<Option<LogicalPlan>> {
    use datafusion_expr::LogicalPlanBuilder;
    let LogicalPlan::Union(u) = p else {
        return Ok(None);
    };
    let width = u.schema.fields().len();
    let doubles: Vec<bool> = (0..width)
        .map(|i| {
            let types: Vec<&DataType> = u
                .inputs
                .iter()
                .map(|x| x.schema().field(i).data_type())
                .collect();
            types.iter().all(|t| numeric(t) || t.is_null())
                && types.iter().any(|t| t.is_floating())
                && types.iter().any(|t| numeric(t) && **t != DataType::Float64)
        })
        .collect();
    if !doubles.contains(&true) {
        return Ok(None);
    }
    let inputs = u
        .inputs
        .iter()
        .map(|x| {
            let s = x.schema();
            let exprs: Vec<Expr> = (0..width)
                .map(|i| {
                    let (q, f) = s.qualified_field(i);
                    let c = Expr::Column(datafusion_common::Column::from((q, f)));
                    if doubles[i] && *f.data_type() != DataType::Float64 {
                        Expr::Cast(Cast::new(Box::new(c), DataType::Float64))
                            .alias_qualified(q.cloned(), f.name())
                    } else {
                        c
                    }
                })
                .collect();
            Ok(Arc::new(
                LogicalPlanBuilder::from(x.as_ref().clone())
                    .project(exprs)?
                    .build()?,
            ))
        })
        .collect::<DFResult<Vec<_>>>()?;
    Ok(Some(LogicalPlan::Union(
        datafusion_expr::logical_plan::Union::try_new_with_loose_types(inputs)?,
    )))
}

/// DuckDB's type for two integer columns meeting in a set operation, where literals do not adapt:
/// the wider of one signedness, and for mixed signs a signed type twice the unsigned width, which
/// past 64 bits is HUGEINT.
pub(super) fn duck_union(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    let bits = |t: &DataType| match t {
        Int8 | UInt8 => Some(8),
        Int16 | UInt16 => Some(16),
        Int32 | UInt32 => Some(32),
        Int64 | UInt64 => Some(64),
        _ => None,
    };
    let (x, y) = (bits(a)?, bits(b)?);
    let signed = |n: u32| match n {
        8 => Int8,
        16 => Int16,
        32 => Int32,
        64 => Int64,
        _ => Decimal128(38, 0),
    };
    Some(match (a.is_unsigned_integer(), b.is_unsigned_integer()) {
        (true, true) | (false, false) if x >= y => a.clone(),
        (true, true) | (false, false) => b.clone(),
        (true, false) => signed((2 * x).max(y)),
        (false, true) => signed((2 * y).max(x)),
    })
}

/// `INTERSECT` and `EXCEPT` are planned as a semi or anti join on every column, NULLs equal. Two
/// things are put right here. The join keeps the left side's types, where DuckDB gives each column
/// the pair's union type, so both sides are cast to it. And the `ALL` forms (no `Distinct` under
/// the left) were set operations, not bag ones: `EXCEPT ALL` removed every left row with a match
/// rather than one per match. Numbering each row within its duplicates on both sides, and joining
/// on that number too, keeps `min(m, n)` copies for `INTERSECT ALL` and `m - n` for `EXCEPT ALL`.
fn set_op_types(p: &LogicalPlan) -> DFResult<Option<LogicalPlan>> {
    use datafusion_common::NullEquality;
    use datafusion_expr::{ExprFunctionExt, JoinType, LogicalPlanBuilder};
    let LogicalPlan::Join(j) = p else {
        return Ok(None);
    };
    let (ls, rs) = (j.left.schema(), j.right.schema());
    if !matches!(j.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        || j.null_equality != NullEquality::NullEqualsNull
        || j.filter.is_some()
        || j.on.len() != ls.fields().len()
        || rs.fields().len() != ls.fields().len()
    {
        return Ok(None);
    }
    // Already rewritten: its keys carry the duplicate number.
    if ls.fields().iter().any(|f| f.name() == DUP_ROW) {
        return Ok(None);
    }
    let types: Vec<Option<DataType>> = ls
        .fields()
        .iter()
        .zip(rs.fields())
        .map(|(l, r)| {
            let (l, r) = (l.data_type(), r.data_type());
            // A float beside any other number is DOUBLE, as DuckDB has it; DataFusion makes DECIMAL.
            // Beside a DECIMAL (HUGEINT here), DataFusion's union type is DuckDB's too.
            let floats = numeric(l) && numeric(r) && (l.is_floating() || r.is_floating());
            floats
                .then_some(DataType::Float64)
                .or_else(|| duck_union(l, r))
                .or_else(|| {
                    (numeric(l) && numeric(r))
                        .then(|| {
                            datafusion_expr::type_coercion::binary::type_union_resolution(&[
                                l.clone(),
                                r.clone(),
                            ])
                        })
                        .flatten()
                })
                .filter(|t| t != l)
        })
        .collect();
    let bag = !matches!(j.left.as_ref(), LogicalPlan::Distinct(_));
    if types.iter().all(Option::is_none) && !bag {
        return Ok(None);
    }
    let side = |plan: &Arc<LogicalPlan>| -> DFResult<LogicalPlan> {
        let s = plan.schema();
        let exprs: Vec<Expr> = (0..s.fields().len())
            .map(|i| {
                let (q, f) = s.qualified_field(i);
                let c = Expr::Column(datafusion_common::Column::from((q, f)));
                match &types[i] {
                    Some(t) => Expr::Cast(Cast::new(Box::new(c), t.clone()))
                        .alias_qualified(q.cloned(), f.name()),
                    None => c,
                }
            })
            .collect();
        let b = LogicalPlanBuilder::from(plan.as_ref().clone()).project(exprs)?;
        if !bag {
            return b.build();
        }
        let s = b.schema().clone();
        let cols: Vec<Expr> = (0..s.fields().len())
            .map(|i| Expr::Column(datafusion_common::Column::from(s.qualified_field(i))))
            .collect();
        let rn = Expr::from(datafusion_expr::expr::WindowFunction::new(
            datafusion_expr::expr::WindowFunctionDefinition::WindowUDF(
                datafusion_functions_window::row_number::row_number_udwf(),
            ),
            vec![],
        ))
        .partition_by(cols)
        .build()?
        .alias(DUP_ROW);
        b.window(vec![rn])?.build()
    };
    let (left, right) = (side(&j.left)?, side(&j.right)?);
    let keys = |s: &DFSchema| -> Vec<datafusion_common::Column> {
        s.fields()
            .iter()
            .map(|f| datafusion_common::Column::from_name(f.name()))
            .collect()
    };
    let (lk, rk) = (keys(left.schema()), keys(right.schema()));
    let joined = LogicalPlanBuilder::from(left).join_detailed(
        right,
        j.join_type,
        (lk, rk),
        None,
        NullEquality::NullEqualsNull,
    )?;
    if !bag {
        return Ok(Some(joined.build()?));
    }
    let s = joined.schema().clone();
    let out: Vec<Expr> = (0..s.fields().len() - 1)
        .map(|i| Expr::Column(datafusion_common::Column::from(s.qualified_field(i))))
        .collect();
    Ok(Some(joined.project(out)?.build()?))
}

fn is_text(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8)
}

fn duck_name(t: &DataType, e: &Expr) -> String {
    match (t, e) {
        (t, Expr::Literal(..)) if t.is_integer() => "INTEGER_LITERAL".into(),
        (t, _) => super::errors::duck_type(&t.to_string()),
    }
}

fn as_bool(e: Expr) -> Expr {
    Expr::Cast(Cast::new(Box::new(e), DataType::Boolean))
}

/// DuckDB types an integer literal to fit the integer beside it (`UBIGINT - 1` stays UBIGINT);
/// DataFusion widens such a pair to DECIMAL(20,0), which nuthatch prints as a string.
/// An integer column, literal or cast, or `+ - * %` and negation of those: an expression whose
/// integer type coercion will not change.
fn plainly_integer(e: &Expr, schema: &DFSchema) -> DFResult<bool> {
    Ok(match e {
        Expr::Column(_) | Expr::Literal(..) => e.get_type(schema)?.is_integer(),
        Expr::Cast(c) => c.field.data_type().is_integer(),
        Expr::TryCast(c) => c.field.data_type().is_integer(),
        Expr::Negative(x) => plainly_integer(x, schema)?,
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Plus | Operator::Minus | Operator::Multiply | Operator::Modulo,
            right,
        }) => plainly_integer(left, schema)? && plainly_integer(right, schema)?,
        _ => false,
    })
}

/// DuckDB's binder refuses an integer literal beside a DATE or TIMESTAMP in an ordering comparison,
/// `BETWEEN`, `greatest`, `least` and `coalesce`; DataFusion makes the integer a date and answers.
/// (`=`, `<>` and `nullif` DuckDB binds as a cast that fails only on a row, so they are left.)
fn temporal_beside_integer(t: &DataType, v: &ScalarValue) -> DFResult<()> {
    if t.is_temporal() && v.data_type().is_integer() {
        return plan_err!(
            "Cannot compare values of type {t} and type INTEGER_LITERAL - an explicit cast is required"
        );
    }
    Ok(())
}

fn fit_literal(e: Expr, to: &DataType) -> Expr {
    match &e {
        Expr::Literal(v, meta)
            if v.data_type().is_integer() && to.is_integer() && v.data_type() != *to =>
        {
            match v.cast_to(to) {
                Ok(c) if !c.is_null() => Expr::Literal(c, meta.clone()),
                _ => e,
            }
        }
        _ => e,
    }
}

/// A float beside any other number among values that meet in one result: DuckDB makes all of them
/// DOUBLE. DataFusion agrees for integers, but mixed-sign integers become DECIMAL in its coercion,
/// after this has run, and DECIMAL beside a float stays DECIMAL there.
fn floats_win(exprs: &[&Expr], schema: &DFSchema) -> DFResult<bool> {
    let types = exprs
        .iter()
        .map(|e| e.get_type(schema))
        .collect::<DFResult<Vec<_>>>()?;
    Ok(types.iter().any(|t| t.is_floating())
        && types.iter().any(|t| t.is_numeric() && !t.is_floating()))
}

/// DuckDB's type for integer values meeting in one result, where they mix signedness and so
/// DataFusion would pick another (a literal having been fitted already): `None` where it agrees.
fn integer_union(exprs: &[&Expr], schema: &DFSchema) -> DFResult<Option<DataType>> {
    let mut types = Vec::new();
    let mut literal = false;
    for e in exprs {
        if let Expr::Literal(v, _) = e {
            literal |= v.data_type().is_integer();
            continue;
        }
        let t = e.get_type(schema)?;
        if t.is_null() {
            continue;
        }
        // A scale-0 DECIMAL is HUGEINT here: beside an integer, DuckDB's result is HUGEINT.
        if matches!(t, DataType::Decimal128(_, 0)) {
            types.push(t);
            continue;
        }
        if !t.is_integer() {
            return Ok(None);
        }
        types.push(t);
    }
    let huge = types
        .iter()
        .any(|t| matches!(t, DataType::Decimal128(_, 0)));
    if huge {
        return Ok((literal
            || types.iter().any(|t| t.is_integer())
            || types.iter().any(|t| *t != types[0]))
        .then_some(DataType::Decimal128(38, 0)));
    }
    let mixed = types.iter().any(|t| t.is_unsigned_integer())
        && types.iter().any(|t| t.is_signed_integer());
    if !mixed {
        return Ok(None);
    }
    Ok(types
        .iter()
        .skip(1)
        .try_fold(types[0].clone(), |a, b| duck_union(&a, b)))
}

fn cast_to(e: Expr, t: &DataType, schema: &DFSchema) -> DFResult<Expr> {
    let from = e.get_type(schema)?;
    if from == *t {
        return Ok(e);
    }
    let cast = Expr::Cast(Cast::new(Box::new(e), t.clone()));
    // An integer widened to meet a HUGEINT is a HUGEINT in DuckDB; unmarked, `//` would read
    // this cast as a written DECIMAL and divide in DOUBLE (#69).
    Ok(
        if from.is_integer() && matches!(t, DataType::Decimal128(_, 0)) {
            Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
                HugeintMark::udf(),
                vec![cast],
            ))
        } else {
            cast
        },
    )
}

fn as_double(e: Expr, schema: &DFSchema) -> DFResult<Expr> {
    Ok(match e.get_type(schema)? {
        t if t.is_numeric() && t != DataType::Float64 => {
            Expr::Cast(Cast::new(Box::new(e), DataType::Float64))
        }
        _ => e,
    })
}

/// The one integer type among `types` that is not a bare literal, if there is exactly one.
/// DuckDB's element type for `[...]` of integers. A literal takes the column's type when it
/// fits (`[5, block_number]` is UBIGINT); a negative beside an unsigned column does not, and the
/// list is HUGEINT. `None` when there is nothing to correct.
fn list_element_type(args: &[Expr], schema: &DFSchema) -> DFResult<Option<DataType>> {
    let refs: Vec<&Expr> = args.iter().collect();
    if let Some(t) = sole_integer(&refs, schema)? {
        let unfit = args.iter().any(|a| match a {
            Expr::Literal(v, _) if v.data_type().is_integer() => {
                !v.cast_to(&t).is_ok_and(|c| !c.is_null())
            }
            _ => false,
        });
        return Ok(Some(if unfit {
            DataType::Decimal128(38, 0)
        } else {
            t
        }));
    }
    integer_union(&refs, schema)
}

fn sole_integer(exprs: &[&Expr], schema: &DFSchema) -> DFResult<Option<DataType>> {
    let mut found: Option<DataType> = None;
    for e in exprs {
        if matches!(e, Expr::Literal(..)) {
            continue;
        }
        let t = e.get_type(schema)?;
        if !t.is_integer() {
            return Ok(None);
        }
        match &found {
            Some(f) if *f != t => return Ok(None),
            _ => found = Some(t),
        }
    }
    Ok(found)
}

fn compare_as_duckdb(e: Expr, schema: &DFSchema) -> DFResult<Transformed<Expr>> {
    // `/` is DOUBLE before coercion too: typed as integer division there, `round(x / 7, 1) - h`
    // beside a HUGEINT was cast to DECIMAL(20,0), and the fraction lost once `/` became DOUBLE.
    divide_as_double(e, schema)?.transform_data(|e| {
        let quiet = std::cell::Cell::new(false);
        let t = compare_inner(e, schema, &quiet)?;
        Ok(if quiet.get() {
            Transformed::yes(t.data)
        } else {
            t
        })
    })
}

/// `quiet` is set where a literal is fitted or a cast added on a path that otherwise reports no
/// change; comparing each node with a copy of itself instead made planning quadratic in depth.
fn compare_inner(
    e: Expr,
    schema: &DFSchema,
    quiet: &std::cell::Cell<bool>,
) -> DFResult<Transformed<Expr>> {
    let fit_literal = |e: Expr, to: &DataType| {
        let was = match &e {
            Expr::Literal(v, _) => Some(v.data_type()),
            _ => None,
        };
        let out = fit_literal(e, to);
        if matches!((&was, &out), (Some(w), Expr::Literal(v, _)) if v.data_type() != *w) {
            quiet.set(true);
        }
        out
    };
    // `avg` of integers: DataFusion's coercion casts the argument to DOUBLE and sums in floats,
    // inexact past 2^53, where DuckDB sums exactly. As DECIMAL(38,0), which holds any 64-bit
    // integer, it reaches the checked rule's exact average instead. Only for an argument that is
    // an integer on its face: before coercion a `CASE` or `round` can report an integer type it
    // will not keep, and the cast would round its fractions away.
    let exact_avg = |args: &mut Vec<Expr>| -> DFResult<bool> {
        match args.as_mut_slice() {
            // `avg(NULL)` is a NULL DOUBLE; DataFusion has no average of the NULL type.
            [a] if a.get_type(schema)? == DataType::Null => {
                *a = Expr::Cast(Cast::new(Box::new(a.clone()), DataType::Float64));
                Ok(true)
            }
            [a] if plainly_integer(a, schema)? => {
                *a = Expr::Cast(Cast::new(Box::new(a.clone()), DataType::Decimal128(38, 0)));
                Ok(true)
            }
            _ => Ok(false),
        }
    };
    let e = match e {
        Expr::AggregateFunction(mut f) if f.func.name() == "avg" => {
            if exact_avg(&mut f.params.args)? {
                return Ok(Transformed::yes(Expr::AggregateFunction(f)));
            }
            Expr::AggregateFunction(f)
        }
        Expr::WindowFunction(mut w) if matches!(&w.fun, datafusion_expr::expr::WindowFunctionDefinition::AggregateUDF(f) if f.name() == "avg") =>
        {
            if exact_avg(&mut w.params.args)? {
                return Ok(Transformed::yes(Expr::WindowFunction(w)));
            }
            Expr::WindowFunction(w)
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Plus
                    | Operator::Minus
                    | Operator::Multiply
                    | Operator::Modulo
                    | Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::Gt
                    | Operator::LtEq
                    | Operator::GtEq
            ) =>
        {
            // Types only where a literal is fitted: asking re-types the whole subtree, and at every
            // node of a long chain that made planning quadratic.
            let (l, r) = match (left.as_ref(), right.as_ref()) {
                (Expr::Literal(v, _), r) if !matches!(r, Expr::Literal(..)) => {
                    let rt = right.get_type(schema)?;
                    if matches!(
                        op,
                        Operator::Lt | Operator::Gt | Operator::LtEq | Operator::GtEq
                    ) {
                        temporal_beside_integer(&rt, v)?;
                    }
                    (fit_literal(*left, &rt), *right)
                }
                (l, Expr::Literal(v, _)) if !matches!(l, Expr::Literal(..)) => {
                    let lt = left.get_type(schema)?;
                    if matches!(
                        op,
                        Operator::Lt | Operator::Gt | Operator::LtEq | Operator::GtEq
                    ) {
                        temporal_beside_integer(&lt, v)?;
                    }
                    (*left, fit_literal(*right, &lt))
                }
                _ => (*left, *right),
            };
            Expr::BinaryExpr(BinaryExpr::new(Box::new(l), op, Box::new(r)))
        }
        // DuckDB fits integer literal bounds to the operand; DataFusion widens all three, which
        // for UBIGINT against a literal is DECIMAL(20,0).
        Expr::Between(mut b)
            if !matches!(*b.expr, Expr::Literal(..))
                && (matches!(*b.low, Expr::Literal(..))
                    || matches!(*b.high, Expr::Literal(..))) =>
        {
            let t = b.expr.get_type(schema)?;
            for bound in [b.low.as_ref(), b.high.as_ref()] {
                if let Expr::Literal(v, _) = bound {
                    temporal_beside_integer(&t, v)?;
                }
            }
            b.low = Box::new(fit_literal(*b.low, &t));
            b.high = Box::new(fit_literal(*b.high, &t));
            Expr::Between(b)
        }
        Expr::Case(mut c) => {
            let mut branches: Vec<&Expr> =
                c.when_then_expr.iter().map(|(_, t)| t.as_ref()).collect();
            if let Some(e) = &c.else_expr {
                branches.push(e);
            }
            // A DOUBLE among the branches makes the result DOUBLE, as DuckDB has it; DataFusion
            // would make DECIMAL beside DECIMAL-typed branches.
            if floats_win(&branches, schema)? {
                for (_, then) in c.when_then_expr.iter_mut() {
                    **then = as_double(then.as_ref().clone(), schema)?;
                }
                if let Some(e) = c.else_expr.as_mut() {
                    **e = as_double(e.as_ref().clone(), schema)?;
                }
                return Ok(Transformed::yes(Expr::Case(c)));
            }
            if let Some(t) = integer_union(&branches, schema)? {
                for (_, then) in c.when_then_expr.iter_mut() {
                    **then = cast_to(then.as_ref().clone(), &t, schema)?;
                }
                if let Some(e) = c.else_expr.as_mut() {
                    **e = cast_to(e.as_ref().clone(), &t, schema)?;
                }
                return Ok(Transformed::yes(Expr::Case(c)));
            }
            if let Some(t) = sole_integer(&branches, schema)? {
                for (_, then) in c.when_then_expr.iter_mut() {
                    **then = fit_literal(then.as_ref().clone(), &t);
                }
                if let Some(e) = c.else_expr.as_mut() {
                    **e = fit_literal(e.as_ref().clone(), &t);
                }
            }
            Expr::Case(c)
        }
        // The list stays as DataFusion typed it (a lambda was already bound to that), and the
        // indexed value is cast to DuckDB's element type. Rewriting the list itself disagrees
        // with the lambda.
        Expr::ScalarFunction(f)
            if f.func.name() == "array_element"
                && f.args.first().is_some_and(
                    |a| matches!(a, Expr::ScalarFunction(m) if m.func.name() == "make_array"),
                ) =>
        {
            let args = match &f.args[0] {
                Expr::ScalarFunction(m) => m.args.clone(),
                _ => unreachable!(),
            };
            match list_element_type(&args, schema)? {
                Some(t) => {
                    let expr = Expr::ScalarFunction(f);
                    if expr.get_type(schema).ok().as_ref() == Some(&t) {
                        expr
                    } else {
                        quiet.set(true);
                        Expr::Cast(Cast::new(Box::new(expr), t))
                    }
                }
                None => Expr::ScalarFunction(f),
            }
        }
        Expr::ScalarFunction(mut f)
            if matches!(
                f.func.name(),
                "coalesce" | "greatest" | "least" | "nullif" | "burrmill_intdiv" | "xor"
            ) =>
        {
            if matches!(f.func.name(), "greatest" | "least" | "coalesce")
                && f.args
                    .iter()
                    .any(|a| matches!(a, Expr::Literal(v, _) if v.data_type().is_integer()))
            {
                for a in &f.args {
                    if !matches!(a, Expr::Literal(..)) {
                        let t = a.get_type(schema)?;
                        for v in f.args.iter().filter_map(|x| {
                            if let Expr::Literal(v, _) = x {
                                Some(v)
                            } else {
                                None
                            }
                        }) {
                            temporal_beside_integer(&t, v)?;
                        }
                    }
                }
            }
            if !matches!(f.func.name(), "burrmill_intdiv" | "xor")
                && floats_win(&f.args.iter().collect::<Vec<_>>(), schema)?
            {
                f.args = f
                    .args
                    .into_iter()
                    .map(|a| as_double(a, schema))
                    .collect::<DFResult<_>>()?;
                return Ok(Transformed::yes(Expr::ScalarFunction(f)));
            }
            if f.func.name() != "burrmill_intdiv"
                && let Some(t) = integer_union(&f.args.iter().collect::<Vec<_>>(), schema)?
            {
                f.args = f
                    .args
                    .into_iter()
                    .map(|a| cast_to(a, &t, schema))
                    .collect::<DFResult<_>>()?;
                return Ok(Transformed::yes(Expr::ScalarFunction(f)));
            }
            let args: Vec<&Expr> = f.args.iter().collect();
            if let Some(t) = sole_integer(&args, schema)? {
                f.args = f.args.into_iter().map(|a| fit_literal(a, &t)).collect();
            }
            Expr::ScalarFunction(f)
        }
        e => e,
    };
    match e {
        Expr::BinaryExpr(BinaryExpr { left, op, right })
            if matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::Gt
                    | Operator::LtEq
                    | Operator::GtEq
                    | Operator::And
                    | Operator::Or
            ) =>
        {
            let (lt, rt) = (left.get_type(schema)?, right.get_type(schema)?);
            // A float beside a DECIMAL compares as DOUBLE in DuckDB; DataFusion goes to DECIMAL.
            let decimal =
                |t: &DataType| matches!(t, DataType::Decimal128(..) | DataType::Decimal256(..));
            let comparison = matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::Gt
                    | Operator::LtEq
                    | Operator::GtEq
            );
            if comparison && (lt.is_floating() && decimal(&rt) || decimal(&lt) && rt.is_floating())
            {
                let l = if decimal(&lt) {
                    Expr::Cast(Cast::new(left, DataType::Float64))
                } else {
                    *left
                };
                let r = if decimal(&rt) {
                    Expr::Cast(Cast::new(right, DataType::Float64))
                } else {
                    *right
                };
                return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(l),
                    op,
                    Box::new(r),
                ))));
            }
            let ordering = matches!(
                op,
                Operator::Lt | Operator::Gt | Operator::LtEq | Operator::GtEq
            );
            // A string literal beside a number is cast to its type while binding, as DuckDB's is.
            let literal = |e: &Expr| match e {
                Expr::Literal(
                    ScalarValue::Utf8(Some(s))
                    | ScalarValue::Utf8View(Some(s))
                    | ScalarValue::LargeUtf8(Some(s)),
                    _,
                ) => Some(s.clone()),
                _ => None,
            };
            let bound = |s: &str, t: &DataType| -> DFResult<Box<Expr>> {
                match super::fastcast::literal_as(s, t) {
                    Some(v) => Ok(Box::new(Expr::Literal(v, None))),
                    None => plan_err!(
                        "Conversion Error: Could not convert string '{s}' to {}",
                        super::errors::duck_type(&t.to_string())
                    ),
                }
            };
            if ordering
                && numeric(&lt)
                && let Some(s) = literal(&right)
            {
                return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    left,
                    op,
                    bound(&s, &lt)?,
                ))));
            }
            if ordering
                && numeric(&rt)
                && let Some(s) = literal(&left)
            {
                return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    bound(&s, &rt)?,
                    op,
                    right,
                ))));
            }
            if ordering && (is_text(&lt) && numeric(&rt) || numeric(&lt) && is_text(&rt)) {
                return plan_err!(
                    "Binder Error: Cannot compare values of type {} and type {} - an explicit cast \
                     is required",
                    duck_name(&lt, &left),
                    duck_name(&rt, &right)
                );
            }
            // A VARCHAR column is not cast to a date or timestamp to compare; a string literal is.
            let temporal = |t: &DataType| {
                matches!(
                    t,
                    DataType::Date32 | DataType::Date64 | DataType::Timestamp(..)
                )
            };
            if ordering
                && (is_text(&lt) && literal(&left).is_none() && temporal(&rt)
                    || temporal(&lt) && is_text(&rt) && literal(&right).is_none())
            {
                return plan_err!(
                    "Binder Error: Cannot compare values of type {} and type {} - an explicit cast \
                     is required",
                    duck_name(&lt, &left),
                    duck_name(&rt, &right)
                );
            }
            let boolean = matches!(op, Operator::And | Operator::Or)
                || matches!(op, Operator::Eq | Operator::NotEq)
                    && (lt == DataType::Boolean || rt == DataType::Boolean);
            if boolean && (is_text(&lt) || is_text(&rt)) {
                let l = if is_text(&lt) { as_bool(*left) } else { *left };
                let r = if is_text(&rt) {
                    as_bool(*right)
                } else {
                    *right
                };
                return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(l),
                    op,
                    Box::new(r),
                ))));
            }
            Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                left,
                op,
                right,
            })))
        }
        Expr::Between(b) => {
            let (t, lo, hi) = (
                b.expr.get_type(schema)?,
                b.low.get_type(schema)?,
                b.high.get_type(schema)?,
            );
            if is_text(&t) && (numeric(&lo) || numeric(&hi))
                || numeric(&t) && (is_text(&lo) || is_text(&hi))
            {
                let other = if numeric(&lo) || is_text(&lo) && numeric(&t) {
                    (&lo, &b.low)
                } else {
                    (&hi, &b.high)
                };
                let (a, bn) = if is_text(&t) {
                    ("VARCHAR".to_string(), duck_name(other.0, other.1))
                } else {
                    (duck_name(&t, &b.expr), "VARCHAR".to_string())
                };
                return plan_err!(
                    "Binder Error: Cannot mix values of type {a} and {bn} in BETWEEN clause - an \
                     explicit cast is required"
                );
            }
            Ok(Transformed::no(Expr::Between(b)))
        }
        Expr::InList(mut l) => {
            let t = l.expr.get_type(schema)?;
            let types = l
                .list
                .iter()
                .map(|x| x.get_type(schema))
                .collect::<DFResult<Vec<_>>>()?;
            if t == DataType::Boolean {
                if let Some(n) = types.iter().find(|x| numeric(x)) {
                    l.expr = Box::new(Expr::Cast(Cast::new(l.expr, n.clone())));
                    return Ok(Transformed::yes(Expr::InList(l)));
                }
            } else if numeric(&t) && types.contains(&DataType::Boolean) {
                l.list = l
                    .list
                    .into_iter()
                    .zip(types)
                    .map(|(x, xt)| {
                        if xt == DataType::Boolean {
                            Expr::Cast(Cast::new(Box::new(x), t.clone()))
                        } else {
                            x
                        }
                    })
                    .collect();
                return Ok(Transformed::yes(Expr::InList(l)));
            }
            Ok(Transformed::no(Expr::InList(l)))
        }
        Expr::Not(x) if is_text(&x.get_type(schema)?) => {
            Ok(Transformed::yes(Expr::Not(Box::new(as_bool(*x)))))
        }
        e => Ok(Transformed::no(e)),
    }
}

/// A boolean compared with a number is read as the number, `true` as 1, so `2 = true` is false
/// and `2 > false` true. Done while the SQL is planned, because DataFusion types a `SELECT` list
/// there and refuses `Int64 = Boolean` before any analyzer rule could cast it.
#[derive(Debug)]
pub struct DuckPlanner;

impl datafusion_expr::planner::ExprPlanner for DuckPlanner {
    fn plan_binary_op(
        &self,
        mut e: datafusion_expr::planner::RawBinaryExpr,
        schema: &DFSchema,
    ) -> DFResult<datafusion_expr::planner::PlannerResult<datafusion_expr::planner::RawBinaryExpr>>
    {
        use datafusion_expr::planner::PlannerResult;
        use sqlparser::ast::BinaryOperator as B;
        if e.op == B::StringConcat {
            return list_concat(e, schema);
        }
        if !matches!(e.op, B::Eq | B::NotEq | B::Lt | B::Gt | B::LtEq | B::GtEq) {
            return Ok(PlannerResult::Original(e));
        }
        let (Ok(lt), Ok(rt)) = (e.left.get_type(schema), e.right.get_type(schema)) else {
            return Ok(PlannerResult::Original(e));
        };
        // Through BIGINT: arrow casts a boolean to integers and floats but not to DECIMAL.
        let as_number = |b: Expr, t: DataType| {
            let i = Expr::Cast(Cast::new(Box::new(b), DataType::Int64));
            if t == DataType::Int64 {
                i
            } else {
                Expr::Cast(Cast::new(Box::new(i), t))
            }
        };
        if lt == DataType::Boolean && numeric(&rt) {
            e.left = as_number(e.left, rt);
        } else if rt == DataType::Boolean && numeric(&lt) {
            e.right = as_number(e.right, lt);
        }
        Ok(PlannerResult::Original(e))
    }
}

/// `list || list` is NULL where either list is, as DuckDB has it; DataFusion's concatenation skips
/// a NULL list and appends a NULL element (`[1, 2] || NULL` was `[1, 2, NULL]`). Planned as
/// DataFusion plans it, under a test of both sides.
fn list_concat(
    e: datafusion_expr::planner::RawBinaryExpr,
    schema: &DFSchema,
) -> DFResult<datafusion_expr::planner::PlannerResult<datafusion_expr::planner::RawBinaryExpr>> {
    use datafusion_expr::planner::{ExprPlanner, PlannerResult};
    let list = |t: &DataType| {
        matches!(
            t,
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..)
        )
    };
    let (Ok(lt), Ok(rt)) = (e.left.get_type(schema), e.right.get_type(schema)) else {
        return Ok(PlannerResult::Original(e));
    };
    if !((list(&lt) && (list(&rt) || rt.is_null())) || (list(&rt) && lt.is_null())) {
        return Ok(PlannerResult::Original(e));
    }
    let (l, r) = (e.left.clone(), e.right.clone());
    match datafusion_functions_nested::planner::NestedFunctionPlanner.plan_binary_op(e, schema)? {
        PlannerResult::Planned(concat) => {
            let t = if list(&lt) { lt } else { rt };
            Ok(PlannerResult::Planned(Expr::Case(
                datafusion_expr::expr::Case {
                    expr: None,
                    when_then_expr: vec![(
                        Box::new(l.is_null().or(r.is_null())),
                        Box::new(Expr::Literal(ScalarValue::try_from(&t)?, None)),
                    )],
                    else_expr: Some(Box::new(concat)),
                },
            )))
        }
        original => Ok(original),
    }
}

/// `burrmill_round_int(x)`: `x` rounded to a whole number as DuckDB rounds it when casting to an
/// integer: half to even for floats, half away from zero for decimals. Arrow's cast truncates.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RoundInt {
    sig: Signature,
}

impl RoundInt {
    pub fn udf() -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
        }))
    }
}

impl ScalarUDFImpl for RoundInt {
    fn name(&self) -> &str {
        "burrmill_round_int"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> DFResult<Vec<DataType>> {
        match args {
            [DataType::Float32] | [DataType::Float16] => Ok(vec![DataType::Float64]),
            [t @ (DataType::Float64 | DataType::Decimal128(..))] => Ok(vec![t.clone()]),
            _ => plan_err!("burrmill_round_int takes a float or a decimal"),
        }
    }
    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        Ok(args[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        use arrow::array::{Decimal128Array, Float64Array};
        use arrow::datatypes::Float64Type;
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let out: ArrayRef = match a.data_type() {
            DataType::Float64 => Arc::new(
                a.as_primitive::<Float64Type>()
                    .iter()
                    .map(|v| v.map(f64::round_ties_even))
                    .collect::<Float64Array>(),
            ),
            DataType::Decimal128(p, s) => {
                // A negative scale is already whole (#476); `as u32` made it a power past i128.
                let Some(unit) = u32::try_from(*s).map_or(Some(1), |s| 10i128.checked_pow(s))
                else {
                    return exec_err!("burrmill_round_int: unsupported scale {s}");
                };
                let mut out = Vec::with_capacity(a.len());
                for v in a.as_primitive::<Decimal128Type>().iter() {
                    out.push(match v {
                        None => None,
                        Some(v) => {
                            let (q, r) = (v / unit, v % unit);
                            // In u128: twice a remainder under 10^38 is past i128.
                            let q = if r.unsigned_abs() * 2 >= unit.unsigned_abs() {
                                q + r.signum()
                            } else {
                                q
                            };
                            match q.checked_mul(unit) {
                                Some(x) => Some(x),
                                None => {
                                    return Err(super::errors::overflow(format!(
                                        "Overflow rounding {v} to a whole number"
                                    )));
                                }
                            }
                        }
                    });
                }
                Arc::new(Decimal128Array::from(out).with_precision_and_scale(*p, *s)?)
            }
            t => return exec_err!("burrmill_round_int: unsupported {t}"),
        };
        if scalar {
            Ok(ColumnarValue::Scalar(
                datafusion_common::ScalarValue::try_from_array(&out, 0)?,
            ))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

/// A cast from a float or a scaled decimal to an integer rounds first, as DuckDB's does.
fn round_before_int_cast(
    e: Expr,
    schema: &DFSchema,
    round: &Arc<ScalarUDF>,
) -> DFResult<Transformed<Expr>> {
    let (inner, to, try_) = match &e {
        Expr::Cast(Cast { expr, field }) => (expr, field.data_type().clone(), false),
        Expr::TryCast(TryCast { expr, field }) => (expr, field.data_type().clone(), true),
        _ => return Ok(Transformed::no(e)),
    };
    if !to.is_integer() {
        return Ok(Transformed::no(e));
    }
    let from = inner.get_type(schema)?;
    let needs = from.is_floating() || matches!(from, DataType::Decimal128(_, s) if s > 0);
    if !needs
        || matches!(inner.as_ref(), Expr::ScalarFunction(f) if f.func.name() == "burrmill_round_int")
    {
        return Ok(Transformed::no(e));
    }
    let rounded = Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
        Arc::clone(round),
        vec![inner.as_ref().clone()],
    ));
    Ok(Transformed::yes(if try_ {
        Expr::TryCast(TryCast::new(Box::new(rounded), to))
    } else {
        Expr::Cast(Cast::new(Box::new(rounded), to))
    }))
}

/// `burrmill_hugeint(CAST(x AS DECIMAL(38,0)))`, the marker the parse leaves on a HUGEINT cast:
/// from a float the value is rounded half to even first, as DuckDB's `nearbyint` does, and either
/// way the marker goes.
fn hugeint_rounding(
    e: Expr,
    schema: &DFSchema,
    round: &Arc<ScalarUDF>,
) -> DFResult<Transformed<Expr>> {
    let Expr::ScalarFunction(f) = &e else {
        return Ok(Transformed::no(e));
    };
    if f.func.name() != "burrmill_hugeint" {
        return Ok(Transformed::no(e));
    }
    let [arg] = f.args.as_slice() else {
        return plan_err!("burrmill_hugeint takes one argument");
    };
    let rounded = |inner: &Expr| {
        Box::new(Expr::ScalarFunction(
            datafusion_expr::expr::ScalarFunction::new_udf(Arc::clone(round), vec![inner.clone()]),
        ))
    };
    Ok(Transformed::yes(match arg {
        Expr::Cast(Cast { expr, field }) if expr.get_type(schema)?.is_floating() => {
            Expr::Cast(Cast::new(rounded(expr), field.data_type().clone()))
        }
        Expr::TryCast(TryCast { expr, field }) => {
            let source = if expr.get_type(schema)?.is_floating() {
                *rounded(expr)
            } else if is_text(&expr.get_type(schema)?) {
                expr.as_ref().clone()
            } else {
                return Ok(Transformed::yes(arg.clone()));
            };
            let marked = Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
                super::fastcast::HugeintSource::udf(false),
                vec![source],
            ));
            Expr::TryCast(TryCast::new(Box::new(marked), field.data_type().clone()))
        }
        other => other.clone(),
    }))
}

/// `TRY_CAST(x AS HUGEINT) IS [NOT] NULL` over text or a float, answered for DuckDB's whole HUGEINT rather than
/// refused where the value itself could not be held.
fn hugeint_null_test(e: Expr) -> DFResult<Transformed<Expr>> {
    let (inner, null) = match &e {
        Expr::IsNull(x) => (x, true),
        Expr::IsNotNull(x) => (x, false),
        _ => return Ok(Transformed::no(e)),
    };
    let Expr::TryCast(TryCast { expr, .. }) = inner.as_ref() else {
        return Ok(Transformed::no(e));
    };
    let Expr::ScalarFunction(f) = expr.as_ref() else {
        return Ok(Transformed::no(e));
    };
    if f.func.name() != super::fastcast::HUGEINT_SOURCE {
        return Ok(Transformed::no(e));
    }
    let fits = Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
        super::fastcast::HugeintSource::udf(true),
        f.args.clone(),
    ));
    Ok(Transformed::yes(if null { !fits } else { fits }))
}

/// Marks a cast written as HUGEINT until [`hugeint_rounding`] takes it off; returns its argument.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct HugeintMark {
    sig: Signature,
}

impl HugeintMark {
    pub fn udf() -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
        }))
    }
}

impl ScalarUDFImpl for HugeintMark {
    fn name(&self) -> &str {
        "burrmill_hugeint"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> DFResult<Vec<DataType>> {
        Ok(args.to_vec())
    }
    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        Ok(args[0].clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        Ok(args.args[0].clone())
    }
}

/// DuckDB's `from_hex(text)`: the bytes a hex string spells, an odd length padded with a leading
/// zero (`abc` is `0a bc`), a bad digit refused, as measured against DuckDB.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromHex {
    sig: Signature,
}

impl FromHex {
    pub fn udf() -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
        }))
    }
}

impl ScalarUDFImpl for FromHex {
    fn name(&self) -> &str {
        "from_hex"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> DFResult<Vec<DataType>> {
        match args {
            [DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 | DataType::Null] => {
                Ok(vec![DataType::Utf8])
            }
            _ => plan_err!("from_hex takes one text argument"),
        }
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Binary)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        use arrow::array::BinaryBuilder;
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let a = a.as_string::<i32>();
        let mut out = BinaryBuilder::with_capacity(a.len(), 0);
        let digit = |c: u8| -> DFResult<u8> {
            (c as char).to_digit(16).map(|d| d as u8).ok_or_else(|| {
                datafusion_common::DataFusionError::Execution(format!(
                    "Invalid Input Error: Invalid input for hex digit: {}",
                    c as char
                ))
            })
        };
        let mut buf = Vec::new();
        for i in 0..a.len() {
            if a.is_null(i) {
                out.append_null();
                continue;
            }
            let s = a.value(i).as_bytes();
            buf.clear();
            let rest = if s.len() % 2 == 1 {
                buf.push(digit(s[0])?);
                &s[1..]
            } else {
                s
            };
            for pair in rest.chunks(2) {
                buf.push((digit(pair[0])? << 4) | digit(pair[1])?);
            }
            out.append_value(&buf);
        }
        let out: ArrayRef = Arc::new(out.finish());
        Ok(if scalar {
            ColumnarValue::Scalar(datafusion_common::ScalarValue::try_from_array(&out, 0)?)
        } else {
            ColumnarValue::Array(out)
        })
    }
}

/// `decode`: DuckDB's one-argument form, bytes to text, refused unless valid UTF-8. The
/// two-argument form stays DataFusion's own `decode(x, encoding)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Decode {
    sig: Signature,
    inner: Arc<ScalarUDF>,
}

impl Decode {
    pub fn udf(inner: Arc<ScalarUDF>) -> Arc<ScalarUDF> {
        Arc::new(ScalarUDF::from(Self {
            sig: Signature::user_defined(Volatility::Immutable),
            inner,
        }))
    }
}

impl ScalarUDFImpl for Decode {
    fn name(&self) -> &str {
        "decode"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn coerce_types(&self, args: &[DataType]) -> DFResult<Vec<DataType>> {
        match args {
            [DataType::Binary | DataType::BinaryView | DataType::LargeBinary | DataType::Null] => {
                Ok(vec![DataType::Binary])
            }
            [_] => plan_err!("decode takes a BLOB"),
            _ => self.inner.coerce_types(args),
        }
    }
    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        match args {
            [_] => Ok(DataType::Utf8),
            _ => self.inner.return_type(args),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 1 {
            return self.inner.invoke_with_args(args);
        }
        use arrow::array::StringBuilder;
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let a = a.as_binary::<i32>();
        let mut out = StringBuilder::new();
        for i in 0..a.len() {
            if a.is_null(i) {
                out.append_null();
                continue;
            }
            match std::str::from_utf8(a.value(i)) {
                Ok(s) => out.append_value(s),
                Err(_) => {
                    return exec_err!(
                        "Conversion Error: Failure in decode: could not convert blob to UTF8 string, the blob contained invalid UTF8 characters."
                    );
                }
            }
        }
        let out: ArrayRef = Arc::new(out.finish());
        Ok(if scalar {
            ColumnarValue::Scalar(datafusion_common::ScalarValue::try_from_array(&out, 0)?)
        } else {
            ColumnarValue::Array(out)
        })
    }
}

/// A constant offset in a window frame, `RANGE BETWEEN 1 + 1 PRECEDING`, as the integer it is:
/// DataFusion reads only a literal there, and DuckDB folds the sum before it binds the frame
/// (test/sql/sql_export/range_folded_offset.test:16). Only `+`, `-` and `*` over unsigned integer
/// literals, and only a result that fits and is not negative.
fn fold_frame_offsets(w: &mut sq::WindowSpec) {
    fn fold(e: &SqlExpr) -> Option<u64> {
        match e {
            SqlExpr::Nested(inner) => fold(inner),
            SqlExpr::Value(v) => match &v.value {
                sq::Value::Number(n, false) if n.bytes().all(|b| b.is_ascii_digit()) => {
                    n.parse().ok()
                }
                _ => None,
            },
            SqlExpr::BinaryOp { left, op, right } => {
                let (l, r) = (fold(left)?, fold(right)?);
                match op {
                    BinaryOperator::Plus => l.checked_add(r),
                    BinaryOperator::Minus => l.checked_sub(r),
                    BinaryOperator::Multiply => l.checked_mul(r),
                    _ => None,
                }
            }
            _ => None,
        }
    }
    let Some(frame) = w.window_frame.as_mut() else {
        return;
    };
    let bounds = std::iter::once(&mut frame.start_bound).chain(frame.end_bound.as_mut());
    for b in bounds {
        if let sq::WindowFrameBound::Preceding(Some(e)) | sq::WindowFrameBound::Following(Some(e)) =
            b
            && matches!(e.as_ref(), SqlExpr::BinaryOp { .. } | SqlExpr::Nested(_))
            && let Some(n) = fold(e)
            && i64::try_from(n).is_ok()
        {
            **e = SqlExpr::Value(sq::Value::Number(n.to_string(), false).into());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Known;

    #[test]
    fn duckdb_binder_refusals() {
        for (sql, message) in [
            (
                "SELECT * FROM (VALUES (1)) t(\"\")",
                "column alias cannot be empty",
            ),
            ("SELECT 1 'x'", "a string alias needs AS"),
            (
                "SELECT a.x, b.x FROM a, b ORDER BY x",
                "Ambiguous reference to column name in ORDER BY",
            ),
        ] {
            let err = super::parse_statements(sql).unwrap_err().to_string();
            assert!(err.contains(message), "{sql}: {err}");
        }

        let engine = crate::Engine::open_empty().unwrap();
        let err = engine
            .sql("SELECT s < DATE '2000-01-02' FROM (VALUES ('2000-01-01')) t(s)")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("Cannot compare values of type VARCHAR and type DATE"),
            "{err}"
        );
    }

    #[test]
    fn a_parse_stops_once_its_token_is_cancelled() {
        let columns: Vec<String> = (0..600).map(|i| format!("{i} AS c{i}")).collect();
        let sql = format!("SELECT {}", columns.join(", "));
        assert!(super::parse_statements_until(&sql, None).is_ok());
        let token = crate::CancelToken::under(&[], Some(std::time::Instant::now()));
        let err = super::parse_statements_until(&sql, Some(&token)).unwrap_err();
        assert!(matches!(err, crate::BurrmillError::Cancelled), "{err}");
    }

    #[test]
    fn a_keyword_is_looked_for_in_any_case_and_never_ruled_out_in_other_text() {
        use super::may_hold_keyword as may;
        assert!(may("select 1 UNION all select 2", &["union"]));
        assert!(may("SELECT 1 UnIoN SELECT 2", &["union"]));
        assert!(!may("SELECT a FROM t", &["union", "asof"]));
        // sqlparser matches a keyword upper-cased, and `ı` upper-cases to `I`.
        assert_eq!("UNıON".to_uppercase(), "UNION");
        assert!(may("SELECT 1 UNıON SELECT 2", &["union"]));
    }

    /// `FROM t` wherever a SELECT may stand, and `inspect::parse` hands a walk the same statement
    /// the engine runs (#475).
    #[test]
    fn from_first_is_a_star_wherever_it_stands_and_inspect_sees_it_so() {
        for (sql, runs) in [
            ("FROM t", "SELECT * FROM t"),
            ("FROM t AS s LIMIT 5", "SELECT * FROM t AS s LIMIT 5"),
            ("FROM t SELECT a", "SELECT a FROM t"),
            ("(FROM t)", "(SELECT * FROM t)"),
            (
                "WITH x AS (FROM t) FROM x",
                "WITH x AS (SELECT * FROM t) SELECT * FROM x",
            ),
            (
                "FROM t UNION ALL FROM t",
                "SELECT * FROM t UNION ALL SELECT * FROM t",
            ),
            (
                "SELECT a FROM t UNION ALL (FROM t SELECT a)",
                "SELECT a FROM t UNION ALL (SELECT a FROM t)",
            ),
            (
                "SELECT a FROM t WHERE a IN (FROM t SELECT a)",
                "SELECT a FROM t WHERE a IN (SELECT a FROM t)",
            ),
        ] {
            let (stmt, _) = super::parse(sql, &Known::default(), false, &Default::default())
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(stmt.to_string(), runs, "{sql}");
            let walked = crate::inspect::parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(walked.len(), 1, "{sql}");
            assert_eq!(walked[0].to_string(), runs, "{sql}");
        }
    }

    fn cols(c: &[&str]) -> Vec<String> {
        c.iter().map(|s| s.to_string()).collect()
    }

    /// Tables added, replaced and removed one at a time leave the names a rebuild would give,
    /// including two tables whose names differ only in case.
    #[test]
    fn names_kept_as_tables_change_are_the_names_rebuilt() {
        let mut k = Known::default();
        k.add_table("Bets", cols(&["Id", "amount"]));
        k.add_table("bets", cols(&["id", "Total"]));
        k.add_table("users", cols(&["Id"]));
        k.remove_table("users", &cols(&["Id"]));
        k.add_table("users", cols(&["address"]));
        k.remove_table("bets", &cols(&["id", "Total"]));
        let rebuilt = Known::of_tables([
            ("Bets", cols(&["Id", "amount"])),
            ("users", cols(&["address"])),
        ]);
        assert_eq!(*k.base, *rebuilt.base);
        assert_eq!(k.columns("bets"), Some(cols(&["Id", "amount"])));
    }

    /// Each name the grammar offers the model is one the dialect rewrites: none survives a parse
    /// as the call the model wrote.
    #[test]
    fn every_duckdb_spelling_is_rewritten() {
        for name in super::DUCKDB_SPELLINGS {
            let rewritten = (1..=3).any(|n| {
                let args = ["a", "b", "c"][..n].join(", ");
                let sql = format!("SELECT {name}({args}) FROM t");
                let (stmt, _) =
                    super::parse(&sql, &Known::default(), false, &Default::default()).unwrap();
                !stmt
                    .to_string()
                    .to_ascii_lowercase()
                    .contains(&format!("{name}("))
            });
            assert!(rewritten, "{name} reaches the planner as written");
        }
    }
}
