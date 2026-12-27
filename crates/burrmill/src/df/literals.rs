//! DuckDB joins two string literals with a newline between them (`'foo'` newline `'bar'` is
//! `'foobar'`) and nothing else: on one line, past a block comment or after a dollar-quoted
//! literal the second is a syntax error. sqlparser read the second as the first's alias, so
//! `SELECT 'foo'` newline `'bar'` was `foo` named `bar`, and the cases that are errors were
//! answers.

use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer, Whitespace};

use super::dialect::Duck;
use crate::error::{BurrmillError, Result};

/// A literal that may be followed by another: its closing quote is the last byte.
fn extendable(t: &Token) -> bool {
    matches!(
        t,
        Token::SingleQuotedString(_)
            | Token::NationalStringLiteral(_)
            | Token::EscapedStringLiteral(_)
            | Token::HexStringLiteral(_)
            | Token::SingleQuotedByteStringLiteral(_)
    )
}

fn literal(t: &Token) -> bool {
    extendable(t)
        || matches!(
            t,
            Token::DollarQuotedString(_) | Token::UnicodeStringLiteral(_)
        )
}

/// Byte offsets of each line's start, for a span's line and column (columns count characters).
fn offsets(sql: &str) -> Vec<usize> {
    let mut v = vec![0, 0];
    v.extend(sql.match_indices('\n').map(|(i, _)| i + 1));
    v
}

fn at(sql: &str, lines: &[usize], line: u64, column: u64) -> Option<usize> {
    let start = *lines.get(usize::try_from(line).ok()?)?;
    let skip = usize::try_from(column.checked_sub(1)?).ok()?;
    let rest = sql.get(start..)?;
    match rest.char_indices().nth(skip) {
        Some((i, _)) => Some(start + i),
        None => (rest.chars().count() == skip).then_some(sql.len()),
    }
}

/// The end of the number written at `from`, where `_` may stand between two digits: `1_000.000_5e1_0`.
fn number_end(b: &[u8], from: usize) -> usize {
    let digits = |mut i: usize| {
        while let Some(c) = b.get(i) {
            let separator = *c == b'_'
                && i > 0
                && b[i - 1].is_ascii_digit()
                && b.get(i + 1).is_some_and(u8::is_ascii_digit);
            if c.is_ascii_digit() || separator {
                i += 1;
            } else {
                break;
            }
        }
        i
    };
    let mut i = digits(from);
    if b.get(i) == Some(&b'.') {
        i = digits(i + 1);
    }
    if matches!(b.get(i), Some(b'e' | b'E')) {
        let sign = usize::from(matches!(b.get(i + 1), Some(b'+' | b'-')));
        let after = digits(i + 1 + sign);
        if after > i + 1 + sign {
            i = after;
        }
    }
    i
}

/// `sql` with each number written with digit separators, as `1_000`, written without them.
/// DuckDB reads one `_` between digits; sqlparser ended the number at it and took the rest as an
/// alias, so `SELECT 1_000_000` was 1.
pub(crate) fn strip_separators(sql: &str) -> String {
    if !sql.contains('_') || !sql.bytes().any(|b| b.is_ascii_digit()) {
        return sql.to_string();
    }
    let Ok(tokens) = Tokenizer::new(&Duck, sql).tokenize_with_location() else {
        return sql.to_string();
    };
    let lines = offsets(sql);
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0;
    for t in &tokens {
        if !matches!(t.token, Token::Number(..)) {
            continue;
        }
        let Some(from) = at(sql, &lines, t.span.start.line, t.span.start.column) else {
            return sql.to_string();
        };
        if from < copied
            || b.get(from) == Some(&b'0')
                && matches!(
                    b.get(from + 1),
                    Some(b'x' | b'X' | b'b' | b'B' | b'o' | b'O')
                )
        {
            continue;
        }
        let to = number_end(b, from);
        if sql[from..to].contains('_') {
            out.push_str(&sql[copied..from]);
            out.push_str(&sql[from..to].replace('_', ""));
            copied = to;
        }
    }
    out.push_str(&sql[copied..]);
    out
}

/// Whether the quote at `from` opens an `E'..'` literal that the tokenizer left as the word `E`.
fn escape_prefix(sql: &str, from: usize) -> bool {
    let before = &sql.as_bytes()[..from];
    matches!(before.last(), Some(b'E' | b'e'))
        && !before
            .len()
            .checked_sub(2)
            .and_then(|i| before.get(i))
            .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

/// `sql` with each run of literals DuckDB concatenates written as one, or the syntax error
/// DuckDB gives for a second literal it does not.
pub(crate) fn join_adjacent(sql: &str) -> Result<String> {
    if sql.matches('\'').count() < 2 && !sql.contains('$') {
        return Ok(sql.to_string());
    }
    let Ok(tokens) = Tokenizer::new(&Duck, sql).tokenize_with_location() else {
        return Ok(sql.to_string());
    };
    let lines = offsets(sql);
    let range = |t: &TokenWithSpan| {
        Some((
            at(sql, &lines, t.span.start.line, t.span.start.column)?,
            at(sql, &lines, t.span.end.line, t.span.end.column)?,
        ))
    };
    let mut out = String::with_capacity(sql.len());
    let mut copied = 0;
    // The literal a following one would join: where its text ends, and whether it is `E'..'`.
    let mut open: Option<(usize, bool)> = None;
    let mut previous: Option<&TokenWithSpan> = None;
    let mut newline = false;
    let mut block = false;
    for t in &tokens {
        match &t.token {
            Token::Whitespace(w) => {
                match w {
                    Whitespace::Newline => newline = true,
                    Whitespace::SingleLineComment { comment, .. } => {
                        newline |= comment.ends_with('\n');
                    }
                    Whitespace::MultiLineComment(_) => block = true,
                    _ => {}
                }
                continue;
            }
            Token::SingleQuotedString(s) if previous.is_some_and(|p| literal(&p.token)) => {
                let Some((from, to)) = range(t) else {
                    return Ok(sql.to_string());
                };
                if let Some((end, escaped)) = open.filter(|_| newline && !block) {
                    // Drop the first's closing quote and this one's opening quote.
                    out.push_str(&sql[copied..end]);
                    out.pop();
                    let body = &sql[from + 1..to];
                    if escaped {
                        out.push_str(&body.replace('\\', "\\\\"));
                    } else {
                        out.push_str(body);
                    }
                    copied = to;
                    open = Some((to, escaped));
                    previous = Some(t);
                    newline = false;
                    block = false;
                    continue;
                }
                return Err(BurrmillError::Parse(format!(
                    "syntax error at or near \"{}\"",
                    &sql[from..to]
                )));
            }
            tok if previous.is_some_and(|p| literal(&p.token)) && literal(tok) => {
                if let Some((from, to)) = range(t) {
                    return Err(BurrmillError::Parse(format!(
                        "syntax error at or near \"{}\"",
                        &sql[from..to]
                    )));
                }
            }
            _ => {}
        }
        open = match (&t.token, range(t)) {
            (tok, Some((from, to))) if extendable(tok) => Some((
                to,
                matches!(tok, Token::EscapedStringLiteral(_)) || escape_prefix(sql, from),
            )),
            _ => None,
        };
        previous = Some(t);
        newline = false;
        block = false;
    }
    out.push_str(&sql[copied..]);
    Ok(out)
}

/// DuckDB's refusal of `X'..'` with an odd number of digits, which DataFusion pads with a zero.
/// Read after [`join_adjacent`], which may have made one even literal of two odd ones.
pub(crate) fn refuse_odd_hex(sql: &str) -> Result<()> {
    if !sql.contains("x'") && !sql.contains("X'") {
        return Ok(());
    }
    let Ok(tokens) = Tokenizer::new(&Duck, sql).tokenize() else {
        return Ok(());
    };
    let odd = |t: &Token| matches!(t, Token::HexStringLiteral(s) if s.len() % 2 == 1);
    if tokens.iter().any(odd) {
        return Err(BurrmillError::Parse(
            "Parser Error: Hex string literal must have an even number of hex digits".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{join_adjacent, refuse_odd_hex};

    #[test]
    fn a_hex_literal_has_an_even_number_of_digits() {
        assert!(refuse_odd_hex("SELECT X'F'").is_err());
        assert!(refuse_odd_hex("SELECT x'0ff', 1").is_err());
        assert!(refuse_odd_hex("SELECT X'0F', X'', 'x''F'").is_ok());
        assert!(refuse_odd_hex(&joined("SELECT X'4'\n'8'")).is_ok());
    }

    fn joined(sql: &str) -> String {
        join_adjacent(sql).unwrap()
    }

    fn refused(sql: &str) -> String {
        join_adjacent(sql).unwrap_err().to_string()
    }

    #[test]
    fn a_newline_joins_literals() {
        assert_eq!(joined("SELECT 'foo'\n'bar'"), "SELECT 'foobar'");
        assert_eq!(joined("SELECT 'a' -- c\n'b'\n'c' x"), "SELECT 'abc' x");
        assert_eq!(
            joined("SELECT DATE '2020-'\n'01-01'"),
            "SELECT DATE '2020-01-01'"
        );
        assert_eq!(joined("SELECT X'48'\n'49'"), "SELECT X'4849'");
        assert_eq!(joined("SELECT 'é'\n'ü' AS x"), "SELECT 'éü' AS x");
    }

    #[test]
    fn separators_between_digits_are_dropped() {
        use super::strip_separators as s;
        assert_eq!(s("SELECT 1_2, 1_000_000"), "SELECT 12, 1000000");
        assert_eq!(s("SELECT 1_2.1_2E1_0"), "SELECT 12.12E10");
        assert_eq!(s("SELECT 1_2e-1_0 + .5_5"), "SELECT 12e-10 + .55");
        assert_eq!(
            s("SELECT 1__2, 20e10_, 12._12, 0x1_F"),
            "SELECT 1__2, 20e10_, 12._12, 0x1_F"
        );
        assert_eq!(
            s("SELECT '1_2', a_1, \"1_2\", 1 -- 1_2"),
            "SELECT '1_2', a_1, \"1_2\", 1 -- 1_2"
        );
    }

    #[test]
    fn a_unit_word_is_no_bare_alias() {
        use crate::df::dialect::parse_statements as p;
        for sql in [
            "SELECT 1 year",
            "SELECT 1 days, 2",
            "SELECT 1 filter",
            "SELECT 1 asof",
        ] {
            assert!(p(sql).is_err(), "{sql}");
        }
        for sql in [
            "SELECT 1 AS year",
            "SELECT 1 \"year\"",
            "SELECT INTERVAL 1 year",
            "SELECT 1 value, 2 type",
            "SELECT extract(year FROM DATE '2020-01-01')",
        ] {
            assert!(p(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn an_escape_string_keeps_the_backslashes_of_the_literal_it_takes() {
        assert_eq!(joined("SELECT E'a\\n'\n'b\\n'"), "SELECT E'a\\nb\\\\n'");
    }

    #[test]
    fn anything_else_is_a_syntax_error() {
        assert!(refused("SELECT 'a' 'b'").contains("at or near \"'b'\""));
        assert!(refused("SELECT 'a' /* c */\n'b'").contains("'b'"));
        assert!(refused("SELECT 'a' /* c\n*/ 'b'").contains("'b'"));
        assert!(refused("SELECT $t$a$t$\n'b'").contains("'b'"));
        assert!(refused("SELECT 'a'\n$t$b$t$").contains("$t$b$t$"));
    }

    #[test]
    fn other_text_is_left_alone() {
        for sql in [
            "SELECT 'a', 'b'",
            "SELECT 'a' AS 'b'",
            "SELECT 'a' \"b\"",
            "SELECT 'a' || 'b'",
            "SELECT x LIKE 'a' ESCAPE 'b'",
        ] {
            assert_eq!(joined(sql), sql);
        }
    }
}
