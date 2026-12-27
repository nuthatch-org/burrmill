//! A window frame's `EXCLUDE {CURRENT ROW | GROUP | TIES | NO OTHERS}` (#427). sqlparser's
//! `WindowFrame` has no field for it, so the clause is found among the tokens before the parse.
//! `NO OTHERS` is the frame as written, so it is blanked to spaces; the other three change which
//! rows a frame holds, which is not implemented, so they are refused by name.

use std::borrow::Cow;

use sqlparser::keywords::Keyword;
use sqlparser::tokenizer::{Location, Token, Tokenizer};

/// DuckDB's words where a window function cannot take an exclusion at all.
const NOT_FOR_FUNCTION: &str = "EXCLUDE is not supported for the window function";

/// Window functions DuckDB v2.0.1 refuses an exclusion for.
const WITHOUT_EXCLUDE: &[&str] = &[
    "lead",
    "lag",
    "fill",
    "row_number",
    "rank",
    "dense_rank",
    "percent_rank",
    "cume_dist",
    "ntile",
];

/// `sql` with each `EXCLUDE NO OTHERS` after a frame blanked, or the refusal for the first
/// `EXCLUDE CURRENT ROW | GROUP | TIES`. A `* EXCLUDE (col)` is not a frame's and is left alone.
pub(crate) fn blank(sql: &str) -> Result<Cow<'_, str>, String> {
    if !super::dialect::may_hold_keyword(sql, &["exclude"]) {
        return Ok(Cow::Borrowed(sql));
    }
    let dialect = super::duck_dialect();
    let Ok(tokens) = Tokenizer::new(&dialect, sql).tokenize_with_location() else {
        return Ok(Cow::Borrowed(sql));
    };
    let words: Vec<_> = tokens
        .iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect();
    let keyword = |i: usize, k: Keyword| {
        words
            .get(i)
            .is_some_and(|t| matches!(&t.token, Token::Word(w) if w.keyword == k))
    };
    let bare = |i: usize, name: &str| {
        words.get(i).is_some_and(|t| {
            matches!(&t.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(name))
        })
    };
    let mut blanked: Vec<(Location, Location)> = Vec::new();
    for i in 1..words.len() {
        if !bare(i, "exclude") {
            continue;
        }
        // A frame ends in `CURRENT ROW`, `UNBOUNDED PRECEDING` or `n FOLLOWING`.
        let after_frame = keyword(i - 1, Keyword::ROW)
            || keyword(i - 1, Keyword::PRECEDING)
            || keyword(i - 1, Keyword::FOLLOWING);
        if !after_frame {
            continue;
        }
        if bare(i + 1, "no") && bare(i + 2, "others") {
            blanked.push((words[i].span.start, words[i + 2].span.end));
        } else if (keyword(i + 1, Keyword::CURRENT) && keyword(i + 2, Keyword::ROW))
            || keyword(i + 1, Keyword::GROUP)
            || bare(i + 1, "ties")
        {
            let named = words.windows(2).any(|w| {
                matches!(&w[0].token, Token::Word(f) if f.quote_style.is_none()
                    && WITHOUT_EXCLUDE.iter().any(|n| f.value.eq_ignore_ascii_case(n)))
                    && matches!(w[1].token, Token::LParen)
            });
            return Err(if named {
                NOT_FOR_FUNCTION.to_string()
            } else {
                "EXCLUDE on a window frame is not supported here".to_string()
            });
        }
    }
    if blanked.is_empty() {
        return Ok(Cow::Borrowed(sql));
    }
    let mut out = String::with_capacity(sql.len());
    for (n, line) in sql.split_inclusive('\n').enumerate() {
        for (c, ch) in line.chars().enumerate() {
            let here = Location::new(n as u64 + 1, c as u64 + 1);
            let inside = blanked.iter().any(|(s, e)| *s <= here && here < *e);
            out.push(if inside && ch != '\n' { ' ' } else { ch });
        }
    }
    Ok(Cow::Owned(out))
}

#[cfg(test)]
mod tests {
    use super::blank;

    #[test]
    fn no_others_is_blanked() {
        let sql = "SELECT sum(i) OVER (ORDER BY i ROWS 1 PRECEDING EXCLUDE NO OTHERS) FROM t";
        let out = blank(sql).unwrap();
        assert_eq!(out.len(), sql.len());
        assert!(!out.contains("EXCLUDE") && !out.contains("OTHERS"));
    }

    #[test]
    fn the_rest_are_refused() {
        let frame = "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW";
        for kind in ["CURRENT ROW", "GROUP", "TIES"] {
            let sql = format!("SELECT sum(i) OVER (ORDER BY i {frame} EXCLUDE {kind}) FROM t");
            assert_eq!(
                blank(&sql).unwrap_err(),
                "EXCLUDE on a window frame is not supported here"
            );
        }
        let sql = format!("SELECT lag(i) OVER (ORDER BY i {frame} EXCLUDE TIES) FROM t");
        assert_eq!(
            blank(&sql).unwrap_err(),
            "EXCLUDE is not supported for the window function"
        );
    }

    #[test]
    fn star_exclude_is_left_alone() {
        let sql = "SELECT * EXCLUDE (a), t.* EXCLUDE ties FROM t";
        assert_eq!(blank(sql).unwrap(), sql);
    }
}
