//! `CAST(text AS VARCHAR[])` as DuckDB reads it (#424): the text is a bracketed list, split at its
//! top-level commas, and each part is unquoted and unescaped. Arrow's cast has no such reading and
//! answers a one-element list holding the whole text. The splitter follows DuckDB's
//! `SplitStringListInternal` and `HandleString` (`vector_cast_helpers.cpp`) step for step, quirks
//! included: a backslash outside quotes only escapes a quote, `[...]`, `{...}` and `(...)` inside a
//! part are kept whole, and an unquoted `null` in any case is NULL. A text that is not a list
//! refuses as DuckDB refuses it, or is NULL under `TRY_CAST`. Lists of other element types are not
//! handled here, but integers: each element is read as the integer cast reads it.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, ListArray, StringBuilder};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, plan_err};
use datafusion_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility};

/// The depth of `target` when it is lists of text or of integers (`VARCHAR[][]` is 2), and DuckDB's
/// name for the element type; else `None`.
pub(super) fn list_shape(target: &DataType) -> Option<(usize, &'static str)> {
    match target {
        DataType::List(f) => match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some((1, "VARCHAR")),
            DataType::Int8 => Some((1, "TINYINT")),
            DataType::Int16 => Some((1, "SMALLINT")),
            DataType::Int32 => Some((1, "INTEGER")),
            DataType::Int64 => Some((1, "BIGINT")),
            DataType::UInt8 => Some((1, "UTINYINT")),
            DataType::UInt16 => Some((1, "USMALLINT")),
            DataType::UInt32 => Some((1, "UINTEGER")),
            DataType::UInt64 => Some((1, "UBIGINT")),
            inner => list_shape(inner).map(|(d, n)| (d + 1, n)),
        },
        _ => None,
    }
}

fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// DuckDB's `StringCastInputState`.
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
    escaped: bool,
}

impl Reader<'_> {
    fn skip_whitespace(&mut self) {
        while self.pos < self.buf.len() && is_space(self.buf[self.pos]) {
            self.pos += 1;
            self.escaped = false;
        }
    }

    /// With `pos` on a quote, to its closing quote; false if there is none.
    fn skip_to_close_quotes(&mut self) -> bool {
        let quote = self.buf[self.pos];
        self.pos += 1;
        while self.pos < self.buf.len() {
            let mut set_escaped = false;
            if self.buf[self.pos] == b'\\' {
                if !self.escaped {
                    set_escaped = true;
                }
            } else if self.buf[self.pos] == quote && !self.escaped {
                return true;
            }
            self.escaped = set_escaped;
            self.pos += 1;
        }
        false
    }

    /// With `pos` on an opening bracket, to its closing one; false if there is none.
    fn skip_to_close(&mut self) -> bool {
        let mut brackets: Vec<u8> = Vec::new();
        while self.pos < self.buf.len() {
            let c = self.buf[self.pos];
            let mut set_escaped = false;
            if c == b'"' || c == b'\'' {
                if !self.escaped && !self.skip_to_close_quotes() {
                    return false;
                }
            } else if c == b'{' {
                brackets.push(b'}');
            } else if c == b'(' {
                brackets.push(b')');
            } else if c == b'[' {
                brackets.push(b']');
            } else if brackets.last() == Some(&c) {
                brackets.pop();
                if brackets.is_empty() {
                    return true;
                }
            } else if c == b'\\' {
                set_escaped = true;
            }
            self.escaped = set_escaped;
            self.pos += 1;
        }
        false
    }

    /// DuckDB's `ValueStateTransition`: one character of a part.
    fn value_state(&mut self, start: &mut Option<usize>, end: &mut usize) -> bool {
        let c = self.buf[self.pos];
        let mut set_escaped = false;
        match c {
            b'"' | b'\'' => {
                start.get_or_insert(self.pos);
                if !self.escaped && !self.skip_to_close_quotes() {
                    return false;
                }
                *end = self.pos;
            }
            b'{' | b'(' | b'[' => {
                start.get_or_insert(self.pos);
                if !self.skip_to_close() {
                    return false;
                }
                *end = self.pos;
            }
            b'\\' => {
                start.get_or_insert(self.pos);
                set_escaped = true;
                *end = self.pos;
            }
            c if !is_space(c) => {
                start.get_or_insert(self.pos);
                *end = self.pos;
            }
            _ => {}
        }
        self.escaped = set_escaped;
        self.pos += 1;
        true
    }
}

/// DuckDB's `HandleString`: a part with its quotes and escapes removed.
fn unquote(part: &[u8]) -> String {
    let mut out: Vec<u8> = Vec::with_capacity(part.len());
    let mut escaped = false;
    let mut quoted = false;
    let mut quote_char = 0u8;
    let mut scopes: Vec<u8> = Vec::new();
    for (i, &c) in part.iter().enumerate() {
        if escaped {
            out.push(c);
            escaped = false;
            continue;
        }
        if scopes.is_empty() && c == b'\\' {
            let before_quote = matches!(part.get(i + 1), Some(b'\'' | b'"'));
            if quoted || before_quote {
                escaped = true;
                continue;
            }
        }
        if scopes.is_empty() && (c == b'\'' || c == b'"') {
            if quoted && c == quote_char {
                quoted = false;
                continue;
            } else if !quoted {
                quoted = true;
                quote_char = c;
                continue;
            }
        }
        if !quoted && scopes.last() == Some(&c) {
            scopes.pop();
        }
        if !quoted {
            match c {
                b'[' => scopes.push(b']'),
                b'{' => scopes.push(b'}'),
                b'(' => scopes.push(b')'),
                _ => {}
            }
        }
        out.push(c);
    }
    // Only ASCII bytes are ever dropped, so what is left is still UTF-8.
    String::from_utf8(out).unwrap_or_default()
}

/// The parts of a list text, `None` for NULL parts; `None` overall if the text is not a list.
pub(super) fn split(text: &str) -> Option<Vec<Option<String>>> {
    let mut r = Reader {
        buf: text.as_bytes(),
        pos: 0,
        escaped: false,
    };
    let len = r.buf.len();
    r.skip_whitespace();
    if r.pos == len || r.buf[r.pos] != b'[' {
        return None;
    }
    r.pos += 1;
    r.skip_whitespace();
    let mut parts = Vec::new();
    let mut seen_value = false;
    while r.pos < len {
        let mut start = None;
        let mut end = 0;
        while r.pos < len && r.buf[r.pos] != b',' && r.buf[r.pos] != b']' {
            if !r.value_state(&mut start, &mut end) {
                return None;
            }
        }
        if r.pos == len {
            return None;
        }
        if r.buf[r.pos] != b']' || start.is_some() || seen_value {
            match start {
                None => parts.push(Some(String::new())),
                Some(s) => {
                    let raw = &r.buf[s..=end];
                    if raw.len() == 4 && raw.eq_ignore_ascii_case(b"null") {
                        parts.push(None);
                    } else {
                        parts.push(Some(unquote(raw)));
                    }
                }
            }
            seen_value = true;
        }
        if r.buf[r.pos] == b']' {
            break;
        }
        r.pos += 1;
        r.skip_whitespace();
    }
    r.pos += 1;
    r.skip_whitespace();
    (r.pos == len).then_some(parts)
}

/// `burrmill_text_to_list(x)`: `CAST(x AS VARCHAR[]...)` as DuckDB reads it.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct TextToList {
    sig: Signature,
    to: DataType,
    /// How many lists deep `to` is, and its element type, for the refusal's type name.
    depth: usize,
    leaf: &'static str,
    /// `TRY_CAST`: NULL where `CAST` would refuse.
    safe: bool,
}

impl TextToList {
    pub(super) fn new(to: DataType, shape: (usize, &'static str), safe: bool) -> Self {
        Self {
            sig: Signature::any(1, Volatility::Immutable),
            to,
            depth: shape.0,
            leaf: shape.1,
            safe,
        }
    }

    /// The text of `a` as a column of type `to`; a row that is not a list refuses, or is NULL.
    fn build(&self, a: &dyn Array, to: &DataType) -> Result<ArrayRef> {
        let DataType::List(field) = to else {
            return plan_err!("burrmill_text_to_list builds lists, not {to}");
        };
        let text = a.as_string::<i32>();
        let mut offsets: Vec<i32> = vec![0];
        let mut valid: Vec<bool> = Vec::with_capacity(text.len());
        let mut parts = StringBuilder::new();
        for i in 0..text.len() {
            if text.is_null(i) {
                valid.push(false);
                offsets.push(*offsets.last().unwrap_or(&0));
                continue;
            }
            let s = text.value(i);
            // A NULL element cannot go in a list whose element is not nullable: refuse the row
            // as a text that is not a list, rather than let the array builder fail.
            let split = split(s).filter(|p| field.is_nullable() || p.iter().all(Option::is_some));
            match split {
                Some(p) => {
                    for part in &p {
                        parts.append_option(part.as_deref());
                    }
                    let end = offsets.last().unwrap_or(&0)
                        + i32::try_from(p.len()).map_err(|_| {
                            exec_datafusion_err!("a list of more than {} elements", i32::MAX)
                        })?;
                    valid.push(true);
                    offsets.push(end);
                }
                None if self.safe => {
                    valid.push(false);
                    offsets.push(*offsets.last().unwrap_or(&0));
                }
                None => {
                    return Err(exec_datafusion_err!(
                        "Conversion Error: Type VARCHAR with value '{s}' can't be cast to the destination type {}{}",
                        self.leaf,
                        "[]".repeat(self.depth)
                    ));
                }
            }
        }
        let parts: ArrayRef = Arc::new(parts.finish());
        let child = match field.data_type() {
            inner @ DataType::List(_) => self.build(parts.as_ref(), inner)?,
            leaf if leaf.is_integer() => {
                super::fastcast::TextToInt::new(leaf.clone(), self.safe).convert(&parts)?
            }
            leaf => cast_with_options(&parts, leaf, &CastOptions::default())?,
        };
        let field = Arc::new(Field::new(
            field.name(),
            field.data_type().clone(),
            field.is_nullable(),
        ));
        Ok(Arc::new(ListArray::try_new(
            field,
            OffsetBuffer::new(offsets.into()),
            child,
            Some(NullBuffer::from(valid)),
        )?))
    }
}

impl ScalarUDFImpl for TextToList {
    fn name(&self) -> &str {
        "burrmill_text_to_list"
    }
    fn signature(&self) -> &Signature {
        &self.sig
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(self.to.clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = matches!(args.args[0], ColumnarValue::Scalar(_));
        let a = ColumnarValue::values_to_arrays(&args.args)?.remove(0);
        let text = cast_with_options(&a, &DataType::Utf8, &CastOptions::default())?;
        let out = self.build(text.as_ref(), &self.to)?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?))
        } else {
            Ok(ColumnarValue::Array(out))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::split;

    fn parts(s: &str) -> Option<Vec<Option<String>>> {
        split(s)
    }
    fn some(v: &[&str]) -> Option<Vec<Option<String>>> {
        Some(v.iter().map(|s| Some((*s).to_string())).collect())
    }

    #[test]
    fn splits_as_duckdb_does() {
        assert_eq!(parts("[]"), some(&[]));
        assert_eq!(parts("[hello, world]"), some(&["hello", "world"]));
        assert_eq!(
            parts(r#"["hello", "world", "!"]"#),
            some(&["hello", "world", "!"])
        );
        assert_eq!(
            parts("[[Hello World!], hello]"),
            some(&["[Hello World!]", "hello"])
        );
        assert_eq!(parts(r#"["a,b", c]"#), some(&["a,b", "c"]));
        assert_eq!(parts(r"[hello\,, test]"), some(&["hello\\", "", "test"]));
        assert_eq!(parts(r#"["a\"b"]"#), some(&["a\"b"]));
        assert_eq!(parts(r#"[""]"#), some(&[""]));
        assert_eq!(parts("[a,]"), some(&["a", ""]));
        assert_eq!(parts("  [ a ]  "), some(&["a"]));
    }

    #[test]
    fn null_is_unquoted_null_in_any_case() {
        let p = parts(r#"[NULL, 'null', NuLl, "NULL"]"#).unwrap();
        assert_eq!(
            p,
            vec![None, Some("null".into()), None, Some("NULL".into())]
        );
    }

    #[test]
    fn non_nullable_element_refuses_a_null_part_instead_of_failing_the_builder() {
        use super::TextToList;
        use arrow::array::{Array, StringArray};
        use arrow::datatypes::{DataType, Field};
        let to = DataType::List(std::sync::Arc::new(Field::new(
            "item",
            DataType::Utf8,
            false,
        )));
        let text = StringArray::from(vec![Some("[a, b]"), Some("[a, NULL]")]);
        let err = TextToList::new(to.clone(), (1, "VARCHAR"), false)
            .build(&text, &to)
            .unwrap_err()
            .to_string();
        assert!(err.contains("Conversion Error"), "{err}");
        let out = TextToList::new(to.clone(), (1, "VARCHAR"), true)
            .build(&text, &to)
            .unwrap();
        assert_eq!(out.null_count(), 1);
        assert!(!out.is_null(0) && out.is_null(1));
    }

    #[test]
    fn what_is_not_a_list_is_none() {
        for s in [
            "",
            "a",
            "[a",
            "a]",
            "[a]]",
            r#"["a]"#,
            "[nested[bracket, t]",
            r#"["a\"]"#,
        ] {
            assert_eq!(parts(s), None, "{s:?}");
        }
    }
}
