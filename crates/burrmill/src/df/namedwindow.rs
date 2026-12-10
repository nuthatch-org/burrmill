//! `OVER (w ORDER BY x)` and `WINDOW w2 AS (w1 ...)`: a window that starts from a named one (#427).
//! DataFusion drops the base's name, so `count(*) OVER (w ORDER BY x)` was read without `w`'s
//! `PARTITION BY`. Each such spec is merged with its base here, as DuckDB does, and refused in
//! DuckDB's words where it overrides what the base already has.

use sqlparser::ast::{self as sq};

/// The windows a `SELECT` names, in order, by lowercased name.
pub(crate) type Scope = Vec<(String, sq::WindowSpec)>;

/// `select`'s named windows with every base merged in, or DuckDB's error.
pub(crate) fn scope(select: &mut sq::Select) -> Result<Scope, String> {
    let mut scope: Scope = Vec::new();
    for def in select.named_window.iter_mut() {
        let key = def.0.value.to_lowercase();
        if scope.iter().any(|(k, _)| *k == key) {
            return Err(format!("window \"{}\" is already defined", def.0.value));
        }
        match &mut def.1 {
            sq::NamedWindowExpr::WindowSpec(spec) => {
                merge(spec, &scope)?;
                scope.push((key, spec.clone()));
            }
            // `WINDOW a AS b` is `b` under another name.
            sq::NamedWindowExpr::NamedWindow(base) => {
                let Some((_, spec)) = scope.iter().find(|(k, _)| *k == base.value.to_lowercase())
                else {
                    return Err(format!("window \"{}\" does not exist", base.value));
                };
                let spec = spec.clone();
                scope.push((key, spec));
            }
        }
    }
    Ok(scope)
}

/// `spec` with its base window, if it names one, merged in.
pub(crate) fn merge(spec: &mut sq::WindowSpec, scope: &Scope) -> Result<(), String> {
    let Some(name) = spec.window_name.take() else {
        return Ok(());
    };
    let Some((_, base)) = scope.iter().find(|(k, _)| *k == name.value.to_lowercase()) else {
        return Err(format!("window \"{}\" does not exist", name.value));
    };
    if !spec.partition_by.is_empty() && !base.partition_by.is_empty() {
        return Err(format!(
            "Cannot override PARTITION BY clause of window \"{}\"",
            name.value
        ));
    }
    if !spec.order_by.is_empty() && !base.order_by.is_empty() {
        return Err(format!(
            "Cannot override ORDER BY clause of window \"{}\"",
            name.value
        ));
    }
    if base.window_frame.is_some() {
        return Err(format!(
            "Cannot copy window \"{}\" because it has a frame clause",
            name.value
        ));
    }
    if spec.partition_by.is_empty() {
        spec.partition_by = base.partition_by.clone();
    }
    if spec.order_by.is_empty() {
        spec.order_by = base.order_by.clone();
    }
    Ok(())
}

/// `OVER w` where this `SELECT` names no `w`: a window is scoped to the `SELECT` that defines it,
/// so an outer one is not visible inside a subquery.
pub(crate) fn exists(name: &sq::Ident, scope: &Scope) -> Result<(), String> {
    match scope.iter().any(|(k, _)| *k == name.value.to_lowercase()) {
        true => Ok(()),
        false => Err(format!("window \"{}\" does not exist", name.value)),
    }
}
