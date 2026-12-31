//! Answers from DuckDB's `test/sql/join` that Burrmill gave wrong (#423), each as DuckDB gives it.

use burrmill::Engine;
use serde_json::{Value, json};

fn rows(e: &Engine, sql: &str) -> Vec<Value> {
    e.sql(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
        .iter()
        .flat_map(|b| burrmill::df::encode::rows(b).unwrap())
        .collect()
}

/// A NULL inside a struct or list orders after every value, as in DuckDB; Arrow's comparator puts
/// it first (test/sql/join/inner/test_join_is_distinct.test:271, test_nested_inequality.test:198).
#[test]
fn a_null_inside_a_struct_or_list_orders_last() {
    let e = Engine::open_empty().unwrap();
    let got = rows(
        &e,
        "SELECT {'x': NULL::INTEGER} > {'x': 0} AS a, {'x': 1} < {'x': NULL::INTEGER} AS b, \
         [1, NULL] > [1, 2] AS c, [1, NULL] <= [1, 2] AS d, \
         {'x': 5} BETWEEN {'x': 1} AND {'x': NULL::INTEGER} AS e, \
         CAST(NULL AS STRUCT(x INTEGER)) < {'x': 1} AS f",
    );
    assert_eq!(
        got,
        vec![json!({"a": true, "b": true, "c": true, "d": false, "e": true, "f": null})]
    );

    // The same over columns, in a join's condition: DuckDB's six rows.
    let got = rows(
        &e,
        "WITH s(s) AS (VALUES ({'a': 1}), ({'a': 2}), (NULL), (NULL), ({'a': NULL::INTEGER})) \
         SELECT l.s.a AS l, r.s.a AS r FROM s l JOIN s r ON l.s <= r.s ORDER BY l.s, r.s",
    );
    assert_eq!(
        got,
        vec![
            json!({"l": 1, "r": 1}),
            json!({"l": 1, "r": 2}),
            json!({"l": 1, "r": null}),
            json!({"l": 2, "r": 2}),
            json!({"l": 2, "r": null}),
            json!({"l": null, "r": null}),
        ]
    );
}

/// `POSITIONAL JOIN` is refused by name; sqlparser read `POSITIONAL` as an alias and the `JOIN` as
/// a cross join, and answered 9,006 rows where DuckDB pairs 3,002
/// (test/sql/join/positional/test_positional_join.test:59).
#[test]
fn a_positional_join_is_refused_by_name() {
    let e = Engine::open_empty().unwrap();
    for sql in [
        "WITH a(x) AS (VALUES (1), (2), (3)), b(y) AS (VALUES (1), (2)) \
         SELECT count(x), count(y) FROM a POSITIONAL JOIN b",
        "WITH a(x) AS (VALUES (1)) SELECT * FROM a t1 positional join a t2",
    ] {
        let err = e.sql(sql).unwrap_err().to_string();
        assert!(
            err.contains("POSITIONAL JOIN is not supported"),
            "{sql}: {err}"
        );
    }
    // A column or a quoted alias of that name is no join.
    let got = rows(
        &e,
        "WITH a(positional) AS (VALUES (1)) SELECT b.positional FROM a \"positional\" JOIN a b ON true",
    );
    assert_eq!(got, vec![json!({"positional": 1})]);
}

/// A table of `Int32` columns, each a list of values, `None` for NULL.
fn table(e: &mut Engine, name: &str, cols: &[(&str, &[Option<i32>])]) {
    use std::sync::Arc;
    let schema = Arc::new(arrow::datatypes::Schema::new(
        cols.iter()
            .map(|(c, _)| arrow::datatypes::Field::new(*c, arrow::datatypes::DataType::Int32, true))
            .collect::<Vec<_>>(),
    ));
    let arrays = cols
        .iter()
        .map(|(_, v)| {
            Arc::new(arrow::array::Int32Array::from(v.to_vec())) as arrow::array::ArrayRef
        })
        .collect();
    let b = arrow::record_batch::RecordBatch::try_new(schema, arrays).unwrap();
    e.register_batch(name, vec![b]).unwrap();
}

/// `SELECT *` over `USING` and `NATURAL` joins is the left side's columns, then the right's but the
/// join columns, each join column from the side the join keeps; DataFusion kept the copy whose table
/// name sorts first (test/sql/join/natural/natural_join.test:46). A bare join column of a `RIGHT` or
/// `FULL` join is the right side's or both coalesced, where DataFusion read the left side's.
#[test]
fn using_and_natural_joins_answer_as_duckdb() {
    let mut e = Engine::open_empty().unwrap();
    table(
        &mut e,
        "t3",
        &[("a", &[Some(1)]), ("b", &[Some(2)]), ("c", &[Some(3)])],
    );
    table(
        &mut e,
        "t2",
        &[("a", &[Some(1), Some(2)]), ("c", &[Some(3), Some(4)])],
    );
    table(
        &mut e,
        "zz",
        &[("c", &[Some(3), Some(9)]), ("a", &[Some(1), Some(9)])],
    );
    // Columns in order: a JSON object's keys would not show it.
    let cols = |sql: &str| -> Vec<String> {
        e.sql(sql).unwrap()[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    };
    assert_eq!(cols("SELECT * FROM t3 NATURAL JOIN t2"), ["a", "b", "c"]);
    assert_eq!(
        cols("SELECT * FROM t3 JOIN t2 USING (a, c)"),
        ["a", "b", "c"]
    );
    assert_eq!(
        cols("SELECT * FROM t3 RIGHT JOIN t2 USING (a)"),
        ["a", "b", "c", "c"]
    );
    assert_eq!(
        rows(&e, "SELECT * FROM t3 NATURAL JOIN t2"),
        vec![json!({"a": 1, "b": 2, "c": 3})]
    );
    // The left side's copy, which the right side's is NULL beside.
    assert_eq!(
        rows(&e, "SELECT * FROM zz NATURAL LEFT JOIN t2 ORDER BY c"),
        vec![json!({"c": 3, "a": 1}), json!({"c": 9, "a": 9})]
    );
    assert_eq!(
        rows(&e, "SELECT a FROM t3 NATURAL RIGHT JOIN t2 ORDER BY a"),
        vec![json!({"a": 1}), json!({"a": 2})]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT a, count(*) AS n FROM t2 FULL JOIN zz USING (a) WHERE a > 1 GROUP BY a \
             ORDER BY a"
        ),
        vec![json!({"a": 2, "n": 1}), json!({"a": 9, "n": 1})]
    );
    assert_eq!(
        rows(
            &e,
            "SELECT t2.c FROM t3 RIGHT JOIN t2 USING (a) ORDER BY a DESC"
        ),
        vec![json!({"c": 4}), json!({"c": 3})]
    );
    // Over CTEs that list their columns too.
    assert_eq!(
        rows(
            &e,
            "WITH l(a, b) AS (VALUES (1, 2)), r(b, a) AS (VALUES (2, 1)) \
             SELECT * FROM r NATURAL JOIN l"
        ),
        vec![json!({"b": 2, "a": 1})]
    );
}

/// A `NATURAL JOIN` of sides that share no column is DuckDB's binder error, where DataFusion made
/// a cross join (natural_join.test:88 and :94).
#[test]
fn a_natural_join_without_shared_columns_is_an_error() {
    let e = Engine::open_empty().unwrap();
    let err = e
        .sql("SELECT * FROM (VALUES (1, 2)) l(a, b) NATURAL JOIN (VALUES (3, 4)) r(c, d)")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("Binder Error: No columns found to join on in NATURAL JOIN")
            && err.contains("Left candidates: l.a, l.b")
            && err.contains("Right candidates: r.c, r.d"),
        "{err}"
    );
}

/// DuckDB 2.0's explicit join types and nearest-neighbour joins are refused by name, not as a
/// syntax error (test/sql/join/mark/constant_mark_join.test:17, join/nearest).
#[test]
fn explicit_join_types_and_nearest_joins_are_refused_by_name() {
    let e = Engine::open_empty().unwrap();
    for (sql, name) in [
        (
            "WITH p(i) AS (VALUES (1)), b(i) AS (VALUES (1)) \
             SELECT p.i FROM p JOIN BY (TYPE MARK) b ON p.i = 1",
            "JOIN BY (TYPE MARK) is not supported",
        ),
        (
            "WITH p(i) AS (VALUES (1)), b(i) AS (VALUES (1)) \
             SELECT p.i FROM p join by (type right_semi) b ON p.i = b.i",
            "JOIN BY (TYPE RIGHT_SEMI) is not supported",
        ),
        (
            "WITH q(x) AS (VALUES (1)), t(y) AS (VALUES (2)) \
             SELECT q.x, t.y FROM q JOIN t NEAREST 1 BY DISTANCE abs(q.x - t.y)",
            "NEAREST ... BY is not supported",
        ),
    ] {
        let err = e.sql(sql).unwrap_err().to_string();
        assert!(err.contains(name), "{sql}: {err}");
    }
    // A MARK condition DuckDB v2.0.1 itself refuses gets DuckDB's words (join/mark/explicit_conditions).
    for on in [
        "a = b AND c > d",
        "a < b AND c > d",
        "a < 2 AND a > 2",
        "a IS DISTINCT FROM b AND c IS DISTINCT FROM d",
        "a = b OR c = d",
        "NOT a = b",
    ] {
        let sql = format!(
            "SELECT __mark_join_marker FROM (VALUES (1, 2)) p(a, c) \
             JOIN BY(TYPE MARK) (VALUES (1, 3)) b(b, d) ON {on}"
        );
        let err = e.sql(&sql).unwrap_err().to_string();
        assert!(
            err.contains("Unsupported explicit MARK join conditions"),
            "{sql}: {err}"
        );
    }
    // One that DuckDB plans is not claimed unsupported.
    for on in ["a = b", "a < b", "a = b AND c = d", "a BETWEEN b AND d"] {
        let sql = format!(
            "SELECT __mark_join_marker FROM (VALUES (1, 2)) p(a, c) \
             JOIN BY(TYPE MARK) (VALUES (1, 3)) b(b, d) ON {on}"
        );
        let err = e.sql(&sql).unwrap_err().to_string();
        assert!(
            err.contains("JOIN BY (TYPE MARK) is not supported"),
            "{sql}: {err}"
        );
    }
    // DuckDB's syntax errors stay syntax errors.
    for sql in [
        "SELECT 1 FROM (VALUES (1)) q(x) JOIN (VALUES (2)) t(y) NEAREST 1 BY abs(q.x - t.y)",
        "SELECT 1 FROM (VALUES (1)) a(x) JOIN BY (TYPE bogus) (VALUES (2)) b(y) ON true",
    ] {
        let err = e.sql(sql).unwrap_err().to_string();
        assert!(!err.contains("not supported"), "{sql}: {err}");
    }
    // Columns and aliases of those names are no such join.
    let got = rows(
        &e,
        "WITH t(nearest, type) AS (VALUES (1, 2)) SELECT nearest, type FROM t ORDER BY nearest",
    );
    assert_eq!(got, vec![json!({"nearest": 1, "type": 2})]);
}

/// `USING KEY` in a recursive CTE header is refused by name; sqlparser has no such clause
/// (test/sql/cte/recursive_cte_column_pruning.test:113).
#[test]
fn using_key_in_a_cte_header_is_refused_by_name() {
    let e = Engine::open_empty().unwrap();
    for sql in [
        "WITH RECURSIVE t(a, b) USING KEY (a) AS (SELECT 1, 2 UNION SELECT a, b + 1 FROM t WHERE b < 3) SELECT * FROM t",
        "with recursive t(a) using key (a) as (select 1) select * from t",
    ] {
        let err = e.sql(sql).unwrap_err().to_string();
        assert!(err.contains("USING KEY is not supported"), "{sql}: {err}");
    }
    // A column called key, a string and a comment are no clause.
    let got = rows(
        &e,
        "WITH a(key) AS (VALUES (1)), b(key) AS (VALUES (1)) \
         SELECT 'USING KEY (x) AS' AS s, a.key FROM a JOIN b USING (key) -- USING KEY (k) AS",
    );
    assert_eq!(got, vec![json!({"s": "USING KEY (x) AS", "key": 1})]);
}

/// ORDER BY or LIMIT on a recursive CTE's union is DuckDB's parser error; it ran here
/// (test/sql/cte/test_recursive_cte_union_all.test:117).
#[test]
fn order_by_or_limit_on_a_recursive_union_is_refused() {
    let e = Engine::open_empty().unwrap();
    for tail in ["order by x", "limit 2", "offset 1"] {
        let sql = format!(
            "with recursive t as (select 1 as x union all select x+1 from t where x < 3 {tail}) select * from t"
        );
        let err = e.sql(&sql).unwrap_err().to_string();
        assert!(
            err.contains("recursive query is not allowed"),
            "{sql}: {err}"
        );
    }
    // Outside the CTE, and on a CTE that does not read itself, they are fine.
    let got = rows(
        &e,
        "with recursive t as (select 1 as x union all select x+1 from t where x < 3), \
         u as (select 1 as y union all select 2 order by y desc) \
         select x from t, u where y = 1 order by x limit 2",
    );
    assert_eq!(got, vec![json!({"x": 1}), json!({"x": 2})]);
}

#[test]
fn order_by_accepts_a_merged_join_column() {
    use arrow::array::Int32Array;

    let mut e = Engine::open_empty().unwrap();
    table(&mut e, "a", &[("x", &[Some(2), Some(1)])]);
    table(&mut e, "b", &[("x", &[Some(2), Some(1)])]);
    for join in [
        "a JOIN b USING (x)",
        "a INNER JOIN b USING (x)",
        "a NATURAL JOIN b",
        "a LEFT JOIN b USING (x)",
        "a RIGHT JOIN b USING (x)",
        "a FULL JOIN b USING (x)",
        "a NATURAL LEFT JOIN b",
        "a NATURAL RIGHT JOIN b",
        "a NATURAL FULL JOIN b",
    ] {
        let sql = format!("SELECT a.x, b.x FROM {join} ORDER BY x");
        let batches = e.sql(&sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
        let got: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                let left = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let right = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                left.iter().zip(right.iter())
            })
            .collect();
        assert_eq!(got, [(Some(1), Some(1)), (Some(2), Some(2))], "{sql}");
    }
}

#[test]
fn order_by_refuses_unmerged_join_columns() {
    let mut e = Engine::open_empty().unwrap();
    for name in ["a", "b", "c"] {
        table(&mut e, name, &[("x", &[Some(1)]), ("y", &[Some(1)])]);
    }
    for sql in [
        "SELECT a.x, b.x FROM a, b ORDER BY x",
        "SELECT a.x, b.x FROM a CROSS JOIN b ORDER BY x",
        "SELECT a.x, b.x FROM a JOIN b ON a.x = b.x ORDER BY x",
        "SELECT a.x, b.x FROM a JOIN b USING (y) ORDER BY x",
        "SELECT a.x, c.x FROM a JOIN b USING (x), c ORDER BY x",
        "SELECT a.x, c.x FROM a NATURAL JOIN b JOIN c ON a.x = c.x ORDER BY x",
        "SELECT a.x, b.x, c.x FROM a JOIN b USING (x) CROSS JOIN c ORDER BY x",
    ] {
        let err = e.sql(sql).unwrap_err().to_string();
        assert!(
            err.contains("Ambiguous reference to column name in ORDER BY"),
            "{sql}: {err}"
        );
    }
}

#[test]
fn recursive_union_visits_a_diamond_cycle_and_self_loop_once() {
    use std::collections::BTreeSet;
    use std::time::{Duration, Instant};

    let edges = [
        (1, 2),
        (1, 3),
        (2, 4),
        (3, 4),
        (4, 2),
        (4, 4),
        (4, 5),
        (9, 9),
    ];
    let mut visited = BTreeSet::new();
    let mut pending = vec![1];
    while let Some(node) = pending.pop() {
        if visited.insert(node) {
            pending.extend(
                edges
                    .iter()
                    .filter(|(from, _)| *from == node)
                    .map(|(_, to)| *to),
            );
        }
    }
    assert_eq!(visited, BTreeSet::from([1, 2, 3, 4, 5]));
    let values = edges
        .iter()
        .map(|(from, to)| format!("({from}, {to})"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "WITH RECURSIVE edges(src, dst) AS (VALUES {values}), \
         reachable(node) AS (SELECT 1 UNION SELECT e.dst FROM edges e \
         JOIN reachable r ON e.src = r.node) SELECT node FROM reachable"
    );
    let engine = Engine::open_empty().unwrap();
    let stop = burrmill::Stop {
        deadline: Some(Instant::now() + Duration::from_secs(5)),
        ..Default::default()
    };
    let mut actual = Vec::new();
    engine
        .sql_for_each_stoppable(&sql, &[], &stop, None, |batch| {
            for row in burrmill::df::encode::rows(&batch)? {
                actual.push(row["node"].as_i64().unwrap());
                assert!(
                    actual.len() <= visited.len(),
                    "recursive UNION emitted duplicates"
                );
            }
            Ok(())
        })
        .expect("recursive UNION must terminate within five seconds");
    actual.sort_unstable();
    // Compare the raw rows: a final DISTINCT would conceal duplicates from earlier rounds.
    assert_eq!(actual, visited.into_iter().collect::<Vec<_>>());
}
