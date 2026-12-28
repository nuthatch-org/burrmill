//! `burrmill serve`, asked by a Postgres client and a Flight SQL client as `burrmill q` is by a
//! user: TPC-H Q1 and Q6 answer the same all three ways, and the sandbox refuses what it must.

#![cfg(all(feature = "pg", feature = "flight"))]

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;

use arrow::array::{Array, Date32Array, Decimal128Array, Int64Array, StringArray};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow_flight::FlightInfo;
use arrow_flight::sql::CommandGetTables;
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::TryStreamExt;
use tokio_postgres::types::Type;
use tokio_postgres::{NoTls, SimpleQueryMessage};
use tonic::transport::Channel;

const Q1: &str = "SELECT l_returnflag, l_linestatus, sum(l_quantity) AS sum_qty, \
    sum(l_extendedprice) AS sum_base_price, \
    sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price, \
    sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge, \
    avg(l_quantity) AS avg_qty, avg(l_extendedprice) AS avg_price, avg(l_discount) AS avg_disc, \
    count(*) AS count_order FROM lineitem \
    WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY \
    GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus";

const Q6: &str = "SELECT sum(l_extendedprice * l_discount) AS revenue FROM lineitem \
    WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR \
    AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24";

/// Hours of work that holds little: every pair of three small ranges.
const SLOW: &str = "SELECT count(*) FROM range(5000) a, range(5000) b, range(5000) c \
    WHERE a.range + b.range + c.range < 0";

const ROWS: i64 = 5_000;

/// The columns of `lineitem` that Q1 and Q6 read, as TPC-H types them.
fn data() -> tempfile::TempDir {
    let t = tempfile::tempdir().unwrap();
    let money = |f: fn(i64) -> i64| {
        let a = Decimal128Array::from_iter_values((0..ROWS).map(|i| i128::from(f(i))))
            .with_precision_and_scale(15, 2)
            .unwrap();
        Arc::new(a) as Arc<dyn Array>
    };
    let text = |of: [&'static str; 3], step: i64| {
        let a = StringArray::from_iter_values((0..ROWS).map(|i| of[(i / step % 3) as usize]));
        Arc::new(a) as Arc<dyn Array>
    };
    let columns: Vec<(&str, Arc<dyn Array>)> = vec![
        (
            "l_orderkey",
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
        ),
        ("l_quantity", money(|i| (i * 7 % 50 + 1) * 100)),
        ("l_extendedprice", money(|i| 90_000 + i * 7_919 % 9_000_000)),
        ("l_discount", money(|i| i % 11)),
        ("l_tax", money(|i| i % 9)),
        ("l_returnflag", text(["A", "N", "R"], 1)),
        ("l_linestatus", text(["F", "O", "F"], 7)),
        (
            "l_shipdate",
            // 1992-01-01 to 1998-12-31.
            Arc::new(Date32Array::from_iter_values(
                (0..ROWS).map(|i| 8_035 + (i * 13 % 2_557) as i32),
            )),
        ),
    ];
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), false))
            .collect::<Vec<_>>(),
    ));
    let batch =
        RecordBatch::try_new(schema.clone(), columns.into_iter().map(|c| c.1).collect()).unwrap();
    let file = std::fs::File::create(t.path().join("lineitem.parquet")).unwrap();
    let mut w = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    t
}

/// What `burrmill q` prints for `sql`, a row of cells per line.
fn q(dir: &Path, sql: &str) -> Vec<Vec<String>> {
    let o = Command::new(env!("CARGO_BIN_EXE_burrmill"))
        .args(["q", sql, dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    String::from_utf8(o.stdout)
        .unwrap()
        .lines()
        .skip(1)
        .map(|l| l.split(',').map(str::to_string).collect())
        .collect()
}

struct Server {
    child: Child,
    pg: String,
    flight: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn server(dir: &Path, options: &[&str]) -> Server {
    let mut child = Command::new(env!("CARGO_BIN_EXE_burrmill"))
        .args(["serve", "--pg", "127.0.0.1:0", "--flight", "127.0.0.1:0"])
        .args(options)
        .arg(dir)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let mut address = |protocol: &str| {
        let line = lines.next().expect("the server ended").unwrap();
        let start = format!("burrmill: {protocol} listening on ");
        let rest = line
            .strip_prefix(&start)
            .unwrap_or_else(|| panic!("{line}"));
        rest.split(' ').next().unwrap().to_string()
    };
    let flight = address("flight");
    let pg = address("pg");
    Server { child, pg, flight }
}

async fn pg(s: &Server) -> tokio_postgres::Client {
    let (host, port) = s.pg.rsplit_once(':').unwrap();
    let (client, connection) = tokio_postgres::connect(
        &format!("host={host} port={port} user=anyone dbname=burrmill"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(connection);
    client
}

/// A simple query's rows, as text.
async fn simple(c: &tokio_postgres::Client, sql: &str) -> Vec<Vec<String>> {
    c.simple_query(sql)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

async fn refusal(c: &tokio_postgres::Client, sql: &str) -> (String, String) {
    let e = c.simple_query(sql).await.expect_err(sql);
    let e = e.as_db_error().unwrap_or_else(|| panic!("{e}"));
    (e.code().code().to_string(), e.message().to_string())
}

async fn flight(s: &Server) -> FlightSqlServiceClient<Channel> {
    let channel = Channel::from_shared(format!("http://{}", s.flight))
        .unwrap()
        .connect()
        .await
        .unwrap();
    FlightSqlServiceClient::new(channel)
}

async fn fetch(c: &mut FlightSqlServiceClient<Channel>, info: FlightInfo) -> Vec<RecordBatch> {
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    c.do_get(ticket).await.unwrap().try_collect().await.unwrap()
}

fn cells(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(|row| {
                b.columns()
                    .iter()
                    .map(|c| arrow::util::display::array_value_to_string(c, row).unwrap())
                    .collect()
            })
        })
        .collect()
}

#[tokio::test]
async fn q1_and_q6_answer_the_same_over_both_protocols_as_from_q() {
    let t = data();
    let s = server(t.path(), &[]);
    let pg = pg(&s).await;
    let mut flight = flight(&s).await;
    for (sql, rows) in [(Q1, 6), (Q6, 1)] {
        let want = q(t.path(), sql);
        assert_eq!(want.len(), rows, "{want:?}");
        assert!(want.iter().flatten().all(|c| !c.is_empty()), "{want:?}");
        assert_eq!(simple(&pg, sql).await, want, "pg simple");
        // The extended protocol, as a driver's prepared statement: binary results.
        let got = pg.query(sql, &[]).await.unwrap();
        assert_eq!(got.len(), rows, "pg extended");
        let info = flight.execute(sql.to_string(), None).await.unwrap();
        assert_eq!(cells(&fetch(&mut flight, info).await), want, "flight");
        let mut prepared = flight.prepare(sql.to_string(), None).await.unwrap();
        let info = prepared.execute().await.unwrap();
        assert_eq!(cells(&fetch(&mut flight, info).await), want, "prepared");
    }
}

#[tokio::test]
async fn parameters_bind_and_binary_values_arrive() {
    let t = data();
    let s = server(t.path(), &[]);
    let pg = pg(&s).await;
    let stmt = pg
        .prepare_typed(
            "SELECT l_orderkey, l_returnflag, CAST(l_orderkey AS DOUBLE) / 2, \
             l_orderkey > 1, l_shipdate, CAST(NULL AS BIGINT) \
             FROM lineitem WHERE l_orderkey = $1 AND l_returnflag = $2",
            &[Type::INT8, Type::TEXT],
        )
        .await
        .unwrap();
    let rows = pg.query(&stmt, &[&2_i64, &"R"]).await.unwrap();
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    assert_eq!(r.get::<_, i64>(0), 2);
    assert_eq!(r.get::<_, &str>(1), "R");
    assert_eq!(r.get::<_, f64>(2), 1.0);
    assert!(r.get::<_, bool>(3));
    assert_eq!(r.get::<_, Option<i64>>(5), None);
    assert_eq!(*r.columns()[4].type_(), Type::DATE);

    let mut flight = flight(&s).await;
    let mut prepared = flight
        .prepare(
            "SELECT l_orderkey FROM lineitem WHERE l_orderkey < $1 ORDER BY 1".into(),
            None,
        )
        .await
        .unwrap();
    let bound =
        RecordBatch::try_from_iter([("$1", Arc::new(Int64Array::from(vec![3])) as Arc<dyn Array>)])
            .unwrap();
    prepared.set_parameters(bound).unwrap();
    let info = prepared.execute().await.unwrap();
    assert_eq!(
        cells(&fetch(&mut flight, info).await),
        [["0"], ["1"], ["2"]]
    );
}

#[tokio::test]
async fn the_sandbox_is_the_default_and_trusted_is_asked_for() {
    let t = data();
    let s = server(t.path(), &["--max-result-bytes", "4096", "--timeout", "1"]);
    let c = pg(&s).await;
    assert_eq!(refusal(&c, "EXPLAIN SELECT 1").await.0, "42501");
    let (_, m) = refusal(&c, "SELECT * FROM lineitem").await;
    assert!(m.contains("larger than the 4096 bytes"), "{m}");
    let (code, m) = refusal(&c, SLOW).await;
    assert_eq!(code, "57014", "{m}");
    assert_eq!(refusal(&c, "SET timezone = 'UTC'").await.0.len(), 5);
    c.batch_execute("SET extra_float_digits = 3").await.unwrap();
    c.batch_execute("BEGIN").await.unwrap();
    assert_eq!(simple(&c, "SELECT 1").await, [["1"]]);
    c.batch_execute("COMMIT").await.unwrap();
    c.batch_execute("COPY lineitem TO '/tmp/x'")
        .await
        .unwrap_err();
    // A refusal leaves the connection usable.
    assert_eq!(
        simple(&c, "SELECT count(*) FROM lineitem").await,
        [["5000"]]
    );
    let mut f = flight(&s).await;
    let info = f.execute("EXPLAIN SELECT 1".into(), None).await.unwrap();
    let e = f.do_get(info.endpoint[0].ticket.clone().unwrap()).await;
    assert!(e.is_err(), "EXPLAIN over flight");

    let s = server(t.path(), &["--trusted", "--max-result-bytes", "16"]);
    let c = pg(&s).await;
    assert!(!simple(&c, "EXPLAIN SELECT 1").await.is_empty());
    assert_eq!(simple(&c, "SELECT * FROM lineitem").await.len(), 5_000);
}

#[tokio::test]
async fn a_cancel_request_stops_the_statement() {
    let t = data();
    let s = server(t.path(), &["--trusted"]);
    let c = pg(&s).await;
    let token = c.cancel_token();
    let cancel = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        token.cancel_query(NoTls).await.unwrap();
    });
    let (code, _) = refusal(&c, SLOW).await;
    assert_eq!(code, "57014");
    cancel.await.unwrap();
    assert_eq!(simple(&c, "SELECT 1").await, [["1"]]);
}

/// The types a statement is described with are the ones its answer has, with rows and without.
#[tokio::test]
async fn a_statement_is_described_as_it_answers() {
    let t = data();
    let s = server(t.path(), &[]);
    let pg = pg(&s).await;
    let mut f = flight(&s).await;
    let shapes = "SELECT avg(l_quantity), sum(l_tax), sum(l_orderkey), avg(l_orderkey), \
        min(l_shipdate), count(*), max(l_returnflag), 1.5, l_linestatus || 'x' \
        FROM lineitem";
    for filter in ["", " WHERE l_orderkey < 0"] {
        let sql = format!("{shapes}{filter} GROUP BY l_linestatus");
        let info = f.execute(sql.clone(), None).await.unwrap();
        let described = info.clone().try_decode_schema().unwrap();
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let mut answer = f.do_get(ticket).await.unwrap();
        let batches: Vec<RecordBatch> = (&mut answer).try_collect().await.unwrap();
        let types = |s: &Schema| {
            s.fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(types(answer.schema().unwrap()), types(&described), "{sql}");
        assert_eq!(batches.is_empty(), !filter.is_empty());
        // Binary results, read by the types the statement was prepared with.
        let stmt = pg.prepare(&sql).await.unwrap();
        for row in pg.query(&stmt, &[]).await.unwrap() {
            assert!(row.get::<_, i64>(5) > 0);
        }
    }
}

#[tokio::test]
async fn flight_lists_the_tables() {
    let t = data();
    let s = server(t.path(), &[]);
    let mut f = flight(&s).await;
    let info = f
        .get_tables(CommandGetTables {
            catalog: None,
            db_schema_filter_pattern: None,
            table_name_filter_pattern: None,
            table_types: Vec::new(),
            include_schema: true,
        })
        .await
        .unwrap();
    let listed = cells(&fetch(&mut f, info).await);
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0][..4], ["burrmill", "main", "lineitem", "TABLE"]);
    let info = f.get_catalogs().await.unwrap();
    assert_eq!(cells(&fetch(&mut f, info).await), [["burrmill"]]);
    let info = f.get_table_types().await.unwrap();
    assert_eq!(cells(&fetch(&mut f, info).await), [["TABLE"]]);
    let info = f.get_sql_info(Vec::new()).await.unwrap();
    assert!(!cells(&fetch(&mut f, info).await).is_empty());
}
