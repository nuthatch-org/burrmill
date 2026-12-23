//! The Postgres wire protocol, simple and extended, over [`Service`].
//!
//! Statements are Burrmill's SQL, not PostgreSQL's, and there is no `pg_catalog`. What drivers send
//! around a query is answered here: transaction verbs (nothing is ever written), a few `SET`s that
//! change no answer, and `SHOW` of a few fixed settings.

use std::fmt::Debug;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{
    DataType, Date32Type, Float64Type, Int64Type, Schema, Time64MicrosecondType, TimeUnit,
    TimestampMicrosecondType,
};
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use async_trait::async_trait;
use burrmill::{BurrmillError, Param};
use bytes::{BufMut, BytesMut};
use futures::{Sink, stream};
use pgwire::api::auth::StartupHandler;
use pgwire::api::auth::noop::NoopStartupHandler;
use pgwire::api::cancel::{CancelHandler, DefaultCancelHandler};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    DescribePortalResponse, DescribeStatementResponse, FieldFormat, FieldInfo, QueryResponse,
    Response, Tag,
};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, ConnectionManager, PgWireServerHandlers, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::data::DataRow;
use pgwire::tokio::process_socket;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use super::Service;

pub(super) async fn serve(
    listener: TcpListener,
    service: Arc<Service>,
    max_connections: usize,
) -> Result<(), String> {
    let manager = Arc::new(ConnectionManager::new());
    let handlers = Arc::new(Handlers {
        query: Arc::new(Query {
            service,
            parser: Arc::new(Parser),
        }),
        startup: Arc::new(Startup(manager.clone())),
        cancel: Arc::new(DefaultCancelHandler::new(manager)),
    });
    let slots = Arc::new(Semaphore::new(max_connections));
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(x) => x,
            Err(e) => {
                // Out of file descriptors, or a connection reset before it was taken.
                eprintln!("burrmill: pg: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        // Past the bound the connection is closed rather than queued.
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let handlers = handlers.clone();
        tokio::spawn(async move {
            let _slot = slot;
            // A broken connection is the client's to report.
            let _ = process_socket(socket, None, handlers).await;
        });
    }
}

struct Handlers {
    query: Arc<Query>,
    startup: Arc<Startup>,
    cancel: Arc<DefaultCancelHandler>,
}

impl PgWireServerHandlers for Handlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.query.clone()
    }
    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.query.clone()
    }
    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.startup.clone()
    }
    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.cancel.clone()
    }
}

/// No authentication; registers each connection so that its statements can be cancelled.
struct Startup(Arc<ConnectionManager>);

impl NoopStartupHandler for Startup {
    fn connection_manager(&self) -> Option<Arc<ConnectionManager>> {
        Some(self.0.clone())
    }
}

/// A statement the server answers itself.
enum Own {
    /// Accepted, doing nothing.
    Done(&'static str),
    Begin,
    End(&'static str),
    Show(String, &'static str),
}

fn own(sql: &str) -> Option<Own> {
    let sql = sql.trim().trim_end_matches(';').trim();
    if sql.contains(';') {
        return None;
    }
    let lower = sql.to_ascii_lowercase();
    let words: Vec<&str> = lower
        .split(|c: char| c.is_whitespace() || c == '=')
        .filter(|w| !w.is_empty())
        .collect();
    Some(match words.as_slice() {
        ["begin", ..] | ["start", "transaction", ..] => Own::Begin,
        ["commit" | "end"] | ["commit" | "end", "transaction" | "work"] => Own::End("COMMIT"),
        ["rollback" | "abort"] | ["rollback" | "abort", "transaction" | "work"] => {
            Own::End("ROLLBACK")
        }
        ["discard", "all"] => Own::Done("DISCARD ALL"),
        ["deallocate", ..] => Own::Done("DEALLOCATE"),
        // What drivers set as they connect. None changes an answer here; any other SET is refused
        // by the engine, so that nobody believes a setting took.
        [
            "set",
            "extra_float_digits" | "application_name" | "client_min_messages",
            ..,
        ] => Own::Done("SET"),
        ["set", "client_encoding", "to", v] | ["set", "client_encoding", v]
            if matches!(v.trim_matches('\''), "utf8" | "utf-8" | "unicode") =>
        {
            Own::Done("SET")
        }
        ["show", name] => {
            let value = match *name {
                "server_version" => "16.0",
                "server_encoding" | "client_encoding" => "UTF8",
                "standard_conforming_strings" => "on",
                "transaction_isolation" => "read committed",
                "search_path" => "main",
                _ => return None,
            };
            Own::Show(name.to_string(), value)
        }
        _ => return None,
    })
}

fn text_field(name: &str) -> FieldInfo {
    FieldInfo::new(name.into(), None, None, Type::TEXT, FieldFormat::Text)
}

fn pg_type(t: &DataType) -> Type {
    use DataType::*;
    match t {
        Boolean => Type::BOOL,
        Int8 | Int16 | UInt8 => Type::INT2,
        Int32 | UInt16 => Type::INT4,
        Int64 | UInt32 => Type::INT8,
        UInt64 | Decimal32(..) | Decimal64(..) | Decimal128(..) | Decimal256(..) => Type::NUMERIC,
        Float16 | Float32 => Type::FLOAT4,
        Float64 => Type::FLOAT8,
        Binary | LargeBinary | BinaryView | FixedSizeBinary(_) => Type::BYTEA,
        Date32 | Date64 => Type::DATE,
        Timestamp(_, None) => Type::TIMESTAMP,
        Timestamp(_, Some(_)) => Type::TIMESTAMPTZ,
        Time32(_) | Time64(_) => Type::TIME,
        Dictionary(_, v) => pg_type(v),
        // Text, and whatever Postgres has no like type for, as text.
        _ => Type::TEXT,
    }
}

fn fields(schema: &Schema, format: &Format) -> Vec<FieldInfo> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            FieldInfo::new(
                f.name().clone(),
                None,
                None,
                pg_type(f.data_type()),
                format.format_for(i),
            )
        })
        .collect()
}

fn user_error(code: &str, message: String) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".into(),
        code.into(),
        message,
    )))
}

fn engine_error(e: BurrmillError) -> PgWireError {
    let code = match &e {
        BurrmillError::Parse(_) => "42601",
        BurrmillError::NotAllowed(_) => "42501",
        BurrmillError::NoSegments(_) => "42P01",
        BurrmillError::Plan(_) => "42000",
        BurrmillError::Overflow(_) => "22003",
        BurrmillError::LimitExceeded(_) => "54000",
        BurrmillError::Cancelled | BurrmillError::Timeout => "57014",
        _ => "XX000",
    };
    user_error(code, e.to_string())
}

/// One value of a `numeric` in the binary format, from its decimal text.
fn numeric(text: &str, out: &mut BytesMut) {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, text),
    };
    let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
    // Base 10,000 digits, grouped outwards from the point.
    let int = format!("{}{int}", "0".repeat((4 - int.len() % 4) % 4));
    let dscale = frac.len();
    let frac = format!("{frac}{}", "0".repeat((4 - frac.len() % 4) % 4));
    let mut groups: Vec<i16> = format!("{int}{frac}")
        .as_bytes()
        .chunks(4)
        .map(|c| c.iter().fold(0, |n, d| n * 10 + i16::from(d - b'0')))
        .collect();
    let mut weight = (int.len() / 4) as i16 - 1;
    let leading = groups.iter().take_while(|g| **g == 0).count();
    groups.drain(..leading);
    weight -= leading as i16;
    while groups.last() == Some(&0) {
        groups.pop();
    }
    if groups.is_empty() {
        weight = 0;
    }
    out.put_i16(groups.len() as i16);
    out.put_i16(weight);
    out.put_u16(if negative && !groups.is_empty() {
        0x4000
    } else {
        0
    });
    out.put_i16(dscale as i16);
    for g in groups {
        out.put_i16(g);
    }
}

/// Days and microseconds from 1970-01-01 to 2000-01-01, where Postgres counts from.
const PG_EPOCH_DAYS: i32 = 10_957;
const PG_EPOCH_MICROS: i64 = PG_EPOCH_DAYS as i64 * 86_400_000_000;

/// A column ready to be written in one format.
struct Column {
    array: ArrayRef,
    ty: Type,
    format: FieldFormat,
}

impl Column {
    fn new(array: &ArrayRef, field: &FieldInfo) -> PgWireResult<Self> {
        use DataType::*;
        let ty = field.datatype().clone();
        let format = field.format();
        let micros = TimeUnit::Microsecond;
        // To the one Arrow type each wire form is written from. Text is written from the column as
        // it is, so that it reads as `burrmill q` prints it.
        let to = match (array.data_type(), format) {
            (Dictionary(_, v), _) => Some(v.as_ref().clone()),
            // The same instant, without needing the zone's name looked up.
            (Timestamp(u, Some(_)), FieldFormat::Text) => {
                Some(Timestamp(*u, Some("+00:00".into())))
            }
            (_, FieldFormat::Text) => None,
            _ if ty == Type::INT2 || ty == Type::INT4 || ty == Type::INT8 => Some(Int64),
            _ if ty == Type::FLOAT4 || ty == Type::FLOAT8 => Some(Float64),
            _ if ty == Type::BYTEA => Some(Binary),
            _ if ty == Type::DATE => Some(Date32),
            _ if ty == Type::TIME => Some(Time64(micros)),
            _ if ty == Type::TIMESTAMP => Some(Timestamp(micros, None)),
            _ if ty == Type::TIMESTAMPTZ => Some(Timestamp(micros, Some("+00:00".into()))),
            _ => None,
        };
        let array = match to {
            Some(t) if &t != array.data_type() => {
                arrow::compute::cast(array, &t).map_err(|e| user_error("XX000", e.to_string()))?
            }
            _ => array.clone(),
        };
        Ok(Self { array, ty, format })
    }

    /// The value at `row`, its length first, as a `DataRow` holds it.
    fn write(&self, formatter: &ArrayFormatter, row: usize, out: &mut BytesMut) {
        let a = &self.array;
        if a.logical_nulls().is_some_and(|n| n.is_null(row)) {
            out.put_i32(-1);
            return;
        }
        let at = out.len();
        out.put_i32(0);
        let ty = &self.ty;
        let text = || formatter.value(row).to_string();
        if *ty == Type::BOOL {
            let v = a.as_boolean().value(row);
            match self.format {
                FieldFormat::Text => out.put_slice(if v { b"t" } else { b"f" }),
                FieldFormat::Binary => out.put_u8(v.into()),
            }
        } else if *ty == Type::BYTEA {
            // The formatter writes bytes as bare hex.
            match self.format {
                FieldFormat::Text => {
                    out.put_slice(b"\\x");
                    out.put_slice(text().as_bytes());
                }
                FieldFormat::Binary => out.put_slice(a.as_binary::<i32>().value(row)),
            }
        } else if self.format == FieldFormat::Text {
            let s = text();
            let s = match s.as_str() {
                "inf" if *ty == Type::FLOAT4 || *ty == Type::FLOAT8 => "Infinity",
                "-inf" if *ty == Type::FLOAT4 || *ty == Type::FLOAT8 => "-Infinity",
                s => s,
            };
            out.put_slice(s.as_bytes());
        } else if *ty == Type::INT2 {
            out.put_i16(a.as_primitive::<Int64Type>().value(row) as i16);
        } else if *ty == Type::INT4 {
            out.put_i32(a.as_primitive::<Int64Type>().value(row) as i32);
        } else if *ty == Type::INT8 {
            out.put_i64(a.as_primitive::<Int64Type>().value(row));
        } else if *ty == Type::FLOAT4 {
            out.put_f32(a.as_primitive::<Float64Type>().value(row) as f32);
        } else if *ty == Type::FLOAT8 {
            out.put_f64(a.as_primitive::<Float64Type>().value(row));
        } else if *ty == Type::NUMERIC {
            numeric(&text(), out);
        } else if *ty == Type::DATE {
            out.put_i32(a.as_primitive::<Date32Type>().value(row) - PG_EPOCH_DAYS);
        } else if *ty == Type::TIME {
            out.put_i64(a.as_primitive::<Time64MicrosecondType>().value(row));
        } else if *ty == Type::TIMESTAMP || *ty == Type::TIMESTAMPTZ {
            let v = a.as_primitive::<TimestampMicrosecondType>().value(row);
            out.put_i64(v - PG_EPOCH_MICROS);
        } else {
            out.put_slice(text().as_bytes());
        }
        let len = (out.len() - at - 4) as i32;
        out[at..at + 4].copy_from_slice(&len.to_be_bytes());
    }
}

fn rows(batch: &RecordBatch, fields: &[FieldInfo]) -> PgWireResult<Vec<PgWireResult<DataRow>>> {
    if batch.num_columns() != fields.len() {
        return Err(user_error(
            "XX000",
            "the answer's columns differ from the ones described".into(),
        ));
    }
    let columns: Vec<Column> = batch
        .columns()
        .iter()
        .zip(fields)
        .map(|(a, f)| Column::new(a, f))
        .collect::<PgWireResult<_>>()?;
    let options = FormatOptions::new()
        .with_display_error(false)
        .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.f"))
        .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.f%:z"));
    let formatters: Vec<ArrayFormatter> = columns
        .iter()
        .map(|c| ArrayFormatter::try_new(c.array.as_ref(), &options))
        .collect::<Result<_, _>>()
        .map_err(|e| user_error("XX000", e.to_string()))?;
    let count = fields.len() as i16;
    Ok((0..batch.num_rows())
        .map(|row| {
            let mut data = BytesMut::new();
            for (c, f) in columns.iter().zip(&formatters) {
                c.write(f, row, &mut data);
            }
            Ok(DataRow::new(data, count))
        })
        .collect())
}

fn response(fields: Vec<FieldInfo>, batches: Vec<RecordBatch>) -> Response {
    let fields = Arc::new(fields);
    let schema = fields.clone();
    // A batch is encoded as the client takes it.
    let data = futures::StreamExt::flat_map(stream::iter(batches), move |b| {
        stream::iter(rows(&b, &schema).unwrap_or_else(|e| vec![Err(e)]))
    });
    Response::Query(QueryResponse::new(fields, data))
}

struct Query {
    service: Arc<Service>,
    parser: Arc<Parser>,
}

impl Query {
    async fn answer(
        &self,
        sql: &str,
        params: Vec<Param>,
        format: &Format,
    ) -> PgWireResult<Response> {
        Ok(match own(sql) {
            Some(Own::Done(tag)) => Response::Execution(Tag::new(tag)),
            Some(Own::Begin) => Response::TransactionStart(Tag::new("BEGIN")),
            Some(Own::End(tag)) => Response::TransactionEnd(Tag::new(tag)),
            Some(Own::Show(name, value)) => {
                let mut data = BytesMut::new();
                data.put_i32(value.len() as i32);
                data.put_slice(value.as_bytes());
                Response::Query(QueryResponse::new(
                    Arc::new(vec![text_field(&name)]),
                    stream::iter([Ok(DataRow::new(data, 1))]),
                ))
            }
            None => {
                // One answer a connection, and connections are bounded: the slot goes back now.
                let (schema, batches, _) = self
                    .service
                    .run(sql.to_string(), params)
                    .await
                    .map_err(engine_error)?;
                response(fields(&schema, format), batches)
            }
        })
    }

    async fn describe(&self, sql: &str, format: &Format) -> PgWireResult<Vec<FieldInfo>> {
        Ok(match own(sql) {
            Some(Own::Show(name, _)) => vec![text_field(&name)],
            Some(_) => Vec::new(),
            None => {
                let schema = self
                    .service
                    .schema(sql.to_string())
                    .await
                    .map_err(engine_error)?;
                fields(&schema, format)
            }
        })
    }
}

#[async_trait]
impl SimpleQueryHandler for Query {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // A client that goes takes its statement with it.
        client.set_cancel_on_disconnect(true);
        Ok(vec![
            self.answer(query, Vec::new(), &Format::UnifiedText).await?,
        ])
    }
}

struct Parser;

#[async_trait]
impl QueryParser for Parser {
    type Statement = String;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Option<String>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        Ok(Some(sql.to_string()))
    }

    fn get_parameter_types(&self, sql: &String) -> PgWireResult<Vec<Type>> {
        Ok(vec![Type::TEXT; super::parameters(sql)])
    }

    fn get_result_schema(
        &self,
        _sql: &String,
        _format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        // Describing plans, which `Query` does off the async threads.
        Ok(Vec::new())
    }
}

/// A bound parameter as the engine takes it, read as the type the client declared.
fn parameter(value: Option<&[u8]>, ty: Option<&Type>, binary: bool) -> PgWireResult<Param> {
    let Some(v) = value else {
        return Ok(Param::Null);
    };
    let bad = || user_error("22P02", "a parameter does not read as its type".into());
    let ty = ty.cloned().unwrap_or(Type::TEXT);
    let textual = [Type::TEXT, Type::VARCHAR, Type::BPCHAR, Type::UNKNOWN].contains(&ty);
    if binary && !textual {
        macro_rules! int {
            ($t:ty) => {
                <$t>::from_be_bytes(v.try_into().map_err(|_| bad())?)
            };
        }
        return Ok(match ty {
            Type::BOOL => Param::Bool(v == [1]),
            Type::INT2 => Param::Int(int!(i16).into()),
            Type::INT4 => Param::Int(int!(i32).into()),
            Type::INT8 => Param::Int(int!(i64)),
            Type::FLOAT4 => Param::Float(int!(f32).into()),
            Type::FLOAT8 => Param::Float(int!(f64)),
            _ => {
                return Err(user_error(
                    "0A000",
                    format!("a {} parameter is not read in binary; send it as text", ty),
                ));
            }
        });
    }
    let s = std::str::from_utf8(v).map_err(|_| bad())?;
    Ok(match ty {
        Type::BOOL => Param::Bool(matches!(s, "t" | "true" | "1")),
        Type::INT2 | Type::INT4 | Type::INT8 => Param::Int(s.parse().map_err(|_| bad())?),
        Type::FLOAT4 | Type::FLOAT8 => Param::Float(s.parse().map_err(|_| bad())?),
        _ => Param::Text(s.to_string()),
    })
}

#[async_trait]
impl ExtendedQueryHandler for Query {
    type Statement = String;
    type QueryParser = Parser;

    fn query_parser(&self) -> Arc<Parser> {
        self.parser.clone()
    }

    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        target: &StoredStatement<String>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = String>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let declared = &target.parameter_types;
        let n = declared.len().max(super::parameters(&target.statement));
        let types = (0..n)
            .map(|i| declared.get(i).cloned().flatten().unwrap_or(Type::TEXT))
            .collect();
        let fields = self
            .describe(&target.statement, &Format::UnifiedText)
            .await?;
        Ok(DescribeStatementResponse::new(types, fields))
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        target: &Portal<String>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = String>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let fields = self
            .describe(&target.statement.statement, &target.result_column_format)
            .await?;
        Ok(DescribePortalResponse::new(fields))
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<String>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = String>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        client.set_cancel_on_disconnect(true);
        let types = &portal.statement.parameter_types;
        let params = portal
            .parameters
            .iter()
            .enumerate()
            .map(|(i, v)| {
                parameter(
                    v.as_deref(),
                    types.get(i).and_then(Option::as_ref),
                    portal.parameter_format.format_for(i) == FieldFormat::Binary,
                )
            })
            .collect::<PgWireResult<Vec<_>>>()?;
        self.answer(
            &portal.statement.statement,
            params,
            &portal.result_column_format,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_numeric_is_base_ten_thousand_digits_about_the_point() {
        // ndigits, weight, sign, dscale, digits.
        for (text, words) in [
            ("0", vec![0, 0, 0, 0]),
            ("0.00", vec![0, 0, 0, 2]),
            ("1", vec![1, 0, 0, 0, 1]),
            ("-12345.678", vec![3, 1, 0x4000, 3, 1, 2345, 6780]),
            ("100000000", vec![1, 2, 0, 0, 1]),
            ("0.00001", vec![1, -2, 0, 5, 1000]),
        ] {
            let mut out = BytesMut::new();
            numeric(text, &mut out);
            let got: Vec<i32> = out
                .chunks(2)
                .map(|c| i16::from_be_bytes([c[0], c[1]]).into())
                .collect();
            assert_eq!(got, words, "{text}");
        }
    }

    #[test]
    fn only_the_listed_statements_are_answered_here() {
        for sql in [
            "BEGIN",
            "begin read only",
            "COMMIT;",
            "ROLLBACK",
            "SET extra_float_digits = 3",
            "SET client_encoding TO 'UTF8'",
            "SHOW search_path",
        ] {
            assert!(own(sql).is_some(), "{sql}");
        }
        for sql in [
            "SET timezone = 'UTC'",
            "SET client_encoding = 'LATIN1'",
            "SHOW tables",
            "BEGIN; DELETE FROM t",
            "SELECT 1",
        ] {
            assert!(own(sql).is_none(), "{sql}");
        }
    }
}
