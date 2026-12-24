//! Arrow Flight SQL over [`Service`]: queries, prepared statements with parameters, and the
//! catalogue calls a driver's object listing makes. Read only.
//!
//! Nothing is held between calls: a ticket or a prepared statement's handle is the statement and
//! its parameters, so a client can forge nothing it could not send.

use std::sync::Arc;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema, SchemaRef, UInt64Type};
use arrow::record_batch::RecordBatch;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::metadata::{SqlInfoData, SqlInfoDataBuilder};
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, CommandGetCatalogs, CommandGetDbSchemas,
    CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables, CommandPreparedStatementQuery,
    CommandStatementQuery, DoPutPreparedStatementResult, ProstMessageExt, SqlInfo,
    TicketStatementQuery,
};
use arrow_flight::{
    Action, FlightDescriptor, FlightEndpoint, FlightInfo, IpcMessage, SchemaAsIpc, Ticket,
};
use burrmill::{BurrmillError, Param};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::{StreamExt, TryStreamExt, stream};
use prost::Message;
use tokio::net::TcpListener;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

use super::Service;

/// The one catalogue and schema every table is listed in.
const CATALOG: &str = "burrmill";
const SCHEMA: &str = "main";

pub(super) async fn serve(listener: TcpListener, service: Arc<Service>) -> Result<(), String> {
    let mut info = SqlInfoDataBuilder::new();
    info.append(SqlInfo::FlightSqlServerName, "burrmill");
    info.append(
        SqlInfo::FlightSqlServerVersion,
        burrmill::engine_version().as_str(),
    );
    info.append(SqlInfo::FlightSqlServerReadOnly, true);
    let info = info.build().map_err(|e| e.to_string())?;
    Server::builder()
        .add_service(FlightServiceServer::new(Flight { service, info }))
        .serve_with_incoming(TcpIncoming::from(listener))
        .await
        .map_err(|e| format!("flight: {e}"))
}

struct Flight {
    service: Arc<Service>,
    info: SqlInfoData,
}

fn status(e: BurrmillError) -> Status {
    let m = e.to_string();
    match e {
        BurrmillError::Parse(_) | BurrmillError::Plan(_) | BurrmillError::Overflow(_) => {
            Status::invalid_argument(m)
        }
        BurrmillError::NotAllowed(_) => Status::permission_denied(m),
        BurrmillError::NoSegments(_) => Status::not_found(m),
        BurrmillError::LimitExceeded(_) => Status::resource_exhausted(m),
        BurrmillError::Cancelled => Status::cancelled(m),
        BurrmillError::Timeout => Status::deadline_exceeded(m),
        _ => Status::internal(m),
    }
}

fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}

/// A statement and its bound parameters, as a ticket or handle carries them.
fn pack(sql: &str, params: &[Param]) -> Bytes {
    let mut out = BytesMut::new();
    out.put_u32(params.len() as u32);
    for p in params {
        let (tag, text) = match p {
            Param::Null => (0, String::new()),
            Param::Bool(v) => (1, v.to_string()),
            Param::Int(v) => (2, v.to_string()),
            Param::UInt(v) => (3, v.to_string()),
            Param::Float(v) => (4, v.to_string()),
            Param::Text(v) => (5, v.clone()),
        };
        out.put_u8(tag);
        out.put_u32(text.len() as u32);
        out.put_slice(text.as_bytes());
    }
    out.put_slice(sql.as_bytes());
    out.freeze()
}

fn unpack(mut b: Bytes) -> Result<(String, Vec<Param>), Status> {
    let bad = || Status::invalid_argument("not a handle this server gave");
    if b.remaining() < 4 {
        return Err(bad());
    }
    let n = b.get_u32();
    let mut params = Vec::new();
    for _ in 0..n {
        if b.remaining() < 5 {
            return Err(bad());
        }
        let tag = b.get_u8();
        let len = b.get_u32() as usize;
        if b.remaining() < len {
            return Err(bad());
        }
        let text = String::from_utf8(b.split_to(len).into()).map_err(|_| bad())?;
        params.push(match tag {
            0 => Param::Null,
            1 => Param::Bool(text.parse().map_err(|_| bad())?),
            2 => Param::Int(text.parse().map_err(|_| bad())?),
            3 => Param::UInt(text.parse().map_err(|_| bad())?),
            4 => Param::Float(text.parse().map_err(|_| bad())?),
            5 => Param::Text(text),
            _ => return Err(bad()),
        });
    }
    let sql = String::from_utf8(b.into()).map_err(|_| bad())?;
    Ok((sql, params))
}

/// The one row of parameters a client bound.
fn row(batch: &RecordBatch) -> Result<Vec<Param>, Status> {
    batch
        .columns()
        .iter()
        .map(|a| {
            use DataType::*;
            if a.logical_nulls().is_some_and(|n| n.is_null(0)) {
                return Ok(Param::Null);
            }
            let to = |t: DataType| arrow::compute::cast(a, &t).map_err(internal);
            Ok(match a.data_type() {
                Boolean => Param::Bool(a.as_boolean().value(0)),
                Int8 | Int16 | Int32 | Int64 => {
                    Param::Int(to(Int64)?.as_primitive::<Int64Type>().value(0))
                }
                UInt8 | UInt16 | UInt32 | UInt64 => {
                    Param::UInt(to(UInt64)?.as_primitive::<UInt64Type>().value(0))
                }
                Float16 | Float32 | Float64 => {
                    Param::Float(to(Float64)?.as_primitive::<Float64Type>().value(0))
                }
                Utf8 | LargeUtf8 | Utf8View | Date32 | Date64 | Timestamp(..) | Decimal128(..)
                | Decimal256(..) => Param::Text(to(Utf8)?.as_string::<i32>().value(0).to_string()),
                t => {
                    return Err(Status::unimplemented(format!(
                        "a {t} parameter is not read"
                    )));
                }
            })
        })
        .collect()
}

type Stream = <Flight as FlightService>::DoGetStream;

/// `batches` of `schema` as a `DoGet` answers.
fn answer(schema: SchemaRef, batches: Vec<RecordBatch>) -> Response<Stream> {
    let data = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(stream::iter(batches.into_iter().map(Ok::<_, FlightError>)))
        .map_err(Status::from);
    Response::new(data.boxed())
}

fn one(batch: Result<RecordBatch, impl std::fmt::Display>) -> Result<Response<Stream>, Status> {
    let batch = batch.map_err(internal)?;
    Ok(answer(batch.schema(), vec![batch]))
}

/// A `FlightInfo` whose one ticket is `command`, to be asked of this server.
fn info(
    command: impl ProstMessageExt,
    schema: &Schema,
    descriptor: FlightDescriptor,
) -> Result<Response<FlightInfo>, Status> {
    let ticket = Ticket::new(command.as_any().encode_to_vec());
    let info = FlightInfo::new()
        .try_with_schema(schema)
        .map_err(internal)?
        .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
        .with_descriptor(descriptor);
    Ok(Response::new(info))
}

fn ipc(schema: &Schema) -> Result<Bytes, Status> {
    let message: IpcMessage = SchemaAsIpc::new(schema, &Default::default())
        .try_into()
        .map_err(internal)?;
    Ok(message.0)
}

impl Flight {
    async fn run(&self, handle: Bytes) -> Result<Response<Stream>, Status> {
        let (sql, params) = unpack(handle)?;
        let (schema, batches, slot) = self.service.run(sql, params).await.map_err(status)?;
        // A connection may ask for many at once, so each keeps its slot until it is sent.
        let held = answer(schema, batches).into_inner().map(move |m| {
            let _ = &slot;
            m
        });
        Ok(Response::new(held.boxed()))
    }

    async fn schema(&self, sql: &str) -> Result<SchemaRef, Status> {
        self.service.schema(sql.to_string()).await.map_err(status)
    }

    async fn tables(&self, q: CommandGetTables) -> Result<RecordBatch, Status> {
        let include_schema = q.include_schema;
        let mut b = q.into_builder();
        for t in self.service.engine.visible_tables() {
            let schema = if include_schema {
                let quoted = t.replace('"', "\"\"");
                self.schema(&format!("SELECT * FROM \"{quoted}\"")).await?
            } else {
                Arc::new(Schema::empty())
            };
            b.append(CATALOG, SCHEMA, t, "TABLE", &schema)
                .map_err(internal)?;
        }
        b.build().map_err(internal)
    }
}

#[tonic::async_trait]
impl FlightSqlService for Flight {
    type FlightService = Flight;

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let schema = self.schema(&query.query).await?;
        let ticket = TicketStatementQuery {
            statement_handle: pack(&query.query, &[]),
        };
        info(ticket, &schema, request.into_inner())
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<Stream>, Status> {
        self.run(ticket.statement_handle).await
    }

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let schema = self.schema(&query.query).await?;
        let parameters = Schema::new(
            (1..=super::parameters(&query.query))
                .map(|i| Field::new(format!("${i}"), DataType::Null, true))
                .collect::<Vec<_>>(),
        );
        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: pack(&query.query, &[]),
            dataset_schema: ipc(&schema)?,
            parameter_schema: ipc(&parameters)?,
        })
    }

    async fn do_put_prepared_statement_query(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<DoPutPreparedStatementResult, Status> {
        let (sql, _) = unpack(query.prepared_statement_handle)?;
        let data = request.into_inner().map_err(FlightError::from);
        let mut batches = FlightRecordBatchStream::new_from_flight_data(data);
        let mut params = Vec::new();
        let mut rows = 0;
        while let Some(batch) = batches.try_next().await.map_err(Status::from)? {
            rows += batch.num_rows();
            if rows > 1 {
                return Err(Status::unimplemented("one row of parameters at a time"));
            }
            if batch.num_rows() == 1 {
                params = row(&batch)?;
            }
        }
        Ok(DoPutPreparedStatementResult {
            prepared_statement_handle: Some(pack(&sql, &params)),
        })
    }

    async fn get_flight_info_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let (sql, _) = unpack(query.prepared_statement_handle.clone())?;
        let schema = self.schema(&sql).await?;
        info(query, &schema, request.into_inner())
    }

    async fn do_get_prepared_statement(
        &self,
        query: CommandPreparedStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<Stream>, Status> {
        self.run(query.prepared_statement_handle).await
    }

    async fn do_action_close_prepared_statement(
        &self,
        _query: ActionClosePreparedStatementRequest,
        _request: Request<Action>,
    ) -> Result<(), Status> {
        Ok(())
    }

    async fn get_flight_info_catalogs(
        &self,
        query: CommandGetCatalogs,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let schema = query.into_builder().schema();
        info(query, &schema, request.into_inner())
    }

    async fn do_get_catalogs(
        &self,
        query: CommandGetCatalogs,
        _request: Request<Ticket>,
    ) -> Result<Response<Stream>, Status> {
        let mut b = query.into_builder();
        b.append(CATALOG);
        one(b.build())
    }

    async fn get_flight_info_schemas(
        &self,
        query: CommandGetDbSchemas,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let schema = query.clone().into_builder().schema();
        info(query, &schema, request.into_inner())
    }

    async fn do_get_schemas(
        &self,
        query: CommandGetDbSchemas,
        _request: Request<Ticket>,
    ) -> Result<Response<Stream>, Status> {
        let mut b = query.into_builder();
        b.append(CATALOG, SCHEMA);
        one(b.build())
    }

    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let schema = query.clone().into_builder().schema();
        info(query, &schema, request.into_inner())
    }

    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        _request: Request<Ticket>,
    ) -> Result<Response<Stream>, Status> {
        one(self.tables(query).await)
    }

    async fn get_flight_info_table_types(
        &self,
        query: CommandGetTableTypes,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        info(query, &table_types_schema(), request.into_inner())
    }

    async fn do_get_table_types(
        &self,
        _query: CommandGetTableTypes,
        _request: Request<Ticket>,
    ) -> Result<Response<Stream>, Status> {
        let types = arrow::array::StringArray::from(vec!["TABLE"]);
        one(RecordBatch::try_new(
            Arc::new(table_types_schema()),
            vec![Arc::new(types)],
        ))
    }

    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let schema = query.clone().into_builder(&self.info).schema();
        info(query, &schema, request.into_inner())
    }

    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        _request: Request<Ticket>,
    ) -> Result<Response<Stream>, Status> {
        one(query.into_builder(&self.info).build())
    }
}

fn table_types_schema() -> Schema {
    Schema::new(vec![Field::new("table_type", DataType::Utf8, false)])
}
