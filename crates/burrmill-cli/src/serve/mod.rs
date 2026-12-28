//! `burrmill serve`: the tables over Arrow Flight SQL (`flight.rs`, feature `flight`) and the
//! Postgres wire protocol (`pg.rs`, feature `pg`), for BI tools and notebooks (#392).
//!
//! One [`Engine`] serves every connection, so `--memory`, `--threads` and the engine's admission gate
//! bound all statements together. By default it is opened as docs/sandbox.md says a host of
//! untrusted SQL must open it: no `EXPLAIN`, a deadline on every statement, and a cap on the size of
//! an answer. `--trusted` lifts those three. Neither protocol authenticates anybody.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use burrmill::{BurrmillError, CancelToken, Engine, Param, Stop};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[cfg(feature = "flight")]
mod flight;
#[cfg(feature = "pg")]
mod pg;

/// Where each protocol listens when `serve` is given neither address.
const FLIGHT_ADDR: &str = "127.0.0.1:32010";
const PG_ADDR: &str = "127.0.0.1:5432";

/// What `serve` was asked for, beyond the engine's own options.
#[derive(Debug)]
pub struct Options {
    pub flight: Option<String>,
    pub pg: Option<String>,
    pub trusted: bool,
    /// The deadline of each statement in the sandbox.
    pub timeout: Duration,
    /// The most an answer may hold in the sandbox.
    pub max_result_bytes: usize,
    /// Statements running or waiting at once, and Postgres connections open at once.
    pub max_connections: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            flight: None,
            pg: None,
            trusted: false,
            timeout: Duration::from_secs(30),
            max_result_bytes: 32 << 20,
            max_connections: 64,
        }
    }
}

/// The engine and the bounds both protocols run statements under.
pub struct Service {
    engine: Arc<Engine>,
    trusted: bool,
    timeout: Duration,
    max_result_bytes: usize,
    slots: Arc<Semaphore>,
}

/// Cancels its statement when dropped, as it is when a client cancels or goes.
struct CancelOnDrop(CancelToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn internal(e: impl std::fmt::Display) -> BurrmillError {
    BurrmillError::Internal(e.to_string())
}

impl Service {
    fn new(engine: Arc<Engine>, o: &Options) -> Self {
        engine.set_explain(o.trusted);
        Self {
            engine,
            trusted: o.trusted,
            timeout: o.timeout,
            max_result_bytes: o.max_result_bytes,
            slots: Arc::new(Semaphore::new(o.max_connections)),
        }
    }

    /// `sql`'s answer, held whole: a client that reads slowly then holds no place at the engine's
    /// gate. It comes with the statement's slot, for a protocol that does not otherwise bound the
    /// answers it has still to send to keep until this one is sent. Run off the async threads.
    async fn run(
        &self,
        sql: String,
        params: Vec<Param>,
    ) -> Result<(SchemaRef, Vec<RecordBatch>, OwnedSemaphorePermit), BurrmillError> {
        let slot = self.slots.clone().acquire_owned().await.map_err(internal)?;
        let stop = Stop {
            cancel: CancelToken::default(),
            deadline: (!self.trusted).then(|| Instant::now() + self.timeout),
        };
        let _cancel = CancelOnDrop(stop.cancel.clone());
        let engine = self.engine.clone();
        let cap = (!self.trusted).then_some(self.max_result_bytes);
        tokio::task::spawn_blocking(move || {
            let mut out: Vec<RecordBatch> = Vec::new();
            let mut held = 0;
            engine.sql_for_each_stoppable(&sql, &params, &stop, None, |b| {
                held += b.get_array_memory_size();
                match cap {
                    Some(cap) if held > cap => Err(BurrmillError::LimitExceeded(format!(
                        "the answer is larger than the {cap} bytes this server returns; add a \
                         LIMIT or aggregate"
                    ))),
                    _ => {
                        out.push(b);
                        Ok(())
                    }
                }
            })?;
            let schema = match out.first() {
                Some(b) => b.schema(),
                None => engine.result_schema(&sql)?,
            };
            Ok((schema, out, slot))
        })
        .await
        .map_err(internal)?
    }

    /// `sql`'s result schema, without running it.
    async fn schema(&self, sql: String) -> Result<SchemaRef, BurrmillError> {
        let slot = self.slots.clone().acquire_owned().await.map_err(internal)?;
        let engine = self.engine.clone();
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            engine.result_schema(&sql)
        })
        .await
        .map_err(internal)?
    }
}

/// How many parameters `sql` takes: the highest `$n` in it.
fn parameters(sql: &str) -> usize {
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::tokenizer::{Token, Tokenizer};
    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
        return 0;
    };
    tokens
        .iter()
        .filter_map(|t| match t {
            Token::Placeholder(p) => p.strip_prefix('$')?.parse::<u16>().ok(),
            _ => None,
        })
        .max()
        .map_or(0, usize::from)
}

async fn bind(protocol: &str, addr: &str) -> Result<(TcpListener, SocketAddr), String> {
    let l = TcpListener::bind(addr)
        .await
        .map_err(|e| format!("{addr}: {e}"))?;
    let at = l.local_addr().map_err(|e| e.to_string())?;
    if !at.ip().is_loopback() {
        eprintln!(
            "burrmill: warning: {protocol} on {at} has no authentication and no TLS; anyone who \
             can reach it can read every table"
        );
    }
    Ok((l, at))
}

/// Serve `engine` until the process is stopped. Every listener is bound, and named on stderr,
/// before any connection is taken.
pub fn serve(engine: Engine, mut o: Options) -> Result<(), String> {
    if o.flight.is_none() && o.pg.is_none() {
        o.flight = cfg!(feature = "flight").then(|| FLIGHT_ADDR.to_string());
        o.pg = cfg!(feature = "pg").then(|| PG_ADDR.to_string());
    }
    if o.flight.is_some() && !cfg!(feature = "flight") {
        return Err("this burrmill was built without --features flight".into());
    }
    if o.pg.is_some() && !cfg!(feature = "pg") {
        return Err("this burrmill was built without --features pg".into());
    }
    // Held here too: an engine has a runtime of its own, which must not be dropped inside ours.
    let engine = Arc::new(engine);
    let service = Arc::new(Service::new(engine.clone(), &o));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    runtime.block_on(async {
        let mut servers = tokio::task::JoinSet::new();
        #[cfg(feature = "flight")]
        let flight = match &o.flight {
            Some(addr) => Some(bind("flight", addr).await?),
            None => None,
        };
        #[cfg(feature = "pg")]
        let pg = match &o.pg {
            Some(addr) => Some(bind("pg", addr).await?),
            None => None,
        };
        let mode = if o.trusted { "trusted" } else { "sandbox" };
        #[cfg(feature = "flight")]
        if let Some((listener, at)) = flight {
            eprintln!("burrmill: flight listening on {at} ({mode})");
            servers.spawn(flight::serve(listener, service.clone()));
        }
        #[cfg(feature = "pg")]
        if let Some((listener, at)) = pg {
            eprintln!("burrmill: pg listening on {at} ({mode})");
            servers.spawn(pg::serve(listener, service.clone(), o.max_connections));
        }
        match servers.join_next().await {
            Some(r) => r.map_err(|e| e.to_string())?,
            None => Ok(()),
        }
    })
}
