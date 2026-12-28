//// Burrmill from Gleam, on the BEAM. The NIF (`native/`) calls the C ABI, and runs each
//// statement on a dirty scheduler, so a query never blocks a normal one.

pub type Engine

/// `status` is the `BurrmillStatus` number from `burrmill.h`.
pub type Failure {
  Failure(status: Int, message: String)
}

/// Every value but NULL is the text Arrow prints it as, exact for integers and decimals of any
/// width.
pub type Cell {
  Null
  Text(String)
}

pub type Answer {
  Answer(columns: List(String), rows: List(List(Cell)))
}

/// Opens a nest root.
@external(erlang, "burrmill_ffi", "open")
pub fn open(path: String) -> Result(Engine, Failure)

/// Opens a Parquet file or directory as `table`.
@external(erlang, "burrmill_ffi", "open_table")
pub fn open_table(path: String, table: String) -> Result(Engine, Failure)

@external(erlang, "burrmill_ffi", "sql")
pub fn sql(engine: Engine, statement: String) -> Result(Answer, Failure)

/// The statement's receipt, as one line of JSON.
@external(erlang, "burrmill_ffi", "receipt")
pub fn receipt(engine: Engine, statement: String) -> Result(String, Failure)

@external(erlang, "burrmill_ffi", "verify")
pub fn verify(engine: Engine, receipt: String) -> Result(Nil, Failure)

/// Also done when the engine is garbage collected. Calls after it fail.
@external(erlang, "burrmill_ffi", "close")
pub fn close(engine: Engine) -> Nil
