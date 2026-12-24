//// A query over a Parquet directory, and a receipt check: examples/run.sh gleam

import burrmill.{type Cell, Null, Text}

const query = "SELECT addr, sum(value) AS total FROM t GROUP BY addr ORDER BY addr"

pub fn main() -> Nil {
  let assert Ok(engine) = burrmill.open_table(directory(), "t")
  let assert Ok(answer) = burrmill.sql(engine, query)
  println(line(answer.columns, fn(name) { name }))
  print_rows(answer.rows)
  let assert Ok(receipt) = burrmill.receipt(engine, query)
  let assert Ok(Nil) = burrmill.verify(engine, receipt)
  println("receipt verified")
  let assert Error(_) = burrmill.verify(engine, tamper(receipt))
  println("tampered receipt refused")
  burrmill.close(engine)
}

fn print_rows(rows: List(List(Cell))) -> Nil {
  case rows {
    [] -> Nil
    [row, ..rest] -> {
      println(line(row, text))
      print_rows(rest)
    }
  }
}

fn line(items: List(a), show: fn(a) -> String) -> String {
  case items {
    [] -> ""
    [item] -> show(item)
    [item, ..rest] -> show(item) <> " " <> line(rest, show)
  }
}

fn text(cell: Cell) -> String {
  case cell {
    Null -> "NULL"
    Text(value) -> value
  }
}

@external(erlang, "example_ffi", "println")
fn println(line: String) -> Nil

@external(erlang, "example_ffi", "directory")
fn directory() -> String

@external(erlang, "example_ffi", "tamper")
fn tamper(receipt: String) -> String
