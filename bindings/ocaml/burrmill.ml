type engine

exception Error of int * string

let () = Callback.register_exception "burrmill.error" (Error (0, ""))

type answer = { columns : string list; rows : string option list list }

external open_stub : string -> string option -> engine = "bm_ml_open"

(* Columns and rows both come back last first. *)
external sql_stub : engine -> string -> string list * string option list list = "bm_ml_sql"

external receipt : engine -> string -> string = "bm_ml_receipt"
external verify : engine -> string -> unit = "bm_ml_verify"
external close : engine -> unit = "bm_ml_close"

let open_ ?table path = open_stub path table

let sql engine statement =
  let columns, rows = sql_stub engine statement in
  { columns = List.rev columns; rows = List.rev_map Fun.id rows }
