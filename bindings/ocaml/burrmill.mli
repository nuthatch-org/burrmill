(** Burrmill from OCaml, over the C ABI (crates/burrmill-c). *)

type engine

(** A call that failed: the [BurrmillStatus] number from [burrmill.h], and the message. *)
exception Error of int * string

(** [None] is NULL; every other value is the text Arrow prints it as, exact for
    integers and decimals of any width. *)
type answer = { columns : string list; rows : string option list list }

(** [open_ path] opens a nest root; [open_ ~table path] a Parquet file or directory
    as [table]. *)
val open_ : ?table:string -> string -> engine

val sql : engine -> string -> answer

(** The statement's receipt, as one line of JSON. *)
val receipt : engine -> string -> string

(** Raises {!Error} when the engine and its inputs do not reproduce the receipt. *)
val verify : engine -> string -> unit

(** Closing twice does nothing. A call after it raises [Invalid_argument]. *)
val close : engine -> unit
