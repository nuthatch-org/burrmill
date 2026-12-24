(* A query over a Parquet directory, and a receipt check: examples/run.sh ocaml *)

let query = "SELECT addr, sum(value) AS total FROM t GROUP BY addr ORDER BY addr"

(* [s] with a 0 put after the first [mark]. *)
let tamper s mark =
  let n = String.length mark in
  let rec at i = if String.sub s i n = mark then i + n else at (i + 1) in
  let i = at 0 in
  String.sub s 0 i ^ "0" ^ String.sub s i (String.length s - i)

let () =
  let engine = Burrmill.open_ ~table:"t" Sys.argv.(1) in
  let answer = Burrmill.sql engine query in
  print_endline (String.concat " " answer.columns);
  List.iter
    (fun row ->
      print_endline (String.concat " " (List.map (Option.value ~default:"NULL") row)))
    answer.rows;
  let receipt = Burrmill.receipt engine query in
  Burrmill.verify engine receipt;
  print_endline "receipt verified";
  (match Burrmill.verify engine (tamper receipt "\"answer\":\"") with
  | () -> failwith "a tampered receipt verified"
  | exception Burrmill.Error _ -> print_endline "tampered receipt refused");
  Burrmill.close engine
