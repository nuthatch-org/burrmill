-module(burrmill_ffi).
-export([open/1, open_table/2, sql/2, receipt/2, verify/2, close/1]).
-on_load(load/0).

%% priv/ holds libburrmill_nif, copied there by examples/run.sh or the host's build.
load() ->
    erlang:load_nif(filename:join(code:priv_dir(burrmill), "libburrmill_nif"), 0).

open(_Path) -> erlang:nif_error(nif_not_loaded).
open_table(_Path, _Table) -> erlang:nif_error(nif_not_loaded).
sql(_Engine, _Sql) -> erlang:nif_error(nif_not_loaded).
receipt(_Engine, _Sql) -> erlang:nif_error(nif_not_loaded).
verify(_Engine, _Receipt) -> erlang:nif_error(nif_not_loaded).
close(_Engine) -> erlang:nif_error(nif_not_loaded).
