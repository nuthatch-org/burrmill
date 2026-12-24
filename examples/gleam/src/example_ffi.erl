-module(example_ffi).
-export([println/1, directory/0, tamper/1]).

println(Line) ->
    io:format("~ts~n", [Line]),
    nil.

directory() ->
    unicode:characters_to_binary(os:getenv("BURRMILL_EXAMPLE_DIR")).

%% The receipt with a 0 put in front of its answer's hash.
tamper(Receipt) ->
    binary:replace(Receipt, <<"\"answer\":\"">>, <<"\"answer\":\"0">>).
