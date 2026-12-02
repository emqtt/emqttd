%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_utils_scrub).
-moduledoc """
Reduce a term to its shape before it goes to a crash report or a log entry.

The state of a connection process holds client data: payloads, will messages,
passwords and session contents. When such a process fails, the exception
reason and the arguments in the stacktrace can hold that state. The functions
here keep what is needed to find the failing clause and drop the data:

- an atom, a number, a pid, a port, a reference or a fun stays as it is;
- a binary or a bitstring becomes `<<"...(N bytes)">>`;
- a printable string becomes `"...(N chars)"`;
- a list, a tuple or a map nested deeper than 4 levels becomes `'...'`;
- a list, a tuple or a map keeps at most 16 elements, followed by `'...'`.

A map key is treated like a value. Keys that become equal are merged.
""".

-export([term/1, stacktrace/1, drop_mailbox/0]).

-define(DEPTH, 4).
-define(WIDTH, 16).

-doc "Reduce a term to its shape.".
-spec term(term()) -> term().
term(Term) ->
    scrub(Term, ?DEPTH).

-doc """
Reduce the arguments in each stack frame to their shape. Of the location only
the file and the line are kept.
""".
-spec stacktrace(term()) -> term().
stacktrace([Frame | Rest]) ->
    [frame(Frame) | stacktrace(Rest)];
stacktrace([]) ->
    [];
stacktrace(NotStacktrace) ->
    term(NotStacktrace).

-doc """
Drop the messages that are in the mailbox of the calling process now.

`proc_lib` copies the mailbox to the crash report. Call this function in a
process that is about to exit with an exception, when the pending messages can
hold client data. These messages are lost with the process in any case.
""".
-spec drop_mailbox() -> ok.
drop_mailbox() ->
    {message_queue_len, Len} = process_info(self(), message_queue_len),
    drop_messages(Len).

drop_messages(0) ->
    ok;
drop_messages(N) ->
    receive
        _ -> drop_messages(N - 1)
    after 0 -> ok
    end.

frame({M, F, Args, Location}) when is_atom(M), is_atom(F), is_list(Args), is_list(Location) ->
    {M, F, [term(Arg) || Arg <- Args], location(Location)};
frame({M, F, Arity, Location}) when
    is_atom(M), is_atom(F), is_integer(Arity), is_list(Location)
->
    {M, F, Arity, location(Location)};
frame(NotFrame) ->
    term(NotFrame).

location(Location) ->
    [Item || {Key, _} = Item <- Location, Key =:= file orelse Key =:= line].

scrub(T, _D) when
    is_atom(T); is_number(T); is_pid(T); is_port(T); is_reference(T); is_function(T)
->
    T;
scrub(T, _D) when is_bitstring(T) ->
    iolist_to_binary(io_lib:format("...(~b bytes)", [byte_size(T)]));
scrub([], _D) ->
    [];
scrub(_T, 0) ->
    '...';
scrub(T, D) when is_list(T) ->
    case io_lib:printable_unicode_list(T) of
        true -> lists:flatten(io_lib:format("...(~b chars)", [length(T)]));
        false -> scrub_list(T, D - 1, ?WIDTH)
    end;
scrub(T, D) when is_tuple(T) ->
    list_to_tuple(scrub_list(tuple_to_list(T), D - 1, ?WIDTH));
scrub(T, D) when is_map(T) ->
    scrub_map(maps:next(maps:iterator(T, ordered)), D - 1, ?WIDTH, #{}).

scrub_list([], _D, _N) ->
    [];
scrub_list(_More, _D, 0) ->
    ['...'];
scrub_list([H | T], D, N) ->
    [scrub(H, D) | scrub_list(T, D, N - 1)];
scrub_list(ImproperTail, D, _N) ->
    scrub(ImproperTail, D).

scrub_map(none, _D, _N, Acc) ->
    Acc;
scrub_map(_More, _D, 0, Acc) ->
    Acc#{'...' => '...'};
scrub_map({K, V, Next}, D, N, Acc) ->
    scrub_map(maps:next(Next), D, N - 1, Acc#{scrub(K, D) => scrub(V, D)}).
