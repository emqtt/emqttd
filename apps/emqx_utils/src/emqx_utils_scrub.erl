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

-export([term/1, stacktrace/1, mailbox/0]).

-define(DEPTH, 4).
-define(WIDTH, 16).

-doc "Reduce a term to its shape.".
-spec term(term()) -> term().
term(Term) ->
    scrub(Term, ?DEPTH).

-doc """
Reduce the arguments in each stack frame to their shape. Of the location only
the file and the line are kept.

The runtime puts an argument list only in the top frame, and the frames below
it hold an arity. Every frame is checked all the same, so that the result does
not depend on that: a stacktrace that is passed to `erlang:raise/3` can be
built by hand, with arguments in any frame. The cost is one pattern match for
each frame, and a stacktrace from the runtime has at most `backtrace_depth`
frames.
""".
-spec stacktrace(term()) -> term().
stacktrace([Frame | Rest]) ->
    [frame(Frame) | stacktrace(Rest)];
stacktrace([]) ->
    [];
stacktrace(NotStacktrace) ->
    term(NotStacktrace).

-doc """
Replace the messages in the mailbox of the calling process with a summary of
them: one `{dropped_messages, Counts}` message, where `Counts` maps a message
kind to the number of dropped messages of that kind. An empty mailbox stays
empty.

The kind of a message is the message itself when it is an atom, its first
element when it is a tuple that starts with an atom, and `other` in all other
cases.

`proc_lib` copies the mailbox to the crash report. Call this function once in
a process that is about to exit with an exception, when the pending messages
can hold client data. These messages are lost with the process in any case.
""".
-spec mailbox() -> ok.
mailbox() ->
    Counts = drop_messages(#{}),
    _ = map_size(Counts) > 0 andalso (self() ! {dropped_messages, Counts}),
    ok.

drop_messages(Counts) ->
    receive
        Message ->
            Kind = message_kind(Message),
            drop_messages(maps:update_with(Kind, fun(N) -> N + 1 end, 1, Counts))
    after 0 ->
        Counts
    end.

message_kind(Message) when is_atom(Message) -> Message;
message_kind(Message) when is_atom(element(1, Message)) -> element(1, Message);
message_kind(_Message) -> other.

frame({M, F, Args, Location}) when is_atom(M), is_atom(F), is_list(Args), is_list(Location) ->
    {M, F, [term(Arg) || Arg <- Args], location(Location)};
frame({M, F, Arity, Location}) when
    is_atom(M), is_atom(F), is_integer(Arity), is_list(Location)
->
    {M, F, Arity, location(Location)};
frame(NotFrame) ->
    term(NotFrame).

%% Keep `file` and `line` only. A frame can also hold `error_info`, which is
%% dropped for two reasons. Its `cause` can be any term. And
%% `erl_error:format_exception/3` uses it to describe the failing arguments
%% of the frame, which are placeholders by now.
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
