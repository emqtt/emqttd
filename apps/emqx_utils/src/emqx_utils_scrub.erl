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

-export([term/1, stacktrace/1, crash_report_filter/2]).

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
A primary `logger` filter for the crash report that `proc_lib` writes when a
process ends with an exception. It changes two fields of the report and
passes on every other log event untouched:

- `messages`, the pending messages of the process, becomes a map from a
  message kind to the number of pending messages of that kind. The field
  `message_queue_len` still gives the total;
- `dictionary`, the process dictionary, is reduced by `term/1`.

The kind of a message is the message itself when it is an atom, its first
element when it is a tuple that starts with an atom, and `other` in all other
cases.

The exception in `error_info` stays as it is: for most processes the reason
is needed in full to find the cause. A process whose exception can hold
client data reduces it before it raises, see `emqx_connection`. That also
covers the report that its parent writes about the exit, which is not a
`proc_lib` crash report.

`logger` removes a filter that fails, so this function accepts a report of
any form.
""".
-spec crash_report_filter(logger:log_event(), logger:filter_arg()) -> logger:filter_return().
crash_report_filter(
    #{
        msg := {report, #{label := {proc_lib, crash}, report := [Crasher | Neighbours]} = Report}
    } = Event,
    _Arg
) ->
    Event#{msg := {report, Report#{report := [crasher(Crasher) | Neighbours]}}};
crash_report_filter(_Event, _Arg) ->
    ignore.

crasher([{messages, Messages} | Rest]) when is_list(Messages) ->
    [{messages, count_messages(Messages, #{})} | crasher(Rest)];
crasher([{dictionary, Dictionary} | Rest]) ->
    [{dictionary, term(Dictionary)} | crasher(Rest)];
crasher([Item | Rest]) ->
    [Item | crasher(Rest)];
crasher(End) ->
    End.

count_messages([Message | Rest], Counts) ->
    Kind = message_kind(Message),
    count_messages(Rest, maps:update_with(Kind, fun(N) -> N + 1 end, 1, Counts));
count_messages(_End, Counts) ->
    Counts.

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
