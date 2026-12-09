%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_banned_tarpit).

-moduledoc """
Slots for the CONNECT tarpit of banned clients (`banned.tarpit`).

A connection process that holds a banned client in the tarpit takes one slot
with `admit/0`, which also links it to this process. It does not give the
slot back. This process traps exits and frees the slot on the holder's exit,
also when the holder exits by an exit signal and runs no `terminate`. The
links of this process, other than the one to its supervisor, are the
holders.

The link also ties the holders to this process. Connection processes do not
trap exits, so when this process crashes or its supervisor stops it, each
linked holder exits too. Only a `normal` exit of this process leaves the
holders alive, and this process does not stop with `normal`.

The slot count is an `atomics` counter. `admit/0` describes how it is
written, and why it can be off after a restart of this process.
""".

-behaviour(gen_server).

-export([start_link/0, admit/0, count/0]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(COUNTER_KEY, emqx_banned_tarpit_counter).

-spec start_link() -> {ok, pid()}.
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-doc """
Admit the calling process to the tarpit: take a slot for it.

Return `{ok, Delay}` when the tarpit is enabled and a slot is free. Return
`false` when the tarpit is disabled, all `max` slots are taken, or this
process is not running. A process calls it at most once.

Design decision: the caller links to this process, and then takes the slot
itself with an atomic add on the counter. It sends no message to this
process, so a slow slot owner does not delay a CONNECT. The caller does not
trap exits, so `link/1` fails when this process is not running, and the
caller is refused.

The link comes before the add because the tarpit should rather hold more
than `max` clients than fewer. A caller that is killed after the link always
frees a slot through its 'EXIT'. When it is killed between the link and the
add, or between giving a refused add back and the unlink, that slot was not
taken, so the tarpit can hold one more client. A killed caller never keeps a
slot that nothing frees.

A restart of this process is not accurate either. The restarted process
sets the counter to 0, but an exit signal takes effect some time after it
is sent, so the holders of the earlier process can still be alive for a
short time, and the tarpit can then hold more than `max` clients. This
process is not expected to crash, so that is accepted.
""".
-spec admit() -> {ok, Delay :: pos_integer()} | false.
admit() ->
    case emqx_config:get([banned, tarpit], #{}) of
        #{delay := Delay, max := Max} when Delay > 0, Max > 0 ->
            take_slot(Delay, Max, get_counter());
        _ ->
            false
    end.

-doc "Return the number of taken tarpit slots on this node.".
-spec count() -> non_neg_integer().
count() ->
    case get_counter() of
        undefined -> 0;
        Counter -> atomics:get(Counter, 1)
    end.

%% The plain read refuses a client without a link when all slots are taken.
take_slot(_Delay, _Max, undefined) ->
    false;
take_slot(Delay, Max, Counter) ->
    case atomics:get(Counter, 1) < Max andalso link_owner() of
        false -> false;
        Owner -> add_slot(Delay, Max, Counter, Owner)
    end.

%% Callers that pass the read at the same time can together add more than
%% `max`. Each one that adds past `max` gives its add back, and only then
%% unlinks, so that a kill in between frees a slot instead of keeping one.
add_slot(Delay, Max, Counter, Owner) ->
    case atomics:add_get(Counter, 1, 1) =< Max of
        true ->
            {ok, Delay};
        false ->
            ok = release(Counter),
            true = unlink(Owner),
            false
    end.

%% `link/1' raises `badarg' when this process is not registered, and
%% `noproc' when it exits before the link.
link_owner() ->
    Owner = whereis(?MODULE),
    try link(Owner) of
        true -> Owner
    catch
        error:_ -> false
    end.

%% The counter is unsigned, so it must not go below 0, where it would wrap.
%% It can be 0 here: after a restart of this process, which sets it to 0, or
%% on an 'EXIT' from a process that holds no slot, for example one sent with
%% `exit/2'. Callers write the counter too, so the check and the decrement
%% are one compare-exchange.
release(Counter) ->
    case atomics:get(Counter, 1) of
        0 ->
            ok;
        N ->
            case atomics:compare_exchange(Counter, 1, N, N - 1) of
                ok -> ok;
                _ -> release(Counter)
            end
    end.

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init([]) ->
    process_flag(trap_exit, true),
    {ok, init_counter()}.

handle_call(_Request, _From, Counter) ->
    {reply, ignored, Counter}.

handle_cast(_Msg, Counter) ->
    {noreply, Counter}.

%% The supervisor's 'EXIT' does not get here: `gen_server' handles it. Any
%% other 'EXIT' is taken to be from a holder.
handle_info({'EXIT', _Pid, _Reason}, Counter) ->
    ok = release(Counter),
    {noreply, Counter};
handle_info(_Info, Counter) ->
    {noreply, Counter}.

%% The counter outlives a restart. A restarted process has no holder, so it
%% sets the counter to 0.
init_counter() ->
    case get_counter() of
        undefined ->
            Counter = atomics:new(1, [{signed, false}]),
            ok = persistent_term:put(?COUNTER_KEY, Counter),
            Counter;
        Counter ->
            ok = atomics:put(Counter, 1, 0),
            Counter
    end.

%% `undefined' until this process first starts.
get_counter() ->
    persistent_term:get(?COUNTER_KEY, undefined).
