%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_rpc_cast).

-moduledoc """
Ordered casts over Erlang distribution.

`emqx_rpc:cast/5` sends a request to one of 32 registered workers on
the target node when `node.rpc_transport` is `dist` or `dist_only`. The key
selects the worker, so the requests that one process sends with the same key
run in the order of sending.

The pool runs on every node, in every transport mode, so that a peer that
already sends over distribution can reach a node that still sends over gen_rpc.

The pool size, the registered names and the request tuple are an inter-node
protocol. A change to any of them breaks the casts between nodes of different
versions.
""".

-behaviour(gen_server).

-include("logger.hrl").

%% API
-export([start_link/1, send/5, pool_size/0, name/1]).

%% gen_server callbacks
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

%% Registered names of the workers. The number of names is the pool size.
-define(NAMES, {
    emqx_rpc_cast_1,
    emqx_rpc_cast_2,
    emqx_rpc_cast_3,
    emqx_rpc_cast_4,
    emqx_rpc_cast_5,
    emqx_rpc_cast_6,
    emqx_rpc_cast_7,
    emqx_rpc_cast_8,
    emqx_rpc_cast_9,
    emqx_rpc_cast_10,
    emqx_rpc_cast_11,
    emqx_rpc_cast_12,
    emqx_rpc_cast_13,
    emqx_rpc_cast_14,
    emqx_rpc_cast_15,
    emqx_rpc_cast_16,
    emqx_rpc_cast_17,
    emqx_rpc_cast_18,
    emqx_rpc_cast_19,
    emqx_rpc_cast_20,
    emqx_rpc_cast_21,
    emqx_rpc_cast_22,
    emqx_rpc_cast_23,
    emqx_rpc_cast_24,
    emqx_rpc_cast_25,
    emqx_rpc_cast_26,
    emqx_rpc_cast_27,
    emqx_rpc_cast_28,
    emqx_rpc_cast_29,
    emqx_rpc_cast_30,
    emqx_rpc_cast_31,
    emqx_rpc_cast_32
}).
-define(TAG, emqx_rpc_cast).
-define(HIBERNATE_AFTER, 5000).

-spec start_link(pos_integer()) -> {ok, pid()} | {error, term()}.
start_link(I) ->
    gen_server:start_link({local, name(I)}, ?MODULE, [], [{hibernate_after, ?HIBERNATE_AFTER}]).

-spec pool_size() -> pos_integer().
pool_size() ->
    tuple_size(?NAMES).

-spec name(pos_integer()) -> atom().
name(I) ->
    element(I, ?NAMES).

-doc """
Send `{M, F, A}` to the worker that `Key` selects on `Node`. The worker applies
it. The function does not wait and does not report an error.
""".
-spec send(term(), node(), module(), atom(), list()) -> true.
send(Key, Node, M, F, A) ->
    Dest = {worker(Key), Node},
    try
        erlang:send(Dest, {?TAG, M, F, A})
    catch
        %% The local pool is not running (node start or stop).
        error:badarg -> ok
    end,
    true.

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init([]) ->
    {ok, #{keys => get_keys()}}.

handle_call(Req, _From, State) ->
    ?SLOG(error, #{msg => "unexpected_call", call => Req}),
    {reply, ignored, State}.

handle_cast(Req, State) ->
    ?SLOG(error, #{msg => "unexpected_cast", cast => Req}),
    {noreply, State}.

handle_info({?TAG, M, F, A}, State = #{keys := Keys}) ->
    try
        apply(M, F, A)
    catch
        Class:Reason:Stacktrace ->
            ?SLOG(error, #{
                msg => "rpc_cast_failed",
                mfa => {M, F, length(A)},
                exception => Class,
                reason => Reason,
                stacktrace => Stacktrace
            })
    end,
    ok = clean_dictionary(Keys),
    {noreply, State};
handle_info(Info, State) ->
    ?SLOG(error, #{msg => "unexpected_info", info => Info}),
    {noreply, State}.

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

worker(Key) ->
    element(erlang:phash2(Key, tuple_size(?NAMES)) + 1, ?NAMES).

%% Each request runs in a long-lived process. Remove the process dictionary
%% entries that the request added, for example a trace context or logger
%% metadata, so that they do not apply to the next request.
clean_dictionary(Keys) ->
    lists:foreach(
        fun(K) ->
            case lists:member(K, Keys) of
                true -> ok;
                false -> erase(K)
            end
        end,
        get_keys()
    ).
