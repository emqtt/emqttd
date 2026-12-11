%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_redis_sentinel).
-moduledoc """
Stop the Sentinel manager of the Redis backend when the backend stops.
The first connection starts the manager, and the other connections of the backend share it.
""".
-behaviour(gen_server).
-export([start_link/1, manager_ref/1]).
-export([init/1, handle_call/3, handle_cast/2, terminate/2]).

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-doc "Start the process that stops the Sentinel manager of `Config` on shutdown.".
-spec start_link(emqx_omp_backend:config()) -> gen_server:start_ret().
start_link(Config) -> gen_server:start_link(?MODULE, Config, []).

-doc "Return the reference of the Sentinel manager of a backend.".
-spec manager_ref(atom()) -> term().
manager_ref(BackendId) -> {?MODULE, BackendId}.

init(#{backend_id := BackendId}) ->
    %% Stop the manager when the supervisor stops the backend.
    process_flag(trap_exit, true),
    {ok, BackendId}.

handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.
handle_cast(_Request, State) -> {noreply, State}.

terminate(_Reason, BackendId) ->
    eredis:stop_sentinel_manager(manager_ref(BackendId)).
