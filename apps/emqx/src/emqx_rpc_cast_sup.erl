%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_rpc_cast_sup).

-moduledoc "Supervisor of the `emqx_rpc_cast` worker pool.".

-behaviour(supervisor).

-export([start_link/0]).

-export([init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Workers = [worker_spec(I) || I <- lists:seq(1, emqx_rpc_cast:pool_size())],
    {ok, {#{strategy => one_for_one, intensity => 100, period => 10}, Workers}}.

worker_spec(I) ->
    #{
        id => {emqx_rpc_cast, I},
        start => {emqx_rpc_cast, start_link, [I]},
        restart => permanent,
        shutdown => 5000,
        type => worker,
        modules => [emqx_rpc_cast]
    }.
