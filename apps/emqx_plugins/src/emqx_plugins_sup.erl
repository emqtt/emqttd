%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_plugins_sup).

-behaviour(supervisor).

-export([start_link/0, start_serializer/0, stop_serializer/0]).

-export([init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

start_serializer() ->
    Spec = #{id := Id} = emqx_plugins_install_serializer:child_spec(),
    case supervisor:start_child(?MODULE, Spec) of
        {ok, _} ->
            ok;
        {ok, _, _} ->
            ok;
        {error, {already_started, _}} ->
            ok;
        {error, already_present} ->
            supervisor:restart_child(?MODULE, Id);
        Err ->
            Err
    end.

stop_serializer() ->
    #{id := Id} = emqx_plugins_install_serializer:child_spec(),
    maybe
        ok ?= supervisor:terminate_child(?MODULE, Id),
        supervisor:delete_child(?MODULE, Id)
    end.

init([]) ->
    SupFlags =
        #{
            strategy => one_for_one,
            intensity => 100,
            period => 10
        },
    ChildSpecs = [],
    {ok, {SupFlags, ChildSpecs}}.
