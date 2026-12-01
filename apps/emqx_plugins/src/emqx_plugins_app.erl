%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_plugins_app).

-behaviour(application).

-include("emqx_plugins.hrl").
-include_lib("snabbkaffe/include/trace.hrl").
-include_lib("emqx/include/emqx_machine_rl.hrl").

-export([
    start/2,
    stop/1,
    on_run_level/2
]).

start(_Type, _Args) ->
    {ok, Sup} = emqx_plugins_sup:start_link(),
    Hook = classy:on_run_level(fun ?MODULE:on_run_level/2, 0),
    %% Run-level hooks fire on transitions only: when the application
    %% starts on a node that has already passed the plugins level, the
    %% enter action is replayed here:
    _ = maybe_replay(),
    {ok, Sup, Hook}.

stop(Hook) ->
    classy_hook:unhook(Hook),
    %% Covers an application stop without a run level change, where the
    %% leave action does not run:
    emqx_plugins_cli_utils:unload(),
    ok = emqx_config_handler:remove_handler([?CONF_ROOT]),
    ok.

on_run_level(enter, ?emqx_rl_plugins_started) ->
    %% No installation can be running yet, so the staging directories left
    %% behind by a crashed one can be swept here and only here.
    ok = emqx_plugins_fs:cleanup_stale_staging(),
    ok = emqx_plugins_sup:start_serializer(),
    ok = emqx_plugins:ensure_installed(),
    ok = emqx_plugins:ensure_started(),
    emqx_plugins:log_unconfigured_plugins(),
    ok = emqx_config_handler:add_handler([?CONF_ROOT], emqx_plugins),
    emqx_plugins_cli_utils:load(),
    ?tp("emqx_plugins_app_started", #{}),
    ok;
on_run_level(leave, ?emqx_rl_plugins_started) ->
    emqx_plugins_cli_utils:unload(),
    ok = emqx_config_handler:remove_handler([?CONF_ROOT]),
    %% Stop the plugin applications before the serializer:
    ok = emqx_plugins:ensure_stopped(),
    emqx_plugins_sup:stop_serializer(),
    ok;
on_run_level(_, _) ->
    ok.

maybe_replay() ->
    case classy:run_level() >= ?emqx_rl_plugins_started of
        true -> on_run_level(enter, ?emqx_rl_plugins_started);
        false -> ok
    end.
