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
    {ok, Sup, Hook}.

stop(Hook) ->
    classy_hook:unhook(Hook),
    ok.

on_run_level(enter, ?emqx_rl_plugins_started) ->
    %% No installation can be running yet, so the staging directories left
    %% behind by a crashed one can be swept here and only here.
    ok = emqx_plugins_fs:cleanup_stale_staging(),
    %% Load all pre-configured plugins.
    %% Plugin applications are started by `emqx_machine_boot:ensure_apps_started/0'
    %% after all EMQX applications are up.
    ok = emqx_plugins_sup:start_serializer(),
    ok = emqx_plugins:ensure_installed(),
    emqx_plugins:log_unconfigured_plugins(),
    ok = emqx_config_handler:add_handler([?CONF_ROOT], emqx_plugins),
    emqx_plugins_cli_utils:load(),
    ?tp("emqx_plugins_app_started", #{}),
    ok;
on_run_level(leave, ?emqx_rl_plugins_started) ->
    emqx_plugins_cli_utils:unload(),
    ok = emqx_config_handler:remove_handler([?CONF_ROOT]),
    emqx_plugins_sup:stop_serializer(),
    ok;
on_run_level(_, _) ->
    ok.
