%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_offline_messages_app).

-behaviour(application).

-emqx_plugin(?MODULE).

%% Application callbacks
-export([
    start/2,
    stop/1
]).

%% EMQX Plugin callbacks
-export([
    on_config_changed/2,
    on_health_check/1
]).

start(_StartType, _StartArgs) ->
    {ok, Sup} = emqx_offline_messages_sup:start_link(),
    {ok, Sup}.

stop(_State) ->
    ok.

-doc "Apply a changed plugin configuration.".
-spec on_config_changed(map(), map()) -> ok | {error, term()}.
on_config_changed(OldConf, NewConf) ->
    emqx_offline_messages:on_config_changed(OldConf, NewConf).

-doc "Check the health of all enabled backends.".
-spec on_health_check(map()) -> ok | {error, term()}.
on_health_check(_Options) ->
    emqx_offline_messages:on_health_check().
