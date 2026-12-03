%%--------------------------------------------------------------------
%% Copyright (c) 2017-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_app).

-behaviour(application).

-export([
    start/2,
    prep_stop/1,
    stop/1,
    get_description/0,
    get_release/0,
    set_config_loader/1,
    get_config_loader/0,
    unset_config_loaded/0,
    init_load_done/0
]).

-include("logger.hrl").

-define(CRASH_REPORT_FILTER, emqx_crash_report).

%%--------------------------------------------------------------------
%% Application callbacks
%%--------------------------------------------------------------------

start(_Type, _Args) ->
    ok = add_crash_report_filter(),
    _ = emqx_config:create_tables(),
    ok = maybe_load_config(),
    ok = maybe_start_quicer(),
    {ok, Sup} = emqx_sup:start_link(),
    ok = emqx_limiter:init(),
    ok = maybe_start_listeners(),
    emqx_config:add_handlers(),
    emqx_rpc_log:init(),
    register(emqx, self()),
    {ok, Sup}.

prep_stop(_State) ->
    ok = emqx_alarm_handler:unload(),
    emqx_config:remove_handlers(),
    emqx_boot:is_enabled(listeners) andalso
        emqx_listeners:stop().

stop(_State) ->
    %% The supervision tree is down by now. Anything it left in persistent_term
    %% would survive until the next start, which matters most in tests, where
    %% the application starts and stops many times in one VM.
    ok = emqx_limiter_bucket_registry:delete_all_buckets().

%% The crash report of a process holds its pending messages and its process
%% dictionary, and both can hold client data. This filter reduces them, for
%% every process of the node and for every log handler. It stays in place when
%% the application stops, so that a late crash report gets the same treatment.
add_crash_report_filter() ->
    Filter = {fun emqx_utils_scrub:crash_report_filter/2, []},
    case logger:add_primary_filter(?CRASH_REPORT_FILTER, Filter) of
        ok -> ok;
        {error, {already_exist, ?CRASH_REPORT_FILTER}} -> ok
    end.

-define(CONFIG_LOADER, config_loader).
-define(DEFAULT_LOADER, emqx).
%% @doc Call this function to make emqx boot without loading config,
%% in case we want to delegate the config load to a higher level app
%% which manages emqx app.
set_config_loader(Module) when is_atom(Module) ->
    application:set_env(emqx, ?CONFIG_LOADER, Module).

get_config_loader() ->
    application:get_env(emqx, ?CONFIG_LOADER, ?DEFAULT_LOADER).

unset_config_loaded() ->
    application:unset_env(emqx, ?CONFIG_LOADER).

init_load_done() ->
    get_config_loader() =/= ?DEFAULT_LOADER.

maybe_load_config() ->
    case get_config_loader() of
        emqx ->
            emqx_config:init_load(emqx_schema);
        Module ->
            ?SLOG(debug, #{
                msg => "skip_init_config_load",
                reason => "Some application has set another config loader",
                loader => Module
            })
    end.

maybe_start_listeners() ->
    case emqx_boot:is_enabled(listeners) of
        true ->
            ok = emqx_listeners:start();
        false ->
            ok
    end.

maybe_start_quicer() ->
    case is_quicer_app_present() andalso is_quic_listener_configured() of
        true ->
            {ok, _} = application:ensure_all_started(quicer),
            ok;
        false ->
            ok
    end.

is_quicer_app_present() ->
    case application:load(quicer) of
        ok ->
            true;
        {error, {already_loaded, _}} ->
            true;
        _ ->
            ?SLOG(info, #{msg => "quicer_app_not_found"}),
            false
    end.

is_quic_listener_configured() ->
    maps:is_key(quic, emqx:get_config([listeners])).

get_description() -> emqx_release:description().

get_release() ->
    emqx_release:version().
