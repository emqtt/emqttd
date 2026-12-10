%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bridge_mqtt_connector).

-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("emqx_resource/include/emqx_resource.hrl").

-behaviour(emqx_resource).
-behaviour(ecpool_worker).

%% ecpool
-export([connect/1]).

-export([on_message_received/4]).
-export([handle_disconnect/1]).

%% callbacks of behaviour emqx_resource
-export([
    resource_type/0,
    callback_mode/0,
    on_start/2,
    on_stop/2,
    on_query/3,
    on_query_async/4,
    on_get_status/2,
    on_add_channel/4,
    on_remove_channel/3,
    on_get_channel_status/3,
    on_get_channels/1
]).

-export([on_async_result/2]).

-type name() :: term().

-type option() ::
    {name, name()}
    | {ingress, map()}
    %% see `emqtt:option()`
    | {client_opts, map()}.

-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-elvis([{elvis_style, no_catch_expressions, disable}]).

-define(HEALTH_CHECK_TIMEOUT, 1000).
-define(NO_PREFIX, <<>>).
-define(IS_NO_PREFIX(P), (P =:= undefined orelse P =:= ?NO_PREFIX)).
-define(MAX_PREFIX_BYTES, 19).
-define(AUTO_RECONNECT_INTERVAL_S, 2).

-define(available_clientid_info, available_clientid_info).

-define(SCHEME_SSL_MISMATCH_MSG, <<
    "Inconsistent server address and SSL settings: "
    "the server address uses the mqtts:// (TLS) scheme, but SSL is disabled. "
    "Enable SSL, or use the mqtt:// scheme for a plain TCP connection."
>>).

%% Allocatable resources
-define(topic_to_handler_index, topic_to_handler_index).
-define(subscription_id_to_handler_index, subscription_id_to_handler_index).

-type clientid() :: binary().
-type clientid_info() :: #{
    clientid := clientid(),
    username => binary(),
    password => emqx_schema_secret:secret()
}.
-type channel_resource_id() :: action_resource_id() | source_resource_id().
-type connector_state() :: #{
    pool_name := connector_resource_id(),
    pool_size := pos_integer(),
    installed_channels := #{channel_resource_id() => channel_state()},
    clean_start := boolean(),
    ?available_clientid_info := [clientid_info()],
    subscription_id_to_handler_index := undefined | ets:tid(),
    topic_to_handler_index := ets:table(),
    server := string()
}.
-type channel_state() :: _Todo :: map().

%% ===================================================================
%% When use this bridge as a data source, ?MODULE:on_message_received will be called
%% if the bridge received msgs from the remote broker.

on_message_received(Msg, HookPoints, ResId, Namespace) ->
    emqx_resource_metrics:received_inc(ResId),
    lists:foreach(
        fun(HookPoint) ->
            emqx_hooks:run(HookPoint, [Msg, Namespace])
        end,
        HookPoints
    ),
    ?tp("mqtt_ingress_processed_message", #{}),
    ok.

%% ===================================================================
resource_type() -> mqtt.

callback_mode() -> async_if_possible.

-spec on_start(connector_resource_id(), map()) -> {ok, connector_state()} | {error, term()}.
on_start(ConnResId, Conf0) ->
    case check_server_scheme_ssl_consistency(Conf0) of
        ok ->
            Conf = maybe_set_sni(Conf0),
            do_on_start(ConnResId, Conf);
        {error, Reason} ->
            {error, Reason}
    end.

%% An explicit `mqtts://' scheme with SSL disabled would otherwise surface only at
%% connect time: the plain-TCP client sends CONNECT to a TLS port and then fails to
%% parse the TLS alert bytes it gets back as an MQTT frame.
check_server_scheme_ssl_consistency(#{server := Server, ssl := #{enable := EnableSsl}}) ->
    case emqx_bridge_mqtt_connector_schema:explicit_server_scheme(Server) of
        "mqtts" when not EnableSsl ->
            {error, ?SCHEME_SSL_MISMATCH_MSG};
        "mqtt" when EnableSsl ->
            %% Contradictory but harmless: `ssl.enable' wins and TLS is used.
            %% Existing configs may rely on this, so only warn.
            ?SLOG(warning, #{
                msg => "mqtt_connector_scheme_ssl_mismatch",
                server => Server,
                explain =>
                    <<
                        "The server address uses the mqtt:// (plain TCP) scheme, "
                        "but SSL is enabled for this connector; connecting with TLS."
                    >>
            }),
            ok;
        _ ->
            ok
    end;
check_server_scheme_ssl_consistency(_Conf) ->
    ok.

do_on_start(ConnResId, #{server := Server} = Conf) ->
    ?tp(info, "starting_mqtt_connector", #{
        connector => ConnResId,
        config => emqx_utils:redact(Conf)
    }),
    maybe_warn_bridge_mode_v5(ConnResId, Conf),
    %% Resolve the TLS options before anything is allocated: this can fail.
    maybe
        {ok, SslOpts} ?= ssl_opts(ConnResId, Conf),
        do_on_start(ConnResId, Server, Conf, SslOpts)
    end.

do_on_start(ConnResId, Server, Conf, SslOpts) ->
    TopicToHandlerIndex = emqx_topic_index:new(),
    ok = emqx_resource:allocate_resource(
        ConnResId,
        ?MODULE,
        ?topic_to_handler_index,
        TopicToHandlerIndex
    ),
    SubscriptionIdToHandlerIndex = maybe_new_subscription_id_index(Conf),
    ok = emqx_resource:allocate_resource(
        ConnResId,
        ?MODULE,
        ?subscription_id_to_handler_index,
        SubscriptionIdToHandlerIndex
    ),
    PartialConnState = Conf#{
        subscription_id_to_handler_index => SubscriptionIdToHandlerIndex,
        topic_to_handler_index => TopicToHandlerIndex,
        server => Server
    },
    maybe_add_sources_with_sessions_to_topic_handler(ConnResId, Conf, PartialConnState),
    case start_mqtt_clients(ConnResId, PartialConnState, SslOpts) of
        {ok, Result1} ->
            ok = emqx_resource:allocate_resource(
                ConnResId,
                ?MODULE,
                subscription_id_to_handler_index,
                SubscriptionIdToHandlerIndex
            ),
            ok = emqx_resource:allocate_resource(
                ConnResId,
                ?MODULE,
                topic_to_handler_index,
                TopicToHandlerIndex
            ),
            {ok, Result1#{
                installed_channels => #{},
                clean_start => maps:get(clean_start, Conf),
                subscription_id_to_handler_index => SubscriptionIdToHandlerIndex,
                topic_to_handler_index => TopicToHandlerIndex,
                server => Server
            }};
        {error, Reason} ->
            maybe_delete_subscription_id_index(SubscriptionIdToHandlerIndex),
            ets_delete(TopicToHandlerIndex),
            {error, emqx_maybe:define(explain_error(Reason), Reason)}
    end.

on_add_channel(
    _InstId,
    #{
        installed_channels := InstalledChannels,
        clean_start := CleanStart
    } = OldState,
    ChannelId,
    #{config_root := actions} = ChannelConfig
) ->
    %% Publisher channel
    %% make a warning if clean_start is set to false
    case CleanStart of
        false ->
            ?tp(
                mqtt_clean_start_egress_action_warning,
                #{
                    channel_id => ChannelId,
                    resource_id => _InstId
                }
            ),
            ?SLOG(warning, #{
                msg => "mqtt_publisher_clean_start_false",
                reason => "clean_start is set to false when using MQTT publisher action, " ++
                    "which may cause unexpected behavior. " ++
                    "For example, if the client ID is already subscribed to topics, " ++
                    "we might receive messages that are unhanded.",
                channel => ChannelId,
                config => emqx_utils:redact(ChannelConfig)
            });
        true ->
            ok
    end,
    RemoteParams0 = maps:get(parameters, ChannelConfig),
    {LocalParams, RemoteParams} = take(local, RemoteParams0, #{}),
    ChannelState = emqx_bridge_mqtt_egress:config(#{remote => RemoteParams, local => LocalParams}),
    NewInstalledChannels = maps:put(ChannelId, ChannelState, InstalledChannels),
    NewState = OldState#{installed_channels => NewInstalledChannels},
    {ok, NewState};
on_add_channel(
    ConnResId,
    #{
        installed_channels := InstalledChannels,
        pool_name := PoolName,
        pool_size := PoolSize,
        subscription_id_to_handler_index := _SubscriptionIdToHandlerIndex,
        topic_to_handler_index := _TopicToHandlerIndex,
        server := _Server
    } = OldState,
    ChannelId,
    #{hookpoints := _HookPoints} = ChannelConfig
) ->
    ChannelState = do_add_sources_with_sessions_to_topic_handler(
        ConnResId, OldState, ChannelId, ChannelConfig
    ),
    ok = emqx_bridge_mqtt_ingress:subscribe_channel(PoolName, ChannelState),
    ReconnectContext = #{
        chan_res_id => ChannelId,
        ingress_config => ChannelState,
        pool_size => PoolSize
    },
    ok = emqx_bridge_mqtt_ingress:add_reconnect_callback(PoolName, ReconnectContext),
    NewInstalledChannels = maps:put(ChannelId, ChannelState, InstalledChannels),
    NewState = OldState#{installed_channels => NewInstalledChannels},
    {ok, NewState}.

on_remove_channel(
    _InstId,
    #{
        installed_channels := InstalledChannels,
        pool_name := PoolName,
        subscription_id_to_handler_index := SubscriptionIdToHandlerIndex,
        topic_to_handler_index := TopicToHandlerIndex
    } = OldState,
    ChannelId
) ->
    ?tp(mqtt_connector_remove_channel_begin, #{
        resource_id => _InstId,
        channel_id => ChannelId
    }),
    case maps:find(ChannelId, InstalledChannels) of
        error ->
            %% maybe the channel failed to be added, just ignore it
            ?tp(mqtt_connector_remove_channel_end, #{
                resource_id => _InstId,
                channel_id => ChannelId,
                result => not_found
            }),
            {ok, OldState};
        {ok, ChannelState} ->
            %% No need to call unsubscribe if state is already gone.
            IsTableValid = undefined /= ets:info(TopicToHandlerIndex, name),
            case ChannelState of
                #{config_root := sources} when IsTableValid ->
                    ok = emqx_bridge_mqtt_ingress:remove_reconnect_callback(PoolName, ChannelId),
                    ok = emqx_bridge_mqtt_ingress:unsubscribe_channel(
                        PoolName,
                        ChannelState,
                        ChannelId,
                        SubscriptionIdToHandlerIndex,
                        TopicToHandlerIndex
                    );
                _ ->
                    ok
            end,
            NewInstalledChannels = maps:remove(ChannelId, InstalledChannels),
            %% Update state
            NewState = OldState#{installed_channels => NewInstalledChannels},
            ?tp(mqtt_connector_remove_channel_end, #{
                resource_id => _InstId,
                channel_id => ChannelId,
                result => ok
            }),
            {ok, NewState}
    end.

on_get_channel_status(
    _ResId,
    ChannelId,
    #{installed_channels := Channels} = State
) when is_map_key(ChannelId, Channels) ->
    case is_expected_to_have_workers(State) of
        true ->
            %% The channel should be ok as long as the MQTT client is ok
            ?status_connected;
        false ->
            %% We should mark this connector as unhealthy so messages fail fast and an
            %% alarm is raised.
            {?status_disconnected, {unhealthy_target, <<"No clientids assigned to this node">>}}
    end.

on_get_channels(ResId) ->
    emqx_bridge_v2:get_channels_for_connector(ResId).

start_mqtt_clients(ResourceId, Conf, SslOpts) ->
    ClientOpts = mk_ecpool_client_opts(ResourceId, Conf, SslOpts),
    start_mqtt_client_pool(ResourceId, Conf, ClientOpts).

find_my_static_clientid_info(#{static_clientids := [_ | _] = Entries}) ->
    NodeBin = atom_to_binary(node()),
    MyConfig =
        lists:filtermap(
            fun(#{node := N, ids := Info}) ->
                case N =:= NodeBin of
                    true ->
                        {true, Info};
                    false ->
                        false
                end
            end,
            Entries
        ),
    {ok, lists:flatten(MyConfig)};
find_my_static_clientid_info(#{} = _Conf) ->
    error.

start_mqtt_client_pool(ResourceId, StartConf, ClientOpts) ->
    PoolName = ResourceId,
    PoolSize = get_pool_size(StartConf),
    AvailableClientidInfo = get_available_clientid_info(StartConf, ClientOpts),
    Options = [
        {name, PoolName},
        {pool_size, PoolSize},
        {?available_clientid_info, AvailableClientidInfo},
        {client_opts, ClientOpts},
        {auto_reconnect, ?AUTO_RECONNECT_INTERVAL_S}
    ],
    ok = emqx_resource:allocate_resource(ResourceId, ?MODULE, pool_name, PoolName),
    case emqx_resource_pool:start(PoolName, ?MODULE, Options) of
        ok ->
            {ok, #{
                pool_name => PoolName,
                pool_size => PoolSize,
                ?available_clientid_info => AvailableClientidInfo
            }};
        {error, {start_pool_failed, _, Reason}} ->
            {error, Reason}
    end.

get_pool_size(#{static_clientids := [_ | _]} = Conf) ->
    {ok, Info} = find_my_static_clientid_info(Conf),
    length(Info);
get_pool_size(#{pool_size := PoolSize}) ->
    PoolSize.

get_available_clientid_info(#{} = Conf, ClientOpts) ->
    CommonCreds = maps:with([username, password], ClientOpts),
    case find_my_static_clientid_info(Conf) of
        {ok, Info} ->
            lists:map(fun(I) -> maps:merge(CommonCreds, I) end, Info);
        error ->
            #{pool_size := PoolSize} = Conf,
            #{clientid := ClientIdPrefix} = ClientOpts,
            lists:map(
                fun(WorkerId) ->
                    CommonCreds#{clientid => mk_clientid(WorkerId, ClientIdPrefix)}
                end,
                lists:seq(1, PoolSize)
            )
    end.

on_stop(ConnResId, _State) ->
    ?SLOG(info, #{
        msg => "stopping_mqtt_connector",
        resource_id => ConnResId
    }),
    %% on_stop can be called with State = undefined
    Allocated = emqx_resource:get_allocated_resources(ConnResId),
    SubscriptionIdToHandlerIndex = maps:get(
        subscription_id_to_handler_index, Allocated, undefined
    ),
    ok = maybe_delete_subscription_id_index(SubscriptionIdToHandlerIndex),
    case maps:get(topic_to_handler_index, Allocated, undefined) of
        undefined ->
            ok;
        TopicToHandlerIndex ->
            ets_delete(TopicToHandlerIndex)
    end,
    ok = stop_helper(Allocated),
    ?tp(mqtt_connector_stopped, #{instance_id => ConnResId}),
    ok.

stop_helper(#{pool_name := PoolName}) ->
    ?tp(mqtt_connector_stop_pool_begin, #{pool_name => PoolName}),
    emqx_resource_pool:stop(PoolName);
stop_helper(#{}) ->
    %% The start failed before the pool was allocated.
    ok.

on_query(
    ResourceId,
    {ChannelId, Msg},
    #{pool_name := PoolName} = State
) ->
    ?TRACE(
        "QUERY",
        "send_msg_to_remote_node",
        #{
            message => Msg,
            connector => ResourceId,
            channel_id => ChannelId
        }
    ),
    Channels = maps:get(installed_channels, State),
    ChannelConfig = maps:get(ChannelId, Channels),
    case is_expected_to_have_workers(State) of
        true ->
            handle_send_result(with_egress_client(ChannelId, PoolName, send, [Msg, ChannelConfig]));
        false ->
            {error, {unrecoverable_error, <<"This node has no assigned static clientid.">>}}
    end;
on_query(ResourceId, {_ChannelId, Msg}, #{}) ->
    ?SLOG(error, #{
        msg => "forwarding_unavailable",
        resource_id => ResourceId,
        message => Msg,
        reason => "Egress is not configured"
    }).

on_query_async(
    ResourceId,
    {ChannelId, Msg},
    CallbackIn,
    #{pool_name := PoolName} = State
) ->
    ?TRACE("QUERY", "async_send_msg_to_remote_node", #{message => Msg, connector => ResourceId}),
    Callback = {fun on_async_result/2, [CallbackIn]},
    Channels = maps:get(installed_channels, State),
    ChannelConfig = maps:get(ChannelId, Channels),
    case is_expected_to_have_workers(State) of
        true ->
            Result = with_egress_client(ChannelId, PoolName, send_async, [
                Msg, Callback, ChannelConfig
            ]),
            case Result of
                ok ->
                    ok;
                {ok, Pid} when is_pid(Pid) ->
                    {ok, Pid};
                {error, Reason} ->
                    {error, classify_error(Reason)}
            end;
        false ->
            {error, {unrecoverable_error, <<"This node has no assigned static clientid.">>}}
    end;
on_query_async(ResourceId, {_ChannelId, Msg}, _Callback, #{}) ->
    ?SLOG(error, #{
        msg => "forwarding_unavailable",
        resource_id => ResourceId,
        message => Msg,
        reason => "Egress is not configured"
    }).

with_egress_client(ActionID, ResourceId, Fun, Args) ->
    TraceRenderedCTX = emqx_trace:make_rendered_action_template_trace_context(ActionID),
    ecpool:pick_and_do(
        ResourceId, {emqx_bridge_mqtt_egress, Fun, [TraceRenderedCTX | Args]}, no_handover
    ).

on_async_result(Callback, Result) ->
    apply_callback_function(Callback, handle_send_result(Result)).

apply_callback_function(F, Result) when is_function(F) ->
    erlang:apply(F, [Result]);
apply_callback_function({F, A}, Result) when is_function(F), is_list(A) ->
    erlang:apply(F, A ++ [Result]);
apply_callback_function({M, F, A}, Result) when is_atom(M), is_atom(F), is_list(A) ->
    erlang:apply(M, F, A ++ [Result]).

handle_send_result(ok) ->
    ok;
handle_send_result({ok, #{reason_code := ?RC_SUCCESS}}) ->
    ok;
handle_send_result({ok, #{reason_code := ?RC_NO_MATCHING_SUBSCRIBERS}}) ->
    ok;
handle_send_result({ok, Reply}) ->
    {error, classify_reply(Reply)};
handle_send_result({error, Reason}) ->
    {error, classify_error(Reason)}.

classify_reply(Reply = #{reason_code := ?RC_PACKET_IDENTIFIER_IN_USE}) ->
    %% If `emqtt' client restarted, it may re-use packet ids that the remote broker still
    %% has memory of.  We should retry.
    {recoverable_error, Reply};
classify_reply(Reply = #{reason_code := _}) ->
    {unrecoverable_error, Reply}.

classify_error({disconnected, #{reason := Reason} = Error}) ->
    %% from ecpool_worker:client/1
    {Kind, _} = classify_error(Reason),
    {Kind, Error};
classify_error(ecpool_empty) ->
    {recoverable_error, disconnected};
classify_error(no_such_pool) ->
    %% the pool is being (re)started by the resource manager.
    {recoverable_error, no_such_pool};
classify_error({disconnected, _RC, _} = Reason) ->
    {recoverable_error, Reason};
classify_error({shutdown, {frame_parse_error, _}}) ->
    {unrecoverable_error, non_mqtt_data_explanation()};
classify_error({frame_parse_error, _}) ->
    {unrecoverable_error, non_mqtt_data_explanation()};
classify_error({shutdown, _} = Reason) ->
    {recoverable_error, Reason};
classify_error({unrecoverable_error, _Reason} = Error) ->
    Error;
classify_error(Reason) ->
    case is_connection_error(Reason) of
        true ->
            {recoverable_error, Reason};
        false ->
            {unrecoverable_error, Reason}
    end.

%% Reasons that mean the connection to the remote broker is gone (or was never
%% established).  The query may still be delivered once the broker is reachable
%% again, so they must be retried instead of being dropped.
%% `pingresp_timeout' is how `emqtt' reports that no PINGRESP arrived within a
%% keepalive period, whether the peer went silent or the connection was dropped
%% without the socket noticing.
is_connection_error(disconnected) ->
    true;
is_connection_error(shutdown) ->
    true;
is_connection_error(pingresp_timeout) ->
    true;
is_connection_error(closed) ->
    true;
is_connection_error(einval) ->
    true;
is_connection_error(enotconn) ->
    true;
is_connection_error(epipe) ->
    true;
is_connection_error(tcp_closed) ->
    true;
is_connection_error(tcp_error) ->
    true;
is_connection_error(ssl_closed) ->
    true;
is_connection_error(ssl_error) ->
    true;
is_connection_error(quic_closed) ->
    true;
is_connection_error(quic_error) ->
    true;
is_connection_error(econnaborted) ->
    true;
is_connection_error(econnrefused) ->
    true;
is_connection_error(econnreset) ->
    true;
is_connection_error(ehostdown) ->
    true;
is_connection_error(ehostunreach) ->
    true;
is_connection_error(enetdown) ->
    true;
is_connection_error(enetreset) ->
    true;
is_connection_error(enetunreach) ->
    true;
is_connection_error(etimedout) ->
    true;
is_connection_error(timeout) ->
    true;
is_connection_error(nxdomain) ->
    true;
is_connection_error(eaddrnotavail) ->
    true;
is_connection_error(_) ->
    false.

on_get_status(ResourceId, State) ->
    Pools = maps:to_list(maps:with([pool_name], State)),
    Workers = [{Pool, Worker} || {Pool, PN} <- Pools, {_Name, Worker} <- ecpool:workers(PN)],
    try emqx_utils:pmap(fun get_status/1, Workers, health_check_ping_timeout(ResourceId)) of
        Statuses ->
            combine_status(Statuses, State)
    catch
        exit:timeout ->
            {?status_disconnected, pingresp_timeout}
    end.

get_status({_Pool, Worker}) ->
    case ecpool_worker:client(Worker) of
        {ok, Client} ->
            emqx_bridge_mqtt_ingress:status(Client);
        {error, {disconnected, Reason}} ->
            {?status_disconnected, Reason}
    end.

%% Budget of one health check's PINGREQ round trip.
%%
%% This bounds the whole `pmap' of `on_get_status/2', so it is a budget per health
%% check, not per connection.  It is half of the configured
%% `health_check_timeout', so that the probe reports a status of its own before the
%% framework aborts the whole check at that timeout.  The value is read from the
%% resource configuration on every check instead of being kept in the state.
health_check_ping_timeout(ResourceId) ->
    case emqx_resource:get_instance(ResourceId) of
        {ok, _Group, #{config := Config}} ->
            half_health_check_timeout(maps:get(resource_opts, Config, #{}));
        {error, not_found} ->
            %% The resource is going away; the outcome of the check does not matter.
            ?HEALTH_CHECK_TIMEOUT
    end.

half_health_check_timeout(ResourceOpts) ->
    case maps:get(health_check_timeout, ResourceOpts, ?HEALTHCHECK_TIMEOUT) of
        infinity ->
            infinity;
        Timeout ->
            Timeout div 2
    end.

combine_status(Statuses, ConnState) ->
    %% NOTE
    %% Natural order of statuses:
    %% [connected, connecting, {connecting, _}, disconnected, {disconnected, _}]
    %% * `disconnected` wins over any other status
    %% * `connecting` wins over `connected`
    %% * status with reason wins overs those without
    ExpectedNoClientids = not is_expected_to_have_workers(ConnState),
    ToStatus = fun
        ({S, _Reason}) -> S;
        (S) when is_atom(S) -> S
    end,
    CompareFn = fun(S1A, S2A) ->
        S1 = ToStatus(S1A),
        S2 = ToStatus(S2A),
        S1 > S2
    end,
    case lists:usort(CompareFn, Statuses) of
        [{Status, Reason} | _] ->
            case explain_error(Reason) of
                undefined -> Status;
                Msg -> {Status, Msg}
            end;
        [Status | _] ->
            Status;
        [] when ExpectedNoClientids ->
            {?status_disconnected,
                {unhealthy_target, <<"Connector has no assigned static clientids">>}};
        [] ->
            {?status_disconnected, no_workers_alive}
    end.

mk_ingress_config(
    ChannelId,
    IngressChannelConfig,
    SubscriptionIdToHandlerIndex,
    TopicToHandlerIndex
) ->
    #{namespace := Namespace} = emqx_resource:parse_channel_id(ChannelId),
    HookPoints = maps:get(hookpoints, IngressChannelConfig, []),
    Ingress0 = maps:with([remote, local, server], IngressChannelConfig),
    Ingress = Ingress0#{
        on_message_received => {?MODULE, on_message_received, [HookPoints, ChannelId, Namespace]}
    },
    NewConf = IngressChannelConfig#{
        hookpoints => HookPoints,
        ingress_list => [Ingress]
    },
    emqx_bridge_mqtt_ingress:config(
        NewConf,
        ChannelId,
        SubscriptionIdToHandlerIndex,
        TopicToHandlerIndex
    ).

ensure_queue_subscription_supported(#{topic := Topic}, SubscriptionIdToHandlerIndex) ->
    case
        is_queue_topic(Topic) andalso not supports_queue_subscription(SubscriptionIdToHandlerIndex)
    of
        false ->
            ok;
        true ->
            error({unrecoverable_error, subscription_identifier_required_for_queue_subscription})
    end.

is_queue_topic(<<"$queue/", _/binary>>) ->
    true;
is_queue_topic(_) ->
    false.

maybe_new_subscription_id_index(#{proto_ver := v5}) ->
    ets:new(?MODULE, [set, public, {read_concurrency, true}]);
maybe_new_subscription_id_index(_Conf) ->
    undefined.

maybe_warn_bridge_mode_v5(ConnResId, #{proto_ver := v5, bridge_mode := true}) ->
    ?tp(warning, "bridge_mode_ignored_for_mqtt_v5", #{
        connector => ConnResId,
        hint => "bridge_mode is a legacy MQTT 3.1.1-era flag with no effect under MQTT 5.0."
    });
maybe_warn_bridge_mode_v5(_ConnResId, _Conf) ->
    ok.

maybe_delete_subscription_id_index(undefined) ->
    ok;
maybe_delete_subscription_id_index(SubscriptionIdToHandlerIndex) ->
    ets_delete(SubscriptionIdToHandlerIndex),
    ok.

supports_queue_subscription(undefined) ->
    false;
supports_queue_subscription(_SubscriptionIdToHandlerIndex) ->
    true.

mk_ecpool_client_opts(
    ConnResId,
    Config = #{
        connect_timeout := ConnectTimeoutS,
        server := Server,
        keepalive := KeepAlive,
        ssl := #{enable := EnableSsl}
    },
    SslOpts
) ->
    HostPort = emqx_bridge_mqtt_connector_schema:parse_server(Server),
    Options = maps:with(
        [
            proto_ver,
            username,
            password,
            clean_start,
            retry_interval,
            max_inflight,
            % Opening a connection in bridge mode will form a non-standard mqtt connection message.
            % A load balancing server (such as haproxy) is often set up before the emqx broker server.
            % When the load balancing server enables mqtt connection packet inspection,
            % non-standard mqtt connection packets might be filtered out by LB.
            bridge_mode,
            subscription_id_to_handler_index,
            topic_to_handler_index
        ],
        Config
    ),
    #{
        name := Name,
        namespace := Namespace
    } =
        emqx_connector_resource:parse_connector_id(ConnResId, #{atom_name => false}),
    %% `ipv6_probe' lets the client reach an IPv6-only broker (e.g. a host that
    %% only resolves to an AAAA record); without it the connect defaults to IPv4.
    TcpOpts = emqx_utils:ipv6_probe(
        emqx_schema:client_tcp_opts_to_proplist(maps:get(tcp_opts, Config, #{}))
    ),
    Options#{
        hosts => [HostPort],
        clientid => clientid(Namespace, Name, Config),
        connect_timeout => ConnectTimeoutS,
        keepalive => ms_to_s(KeepAlive),
        force_ping => true,
        tcp_opts => TcpOpts,
        ssl => EnableSsl,
        ssl_opts => SslOpts
    }.

ssl_opts(ConnResId, #{ssl := Ssl}) ->
    #{namespace := Namespace} =
        emqx_connector_resource:parse_connector_id(ConnResId, #{atom_name => false}),
    emqx_tls_lib:to_emqtt_client_opts(Namespace, Ssl).

ms_to_s(Ms) ->
    erlang:ceil(Ms / 1000).

clientid(Namespace, Name0, _Conf = #{clientid_prefix := Prefix}) when
    is_binary(Prefix) andalso Prefix =/= <<>>
->
    Name = maybe_prefix_namespce(Namespace, Name0),
    {Prefix, emqx_bridge_mqtt_lib:clientid_base(Name)};
clientid(Namespace, Name0, _Conf) ->
    Name = maybe_prefix_namespce(Namespace, Name0),
    {?NO_PREFIX, emqx_bridge_mqtt_lib:clientid_base(Name)}.

maybe_prefix_namespce(Namespace, Name) when is_binary(Namespace) ->
    <<Namespace/binary, ":", Name/binary>>;
maybe_prefix_namespce(_Namespace, Name) ->
    Name.

%% @doc Start an ingress bridge worker.
-spec connect([option() | {ecpool_worker_id, pos_integer()}]) ->
    {ok, pid()} | {error, _Reason}.
connect(Options) ->
    WorkerId = proplists:get_value(ecpool_worker_id, Options),
    ?SLOG(debug, #{
        msg => "ingress_client_starting",
        options => emqx_utils:redact(Options)
    }),
    Name = proplists:get_value(name, Options),
    ClientOpts = proplists:get_value(client_opts, Options),
    AvailableClientidInfo = proplists:get_value(?available_clientid_info, Options),
    EmqttClientOpts = mk_emqtt_client_opts(Name, WorkerId, AvailableClientidInfo, ClientOpts),
    ?tp("mqtt_emqtt_client_about_to_start", #{opts => EmqttClientOpts}),
    case emqtt:start_link(EmqttClientOpts) of
        {ok, Pid} ->
            connect(Pid, Name);
        {error, Reason} = Error ->
            IsDryRun = emqx_resource:is_dry_run(Name),
            ?SLOG(?LOG_LEVEL(IsDryRun), #{
                msg => "client_start_failed",
                resource_id => Name,
                config => emqx_utils:redact(ClientOpts),
                reason => Reason
            }),
            Error
    end.

mk_emqtt_client_opts(
    Name,
    WorkerId,
    AvailableClientidInfo,
    ClientOpts0 = #{
        subscription_id_to_handler_index := SubscriptionIdToHandlerIndex,
        topic_to_handler_index := TopicToHandlerIndex
    }
) ->
    %% WorkerId :: 1..inf
    ClientidInfo = lists:nth(WorkerId, AvailableClientidInfo),
    %% `clientid` is always present.
    ClientId = maps:get(clientid, ClientidInfo),
    Username = maps:get(username, ClientidInfo, undefined),
    Password = maps:get(password, ClientidInfo, undefined),
    ClientOpts1 = ClientOpts0#{
        clientid := ClientId,
        msg_handler =>
            mk_client_event_handler(Name, SubscriptionIdToHandlerIndex, TopicToHandlerIndex)
    },
    ClientOpts2 =
        case Username /= undefined of
            true ->
                ClientOpts1#{username => Username};
            false ->
                maps:remove(username, ClientOpts1)
        end,
    case Password /= undefined of
        true ->
            ClientOpts2#{password => Password};
        false ->
            maps:remove(password, ClientOpts2)
    end.

mk_clientid(WorkerId, {Prefix, ClientId}) when ?IS_NO_PREFIX(Prefix) ->
    %% When there is no prefix, try to keep the client ID length within 23 bytes
    emqx_bridge_mqtt_lib:bytes23(ClientId, WorkerId);
mk_clientid(WorkerId, {Prefix, ClientId}) when
    size(Prefix) =< ?MAX_PREFIX_BYTES
->
    %% Try to respect client ID prefix when it's no more than 19 bytes,
    %% meaning there are at least 4 bytes as hash space.
    emqx_bridge_mqtt_lib:bytes23_with_prefix(Prefix, ClientId, WorkerId);
mk_clientid(WorkerId, {Prefix, ClientId}) ->
    %% There is no other option but to use a long client ID
    iolist_to_binary([Prefix, ClientId, $:, integer_to_binary(WorkerId)]).

mk_client_event_handler(Name, SubscriptionIdToHandlerIndex, TopicToHandlerIndex) ->
    #{
        publish =>
            {fun emqx_bridge_mqtt_ingress:handle_publish/4, [
                Name, SubscriptionIdToHandlerIndex, TopicToHandlerIndex
            ]},
        disconnected => {fun ?MODULE:handle_disconnect/1, []}
    }.

%% If we have `clean_start = false`, then we must add the sources' topics to the topic
%% handler index before starting the MQTT clients.  Otherwise, upon connecting, there
%% might be some messages arriving that were queued in the session which will have no
%% handler assigned, and thus will be lost.
%%
%% When the channel is properly added to the state, adding the topics to the indices
%% should be idempotent.
maybe_add_sources_with_sessions_to_topic_handler(
    _ConnResId, #{clean_start := true} = _ConnConfig, _PartialConnState
) ->
    ok;
maybe_add_sources_with_sessions_to_topic_handler(ConnResId, #{} = _ConnConfig, PartialConnState) ->
    lists:foreach(
        fun
            ({ChannelId, #{config_root := sources} = ChannelConfig}) ->
                do_add_sources_with_sessions_to_topic_handler(
                    ConnResId, PartialConnState, ChannelId, ChannelConfig
                );
            (_) ->
                ok
        end,
        emqx_bridge_v2:get_channels_for_connector(ConnResId)
    ).

do_add_sources_with_sessions_to_topic_handler(
    _ConnResId, PartialConnState, ChannelId, ChannelConfig
) ->
    #{
        server := Server,
        subscription_id_to_handler_index := SubscriptionIdToHandlerIndex,
        topic_to_handler_index := TopicToHandlerIndex
    } = PartialConnState,
    #{hookpoints := HookPoints} = ChannelConfig,
    %% Add ingress channel
    RemoteParams0 = maps:get(parameters, ChannelConfig),
    {LocalParams, RemoteParams} = take(local, RemoteParams0, #{}),
    ok = ensure_queue_subscription_supported(RemoteParams, SubscriptionIdToHandlerIndex),
    ChannelState0 = #{
        hookpoints => HookPoints,
        server => Server,
        config_root => sources,
        local => LocalParams,
        remote => RemoteParams
    },
    %% This has the side-effect of adding a topic to the indices.
    mk_ingress_config(
        ChannelId,
        ChannelState0,
        SubscriptionIdToHandlerIndex,
        TopicToHandlerIndex
    ).

-spec connect(pid(), name()) ->
    {ok, pid()} | {error, _Reason}.
connect(Pid, Name) ->
    case emqtt:connect(Pid) of
        {ok, _Props} ->
            {ok, Pid};
        {error, Reason} = Error ->
            IsDryRun = emqx_resource:is_dry_run(Name),
            log_connect_error_reason(?LOG_LEVEL(IsDryRun), Reason, Name),
            _ = catch emqtt:stop(Pid),
            Error
    end.

log_connect_error_reason(Level, {tcp_closed, _} = Reason, Name) ->
    ?tp(emqx_bridge_mqtt_connector_tcp_closed, #{}),
    ?SLOG(Level, #{
        msg => "ingress_client_connect_failed",
        reason => Reason,
        name => Name
    });
log_connect_error_reason(Level, econnrefused = Reason, Name) ->
    ?tp(emqx_bridge_mqtt_connector_econnrefused_error, #{}),
    ?SLOG(Level, #{
        msg => "ingress_client_connect_failed",
        reason => Reason,
        name => Name,
        explain => explain_error(Reason)
    });
log_connect_error_reason(Level, {shutdown, {frame_parse_error, _} = Reason}, Name) ->
    log_connect_error_reason(Level, Reason, Name);
log_connect_error_reason(Level, {frame_parse_error, _} = Reason, Name) ->
    ?tp(emqx_bridge_mqtt_connector_non_mqtt_data, #{}),
    ?SLOG(Level, #{
        msg => "ingress_client_connect_failed",
        reason => Reason,
        name => Name,
        explain => explain_error(Reason)
    });
log_connect_error_reason(Level, tcp_closed = Reason, Name) ->
    ?tp(emqx_bridge_mqtt_connector_tcp_closed, #{}),
    ?SLOG(Level, #{
        msg => "ingress_client_connect_failed",
        reason => Reason,
        name => Name
    });
log_connect_error_reason(Level, Reason, Name) ->
    ?SLOG(Level, #{
        msg => "ingress_client_connect_failed",
        reason => Reason,
        name => Name
    }).

explain_error(econnrefused) ->
    <<
        "Connection refused. "
        "This error indicates that your connection attempt to the MQTT server was rejected. "
        "In simpler terms, the server you tried to connect to refused your request. "
        "There can be multiple reasons for this. "
        "For example, the MQTT server you're trying to connect to might be down or not "
        "running at all or you might have provided the wrong address "
        "or port number for the server."
    >>;
explain_error({shutdown, {frame_parse_error, _}}) ->
    non_mqtt_data_explanation();
explain_error({frame_parse_error, _}) ->
    non_mqtt_data_explanation();
explain_error(_Reason) ->
    %% The reason is surfaced as it is; the connector does not claim a cause it
    %% cannot observe.
    undefined.

non_mqtt_data_explanation() ->
    <<
        "Received unexpected data from the remote broker: "
        "it does not look like MQTT protocol data. "
        "The server may be expecting a TLS connection "
        "(e.g. an mqtts:// port while SSL is disabled for this connector), "
        "or the port may not serve MQTT at all. "
        "Please check the server address and the SSL settings."
    >>.

handle_disconnect(_Reason) ->
    ok.

take(Key, Map0, Default) ->
    case maps:take(Key, Map0) of
        {Value, Map} ->
            {Value, Map};
        error ->
            {Default, Map0}
    end.

%% States built by `start_mqtt_clients/3' always carry the field; a state without it is
%% treated as having workers so the status callbacks stay total.
is_expected_to_have_workers(#{?available_clientid_info := []}) ->
    false;
is_expected_to_have_workers(_ConnState) ->
    true.

%% Azure Event Grid (and other brokers) requires SNI to be set when connecting.  We copy
%% it from `server` if unset and TLS is enabled.
maybe_set_sni(#{ssl := #{enable := true} = SslOpts0} = ConnConfig0) when
    not is_map_key(server_name_indication, SslOpts0)
->
    #{server := Server} = ConnConfig0,
    #{hostname := Hostname} = emqx_schema:parse_server(Server, emqx_schema:mqtt_host_opts()),
    SslOpts = SslOpts0#{server_name_indication => Hostname},
    ConnConfig0#{ssl := SslOpts};
maybe_set_sni(ConnConfig) ->
    ConnConfig.

%% Can't just call `emqx_utils_ets:delete/1` for anonymous tables.
ets_delete(Tid) ->
    case ets:info(Tid, name) of
        undefined ->
            ok;
        _ ->
            ets:delete(Tid),
            ok
    end.
