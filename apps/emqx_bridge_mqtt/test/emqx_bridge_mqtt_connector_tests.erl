%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bridge_mqtt_connector_tests).

-moduledoc "MQTT connector publish result classification and resource cleanup.".

-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx_resource/include/emqx_resource.hrl").

-define(CONNECTOR, emqx_bridge_mqtt_connector).

%% Reasons that the connector treats as a connection-level failure: retrying may
%% still deliver the message, so they must not be classified as unrecoverable (the
%% buffer worker drops in-flight messages whose error is unrecoverable).  `emqtt'
%% reports most of them to the async publish callback when its connection is lost
%% (see `emqtt:terminate/3'), including the `pingresp_timeout' raised when the
%% keepalive expires; the list is deliberately a superset, so a socket error that
%% can only happen while connecting is classified the same way.
connection_errors() ->
    [
        disconnected,
        shutdown,
        pingresp_timeout,
        closed,
        einval,
        enotconn,
        epipe,
        tcp_closed,
        tcp_error,
        ssl_closed,
        ssl_error,
        quic_closed,
        quic_error,
        econnaborted,
        econnrefused,
        econnreset,
        ehostdown,
        ehostunreach,
        enetdown,
        enetreset,
        enetunreach,
        etimedout,
        timeout,
        nxdomain,
        eaddrnotavail
    ].

async_result(Result) ->
    ?CONNECTOR:on_async_result(fun(R) -> R end, Result).

%%--------------------------------------------------------------------
%% In-flight (async) query results
%%--------------------------------------------------------------------

inflight_connection_errors_are_recoverable_test_() ->
    [
        ?_assertMatch({error, {recoverable_error, _}}, async_result({error, Reason}))
     || Reason <- connection_errors()
    ] ++
        [
            ?_assertMatch(
                {error, {recoverable_error, _}},
                async_result({error, {shutdown, Reason}})
            )
         || Reason <- [tcp_closed, closed, ssl_closed, pingresp_timeout]
        ].

%% A DISCONNECT received from the remote broker.
inflight_disconnect_errors_are_recoverable_test_() ->
    ?_assertMatch(
        {error, {recoverable_error, _}},
        async_result({error, {disconnected, 16#8B, #{}}})
    ).

inflight_non_mqtt_data_is_unrecoverable_test_() ->
    [
        ?_assertMatch({error, {unrecoverable_error, _}}, async_result({error, Reason}))
     || Reason <- [
            {frame_parse_error, <<"not mqtt">>},
            {shutdown, {frame_parse_error, <<"not mqtt">>}}
        ]
    ].

inflight_unknown_errors_are_unrecoverable_test_() ->
    ?_assertMatch(
        {error, {unrecoverable_error, _}},
        async_result({error, {some, unknown, error}})
    ).

publish_replies_are_classified_test_() ->
    [
        ?_assertEqual(ok, async_result({ok, #{reason_code => ?RC_SUCCESS}})),
        ?_assertEqual(ok, async_result({ok, #{reason_code => ?RC_NO_MATCHING_SUBSCRIBERS}})),
        ?_assertMatch(
            {error, {recoverable_error, _}},
            async_result({ok, #{reason_code => ?RC_PACKET_IDENTIFIER_IN_USE}})
        ),
        ?_assertMatch(
            {error, {unrecoverable_error, _}},
            async_result({ok, #{reason_code => ?RC_NOT_AUTHORIZED}})
        )
    ].

stop_before_pool_allocation_test() ->
    ResId = <<"connector:mqtt:partial_start_test">>,
    ok = emqx_utils_ets:new(?RESOURCE_ALLOCATION_TAB, [bag, public]),
    Index = emqx_topic_index:new(),
    ok = emqx_resource:allocate_resource(ResId, ?CONNECTOR, topic_to_handler_index, Index),
    try
        ?assertEqual(ok, emqx_resource:call_stop(ResId, ?CONNECTOR, undefined)),
        ?assertNot(emqx_resource:has_allocated_resources(ResId)),
        ?assertEqual(undefined, ets:info(Index, name))
    after
        emqx_resource:forget_allocated_resources(ResId)
    end.
