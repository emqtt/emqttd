%%--------------------------------------------------------------------
%% Copyright (c) 2018-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_client_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("emqx_utils/include/emqx_message.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx/include/emqx_schema.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-define(WAIT(EXPR, ATTEMPTS), ?retry(1000, ATTEMPTS, EXPR)).
-define(TLS_ALERT_WARNING, 1).
-define(TLS_ALERT_FATAL, 2).

all() ->
    %% TODO:
    %% Cover rest of the listeners with those testcases:
    %% * t_connect_silent_idle_timeout
    %% * t_connect_idle_timeout
    [
        {group, legacy},
        {group, hardened}
    ].

groups() ->
    ListenerGroups = [
        {group, gen_tcp_listener},
        {group, ssl_listener},
        {group, socket_listener},
        {group, gen_tcp_chunk_listener}
    ],
    [
        {legacy, [], ListenerGroups},
        {hardened, [], ListenerGroups},
        {gen_tcp_listener, [], [
            {group, mqttv3},
            {group, mqttv4},
            {group, mqttv5},
            {group, others},
            {group, socket},
            {group, misbehaving},
            {group, connect_packet_limit},
            {group, after_disconnect}
        ]},
        {ssl_listener, [], [
            {group, socket},
            {group, misbehaving},
            {group, connect_packet_limit},
            {group, tls_alert},
            {group, after_disconnect}
        ]},
        {socket_listener, [], [
            {group, mqttv3},
            {group, mqttv4},
            {group, mqttv5},
            {group, others},
            {group, socket},
            {group, misbehaving},
            {group, connect_packet_limit}
        ]},
        {gen_tcp_chunk_listener, [], [
            {group, after_disconnect}
        ]},
        {after_disconnect, [], [
            t_disconnect_then_oversized_publish_keeps_session
        ]},
        {mqttv3, [], [
            t_basic,
            t_sock_closed_reason_normal,
            t_sock_closed_force_closed_by_client
        ]},
        {mqttv4, [], [
            t_basic,
            t_cm,
            t_idle_timeout_infinity,
            t_will_message,
            t_offline_message_queueing,
            t_overlapping_subscriptions,
            t_redelivery_on_reconnect,
            t_dollar_topics,
            t_sock_closed_reason_normal,
            t_sock_closed_force_closed_by_client
        ]},
        {mqttv5, [], [
            t_basic_with_props_v5,
            t_v5_receive_maximum_in_connack,
            t_v5_receive_maximum_clamped_min,
            t_v5_receive_maximum_clamped_max,
            t_chan_info_structure,
            t_sock_closed_reason_normal,
            t_sock_closed_force_closed_by_client
        ]},
        {others, [], [
            t_username_as_clientid,
            t_certcn_as_alias,
            t_certdn_as_alias,
            t_cert_common_name_as_alias,
            t_cert_subject_as_alias,
            t_client_attr_from_user_property,
            t_client_attr_from_password,
            t_certcn_as_clientid_default_config_tls,
            t_certcn_as_clientid_tlsv1_3,
            t_certcn_as_clientid_tlsv1_2,
            t_peercert_preserved_before_connected,
            t_clientid_override,
            t_clientid_override_fail_with_empty_render_result,
            t_clientid_override_fail_with_expression_exception,
            t_clientid_override_fail_with_unbound_var,
            t_namespace_as_mountpoint_enabled,
            t_namespace_as_mountpoint_disabled,
            t_namespace_as_mountpoint_no_tns
        ]},
        {misbehaving, [], [
            t_sock_closed_instantly,
            t_sock_closed_quickly,
            t_sock_closed_on_shutdown,
            t_sock_closed_on_kick_shutdown,
            t_sub_non_utf8_topic,
            t_congestion_qos0_publish_storm,
            t_congestion_send_timeout,
            t_congestion_qos0_no_send_timeout,
            t_congestion_decongested,
            t_first_packet_not_connect,
            t_connect_packet_too_large,
            t_connect_too_many_user_properties,
            t_frame_error_shutdown_count_idle,
            t_shutdown_count_connect_packet_too_large,
            t_shutdown_count_too_many_user_properties,
            t_frame_error_shutdown_count_connected,
            t_frame_error_shutdown_count_is_bounded,
            t_oom_shutdown_count,
            t_sock_error_shutdown_count_fallback,
            t_sock_closed_incomplete_qos2_transmission,
            t_connect_user_property_limit,
            t_large_connect_with_few_user_properties,
            t_connect_after_disconnect_keeps_session,
            t_connect_after_disconnect_then_clean_start,
            t_disconnect_keeps_session
        ]},
        {socket, [], [
            t_connection_stats,
            t_publish_larger_than_connect_limit,
            t_connect_silent_idle_timeout,
            t_connect_idle_timeout,
            t_sock_keepalive,
            t_sock_async_set_keepalive,
            t_sock_closed_reason_normal,
            t_sock_closed_force_closed_by_client,
            t_large_publish_after_connect,
            t_pipelined_large_publish
        ]},
        {tls_alert, [], [
            t_tls_alert_shutdown_count_client_alert,
            t_tls_alert_shutdown_count_server_alert,
            t_tls_alert_shutdown_count_is_bounded
        ]},
        {connect_packet_limit, [], [
            t_transport_refuses_oversized_connect,
            t_publish_larger_than_max_packet_size_keeps_session,
            t_packet_size_raised_after_connect,
            t_pipelined_publish_larger_than_connect_limit,
            t_publish_larger_than_max_packet_size,
            t_publish_at_max_packet_size,
            t_publish_one_byte_over_max_packet_size
        ]}
    ].

init_per_suite(Config) ->
    %% NOTE
    %% Silence `dropped_qos0_msg` / `dropped_msg_due_to_mqueue_is_full` messages.
    %% Logging them for large messages is expensive, and it disrupts stress tests
    %% expectations.
    logger:set_module_level(emqx_session_events, none),
    emqx_common_test_helpers:clear_security_profile(),
    Config.

end_per_suite(_Config) ->
    logger:unset_module_level(emqx_session_events),
    emqx_common_test_helpers:clear_security_profile().

init_per_group(Profile, Config) when Profile =:= legacy; Profile =:= hardened ->
    ok = emqx_common_test_helpers:set_security_profile(Profile),
    [{security_profile, Profile} | Config];
init_per_group(gen_tcp_listener, Config) ->
    Apps = emqx_cth_suite:start(
        [
            {emqx, emqx_config() ++ "\n" ++ """
                listeners.tcp.default.tcp_backend = gen_tcp
            """}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    %% With `parse_unit = frame' the gen_tcp transport refuses an oversized
    %% first packet itself.
    [{group_apps, Apps}, {listener_type, tcp}, {connect_refusal, {transport, emsgsize}} | Config];
init_per_group(ssl_listener, Config) ->
    Apps = emqx_cth_suite:start(
        [
            {emqx, emqx_config()}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [
        {group_apps, Apps},
        {listener_type, ssl},
        {connect_refusal, {transport, invalid_packet}}
        | Config
    ];
init_per_group(socket_listener, Config) ->
    Apps = emqx_cth_suite:start(
        [
            {emqx, emqx_config() ++ "\n" ++ """
                listeners.tcp.default.tcp_backend = socket
            """}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    %% The socket backend runs the stream parser, which refuses it from the
    %% fixed header.
    [{group_apps, Apps}, {listener_type, tcp}, {connect_refusal, parser} | Config];
init_per_group(gen_tcp_chunk_listener, Config) ->
    Apps = emqx_cth_suite:start(
        [
            {emqx, emqx_config() ++ "\n" ++ """
                listeners.tcp.default.tcp_backend = gen_tcp
                listeners.tcp.default.parse_unit = chunk
            """}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{group_apps, Apps}, {listener_type, tcp} | Config];
init_per_group(mqttv3, Config) ->
    [{proto_ver, v3} | Config];
init_per_group(mqttv4, Config) ->
    [{proto_ver, v4} | Config];
init_per_group(mqttv5, Config) ->
    [{proto_ver, v5} | Config];
init_per_group(_GroupName, Config) ->
    Config.

emqx_config() ->
    """
    listeners.tcp.default {
        allow_log_packet_data_from = "127.0.0.0/8, ::1"
        tcp_options { send_timeout = 2500
                      sndbuf = 4KB
                      recbuf = 4KB
                      buffer = 4KB
                      high_watermark = 160KB
                      send_timeout_close = true
                    }
    }
    listeners.ssl.default {
        allow_log_packet_data_from = "127.0.0.0/8, ::1"
        tcp_options { send_timeout = 2500
                      sndbuf = 4KB
                      recbuf = 4KB
                      buffer = 4KB
                      high_watermark = 160KB
                      send_timeout_close = true
                    }
        ssl_options { verify = verify_peer }
    }
    # connect_packet_limit: below max_packet_size (1MB), above the largest CONNECT
    # the other cases send
    mqtt.max_connect_packet_size = 128KB
    """ ++ emqx_common_test_helpers:listener_test_certs("listeners.ssl.default").

end_per_group(GroupName, Config) when
    GroupName == gen_tcp_listener;
    GroupName == gen_tcp_chunk_listener;
    GroupName == ssl_listener;
    GroupName == socket_listener
->
    emqx_cth_suite:stop(?config(group_apps, Config));
end_per_group(Profile, _Config) when Profile =:= legacy; Profile =:= hardened ->
    emqx_common_test_helpers:clear_security_profile();
end_per_group(_GroupName, _Config) ->
    ok.

init_per_testcase(Case, Config) ->
    ok = snabbkaffe:start_trace(),
    emqx_common_test_helpers:init_per_testcase(?MODULE, Case, Config).

end_per_testcase(_Case, Config) ->
    ok = snabbkaffe:stop(),
    restore_conf(Config),
    restore_listener_conf(Config),
    proplists:get_bool(refresh_conn_conf, Config) andalso refresh_conn_conf().

%%--------------------------------------------------------------------
%% Test cases for MQTT v4
%%--------------------------------------------------------------------

t_cm(init, Config) ->
    override_conf([mqtt, stats_emit_interval], 1000, Config).

t_cm(_) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    {ok, C} = emqtt:start_link([{clientid, ClientId}]),
    {ok, _} = emqtt:connect(C),
    ?WAIT(#{clientinfo := #{clientid := ClientId}} = emqx_cm:get_chan_info(ClientId), 2),
    emqtt:subscribe(C, <<"mytopic">>, 0),
    ?assert(emqx:subscribed(ClientId, <<"mytopic">>)),
    ?assertNot(emqx:subscribed(<<"dummy">>, <<"mytopic">>)),
    ?WAIT(
        begin
            Stats = emqx_cm:get_chan_stats(ClientId),
            ?assertEqual(1, proplists:get_value(subscriptions_cnt, Stats))
        end,
        2
    ),
    ok.

t_idle_timeout_infinity(init, Config) ->
    override_conf([mqtt, idle_timeout], infinity, Config).

t_idle_timeout_infinity(_) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    {ok, C} = emqtt:start_link([{clientid, ClientId}]),
    {ok, _} = emqtt:connect(C),
    ?WAIT(#{clientinfo := #{clientid := ClientId}} = emqx_cm:get_chan_info(ClientId), 2),
    {ok, _, [0]} = emqtt:subscribe(C, <<"mytopic">>, 0).

t_will_message(_Config) ->
    WillTopic = <<"TopicA/C">>,
    {ok, C1} = emqtt:start_link([
        {clean_start, true},
        {will_topic, WillTopic},
        {will_payload, <<"client disconnected">>},
        {keepalive, 1}
    ]),
    {ok, _} = emqtt:connect(C1),

    {ok, C2} = emqtt:start_link(),
    {ok, _} = emqtt:connect(C2),

    {ok, _, [2]} = emqtt:subscribe(C2, WillTopic, 2),
    ok = emqtt:stop(C1),
    ?assertEqual(1, length(recv_msgs(1))),
    ok = emqtt:disconnect(C2).

t_offline_message_queueing(_) ->
    {ok, C1} = emqtt:start_link([
        {clean_start, false},
        {clientid, <<"c1">>}
    ]),
    {ok, _} = emqtt:connect(C1),
    {ok, _, [2]} = emqtt:subscribe(C1, <<"+/+">>, 2),
    ok = emqtt:disconnect(C1),

    %% Wait until the broker has fully transitioned c1's channel to the
    %% 'disconnected' state before publishing. emqtt:disconnect/1 returns as soon
    %% as the client has sent DISCONNECT and closed its socket, but the broker-side
    %% channel may still be 'connected' for a brief window. A message delivered in
    %% that window takes the live-delivery path (emqx_channel:do_handle_deliver):
    %% QoS 1/2 messages land in the session *inflight* window, which mqueue_len
    %% does not count, and the QoS 0 message is written to the closing socket and
    %% dropped. Only once the channel is 'disconnected' do deliveries go straight
    %% to the offline mqueue, so mqueue_len can reach 3 deterministically.
    ?WAIT(
        ?assertEqual(
            disconnected, emqx_cth_broker:connection_info({channel, conn_state}, <<"c1">>)
        ),
        10
    ),

    {ok, C2} = emqtt:start_link([
        {clean_start, true},
        {clientid, <<"c2">>}
    ]),
    {ok, _} = emqtt:connect(C2),

    ok = emqtt:publish(C2, <<"TopicA/B">>, <<"qos 0">>, 0),
    {ok, _} = emqtt:publish(C2, <<"Topic/C">>, <<"qos 1">>, 1),
    {ok, _} = emqtt:publish(C2, <<"TopicA/C">>, <<"qos 2">>, 2),
    %% Wait until all three messages have been dispatched into c1's offline
    %% session mqueue before tearing down the publisher. The publish calls can
    %% return before dispatch reaches the subscriber: QoS 0 has no broker ack at
    %% all, and the QoS 1/2 acks are sent before the broker drives the dispatch
    %% to subscribers. A fixed sleep here races the disconnect on slow runners.
    %%
    %% Read live stats straight from the channel process. emqx_cm:get_chan_stats/1
    %% returns a cached snapshot from ?CHAN_INFO_TAB that is only refreshed by the
    %% channel's emit_stats timer (default mqtt.stats_emit_interval = 60s). Once c1
    %% disconnects the channel hibernates and stops emitting stats, so the cached
    %% mqueue_len can lag reality for the whole retry budget.
    ?WAIT(?assertEqual(3, emqx_cth_broker:connection_stat(mqueue_len, <<"c1">>)), 30),
    emqtt:disconnect(C2),

    {ok, C3} = emqtt:start_link([{clean_start, false}, {clientid, <<"c1">>}]),
    {ok, _} = emqtt:connect(C3),
    ?assertEqual(3, length(recv_msgs(3))),
    ok = emqtt:disconnect(C3).

t_overlapping_subscriptions(_) ->
    {ok, C} = emqtt:start_link([]),
    {ok, _} = emqtt:connect(C),

    {ok, _, [2, 1]} = emqtt:subscribe(C, [
        {<<"TopicA/#">>, 2},
        {<<"TopicA/+">>, 1}
    ]),
    timer:sleep(10),
    {ok, _} = emqtt:publish(C, <<"TopicA/C">>, <<"overlapping topic filters">>, 2),
    Num = length(recv_msgs(2)),
    ?assert(lists:member(Num, [1, 2])),
    if
        Num == 1 ->
            ct:pal(
                "This server is publishing one message for all\n"
                "                   matching overlapping subscriptions, not one for each."
            );
        Num == 2 ->
            ct:pal(
                "This server is publishing one message per each\n"
                "                    matching overlapping subscription."
            );
        true ->
            ok
    end,
    emqtt:disconnect(C).

%% t_keepalive_test(_) ->
%%     ct:print("Keepalive test starting"),
%%     {ok, C1, _} = emqtt:start_link([{clean_start, true},
%%                                           {keepalive, 5},
%%                                           {will_flag, true},
%%                                           {will_topic, nth(5, ?TOPICS)},
%%                                           %% {will_qos, 2},
%%                                           {will_payload, <<"keepalive expiry">>}]),
%%     ok = emqtt:pause(C1),
%%     {ok, C2, _} = emqtt:start_link([{clean_start, true},
%%                                           {keepalive, 0}]),
%%     {ok, _, [2]} = emqtt:subscribe(C2, nth(5, ?TOPICS), 2),
%%     ok = emqtt:disconnect(C2),
%%     ?assertEqual(1, length(recv_msgs(1))),
%%     ct:print("Keepalive test succeeded").

t_redelivery_on_reconnect(_) ->
    {ok, C1} = emqtt:start_link([{clean_start, false}, {clientid, <<"c">>}]),
    {ok, _} = emqtt:connect(C1),
    {ok, _, [2]} = emqtt:subscribe(C1, <<"TopicA/#">>, 2),
    timer:sleep(10),
    ok = emqtt:pause(C1),
    {ok, _} = emqtt:publish(
        C1,
        <<"TopicA/B">>,
        <<>>,
        [{qos, 1}, {retain, false}]
    ),
    {ok, _} = emqtt:publish(
        C1,
        <<"TopicA/C">>,
        <<>>,
        [{qos, 2}, {retain, false}]
    ),
    timer:sleep(10),
    ok = emqtt:disconnect(C1),
    ?assertEqual(0, length(recv_msgs(2))),
    {ok, C2} = emqtt:start_link([{clean_start, false}, {clientid, <<"c">>}]),
    {ok, _} = emqtt:connect(C2),
    ?assertEqual(2, length(recv_msgs(2))),
    ok = emqtt:disconnect(C2).

t_dollar_topics(_) ->
    {ok, C} = emqtt:start_link([
        {clean_start, true},
        {keepalive, 0}
    ]),
    {ok, _} = emqtt:connect(C),
    {ok, _, [1]} = emqtt:subscribe(C, <<"+/+">>, 1),
    {ok, _} = emqtt:publish(
        C,
        <<"$TopicA/B">>,
        <<"test">>,
        [{qos, 1}, {retain, false}]
    ),
    ?assertEqual(0, length(recv_msgs(1))),
    ok = emqtt:disconnect(C).

%%--------------------------------------------------------------------
%% Test cases for MQTT v5
%%--------------------------------------------------------------------

v5_conn_props(ReceiveMaximum, Config) ->
    [{properties, #{'Receive-Maximum' => ReceiveMaximum}} | Config].

t_basic_with_props_v5(Config) ->
    t_basic(v5_conn_props(4, Config)).

t_v5_receive_maximum_in_connack(init, Config) ->
    save_conf([mqtt, max_awaiting_rel], Config).
t_v5_receive_maximum_in_connack(Config) ->
    assert_receive_maximum(17, 17, Config).

t_v5_receive_maximum_clamped_min(init, Config) ->
    save_conf([mqtt, max_awaiting_rel], Config).
t_v5_receive_maximum_clamped_min(Config) ->
    assert_receive_maximum(0, 1, Config).

t_v5_receive_maximum_clamped_max(init, Config) ->
    save_conf([mqtt, max_awaiting_rel], Config).
t_v5_receive_maximum_clamped_max(Config) ->
    assert_receive_maximum(infinity, ?RECEIVE_MAXIMUM_LIMIT, Config).

assert_receive_maximum(MaxAwaitingRel, ServerReceiveMaximum, Config) ->
    ok = emqx_config:put([mqtt, max_awaiting_rel], MaxAwaitingRel),
    ClientReceiveMaximum = 7,
    {ok, C} = emqtt:start_link(v5_conn_props(ClientReceiveMaximum, Config)),
    {ok, Props} = emqtt:connect(C),
    ?assertMatch(#{'Receive-Maximum' := ServerReceiveMaximum}, Props),
    ok = emqtt:disconnect(C).

-doc """
The channel info table holds exactly the attributes its readers use.

The client connects with CONNECT properties, a will message and a subscription. None of
the three reaches the table: they grow with client input and nothing reads them there.
""".
t_chan_info_structure(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Topic = <<"TopicA">>,
    {ok, C} = emqtt:start_link([
        {clientid, ClientId},
        {properties, #{'User-Property' => [{<<"k">>, <<"v">>}]}},
        {will_topic, <<"will">>},
        {will_payload, <<"bye">>}
        | Config
    ]),
    {ok, _} = emqtt:connect(C),
    {ok, _, [1]} = emqtt:subscribe(C, Topic, qos1),
    ?WAIT(
        ?assertEqual(
            1, proplists:get_value(subscriptions_cnt, emqx_cm:get_chan_stats(ClientId))
        ),
        2
    ),
    #{conninfo := ConnInfo, clientinfo := ClientInfo, session := SessionInfo} =
        Info = emqx_cm:get_chan_info(ClientId),
    %% `sockinfo' is gone from the channel info map; its fields are derivable
    %% from `conninfo'.
    ?assertEqual(
        [clientinfo, conn_state, conninfo, session],
        lists:sort(maps:keys(Info))
    ),
    %% `clientid` and `username` are the `clientinfo` ones; `conninfo` holds them only
    %% when the CONNECT packet values differ.
    ?assertEqual(
        [
            clean_start,
            conn_mod,
            connected_at,
            expiry_interval,
            keepalive,
            peername,
            proto_name,
            proto_ver,
            receive_maximum,
            sockname,
            socktype
        ],
        lists:sort(maps:keys(ConnInfo))
    ),
    ?assertEqual(
        [
            awaiting_rel_max,
            created_at,
            durable,
            impl,
            inflight_max,
            is_persistent,
            mqueue_max,
            subscriptions_max
        ],
        lists:sort(maps:keys(SessionInfo))
    ),
    ?assertMatch(#{proto_ver := ?MQTT_PROTO_V5}, ConnInfo),
    ?assertMatch(#{clientid := ClientId, zone := default}, ClientInfo),
    ?assertMatch(#{impl := emqx_session_mem, is_persistent := false}, SessionInfo),
    ?assertMatch(#{conn_state := connected}, Info),
    ok = emqtt:disconnect(C).

%%--------------------------------------------------------------------
%% General test cases.
%%--------------------------------------------------------------------

t_basic(Opts) ->
    Topic = <<"TopicA">>,
    {ok, C} = emqtt:start_link(Opts),
    {ok, _} = emqtt:connect(C),
    {ok, _, [1]} = emqtt:subscribe(C, Topic, qos1),
    {ok, _, [2]} = emqtt:subscribe(C, Topic, qos2),
    {ok, _} = emqtt:publish(C, Topic, <<"qos 2">>, 2),
    {ok, _} = emqtt:publish(C, Topic, <<"qos 2">>, 2),
    {ok, _} = emqtt:publish(C, Topic, <<"qos 2">>, 2),
    ?assertEqual(3, length(recv_msgs(3))),
    ok = emqtt:disconnect(C).

t_username_as_clientid(init, Config) ->
    override_conf([mqtt, use_username_as_clientid], true, Config).

t_username_as_clientid(_) ->
    Username = <<"usera">>,
    {ok, C} = emqtt:start_link([{username, Username}]),
    {ok, _} = emqtt:connect(C),
    #{clientinfo := #{clientid := Username}} = emqx_cm:get_chan_info(Username),
    erlang:process_flag(trap_exit, true),
    {ok, C1} = emqtt:start_link([{username, <<>>}]),
    ?assertEqual({error, {client_identifier_not_valid, undefined}}, emqtt:connect(C1)),
    receive
        {'EXIT', _, {shutdown, client_identifier_not_valid}} -> ok
    after 100 ->
        throw({error, "expect_client_identifier_not_valid"})
    end,
    emqtt:disconnect(C).

t_certcn_as_alias(init, Config) ->
    save_conf([mqtt, client_attrs_init], Config).

t_certcn_as_alias(_) ->
    test_cert_extraction_as_alias(cn).

t_certdn_as_alias(init, Config) ->
    save_conf([mqtt, client_attrs_init], Config).

t_certdn_as_alias(_) ->
    test_cert_extraction_as_alias(dn).

t_cert_common_name_as_alias(init, Config) ->
    save_conf([mqtt, client_attrs_init], Config).

t_cert_common_name_as_alias(_) ->
    test_cert_extraction_as_alias(cert_common_name).

t_cert_subject_as_alias(_) ->
    test_cert_extraction_as_alias(cert_subject).

test_cert_extraction_as_alias(Which) ->
    %% extract the first two chars
    ClientId = iolist_to_binary(["ClientIdFor_", atom_to_list(Which)]),
    {ok, Compiled} = emqx_variform:compile("substr(" ++ atom_to_list(Which) ++ ",0,2)"),
    emqx_config:put_zone_conf(default, [mqtt, client_attrs_init], [
        #{
            expression => Compiled,
            set_as_attr => <<"alias">>
        }
    ]),
    SslConf = emqx_common_test_helpers:client_mtls('tlsv1.2'),
    {ok, Client} = emqtt:start_link([
        {clientid, ClientId}, {port, 8883}, {ssl, true}, {ssl_opts, SslConf}
    ]),
    {ok, _} = emqtt:connect(Client),
    %% assert only two chars are extracted
    ?assertMatch(
        #{clientinfo := #{client_attrs := #{<<"alias">> := <<_, _>>}}},
        emqx_cm:get_chan_info(ClientId)
    ),
    emqtt:disconnect(Client).

t_client_attr_from_user_property(init, Config) ->
    save_conf([mqtt, client_attrs_init], Config).

t_client_attr_from_user_property(_Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    {ok, Compiled} = emqx_variform:compile("user_property.group"),
    emqx_config:put_zone_conf(default, [mqtt, client_attrs_init], [
        #{
            expression => Compiled,
            set_as_attr => <<"group">>
        },
        #{
            expression => Compiled,
            set_as_attr => <<"group2">>
        }
    ]),
    SslConf = emqx_common_test_helpers:client_mtls('tlsv1.3'),
    {ok, Client} = emqtt:start_link([
        {clientid, ClientId},
        {port, 8883},
        {ssl, true},
        {ssl_opts, SslConf},
        {proto_ver, v5},
        {properties, #{'User-Property' => [{<<"group">>, <<"g1">>}]}}
    ]),
    {ok, _} = emqtt:connect(Client),
    %% assert only two chars are extracted
    ?assertMatch(
        #{clientinfo := #{client_attrs := #{<<"group">> := <<"g1">>, <<"group2">> := <<"g1">>}}},
        emqx_cm:get_chan_info(ClientId)
    ),
    emqtt:disconnect(Client).

t_client_attr_from_password(init, Config) ->
    save_conf([mqtt, client_attrs_init], Config).

t_client_attr_from_password(_Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Password = <<"secret-password">>,
    {ok, Compiled} = emqx_variform:compile("password"),
    emqx_config:put_zone_conf(default, [mqtt, client_attrs_init], [
        #{
            expression => Compiled,
            set_as_attr => <<"pwd">>
        }
    ]),
    {ok, Client} = emqtt:start_link([
        {clientid, ClientId},
        {username, <<"user">>},
        {password, Password}
    ]),
    {ok, _} = emqtt:connect(Client),
    ChanInfo = emqx_cm:get_chan_info(ClientId),
    ?assertMatch(
        #{clientinfo := #{client_attrs := #{<<"pwd">> := Password}}},
        ChanInfo
    ),
    ClientInfo = maps:get(clientinfo, ChanInfo),
    ?assertNot(maps:is_key(password, ClientInfo)),
    emqtt:disconnect(Client).

t_sock_keepalive(init, Config) ->
    override_listener_conf(default, [tcp_options, keepalive], "1,1,5", Config).

t_sock_keepalive(Config) ->
    %% Connect MQTT client:
    ClientId = atom_to_binary(?FUNCTION_NAME),
    {ok, C} = emqtt:start_link([{clientid, ClientId} | socket_emqtt_opts(Config)]),
    {
        {ok, _},
        {ok, #{?snk_meta := #{pid := CPid}}}
    } = ?wait_async_action(emqtt:connect(C), #{?snk_kind := connection_started}),
    %% Verify TCP settings handled smoothly:
    %% If actual keepalive probes are going around is notoriously difficult to verify.
    MRef = erlang:monitor(process, CPid),
    ok = timer:sleep(1_000),
    ok = emqtt:disconnect(C),
    ?assertReceive({'DOWN', MRef, process, CPid, normal}).

t_sock_async_set_keepalive(Config) ->
    case os:type() of
        {unix, darwin} ->
            test_async_set_keepalive(Config);
        {unix, linux} ->
            test_async_set_keepalive(Config);
        _ ->
            %% don't support the feature on other OS
            ok
    end.

test_async_set_keepalive(Config) ->
    ClientID = <<"client-tcp-keepalive">>,
    {ok, Client} = emqtt:start_link([{clientid, ClientID} | Config]),
    {{ok, _Props}, {ok, _}} = ?wait_async_action(
        emqtt:connect(Client),
        #{?snk_kind := insert_channel_info, clientid := ClientID}
    ),
    {ConnMod, ConnPid} = emqx_cth_broker:connection_chanmod(ClientID),
    State = ConnMod:get_state(ConnPid),
    case State of
        #{transport := Transport, socket := Socket} ->
            ok;
        #{socket := Socket} ->
            %% TODO
            Transport = esockd_socket
    end,
    {Idle, Interval, Probes} = sock_get_keepalive(Transport, Socket),
    ct:pal("Idle=~p, Interval=~p, Probes=~p", [Idle, Interval, Probes]),
    {ok, {ok, _}} = ?wait_async_action(
        conn_set_keepalive(ConnMod, ConnPid, Idle + 1, Interval + 1, Probes + 1),
        #{?snk_kind := "custom_socket_options_successfully"}
    ),
    ?assertEqual(
        {Idle + 1, Interval + 1, Probes + 1},
        sock_get_keepalive(Transport, Socket)
    ),
    emqtt:stop(Client).

conn_set_keepalive(emqx_connection, ConnPid, Idle, Interval, Probes) ->
    emqx_connection:async_set_keepalive(os:type(), ConnPid, Idle, Interval, Probes);
conn_set_keepalive(emqx_socket_connection, ConnPid, Idle, Interval, Probes) ->
    emqx_socket_connection:async_set_keepalive(ConnPid, Idle, Interval, Probes).

sock_get_keepalive(esockd_transport, Sock) when is_port(Sock) ->
    {OptKeepIdle, OptKeepInterval, OptKeepCount} =
        case os:type() of
            {unix, darwin} ->
                {16#10, 16#101, 16#102};
            {unix, linux} ->
                {4, 5, 6};
            _ ->
                error(unsupported)
        end,
    {ok, Opts} = esockd_transport:getopts(Sock, [
        {raw, 6, OptKeepIdle, 4},
        {raw, 6, OptKeepInterval, 4},
        {raw, 6, OptKeepCount, 4}
    ]),
    [
        {raw, 6, OptKeepIdle, <<Idle:32/native>>},
        {raw, 6, OptKeepInterval, <<Interval:32/native>>},
        {raw, 6, OptKeepCount, <<Probes:32/native>>}
    ] = Opts,
    {Idle, Interval, Probes};
sock_get_keepalive(esockd_socket, Sock) ->
    {ok, Opts} = esockd_socket:getopts(Sock, [
        {tcp, keepcnt},
        {tcp, keepidle},
        {tcp, keepintvl}
    ]),
    [
        {{tcp, keepcnt}, Probes},
        {{tcp, keepidle}, Idle},
        {{tcp, keepintvl}, Interval}
    ] = Opts,
    {Idle, Interval, Probes}.

t_sock_closed_reason_normal(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    ?check_trace(
        begin
            {ok, C} = emqtt:start_link([{clientid, ClientId} | socket_emqtt_opts(Config)]),
            {ok, _} = emqtt:connect(C),
            ?wait_async_action(
                emqtt:disconnect(C),
                #{?snk_kind := sock_closed_normal},
                5_000
            )
        end,
        fun(Trace0) ->
            %% Filter by this case's client id: the captured trace can
            %% contain sock_closed events from other clients (e.g. a late
            %% close from the previous case), so assert on this client's
            %% event rather than requiring it to be the only one in the trace.
            ?assertMatch(
                [#{clientid := ClientId}],
                [
                    E
                 || #{clientid := CId} = E <- ?of_kind(sock_closed_normal, Trace0),
                    CId =:= ClientId
                ]
            ),
            ok
        end
    ).

t_sock_closed_force_closed_by_client(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    ?check_trace(
        begin
            {ok, C} = emqtt:start_link([{clientid, ClientId} | socket_emqtt_opts(Config)]),
            {ok, _} = emqtt:connect(C),
            true = erlang:unlink(C),
            ?wait_async_action(
                exit(C, kill),
                #{?snk_kind := sock_closed_with_other_reason},
                5_000
            )
        end,
        fun(Trace0) ->
            %% Filter by this case's client id, see
            %% t_sock_closed_reason_normal.
            ?assertMatch(
                [#{clientid := ClientId}],
                [
                    E
                 || #{clientid := CId} = E <-
                        ?of_kind(sock_closed_with_other_reason, Trace0),
                    CId =:= ClientId
                ]
            ),
            ok
        end
    ).

t_clientid_override(init, Config) ->
    Override = <<"username">>,
    {ok, Rule} = emqx_variform:compile(Override),
    override_conf([mqtt, clientid_override], Rule, Config).

t_clientid_override(_) ->
    ClientId = <<"original-clientid-0">>,
    Username = <<"username1">>,
    {ok, Client} = emqtt:start_link([{clientid, ClientId}, {port, 1883}, {username, Username}]),
    {ok, _} = emqtt:connect(Client),
    ?assertMatch(#{clientid := Username}, maps:get(clientinfo, emqx_cm:get_chan_info(Username))),
    ?assertMatch(undefined, emqx_cm:get_chan_info(ClientId)),
    emqtt:disconnect(Client).

t_clientid_override_fail_with_empty_render_result(init, Config) ->
    {ok, Rule} = emqx_variform:compile(<<"coalesce(undefined_var)">>),
    override_conf([mqtt, clientid_override], Rule, Config).

-doc "Reject the connection when the override expression renders an empty string.".
t_clientid_override_fail_with_empty_render_result(_) ->
    test_clientid_override_fail(<<"original-clientid-1">>).

t_clientid_override_fail_with_expression_exception(init, Config) ->
    {ok, Rule} = emqx_variform:compile(<<"nth(1,undefined_var)">>),
    override_conf([mqtt, clientid_override], Rule, Config).

-doc "Reject the connection when the override expression raises an exception.".
t_clientid_override_fail_with_expression_exception(_) ->
    test_clientid_override_fail(<<"original-clientid-2">>).

t_clientid_override_fail_with_unbound_var(init, Config) ->
    {ok, Rule} = emqx_variform:compile(<<"concat([client_attrs.tns, '-', clientid])">>),
    override_conf([mqtt, clientid_override], Rule, Config).

-doc """
Reject the connection when the override expression references an unbound variable,
for example `client_attrs.tns` which is not bound before authentication.
""".
t_clientid_override_fail_with_unbound_var(_) ->
    test_clientid_override_fail(<<"original-clientid-3">>).

test_clientid_override_fail(ClientId) ->
    lists:foreach(
        fun(ProtoVer) -> test_clientid_override_fail(ProtoVer, ClientId) end,
        [v3, v4, v5]
    ).

test_clientid_override_fail(ProtoVer, ClientId) ->
    process_flag(trap_exit, true),
    {ok, Client} = emqtt:start_link([{clientid, ClientId}, {port, 1883}, {proto_ver, ProtoVer}]),
    ?assertMatch({error, {client_identifier_not_valid, _}}, emqtt:connect(Client)),
    receive
        {'EXIT', Client, {shutdown, client_identifier_not_valid}} -> ok
    after 1000 ->
        ct:fail({expect_client_identifier_not_valid, ProtoVer})
    end,
    %% The client-supplied Client ID must not reach the session registry.
    ?assertEqual(undefined, emqx_cm:get_chan_info(ClientId)),
    ?assertEqual([], emqx_cm:lookup_channels(ClientId)).

t_namespace_as_mountpoint_enabled(init, Config) ->
    %% Set tns attribute from user property
    override_conf(
        #{
            [mqtt, client_attrs_init] => [mk_client_attrs_init_tns("user_property.namespace")],
            [mqtt, namespace_as_mountpoint] => true
        },
        Config
    ).

t_namespace_as_mountpoint_enabled(_) ->
    Namespace = <<"n1">>,
    ClientId = <<"test-client-1">>,
    {ok, Client} = emqtt:start_link([
        {clientid, ClientId},
        {port, 1883},
        {proto_ver, v5},
        {properties, #{'User-Property' => [{<<"namespace">>, Namespace}]}}
    ]),
    {ok, _} = emqtt:connect(Client),
    ExpectedMountpoint = <<"n1/">>,
    ?assertMatch(
        #{mountpoint := ExpectedMountpoint},
        maps:get(clientinfo, emqx_cm:get_chan_info(ClientId))
    ),
    emqtt:disconnect(Client).

t_namespace_as_mountpoint_disabled(init, Config) ->
    %% Set tns attribute from user property
    override_conf(
        #{
            [mqtt, client_attrs_init] => [mk_client_attrs_init_tns("user_property.namespace")],
            [mqtt, namespace_as_mountpoint] => false
        },
        Config
    ).

t_namespace_as_mountpoint_disabled(_) ->
    Namespace = <<"n1">>,
    ClientId = <<"test-client-2">>,
    {ok, Client} = emqtt:start_link([
        {clientid, ClientId},
        {port, 1883},
        {proto_ver, v5},
        {properties, #{'User-Property' => [{<<"namespace">>, Namespace}]}}
    ]),
    {ok, _} = emqtt:connect(Client),
    ?assertMatch(
        #{mountpoint := undefined},
        maps:get(clientinfo, emqx_cm:get_chan_info(ClientId))
    ),
    emqtt:disconnect(Client).

t_namespace_as_mountpoint_no_tns(init, Config) ->
    %% Don't set tns attribute
    override_conf(
        #{
            [mqtt, client_attrs_init] => [],
            [mqtt, namespace_as_mountpoint] => true
        },
        Config
    ).

t_namespace_as_mountpoint_no_tns(_) ->
    ClientId = <<"test-client-3">>,
    {ok, Client} = emqtt:start_link([
        {clientid, ClientId},
        {port, 1883}
    ]),
    {ok, _} = emqtt:connect(Client),
    ?assertMatch(
        #{mountpoint := undefined},
        maps:get(clientinfo, emqx_cm:get_chan_info(ClientId))
    ),
    emqtt:disconnect(Client).

mk_client_attrs_init_tns(Expr) ->
    {ok, Compiled} = emqx_variform:compile(Expr),
    #{
        expression => Compiled,
        set_as_attr => <<"tns">>
    }.

t_certcn_as_clientid_default_config_tls(init, Config) ->
    override_conf([mqtt, peer_cert_as_clientid], cn, Config).

t_certcn_as_clientid_default_config_tls(_) ->
    tls_certcn_as_clientid(default).

t_certcn_as_clientid_tlsv1_3(init, Config) ->
    override_conf([mqtt, peer_cert_as_clientid], cn, Config).

t_certcn_as_clientid_tlsv1_3(_) ->
    tls_certcn_as_clientid('tlsv1.3').

t_certcn_as_clientid_tlsv1_2(init, Config) ->
    override_conf([mqtt, peer_cert_as_clientid], cn, Config).

t_certcn_as_clientid_tlsv1_2(_) ->
    tls_certcn_as_clientid('tlsv1.2').

t_peercert_preserved_before_connected(init, Config) ->
    override_conf([mqtt, peer_cert_as_clientid], false, Config).

t_peercert_preserved_before_connected(_) ->
    ok = emqx_hooks:add(
        'client.connect',
        {?MODULE, on_hook, ['client.connect', self()]},
        ?HP_HIGHEST
    ),
    ok = emqx_hooks:add(
        'client.connected',
        {?MODULE, on_hook, ['client.connected', self()]},
        ?HP_HIGHEST
    ),
    ClientId = atom_to_binary(?FUNCTION_NAME),
    SslConf = emqx_common_test_helpers:client_mtls(default),
    {ok, Client} = emqtt:start_link([
        {port, 8883},
        {clientid, ClientId},
        {ssl, true},
        {ssl_opts, SslConf}
    ]),
    {ok, _} = emqtt:connect(Client),
    _ = ?assertReceive({'client.connect', #{peercert := PC}} when is_binary(PC)),
    _ = ?assertReceive({'client.connected', #{peercert := PC}} when is_binary(PC)),
    [ConnPid] = emqx_cm:lookup_channels(ClientId),
    ?assertMatch(
        #{conninfo := ConnInfo} when not is_map_key(peercert, ConnInfo),
        emqx_connection:info(ConnPid)
    ),
    emqtt:disconnect(Client).

on_hook(ConnInfo, _, 'client.connect' = HP, Pid) ->
    _ = Pid ! {HP, ConnInfo},
    ok;
on_hook(_ClientInfo, ConnInfo, 'client.connected' = HP, Pid) ->
    _ = Pid ! {HP, ConnInfo},
    ok.

%%--------------------------------------------------------------------
%% Misbehaving clients
%%--------------------------------------------------------------------

t_sock_closed_instantly(Config) ->
    %% Introduce scheduling delays:
    meck:new(esockd_transport, [no_history, passthrough]),
    meck:new(esockd_socket, [no_history, passthrough]),
    meck:expect(esockd_transport, type, fun meck_sched_delay/1),
    meck:expect(esockd_socket, type, fun meck_sched_delay/1),
    %% Start a tracing session, to catch exit reasons consistently:
    TS = trace:session_create(?MODULE, self(), []),
    %% Estabilish a connection:
    {
        Socket,
        {ok, #{?snk_meta := #{pid := CPid}}}
    } = ?wait_async_action(
        socket_connect(Config, [{active, true}, binary]),
        #{?snk_kind := connection_started}
    ),
    %% Verify it handles instant socket close smoothly:
    trace:process(TS, CPid, true, [procs]),
    try
        ok = socket_close(Socket),
        ?assertReceive(
            {trace, CPid, exit, Reason} when
                Reason == {shutdown, tcp_closed} orelse
                    Reason == {shutdown, ssl_closed} orelse
                    Reason == {shutdown, einval} orelse
                    Reason == normal
        )
    after
        trace:session_destroy(TS),
        meck:unload()
    end.

t_sock_closed_quickly(Config) ->
    %% Start a tracing session:
    TS = trace:session_create(?MODULE, self(), []),
    %% Estabilish a connection:
    {
        Socket,
        {ok, #{?snk_meta := #{pid := CPid}}}
    } = ?wait_async_action(
        socket_connect(Config, [{active, true}, binary]),
        #{?snk_kind := connection_started}
    ),
    %% Verify it handles quick socket close smoothly:
    trace:process(TS, CPid, true, [procs]),
    try
        ok = socket_close(Socket),
        ?assertReceive(
            {trace, CPid, exit, Reason} when
                Reason == {shutdown, tcp_closed} orelse
                    Reason == {shutdown, ssl_closed} orelse
                    Reason == normal
        )
    after
        trace:session_destroy(TS)
    end.

%% Connection process smoothly handles situations when socket is already closed
%% during channel shutdown.
t_sock_closed_on_shutdown(Config) ->
    %% NOTE
    %% With socket-based listener, it's nearly impossible to trigger a situation when
    %% `socket:send/4` sees a socket error. That makes this testcase currently a _false
    %% positive_ for socket-based listener, however the relevant code path is still
    %% handled carefully in `emqx_socket_connection`.
    %% Start a tracing session:
    TS = trace:session_create(?MODULE, self(), []),
    %% Estabilish a connection:
    {
        Socket,
        {ok, #{?snk_meta := #{pid := CPid}}}
    } = ?wait_async_action(
        socket_connect(Config, [{active, true}, binary]),
        #{?snk_kind := connection_started}
    ),
    trace:process(TS, CPid, true, [procs]),
    %% Verify it handles closed socket smoothly in the context of shutdown:
    %% 1. Send a CONNECT that gets treated as banned through the 'client.connect' hook.
    %% 2. Disconnect the socket at the same time.
    ok = emqx_hooks:add(
        'client.connect',
        {?MODULE, h_sock_closed_on_shutdown, [Socket]},
        ?HP_HIGHEST
    ),
    try
        ConnPacket = ?CONNECT_PACKET(#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5,
            clientid = atom_to_binary(?FUNCTION_NAME)
        }),
        ok = socket_send(Socket, emqx_frame:serialize(ConnPacket, ?MQTT_PROTO_V5)),
        ?assertReceive({trace, CPid, exit, {shutdown, banned}})
    after
        trace:session_destroy(TS),
        emqx_hooks:del('client.connect', {?MODULE, h_sock_closed_on_shutdown})
    end.

h_sock_closed_on_shutdown(_ConnInfo, _ConnProps, Socket) ->
    ok = socket_close(Socket),
    ok = timer:sleep(5),
    {stop, {error, ?RC_BANNED}}.

%% Connection process smoothly handles situations when socket is already closed
%% during channel shutdown as a result of a `kick` call.
t_sock_closed_on_kick_shutdown(Config) ->
    %% NOTE
    %% With socket-based listener, it's nearly impossible to trigger a situation when
    %% `socket:send/4` sees a socket error. That makes this testcase currently a _false
    %% positive_ for socket-based listener, however the relevant code path is still
    %% handled carefully in `emqx_socket_connection`.
    %% Start a tracing session:
    TS = trace:session_create(?MODULE, self(), []),
    %% Estabilish a connection:
    {
        Socket = {Transport, TSock},
        {ok, #{?snk_meta := #{pid := CPid}}}
    } = ?wait_async_action(
        socket_connect(Config, [{active, true}, binary]),
        #{?snk_kind := connection_started}
    ),
    trace:process(TS, CPid, true, [procs]),
    ok = emqx_hooks:add(
        'client.disconnected',
        {?MODULE, h_sock_closed_on_kick_shutdown, [Socket]},
        ?HP_HIGHEST
    ),
    try
        ClientId = atom_to_binary(?FUNCTION_NAME),
        ConnPacket = ?CONNECT_PACKET(#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5,
            clientid = ClientId
        }),
        ok = socket_send(Socket, emqx_frame:serialize(ConnPacket, ?MQTT_PROTO_V5)),
        ?assertReceive({Transport, TSock, <<_/bytes>>}),
        _Request = erpc:send_request(node(), emqx_cm, kick_session, [ClientId]),
        ?assertReceive({trace, CPid, exit, {shutdown, kicked}})
    after
        trace:session_destroy(TS),
        emqx_hooks:del('client.disconnected', {?MODULE, h_sock_closed_on_kick_shutdown})
    end.

h_sock_closed_on_kick_shutdown(_ClientInfo, _Reason, _ConnInfo, Socket) ->
    ok = socket_close(Socket),
    ok = timer:sleep(5).

-doc """
`mqtt.max_connect_packet_size` bounds the CONNECT packet only. A PUBLISH larger
than that limit, but within `mqtt.max_packet_size`, still round-trips.
""".
t_publish_larger_than_connect_limit(Config) ->
    ConnectLimit = emqx_config:get_zone_conf(default, [mqtt, max_connect_packet_size]),
    MaxPacketSize = emqx_config:get_zone_conf(default, [mqtt, max_packet_size]),
    Payload = binary:copy(<<"x">>, ConnectLimit * 2),
    ?assert(byte_size(Payload) < MaxPacketSize),
    Topic = atom_to_binary(?FUNCTION_NAME),
    {ok, Client} = emqtt:start_link([{clientid, Topic} | socket_emqtt_opts(Config)]),
    {ok, _} = emqtt:connect(Client),
    {ok, _, [?QOS_1]} = emqtt:subscribe(Client, Topic, ?QOS_1),
    {ok, _} = emqtt:publish(Client, Topic, Payload, ?QOS_1),
    ?assertReceive({publish, #{topic := Topic, payload := Payload}}, 5000),
    ok = emqtt:disconnect(Client).

t_connection_stats(_) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    {ok, Client} = emqtt:start_link([{port, 1883}, {clientid, ClientId}]),
    {ok, _} = emqtt:connect(Client),
    ?assertEqual(pong, emqtt:ping(Client)),
    ConnStats = emqx_cth_broker:connection_stats(ClientId),
    ct:pal("==== stats: ~p", [ConnStats]),
    ?assertMatch(
        #{
            recv_pkt := RecvPkt,
            recv_msg := RecvMsg,
            send_pkt := SendPkt,
            send_msg := SendMsg,
            recv_oct := RecvOct,
            send_oct := SendOct,
            send_pend := 0
        } when
            RecvPkt > 0 andalso
                RecvMsg >= 0 andalso
                SendPkt > 0 andalso
                SendMsg >= 0 andalso
                RecvOct > 0 andalso
                SendOct > 0,
        maps:from_list(ConnStats)
    ),
    emqtt:disconnect(Client).

t_connect_silent_idle_timeout(Config) ->
    %% Connect, send nothing more.
    %% Connection should be dropped in roughly `IdleTimeout` ms.
    IdleTimeout = 2000,
    emqx_config:put_zone_conf(default, [mqtt, idle_timeout], IdleTimeout),
    Sock = socket_connect(Config, [{active, true}, {nodelay, true}, binary]),
    SockClosedMsg = socket_closed(Sock),
    ?assertReceive(SockClosedMsg, IdleTimeout * 2),
    ?assertMatch(
        {ok, #{reason := {shutdown, idle_timeout}}},
        ?block_until(#{?snk_kind := terminate}, IdleTimeout)
    ).

t_connect_idle_timeout(Config) ->
    %% Connect, send few bytes.
    %% Connection should be dropped in roughly `IdleTimeout` ms.
    IdleTimeout = 2000,
    emqx_config:put_zone_conf(default, [mqtt, idle_timeout], IdleTimeout),
    ConnectPacket = emqx_frame:serialize(?CONNECT_PACKET(#mqtt_packet_connect{})),
    Sock = socket_connect(Config, [{active, true}, {nodelay, true}, binary]),
    SockClosedMsg = socket_closed(Sock),
    {ok, Sockname} = socket_sockname(Sock),
    ClientSockname = iolist_to_binary(esockd:format(Sockname)),
    ok = socket_send(Sock, binary:part(iolist_to_binary(ConnectPacket), 0, 4)),
    ?assertReceive(SockClosedMsg, IdleTimeout * 2),
    ?assertMatch(
        {ok, #{reason := {shutdown, idle_timeout}, ?snk_meta := #{peername := ClientSockname}}},
        ?block_until(#{?snk_kind := terminate, reason := {shutdown, idle_timeout}}, IdleTimeout)
    ).

t_sub_non_utf8_topic(Config) ->
    Socket = socket_connect(Config, [{active, true}, binary]),
    ConnPacket = ?CONNECT_PACKET(#mqtt_packet_connect{clientid = <<"abcdefg">>}),
    ok = socket_send(Socket, emqx_frame:serialize(ConnPacket)),
    receive
        {tcp, _, _ConnAck = <<32, 2, 0, 0>>} -> ok;
        {ssl, _, _ConnAck = <<32, 2, 0, 0>>} -> ok
    after 3000 -> ct:fail({connect_ack_not_recv, process_info(self(), messages)})
    end,
    SubHeader = <<130, 18, 25, 178>>,
    SubTopicLen = <<0, 13>>,
    %% this is not a valid utf8 topic
    SubTopic = <<128, 10, 10, 12, 178, 159, 162, 47, 115, 1, 1, 1, 1>>,
    SubQoS = <<1>>,
    SubPacket = <<SubHeader/binary, SubTopicLen/binary, SubTopic/binary, SubQoS/binary>>,
    ok = socket_send(Socket, SubPacket),
    receive
        {tcp_closed, _} -> ok;
        {ssl_closed, _} -> ok
    after 3000 -> ct:fail({should_get_disconnected, process_info(self(), messages)})
    end,
    timer:sleep(1000),
    ListenerCounts = shutdown_counts(Config),
    TopicInvalidCount = proplists:get_value(topic_filter_invalid, ListenerCounts),
    ?assert(is_integer(TopicInvalidCount) andalso TopicInvalidCount > 0),
    ok.

%% Verify that suspended send-congested MQTT client survives a storm of mixed QoS
%% publishes that's considerably over capacity of its forced shutdown policy.
%% Expectations:
%% 1. MQTT client connection survives the storm.
%% 2. Every QoS1 publish eventually reaches the client, even with
%%    `mqueue_store_qos0 = true`.
t_congestion_qos0_publish_storm(init, Config) ->
    override_conf(
        #{
            %% Provide capacity _not enough_ to absord whole storm:
            [force_shutdown] => #{
                enable => true,
                max_heap_size => 1024 * 1024 div erlang:system_info(wordsize),
                max_mailbox_size => 1000
            },
            %% Configure to keep QoS0 messages in the mqueue:
            %% As QoS0 messages are evicted from the mqueue first, it's expected
            %% that QoS1 messages will outlive them.
            [mqtt, mqueue_store_qos0] => true,
            [mqtt, max_mqueue_len] => 100
        },
        Config
    ).

t_congestion_qos0_publish_storm(Config) ->
    NQoS1Publishes = 16,
    QoS0StormSize = 2500,
    QoS0PayloadSize = 8000,
    Suffix = integer_to_list(erlang:unique_integer()),
    ClientId = iolist_to_binary([atom_to_binary(?FUNCTION_NAME), Suffix]),
    %% Estabilish TCP connection:
    Socket = socket_connect(Config, [
        {active, false},
        binary,
        {buffer, 1024},
        {recbuf, 1024},
        {sndbuf, 1024}
    ]),
    %% Connect MQTT client:
    Parser0 = emqx_frame:initial_parse_state(),
    ok = socket_send(
        Socket,
        emqx_frame:serialize(?CONNECT_PACKET(#mqtt_packet_connect{clientid = ClientId}))
    ),
    {ok, Frame1} = socket_recv(Socket, 0, 1000),
    {?CONNACK_PACKET(0), <<>>, Parser1} = emqx_frame:parse(Frame1, Parser0),
    %% Subscribe to 2 topics:
    QoS0Topic = emqx_topic:join(["slow-client", Suffix, "qos0"]),
    QoS1Topic = emqx_topic:join(["slow-client", Suffix, "qos1"]),
    SubOpts = #{rh => 0, rap => 0, nl => 0},
    ok = socket_send(
        Socket,
        emqx_frame:serialize(
            ?SUBSCRIBE_PACKET(1, [
                {QoS0Topic, SubOpts#{qos => ?QOS_0}},
                {QoS1Topic, SubOpts#{qos => ?QOS_1}}
            ])
        )
    ),
    {ok, Frame2} = socket_recv(Socket, 0, 1000),
    {?SUBACK_PACKET(1, [0, 1]), <<>>, Parser2} = emqx_frame:parse(Frame2, Parser1),
    %% Find the channel process on the broker side:
    [ConnPid] = emqx_cm:lookup_channels(ClientId),
    MRef = erlang:monitor(process, ConnPid),
    %% Construct a stream of messages to publish:
    QoS0Publisher = <<"qos0-storm-publisher">>,
    QoS1Publisher = <<"qos1-publisher">>,
    QoS0Payload = binary:copy(<<"qos0-storm">>, QoS0PayloadSize div 10),
    QoS1Payload = fun(I) -> iolist_to_binary("qos1-" ++ integer_to_list(I)) end,
    QoS1Messages = [
        emqx_message:make(QoS1Publisher, ?QOS_1, QoS1Topic, QoS1Payload(I))
     || I <- lists:seq(1, NQoS1Publishes)
    ],
    StreamQoS0 = emqx_utils_stream:const(
        emqx_message:make(QoS0Publisher, ?QOS_0, QoS0Topic, QoS0Payload)
    ),
    StreamQoS1 = emqx_utils_stream:list(QoS1Messages),
    Stream = emqx_utils_stream:chain(
        %% 1250 QoS0 messages, ...
        emqx_utils_stream:limit_length(QoS0StormSize div 2, StreamQoS0),
        %% Followed by 16 QoS1 messages evenly interspersed with 1250 QoS0 messages
        emqx_utils_stream:interleave(
            [
                {1, StreamQoS1},
                {QoS0StormSize div (2 * NQoS1Publishes), StreamQoS0}
            ],
            false
        )
    ),
    %% Publish them all at once:
    emqx_utils_stream:foreach(
        fun
            (Msg = #message{}) ->
                emqx:publish2(Msg);
            (sleep) ->
                timer:sleep(1)
        end,
        emqx_utils_stream:interleave(
            [
                {100, Stream},
                emqx_utils_stream:const(sleep)
            ],
            false
        )
    ),
    %% Receive pending QoS1 publishes from the socket:
    {QoS1Received, _Parser} = drain_qos1_publishes(Socket, Parser2, NQoS1Publishes, 10_000),
    %% Verify ALL QoS1 publishes has successfully reached the socket:
    ?assertEqual(
        [],
        lists:foldl(
            fun({_PacketId, Payload}, Ms) -> lists:keydelete(Payload, #message.payload, Ms) end,
            QoS1Messages,
            QoS1Received
        )
    ),
    %% Verify channel process is alive and well:
    ?assertEqual([ConnPid], emqx_cm:lookup_channels(ClientId)),
    ?assert(is_process_alive(ConnPid)),
    ?assertNotReceive({'DOWN', MRef, process, ConnPid, _}, 0),
    ok = socket_close(Socket).

drain_qos1_publishes(Socket, Parser, N, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    drain_qos1_publishes(Socket, Parser, [], N, Deadline).

drain_qos1_publishes(Socket, Parser0, Acc, N, Deadline) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    maybe
        true ?= N > 0,
        true ?= Left > 0,
        {ok, Data} ?= socket_recv(Socket, 0, min(1000, Left)),
        {Parser, Seen} = parse_incoming_qos1(Socket, Data, Parser0, []),
        ok = lists:foreach(
            fun({PacketId, _}) ->
                case socket_send(Socket, emqx_frame:serialize(?PUBACK_PACKET(PacketId))) of
                    ok ->
                        ok;
                    {error, closed} ->
                        ct:fail(slow_client_socket_closed_while_ack_qos1)
                end
            end,
            Seen
        ),
        drain_qos1_publishes(Socket, Parser, Seen ++ Acc, N - length(Seen), Deadline)
    else
        false ->
            {Acc, Parser0};
        {error, timeout} ->
            drain_qos1_publishes(Socket, Parser0, Acc, Deadline);
        {error, closed} ->
            ct:fail(slow_client_socket_closed)
    end.

parse_incoming_qos1(Socket, Data, Parser0, Acc) ->
    case emqx_frame:parse(Data, Parser0) of
        {?PUBLISH_PACKET(?QOS_1, _Topic, PacketId, Payload), Rest, Parser} ->
            parse_incoming_qos1(Socket, Rest, Parser, [{PacketId, Payload} | Acc]);
        {?PUBLISH_PACKET(?QOS_0, _Topic, _PacketId, _Payload), Rest, Parser} ->
            parse_incoming_qos1(Socket, Rest, Parser, Acc);
        {_Packet, Rest, Parser} ->
            parse_incoming_qos1(Socket, Rest, Parser, Acc);
        {_More, Parser} ->
            {Parser, Acc}
    end.

%% Verify that slow send-congested MQTT client overwhelmed by a stream of QoS1 publishes gets
%% its connection terminated with `send_timeout` reason in configured timeout.
t_congestion_send_timeout(init, Config) ->
    override_conf(
        #{
            [conn_congestion, enable_alarm] => true,
            [conn_congestion, min_alarm_sustain_duration] => 0,
            %% This period drives congestion alarms, decrease to receive alarms sooner:
            [mqtt, stats_emit_interval] => 500,
            %% Congestion is exercised through QoS1 publishing, increase to avoid queueing:
            [mqtt, max_inflight] => 1000
        },
        Config
    ).

t_congestion_send_timeout(Config) ->
    PayloadSize = 12000,
    PublishInterval = 80,
    ConsumeRecvlen = 1000,
    ConsumeInterval = 100,
    Socket = socket_connect(Config, [{buffer, 4096}, {active, false}, binary]),
    %% Send manually constructed CONNECT:
    ok = socket_send(
        Socket,
        emqx_frame:serialize(
            ?CONNECT_PACKET(#mqtt_packet_connect{clientid = <<"t_congestion_send_timeout">>})
        )
    ),
    {ok, Frames1} = socket_recv(Socket, 0, 1000),
    {Pkt1, <<>>, Parser1} = emqx_frame:parse(Frames1, emqx_frame:initial_parse_state()),
    ?assertMatch(?CONNACK_PACKET(0), Pkt1),
    %% Send manually constructed SUBSCRIBE to subscribe to "t":
    Topic = <<"t">>,
    ok = socket_send(
        Socket,
        emqx_frame:serialize(
            ?SUBSCRIBE_PACKET(1, [{Topic, #{rh => 0, rap => 0, nl => 0, qos => 1}}])
        )
    ),
    {ok, Frames2} = socket_recv(Socket, 0, 1000),
    {Pkt2, <<>>, _Parser2} = emqx_frame:parse(Frames2, Parser1),
    ?assertMatch(?SUBACK_PACKET(1, [?QOS_1]), Pkt2),
    %% Subscribe to alarms:
    AlarmTopic = <<"$SYS/brokers/+/alarms/activate">>,
    ok = emqx_broker:subscribe(AlarmTopic),
    %% Start filling up send buffers:
    Publisher = fun Publisher(N) ->
        Payload = binary:copy(<<N:64>>, PayloadSize div 8),
        _ = emqx:publish2(emqx_message:make(<<"publisher">>, ?QOS_1, Topic, Payload)),
        ok = timer:sleep(PublishInterval),
        Publisher(N + 1)
    end,
    _PublisherPid = spawn_link(fun() -> Publisher(1) end),
    %% Start lagging consumer:
    _ConsumerPid = spawn_link(fun() ->
        loop_slow_consumer(active, Socket, ConsumeRecvlen, ConsumeInterval)
    end),
    %% Congestion alarm should be raised soon:
    {deliver, _, AlarmMsg} = ?assertReceive({deliver, AlarmTopic, _AlarmMsg}, 10_000),
    #{
        <<"name">> := <<"conn_congestion/t_congestion_send_timeout/undefined">>,
        <<"details">> := AlarmDetails
    } = emqx_utils_json:decode(emqx_message:payload(AlarmMsg)),
    %% Connection should be closed once send timeout passes.
    ConnPid = list_to_pid(binary_to_list(maps:get(<<"pid">>, AlarmDetails))),
    MRef = erlang:monitor(process, ConnPid),
    ?assertReceive({'DOWN', MRef, process, ConnPid, {shutdown, send_timeout}}, 10_000),
    ok = socket_close(Socket).

%% Verify that slow send-congested MQTT client survives a stream of QoS0-only publishes,
%% the connection stays up and no `send_timeout` socket errors are observed.
%% Expectations:
%% 1. Connection observes socket congestion.
%% 2. Connection is never closed abnormally.
%% 3. Under congestion, QoS0 messages enter mqueue and get dropped once mqueue is full.
t_congestion_qos0_no_send_timeout(init, Config) ->
    override_conf(
        #{
            [conn_congestion, enable_alarm] => true,
            [conn_congestion, min_alarm_sustain_duration] => 0,
            %% This period drives congestion alarms, decrease to receive alarms sooner:
            [mqtt, stats_emit_interval] => 500,
            %% Once the connection is marked congested, QoS0 must not keep pushing
            %% the transport toward send_timeout through the session queue.
            %% Keep the mqueue severely constrained to make sure connection survives
            %% full mqueue flush each time it's considered decongested. In a better
            %% world, connection would have adaptive flow control for such situations.
            [mqtt, max_mqueue_len] => 20
        },
        Config
    ).

t_congestion_qos0_no_send_timeout(Config) ->
    %% Configure a mismatch between publishing pace and subscriber capacity:
    %% These are chosen to work similarly for all 3 listener types: `gen_tcp`,
    %% `socket` and `ssl`.
    PayloadSize = 5000,
    PublishInterval = 50,
    ConsumeRecvlen = 2000,
    ConsumeInterval = 60,
    %% Record dropped QoS0 count before the storm:
    DroppedBefore = emqx_metrics:val_global('delivery.dropped.queue_full'),
    ClientId = <<"t_congestion_qos0_no_send_timeout">>,
    Socket = socket_connect(Config, [{buffer, 4096}, {active, false}, binary]),
    %% Send manually constructed CONNECT:
    ok = socket_send(
        Socket,
        emqx_frame:serialize(
            ?CONNECT_PACKET(#mqtt_packet_connect{clientid = ClientId})
        )
    ),
    {ok, Frames1} = socket_recv(Socket, 0, 1000),
    {Pkt1, <<>>, Parser1} = emqx_frame:parse(Frames1, emqx_frame:initial_parse_state()),
    ?assertMatch(?CONNACK_PACKET(0), Pkt1),
    %% Send manually constructed SUBSCRIBE to subscribe to "t" at QoS0:
    Topic = <<"t">>,
    ok = socket_send(
        Socket,
        emqx_frame:serialize(
            ?SUBSCRIBE_PACKET(1, [{Topic, #{rh => 0, rap => 0, nl => 0, qos => ?QOS_0}}])
        )
    ),
    {ok, Frames2} = socket_recv(Socket, 0, 1000),
    {Pkt2, <<>>, _Parser2} = emqx_frame:parse(Frames2, Parser1),
    ?assertMatch(?SUBACK_PACKET(1, [?QOS_0]), Pkt2),
    %% Subscribe to alarms:
    AlarmTopic = <<"$SYS/brokers/+/alarms/activate">>,
    ok = emqx_broker:subscribe(AlarmTopic),
    %% Start filling up send buffers with QoS0 publishes:
    Publisher = fun Publisher(N) ->
        Payload = binary:copy(<<N:64>>, PayloadSize div 8),
        _ = emqx:publish2(emqx_message:make(<<"publisher">>, ?QOS_0, Topic, Payload)),
        ok = timer:sleep(PublishInterval),
        Publisher(N + 1)
    end,
    _PublisherPid = spawn_link(fun() -> Publisher(1) end),
    %% Start lagging consumer:
    ConsumerPid = spawn_link(fun() ->
        loop_slow_consumer(active, Socket, ConsumeRecvlen, ConsumeInterval)
    end),
    %% Congestion alarm should be raised soon by QoS0 traffic:
    {deliver, _, AlarmMsg} = ?assertReceive({deliver, AlarmTopic, _AlarmMsg}, 10_000),
    #{
        <<"name">> := <<"conn_congestion/t_congestion_qos0_no_send_timeout/undefined">>,
        <<"details">> := AlarmDetails
    } = emqx_utils_json:decode(emqx_message:payload(AlarmMsg)),
    ConnPid = list_to_pid(binary_to_list(maps:get(<<"pid">>, AlarmDetails))),
    MRef = erlang:monitor(process, ConnPid),
    %% Wait 3 times listener send timeout:
    %% QoS0 congestion must not cause the connection to close with `send_timeout`.
    ?assertNotReceive({'DOWN', MRef, process, ConnPid, {shutdown, _}}, 7_500),
    %% Verify that some QoS0 messages were actually dropped due to congestion:
    ?assertMatch(
        Dropped when Dropped > DroppedBefore,
        emqx_metrics:val_global('delivery.dropped.queue_full')
    ),
    ?assertMatch(
        SS when SS == idle; SS == running; SS == congested,
        emqx_cth_broker:connection_info(sockstate, ClientId)
    ),
    true = unlink(ConsumerPid),
    exit(ConsumerPid, shutdown),
    ok = socket_close(Socket).

%% Verify that slow send-congested MQTT client overwhelmed by a stream of QoS1 publishes raises
%% an alarm, and this alarm deactivates once congestion is relieved.
t_congestion_decongested(init, Config) ->
    override_conf(
        #{
            [conn_congestion, enable_alarm] => true,
            [conn_congestion, min_alarm_sustain_duration] => 0,
            %% This period drives congestion alarms, decrease to receive alarms sooner:
            [mqtt, stats_emit_interval] => 500,
            %% Congestion is exercised through QoS1 publishing, increase to avoid queueing:
            [mqtt, max_inflight] => 1000
        },
        Config
    ).

t_congestion_decongested(Config) ->
    PayloadSize = 12000,
    PublishInterval = 80,
    Socket = socket_connect(Config, [{buffer, 4096}, {active, false}, binary]),
    %% Send manually constructed CONNECT:
    ok = socket_send(
        Socket,
        emqx_frame:serialize(
            ?CONNECT_PACKET(#mqtt_packet_connect{clientid = <<"t_congestion_decongested">>})
        )
    ),
    {ok, Frames1} = socket_recv(Socket, 0, 1000),
    {Pkt1, <<>>, Parser1} = emqx_frame:parse(Frames1, emqx_frame:initial_parse_state()),
    ?assertMatch(?CONNACK_PACKET(0), Pkt1),
    %% Send manually constructed SUBSCRIBE to subscribe to "t":
    Topic = <<"t">>,
    ok = socket_send(
        Socket,
        emqx_frame:serialize(
            ?SUBSCRIBE_PACKET(1, [{Topic, #{rh => 0, rap => 0, nl => 0, qos => 1}}])
        )
    ),
    {ok, Frames2} = socket_recv(Socket, 0, 1000),
    {Pkt2, <<>>, _Parser2} = emqx_frame:parse(Frames2, Parser1),
    ?assertMatch(?SUBACK_PACKET(1, [?QOS_1]), Pkt2),
    %% Subscribe to alarms:
    ok = emqx_broker:subscribe(<<"$SYS/brokers/+/alarms/activate">>),
    ok = emqx_broker:subscribe(<<"$SYS/brokers/+/alarms/deactivate">>),
    %% Start filling up send buffers:
    Publisher = fun Publisher(N) ->
        Payload = binary:copy(<<N:64>>, PayloadSize div 8),
        _ = emqx:publish2(emqx_message:make(<<"publisher">>, ?QOS_1, Topic, Payload)),
        ok = timer:sleep(PublishInterval),
        Publisher(N + 1)
    end,
    PublisherPid = spawn_link(fun() -> Publisher(1) end),
    %% Start consumer, initially paused:
    ConsumerPid = spawn_link(fun() -> loop_slow_consumer(paused, Socket, 0, 0) end),
    %% Congestion alarm should be raised soon:
    {deliver, _, AlarmActivated} =
        ?assertReceive({deliver, <<"$SYS/brokers/+/alarms/activate">>, _}, 10_000),
    ?assertMatch(
        #{<<"name">> := <<"conn_congestion/t_congestion_decongested/undefined">>},
        emqx_utils_json:decode(emqx_message:payload(AlarmActivated))
    ),
    %% Activate consumer, congestion should resolve soon:
    ConsumerPid ! activate,
    {deliver, _, AlarmDeactivated} =
        ?assertReceive({deliver, <<"$SYS/brokers/+/alarms/deactivate">>, _}, 10_000),
    ?assertMatch(
        #{<<"name">> := <<"conn_congestion/t_congestion_decongested/undefined">>},
        emqx_utils_json:decode(emqx_message:payload(AlarmDeactivated))
    ),
    %% Connection should be alive and well:
    ?assertMatch(
        SS when SS == idle; SS == running,
        emqx_cth_broker:connection_info(sockstate, <<"t_congestion_decongested">>)
    ),
    %% Cleanup:
    true = unlink(PublisherPid),
    true = unlink(ConsumerPid),
    exit(PublisherPid, shutdown),
    exit(ConsumerPid, shutdown),
    ok = socket_close(Socket).

loop_slow_consumer(paused, Socket, Recvlen, Interval) ->
    receive
        activate ->
            loop_slow_consumer(active, Socket, Recvlen, Interval)
    after 10_000 ->
        exit(activate_timeout)
    end;
loop_slow_consumer(active, Socket, Recvlen, Interval) ->
    case socket_recv(Socket, Recvlen, 1000) of
        {ok, _Bytes} ->
            ok = timer:sleep(Interval),
            loop_slow_consumer(active, Socket, Recvlen, Interval);
        {error, timeout} ->
            loop_slow_consumer(active, Socket, Recvlen, Interval);
        {error, closed} ->
            closed
    end.

-doc """
A CONNECT larger than `mqtt.max_connect_packet_size` is refused and the
connection is closed, without a CONNACK.
""".
t_connect_packet_too_large(Config) ->
    Limit = emqx_config:get_zone_conf(default, [mqtt, max_connect_packet_size]),
    Socket = socket_connect(Config, [{active, true}, binary]),
    ok = socket_send(Socket, oversized_connect(Limit)),
    ?assertEqual(ok, wait_socket_closed(Socket)).

-doc """
A CONNECT carrying more user properties than
`mqtt.max_connect_user_properties` is refused and the connection is closed.
""".
t_connect_too_many_user_properties(Config) ->
    Limit = emqx_config:get_zone_conf(default, [mqtt, max_connect_user_properties]),
    Socket = socket_connect(Config, [{active, true}, binary]),
    ok = socket_send(Socket, connect_with_user_properties(Limit + 1)),
    ?assertEqual(ok, wait_socket_closed(Socket)).

%% A well-formed MQTT v5 CONNECT whose size exceeds `Limit`, padded with user
%% properties. Sent in full so that the whole-frame transport also sees it.
oversized_connect(Limit) ->
    connect_with_user_properties((Limit div 8) + 1).

connect_with_user_properties(N) ->
    Props = iolist_to_binary([
        begin
            V = integer_to_binary(I),
            <<16#26, 0:16, (byte_size(V)):16, V/binary>>
        end
     || I <- lists:seq(1, N)
    ]),
    PropsSection = <<(encode_vbi(byte_size(Props)))/binary, Props/binary>>,
    VarHeader = <<4:16, "MQTT", 5:8, 2:8, 60:16, PropsSection/binary>>,
    Body = <<VarHeader/binary, 0:16>>,
    <<16#10, (encode_vbi(byte_size(Body)))/binary, Body/binary>>.

t_first_packet_not_connect(Config) ->
    Socket = socket_connect(Config, [{active, true}, binary]),
    %% Use a complete non-CONNECT MQTT packet to avoid packet=mqtt transport
    %% buffering an incomplete frame forever.
    ok = socket_send(Socket, <<?PINGREQ:4, 0:1, 0:2, 0:1, 0>>),
    receive
        {tcp_closed, RawSocket} when RawSocket =:= element(2, Socket) -> ok;
        {ssl_closed, RawSocket} when RawSocket =:= element(2, Socket) -> ok
    after 5000 ->
        ct:fail("Expected socket to be closed")
    end.

-doc """
An oversized CONNECT shuts the connection down under its own counter, so an
operator can tell a client hitting `mqtt.max_connect_packet_size` from a client
sending garbage.
""".
t_shutdown_count_connect_packet_too_large(Config) ->
    Limit = emqx_config:get_zone_conf(default, [mqtt, max_connect_packet_size]),
    Socket = socket_connect(Config, [{active, true}, binary]),
    %% No parser trace to assert on here: with `parse_unit = frame' the
    %% transport refuses the frame before the parser sees it.
    {ExitReason, _Reports} = assert_shutdown_counted(
        Config, Socket, oversized_connect(Limit), connect_packet_too_large
    ),
    ?assertMatch({shutdown, #{cause := connect_packet_too_large, limit := Limit}}, ExitReason).

-doc """
A CONNECT with too many user properties shuts the connection down under its own
counter.
""".
t_shutdown_count_too_many_user_properties(Config) ->
    %% A small limit keeps the rejected CONNECT short enough for the parse error
    %% report to carry all of its bytes, whatever the default limit is.
    Limit = 2,
    Default = emqx_config:get_zone_conf(default, [mqtt, max_connect_user_properties]),
    emqx_config:put_zone_conf(default, [mqtt, max_connect_user_properties], Limit),
    try
        Socket = socket_connect(Config, [{active, true}, binary]),
        ExitReason = assert_frame_error_shutdown(
            Config, Socket, connect_with_user_properties(Limit + 1), too_many_user_properties
        ),
        ?assertMatch(
            {shutdown, #{cause := too_many_user_properties, limit := Limit}}, ExitReason
        )
    after
        emqx_config:put_zone_conf(default, [mqtt, max_connect_user_properties], Default)
    end.

-doc """
A non-MQTT first packet shuts the connection down under the fixed
`invalid_connect_packet` counter, rather than being reported as an unidentified
shutdown at error level. The cause stays in the shutdown reason.
""".
t_frame_error_shutdown_count_idle(Config) ->
    Socket = socket_connect(Config, [{active, true}, binary]),
    %% CONNECT header, but the protocol name is not 'MQTT' nor 'MQIsdp'.
    Malformed = <<16#10, 12, 0, 6, "test/1", 4, 2, 0, 60>>,
    ExitReason = assert_frame_error_shutdown(Config, Socket, Malformed, invalid_connect_packet),
    ?assertMatch(
        {shutdown, #{cause := invalid_proto_name, received := <<"test/1">>}}, ExitReason
    ).

-doc """
A malformed packet from an already connected client shuts the connection down
under the fixed `frame_error` counter, rather than being reported as an
unidentified shutdown at error level.
""".
t_frame_error_shutdown_count_connected(Config) ->
    Socket = socket_connect(Config, [{active, true}, binary]),
    ConnPacket = ?CONNECT_PACKET(#mqtt_packet_connect{
        proto_ver = ?MQTT_PROTO_V5,
        clientid = atom_to_binary(?FUNCTION_NAME)
    }),
    ok = socket_send(Socket, emqx_frame:serialize(ConnPacket)),
    receive
        {tcp, _, <<32, _/binary>>} -> ok;
        {ssl, _, <<32, _/binary>>} -> ok
    after 5000 -> ct:fail({connack_not_received, process_info(self(), messages)})
    end,
    %% SUBSCRIBE carrying an unknown MQTT v5 property code (16#2B).
    Malformed = <<16#82, 9, 0, 1, 2, 16#2B, 0, 0, 1, $t, 0>>,
    ExitReason = assert_frame_error_shutdown(Config, Socket, Malformed, frame_error),
    ?assertEqual({shutdown, frame_error}, ExitReason).

-doc """
Frame parse errors reported as a map share the `frame_error` counter, so the
detail they carry cannot mint counter names. Errors reported as a bare atom come
from a fixed set and keep their own counter.
""".
t_frame_error_shutdown_count_is_bounded(Config) ->
    MapCauses = [
        %% #{cause => invalid_property_code, ...}
        <<16#82, 9, 0, 1, 2, 16#2B, 0, 0, 1, $t, 0>>,
        %% #{cause => invalid_proto_name, ...}, as reported in #17903
        <<16#10, 12, 0, 6, "test/1", 4, 2, 0, 60>>
    ],
    %% bad_subqos, a bare atom
    AtomCause = <<16#82, 7, 0, 1, 0, 0, 1, $t, 3>>,
    GroupedBefore = shutdown_count(Config, frame_error),
    NamedBefore = shutdown_count(Config, bad_subqos),
    lists:foreach(
        fun(Malformed) -> send_malformed_when_connected(Config, Malformed) end,
        [AtomCause | MapCauses]
    ),
    %% Every map cause lands on the one counter ...
    ?WAIT(
        ?assertEqual(GroupedBefore + length(MapCauses), shutdown_count(Config, frame_error)),
        5
    ),
    ?assertEqual(
        [],
        [
            K
         || K <- shutdown_count_keys(Config),
            lists:member(K, [invalid_property_code, invalid_proto_name])
        ]
    ),
    %% ... while an atom cause keeps its own.
    ?WAIT(?assertEqual(NamedBefore + 1, shutdown_count(Config, bad_subqos)), 5).

t_oom_shutdown_count(init, Config0) ->
    ForceShutdown = emqx_config:get([force_shutdown]),
    Config1 = override_conf(
        [force_shutdown], ForceShutdown#{enable => true, max_mailbox_size => 10}, Config0
    ),
    %% Run the OOM check after each packet sent to the client.
    Config = override_listener_conf(default, [tcp_options, active_n], 1, Config1),
    ok = refresh_conn_conf(),
    [{refresh_conn_conf, true} | Config].

-doc """
A connection force-shut down on mailbox overflow is counted under the
`mailbox_overflow` listener shutdown counter, which esockd keeps only for its
info-level branch. EMQX still logs the shutdown at error level.
""".
t_oom_shutdown_count(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Socket = socket_connect(Config, [{active, true}, binary]),
    ConnPacket = ?CONNECT_PACKET(#mqtt_packet_connect{
        proto_ver = ?MQTT_PROTO_V5,
        clientid = ClientId
    }),
    ok = socket_send(Socket, emqx_frame:serialize(ConnPacket)),
    receive
        {tcp, _, <<32, _/binary>>} -> ok;
        {ssl, _, <<32, _/binary>>} -> ok
    after 5000 -> ct:fail({connack_not_received, process_info(self(), messages)})
    end,
    [ConnPid] = emqx_cm:lookup_channels(ClientId),
    CountBefore = shutdown_count(Config, mailbox_overflow),
    MRef = erlang:monitor(process, ConnPid),
    Reports = emqx_cth_log_capture:capture(error, fun() ->
        %% The PINGREQ reaches the mailbox first, and its PINGRESP triggers
        %% the OOM check while the filler messages are still queued.
        ok = sys:suspend(ConnPid),
        ok = socket_send(Socket, emqx_frame:serialize(?PACKET(?PINGREQ))),
        ?retry(
            100,
            50,
            ?assertMatch(
                {message_queue_len, N} when N > 0, process_info(ConnPid, message_queue_len)
            )
        ),
        [ConnPid ! {oom_filler, I} || I <- lists:seq(1, 20)],
        ok = sys:resume(ConnPid),
        receive
            {'DOWN', MRef, process, ConnPid, ExitReason} ->
                %% The connection destructures the detail map and exits with
                %% the reason only.
                ?assertMatch({shutdown, mailbox_overflow}, ExitReason)
        after 5000 -> ct:fail(connection_not_shutdown)
        end
    end),
    ?assertMatch(
        [_ | _],
        [R || #{msg := connection_shutdown_due_to_oom} = R <- Reports]
    ),
    %% esockd counts the shutdown only on its info-level branch, so the counter
    %% moving also proves esockd emitted no error-level crash report.
    ?WAIT(?assertEqual(CountBefore + 1, shutdown_count(Config, mailbox_overflow)), 5),
    socket_close(Socket).

%% Rebuild the shared connection settings from the current config, so new
%% connections use the overridden zone and listener settings.
refresh_conn_conf() ->
    emqx_connection_conf:post_zone_config_update(#{}, emqx_config:get([zones])).

-doc """
A socket error that is neither an atom nor a TLS alert shuts the connection down
under the fixed `sock_error` counter, rather than being reported as an
unidentified shutdown at error level. Garbage sent to a proxy protocol listener
produces such an error, and the bytes stay in the shutdown reason only.
""".
t_sock_error_shutdown_count_fallback(Config) ->
    Type = ?config(listener_type, Config),
    Name = ?FUNCTION_NAME,
    Port = emqx_common_test_helpers:select_free_port(tcp),
    RawConf = maps:merge(
        emqx:get_raw_config([listeners, Type, default]),
        #{
            <<"bind">> => iolist_to_binary(["127.0.0.1:", integer_to_list(Port)]),
            <<"proxy_protocol">> => true
        }
    ),
    {ok, _} = emqx:update_config([listeners, Type, Name], {create, RawConf}),
    try
        Id = emqx_listeners:listener_id(Type, Name),
        Bind = emqx_config:get([listeners, Type, Name, bind]),
        Counts = fun() -> emqx_listeners:shutdown_count(Id, Bind) end,
        {Reports, {ok, #{reason := Logged}}} = capture_supervisor_reports(fun() ->
            {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}]),
            ok = gen_tcp:send(Sock, <<"GET / HTTP/1.1\r\n\r\n">>),
            ?block_until(#{?snk_kind := esockd_connection_sup_report}, 5000)
        end),
        ?assertMatch(#{reason := {invalid_proxy_info, _}}, Logged),
        ?assertMatch([{notice, _}], Reports),
        ?WAIT(?assertEqual([{sock_error, 1}], Counts()), 5)
    after
        {ok, _} = emqx:update_config([listeners, Type, Name], ?TOMBSTONE_CONFIG_CHANGE_REQ)
    end.

-doc """
A TLS alert that the client sends after the handshake shuts the connection down
under a listener counter named by the alert kind. esockd logs it at notice
level, and no error-level supervisor report is emitted.
""".
t_tls_alert_shutdown_count_client_alert(Config) ->
    %% Warning-level `user_canceled' (90): the most frequent alert on public
    %% brokers. The client sends it before any MQTT packet.
    SslSocket = tls_connect_ready(Config),
    assert_tls_alert_shutdown(Config, user_canceled, fun() ->
        send_tls_alert(SslSocket, ?TLS_ALERT_WARNING, 90)
    end).

-doc """
A TLS alert that the broker generates, here `bad_record_mac` for a record that
fails to decrypt, shuts an MQTT-connected client down under a listener counter
named by the alert kind, with no error-level supervisor report.
""".
t_tls_alert_shutdown_count_server_alert(Config) ->
    {Tcp, SslSocket} = tls_connect_over_tcp(),
    ConnPacket = ?CONNECT_PACKET(#mqtt_packet_connect{
        proto_ver = ?MQTT_PROTO_V5,
        clientid = atom_to_binary(?FUNCTION_NAME)
    }),
    ok = ssl:send(SslSocket, emqx_frame:serialize(ConnPacket)),
    receive
        {ssl, _, <<32, _/binary>>} -> ok
    after 5000 -> ct:fail({connack_not_received, process_info(self(), messages)})
    end,
    assert_tls_alert_shutdown(Config, bad_record_mac, fun() ->
        %% An application data record of random bytes, written under the TLS
        %% layer, fails to decrypt on the broker.
        ok = gen_tcp:send(Tcp, <<23, 3, 3, 0, 32, (crypto:strong_rand_bytes(32))/binary>>)
    end).

-doc """
Alert codes that the TLS stack does not know share the
`'unsupported/unknown_alert'` counter, so a peer cannot mint counter names by
sending made-up codes.
""".
t_tls_alert_shutdown_count_is_bounded(Config) ->
    Key = 'unsupported/unknown_alert',
    KeysBefore = shutdown_count_keys(Config),
    CountBefore = shutdown_count(Config, Key),
    UnknownCodes = [200, 201],
    lists:foreach(
        fun(Code) ->
            SslSocket = tls_connect_ready(Config),
            ok = send_tls_alert(SslSocket, ?TLS_ALERT_FATAL, Code)
        end,
        UnknownCodes
    ),
    ?WAIT(?assertEqual(CountBefore + length(UnknownCodes), shutdown_count(Config, Key)), 5),
    ?assertEqual([], shutdown_count_keys(Config) -- [Key | KeysBefore]).

%% Connect over TLS and return the client socket once the connection process
%% has finished its init and runs its receive loop.
tls_connect_ready(Config) ->
    {{ssl, SslSocket}, {ok, #{?snk_meta := #{pid := CPid}}}} = ?wait_async_action(
        socket_connect(Config, [{active, true}, binary]),
        #{?snk_kind := connection_started}
    ),
    _ = sys:get_state(CPid),
    SslSocket.

%% Run `Fun' that causes one connection to close on a TLS alert of `Kind', and
%% assert that esockd counts it under `Kind' and reports it at notice level only.
assert_tls_alert_shutdown(Config, Kind, Fun) ->
    CountBefore = shutdown_count(Config, Kind),
    {Reports, {ok, #{reason := Logged}}} = capture_supervisor_reports(fun() ->
        ok = Fun(),
        ?block_until(#{?snk_kind := esockd_connection_sup_report}, 5000)
    end),
    ?assertMatch(#{reason := {tls_alert, {Kind, _}}}, Logged),
    %% esockd's info branch goes through `error_logger:info_report/2', which
    %% logs at notice level.
    ?assertMatch([{notice, _}], Reports),
    ?WAIT(?assertEqual(CountBefore + 1, shutdown_count(Config, Kind)), 5).

%% Run `Fun' while capturing the supervisor reports of `esockd_connection_sup'.
%% Each report is also emitted as a snabbkaffe event, so `Fun' can wait for it.
%% Returns `{[{Level, Reason}], Result}'.
capture_supervisor_reports(Fun) ->
    Self = self(),
    HandlerId = ?FUNCTION_NAME,
    ok = logger:add_handler(HandlerId, ?MODULE, #{
        level => notice,
        config => #{test_pid => Self},
        filter_default => log,
        filters => []
    }),
    PrevLevel = emqx_logger:get_primary_log_level(),
    ok = emqx_logger:set_primary_log_level(notice),
    try
        Result = Fun(),
        {collect_supervisor_reports([]), Result}
    after
        ok = emqx_logger:set_primary_log_level(PrevLevel),
        ok = logger:remove_handler(HandlerId)
    end.

%% logger handler callback for `capture_supervisor_reports/1'.
log(
    #{level := Level, msg := {report, #{label := {error_logger, _}, report := Report}}},
    #{config := #{test_pid := Pid}}
) when is_list(Report) ->
    case proplists:get_value(supervisor, Report) of
        {esockd_connection_sup, _} ->
            Reason = proplists:get_value(reason, Report),
            Pid ! {?MODULE, supervisor_report, Level, Reason},
            ?tp(esockd_connection_sup_report, #{level => Level, reason => Reason});
        _ ->
            ok
    end;
log(_Event, _Config) ->
    ok.

collect_supervisor_reports(Acc) ->
    receive
        {?MODULE, supervisor_report, Level, Reason} ->
            collect_supervisor_reports([{Level, Reason} | Acc])
    after 200 -> lists:reverse(Acc)
    end.

%% Connect TLS over a TCP socket that the test keeps, so it can write bytes
%% under the TLS layer.
tls_connect_over_tcp() ->
    {ok, Tcp} = gen_tcp:connect({127, 0, 0, 1}, listener_port(ssl), [binary, {active, false}]),
    {ok, SslSocket} = ssl:connect(
        Tcp, emqx_common_test_helpers:client_mtls() ++ [{active, true}, binary], 5000
    ),
    {Tcp, SslSocket}.

%% Send a TLS alert through the record layer of an established connection, so
%% the broker receives it encrypted, after the handshake. `ssl' has no API for
%% this. `#sslsocket.payload_sender' is element 4, and the alert record is
%% `#alert{level, description, where, role, reason}'.
send_tls_alert(SslSocket, Level, Description) ->
    Sender = element(4, SslSocket),
    tls_sender:send_alert(Sender, {alert, Level, Description, undefined, undefined, undefined}).

send_malformed_when_connected(Config, Malformed) ->
    Socket = socket_connect(Config, [{active, true}, binary]),
    %% Each connection needs its own clientid: reusing one would trip the
    %% clientid registration throttle and let a takeover, rather than the frame
    %% error, decide the exit reason.
    ClientId = iolist_to_binary([
        "send_malformed_when_connected-",
        integer_to_binary(erlang:unique_integer([positive]))
    ]),
    ConnPacket = ?CONNECT_PACKET(#mqtt_packet_connect{
        proto_ver = ?MQTT_PROTO_V5,
        clientid = ClientId
    }),
    ok = socket_send(Socket, emqx_frame:serialize(ConnPacket)),
    receive
        {tcp, _, <<32, _/binary>>} -> ok;
        {ssl, _, <<32, _/binary>>} -> ok
    after 5000 -> ct:fail({connack_not_received, process_info(self(), messages)})
    end,
    ok = socket_send(Socket, Malformed),
    {ok, _} = ?block_until(#{?snk_kind := terminate}, 5000).

%% Send `Malformed' and assert the connection exits with a reason the connection
%% supervisor attributes to `Cause'. Returns the exit reason.
assert_frame_error_shutdown(Config, Socket, Malformed, Cause) ->
    {ExitReason, Reports} = assert_shutdown_counted(Config, Socket, Malformed, Cause),
    %% The shutdown counter only names a kind, so the specific cause and the
    %% offending bytes must stay reachable through `emqx_trace'.
    ?assertMatch(
        [#{reason := #{cause := _}, input_bytes := Malformed, at_state := _} | _],
        [R1 || #{msg := "frame_parse_error"} = R1 <- Reports]
    ),
    ExitReason.

%% Send `Malformed', wait for the connection to terminate, and assert the
%% shutdown was attributed to `Cause' and counted. Returns the exit reason and
%% the captured log reports.
assert_shutdown_counted(Config, Socket, Malformed, Cause) ->
    CountBefore = shutdown_count(Config, Cause),
    Self = self(),
    Reports = emqx_cth_log_capture:capture(debug, fun() ->
        ok = socket_send(Socket, Malformed),
        {ok, #{reason := R}} = ?block_until(#{?snk_kind := terminate}, 5000),
        Self ! {exit_reason, R}
    end),
    ExitReason =
        receive
            {exit_reason, R0} -> R0
        after 0 -> ct:fail(no_terminate_event)
        end,
    %% esockd attributes a shutdown to a cause when the reason is either a plain
    %% atom or a map tagged with `shutdown_count'; anything else is reported as
    %% an unidentified shutdown at error level and left uncounted.
    case ExitReason of
        {shutdown, Cause} -> ok;
        {shutdown, #{shutdown_count := Cause}} -> ok;
        Other -> ct:fail({unattributable_shutdown_reason, Other})
    end,
    %% Counter only moves on the info-level branch, so this also proves no
    %% error-level supervisor report was emitted.
    ?WAIT(?assertEqual(CountBefore + 1, shutdown_count(Config, Cause)), 5),
    {ExitReason, Reports}.

shutdown_count(Config, Cause) ->
    proplists:get_value(Cause, shutdown_counts(Config), 0).

shutdown_count_keys(Config) ->
    lists:sort(proplists:get_keys(shutdown_counts(Config))).

shutdown_counts(Config) ->
    emqx_listeners:shutdown_count(listener_id(Config), listener_bind(Config)).

t_sock_closed_incomplete_qos2_transmission(_) ->
    Topic = <<"t">>,
    SubscriberId = <<"s">>,
    PublisherId = <<"p">>,
    PacketId = 1,
    Payload = <<"payload">>,
    PublishPkt = ?PUBLISH_PACKET(?QOS_2, Topic, PacketId, Payload),
    Publish = emqx_frame:serialize(PublishPkt),
    IncompletePublish = binary:part(iolist_to_binary(Publish), 0, iolist_size(Publish) - 1),
    %% Connect the subscriber "s", subscribe to topic "t" with QoS2:
    {ok, Subscriber} = emqtt:start_link([{clientid, SubscriberId}]),
    {ok, _} = emqtt:connect(Subscriber),
    {ok, _, [?QOS_2]} = emqtt:subscribe(Subscriber, Topic, ?QOS_2),
    %% Connect the publisher "p":
    ConnPkt = ?CONNECT_PACKET(#mqtt_packet_connect{clean_start = false, clientid = PublisherId}),
    Connect = emqx_frame:serialize(ConnPkt),
    {ok, Socket1} = gen_tcp:connect({127, 0, 0, 1}, 1883, [{active, false}, binary]),
    ok = gen_tcp:send(Socket1, Connect),
    %% Send incomplete QoS2 publish and close the connection abruptly:
    ok = gen_tcp:send(Socket1, IncompletePublish),
    ok = timer:sleep(1000),
    ok = gen_tcp:close(Socket1),
    ?retry(100, 20, begin
        [ChanPid] = emqx_cm:lookup_channels(PublisherId),
        false = emqx_cm:is_channel_connected(ChanPid)
    end),
    %% Prepare a duplicate publish:
    #mqtt_packet{header = PublishHd} = PublishPkt,
    DupPublishPkt = PublishPkt#mqtt_packet{header = PublishHd#mqtt_packet_header{dup = true}},
    DupPublish = emqx_frame:serialize(DupPublishPkt),
    %% Connect the publisher "p" and resend the complete publish with DUP flag:
    {ok, Socket2} = gen_tcp:connect({127, 0, 0, 1}, 1883, [{active, false}, binary]),
    ok = gen_tcp:send(Socket2, Connect),
    ok = gen_tcp:send(Socket2, DupPublish),
    %% Subscriber should receive the publish:
    ?assertReceive(
        {publish, #{
            client_pid := Subscriber,
            topic := Topic,
            qos := ?QOS_2,
            dup := false,
            payload := Payload
        }},
        3000
    ),
    %% Cleanup:
    ok = gen_tcp:close(Socket2),
    ok = emqx_cm:discard_session(PublisherId),
    ok = emqtt:stop(Subscriber).

-doc """
The configured user-property limit is applied to new TCP, TLS, and WebSocket
connections. CONNECT and will property blocks are counted separately. The
rejection is counted on the listener.
""".
t_connect_user_property_limit(_) ->
    OldLimit = emqx_config:get_zone_conf(default, [mqtt, max_connect_user_properties]),
    Limit = 2,
    try
        emqx_config:put_zone_conf(default, [mqtt, max_connect_user_properties], Limit),
        %% The cause has its own shutdown counter, so an operator can tell
        %% clients that hit a configured limit from clients that send garbage
        %% (see `emqx_channel:frame_error_kind/2').
        CountBefore = listener_shutdown_count(too_many_user_properties),
        lists:foreach(
            fun(Transport) ->
                assert_connect_accepted(Transport, Limit, Limit),
                assert_connect_rejected(Transport, Limit + 1, Limit),
                assert_connect_rejected(Transport, Limit, Limit + 1)
            end,
            [tcp, tls, ws]
        ),
        ?WAIT(
            ?assert(listener_shutdown_count(too_many_user_properties) >= CountBefore + 2),
            5
        ),
        emqx_config:put_zone_conf(default, [mqtt, max_connect_user_properties], infinity),
        assert_connect_accepted(tcp, 20, 20)
    after
        emqx_config:put_zone_conf(default, [mqtt, max_connect_user_properties], OldLimit)
    end.

-doc """
A CONNECT larger than 64 KB with only one user property remains accepted under
the existing `mqtt.max_packet_size` setting.
""".
t_large_connect_with_few_user_properties(_) ->
    Credential = binary:copy(<<"x">>, 40_000),
    Opts = [
        {proto_ver, v5},
        {properties, #{'User-Property' => [{<<"k">>, <<"v">>}]}},
        {username, Credential},
        {password, Credential}
    ],
    {ok, Client} = emqtt:start_link(Opts),
    try
        ?assertMatch({ok, _}, emqtt:connect(Client)),
        ok = emqtt:disconnect(Client)
    after
        catch emqtt:stop(Client)
    end.

-doc """
DISCONNECT and CONNECT in one TCP send. The broker drops the CONNECT. The
channel does not take over its own session, and the next connection finds
the session.
""".
t_connect_after_disconnect_keeps_session(_) ->
    ClientId = <<"t_connect_after_disconnect_keeps_session">>,
    ?check_trace(
        begin
            disconnect_then_connect_in_one_send(ClientId),
            Sock = raw_connect_v4(ClientId, _CleanStart = false),
            %% Session present
            ?assertEqual(<<32, 2, 1, 0>>, recv_raw_connack(Sock)),
            ok = gen_tcp:close(Sock)
        end,
        fun(Trace) ->
            ?assertEqual([], ?of_kind("session_stepdown_request_exception", Trace))
        end
    ),
    ok = emqx_cm:kick_session(ClientId).

-doc """
DISCONNECT and CONNECT in one TCP send. A next connection with the same
client ID and Clean Session = true is accepted.
""".
t_connect_after_disconnect_then_clean_start(_) ->
    ClientId = <<"t_connect_after_disconnect_then_clean_start">>,
    ?check_trace(
        begin
            disconnect_then_connect_in_one_send(ClientId),
            Sock = raw_connect_v4(ClientId, _CleanStart = true),
            ?assertEqual(<<32, 2, 0, 0>>, recv_raw_connack(Sock)),
            ok = gen_tcp:close(Sock)
        end,
        fun(Trace) ->
            ?assertEqual([], ?of_kind("session_stepdown_request_exception", Trace))
        end
    ).

-doc """
A DISCONNECT with Clean Session = false keeps the session for the next
connection.
""".
t_disconnect_keeps_session(_) ->
    ClientId = <<"t_disconnect_keeps_session">>,
    Sock0 = raw_connect_v4(ClientId, _CleanStart0 = false),
    ?assertEqual(<<32, 2, 0, 0>>, recv_raw_connack(Sock0)),
    [ChanPid] = emqx_cm:lookup_channels(ClientId),
    ok = gen_tcp:send(Sock0, emqx_frame:serialize(?DISCONNECT_PACKET())),
    ok = recv_raw_closed(Sock0),
    ?assertMatch(#{conn_state := disconnected}, emqx_connection:info(ChanPid)),
    Sock = raw_connect_v4(ClientId, _CleanStart = false),
    ?assertEqual(<<32, 2, 1, 0>>, recv_raw_connack(Sock)),
    ok = gen_tcp:close(Sock),
    ok = emqx_cm:kick_session(ClientId).

-doc """
A PUBLISH larger than `mqtt.max_packet_size` from an MQTT 3.1.1 client with
Clean Session = 0 closes the connection and keeps the session. The next
connection gets Session Present = 1, and a message published to the subscribed
topic is delivered without a new SUBSCRIBE.
""".
t_publish_larger_than_max_packet_size_keeps_session(Config) ->
    {_Limit, MaxSize} = connect_packet_size_limits(),
    ClientId = Topic = atom_to_binary(?FUNCTION_NAME),
    Oversized = emqx_frame:serialize(
        ?PUBLISH_PACKET(?QOS_0, Topic, undefined, binary:copy(<<"x">>, MaxSize + 1))
    ),
    Socket0 = raw_connect(Config),
    ok = raw_send(Socket0, raw_connect_packet_v4(ClientId, _CleanStart0 = false)),
    ?assertMatch([?CONNACK_PACKET(?RC_SUCCESS, 0)], recv_packets(Socket0, 1)),
    ok = raw_send(Socket0, raw_subscribe_frame(Topic)),
    ?assertMatch([?SUBACK_PACKET(1, [?QOS_1])], recv_packets(Socket0, 1)),
    ok = raw_send(Socket0, Oversized),
    ok = wait_socket_closed(Socket0),
    Socket = raw_connect(Config),
    try
        ok = raw_send(Socket, raw_connect_packet_v4(ClientId, _CleanStart = false)),
        ?assertMatch([?CONNACK_PACKET(?RC_SUCCESS, 1)], recv_packets(Socket, 1)),
        _ = emqx_broker:publish(emqx_message:make(<<"publisher">>, ?QOS_1, Topic, <<"hello">>)),
        ?assertMatch(
            [
                #mqtt_packet{
                    variable = #mqtt_packet_publish{topic_name = Topic}, payload = <<"hello">>
                }
            ],
            recv_packets(Socket, 1)
        )
    after
        raw_close(Socket),
        emqx_cm:kick_session(ClientId)
    end.

-doc """
DISCONNECT and the fixed header of a PUBLISH larger than `mqtt.max_packet_size`
in one TCP send. The broker handles the DISCONNECT as a normal disconnect and
does not read the PUBLISH. The next connection with Clean Session = 0 finds the
session.
""".
t_disconnect_then_oversized_publish_keeps_session(_) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Sock0 = raw_connect_v4(ClientId, _CleanStart0 = false),
    ?assertEqual(<<32, 2, 0, 0>>, recv_raw_connack(Sock0)),
    Disconnect = emqx_frame:serialize(?DISCONNECT_PACKET()),
    %% A PUBLISH fixed header that announces a 268435455 byte body.
    Oversized = <<(?PUBLISH bsl 4), 16#FF, 16#FF, 16#FF, 16#7F>>,
    ?assertMatch(
        {_, {ok, #{clientid := ClientId}}},
        ?wait_async_action(
            gen_tcp:send(Sock0, [Disconnect, Oversized]),
            #{?snk_kind := sock_closed_normal, clientid := ClientId},
            5000
        )
    ),
    ok = recv_raw_closed(Sock0),
    Sock = raw_connect_v4(ClientId, _CleanStart = false),
    %% Session present
    ?assertEqual(<<32, 2, 1, 0>>, recv_raw_connack(Sock)),
    ok = gen_tcp:close(Sock),
    ok = emqx_cm:kick_session(ClientId).

disconnect_then_connect_in_one_send(ClientId) ->
    Sock = raw_connect_v4(ClientId, _CleanStart = false),
    ?assertEqual(<<32, 2, 0, 0>>, recv_raw_connack(Sock)),
    [ChanPid] = emqx_cm:lookup_channels(ClientId),
    Disconnect = emqx_frame:serialize(?DISCONNECT_PACKET()),
    Connect = raw_connect_packet_v4(ClientId, false),
    ok = gen_tcp:send(Sock, [Disconnect, Connect]),
    ok = recv_raw_closed(Sock),
    %% The call returns after the channel has handled both packets.
    ?assertMatch(#{conn_state := disconnected}, emqx_connection:info(ChanPid)),
    ?assertEqual([ChanPid], emqx_cm:lookup_channels(ClientId)),
    ok.

raw_connect_v4(ClientId, CleanStart) ->
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, 1883, [{active, true}, binary, {nodelay, true}]),
    ok = gen_tcp:send(Sock, raw_connect_packet_v4(ClientId, CleanStart)),
    Sock.

raw_connect_packet_v4(ClientId, CleanStart) ->
    emqx_frame:serialize(
        ?CONNECT_PACKET(#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V4,
            clean_start = CleanStart,
            clientid = ClientId
        })
    ).

recv_raw_connack(Sock) ->
    receive
        {tcp, Sock, ConnAck} -> ConnAck
    after 3000 -> ct:fail({connack_not_received, process_info(self(), messages)})
    end.

recv_raw_closed(Sock) ->
    receive
        {tcp_closed, Sock} -> ok
    after 3000 -> ct:fail({socket_not_closed, process_info(self(), messages)})
    end.
%%--------------------------------------------------------------------
%% Helper functions
%%--------------------------------------------------------------------

listener_id(Config) when is_list(Config) ->
    emqx_listeners:listener_id(?config(listener_type, Config), default).

listener_bind(Config) ->
    emqx_config:get([listeners, ?config(listener_type, Config), default, bind]).

listener_port(Config) when is_list(Config) -> listener_port(?config(listener_type, Config));
listener_port(tcp) -> 1883;
listener_port(ssl) -> 8883.

socket_emqtt_opts(Config) ->
    case ?config(listener_type, Config) of
        ssl ->
            [
                {port, listener_port(ssl)},
                {ssl, true},
                {ssl_opts, emqx_common_test_helpers:client_mtls()}
            ];
        _ ->
            [{port, listener_port(tcp)}]
    end.

socket_connect(Config, Opts) ->
    case ?config(listener_type, Config) of
        ssl ->
            {ok, Socket} = ssl:connect(
                {127, 0, 0, 1},
                listener_port(ssl),
                emqx_common_test_helpers:client_mtls() ++ Opts,
                5000
            ),
            {ssl, Socket};
        tcp ->
            {ok, Socket} = gen_tcp:connect(
                {127, 0, 0, 1},
                listener_port(tcp),
                Opts
            ),
            {tcp, Socket}
    end.

socket_send({tcp, Socket}, Data) ->
    gen_tcp:send(Socket, Data);
socket_send({ssl, Socket}, Data) ->
    ssl:send(Socket, Data).

socket_recv({tcp, Socket}, Length, Timeout) ->
    gen_tcp:recv(Socket, Length, Timeout);
socket_recv({ssl, Socket}, Length, Timeout) ->
    ssl:recv(Socket, Length, Timeout).

socket_close({tcp, Socket}) ->
    gen_tcp:close(Socket);
socket_close({ssl, Socket}) ->
    ssl:close(Socket).

socket_closed({tcp, Socket}) ->
    {tcp_closed, Socket};
socket_closed({ssl, Socket}) ->
    {ssl_closed, Socket}.

socket_sockname({tcp, Socket}) ->
    inet:sockname(Socket);
socket_sockname({ssl, Socket}) ->
    ssl:sockname(Socket).

%%--------------------------------------------------------------------
%% Test cases for `mqtt.max_connect_packet_size' (group `connect_packet_limit',
%% run on the gen_tcp, socket-backend and ssl listeners, whose zone sets the
%% limit below `max_packet_size')
%%--------------------------------------------------------------------

-doc """
A first packet larger than `mqtt.max_connect_packet_size` is refused from its
fixed header and counted as `connect_packet_too_large`. With `parse_unit =
frame` the transport refuses it (gen_tcp reports `emsgsize`, ssl
`{invalid_packet, _}`) before the body is buffered and before the parser sees
it; the socket backend's stream parser refuses it itself. A CONNECT within the
limit still connects.
""".
t_transport_refuses_oversized_connect(Config) ->
    {Limit, MaxSize} = connect_packet_size_limits(),
    Connect = oversized_connect_frame(Limit * 2),
    ?assert(byte_size(Connect) > Limit),
    ?assert(byte_size(Connect) < MaxSize),
    CountBefore = listener_shutdown_count(Config, connect_packet_too_large),
    {ok, {ok, #{reason := {shutdown, Reason}}}} = ?wait_async_action(
        begin
            Socket = raw_connect(Config),
            ok = raw_send(Socket, Connect),
            ?assertEqual(ok, wait_socket_closed(Socket))
        end,
        #{?snk_kind := terminate, reason := {shutdown, #{cause := connect_packet_too_large}}},
        5000
    ),
    ?assertMatch(#{cause := connect_packet_too_large, limit := Limit}, Reason),
    case ?config(connect_refusal, Config) of
        {transport, TransportError} ->
            ?assertMatch(#{transport_error := TransportError}, Reason);
        parser ->
            ?assertNot(is_map_key(transport_error, Reason), Reason)
    end,
    ?WAIT(
        ?assertEqual(CountBefore + 1, listener_shutdown_count(Config, connect_packet_too_large)), 5
    ),
    ?assertMatch({ok, _}, connect_with_username(transport(Config), <<"u">>)).

-doc """
Once the client is connected the limit goes back to `mqtt.max_packet_size`: a
PUBLISH larger than `mqtt.max_connect_packet_size` still round-trips.
""".
t_packet_size_raised_after_connect(Config) ->
    {Limit, MaxSize} = connect_packet_size_limits(),
    Payload = binary:copy(<<"x">>, Limit * 2),
    ?assert(byte_size(Payload) < MaxSize),
    Topic = atom_to_binary(?FUNCTION_NAME),
    {ok, Client} = emqtt:start_link([{clientid, Topic} | transport_opts(transport(Config))]),
    {ok, _} = emqtt:connect(Client),
    {ok, _, [?QOS_1]} = emqtt:subscribe(Client, Topic, ?QOS_1),
    {ok, _} = emqtt:publish(Client, Topic, Payload, ?QOS_1),
    ?assertReceive({publish, #{topic := Topic, payload := Payload}}, 5000),
    ok = emqtt:disconnect(Client).

-doc """
A client may send packets right behind CONNECT without waiting for CONNACK.
A PUBLISH larger than `mqtt.max_connect_packet_size` sent in the same write as
CONNECT is framed against `mqtt.max_packet_size`, not refused against the
CONNECT limit: the transport is asked for one packet first, and the limit is
raised on the CONNECT before the rest is parsed.
""".
t_pipelined_publish_larger_than_connect_limit(Config) ->
    {Limit, MaxSize} = connect_packet_size_limits(),
    Payload = binary:copy(<<"p">>, Limit * 2),
    ?assert(byte_size(Payload) < MaxSize),
    Topic = atom_to_binary(?FUNCTION_NAME),
    Connect = emqx_frame:serialize(?CONNECT_PACKET(#mqtt_packet_connect{clientid = Topic})),
    Subscribe = emqx_frame:serialize(
        ?SUBSCRIBE_PACKET(1, [{Topic, #{rh => 0, rap => 0, nl => 0, qos => ?QOS_1}}])
    ),
    Publish = emqx_frame:serialize(?PUBLISH_PACKET(?QOS_1, Topic, 2, Payload)),
    Socket = raw_connect(Config),
    ok = raw_send(Socket, [Connect, Subscribe, Publish]),
    Packets = recv_packets(Socket, 4),
    Types = [Type || #mqtt_packet{header = #mqtt_packet_header{type = Type}} <- Packets],
    ?assertEqual([?CONNACK, ?SUBACK], lists:sublist(Types, 2), #{packets => Packets}),
    ?assertEqual(lists:sort([?PUBACK, ?PUBLISH]), lists:sort(lists:nthtail(2, Types)), #{
        packets => Packets
    }),
    ?assertMatch(
        [#mqtt_packet{payload = Payload}],
        [P || #mqtt_packet{header = #mqtt_packet_header{type = ?PUBLISH}} = P <- Packets]
    ),
    ok = raw_close(Socket).

-doc """
A PUBLISH larger than `mqtt.max_packet_size` after CONNECT closes the
connection with `frame_too_large`, whichever refuses it: the transport (gen_tcp
reports `emsgsize`, ssl `{invalid_packet, _}`) or the socket backend's stream
parser. With Clean Session = 1 the connection process exits.
""".
t_publish_larger_than_max_packet_size(Config) ->
    {_Limit, MaxSize} = connect_packet_size_limits(),
    Topic = atom_to_binary(?FUNCTION_NAME),
    Connect = emqx_frame:serialize(?CONNECT_PACKET(#mqtt_packet_connect{clientid = Topic})),
    Publish = emqx_frame:serialize(
        ?PUBLISH_PACKET(?QOS_0, Topic, undefined, binary:copy(<<"x">>, MaxSize + 1))
    ),
    CountBefore = listener_shutdown_count(Config, frame_too_large),
    Socket = raw_connect(Config),
    ok = raw_send(Socket, Connect),
    [#mqtt_packet{header = #mqtt_packet_header{type = ?CONNACK}}] = recv_packets(Socket, 1),
    {ok, {ok, _}} = ?wait_async_action(
        begin
            ok = raw_send(Socket, Publish),
            ?assertEqual(ok, wait_socket_closed(Socket))
        end,
        #{?snk_kind := terminate, reason := {shutdown, frame_too_large}},
        5000
    ),
    ?WAIT(
        ?assertEqual(CountBefore + 1, listener_shutdown_count(Config, frame_too_large)), 5
    ).

-doc """
`mqtt.max_packet_size` is a limit on the whole packet, fixed header included. A
PUBLISH of exactly that size is accepted.
""".
t_publish_at_max_packet_size(Config) ->
    {_Limit, MaxSize} = connect_packet_size_limits(),
    Topic = atom_to_binary(?FUNCTION_NAME),
    Connect = emqx_frame:serialize(?CONNECT_PACKET(#mqtt_packet_connect{clientid = Topic})),
    Publish = publish_frame_of_size(Topic, MaxSize),
    Socket = raw_connect(Config),
    ok = raw_send(Socket, Connect),
    [#mqtt_packet{header = #mqtt_packet_header{type = ?CONNACK}}] = recv_packets(Socket, 1),
    ok = raw_send(Socket, Publish),
    ?assertMatch(
        [#mqtt_packet{header = #mqtt_packet_header{type = ?PUBACK}}], recv_packets(Socket, 1)
    ),
    ok = raw_close(Socket).

-doc """
A PUBLISH one byte larger than `mqtt.max_packet_size`, fixed header included,
closes the connection with `frame_too_large`.
""".
t_publish_one_byte_over_max_packet_size(Config) ->
    {_Limit, MaxSize} = connect_packet_size_limits(),
    Topic = atom_to_binary(?FUNCTION_NAME),
    Connect = emqx_frame:serialize(?CONNECT_PACKET(#mqtt_packet_connect{clientid = Topic})),
    Publish = publish_frame_of_size(Topic, MaxSize + 1),
    CountBefore = listener_shutdown_count(Config, frame_too_large),
    Socket = raw_connect(Config),
    ok = raw_send(Socket, Connect),
    [#mqtt_packet{header = #mqtt_packet_header{type = ?CONNACK}}] = recv_packets(Socket, 1),
    {ok, {ok, _}} = ?wait_async_action(
        begin
            ok = raw_send(Socket, Publish),
            ?assertEqual(ok, wait_socket_closed(Socket))
        end,
        #{?snk_kind := terminate, reason := {shutdown, frame_too_large}},
        5000
    ),
    ?WAIT(
        ?assertEqual(CountBefore + 1, listener_shutdown_count(Config, frame_too_large)), 5
    ).

%% A QoS 1 PUBLISH whose whole size, fixed header included, is `Size' bytes.
publish_frame_of_size(Topic, Size) ->
    %% Topic length, topic and packet identifier.
    VarHeaderSize = 2 + byte_size(Topic) + 2,
    Frames = [
        iolist_to_binary(
            emqx_frame:serialize(
                ?PUBLISH_PACKET(?QOS_1, Topic, 1, binary:copy(<<"x">>, PayloadSize))
            )
        )
     || RemLenBytes <- [1, 2, 3, 4],
        PayloadSize <- [Size - 1 - RemLenBytes - VarHeaderSize],
        PayloadSize >= 0
    ],
    [Frame | _] = [F || F <- Frames, byte_size(F) =:= Size],
    Frame.

connect_packet_size_limits() ->
    Limit = emqx_config:get_zone_conf(default, [mqtt, max_connect_packet_size]),
    MaxSize = emqx_config:get_zone_conf(default, [mqtt, max_packet_size]),
    ?assert(Limit < MaxSize),
    {Limit, MaxSize}.

%% `tcp' or `tls', for the helpers that take a transport.
connect_with_username(Transport, Username) ->
    {ok, Client} = emqtt:start_link(transport_opts(Transport) ++ [{username, Username}]),
    unlink(Client),
    try
        Result = emqtt:connect(Client),
        case Result of
            {ok, _} -> ok = emqtt:disconnect(Client);
            {error, _} -> ok
        end,
        Result
    after
        catch emqtt:stop(Client)
    end.

transport_opts(tcp) ->
    [];
transport_opts(tls) ->
    [
        {port, 8883},
        {ssl, true},
        {ssl_opts, emqx_common_test_helpers:client_mtls(default)}
    ];
transport_opts(ws) ->
    [{port, 8083}].

transport(Config) ->
    case ?config(listener_type, Config) of
        tcp -> tcp;
        ssl -> tls
    end.

%% Helpers for the user-property and connect-packet-size cases.
assert_connect_accepted(Transport, NConnect, NWill) ->
    ?assertMatch({ok, _}, connect_with_user_properties(Transport, NConnect, NWill)).

assert_connect_rejected(Transport, NConnect, NWill) ->
    ?assertMatch({error, _}, connect_with_user_properties(Transport, NConnect, NWill)).

connect_with_user_properties(Transport, NConnect, NWill) ->
    ConnectProps = #{'User-Property' => client_user_properties(NConnect)},
    WillProps = #{'User-Property' => client_user_properties(NWill)},
    Opts =
        transport_opts(Transport) ++
            [
                {proto_ver, v5},
                {properties, ConnectProps},
                {will_topic, <<"will">>},
                {will_payload, <<"payload">>},
                {will_props, WillProps}
            ],
    {ok, Client} = emqtt:start_link(Opts),
    unlink(Client),
    try
        Result =
            case Transport of
                ws -> emqtt:ws_connect(Client);
                _ -> emqtt:connect(Client)
            end,
        case Result of
            {ok, _} -> ok = emqtt:disconnect(Client);
            {error, _} -> ok
        end,
        Result
    after
        catch emqtt:stop(Client)
    end.

client_user_properties(N) ->
    [{<<"key">>, integer_to_binary(I)} || I <- lists:seq(1, N)].

listener_shutdown_count(Cause) ->
    Counts = emqx_listeners:shutdown_count('tcp:default', 1883),
    proplists:get_value(Cause, Counts, 0).

listener_shutdown_count(Config, Cause) ->
    Id =
        case ?config(listener_type, Config) of
            tcp -> 'tcp:default';
            ssl -> 'ssl:default'
        end,
    [ListenOn] = [L || {{I, L}, _Pid} <- esockd:listeners(), I =:= Id],
    proplists:get_value(Cause, emqx_listeners:shutdown_count(Id, ListenOn), 0).

%% Receive `N' MQTT packets from a raw socket in active mode.
recv_packets(Socket, N) ->
    recv_packets(Socket, N, [], emqx_frame:initial_parse_state(#{})).

recv_packets(_Socket, N, Acc, _PState) when length(Acc) >= N ->
    lists:sublist(Acc, N);
recv_packets({_Mod, Socket} = S, N, Acc, PState) ->
    receive
        {Tag, Socket, Data} when Tag =:= tcp; Tag =:= ssl ->
            {Packets, NPState} = parse_packets(Data, PState, []),
            recv_packets(S, N, Acc ++ Packets, NPState)
    after 5000 ->
        ct:fail({timeout_receiving_packets, N, Acc})
    end.

parse_packets(Data, PState, Acc) ->
    case emqx_frame:parse(Data, PState) of
        {Packet, Rest, NPState} ->
            parse_packets(Rest, NPState, [Packet | Acc]);
        {_More, NPState} ->
            {lists:reverse(Acc), NPState}
    end.

raw_connect(Config) when is_list(Config) ->
    raw_connect(transport(Config));
raw_connect(tcp) ->
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, 1883, [{active, true}, binary]),
    {gen_tcp, Socket};
raw_connect(tls) ->
    Opts = emqx_common_test_helpers:client_mtls(default) ++ [{active, true}, binary],
    {ok, Socket} = ssl:connect({127, 0, 0, 1}, 8883, Opts, 5000),
    {ssl, Socket}.

raw_send({Mod, Socket}, Data) ->
    Mod:send(Socket, Data).

raw_close({Mod, Socket}) ->
    Mod:close(Socket).

wait_socket_closed({_Mod, Socket}) ->
    receive
        {tcp_closed, Socket} -> ok;
        {ssl_closed, Socket} -> ok
    after 5000 ->
        ct:fail("Expected socket to be closed")
    end.

%% A well-formed MQTT v5 CONNECT of at least `MinSize' bytes, padded with user
%% properties, so that a whole-frame transport sees a complete packet.
oversized_connect_frame(MinSize) ->
    Props = iolist_to_binary([
        begin
            V = integer_to_binary(I),
            <<16#26, 0:16, (byte_size(V)):16, V/binary>>
        end
     || I <- lists:seq(1, MinSize div 8)
    ]),
    PropsSection = <<(encode_vbi(byte_size(Props)))/binary, Props/binary>>,
    VarHeader = <<4:16, "MQTT", 5:8, 2:8, 60:16, PropsSection/binary>>,
    Body = <<VarHeader/binary, 0:16>>,
    <<16#10, (encode_vbi(byte_size(Body)))/binary, Body/binary>>.

encode_vbi(N) when N < 16#80 ->
    <<N>>;
encode_vbi(N) ->
    <<1:1, (N rem 16#80):7, (encode_vbi(N div 16#80))/binary>>.

%%--------------------------------------------------------------------
%% Test cases for reading a large packet on a listener with a small `recbuf'
%% (both listener groups set `tcp_options.recbuf = 4KB')
%%--------------------------------------------------------------------

-define(LARGE_PAYLOAD_SIZE, 256 * 1024).

%% A packet pipelined behind CONNECT is read while the socket still carries the
%% CONNECT-sized `packet_size' limit, which `emqx_connection' raises to
%% `mqtt.max_packet_size' once the client is connected. A pipelined payload must
%% therefore stay under `mqtt.max_connect_packet_size' (64KB), while still being
%% much larger than `tcp_options.recbuf'.
-define(PIPELINED_PAYLOAD_SIZE, 32 * 1024).

-doc """
A PUBLISH much larger than `tcp_options.recbuf' is read, acknowledged and
echoed back to the subscriber without stalling the connection.
""".
t_large_publish_after_connect(_) ->
    Topic = atom_to_binary(?FUNCTION_NAME),
    {Socket, State0} = raw_connect_and_subscribe(Topic),
    try
        ok = gen_tcp:send(Socket, large_publish(Topic)),
        {Types, _} = recv_packet_types(Socket, 2, State0),
        ?assertEqual(lists:sort([?PUBACK, ?PUBLISH]), lists:sort(Types))
    after
        gen_tcp:close(Socket)
    end.

-doc """
A client may send packets right behind CONNECT without waiting for CONNACK. A
PUBLISH much larger than `tcp_options.recbuf', written together with CONNECT
and SUBSCRIBE, is read to the end, acknowledged and echoed back.

The pipelined PUBLISH stays under `mqtt.max_connect_packet_size': packets that
arrive before the client is connected are held to that limit.
""".
t_pipelined_large_publish(_) ->
    Topic = atom_to_binary(?FUNCTION_NAME),
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, 1883, [{active, true}, binary]),
    try
        ok = gen_tcp:send(Socket, [
            raw_connect_frame(Topic),
            raw_subscribe_frame(Topic),
            publish_frame(Topic, ?PIPELINED_PAYLOAD_SIZE)
        ]),
        {Types, _} = recv_packet_types(Socket, 4, emqx_frame:initial_parse_state(#{})),
        ?assertEqual([?CONNACK, ?SUBACK], lists:sublist(Types, 2), #{types => Types}),
        ?assertEqual(lists:sort([?PUBACK, ?PUBLISH]), lists:sort(lists:nthtail(2, Types)))
    after
        gen_tcp:close(Socket)
    end.

raw_connect_and_subscribe(Topic) ->
    {ok, Socket} = gen_tcp:connect({127, 0, 0, 1}, 1883, [{active, true}, binary]),
    ok = gen_tcp:send(Socket, raw_connect_frame(Topic)),
    {[?CONNACK], State1} = recv_packet_types(Socket, 1, emqx_frame:initial_parse_state(#{})),
    ok = gen_tcp:send(Socket, raw_subscribe_frame(Topic)),
    {[?SUBACK], State2} = recv_packet_types(Socket, 1, State1),
    {Socket, State2}.

raw_connect_frame(ClientId) ->
    emqx_frame:serialize(?CONNECT_PACKET(#mqtt_packet_connect{clientid = ClientId})).

raw_subscribe_frame(Topic) ->
    emqx_frame:serialize(
        ?SUBSCRIBE_PACKET(1, [{Topic, #{rh => 0, rap => 0, nl => 0, qos => ?QOS_1}}])
    ).

large_publish(Topic) ->
    publish_frame(Topic, ?LARGE_PAYLOAD_SIZE).

publish_frame(Topic, PayloadSize) ->
    Payload = binary:copy(<<"p">>, PayloadSize),
    emqx_frame:serialize(?PUBLISH_PACKET(?QOS_1, Topic, 2, Payload)).

%% Read `N' MQTT packets from a raw socket in active mode and return their
%% types, in arrival order, together with the parser state left over.
recv_packet_types(Socket, N, ParseState) ->
    recv_packet_types(Socket, N, [], ParseState).

recv_packet_types(_Socket, N, Acc, ParseState) when length(Acc) >= N ->
    {lists:sublist(Acc, N), ParseState};
recv_packet_types(Socket, N, Acc, ParseState) ->
    receive
        {tcp, Socket, Data} ->
            {Types, NParseState} = parse_packet_types(Data, ParseState, []),
            recv_packet_types(Socket, N, Acc ++ Types, NParseState)
    after 5000 ->
        ct:fail({timeout_receiving_packets, N, Acc})
    end.

parse_packet_types(Data, ParseState, Acc) ->
    case emqx_frame:parse(Data, ParseState) of
        {#mqtt_packet{header = #mqtt_packet_header{type = Type}}, Rest, NParseState} ->
            parse_packet_types(Rest, NParseState, [Type | Acc]);
        {_More, NParseState} ->
            {lists:reverse(Acc), NParseState}
    end.

%%--------------------------------------------------------------------
%% Helper functions
%%--------------------------------------------------------------------

recv_msgs(Count) ->
    recv_msgs(Count, []).

recv_msgs(0, Msgs) ->
    Msgs;
recv_msgs(Count, Msgs) ->
    receive
        {publish, Msg} ->
            recv_msgs(Count - 1, [Msg | Msgs])
    after 1000 ->
        Msgs
    end.

override_conf(KVs, Config) ->
    maps:fold(fun(KeyPath, X, Acc) -> override_conf(KeyPath, X, Acc) end, Config, KVs).

override_conf(KeyPath, X, Config0) ->
    Config = save_conf(KeyPath, Config0),
    emqx_config:put(KeyPath, X),
    Config.

save_conf(KeyPath, Config) ->
    X = emqx_config:get(KeyPath),
    [{conf_saved, {KeyPath, X}} | Config].

restore_conf(Config) ->
    [
        emqx_config:put(KeyPath, X)
     || {conf_saved, {KeyPath, X}} <- Config
    ].

override_listener_conf(Name, KeyPath, X, Config0) ->
    Type = ?config(listener_type, Config0),
    Config = save_listener_conf(Type, Name, KeyPath, Config0),
    emqx_config:put_listener_conf(Type, Name, KeyPath, X),
    Config.

save_listener_conf(Type, Name, KeyPath, Config) ->
    LConf = emqx_config:get_listener_conf(Type, Name, KeyPath),
    [{listener_conf_saved, {Type, Name, KeyPath, LConf}} | Config].

restore_listener_conf(Config) ->
    [
        ok = emqx_config:put_listener_conf(Type, Name, KeyPath, LConf)
     || {listener_conf_saved, {Type, Name, KeyPath, LConf}} <- Config
    ].

confirm_tls_version(Client, RequiredProtocol) ->
    Info = emqtt:info(Client),
    SocketInfo = proplists:get_value(socket, Info),
    %% emqtt_sock has #ssl_socket.ssl
    SSLSocket = element(3, SocketInfo),
    {ok, SSLInfo} = ssl:connection_information(SSLSocket),
    Protocol = proplists:get_value(protocol, SSLInfo),
    ?assertEqual(RequiredProtocol, Protocol).

tls_certcn_as_clientid(default = TLSVsn) ->
    tls_certcn_as_clientid(TLSVsn, 'tlsv1.3');
tls_certcn_as_clientid(TLSVsn) ->
    tls_certcn_as_clientid(TLSVsn, TLSVsn).

tls_certcn_as_clientid(TLSVsn, RequiredTLSVsn) ->
    CN = <<"Client">>,
    SslConf = emqx_common_test_helpers:client_mtls(TLSVsn),
    {ok, Client} = emqtt:start_link([{port, 8883}, {ssl, true}, {ssl_opts, SslConf}]),
    {ok, _} = emqtt:connect(Client),
    #{clientinfo := #{clientid := CN}} = emqx_cm:get_chan_info(CN),
    confirm_tls_version(Client, RequiredTLSVsn),
    emqtt:disconnect(Client).

meck_sched_delay(X) ->
    erlang:yield(),
    meck:passthrough([X]).
