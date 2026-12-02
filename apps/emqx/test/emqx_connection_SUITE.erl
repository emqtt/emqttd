%%--------------------------------------------------------------------
%% Copyright (c) 2018-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_connection_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

all() -> emqx_common_test_helpers:all(?MODULE).

%%--------------------------------------------------------------------
%% CT callbacks
%%--------------------------------------------------------------------

init_per_suite(Config) ->
    %% Meck Transport
    ok = meck:new(emqx_transport, [non_strict, passthrough, no_history, no_link]),
    ok = meck:expect(emqx_transport, type, fun(_Sock) -> tcp end),
    ok = meck:expect(
        emqx_transport,
        ensure_ok_or_exit,
        fun
            (peername, [sock]) -> {ok, {{127, 0, 0, 1}, 3456}};
            (sockname, [sock]) -> {ok, {{127, 0, 0, 1}, 1883}};
            (peercert, [sock]) -> undefined;
            (peersni, [sock]) -> undefined
        end
    ),
    %% Meck Channel
    ok = meck:new(emqx_channel, [passthrough, no_history, no_link]),
    Apps = emqx_cth_suite:start([emqx], #{work_dir => emqx_cth_suite:work_dir(Config)}),
    ok = emqx_limiter:create_listener_limiters('tcp:default', #{}),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    meck:unload(),
    emqx_cth_suite:stop(proplists:get_value(apps, Config)).

init_per_testcase(TestCase, Config) ->
    ok = meck:expect(emqx_transport, wait, fun(Sock) -> {ok, Sock} end),
    ok = meck:expect(emqx_transport, send, fun(_Sock, _Data) -> ok end),
    ok = meck:expect(emqx_transport, shutdown, fun(_, _) -> ok end),
    ok = meck:expect(emqx_transport, fast_close, fun(_Sock) -> ok end),
    ok = meck:expect(emqx_transport, setopts, fun(_Sock, _Opts) -> ok end),
    ok = meck:expect(emqx_transport, getopts, fun(_Sock, Options) ->
        {ok, [{K, 0} || K <- Options]}
    end),
    ok = meck:expect(emqx_transport, getstat, fun(_Sock, Options) ->
        {ok, [{K, 0} || K <- Options]}
    end),
    emqx_common_test_helpers:init_per_testcase(?MODULE, TestCase, Config).

end_per_testcase(TestCase, Config) ->
    [meck:delete(M, F, A) || {M, F, A} <- meck:expects(emqx_channel, true)],
    emqx_common_test_helpers:end_per_testcase(?MODULE, TestCase, Config).

%%--------------------------------------------------------------------
%% Test cases
%%--------------------------------------------------------------------
t_ws_pingreq_before_connected(_) ->
    ?assertMatch(
        {ok, [_, {close, protocol_error}], _},
        handle_msg({incoming, ?PACKET(?PINGREQ)}, st(#{}, #{conn_state => idle}))
    ).

t_info(_) ->
    CPid = spawn(fun() ->
        receive
            {'$gen_call', From, info} ->
                gen_server:reply(From, emqx_connection:info(st()))
        after 100 -> error("error")
        end
    end),
    #{conninfo := ConnInfo} = emqx_connection:info(CPid),
    ?assertMatch(
        #{
            peername := {{127, 0, 0, 1}, 3456},
            sockname := {{127, 0, 0, 1}, 18083},
            socktype := tcp
        },
        ConnInfo
    ),
    %% The socket is only valid in the connection process.
    ?assertNot(maps:is_key(sock, ConnInfo)),
    %% `sockstate' is not part of the channel info map; it is read from the
    %% connection state.
    ?assertEqual(idle, emqx_connection:info(sockstate, st())).

t_stats(_) ->
    CPid = spawn(fun() ->
        receive
            {'$gen_call', From, stats} ->
                gen_server:reply(From, emqx_connection:stats(st()))
        after 100 -> error("error")
        end
    end),
    Stats = emqx_connection:stats(CPid),
    ?assertMatch(
        [
            {recv_oct, 0},
            {send_oct, 0},
            {send_pend, 0}
            | _
        ],
        Stats
    ).

t_process_msg(_) ->
    with_conn(
        fun(CPid) ->
            ok = meck:expect(
                emqx_channel,
                handle_in,
                fun(_Packet, Channel) ->
                    {ok, Channel}
                end
            ),
            CPid ! {incoming, ?PACKET(?PINGREQ)},
            CPid ! {incoming, undefined},
            CPid ! {tcp_passive, sock},
            CPid ! {tcp_closed, sock},
            timer:sleep(100),
            ok = trap_exit(CPid, {shutdown, tcp_closed})
        end,
        #{trap_exit => true}
    ).

t_ensure_stats_timer(_) ->
    NStats = emqx_connection:ensure_stats_timer(st(#{stats_timer => undefined})),
    StatsTimer = emqx_connection:info(stats_timer, NStats),
    ?assert(is_reference(StatsTimer)),
    ?assertEqual(NStats, emqx_connection:ensure_stats_timer(NStats)).

t_cancel_stats_timer(_) ->
    NStats = emqx_connection:cancel_stats_timer(st(#{stats_timer => make_ref()})),
    StatsTimer = emqx_connection:info(stats_timer, NStats),
    ?assertEqual(undefined, StatsTimer),
    ?assertEqual(NStats, emqx_connection:cancel_stats_timer(NStats)).

t_handle_msg(_) ->
    From = {make_ref(), self()},
    ?assertMatch({ok, _St}, handle_msg({'$gen_call', From, for_testing}, st())),
    ?assertMatch(
        {stop, {shutdown, discarded}, _St}, handle_msg({'$gen_call', From, discard}, st())
    ),
    ?assertMatch(
        {stop, {shutdown, discarded}, _St}, handle_msg({'$gen_call', From, discard}, st())
    ),
    %% Strict-mode default surfaces bad header as a frame_error rather than
    %% buffering the bytes silently.
    ?assertMatch(
        {ok, {incoming, {frame_error, bad_frame_header}}, _St},
        handle_msg({tcp, From, <<"for_testing">>}, st_after_connect())
    ),
    ?assertMatch({ok, _St}, handle_msg(for_testing, st())).

t_handle_msg_incoming(_) ->
    ?assertMatch(
        {ok, _Out, _St},
        handle_msg({incoming, ?CONNECT_PACKET(#mqtt_packet_connect{})}, st())
    ),
    ok = meck:expect(emqx_channel, handle_in, fun(_Packet, Channel) -> {ok, Channel} end),
    ?assertMatch(
        {ok, _St},
        handle_msg({incoming, ?PUBLISH_PACKET(?QOS_1, <<"t">>, 1, <<"payload">>)}, st())
    ),
    Sub1 = <<?SUBSCRIBE:4, 2:4, 11, 0, 2, 0, 6, 84, 111, 112, 105, 99, 65, 2>>,
    ?assertMatch({ok, _St}, handle_msg({incoming, Sub1}, st())),
    Sub2 = <<?UNSUBSCRIBE:4, 2:4, 10, 0, 2, 0, 6, 84, 111, 112, 105, 99, 65>>,
    ?assertMatch({ok, _St}, handle_msg({incoming, Sub2}, st())),
    ?assertMatch({ok, _St}, handle_msg({incoming, undefined}, st())).

t_handle_msg_outgoing(_) ->
    ?assertMatch(
        {ok, _}, handle_msg({outgoing, ?PUBLISH_PACKET(?QOS_2, <<"Topic">>, 1, <<>>)}, st())
    ),
    ?assertMatch({ok, _}, handle_msg({outgoing, ?PUBREL_PACKET(1)}, st())),
    ?assertMatch({ok, _}, handle_msg({outgoing, ?PUBCOMP_PACKET(1)}, st())).

t_handle_msg_tcp_error(_) ->
    ?assertMatch(
        {stop, {shutdown, econnreset}, _St},
        handle_msg({tcp_error, sock, econnreset}, st())
    ).

t_handle_msg_tcp_closed(_) ->
    ?assertMatch({stop, {shutdown, tcp_closed}, _St}, handle_msg({tcp_closed, sock}, st())).

t_handle_msg_passive(_) ->
    ?assertMatch({ok, _Event, _St}, handle_msg({tcp_passive, sock}, st())).

%% The socket closes before the passive notification is handled. Re-activating
%% it fails, and the channel shuts down the connection.
t_handle_msg_passive_socket_closed(_) ->
    ok = meck:expect(emqx_transport, setopts, fun(_Sock, _Opts) -> {error, closed} end),
    ?assertMatch({stop, {shutdown, closed}, _St}, handle_msg({ssl_passive, sock}, st())).

t_handle_msg_deliver(_) ->
    ok = meck:expect(emqx_channel, handle_deliver, fun(_, Channel) -> {ok, Channel} end),
    ?assertMatch(
        {ok, _St},
        handle_msg({deliver, <<"#">>, emqx_message:make(<<"t">>, <<>>)}, st())
    ).

t_handle_msg_connack(_) ->
    ?assertMatch({ok, _}, handle_msg({connack, ?CONNACK_PACKET(?CONNACK_ACCEPT)}, st())).

t_handle_msg_close(_) ->
    ?assertMatch({stop, {shutdown, normal}, _St}, handle_msg({close, normal}, st())).

t_handle_msg_event(_) ->
    ?assertMatch({ok, _St}, handle_msg({event, connected}, st())),
    ?assertMatch({ok, _St}, handle_msg({event, disconnected}, st())),
    ?assertMatch({ok, _St}, handle_msg({event, undefined}, st())).

t_handle_msg_timeout(_) ->
    ?assertMatch({ok, _St}, handle_msg({timeout, make_ref(), for_testing}, st())).

t_handle_msg_shutdown(_) ->
    ?assertMatch({stop, {shutdown, for_testing}, _St}, handle_msg({shutdown, for_testing}, st())).

t_handle_call(_) ->
    St = st(),
    ?assertMatch({ok, _St}, handle_msg({event, undefined}, St)),
    ?assertMatch({reply, _Info, _NSt}, handle_call(self(), info, St)),
    ?assertMatch({reply, _Stats, _NSt}, handle_call(self(), stats, St)),
    ?assertEqual({reply, ignored, St}, handle_call(self(), for_testing, St)),
    ?assertMatch(
        {stop, {shutdown, kicked}, ok, _NSt},
        handle_call(self(), kick, St)
    ).

t_handle_timeout(_) ->
    TRef = make_ref(),
    State = st(#{stats_timer => TRef}),
    ?assertMatch(
        {stop, {shutdown, idle_timeout}, _NState},
        emqx_connection:handle_timeout(TRef, idle_timeout, State)
    ),
    ?assertMatch(
        {ok, _Msgs, _NState},
        emqx_connection:handle_timeout(TRef, emit_stats, State)
    ),
    ?assertMatch(
        {ok, _NState},
        emqx_connection:handle_timeout(TRef, keepalive, State)
    ),

    ?assertMatch({ok, _NState}, emqx_connection:handle_timeout(TRef, undefined, State)).

t_parse_incoming(_) ->
    ?assertMatch({0, [], _NState}, emqx_connection:parse_incoming(<<>>, st())),
    %% Strict-mode default rejects garbage with a bad header; lenient parser
    %% would have buffered as partial bytes.
    ?assertMatch(
        {0, [{frame_error, bad_frame_header}], _NState},
        emqx_connection:parse_incoming(<<"for_testing">>, st_after_connect())
    ),
    %% SUBSCRIBE as the first packet: rejected before CONNECT,
    %% enriched with protocol hints
    ?assertMatch(
        {0,
            [
                {frame_error, #{
                    cause := unexpected_packet_before_connect,
                    header_type := 'SUBSCRIBE',
                    packet_type := 'SUBSCRIBE',
                    resemble_protocol := _
                }}
            ],
            _NState},
        emqx_connection:parse_incoming(<<16#82, 16#00>>, st(#{}, #{conn_state => idle}))
    ),
    %% CONNECT with remaining_len=0 in idle state
    ?assertMatch(
        {0, [{frame_error, #{cause := zero_remaining_len}}], _NState},
        emqx_connection:parse_incoming(<<16#10, 16#00>>, st(#{}, #{conn_state => idle}))
    ),
    %% v3.1.1 CONNECT with password flag set but no username flag.
    %% Strict parser rejects per [MQTT-3.1.2-22]; operator-facing reason
    %% (also logged at info level by parse_incoming/2) is invalid_password_flag.
    ?assertMatch(
        {0,
            [
                {frame_error, #{
                    cause := invalid_password_flag,
                    proto_ver := 4,
                    proto_name := <<"MQTT">>,
                    packet_type := 'CONNECT'
                }}
            ],
            _NState},
        emqx_connection:parse_incoming(
            <<16#10, 19, 0, 4, "MQTT", 4, 16#42, 0, 60, 0, 2, "a1", 0, 3, "aaa">>,
            st(#{}, #{conn_state => idle})
        )
    ),
    %% bad_subqos in connected state: no enrichment
    ?assertMatch(
        {0, [{frame_error, bad_subqos}], _NState},
        emqx_connection:parse_incoming(
            <<16#82, 16#06, 16#00, 16#01, 16#00, 16#01, $t, 16#03>>,
            st_after_connect()
        )
    ),
    ok = meck:new(emqx_frame, [passthrough, no_history, no_link]),
    ok = meck:expect(emqx_frame, parse, fun(_, _) -> erlang:error(forced_parse_error) end),
    ?assertMatch(
        {0, [{frame_error, forced_parse_error}], _NState},
        emqx_connection:parse_incoming(<<"for_testing">>, st())
    ),
    ok = meck:unload(emqx_frame),
    ?assertEqual(
        ok,
        emqx_connection:maybe_log_first_packet_non_mqtt(emsgsize, st(#{}, #{conn_state => idle}))
    ),
    ?assertEqual(ok, emqx_connection:maybe_log_first_packet_non_mqtt(emsgsize, st())),
    ?assertEqual(ok, emqx_connection:maybe_log_first_packet_non_mqtt(timeout, st())),
    ?assertMatch(
        {stop, {shutdown, emsgsize}, _NState},
        emqx_connection:handle_info(
            {sock_error, emsgsize},
            st(#{sockstate => idle}, #{conn_state => idle})
        )
    ).

t_packet_data_logging(_) ->
    Secret = <<"PR17974_SECRET_001">>,
    Data = <<16#10, (byte_size(Secret)), Secret/binary>>,
    Channel = channel(),
    OldIPMasks = emqx_config:get_listener_conf(
        tcp, default, [allow_log_packet_data_from]
    ),
    try
        ok = emqx_config:put_listener_conf(
            tcp, default, [allow_log_packet_data_from], [esockd_cidr:parse("10.0.0.0/8", true)]
        ),
        ?assertEqual(
            #{bin => <<"******">>, type => "hidden"},
            emqx_packet_data_logger:add_packet_data(#{}, bin, Data, Channel, hex)
        ),
        %% Frame parse errors are reported via `?TRACE`, which emits at debug level
        %% (so a fuzzer does not spam the default info log).
        DeniedReports = emqx_cth_log_capture:capture(debug, fun() ->
            emqx_connection:parse_incoming(Data, st(#{}, #{conn_state => idle}))
        end),
        [DeniedReport] = [Report || #{msg := "frame_parse_error"} = Report <- DeniedReports],
        ?assertMatch(
            #{
                input_bytes := <<"******">>,
                reason := #{
                    received_prefix := <<"******">>,
                    received_prefix_encoding := hidden
                }
            },
            DeniedReport
        ),
        DeniedLog = iolist_to_binary(io_lib:format("~p", [DeniedReport])),
        ?assertEqual(nomatch, binary:match(DeniedLog, Secret)),
        ?assertEqual(nomatch, binary:match(DeniedLog, binary:encode_hex(Secret))),

        ok = emqx_config:put_listener_conf(
            tcp, default, [allow_log_packet_data_from], [esockd_cidr:parse("127.0.0.0/24", true)]
        ),
        ?assertEqual(
            #{bin => binary_to_list(binary:encode_hex(Data)), type => "hex"},
            emqx_packet_data_logger:add_packet_data(#{}, bin, Data, Channel, hex)
        ),
        AllowedReports = emqx_cth_log_capture:capture(debug, fun() ->
            emqx_connection:parse_incoming(Data, st(#{}, #{conn_state => idle}))
        end),
        ExpectedPrefix = binary:encode_hex(Data),
        ?assertMatch(
            [
                #{
                    input_bytes := Data,
                    reason := #{
                        received_prefix := ExpectedPrefix,
                        received_prefix_encoding := hex
                    }
                }
            ],
            [Report || #{msg := "frame_parse_error"} = Report <- AllowedReports]
        )
    after
        ok = emqx_config:put_listener_conf(
            tcp, default, [allow_log_packet_data_from], OldIPMasks
        )
    end.

-doc """
A non-CONNECT first packet is rejected from its fixed header, before the
announced body is buffered.
""".
t_parse_incoming_before_connect(_) ->
    %% PUBLISH fixed header announcing a 268435455 byte body.
    %% Only the header is fed: an error here means the body was never buffered.
    Publish = <<(?PUBLISH bsl 4), 16#FF, 16#FF, 16#FF, 16#7F>>,
    ?assertMatch(
        {0,
            [
                {frame_error, #{
                    cause := unexpected_packet_before_connect,
                    header_type := 'PUBLISH'
                }}
            ],
            _NState},
        emqx_connection:parse_incoming(Publish, st(#{}, #{conn_state => idle}))
    ).

%% A zone change re-reads the zone settings but must keep the parser's own
%% state: a connection that has sent CONNECT must not go back to expecting one.
t_zone_change_keeps_parser_state(_) ->
    {ok, St} = handle_msg({event, {zone_changed, default}}, st_after_connect()),
    Publish = <<(?PUBLISH bsl 4), 3, 0, 1, $t>>,
    ?assertMatch(
        {1, [?PUBLISH_PACKET(?QOS_0, <<"t">>, undefined, <<>>)], _NState},
        emqx_connection:parse_incoming(Publish, St)
    ).

%% A chunk may hold a CONNECT and the start of the next packet, so the parser
%% can be mid-frame when the channel reports the zone change that CONNECT
%% caused. The in-flight frame completes, and the new zone settings take effect
%% from the frame after it.
t_zone_change_mid_frame(_) ->
    Old = emqx_config:get_zone_conf(default, [mqtt, max_packet_size]),
    try
        Connect = iolist_to_binary(emqx_frame:serialize(?CONNECT_PACKET(#mqtt_packet_connect{}))),
        %% CONNECT, then the header of a PUBLISH whose body has not arrived.
        {1, [?CONNECT_PACKET(_)], St0} =
            emqx_connection:parse_incoming(<<Connect/binary, (?PUBLISH bsl 4), 3>>, st()),
        %% The new zone allows far smaller packets than the one in flight.
        ok = emqx_config:put_zone_conf(default, [mqtt, max_packet_size], 2),
        {ok, St1} = handle_msg({event, {zone_changed, default}}, St0),
        %% The in-flight frame still completes ...
        {1, [?PUBLISH_PACKET(?QOS_0, <<"t">>, undefined, <<>>)], St2} =
            emqx_connection:parse_incoming(<<0, 1, $t>>, St1),
        %% ... and the new limit is in force from the next frame on.
        ?assertMatch(
            {0, [{frame_error, #{cause := frame_too_large, limit := 2}}], _NState},
            emqx_connection:parse_incoming(<<(?PUBLISH bsl 4), 3, 0, 1, $t>>, St2)
        )
    after
        emqx_config:put_zone_conf(default, [mqtt, max_packet_size], Old)
    end.
-doc """
The stream parsers of `emqx_connection` and `emqx_socket_connection` stop at a
DISCONNECT and do not parse the data after it in the same read: a valid PUBLISH
is not returned, and a malformed SUBSCRIBE does not give a frame error. The
socket backend also reports that it must not read more data.
""".
t_parse_incoming_stops_at_disconnect(_) ->
    Data = disconnect_then_more_data(),
    ?assertMatch(
        {1, [?PACKET(?DISCONNECT)], _NState},
        emqx_connection:parse_incoming(Data, st_after_connect())
    ),
    ?assertMatch(
        {disconnect, 1, [?PACKET(?DISCONNECT)], _NState},
        emqx_socket_connection:parse_incoming(Data, socket_st_after_connect())
    ).

%% A DISCONNECT, a valid PUBLISH and a SUBSCRIBE with a bad QoS, in one binary.
disconnect_then_more_data() ->
    iolist_to_binary([
        emqx_frame:serialize(?DISCONNECT_PACKET()),
        emqx_frame:serialize(?PUBLISH_PACKET(?QOS_0, <<"t">>, undefined, <<"after">>)),
        <<16#82, 16#06, 16#00, 16#01, 16#00, 16#01, $t, 16#03>>
    ]).

t_next_incoming_msgs(_) ->
    ?assertEqual(
        {incoming, packet},
        emqx_connection:next_incoming_msgs([packet])
    ),
    ?assertEqual(
        [{incoming, packet2}, {incoming, packet1}],
        emqx_connection:next_incoming_msgs([packet1, packet2])
    ).

t_handle_incoming(_) ->
    ?assertMatch(
        {ok, _Out, _NState},
        emqx_connection:handle_incoming(?CONNECT_PACKET(#mqtt_packet_connect{}), st())
    ),
    ?assertMatch({ok, _Out, _NState}, emqx_connection:handle_incoming(frame_error, st())).

t_handle_outing_non_utf8_topic(_) ->
    Topic = <<"测试"/utf16>>,
    Publish = ?PUBLISH_PACKET(0, Topic, 1),
    St = st(#{serialize => #{version => 5, max_size => 16#FFFF}}),
    ?assertMatch({ok, _}, emqx_connection:handle_outgoing(Publish, St)).

t_with_channel(_) ->
    State = st(),
    ok = meck:expect(emqx_channel, handle_in, fun(_, _) -> ok end),
    ?assertEqual({ok, State}, emqx_connection:with_channel(handle_in, [for_testing], State)),

    ok = meck:expect(emqx_channel, handle_in, fun(_, _) ->
        Channel = channel(),
        {ok, Channel}
    end),
    ?assertMatch({ok, _NState}, emqx_connection:with_channel(handle_in, [for_testing], State)),

    ok = meck:expect(
        emqx_channel,
        handle_in,
        fun(_, _) ->
            Channel = channel(),
            {ok, ?DISCONNECT_PACKET(), Channel}
        end
    ),
    ?assertMatch(
        {ok, _Out, _NChannel},
        emqx_connection:with_channel(handle_in, [for_testing], State)
    ),

    ok = meck:expect(
        emqx_channel,
        handle_in,
        fun(_, _) ->
            Channel = channel(),
            {shutdown, [for_testing], Channel}
        end
    ),
    ?assertMatch(
        {stop, {shutdown, [for_testing]}, _NState},
        emqx_connection:with_channel(handle_in, [for_testing], State)
    ),

    ok = meck:expect(
        emqx_channel,
        handle_in,
        fun(_, _) ->
            Channel = channel(),
            {shutdown, [for_testing], ?DISCONNECT_PACKET(), Channel}
        end
    ),
    ?assertMatch(
        {stop, {shutdown, [for_testing]}, _NState},
        emqx_connection:with_channel(handle_in, [for_testing], State)
    ).

t_handle_outgoing(_) ->
    ?assertMatch({ok, _}, emqx_connection:handle_outgoing(?PACKET(?PINGRESP), st())),
    ?assertMatch({ok, _}, emqx_connection:handle_outgoing([?PACKET(?PINGRESP)], st())).

t_handle_info(_) ->
    {ok, Activated} = emqx_connection:handle_info(activate_socket, st()),
    ?assertEqual(running, emqx_connection:info(sockstate, Activated)),
    ?assertMatch(
        {stop, {shutdown, for_testing}, _NStats},
        emqx_connection:handle_info({sock_error, for_testing}, st())
    ),
    ?assertMatch({ok, _NState}, emqx_connection:handle_info(for_testing, st())).

t_activate_socket(_) ->
    State = st(#{}),
    {ok, NStats} = emqx_connection:activate_socket(State),
    ?assertEqual(running, emqx_connection:info(sockstate, NStats)),

    State2 = st(#{sockstate => closed}),
    ?assertEqual({ok, State2}, emqx_connection:activate_socket(State2)).

t_sendq_congestion_trigger(_) ->
    HWM = emqx_config:get_listener_conf(tcp, default, [tcp_options, high_watermark]),
    ok = meck:expect(emqx_channel, handle_signal, fun
        ({connection, congested, _Info}, Channel) ->
            erlang:put(sendq_congested_notified, true),
            {ok, Channel};
        ({connection, decongested, _Info}, Channel) ->
            erlang:put(sendq_decongested_notified, true),
            {ok, Channel};
        (Signal, Channel) ->
            meck:passthrough([Signal, Channel])
    end),
    %% Simulate sendq congestion:
    State0 = st(#{sockstate => running}),
    ok = meck:expect(emqx_transport, getstat, fun(_Sock, Options) ->
        {ok, [{K, round(HWM * 0.8)} || K <- Options]}
    end),
    %% Small packet does not trigger sendq probe:
    {ok, State1} = handle_msg(
        {outgoing, ?PUBLISH_PACKET(?QOS_1, <<"Topic">>, 1, payload(10))},
        State0
    ),
    %% Enough bytes passed through the connection to notice sendq congestion:
    {ok, _Msgs1, State2} = handle_msg(
        {outgoing, ?PUBLISH_PACKET(?QOS_1, <<"Topic">>, 1, payload(HWM div 2))},
        State1
    ),
    ?assertEqual(congested, emqx_connection:info(sockstate, State2)),
    ?assertEqual(true, erlang:get(sendq_congested_notified)),
    %% Simulate sendq got decongested:
    ok = meck:expect(emqx_transport, getstat, fun(_Sock, Options) ->
        {ok, [{K, round(HWM * 0.2)} || K <- Options]}
    end),
    {ok, _Msgs2, State3} = handle_msg({tcp_passive, sock}, State2),
    ?assertEqual(running, emqx_connection:info(sockstate, State3)),
    ?assertEqual(true, erlang:get(sendq_decongested_notified)).

-doc """
A congested connection checks its send queue on a timer, so it resumes delivery
without any other event. The check interval doubles while the queue stays
congested, and starts again at the minimum on the next congestion.
""".
t_sendq_congestion_check_timer(_) ->
    HWM = emqx_config:get_listener_conf(tcp, default, [tcp_options, high_watermark]),
    ok = meck:expect(emqx_channel, handle_signal, fun
        ({connection, Status, _Info}, Channel) when
            Status =:= congested; Status =:= decongested
        ->
            self() ! {signal, Status},
            {ok, Channel};
        (Signal, Channel) ->
            meck:passthrough([Signal, Channel])
    end),
    SetSendPend = fun(Ratio) ->
        meck:expect(emqx_transport, getstat, fun(_Sock, Options) ->
            {ok, [{K, round(HWM * Ratio)} || K <- Options]}
        end)
    end,
    ok = SetSendPend(0.8),
    {ok, _, State1} = handle_msg(
        {outgoing, ?PUBLISH_PACKET(?QOS_1, <<"Topic">>, 1, payload(HWM div 2))},
        st(#{sockstate => running})
    ),
    ?assertEqual(congested, emqx_connection:info(sockstate, State1)),
    ?assertEqual(congested, receive_signal()),
    %% The send queue is still congested at the first check: the timer starts again.
    {ok, [], State2} = handle_msg(receive_check_sendq_timeout(100), State1),
    ?assertEqual(congested, emqx_connection:info(sockstate, State2)),
    ok = SetSendPend(0.2),
    {ok, [], State3} = handle_msg(receive_check_sendq_timeout(200), State2),
    ?assertEqual(running, emqx_connection:info(sockstate, State3)),
    ?assertEqual(decongested, receive_signal()),
    ?assertEqual(
        none,
        receive
            {timeout, _, {check_sendq, _}} = Timeout -> Timeout
        after 300 -> none
        end
    ),
    %% The next congestion starts again at the minimum interval.
    ok = SetSendPend(0.8),
    {ok, _, State4} = handle_msg(
        {outgoing, ?PUBLISH_PACKET(?QOS_1, <<"Topic">>, 1, payload(HWM div 2))},
        State3
    ),
    ?assertEqual(congested, receive_signal()),
    {ok, [], _} = handle_msg(receive_check_sendq_timeout(100), State4).

-doc """
The send queue check interval does not grow above its maximum.
""".
t_sendq_check_interval_max(_) ->
    HWM = emqx_config:get_listener_conf(tcp, default, [tcp_options, high_watermark]),
    ok = meck:expect(emqx_transport, getstat, fun(_Sock, Options) ->
        {ok, [{K, round(HWM * 0.8)} || K <- Options]}
    end),
    TRef = make_ref(),
    State = st(#{sockstate => TRef}),
    {ok, [], _} = handle_msg({timeout, TRef, {check_sendq, 1600}}, State),
    {timeout, _, {check_sendq, 1600}} = receive_check_sendq_timeout(1600).

-doc """
A timer message of the earlier `check_sendq` form runs a send queue check.
""".
t_sendq_check_legacy_timer(_) ->
    HWM = emqx_config:get_listener_conf(tcp, default, [tcp_options, high_watermark]),
    ok = meck:expect(emqx_transport, getstat, fun(_Sock, Options) ->
        {ok, [{K, round(HWM * 0.8)} || K <- Options]}
    end),
    TRef = make_ref(),
    {ok, [], State} = handle_msg({timeout, TRef, check_sendq}, st(#{sockstate => TRef})),
    ?assertEqual(congested, emqx_connection:info(sockstate, State)),
    {ok, [], _} = handle_msg(receive_check_sendq_timeout(200), State).

-doc """
A check timer that fires after the send queue was decongested does not change
the connection state.
""".
t_sendq_check_stale_timer(_) ->
    State = st(#{sockstate => running}),
    ?assertEqual({ok, State}, handle_msg({timeout, make_ref(), {check_sendq, 100}}, State)).

-doc """
A connection in the `congested` state of the code before the send queue check
timer starts the timer at its next send queue check.
""".
t_sendq_congestion_legacy_state(_) ->
    HWM = emqx_config:get_listener_conf(tcp, default, [tcp_options, high_watermark]),
    ok = meck:expect(emqx_transport, getstat, fun(_Sock, Options) ->
        {ok, [{K, round(HWM * 0.8)} || K <- Options]}
    end),
    {ok, _, State} = handle_msg({tcp_passive, sock}, st(#{sockstate => congested})),
    ?assertEqual(congested, emqx_connection:info(sockstate, State)),
    {ok, [], _} = handle_msg(receive_check_sendq_timeout(100), State).

-doc """
When the socket is a port, an outgoing packet goes through `async_send/3`
with `nosuspend`, and the synchronous send is not called.
""".
t_async_send_used(_) ->
    ok = meck:expect(emqx_transport, async_send, fun(_Sock, _Data, [nosuspend]) ->
        count_call(async_send)
    end),
    ok = meck:expect(emqx_transport, send, fun(_Sock, _Data) -> count_call(send) end),
    ?assertMatch({ok, _}, handle_msg({outgoing, ?PACKET(?PINGRESP)}, st_async())),
    ?assertEqual({1, 0}, {call_count(async_send), call_count(send)}).

-doc """
When `async_send/3` returns `{error, busy}`, the packet is sent once with
the synchronous send.
""".
t_async_send_busy_falls_back(_) ->
    ok = meck:expect(emqx_transport, async_send, fun(_Sock, _Data, _Opts) ->
        ok = count_call(async_send),
        {error, busy}
    end),
    ok = meck:expect(emqx_transport, send, fun(_Sock, _Data) -> count_call(send) end),
    ?assertMatch({ok, _}, handle_msg({outgoing, ?PACKET(?PINGRESP)}, st_async())),
    ?assertEqual({1, 1}, {call_count(async_send), call_count(send)}).

-doc """
When the socket is not a port (TLS, QUIC), an outgoing packet uses the
synchronous send only.
""".
t_async_send_not_port_uses_send(_) ->
    ok = meck:expect(emqx_transport, async_send, fun(_Sock, _Data, _Opts) ->
        count_call(async_send)
    end),
    ok = meck:expect(emqx_transport, send, fun(_Sock, _Data) -> count_call(send) end),
    ?assertMatch({ok, _}, handle_msg({outgoing, ?PACKET(?PINGRESP)}, st())),
    ?assertEqual({0, 1}, {call_count(async_send), call_count(send)}).

-doc """
An `ok` reply of an asynchronous send changes nothing, in both reply shapes.
""".
t_handle_msg_inet_reply_ok(_) ->
    ?assertEqual(ok, handle_msg({inet_reply, sock, ok, send_async}, st_async())),
    ?assertEqual(ok, handle_msg({inet_reply, sock, ok}, st_async())).

-doc """
A `timeout` error reply of an asynchronous send stops the connection with
`send_timeout`.
""".
t_handle_msg_inet_reply_timeout(_) ->
    ?assertMatch(
        {stop, {shutdown, send_timeout}, _},
        emqx_connection:process_msg({inet_reply, sock, {error, timeout}, send_async}, st_async())
    ).

-doc """
A `closed` error reply of an asynchronous send closes the socket.
""".
t_handle_msg_inet_reply_closed(_) ->
    {ok, St} = handle_msg({inet_reply, sock, {error, closed}, send_async}, st_async()),
    ?assertEqual(closed, emqx_connection:info(sockstate, St)).

t_close_socket(_) ->
    State = emqx_connection:close_socket(st(#{sockstate => closed})),
    ?assertEqual(closed, emqx_connection:info(sockstate, State)),
    State1 = emqx_connection:close_socket(st()),
    ?assertEqual(closed, emqx_connection:info(sockstate, State1)).

t_system_code_change(_) ->
    State = st(),
    ?assertEqual({ok, State}, emqx_connection:system_code_change(State, [], [], [])).

t_start_link_ok(_) ->
    with_conn(fun(CPid) -> state = element(1, sys:get_state(CPid)) end).

t_start_link_exit_on_wait(_) ->
    ok = exit_on_wait_error(enotconn, normal),
    ok = exit_on_wait_error(einval, normal),
    ok = exit_on_wait_error(closed, normal),
    ok = exit_on_wait_error(timeout, {shutdown, ssl_upgrade_timeout}),
    ok = exit_on_wait_error(enetdown, {shutdown, enetdown}).

-doc """
A wait error that is not an atom exits with a reason that the listener counts:
`{ssl_error, _}` is unchanged, a TLS alert counts under its kind, and any other
error counts under `sock_error`.
""".
t_start_link_exit_on_wait_countable(_) ->
    SslError = {ssl_error, {tls_alert, {unknown_ca, "TLS server: ..."}}},
    ok = exit_on_wait_error(SslError, {shutdown, SslError}),
    Alert = {tls_alert, {user_canceled, "TLS server: ..."}},
    ok = exit_on_wait_error(
        Alert, {shutdown, #{shutdown_count => user_canceled, reason => Alert}}
    ),
    ProxyError = {invalid_proxy_info, <<"GET / HTTP/1.1\r\n">>},
    ok = exit_on_wait_error(
        ProxyError, {shutdown, #{shutdown_count => sock_error, reason => ProxyError}}
    ).

t_start_link_exit_on_activate(_) ->
    ok = exit_on_activate_error(enotconn, normal),
    ok = exit_on_activate_error(einval, normal),
    ok = exit_on_activate_error(closed, normal),
    ok = exit_on_activate_error(econnreset, {shutdown, econnreset}).

t_get_conn_info(_) ->
    with_conn(fun(CPid) ->
        #{conninfo := ConnInfo} = emqx_connection:info(CPid),
        ?assertMatch(
            #{
                peername := {{127, 0, 0, 1}, 3456},
                sockname := {{127, 0, 0, 1}, 1883},
                socktype := tcp
            },
            ConnInfo
        )
    end).

t_oom_shutdown(init, Config) ->
    ok = snabbkaffe:stop(),
    ok = snabbkaffe:start_trace(),
    ok = meck:new(emqx_connection_util, [non_strict, passthrough, no_history, no_link]),
    meck:expect(
        emqx_connection_util,
        check_oom,
        fun(_) -> {shutdown, "fake_oom"} end
    ),
    Config;
t_oom_shutdown('end', _Config) ->
    snabbkaffe:stop(),
    meck:unload(emqx_connection_util),
    ok.

t_oom_shutdown(_) ->
    Opts = #{trap_exit => true},
    with_conn(
        fun(Pid) ->
            Pid ! {tcp_passive, foo},
            {ok, _} = ?block_until(#{?snk_kind := check_oom_shutdown}, 1000),
            {ok, _} = ?block_until(#{?snk_kind := terminate}, 100),
            Trace = snabbkaffe:collect_trace(),
            ?assertEqual(1, length(?of_kind(terminate, Trace))),
            receive
                {'EXIT', Pid, Reason} ->
                    ?assertEqual({shutdown, "fake_oom"}, Reason)
            after 1000 ->
                error(timeout)
            end,
            ?assertNot(erlang:is_process_alive(Pid))
        end,
        Opts
    ),
    ok.

t_cancel_congestion_alarm(_) ->
    Opts = #{trap_exit => false},
    ok = meck:expect(
        emqx_transport,
        getstat,
        fun
            (_Sock, [send_pend]) ->
                %% simulate congestion
                {ok, [{send_pend, 999}]};
            (_Sock, Options) ->
                {ok, [{K, 0} || K <- Options]}
        end
    ),
    with_conn(
        fun(Pid) ->
            State = sys:get_state(Pid),
            %% precondition
            Zone = emqx_connection:info({channel, zone}, State),
            false = emqx_config:get_zone_conf(Zone, [conn_congestion, enable_alarm]),
            %% should not raise errors
            ok = emqx_congestion:maybe_alarm_conn_congestion(emqx_connection, State),
            %% should not raise errors either
            ok = emqx_congestion:cancel_alarms(emqx_connection, State),
            ok
        end,
        Opts
    ),
    ok.

%%--------------------------------------------------------------------
%% Helper functions
%%--------------------------------------------------------------------

exit_on_wait_error(SockErr, Reason) ->
    ok = meck:expect(
        emqx_transport,
        wait,
        fun(_Sock) ->
            {error, SockErr}
        end
    ),
    with_conn(
        fun(CPid) ->
            timer:sleep(100),
            trap_exit(CPid, Reason)
        end,
        #{trap_exit => true}
    ).

exit_on_activate_error(SockErr, Reason) ->
    ok = meck:expect(
        emqx_transport,
        setopts,
        fun(_Sock, _Opts) ->
            {error, SockErr}
        end
    ),
    with_conn(
        fun(CPid) ->
            timer:sleep(100),
            trap_exit(CPid, Reason)
        end,
        #{trap_exit => true}
    ).

with_conn(TestFun) ->
    with_conn(TestFun, #{trap_exit => false}).

with_conn(TestFun, Opts) when is_map(Opts) ->
    TrapExit = maps:get(trap_exit, Opts, false),
    process_flag(trap_exit, TrapExit),
    {ok, CPid} = emqx_connection:start_link(
        emqx_transport,
        sock,
        maps:merge(
            Opts,
            #{
                zone => default,
                limiter => undefined,
                listener => {tcp, default}
            }
        )
    ),
    TestFun(CPid),
    TrapExit orelse emqx_connection:stop(CPid),
    ok.

trap_exit(Pid, Reason) ->
    receive
        {'EXIT', Pid, Reason} -> ok;
        {'EXIT', Pid, Other} -> error({unexpect_exit, Other})
    after 100 -> error({expect_exit, Reason})
    end.

make_frame(Packet) ->
    iolist_to_binary(emqx_frame:serialize(Packet)).

payload(Len) -> iolist_to_binary(lists:duplicate(Len, 1)).

receive_signal() ->
    receive
        {signal, Status} -> Status
    after 0 ->
        ct:fail(no_signal)
    end.

receive_check_sendq_timeout(Interval) ->
    receive
        {timeout, _TRef, {check_sendq, Interval}} = Timeout -> Timeout
    after Interval + 1000 ->
        ct:fail({no_check_sendq_timeout, Interval})
    end.

%% Connection state whose socket is a TCP port, for the asynchronous send.
%% The port closes when the test case process exits.
st_async() ->
    {ok, LSock} = gen_tcp:listen(0, []),
    st(#{socket => LSock}).

count_call(Name) ->
    _ = put({call_count, Name}, call_count(Name) + 1),
    ok.

call_count(Name) ->
    case get({call_count, Name}) of
        undefined -> 0;
        N -> N
    end.

st() -> st(#{}, #{}).

%% Connection state whose parser has already accepted a CONNECT, so that the
%% packets after it are parsed as usual.
st_after_connect() ->
    Connect = iolist_to_binary(emqx_frame:serialize(?CONNECT_PACKET(#mqtt_packet_connect{}))),
    {1, [_], St} = emqx_connection:parse_incoming(Connect, st()),
    St.

st(InitFields) when is_map(InitFields) ->
    st(InitFields, #{}).
st(InitFields, ChannelFields) when is_map(InitFields) ->
    St0 = emqx_connection:init_state(emqx_transport, sock, #{
        zone => default,
        limiter => undefined,
        listener => {tcp, default}
    }),
    St = emqx_connection:set_field(stats_timer, {idle, make_ref()}, St0),
    maps:fold(
        fun(N, V, S) -> emqx_connection:set_field(N, V, S) end,
        emqx_connection:set_field(channel, channel(ChannelFields), St),
        InitFields
    ).

channel() -> channel(#{}).
channel(InitFields) ->
    ConnInfo = #{
        socktype => tcp,
        peername => {{127, 0, 0, 1}, 3456},
        sockname => {{127, 0, 0, 1}, 18083},
        conn_mod => emqx_connection,
        proto_name => <<"MQTT">>,
        proto_ver => ?MQTT_PROTO_V5,
        clean_start => true,
        keepalive => 30,
        clientid => <<"clientid">>,
        username => <<"username">>,
        receive_maximum => 100,
        expiry_interval => 0
    },
    ClientInfo = #{
        zone => default,
        listener => 'tcp:default',
        protocol => mqtt,
        peerhost => {127, 0, 0, 1},
        clientid => <<"clientid">>,
        username => <<"username">>,
        is_superuser => false,
        mountpoint => undefined
    },
    Session = emqx_session:create(
        ClientInfo,
        #{receive_maximum => 0, expiry_interval => 1000},
        _WillMsg = undefined
    ),
    maps:fold(
        fun(Field, Value, Channel) ->
            emqx_channel:set_field(Field, Value, Channel)
        end,
        emqx_channel:init(ConnInfo, #{
            zone => default,
            limiter => undefined,
            listener => {tcp, default}
        }),
        maps:merge(
            #{
                clientinfo => ClientInfo,
                session => Session,
                conn_state => connected
            },
            InitFields
        )
    ).

handle_msg(Msg, St) -> emqx_connection:handle_msg(Msg, St).

handle_call(Pid, Call, St) -> emqx_connection:handle_call(Pid, Call, St).
