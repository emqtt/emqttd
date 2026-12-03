%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_sn_protocol_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-import(
    emqx_gateway_test_utils,
    [
        request/2,
        request/3
    ]
).

-include("emqx_mqttsn.hrl").

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/emqx_session_mem.hrl").

-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-define(HOST, {127, 0, 0, 1}).
-define(PORT, 1884).

-define(LOG(Format, Args), ct:log("TEST: " ++ Format, Args)).
-define(MAX_PRED_TOPIC_ID, ?SN_MAX_PREDEF_TOPIC_ID).
-define(PREDEF_TOPIC_ID1, 1).
-define(PREDEF_TOPIC_ID2, 2).
-define(PREDEF_TOPIC_NAME1, <<"/predefined/topic/name/hello">>).
-define(PREDEF_TOPIC_NAME2, <<"/predefined/topic/name/nice">>).
-define(DEFAULT_PREDEFINED_TOPICS, [
    #{<<"id">> => ?PREDEF_TOPIC_ID1, <<"topic">> => ?PREDEF_TOPIC_NAME1},
    #{<<"id">> => ?PREDEF_TOPIC_ID2, <<"topic">> => ?PREDEF_TOPIC_NAME2}
]).

% FLAG NOT USED
-define(FNU, 0).

-define(DUP(FLAG), (FLAG):1).

%% erlang:system_time should be unique and random enough
-define(CLIENTID,
    iolist_to_binary([
        atom_to_list(?FUNCTION_NAME),
        "-",
        integer_to_list(erlang:system_time())
    ])
).

-elvis([{elvis_style, dont_repeat_yourself, disable}]).

%% Sentinel used to assert that `clientinfo_override.password' is not leaked to
%% the logs on connection startup failures.
-define(CLIENTINFO_OVERRIDE_PASSWORD, "clientinfo-override-sentinel-pw").

-define(CONF_DEFAULT, <<
    "gateway.mqttsn {\n"
    "  gateway_id = 1\n"
    "  broadcast = true\n"
    "  enable_qos3 = true\n"
    "  predefined = [\n"
    "    { id = 1,\n"
    "      topic = \"/predefined/topic/name/hello\"\n"
    "    },\n"
    "    { id = 2,\n"
    "      topic = \"/predefined/topic/name/nice\"\n"
    "    }\n"
    "  ]\n"
    "  clientinfo_override {\n"
    "    username = \"user1\"\n"
    "    password = \""
    ?CLIENTINFO_OVERRIDE_PASSWORD
    "\"\n"
    "  }\n"
    "  listeners.udp.default {\n"
    "    bind = 1884\n"
    "  }\n"
    "}\n"
>>).

-define(CONF_DTLS, <<
    "\n"
    "gateway.mqttsn {"
    "  listeners.dtls.default {\n"
    "    bind = 1885\n"
    "    dtls_options {\n"
    "      cacertfile = \"${cacertfile}\"\n"
    "      certfile = \"${certfile}\"\n"
    "      keyfile = \"${keyfile}\"\n"
    "    }\n"
    "  }\n"
    "  listeners.dtls.mtls {\n"
    "    bind = 1886\n"
    "    dtls_options {\n"
    "      cacertfile = \"${cacertfile}\"\n"
    "      certfile = \"${certfile}\"\n"
    "      keyfile = \"${keyfile}\"\n"
    "      verify = verify_peer\n"
    "      fail_if_no_peer_cert = true\n"
    "    }\n"
    "  }\n"
    "}\n"
>>).

%%--------------------------------------------------------------------
%% Setups
%%--------------------------------------------------------------------

%% TODO
%% Cover delivery rate limits through retry_dequeue timers, ACKs and
%% sleep/wakeup. Gateway configuration does not expose delivery rate limits
%% or register session limiter groups.

all() ->
    ProfileTests = hardened_profile_tests(),
    (emqx_common_test_helpers:all(?MODULE) -- ProfileTests) ++ [{group, hardened}].

groups() ->
    [{hardened, [], hardened_profile_tests()}].

hardened_profile_tests() ->
    [
        t_publish_negqos_idle_requires_authn_in_hardened_profile,
        t_publish_negqos_idle_allows_authn_in_hardened_profile,
        t_publish_negqos_idle_rejects_bad_authn_in_hardened_profile
    ].

init_per_suite(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Root = emqx_cth_tls:gen_cert(#{key => ec, issuer => root}),
    Server = emqx_cth_tls:gen_cert(#{key => ec, issuer => Root}),
    Client1 = emqx_cth_tls:gen_cert(#{
        key => ec,
        issuer => Root,
        subject => #{name => "Client1"}
    }),
    Client1Reissued = emqx_cth_tls:gen_cert(#{
        key => ec,
        issuer => Root,
        subject => #{name => "Client1"}
    }),
    Client2 = emqx_cth_tls:gen_cert(#{
        key => ec,
        issuer => Root,
        subject => #{name => "Client2"}
    }),
    {CACertfile, _} = emqx_cth_tls:write_cert(PrivDir, Root),
    {Certfile, Keyfile} = emqx_cth_tls:write_cert(PrivDir, Server),
    {ClientCertfile1, ClientKeyfile1} = emqx_cth_tls:write_cert(PrivDir, "client1", Client1),
    {ClientCertfile1Reissued, ClientKeyfile1Reissued} =
        emqx_cth_tls:write_cert(PrivDir, "client1-reissued", Client1Reissued),
    {ClientCertfile2, ClientKeyfile2} = emqx_cth_tls:write_cert(PrivDir, "client2", Client2),
    Conf = emqx_template:render_strict(
        emqx_template:parse([?CONF_DEFAULT, ?CONF_DTLS]),
        #{
            cacertfile => CACertfile,
            certfile => Certfile,
            keyfile => Keyfile
        }
    ),
    Apps = emqx_cth_suite:start(
        [
            {emqx_conf, Conf},
            emqx_gateway,
            emqx_auth,
            emqx_management,
            emqx_common_test_http:emqx_dashboard()
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [
        {suite_apps, Apps},
        {cacertfile, CACertfile},
        {client_certfile1, ClientCertfile1},
        {client_keyfile1, ClientKeyfile1},
        {client_certfile1_reissued, ClientCertfile1Reissued},
        {client_keyfile1_reissued, ClientKeyfile1Reissued},
        {client_certfile2, ClientCertfile2},
        {client_keyfile2, ClientKeyfile2}
        | Config
    ].

end_per_suite(Config) ->
    {ok, _} = emqx:remove_config([gateway, mqttsn]),
    emqx_common_test_http:delete_default_app(),
    emqx_cth_suite:stop(?config(suite_apps, Config)).

init_per_group(hardened, Config) ->
    ok = emqx_common_test_helpers:set_security_profile("hardened"),
    [{security_profile, hardened} | Config].

end_per_group(hardened, _Config) ->
    emqx_common_test_helpers:clear_security_profile().

init_per_testcase(_TestCase, Config) ->
    ok = emqx_gateway_test_utils:disable_gateway_auth(<<"mqttsn">>),
    snabbkaffe:start_trace(),
    Config.

end_per_testcase(_TestCase, _Config) ->
    emqx_common_test_helpers:call_janitor(),
    snabbkaffe:stop(),
    ok.

update_mqttsn_with_subs_resume_on() ->
    Conf = emqx:get_raw_config([gateway, mqttsn]),
    emqx_gateway_conf:update_gateway(
        mqttsn,
        Conf#{<<"subs_resume">> => <<"true">>}
    ).

update_mqttsn_with_subs_resume_off() ->
    Conf = emqx:get_raw_config([gateway, mqttsn]),
    emqx_gateway_conf:update_gateway(
        mqttsn,
        Conf#{<<"subs_resume">> => <<"false">>}
    ).

update_mqttsn_with_neg_qos_on() ->
    Conf = emqx:get_raw_config([gateway, mqttsn]),
    emqx_gateway_conf:update_gateway(
        mqttsn,
        Conf#{<<"enable_qos3">> => <<"true">>}
    ).

update_mqttsn_with_neg_qos_off() ->
    Conf = emqx:get_raw_config([gateway, mqttsn]),
    emqx_gateway_conf:update_gateway(
        mqttsn,
        Conf#{<<"enable_qos3">> => <<"false">>}
    ).

update_mqttsn_with_mountpoint(Mp) ->
    Conf = emqx:get_raw_config([gateway, mqttsn]),
    emqx_gateway_conf:update_gateway(
        mqttsn,
        Conf#{<<"mountpoint">> => Mp}
    ).

update_mqttsn_with_predefined_topics(Topics) ->
    Conf = emqx:get_raw_config([gateway, mqttsn]),
    emqx_gateway_conf:update_gateway(
        mqttsn,
        Conf#{<<"predefined">> => Topics}
    ).

default_config() ->
    ?CONF_DEFAULT.

%%--------------------------------------------------------------------
%% Test cases
%%--------------------------------------------------------------------

%%--------------------------------------------------------------------
%% Connect

t_connect(_) ->
    SockName = {'mqttsn:udp:default', 1884},
    ?assertEqual(true, lists:keymember(SockName, 1, esockd:listeners())),

    emqx_gateway_test_utils:meck_emqx_hook_calls(),

    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, <<"client_id_test1">>),

    %% assert: client.connect hook is called
    ?assertMatch(
        ['client.connect' | _],
        emqx_gateway_test_utils:collect_emqx_hooks_calls()
    ),

    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    %% assert: mqttsn gateway will ack disconnect msg with DISCONNECT packet
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

-doc """
A connected MQTT-SN client sending a second CONNECT from the same UDP source
port must be rejected with a DISCONNECT, not crash the connection process.
Regression test for the case_clause in emqx_gateway_conn:with_channel/3 when
emqx_mqttsn_channel returned {error, unexpected_connect, _}.
""".
t_duplicate_connect(_) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, <<"client_id_dup_connect">>),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    %% second CONNECT from the same source port must not crash the gateway
    send_connect_msg(Socket, <<"client_id_dup_connect">>),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_connack_unknown_return_code(_) ->
    assert_connack_rejection(?CLIENTID, 16#7F, unknown_error).

t_connack_invalid_topic_id(_) ->
    assert_connack_rejection(?CLIENTID, ?SN_RC_INVALID_TOPIC_ID, rejected_invalid_topic_id).

t_connack_congestion(_) ->
    assert_connack_rejection(?CLIENTID, ?SN_RC_CONGESTION, rejected_congestion).

assert_connack_rejection(ClientId, ReturnCode, ExpectedReason) ->
    ConnectHook = {?MODULE, reject_connect, [ClientId, ReturnCode]},
    ConnackHook = {?MODULE, collect_connack, [ClientId, self()]},
    {ok, Socket} = gen_udp:open(0, [binary]),
    ok = emqx_hooks:put('client.connect', ConnectHook, ?HP_HIGHEST),
    ok = emqx_hooks:put('client.connack', ConnackHook, ?HP_HIGHEST),
    try
        {ConnPid, {ok, Event}} = ?wait_async_action(
            begin
                send_connect_msg(Socket, ClientId),
                ?assertEqual(<<3, ?SN_CONNACK, ReturnCode>>, receive_response(Socket)),
                receive
                    {connack, ClientId, Pid, Reason} ->
                        ?assertEqual(ExpectedReason, Reason),
                        Pid
                after 5000 ->
                    ct:fail(connack_hook_not_called)
                end
            end,
            #{
                ?snk_kind := conn_process_terminated,
                reason := {shutdown, ExpectedReason}
            },
            5000
        ),
        ?assertMatch(
            #{
                ?snk_meta := #{pid := ConnPid},
                reason := {shutdown, ExpectedReason}
            },
            Event
        )
    after
        emqx_hooks:del('client.connect', ConnectHook),
        emqx_hooks:del('client.connack', ConnackHook),
        gen_udp:close(Socket)
    end.

reject_connect(#{clientid := ClientId}, _ConnProps, ClientId, ReturnCode) ->
    {stop, {error, ReturnCode}};
reject_connect(_ConnInfo, _ConnProps, _ClientId, _ReturnCode) ->
    ok.

collect_connack(#{clientid := ClientId}, Reason, _ConnProps, ClientId, TestPid) ->
    TestPid ! {connack, ClientId, self(), Reason},
    ok;
collect_connack(_ConnInfo, _Reason, _ConnProps, _ClientId, _TestPid) ->
    ok.

t_disconnect_during_will_handshake(_) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg_with_will(Socket, 16#D1CA, <<"C7kauljMB4IdlKbGdf">>),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),

    send_disconnect_msg(Socket, 16#45DA),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_register_during_will_handshake(_) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg_with_will(Socket, 16#5143, <<"$0P$griMwmaT">>),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),

    send_register_msg(Socket, <<"MwjOO">>, 16#5A63),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_during_will_handshake(_) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg_with_will(Socket, 16#5143, <<"publish-before-will">>),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),

    send_publish_msg_normal_topic(Socket, ?QOS_0, 16#5A64, 1, <<"payload">>),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_willmsg_before_willtopic(_) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg_with_will(Socket, 16#5143, <<"willmsg-before-topic">>),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),

    send_willmsg_msg(Socket, <<"payload">>),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_update_not_restart_listener(_) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    update_mqttsn_with_mountpoint(<<"mp/">>),

    MsgId = 1,
    TopicId = ?MAX_PRED_TOPIC_ID + 1,
    TopicName1 = <<"abcD">>,
    send_register_msg(Socket, TopicName1, MsgId),
    %% send successfully means the listener is not restarted
    ?assertEqual(<<7, ?SN_REGACK, TopicId:16, MsgId:16, 0:8>>, receive_response(Socket)),

    update_mqttsn_with_mountpoint(<<>>),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_auth_expire(_) ->
    SockName = {'mqttsn:udp:default', 1884},
    ?assertEqual(true, lists:keymember(SockName, 1, esockd:listeners())),

    ok = meck:new(emqx_access_control, [passthrough, no_history]),
    ok = meck:expect(
        emqx_access_control,
        authenticate,
        fun(_) ->
            {ok, #{is_superuser => false, expire_at => erlang:system_time(millisecond) + 100}}
        end
    ),
    ClientId = atom_to_binary(?FUNCTION_NAME),

    {ok, {ok, Event}} =
        ?wait_async_action(
            begin
                {ok, Socket} = gen_udp:open(0, [binary]),
                send_connect_msg(Socket, ClientId),
                ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

                ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
                gen_udp:close(Socket)
            end,
            #{?snk_kind := conn_process_terminated},
            15_000
        ),
    ?assertMatch(
        #{
            ?snk_kind := conn_process_terminated,
            clientid := ClientId,
            reason := {shutdown, expired}
        },
        Event
    ),
    meck:unload().

t_first_disconnect(_) ->
    SockName = {'mqttsn:udp:default', 1884},
    ?assertEqual(true, lists:keymember(SockName, 1, esockd:listeners())),

    {ok, Socket} = gen_udp:open(0, [binary]),
    send_disconnect_msg(Socket, undefined),

    %% assert: mqttsn gateway will ack disconnect msg with DISCONNECT packet
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_connect_dtls(Config) ->
    ?retrying(Config, 3, fun do_t_connect_dtls/1).

do_t_connect_dtls(Config) ->
    SockName = {'mqttsn:dtls:default', 1885},
    ?assertEqual(true, lists:keymember(SockName, 1, esockd:listeners())),

    ClientOpts = [
        binary,
        {active, false},
        {protocol, dtls},
        {cacertfile, ?config(cacertfile, Config)}
        | emqx_common_test_helpers:ssl_verify_fun_allow_any_host()
    ],
    {ok, Socket} = ssl:connect(?HOST, 1885, ClientOpts, 1000),
    try
        ok = ssl:send(Socket, make_connect_msg(?CLIENTID, 1)),
        ?assertEqual({ok, <<3, ?SN_CONNACK, 0>>}, ssl:recv(Socket, 0, 1000)),

        ok = ssl:send(Socket, make_disconnect_msg(undefined)),
        ?assertEqual({ok, <<2, ?SN_DISCONNECT>>}, ssl:recv(Socket, 0, 1000))
    after
        _ = ssl:close(Socket)
    end.

t_asleep_pingreq_dtls_without_peer_cert_resumes(Config) ->
    ClientId = <<"asleep-dtls-without-peer-cert">>,
    SleepDuration = 5,
    ClientOpts = dtls_client_opts(Config, []),
    {ok, Socket1} = ssl:connect(?HOST, 1885, ClientOpts, 1000),
    {ok, Socket2} = ssl:connect(?HOST, 1885, ClientOpts, 1000),
    try
        ok = ssl:send(Socket1, make_connect_msg(ClientId, 0)),
        ?assertEqual({ok, <<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>}, ssl:recv(Socket1, 0, 1000)),
        ok = ssl:send(Socket1, make_disconnect_msg(SleepDuration)),
        ?assertEqual({ok, <<2, ?SN_DISCONNECT>>}, ssl:recv(Socket1, 0, 1000)),

        ok = ssl:send(Socket2, make_pingreq_msg(ClientId)),
        ?assertEqual({ok, <<2, ?SN_PINGRESP>>}, ssl:recv(Socket2, 0, 1000))
    after
        _ = ssl:close(Socket1),
        _ = ssl:close(Socket2),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId)
    end.

t_asleep_pingreq_dtls_mtls_identity(Config) ->
    %% The gateway answers a refused resume with DISCONNECT and then closes.
    %% Over DTLS the close can reach the client first, see t_connect_dtls.
    ?retrying(Config, 3, fun do_t_asleep_pingreq_dtls_mtls_identity/1).

do_t_asleep_pingreq_dtls_mtls_identity(Config) ->
    ClientId = ?CLIENTID,
    TopicName = <<"asleep/dtls/mtls/identity">>,
    SleepDuration = 5,
    MsgId = 36,
    QoS = 1,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    Payload = <<"queued-before-mtls-wakeup">>,
    ClientOpts1 = dtls_client_opts(
        Config,
        [
            {certfile, ?config(client_certfile1, Config)},
            {keyfile, ?config(client_keyfile1, Config)}
        ]
    ),
    ClientOptsReissued = dtls_client_opts(
        Config,
        [
            {certfile, ?config(client_certfile1_reissued, Config)},
            {keyfile, ?config(client_keyfile1_reissued, Config)}
        ]
    ),
    ClientOptsDifferent = dtls_client_opts(
        Config,
        [
            {certfile, ?config(client_certfile2, Config)},
            {keyfile, ?config(client_keyfile2, Config)}
        ]
    ),
    ClientOptsNoCert = dtls_client_opts(Config, []),
    {ok, Socket1} = ssl:connect(?HOST, 1886, ClientOpts1, 1000),
    {ok, Socket2} = ssl:connect(?HOST, 1886, ClientOpts1, 1000),
    {ok, SocketReissued} = ssl:connect(?HOST, 1886, ClientOptsReissued, 1000),
    {ok, Socket3} = ssl:connect(?HOST, 1886, ClientOptsDifferent, 1000),
    {ok, SocketNoCert} = ssl:connect(?HOST, 1885, ClientOptsNoCert, 1000),
    {ok, UdpSocket} = gen_udp:open(0, [binary]),
    try
        ok = ssl:send(Socket1, make_connect_msg(ClientId, 0)),
        ?assertEqual({ok, <<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>}, ssl:recv(Socket1, 0, 1000)),
        ok = ssl:send(Socket1, make_subscribe_msg_normal_topic(QoS, TopicName, MsgId)),
        {ok, SubAck} = ssl:recv(Socket1, 0, 1000),
        <<8, ?SN_SUBACK, _Flags:8, TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>> = SubAck,
        #{conninfo := #{peercert := StoredPeercert}} =
            emqx_gateway_cm:get_chan_info(mqttsn, ClientId),
        ?assert(is_binary(StoredPeercert)),
        ok = ssl:send(Socket1, make_disconnect_msg(SleepDuration)),
        ?assertEqual({ok, <<2, ?SN_DISCONNECT>>}, ssl:recv(Socket1, 0, 1000)),
        _ = emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        timer:sleep(100),

        ok = ssl:send(Socket2, make_pingreq_msg(ClientId)),
        {ok, Published} = ssl:recv(Socket2, 0, 1000),
        PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            Published
        ),
        ok = ssl:send(Socket2, make_puback_msg(TopicId, PubMsgId)),
        ?assertEqual({ok, <<2, ?SN_PINGRESP>>}, ssl:recv(Socket2, 0, 1000)),

        send_pingreq_msg(UdpSocket, ClientId),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(UdpSocket)),

        ok = ssl:send(SocketReissued, make_pingreq_msg(ClientId)),
        ?assertEqual({ok, <<2, ?SN_DISCONNECT>>}, ssl:recv(SocketReissued, 0, 1000)),

        ok = ssl:send(SocketNoCert, make_pingreq_msg(ClientId)),
        ?assertEqual({ok, <<2, ?SN_DISCONNECT>>}, ssl:recv(SocketNoCert, 0, 1000)),

        ok = ssl:send(Socket3, make_pingreq_msg(ClientId)),
        ?assertEqual({ok, <<2, ?SN_DISCONNECT>>}, ssl:recv(Socket3, 0, 1000)),

        ok = ssl:send(Socket2, make_pingreq_msg(ClientId)),
        ?assertEqual({ok, <<2, ?SN_PINGRESP>>}, ssl:recv(Socket2, 0, 1000))
    after
        _ = ssl:close(Socket1),
        _ = ssl:close(Socket2),
        _ = ssl:close(SocketReissued),
        _ = ssl:close(Socket3),
        _ = ssl:close(SocketNoCert),
        gen_udp:close(UdpSocket),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId)
    end.

%% A failing DTLS handshake makes the connection process terminate abnormally,
%% and the connection arguments (which carry `clientinfo_override') are printed
%% verbatim in the supervisor offender report. The override password is a
%% credential, so it must never show up in the logs.
%% Regression test for https://github.com/emqx/emqx-dev-team-tasks/issues/442
t_dtls_handshake_failure_does_not_log_clientinfo_override_password(Config) ->
    Sentinel = list_to_binary(?CLIENTINFO_OVERRIDE_PASSWORD),
    HandlerId = dtls_secret_log_capture,
    ok = logger:add_handler(HandlerId, ?MODULE, #{
        level => info,
        config => #{owner => self()},
        filters => [],
        filter_default => log
    }),
    PrevLevel = emqx_logger:get_primary_log_level(),
    ok = emqx_logger:set_primary_log_level(info),
    try
        %% The `mtls' listener requires a client certificate, so connecting without
        %% one fails the handshake on the server side.
        NoCertOpts = dtls_client_opts(Config, []),
        _ =
            case ssl:connect(?HOST, 1886, NoCertOpts, 1000) of
                {ok, Socket} -> ssl:close(Socket);
                _ -> ok
            end,
        Events = receive_log_events(
            fun(Event) -> log_event_mentions(Event, <<"ssl_error">>) end, 5000
        ),
        %% Sanity check: the handshake failure reports were actually emitted.
        ?assert(lists:any(fun(Event) -> log_event_mentions(Event, <<"ssl_error">>) end, Events)),
        ?assertEqual([], [Event || Event <- Events, log_event_mentions(Event, Sentinel)])
    after
        ok = emqx_logger:set_primary_log_level(PrevLevel),
        _ = logger:remove_handler(HandlerId)
    end.

receive_log_events(Matcher, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    receive_log_events(Matcher, Deadline, []).

receive_log_events(Matcher, Deadline, Acc) ->
    Wait = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        {captured_log, Event} ->
            case Matcher(Event) of
                true -> drain_log_events([Event | Acc]);
                false -> receive_log_events(Matcher, Deadline, [Event | Acc])
            end
    after Wait ->
        drain_log_events(Acc)
    end.

drain_log_events(Acc) ->
    receive
        {captured_log, Event} -> drain_log_events([Event | Acc])
    after 500 ->
        lists:reverse(Acc)
    end.

log_event_mentions(Event, Needle) ->
    Rendered = unicode:characters_to_binary(io_lib:format("~0p", [Event])),
    binary:match(Rendered, Needle) =/= nomatch.

%% Logger handler callback.
log(LogEvent, #{config := #{owner := Owner}}) ->
    Owner ! {captured_log, LogEvent}.

t_asleep_pingreq_resume_uses_live_channel_state(_) ->
    ClientId = <<"asleep-resume-live-state">>,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        [Pid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        Info = emqx_gateway_cm:get_chan_info(mqttsn, ClientId, Pid),
        true = emqx_gateway_cm:set_chan_info(
            mqttsn,
            ClientId,
            Pid,
            Info#{conn_state => asleep}
        ),

        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2)),

        send_pingreq_msg(Socket1, ClientId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket1))
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

-doc """
An unavailable selected candidate causes DISCONNECT without falling back to another channel.
Other sleeping channels remain registered and asleep after the failed resume attempt.
""".
t_asleep_pingreq_resume_uses_selected_candidate_only(_) ->
    ClientId = <<"asleep-resume-selected-candidate-only">>,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    FakePid = spawn(fun() ->
        receive
            stop -> ok
        end
    end),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_disconnect_msg(Socket1, 5),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),
        [LivePid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        ok = meck:new(emqx_gateway_cm_registry, [passthrough, no_history]),
        ok = meck:expect(
            emqx_gateway_cm_registry,
            lookup_channels,
            fun
                (mqttsn, _ClientId1) ->
                    [LivePid, FakePid];
                (Gateway, OtherClientId) ->
                    meck:passthrough([Gateway, OtherClientId])
            end
        ),
        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2)),
        ok = meck:unload(emqx_gateway_cm_registry),
        ?retry(
            50,
            20,
            begin
                [LivePid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
                #{conn_state := asleep} = emqx_gateway_cm:get_chan_info(mqttsn, ClientId, LivePid)
            end
        )
    after
        _ = catch meck:unload(emqx_gateway_cm_registry),
        FakePid ! stop,
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_asleep_pingreq_resume_rejects_malformed_end_reply(_) ->
    ClientId = <<"asleep-resume-malformed-end-reply">>,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_disconnect_msg(Socket1, 5),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),
        [OldPid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        ok = meck:new(emqx_gateway_conn, [passthrough, no_history]),
        ok = meck:expect(
            emqx_gateway_conn,
            call,
            fun
                (OldPid0, {takeover, 'end', {_Owner, _Attempt}}, _Timeout) when
                    OldPid0 =:= OldPid
                ->
                    malformed_end_reply;
                (Pid, Req, Timeout) ->
                    meck:passthrough([Pid, Req, Timeout])
            end
        ),

        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2)),
        ok = meck:unload(emqx_gateway_conn),
        ?retry(
            50,
            20,
            begin
                Pids = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
                ?assertEqual(1, length(Pids)),
                ?assertEqual([OldPid], Pids),
                ?assertEqual(true, is_process_alive(OldPid))
            end
        ),

        send_pingreq_msg(Socket1, ClientId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket1))
    after
        _ = catch meck:unload(emqx_gateway_conn),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_asleep_pingreq_resume_end_timeout_preserves_pending_deliveries(_) ->
    QoS = 1,
    SleepDuration = 5,
    ClientId = <<"asleep-resume-end-timeout">>,
    TopicName = <<"asleep/resume/end-timeout">>,
    Payload = <<"queued-during-end-timeout">>,
    MsgId = 43,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_subscribe_msg_normal_topic(Socket1, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket1),
        <<8, ?SN_SUBACK, _Flags:8, TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>> = SubAck,
        send_disconnect_msg(Socket1, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),
        [OldPid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),

        ok = meck:new(emqx_mqttsn_session, [passthrough, no_history]),
        ok = meck:expect(
            emqx_mqttsn_session,
            resume,
            fun(ClientInfo, Session) ->
                NSession = meck:passthrough([ClientInfo, Session]),
                OldPid ! {deliver, TopicName, emqx_message:make(<<"ct">>, QoS, TopicName, Payload)},
                timer:sleep(50),
                NSession
            end
        ),
        ok = meck:new(emqx_gateway_conn, [passthrough, no_history]),
        ok = meck:expect(
            emqx_gateway_conn,
            call,
            fun
                (OldPid0, {takeover, 'end', {_Owner, _Attempt}}, _Timeout) when
                    OldPid0 =:= OldPid
                ->
                    exit({timeout, {gen_server, call, [OldPid0, takeover_end, _Timeout]}});
                (Pid, Req, Timeout) ->
                    meck:passthrough([Pid, Req, Timeout])
            end
        ),
        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2)),
        ok = meck:unload(emqx_gateway_conn),
        ok = meck:unload(emqx_mqttsn_session),
        ?retry(
            50,
            20,
            begin
                [OldPid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
                #{conn_state := asleep} = emqx_gateway_cm:get_chan_info(mqttsn, ClientId, OldPid)
            end
        ),

        send_pingreq_msg(Socket1, ClientId),
        Published = receive_response(Socket1),
        PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            Published
        ),
        send_puback_msg(Socket1, TopicId, PubMsgId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket1)),
        ?assertEqual(udp_receive_timeout, receive_response(Socket1, 100))
    after
        _ = catch meck:unload(emqx_gateway_conn),
        _ = catch meck:unload(emqx_mqttsn_session),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_asleep_pingreq_resume_does_not_kill_after_watchdog(_) ->
    ClientId = <<"asleep-resume-watchdog-before-end">>,
    TestPid = self(),
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    {ok, Socket3} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_disconnect_msg(Socket1, 5),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),
        [OldPid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        ok = meck:new(emqx_mqttsn_session, [passthrough, no_history]),
        ok = meck:expect(
            emqx_mqttsn_session,
            resume,
            fun(ClientInfo, Session) ->
                TestPid ! {resume_started, self()},
                receive
                    resume_continue ->
                        meck:passthrough([ClientInfo, Session])
                end
            end
        ),

        send_pingreq_msg(Socket2, ClientId),
        ResumePid =
            receive
                {resume_started, Pid} -> Pid
            after 1000 ->
                ct:fail(resume_did_not_start)
            end,
        TRef = resume_takeover_timer(OldPid),
        OldPid ! {timeout, TRef, resume_takeover},
        ResumePid ! resume_continue,
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2)),
        ok = meck:unload(emqx_mqttsn_session),
        ?retry(
            50,
            20,
            begin
                Pids = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
                ?assertEqual([OldPid], Pids),
                ?assertEqual(true, is_process_alive(OldPid))
            end
        ),

        send_pingreq_msg(Socket3, ClientId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket3))
    after
        _ = catch meck:unload(emqx_mqttsn_session),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2),
        gen_udp:close(Socket3)
    end.

t_asleep_pingreq_resume_rpc_failure_returns_disconnect(_) ->
    ClientId = <<"asleep-resume-rpc-failure">>,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_disconnect_msg(Socket1, 5),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),
        [OldPid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        ok = meck:new(emqx_gateway_conn, [passthrough, no_history]),
        ok = meck:expect(
            emqx_gateway_conn,
            call,
            fun
                (OldPid0, {takeover, 'begin', _Owner, ResumeRequest}, _Timeout) when
                    OldPid0 =:= OldPid
                ->
                    ?assertEqual(#{peercert => nossl}, ResumeRequest),
                    exit({nodedown, node(OldPid0)});
                (Pid, Req, Timeout) ->
                    meck:passthrough([Pid, Req, Timeout])
            end
        ),

        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2)),
        ok = meck:unload(emqx_gateway_conn)
    after
        _ = catch meck:unload(emqx_gateway_conn),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_asleep_pingreq_resume_rearms_auth_expiry(_) ->
    ClientId = <<"asleep-resume-auth-expiry">>,
    SleepDuration = 5,
    ExpireAt = erlang:system_time(millisecond) + 1500,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    ok = meck:new(emqx_access_control, [passthrough, no_history]),
    ok = meck:expect(
        emqx_access_control,
        authenticate,
        fun(_) ->
            {ok, #{is_superuser => false, expire_at => ExpireAt}}
        end
    ),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_disconnect_msg(Socket1, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),
        timer:sleep(100),

        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket2)),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2, 2000))
    after
        _ = catch meck:unload(emqx_access_control),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

-doc """
A client logs in and the login returns ACL rules. The client goes to sleep and
wakes up from a new UDP source with a PINGREQ. The channel that resumes the
session applies the same rules.
""".
t_asleep_pingreq_resume_keeps_acl(_) ->
    ClientId = <<"asleep-resume-acl">>,
    SleepDuration = 5,
    QoS = 1,
    Allowed = <<"al">>,
    Denied = <<"dn">>,
    Rules = [emqx_authz_rule:compile({deny, all, publish, [Denied]})],
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    ok = meck:new(emqx_access_control, [passthrough, no_history]),
    ok = meck:expect(
        emqx_access_control,
        authenticate,
        fun(_) ->
            {ok, #{is_superuser => false, acl => #{rules => Rules}}}
        end
    ),
    PubAck = fun(Topic, MsgId, ReturnCode) ->
        <<7, ?SN_PUBACK, Topic/binary, MsgId:16, ReturnCode>>
    end,
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_publish_msg_short_topic(Socket1, QoS, 1, Denied, <<"x">>),
        ?assertEqual(PubAck(Denied, 1, ?SN_RC2_NOT_AUTHORIZE), receive_response(Socket1)),
        send_disconnect_msg(Socket1, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),
        timer:sleep(100),

        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket2)),
        send_publish_msg_short_topic(Socket2, QoS, 2, Allowed, <<"x">>),
        ?assertEqual(PubAck(Allowed, 2, ?SN_RC_ACCEPTED), receive_response(Socket2)),
        send_publish_msg_short_topic(Socket2, QoS, 3, Denied, <<"x">>),
        ?assertEqual(PubAck(Denied, 3, ?SN_RC2_NOT_AUTHORIZE), receive_response(Socket2))
    after
        _ = catch meck:unload(emqx_access_control),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_asleep_pingreq_resume_drains_takeover_deliveries(_) ->
    QoS = 1,
    SleepDuration = 5,
    ClientId = <<"asleep-resume-takeover-deliveries">>,
    TopicName = <<"asleep/resume/takeover-deliveries">>,
    Payload = <<"delivered-during-resume">>,
    MsgId = 38,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    ok = meck:new(emqx_mqttsn_session, [passthrough, no_history]),
    ok = meck:expect(
        emqx_mqttsn_session,
        resume,
        fun(ClientInfo, Session) ->
            NSession = meck:passthrough([ClientInfo, Session]),
            _ = emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
            timer:sleep(50),
            NSession
        end
    ),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_subscribe_msg_normal_topic(Socket1, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket1),
        <<8, ?SN_SUBACK, _Flags:8, TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>> = SubAck,
        send_disconnect_msg(Socket1, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),

        send_pingreq_msg(Socket2, ClientId),
        Published = receive_response(Socket2),
        PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            Published
        ),
        send_puback_msg(Socket2, TopicId, PubMsgId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket2)),
        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket2))
    after
        _ = catch meck:unload(emqx_mqttsn_session),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_asleep_pingreq_resume_rolls_back_on_owner_down(_) ->
    QoS = 1,
    SleepDuration = 5,
    ClientId = <<"asleep-resume-abort">>,
    TopicName = <<"asleep/resume/abort">>,
    Payload = <<"queued-during-failed-resume">>,
    MsgId = 39,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_subscribe_msg_normal_topic(Socket1, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket1),
        <<8, ?SN_SUBACK, _Flags:8, TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>> = SubAck,
        send_disconnect_msg(Socket1, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),

        ok = meck:new(emqx_mqttsn_session, [passthrough, no_history]),
        ok = meck:expect(
            emqx_mqttsn_session,
            resume,
            fun(ClientInfo, Session) ->
                _ = meck:passthrough([ClientInfo, Session]),
                _ = emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
                timer:sleep(50),
                error(forced_resume_failure)
            end
        ),
        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2)),
        ok = meck:unload(emqx_mqttsn_session),
        timer:sleep(100),

        send_pingreq_msg(Socket1, ClientId),
        Published = receive_response(Socket1),
        PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            Published
        ),
        send_puback_msg(Socket1, TopicId, PubMsgId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket1))
    after
        _ = catch meck:unload(emqx_mqttsn_session),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_asleep_pingreq_resume_recovers_after_lost_begin_reply(_) ->
    ClientId = <<"asleep-resume-lost-begin-reply">>,
    SleepDuration = 5,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_disconnect_msg(Socket1, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),
        [OldPid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),

        ok = meck:new(emqx_gateway_conn, [passthrough, no_history]),
        ok = meck:expect(
            emqx_gateway_conn,
            call,
            fun
                (OldPid0, {takeover, 'begin', Owner, ResumeRequest}, _Timeout) when
                    OldPid0 =:= OldPid
                ->
                    Result = meck:passthrough([
                        OldPid0, {takeover, 'begin', Owner, ResumeRequest}, _Timeout
                    ]),
                    ?assertMatch(
                        {ok, #{session := _, conninfo := _, clientinfo := _}},
                        Result
                    ),
                    exit({timeout, simulated_lost_begin_reply});
                (Pid, Req, Timeout) ->
                    meck:passthrough([Pid, Req, Timeout])
            end
        ),

        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2)),
        ok = meck:unload(emqx_gateway_conn),
        timer:sleep(100),
        send_pingreq_msg(Socket1, ClientId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket1))
    after
        _ = catch meck:unload(emqx_gateway_conn),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_subscribe(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId = ?MAX_PRED_TOPIC_ID + 1,
    ReturnCode = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    TopicName1 = <<"abcD">>,
    send_register_msg(Socket, TopicName1, MsgId),
    ?assertEqual(<<7, ?SN_REGACK, TopicId:16, MsgId:16, 0:8>>, receive_response(Socket)),
    send_subscribe_msg_normal_topic(Socket, QoS, TopicName1, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),
    ?assert(lists:member(TopicName1, emqx_broker:topics())),

    send_unsubscribe_msg_normal_topic(Socket, TopicName1, MsgId),
    ?assertEqual(<<4, ?SN_UNSUBACK, MsgId:16>>, receive_response(Socket)),
    timer:sleep(100),
    ?assertNot(lists:member(TopicName1, emqx_broker:topics())),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_subscribe_case01(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId = ?MAX_PRED_TOPIC_ID + 1,
    ReturnCode = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    TopicName1 = <<"abcD">>,
    send_register_msg(Socket, TopicName1, MsgId),
    ?assertEqual(<<7, ?SN_REGACK, TopicId:16, MsgId:16, 0:8>>, receive_response(Socket)),
    send_subscribe_msg_normal_topic(Socket, QoS, TopicName1, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),

    send_unsubscribe_msg_normal_topic(Socket, TopicName1, MsgId),
    ?assertEqual(<<4, ?SN_UNSUBACK, MsgId:16>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    gen_udp:close(Socket).

t_subscribe_case02(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId = ?PREDEF_TOPIC_ID1,
    ReturnCode = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),

    send_connect_msg(Socket, ?CLIENTID),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    Topic1 = ?PREDEF_TOPIC_NAME1,
    send_register_msg(Socket, Topic1, MsgId),
    ?assertEqual(<<7, ?SN_REGACK, TopicId:16, MsgId:16, 0:8>>, receive_response(Socket)),
    send_subscribe_msg_predefined_topic(Socket, QoS, TopicId, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),

    send_unsubscribe_msg_predefined_topic(Socket, TopicId, MsgId),
    ?assertEqual(<<4, ?SN_UNSUBACK, MsgId:16>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    gen_udp:close(Socket).

t_subscribe_case03(_) ->
    Dup = 0,
    QoS = 2,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId = 0,
    ReturnCode = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),

    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_short_topic(Socket, QoS, <<"te">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),

    send_unsubscribe_msg_short_topic(Socket, <<"te">>, MsgId),
    ?assertEqual(<<4, ?SN_UNSUBACK, MsgId:16>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

%% In this case We use predefined topic name to register and subscribe,
%% and expect to receive the corresponding predefined topic id but not a new
%% generated topic id from broker. We design this case to illustrate
%% MQTT-SN Gateway's compatibility of dealing with predefined and normal
%% topics.
%%
%% Once we give more restrictions to different topic id type, this case
%% would be deleted or modified.
t_subscribe_case04(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId = ?PREDEF_TOPIC_ID1,
    ReturnCode = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    Topic1 = ?PREDEF_TOPIC_NAME1,
    send_register_msg(Socket, Topic1, MsgId),
    ?assertEqual(<<7, ?SN_REGACK, TopicId:16, MsgId:16, 0:8>>, receive_response(Socket)),
    send_subscribe_msg_normal_topic(Socket, QoS, Topic1, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),

    send_unsubscribe_msg_normal_topic(Socket, Topic1, MsgId),
    ?assertEqual(<<4, ?SN_UNSUBACK, MsgId:16>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    gen_udp:close(Socket).

t_subscribe_case05(_) ->
    Dup = 0,
    QoS = 1,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 25,
    TopicId0 = 0,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    TopicId2 = ?MAX_PRED_TOPIC_ID + 2,
    ReturnCode = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_register_msg(Socket, <<"abcD">>, MsgId),
    ?assertEqual(<<7, ?SN_REGACK, TopicId1:16, MsgId:16, 0:8>>, receive_response(Socket)),

    send_subscribe_msg_normal_topic(Socket, QoS, <<"abcD">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),

    send_subscribe_msg_normal_topic(Socket, QoS, <<"/sport/#">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId0:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),

    send_subscribe_msg_normal_topic(Socket, QoS, <<"/a/+/water">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId0:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),

    send_subscribe_msg_normal_topic(Socket, QoS, <<"/Tom/Home">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId2:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),
    send_unsubscribe_msg_normal_topic(Socket, <<"abcD">>, MsgId),
    ?assertEqual(<<4, ?SN_UNSUBACK, MsgId:16>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_subscribe_case06(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId0 = 0,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    TopicId2 = ?MAX_PRED_TOPIC_ID + 2,
    ReturnCode = 0,
    ClientId = ?CLIENTID,
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, ClientId),

    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_register_msg(Socket, <<"abc">>, MsgId),
    ?assertEqual(
        <<7, ?SN_REGACK, TopicId1:16, MsgId:16, 0:8>>,
        receive_response(Socket)
    ),

    send_register_msg(Socket, <<"/blue/#">>, MsgId),
    ?assertEqual(
        <<7, ?SN_REGACK, TopicId0:16, MsgId:16, ?SN_RC_NOT_SUPPORTED:8>>,
        receive_response(Socket)
    ),

    send_register_msg(Socket, <<"/blue/+/white">>, MsgId),
    ?assertEqual(
        <<7, ?SN_REGACK, TopicId0:16, MsgId:16, ?SN_RC_NOT_SUPPORTED:8>>,
        receive_response(Socket)
    ),
    send_register_msg(Socket, <<"/$sys/rain">>, MsgId),
    ?assertEqual(
        <<7, ?SN_REGACK, TopicId2:16, MsgId:16, 0:8>>,
        receive_response(Socket)
    ),

    send_subscribe_msg_short_topic(Socket, QoS, <<"Q2">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId0:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),

    send_unsubscribe_msg_normal_topic(Socket, <<"Q2">>, MsgId),
    ?assertEqual(<<4, ?SN_UNSUBACK, MsgId:16>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_subscribe_case07(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 2,
    TopicId2 = ?MAX_PRED_TOPIC_ID + 3,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_predefined_topic(Socket, QoS, TopicId1, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            ?SN_INVALID_TOPIC_ID:16, MsgId:16, ?SN_RC_INVALID_TOPIC_ID>>,
        receive_response(Socket)
    ),

    send_unsubscribe_msg_predefined_topic(Socket, TopicId2, MsgId),
    ?assertEqual(<<4, ?SN_UNSUBACK, MsgId:16>>, receive_response(Socket)),
    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_subscribe_case08(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId2 = 2,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_reserved_topic(Socket, QoS, TopicId2, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            ?SN_INVALID_TOPIC_ID:16, MsgId:16, ?SN_RC_NOT_SUPPORTED>>,
        receive_response(Socket)
    ),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_subscribe_predefined_topic(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    Socket = ensure_connected_client(?CLIENTID),
    send_subscribe_msg_predefined_topic(Socket, 0, ?PREDEF_TOPIC_ID1, 1),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            ?PREDEF_TOPIC_ID1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),
    send_disconnect_msg(Socket, undefined),
    gen_udp:close(Socket),

    update_mqttsn_with_predefined_topics([]),
    Socket1 = ensure_connected_client(?CLIENTID),
    send_subscribe_msg_predefined_topic(Socket1, 0, ?PREDEF_TOPIC_ID1, 1),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2, 0:16,
            MsgId:16, ?SN_RC_INVALID_TOPIC_ID>>,
        receive_response(Socket1)
    ),
    send_disconnect_msg(Socket1, undefined),
    update_mqttsn_with_predefined_topics(?DEFAULT_PREDEFINED_TOPICS),
    gen_udp:close(Socket1).

t_publish_negqos_enabled(_) ->
    Dup = 0,
    QoS = 0,
    NegQoS = 3,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    Topic = <<"abc">>,

    send_subscribe_msg_normal_topic(Socket, QoS, Topic, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),
    MsgId1 = 3,
    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_normal_topic(Socket, NegQoS, MsgId1, TopicId1, Payload1),
    timer:sleep(100),
    Eexp =
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, (mid(0)):16, <<20, 21, 22, 23>>/binary>>,
    What = receive_response(Socket),
    ?assertEqual(Eexp, What),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_negqos_disabled(_) ->
    update_mqttsn_with_neg_qos_off(),
    NegQoS = 3,
    MsgId = 1,
    Payload = <<"abc">>,
    TopicId = ?MAX_PRED_TOPIC_ID,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ?check_trace(
        begin
            send_publish_msg_predefined_topic(Socket, NegQoS, MsgId, TopicId, Payload),
            ?assertEqual(
                <<7, ?SN_PUBACK, TopicId:16, MsgId:16, ?SN_RC_NOT_SUPPORTED>>,
                receive_response(Socket)
            ),
            receive_response(Socket)
        end,
        fun(Trace0) ->
            Trace = ?of_kind(ignore_negative_qos, Trace0),
            ?assertMatch([#{return_code := ?SN_RC_NOT_SUPPORTED}], Trace)
        end
    ),
    update_mqttsn_with_neg_qos_on(),
    gen_udp:close(Socket).

t_publish_negqos_idle_requires_authn_in_hardened_profile(_) ->
    Topic = <<"ab">>,
    Payload = <<"idle-negqos-authn">>,
    ok = emqx:subscribe(Topic),
    ok = emqx_gateway_test_utils:set_gateway_listeners_authn(<<"mqttsn">>, true),
    try
        {ok, Socket} = gen_udp:open(0, [binary]),
        ?check_trace(
            begin
                send_publish_msg_short_topic(Socket, 3, 1, Topic, Payload),
                ?assertNotReceive({deliver, Topic, #message{payload = Payload}}, 500)
            end,
            fun(Trace0) ->
                Trace = ?of_kind(idle_negative_qos_publish_rejected, Trace0),
                ?assertMatch([#{return_code := ?SN_RC2_NOT_AUTHORIZE}], Trace)
            end
        ),
        gen_udp:close(Socket)
    after
        emqx_gateway_test_utils:set_gateway_listeners_authn(<<"mqttsn">>, false),
        emqx:unsubscribe(Topic)
    end.

t_publish_negqos_idle_allows_authn_in_hardened_profile(_) ->
    Topic = <<"ab">>,
    Payload = <<"idle-negqos-authn-allowed">>,
    OldAuthz = emqx:get_raw_config([authorization]),
    ok = emqx:subscribe(Topic),
    ok = emqx_gateway_test_utils:update_authz_file_rule(
        <<
            "{allow, {username, \"user1\"}, {publish, [{qos, 0}, {retain, false}]}, [\"ab\"]}.\n"
            "{deny, all}."
        >>
    ),
    ok = emqx_gateway_test_utils:enable_gateway_auth(<<"mqttsn">>),
    %% An idle negative-QoS publish authenticates with the credentials from
    %% `clientinfo_override', so the user must carry that password.
    ok = emqx_gateway_test_utils:add_gateway_auth_user(<<"mqttsn">>, #{
        user_id => <<"user1">>,
        password => list_to_binary(?CLIENTINFO_OVERRIDE_PASSWORD),
        is_superuser => false
    }),
    try
        {ok, Socket} = gen_udp:open(0, [binary]),
        send_publish_msg_short_topic(Socket, 3, 1, Topic, Payload),
        ?assertReceive({deliver, Topic, #message{payload = Payload}}, 1000),
        gen_udp:close(Socket)
    after
        emqx_gateway_test_utils:delete_gateway_auth_user(<<"mqttsn">>, <<"user1">>),
        emqx_gateway_test_utils:disable_gateway_auth(<<"mqttsn">>),
        {ok, _} = emqx:update_config([authorization], OldAuthz),
        emqx:unsubscribe(Topic)
    end.

t_publish_negqos_idle_mountpoint(_) ->
    Mountpoint = <<"mp/">>,
    Topic = <<"ab">>,
    RewrittenTopic = <<"cd">>,
    MountedTopic = <<Mountpoint/binary, RewrittenTopic/binary>>,
    Payload = <<"idle-negqos-mountpoint">>,
    update_mqttsn_with_mountpoint(Mountpoint),
    emqx_common_test_helpers:on_exit(fun() -> update_mqttsn_with_mountpoint(<<>>) end),
    ok = emqx:subscribe(MountedTopic),
    ok = emqx:subscribe(Topic),
    ok = emqx:subscribe(RewrittenTopic),
    emqx_common_test_helpers:on_exit(fun() ->
        emqx:unsubscribe(MountedTopic),
        emqx:unsubscribe(Topic),
        emqx:unsubscribe(RewrittenTopic)
    end),
    %% Rewrite the logical topic in ingress before authorization and mounting.
    ok = emqx_hooks:put(
        'message.ingress',
        {?MODULE, rewrite_publish_topic, [RewrittenTopic]},
        ?HP_HIGHEST
    ),
    emqx_common_test_helpers:on_exit(fun() ->
        emqx_hooks:del('message.ingress', {?MODULE, rewrite_publish_topic})
    end),
    {ok, Socket} = gen_udp:open(0, [binary]),
    emqx_common_test_helpers:on_exit(fun() -> gen_udp:close(Socket) end),
    send_publish_msg_short_topic(Socket, 3, 1, Topic, Payload),
    %% The rewritten topic is mounted once; no original or unmounted publish escapes.
    ?assertReceive({deliver, MountedTopic, #message{payload = Payload}}, 1000),
    ?assertNotReceive({deliver, Topic, #message{payload = Payload}}, 100),
    ?assertNotReceive({deliver, RewrittenTopic, #message{payload = Payload}}, 100).

rewrite_publish_topic(_AuthzContext, Msg, Topic) ->
    {ok, Msg#message{topic = Topic}}.

t_publish_negqos_idle_rejects_bad_authn_in_hardened_profile(_) ->
    Topic = <<"ab">>,
    Payload = <<"idle-negqos-authn-bad">>,
    ok = emqx:subscribe(Topic),
    ok = emqx_gateway_test_utils:enable_gateway_auth(<<"mqttsn">>),
    ok = emqx_gateway_test_utils:add_gateway_auth_user(<<"mqttsn">>, #{
        user_id => <<"user1">>,
        password => <<"bad-password">>,
        is_superuser => false
    }),
    try
        {ok, Socket} = gen_udp:open(0, [binary]),
        ?check_trace(
            begin
                send_publish_msg_short_topic(Socket, 3, 1, Topic, Payload),
                ?assertNotReceive({deliver, Topic, #message{payload = Payload}}, 500)
            end,
            fun(Trace0) ->
                Trace = ?of_kind(idle_negative_qos_publish_rejected, Trace0),
                ?assertMatch([#{return_code := ?SN_RC2_NOT_AUTHORIZE}], Trace)
            end
        ),
        gen_udp:close(Socket)
    after
        emqx_gateway_test_utils:delete_gateway_auth_user(<<"mqttsn">>, <<"user1">>),
        emqx_gateway_test_utils:disable_gateway_auth(<<"mqttsn">>),
        emqx:unsubscribe(Topic)
    end.

t_publish_qos0_case01(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    Topic = <<"abc">>,
    send_subscribe_msg_normal_topic(Socket, QoS, Topic, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),
    MsgId1 = 3,
    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_normal_topic(Socket, QoS, MsgId1, TopicId1, Payload1),
    timer:sleep(100),

    Eexp =
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, (mid(0)):16, <<20, 21, 22, 23>>/binary>>,
    What = receive_response(Socket),
    ?assertEqual(Eexp, What),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_qos0_case02(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    PredefTopicId = ?PREDEF_TOPIC_ID1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_predefined_topic(Socket, QoS, PredefTopicId, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            PredefTopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    MsgId1 = 3,
    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_predefined_topic(Socket, QoS, MsgId1, PredefTopicId, Payload1),
    timer:sleep(100),

    Eexp =
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_PREDEFINED_TOPIC:2,
            PredefTopicId:16, (mid(0)):16, <<20, 21, 22, 23>>/binary>>,
    What = receive_response(Socket),
    ?assertEqual(Eexp, What),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_qos0_case3(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId = ?MAX_PRED_TOPIC_ID + 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    Topic = <<"/a/b/c">>,
    send_subscribe_msg_normal_topic(Socket, QoS, Topic, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    MsgId1 = 3,
    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_predefined_topic(Socket, QoS, MsgId1, TopicId, Payload1),
    timer:sleep(100),

    Eexp =
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, (mid(0)):16, <<20, 21, 22, 23>>/binary>>,
    What = receive_response(Socket),
    ?assertEqual(Eexp, What),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_pub_sub_allowed_by_ipaddr_rule(_) ->
    OldAuthz = emqx:get_raw_config([authorization]),
    ok = emqx_gateway_test_utils:update_authz_file_rule(
        <<"{allow, {ipaddr, \"127.0.0.1\"}, all, [\"$SYS/#\", \"#\"]}.">>
    ),
    try
        publish_qos0_short_topic_to_wildcard_sub()
    after
        {ok, _} = emqx:update_config([authorization], OldAuthz)
    end.

publish_qos0_short_topic_to_wildcard_sub() ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId0 = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_normal_topic(Socket, QoS, <<"#">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId0:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    MsgId1 = 2,
    Payload1 = <<20, 21, 22, 23>>,
    Topic = <<"TR">>,
    send_publish_msg_short_topic(Socket, QoS, MsgId1, Topic, Payload1),
    timer:sleep(100),

    Eexp =
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_SHORT_TOPIC:2,
            Topic/binary, (mid(0)):16, <<20, 21, 22, 23>>/binary>>,
    What = receive_response(Socket),
    ?assertEqual(Eexp, What),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_qos0_case05(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId0 = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_subscribe_msg_short_topic(Socket, QoS, <<"/#">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId0:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),
    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    gen_udp:close(Socket).

t_publish_qos0_case06(_) ->
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    Topic = <<"abc">>,
    send_subscribe_msg_normal_topic(Socket, QoS, Topic, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    MsgId1 = 3,
    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_normal_topic(Socket, QoS, MsgId1, TopicId1, Payload1),
    timer:sleep(100),

    Eexp =
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, (mid(0)):16, <<20, 21, 22, 23>>/binary>>,
    What = receive_response(Socket),
    ?assertEqual(Eexp, What),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_qos1_case01(_) ->
    Dup = 0,
    QoS = 1,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    Topic = <<"abc">>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_subscribe_msg_normal_topic(Socket, QoS, Topic, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_normal_topic(Socket, QoS, MsgId, TopicId1, Payload1),
    ?assertEqual(
        <<7, ?SN_PUBACK, TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>, receive_response(Socket)
    ),
    timer:sleep(100),

    ?assertEqual(
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, <<20, 21, 22, 23>>/binary>>,
        receive_response(Socket)
    ),

    send_disconnect_msg(Socket, undefined),
    gen_udp:close(Socket).

t_publish_qos1_case02(_) ->
    Dup = 0,
    QoS = 1,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    PredefTopicId = ?PREDEF_TOPIC_ID1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_predefined_topic(Socket, QoS, PredefTopicId, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            PredefTopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_predefined_topic(Socket, QoS, MsgId, PredefTopicId, Payload1),
    ?assertEqual(
        <<7, ?SN_PUBACK, PredefTopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),
    timer:sleep(100),

    send_disconnect_msg(Socket, undefined),
    gen_udp:close(Socket).

t_publish_qos1_case03(_) ->
    QoS = 1,
    MsgId = 1,
    TopicId5 = 5,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_publish_msg_predefined_topic(Socket, QoS, MsgId, tid(5), <<20, 21, 22, 23>>),
    ?assertEqual(
        <<7, ?SN_PUBACK, TopicId5:16, MsgId:16, ?SN_RC_INVALID_TOPIC_ID>>,
        receive_response(Socket)
    ),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_qos1_case04(_) ->
    Dup = 0,
    QoS = 1,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 7,
    TopicId0 = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_subscribe_msg_short_topic(Socket, QoS, <<"ab">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId0:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    Topic = <<"ab">>,
    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_short_topic(Socket, QoS, MsgId, Topic, Payload1),
    <<TopicIdShort:16>> = Topic,
    ?assertEqual(
        <<7, ?SN_PUBACK, TopicIdShort:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),
    timer:sleep(100),

    send_disconnect_msg(Socket, undefined),
    gen_udp:close(Socket).

t_publish_qos1_case05(_) ->
    Dup = 0,
    QoS = 1,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 7,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_normal_topic(Socket, QoS, <<"ab">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    send_publish_msg_short_topic(Socket, QoS, MsgId, <<"/#">>, <<20, 21, 22, 23>>),
    <<TopicIdShort:16>> = <<"/#">>,
    ?assertEqual(
        <<7, ?SN_PUBACK, TopicIdShort:16, MsgId:16, ?SN_RC_NOT_SUPPORTED>>,
        receive_response(Socket)
    ),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

-doc "A PUBLISH to the short topic #/ is rejected, because # before the last level is not valid.".
t_publish_short_topic_hash_not_last(_) ->
    QoS = 1,
    MsgId = 7,
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, ?CLIENTID),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_publish_msg_short_topic(Socket, QoS, MsgId, <<"#/">>, <<20, 21, 22, 23>>),
    <<TopicIdShort:16>> = <<"#/">>,
    ?assertEqual(
        <<7, ?SN_PUBACK, TopicIdShort:16, MsgId:16, ?SN_RC_NOT_SUPPORTED>>, receive_response(Socket)
    ),
    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_qos1_case06(_) ->
    Dup = 0,
    QoS = 1,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 7,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_normal_topic(Socket, QoS, <<"ab">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    send_publish_msg_short_topic(Socket, QoS, MsgId, <<"/+">>, <<20, 21, 22, 23>>),
    <<TopicIdShort:16>> = <<"/+">>,
    ?assertEqual(
        <<7, ?SN_PUBACK, TopicIdShort:16, MsgId:16, ?SN_RC_NOT_SUPPORTED>>, receive_response(Socket)
    ),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_qos2_case01(_) ->
    Dup = 0,
    QoS = 2,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 7,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    Topic = <<"/abc">>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_subscribe_msg_normal_topic(Socket, QoS, Topic, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, ?FNU:1, QoS:2, ?FNU:5, TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),
    Payload1 = <<20, 21, 22, 23>>,

    send_publish_msg_normal_topic(Socket, QoS, MsgId, TopicId1, Payload1),
    ?assertEqual(<<4, ?SN_PUBREC, MsgId:16>>, receive_response(Socket)),
    send_pubrel_msg(Socket, MsgId),
    ?assertEqual(
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, 1:16, <<20, 21, 22, 23>>/binary>>,
        receive_response(Socket)
    ),
    ?assertEqual(<<4, ?SN_PUBCOMP, MsgId:16>>, receive_response(Socket)),
    timer:sleep(100),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_qos2_case02(_) ->
    Dup = 0,
    QoS = 2,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 7,
    PredefTopicId = ?PREDEF_TOPIC_ID2,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_predefined_topic(Socket, QoS, PredefTopicId, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, ?FNU:1, QoS:2, ?FNU:5, PredefTopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_predefined_topic(Socket, QoS, MsgId, PredefTopicId, Payload1),
    ?assertEqual(<<4, ?SN_PUBREC, MsgId:16>>, receive_response(Socket)),
    send_pubrel_msg(Socket, MsgId),

    ?assertEqual(
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_PREDEFINED_TOPIC:2,
            PredefTopicId:16, 1:16, <<20, 21, 22, 23>>/binary>>,
        receive_response(Socket)
    ),
    ?assertEqual(<<4, ?SN_PUBCOMP, MsgId:16>>, receive_response(Socket)),

    timer:sleep(100),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_qos2_case03(_) ->
    Dup = 0,
    QoS = 2,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 7,
    TopicId0 = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_normal_topic(Socket, QoS, <<"/#">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, ?FNU:1, QoS:2, ?FNU:5, TopicId0:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_short_topic(Socket, QoS, MsgId, <<"/a">>, Payload1),
    ?assertEqual(<<4, ?SN_PUBREC, MsgId:16>>, receive_response(Socket)),
    send_pubrel_msg(Socket, MsgId),

    ?assertEqual(
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_SHORT_TOPIC:2,
            <<"/a">>/binary, 1:16, <<20, 21, 22, 23>>/binary>>,
        receive_response(Socket)
    ),
    ?assertEqual(<<4, ?SN_PUBCOMP, MsgId:16>>, receive_response(Socket)),
    timer:sleep(100),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_publish_mountpoint(_) ->
    update_mqttsn_with_mountpoint(<<"mp/">>),
    Dup = 0,
    QoS = 1,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    Topic = <<"abc">>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_subscribe_msg_normal_topic(Socket, QoS, Topic, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    Payload1 = <<20, 21, 22, 23>>,
    send_publish_msg_normal_topic(Socket, QoS, MsgId, TopicId1, Payload1),
    ?assertEqual(
        <<7, ?SN_PUBACK, TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>, receive_response(Socket)
    ),
    timer:sleep(100),

    ?assertEqual(
        <<11, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, <<20, 21, 22, 23>>/binary>>,
        receive_response(Socket)
    ),

    send_disconnect_msg(Socket, undefined),
    update_mqttsn_with_mountpoint(<<>>),
    gen_udp:close(Socket).

t_publish_mountpoint_from_authn_client_attrs(_) ->
    update_mqttsn_with_mountpoint(<<"mp/${client_attrs.group}/">>),
    ok = meck:new(emqx_access_control, [passthrough, no_history]),
    ok = meck:expect(
        emqx_access_control,
        authenticate,
        fun
            (#{username := <<"user1">>}) ->
                {ok, #{client_attrs => #{<<"group">> => <<"g1">>}}};
            (ClientInfo) ->
                meck:passthrough([ClientInfo])
        end
    ),
    Topic = <<"abc">>,
    MountedTopic = <<"mp/g1/abc">>,
    Payload = <<20, 21, 22, 23>>,
    ok = emqx:subscribe(MountedTopic),
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        Dup = 0,
        QoS = 1,
        Retain = 0,
        Will = 0,
        CleanSession = 0,
        MsgId = 1,
        TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
        ClientId = ?CLIENTID,
        send_connect_msg(Socket, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
        send_subscribe_msg_normal_topic(Socket, QoS, Topic, MsgId),
        ?assertEqual(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            receive_response(Socket)
        ),

        send_publish_msg_normal_topic(Socket, QoS, MsgId, TopicId1, Payload),
        ?assertEqual(
            <<7, ?SN_PUBACK, TopicId1:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            receive_response(Socket)
        ),
        ?assertReceive({deliver, MountedTopic, #message{payload = Payload}}, 1000),

        send_disconnect_msg(Socket, undefined)
    after
        update_mqttsn_with_mountpoint(<<>>),
        emqx:unsubscribe(MountedTopic),
        meck:unload(emqx_access_control),
        gen_udp:close(Socket)
    end.

-doc """
QoS1 delivery recovers from an unknown topic ID through topic registration,
preserving the message identity and marking retransmissions clearly.
""".
t_delivery_qos1_register_invalid_topic_id(_) ->
    QoS = 1,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    MsgId = 1,
    TopicId = ?MAX_PRED_TOPIC_ID + 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, <<"test">>),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_subscribe_msg_normal_topic(Socket, QoS, <<"ab">>, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, ?DUP(0), QoS:2, Retain:1, Will:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    Payload = <<"test-registration-inconsistent">>,
    _ = emqx:publish2(emqx_message:make(test, ?QOS_1, <<"ab">>, Payload)),

    ?assertEqual(
        <<
            (7 + byte_size(Payload)),
            ?SN_PUBLISH,
            ?DUP(0),
            QoS:2,
            Retain:1,
            Will:1,
            CleanSession:1,
            ?SN_NORMAL_TOPIC:2,
            TopicId:16,
            MsgId:16,
            Payload/binary
        >>,
        receive_response(Socket)
    ),
    %% acked with ?SN_RC_INVALID_TOPIC_ID to
    send_puback_msg(Socket, TopicId, MsgId, ?SN_RC_INVALID_TOPIC_ID),

    ?assertMatch(
        {TopicId, _},
        check_register_msg_on_udp(<<"ab">>, receive_response(Socket))
    ),
    send_regack_msg(Socket, TopicId, MsgId + 1),

    %% receive the replay message
    ?assertEqual(
        <<
            (7 + byte_size(Payload)),
            ?SN_PUBLISH,
            ?DUP(1),
            QoS:2,
            Retain:1,
            Will:1,
            CleanSession:1,
            ?SN_NORMAL_TOPIC:2,
            TopicId:16,
            (MsgId):16,
            Payload/binary
        >>,
        receive_response(Socket)
    ),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_will_case01(_) ->
    QoS = 1,
    Duration = 1,
    WillMsg = <<10, 11, 12, 13, 14>>,
    WillTopic = <<"abc">>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,

    ok = emqx_broker:subscribe(WillTopic),

    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),

    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),

    send_willmsg_msg(Socket, WillMsg),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_pingreq_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    % wait udp client keepalive timeout
    timer:sleep(3000),

    receive
        {deliver, WillTopic, #message{payload = WillMsg}} ->
            ok
    after 1000 -> ct:fail(wait_willmsg_timeout)
    end,
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    gen_udp:close(Socket).

t_will_publish_denied_by_authz(_) ->
    QoS = 1,
    Duration = 1,
    WillMsg = <<"will-authz-denied">>,
    WillTopic = <<"will/authz/denied">>,
    ClientId = ?CLIENTID,
    ok = emqx_broker:subscribe(WillTopic),
    try
        with_gateway_authz_result('mqtt-sn', publish, WillTopic, deny, fun() ->
            {ok, Socket} = gen_udp:open(0, [binary]),
            try
                send_connect_msg_with_will(Socket, Duration, ClientId),
                ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),

                send_willtopic_msg(Socket, WillTopic, QoS),
                ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),

                send_willmsg_msg(Socket, WillMsg),
                ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

                send_pingreq_msg(Socket, undefined),
                ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

                timer:sleep(3000),
                ?assertNotReceive({deliver, WillTopic, #message{payload = WillMsg}}, 1000),
                ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket))
            after
                gen_udp:close(Socket)
            end
        end)
    after
        ok = emqx_broker:unsubscribe(WillTopic)
    end.

t_will_publish_allowed_by_authz(_) ->
    QoS = 1,
    Duration = 1,
    WillMsg = <<"will-authz-allowed">>,
    WillTopic = <<"will/authz/allowed">>,
    ClientId = ?CLIENTID,
    ok = emqx_broker:subscribe(WillTopic),
    try
        with_gateway_authz_result('mqtt-sn', publish, WillTopic, allow, fun() ->
            {ok, Socket} = gen_udp:open(0, [binary]),
            try
                send_connect_msg_with_will(Socket, Duration, ClientId),
                ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),

                send_willtopic_msg(Socket, WillTopic, QoS),
                ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),

                send_willmsg_msg(Socket, WillMsg),
                ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

                send_pingreq_msg(Socket, undefined),
                ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

                timer:sleep(3000),
                ?assertReceive({deliver, WillTopic, #message{payload = WillMsg}}, 1000),
                ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket))
            after
                gen_udp:close(Socket)
            end
        end)
    after
        ok = emqx_broker:unsubscribe(WillTopic)
    end.

t_will_publish_mountpoint(_) ->
    QoS = 1,
    Duration = 1,
    Mountpoint = <<"mp/">>,
    WillMsg = <<"will-mountpoint">>,
    WillTopic = <<"will/mountpoint">>,
    MountedTopic = <<Mountpoint/binary, WillTopic/binary>>,
    update_mqttsn_with_mountpoint(Mountpoint),
    emqx_common_test_helpers:on_exit(fun() -> update_mqttsn_with_mountpoint(<<>>) end),
    ok = emqx_broker:subscribe(MountedTopic),
    ok = emqx_broker:subscribe(WillTopic),
    emqx_common_test_helpers:on_exit(fun() ->
        emqx_broker:unsubscribe(MountedTopic),
        emqx_broker:unsubscribe(WillTopic)
    end),
    {ok, Socket} = gen_udp:open(0, [binary]),
    emqx_common_test_helpers:on_exit(fun() -> gen_udp:close(Socket) end),
    %% Will publication applies the mountpoint exactly once.
    send_connect_msg_with_will(Socket, Duration, ?CLIENTID),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillMsg),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_pingreq_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),
    timer:sleep(3000),
    ?assertReceive({deliver, MountedTopic, #message{payload = WillMsg}}, 1000),
    ?assertNotReceive({deliver, WillTopic, #message{payload = WillMsg}}, 100).

t_publish_negqos_idle_authn_rejected(_) ->
    Topic = <<"ab">>,
    Payload = <<"idle-negqos-authn-rejected">>,
    ok = emqx:subscribe(Topic),
    ok = emqx_gateway_test_utils:enable_gateway_auth(<<"mqttsn">>),
    ok = emqx_gateway_test_utils:add_gateway_auth_user(<<"mqttsn">>, #{
        user_id => <<"user1">>,
        password => <<"pw123">>,
        is_superuser => false
    }),
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        ?assertMatch(
            {_, {ok, #{return_code := ?SN_RC2_NOT_AUTHORIZE}}},
            ?wait_async_action(
                send_publish_msg_short_topic(Socket, 3, 1, Topic, Payload),
                #{?snk_kind := idle_negative_qos_publish_rejected, topic := Topic},
                3000
            )
        ),
        ?assertNotReceive({deliver, Topic, #message{payload = Payload}}, 100)
    after
        gen_udp:close(Socket),
        emqx_gateway_test_utils:delete_gateway_auth_user(<<"mqttsn">>, <<"user1">>),
        emqx_gateway_test_utils:disable_gateway_auth(<<"mqttsn">>),
        emqx:unsubscribe(Topic)
    end.

t_publish_negqos_idle_authz_denied(_) ->
    Topic = <<"ab">>,
    Payload = <<"idle-negqos-authz-denied">>,
    ok = emqx:subscribe(Topic),
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        with_gateway_authz_result('mqtt-sn', publish, Topic, deny, fun() ->
            ?assertMatch(
                {_, {ok, #{return_code := ?SN_RC2_NOT_AUTHORIZE}}},
                ?wait_async_action(
                    send_publish_msg_short_topic(Socket, 3, 1, Topic, Payload),
                    #{?snk_kind := idle_negative_qos_publish_rejected, topic := Topic},
                    3000
                )
            ),
            ?assertNotReceive({deliver, Topic, #message{payload = Payload}}, 100)
        end)
    after
        gen_udp:close(Socket),
        emqx:unsubscribe(Topic)
    end.

t_publish_negqos_idle_authz_allowed(_) ->
    Topic = <<"ab">>,
    Payload = <<"idle-negqos-authz-allowed">>,
    OldAuthz = emqx:get_raw_config([authorization]),
    ok = emqx:subscribe(Topic),
    ok = emqx_gateway_test_utils:update_authz_file_rule(
        <<
            "{allow, {clientid, \"NegQoS-Client\"}, {publish, [{qos, 0}, {retain, false}]}, [\"ab\"]}.\n"
            "{deny, all}."
        >>
    ),
    Recorder = {?MODULE, record_authorize, [self()]},
    ok = emqx_hooks:put('client.authorize', Recorder, ?HP_HIGHEST),
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        send_publish_msg_short_topic(Socket, 3, 1, Topic, Payload),
        ?assertReceive(
            {authorize, #{clientid := <<"NegQoS-Client">>, protocol := 'mqtt-sn'},
                #{action_type := publish, qos := 0}, Topic},
            3000
        ),
        ?assertReceive({deliver, Topic, #message{payload = Payload}}, 3000)
    after
        gen_udp:close(Socket),
        ok = emqx_hooks:del('client.authorize', Recorder),
        {ok, _} = emqx:update_config([authorization], OldAuthz),
        emqx:unsubscribe(Topic)
    end.

t_publish_negqos_idle_disabled(_) ->
    Topic = <<"ab">>,
    Payload = <<"idle-negqos-disabled">>,
    ok = emqx:subscribe(Topic),
    update_mqttsn_with_neg_qos_off(),
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        ?assertMatch(
            {_, {ok, #{return_code := ?SN_RC_NOT_SUPPORTED}}},
            ?wait_async_action(
                send_publish_msg_short_topic(Socket, 3, 1, Topic, Payload),
                #{?snk_kind := ignore_negative_qos},
                3000
            )
        ),
        ?assertNotReceive({deliver, Topic, #message{payload = Payload}}, 100)
    after
        gen_udp:close(Socket),
        update_mqttsn_with_neg_qos_on(),
        emqx:unsubscribe(Topic)
    end.

record_authorize(ClientInfo, Action, Topic, Result, TestPid) ->
    TestPid ! {authorize, ClientInfo, Action, Topic},
    {ok, Result}.

t_will_test2(_) ->
    QoS = 2,
    Duration = 1,
    {ok, Socket} = gen_udp:open(0, [binary]),

    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, <<"goodbye">>, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, <<10, 11, 12, 13, 14>>),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_pingreq_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    timer:sleep(4000),

    % ignore PUBACK
    receive_response(Socket),
    % ignore PUBCOMP
    receive_response(Socket),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    gen_udp:close(Socket).

t_will_test3(_) ->
    Duration = 1,
    {ok, Socket} = gen_udp:open(0, [binary]),

    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_empty_msg(Socket),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_pingreq_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    timer:sleep(4000),

    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    gen_udp:close(Socket).

t_will_test4(_) ->
    QoS = 1,
    Duration = 1,
    {ok, Socket} = gen_udp:open(0, [binary]),

    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, <<"abc">>, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, <<10, 11, 12, 13, 14>>),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_pingreq_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),
    send_willtopicupd_msg(Socket, <<"/XYZ">>, ?QOS_1),
    ?assertEqual(<<3, ?SN_WILLTOPICRESP, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
    send_willmsgupd_msg(Socket, <<"1A2B3C">>),
    ?assertEqual(<<3, ?SN_WILLMSGRESP, ?SN_RC_ACCEPTED>>, receive_response(Socket)),

    timer:sleep(4000),

    % ignore PUBACK
    receive_response(Socket),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    gen_udp:close(Socket).

t_will_test5(_) ->
    QoS = 1,
    Duration = 5,
    {ok, Socket} = gen_udp:open(0, [binary]),

    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, <<"abc">>, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, <<10, 11, 12, 13, 14>>),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    send_pingreq_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),
    send_willtopicupd_empty_msg(Socket),
    ?assertEqual(<<3, ?SN_WILLTOPICRESP, ?SN_RC_ACCEPTED>>, receive_response(Socket)),

    timer:sleep(1000),

    ?assertEqual(udp_receive_timeout, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    gen_udp:close(Socket).

t_willmsgupd_without_will_topic(_) ->
    {ok, Socket} = gen_udp:open(0, [binary]),

    ClientId = <<"willmsgupd-without-will-topic">>,
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_willmsgupd_msg(Socket, <<"payload">>),
    ?assertEqual(<<3, ?SN_WILLMSGRESP, ?SN_RC_NOT_SUPPORTED>>, receive_response(Socket)),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_will_case06(_) ->
    QoS = 1,
    Duration = 1,
    WillMsg = <<10, 11, 12, 13, 14>>,
    WillTopic = <<"abc">>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,

    ok = emqx_broker:subscribe(WillTopic),

    send_connect_msg_with_will1(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),

    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),

    send_willmsg_msg(Socket, WillMsg),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    send_pingreq_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    % wait udp client keepalive timeout
    timer:sleep(3000),

    receive
        {deliver, WillTopic, #message{payload = WillMsg}} -> ok;
        Msg -> ct:print("received --- unex: ~p", [Msg])
    after 1000 -> ct:fail(wait_willmsg_timeout)
    end,
    send_disconnect_msg(Socket, undefined),

    gen_udp:close(Socket),

    %% This case connects with CleanSession=0, so its channel lingers in the
    %% `disconnected' state (indexed by the peer UDP port) until the session
    %% expires. If the OS re-assigns the same ephemeral port to a later case,
    %% that case's CONNECT would be routed to this stale channel. Retire it
    %% here so the SUITE does not depend on UDP port-allocation luck.
    ok = ensure_channel_gone(ClientId).

%% Reproduces a same-ClientId reconnect after the UDP source port is reused by a
%% new proxy process. The new connection takes over the old disconnected session
%% immediately.
t_takeover_on_udp_port_reuse(_) ->
    {ok, SockA} = gen_udp:open(0, [binary]),
    {ok, PortA} = inet:port(SockA),
    ClientA = <<"disconnected-port-reuse-same-client">>,
    %% device A connects with CleanSession=0 and disconnects, leaving its
    %% channel alive in the `disconnected' state.
    send_connect_msg(SockA, ClientA, 0),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(SockA)),
    send_disconnect_msg(SockA, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(SockA)),
    OldPid = wait_for_disconnected_channel(ClientA),
    %% monitor the stale channel while it is provably alive, before the socket
    %% churn below. If it is monitored only after `gen_udp:close/open', it may
    %% already be dead and the DOWN reason collapses to an opaque `noproc'.
    MRef = erlang:monitor(process, OldPid),
    ok = gen_udp:close(SockA),
    %% device B reuses the exact same source UDP port.
    {ok, SockB} = gen_udp:open(PortA, [binary, {reuseaddr, true}]),
    try
        ClientB = ClientA,
        send_connect_msg(SockB, ClientB, 0),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(SockB)),
        receive
            {'DOWN', MRef, process, OldPid, Reason} ->
                ?assertEqual({shutdown, takenover}, Reason)
        after 2000 ->
            ct:fail(stale_channel_not_retired)
        end,
        ok = ensure_channel_gone(ClientB)
    after
        gen_udp:close(SockB)
    end.

%% Reproduces a same-ClientId reconnect on the same UDP source tuple. The new
%% connection takes over the old disconnected session immediately.
t_disconnected_same_proxy_same_clientid_reconnect(_) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = <<"disconnected-same-proxy-reconnect">>,
    try
        send_connect_msg(Socket, ClientId, 0),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        send_disconnect_msg(Socket, undefined),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
        OldPid = wait_for_disconnected_channel(ClientId),

        MRef = erlang:monitor(process, OldPid),
        send_connect_msg(Socket, ClientId, 0),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        receive
            {'DOWN', MRef, process, OldPid, Reason} ->
                ?assertEqual({shutdown, takenover}, Reason)
        after 2000 ->
            ct:fail(stale_channel_not_retired)
        end,
        ok = ensure_channel_gone(ClientId)
    after
        gen_udp:close(Socket)
    end.

%% Reproduces a different ClientId reusing the same UDP source port. UDP proxy
%% routing must follow the CONNECT ClientId, not the peer port, so the new client
%% connects immediately and the old disconnected session stays resumable.
t_disconnected_same_source_tuple_reused_by_other_clientid(_) ->
    {ok, SockA} = gen_udp:open(0, [binary]),
    {ok, PortA} = inet:port(SockA),
    ClientA = <<"disconnected-source-reuse-1">>,
    ClientB = <<"disconnected-source-reuse-2">>,
    send_connect_msg(SockA, ClientA, 0),
    ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(SockA)),
    send_disconnect_msg(SockA, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(SockA)),
    OldPid = wait_for_disconnected_channel(ClientA),
    ok = gen_udp:close(SockA),

    {ok, SockB} = gen_udp:open(PortA, [binary, {reuseaddr, true}]),
    try
        send_connect_msg(SockB, ClientB, 0),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(SockB)),
        ?assert(is_process_alive(OldPid)),
        ?retry(
            50,
            20,
            #{conn_state := disconnected} = emqx_gateway_cm:get_chan_info(mqttsn, ClientA, OldPid)
        ),
        ok = ensure_channel_gone(ClientA),
        ok = ensure_channel_gone(ClientB)
    after
        gen_udp:close(SockB)
    end.

t_asleep_test01_timeout(_) ->
    QoS = 1,
    Duration = 1,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),

    ClientId = ?CLIENTID,
    ok = emqx_broker:subscribe(WillTopic),
    try
        send_connect_msg_with_will(Socket, Duration, ClientId),
        ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
        send_willtopic_msg(Socket, WillTopic, QoS),
        ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
        send_willmsg_msg(Socket, WillPayload),
        ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

        send_disconnect_msg(Socket, 1),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

        %% asleep timer should get timeout, and device is lost
        ?assertReceive({deliver, WillTopic, #message{payload = WillPayload}}, 4000),
        ?retry(
            50,
            20,
            ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId))
        )
    after
        ok = emqx_broker:unsubscribe(WillTopic),
        gen_udp:close(Socket)
    end.

t_asleep_test02_to_awake_and_back(_) ->
    QoS = 1,
    KeepaliveDuration = 1,
    SleepDuration = 5,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),

    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, KeepaliveDuration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillPayload),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    % goto asleep state
    send_disconnect_msg(Socket, SleepDuration),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(4500),

    % goto awake state and back
    send_pingreq_msg(Socket, ClientId),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    timer:sleep(4500),

    % goto awake state and back
    send_pingreq_msg(Socket, ClientId),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    %% during above procedure, mqtt keepalive timer should not terminate mqtt-sn process

    %% asleep timer should get timeout, and device should get lost
    timer:sleep(8000),

    ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId)),

    gen_udp:close(Socket).

t_asleep_test03_to_awake_qos1_dl_msg(_) ->
    QoS = 1,
    Duration = 5,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    MsgId = 1000,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillPayload),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    % subscribe
    TopicName1 = <<"abc">>,
    MsgId1 = 25,
    TopicId1 = ?MAX_PRED_TOPIC_ID + 1,
    WillBit = 0,
    Dup = 0,
    Retain = 0,
    CleanSession = 0,
    ReturnCode = 0,
    Payload1 = <<55, 66, 77, 88, 99>>,

    send_register_msg(Socket, TopicName1, MsgId1),
    ?assertEqual(<<7, ?SN_REGACK, TopicId1:16, MsgId1:16, 0:8>>, receive_response(Socket)),
    send_subscribe_msg_predefined_topic(Socket, QoS, TopicId1, MsgId),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId1:16, MsgId:16, ReturnCode>>,
        receive_response(Socket)
    ),

    % goto asleep state
    send_disconnect_msg(Socket, 1),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(300),

    emqx_broker:publish2(
        emqx_message:make(<<"ct">>, QoS, TopicName1, Payload1)
    ),

    timer:sleep(50),

    % goto awake state, receive downlink messages, and go back to asleep
    send_pingreq_msg(Socket, ClientId),

    %% the broker should sent dl msgs to the awake client before sending the pingresp
    UdpData = receive_response(Socket),
    MsgId_udp = check_publish_msg_on_udp(
        {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId1, Payload1}, UdpData
    ),
    send_puback_msg(Socket, TopicId1, MsgId_udp),

    %% check the pingresp is received at last
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    timer:sleep(5000),

    ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId)),

    gen_udp:close(Socket).

t_asleep_pingreq_from_new_peer_resumes_legacy_udp(_) ->
    QoS = 1,
    SleepDuration = 5,
    ClientId = <<"asleep-source-change-pingreq">>,
    TopicName = <<"asleep/source/change/pingreq">>,
    Payload = <<"queued-after-source-change">>,
    MsgId = 25,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),

        send_subscribe_msg_normal_topic(Socket1, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket1),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16,
            ?SN_RC_ACCEPTED>> =
            SubAck,

        send_disconnect_msg(Socket1, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),

        timer:sleep(100),
        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        timer:sleep(100),

        send_pingreq_msg(Socket2, ClientId),
        UdpData = receive_response(Socket2),
        PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            UdpData
        ),
        send_puback_msg(Socket2, TopicId, PubMsgId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket2))
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_asleep_connect_from_new_peer_requires_authentication(_) ->
    QoS = 1,
    SleepDuration = 5,
    ClientId = <<"asleep-new-peer-connect-auth">>,
    TopicName = <<"asleep/new-peer/connect/auth">>,
    Payload = <<"queued-before-authenticated-reconnect">>,
    MsgId = 35,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId, CleanSession),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_subscribe_msg_normal_topic(Socket1, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket1),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16,
            ?SN_RC_ACCEPTED>> =
            SubAck,
        send_disconnect_msg(Socket1, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),
        ?retry(50, 20, #{conn_state := asleep} = emqx_gateway_cm:get_chan_info(mqttsn, ClientId)),
        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        timer:sleep(100),

        ok = meck:new(emqx_access_control, [passthrough, no_history]),
        ok = meck:expect(
            emqx_access_control,
            authenticate,
            fun(_) -> {error, not_authorized} end
        ),
        send_connect_msg(Socket2, ClientId, CleanSession),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC2_NOT_AUTHORIZE>>, receive_response(Socket2)),
        ?retry(50, 20, #{conn_state := asleep} = emqx_gateway_cm:get_chan_info(mqttsn, ClientId)),
        ?assertEqual(udp_receive_timeout, receive_response(Socket2, 500)),
        meck:unload(emqx_access_control),

        send_pingreq_msg(Socket1, ClientId),
        UdpData = receive_response(Socket1),
        PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            UdpData
        ),
        send_puback_msg(Socket1, TopicId, PubMsgId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket1))
    after
        _ = catch meck:unload(emqx_access_control),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_connected_pingreq_after_source_tuple_change(_) ->
    QoS = 1,
    ClientId = <<"connected-source-change-pingreq">>,
    TopicName = <<"connected/source/change/pingreq">>,
    Payload = <<"deliver-to-original-connected-socket">>,
    MsgId = 31,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),
        send_subscribe_msg_normal_topic(Socket1, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket1),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16,
            ?SN_RC_ACCEPTED>> =
            SubAck,

        send_pingreq_msg(Socket2, ClientId),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket2)),

        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        UdpData = receive_response(Socket1),
        _PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            UdpData
        ),
        ?assertEqual(udp_receive_timeout, receive_response(Socket2, 500))
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_stale_udp_proxy_detach_does_not_close_current_socket(_) ->
    QoS = 1,
    ClientId = <<"stale-proxy-detach-current-socket">>,
    TopicName = <<"stale/proxy/detach/current/socket">>,
    Payload = <<"deliver-after-stale-detach">>,
    MsgId = 32,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        send_subscribe_msg_normal_topic(Socket, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16,
            ?SN_RC_ACCEPTED>> =
            SubAck,

        [Pid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        Pid ! {udp_proxy_detached, self()},
        ok = emqx_mqttsn_proxy_conn:detach(Pid, #{}),
        timer:sleep(100),

        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        UdpData = receive_response(Socket),
        _PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            UdpData
        )
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket)
    end.

t_stale_udp_proxy_close_does_not_close_current_socket(_) ->
    QoS = 1,
    ClientId = <<"stale-proxy-close-current-socket">>,
    TopicName = <<"stale/proxy/close/current/socket">>,
    Payload = <<"deliver-after-stale-close">>,
    MsgId = 33,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        send_subscribe_msg_normal_topic(Socket, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16,
            ?SN_RC_ACCEPTED>> =
            SubAck,

        [Pid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        Pid ! {udp_proxy_closed, self()},
        ok = emqx_mqttsn_proxy_conn:close(Pid, #{}),
        timer:sleep(100),

        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        UdpData = receive_response(Socket),
        _PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            UdpData
        )
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket)
    end.

t_current_udp_proxy_close_closes_current_socket(_) ->
    QoS = 1,
    ClientId = <<"current-proxy-close-current-socket">>,
    TopicName = <<"current/proxy/close/current/socket">>,
    Payload = <<"not-delivered-after-current-close">>,
    MsgId = 34,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        send_subscribe_msg_normal_topic(Socket, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),

        [Pid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        Pid ! {udp_proxy_closed, current_udp_proxy_id(Pid)},
        timer:sleep(100),

        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        ?assertEqual(udp_receive_timeout, receive_response(Socket, 500))
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket)
    end.

t_asleep_pingreq_after_proxy_close(_) ->
    QoS = 1,
    SleepDuration = 5,
    ClientId = <<"asleep-proxy-close-pingreq">>,
    TopicName = <<"asleep/proxy/close/pingreq">>,
    Payload = <<"queued-after-proxy-close">>,
    MsgId = 26,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket1} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket1, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket1)),

        send_subscribe_msg_normal_topic(Socket1, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket1),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16,
            ?SN_RC_ACCEPTED>> =
            SubAck,

        send_disconnect_msg(Socket1, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket1)),

        [Pid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        _ = emqx_mqttsn_proxy_conn:close(Pid, current_udp_proxy_id(Pid), #{}),
        timer:sleep(100),

        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        timer:sleep(100),

        send_pingreq_msg(Socket2, ClientId),
        UdpData = receive_response(Socket2),
        PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            UdpData
        ),
        send_puback_msg(Socket2, TopicId, PubMsgId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket2))
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket1),
        gen_udp:close(Socket2)
    end.

t_asleep_same_source_tuple_reused_by_other_clientid(_) ->
    QoS = 1,
    ClientId1 = <<"asleep-source-reuse-1">>,
    ClientId2 = <<"asleep-source-reuse-2">>,
    TopicName = <<"asleep/source/reuse">>,
    Payload = <<"queued-for-first-client">>,
    MsgId = 27,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket, ClientId1),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        send_subscribe_msg_normal_topic(Socket, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16,
            ?SN_RC_ACCEPTED>> =
            SubAck,

        send_disconnect_msg(Socket, 5),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

        send_connect_msg(Socket, ClientId2),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),

        emqx_broker:publish2(emqx_message:make(<<"ct">>, 1, TopicName, Payload)),
        timer:sleep(100),

        send_pingreq_msg(Socket2, ClientId1),
        UdpData = receive_response(Socket2),
        PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            UdpData
        ),
        send_puback_msg(Socket2, TopicId, PubMsgId),
        ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket2))
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId1),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId2),
        gen_udp:close(Socket),
        gen_udp:close(Socket2)
    end.

t_connected_same_source_tuple_reused_by_other_clientid(_) ->
    QoS = 1,
    ClientId1 = <<"connected-source-reuse-1">>,
    ClientId2 = <<"connected-source-reuse-2">>,
    TopicName = <<"connected/source/reuse">>,
    Payload = <<"queued-for-first-connected-client">>,
    MsgId = 28,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket, ClientId1),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        send_subscribe_msg_normal_topic(Socket, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),

        send_connect_msg(Socket, ClientId2),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),

        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        ?assertEqual(udp_receive_timeout, receive_response(Socket, 500))
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId1),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId2),
        gen_udp:close(Socket)
    end.

t_connected_clean_session_false_same_source_tuple_reused_preserves_session(_) ->
    QoS = 1,
    ClientId1 = <<"connected-clean-false-source-reuse-1">>,
    ClientId2 = <<"connected-clean-false-source-reuse-2">>,
    TopicName = <<"connected/clean/false/source/reuse">>,
    Payload = <<"queued-for-persistent-connected-client">>,
    MsgId = 29,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    ok = setup_connection_closed_spy(),
    try
        send_connect_msg(Socket, ClientId1, CleanSession),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        send_subscribe_msg_normal_topic(Socket, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16,
            ?SN_RC_ACCEPTED>> =
            SubAck,

        send_connect_msg(Socket, ClientId2),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),

        ?retry(
            50,
            20,
            begin
                #{conn_state := disconnected} =
                    emqx_gateway_cm:get_chan_info(mqttsn, ClientId1),
                {ok, Subscriptions} =
                    emqx_gateway_cm:call(mqttsn, ClientId1, subscriptions),
                {TopicName, _} = lists:keyfind(TopicName, 1, Subscriptions)
            end
        ),
        ?assertNot(received_connection_closed(ClientId1)),
        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        timer:sleep(100),

        ?assertEqual(udp_receive_timeout, receive_response(Socket, 500)),

        send_connect_msg(Socket2, ClientId1, CleanSession),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket2)),
        UdpData = receive_response(Socket2),
        PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload},
            UdpData
        ),
        send_puback_msg(Socket2, TopicId, PubMsgId)
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId1),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId2),
        gen_udp:close(Socket),
        gen_udp:close(Socket2),
        meck:unload(emqx_gateway_ctx)
    end.

t_awake_same_source_tuple_reused_by_other_clientid(_) ->
    QoS = 1,
    ClientId1 = <<"awake-source-reuse-1">>,
    ClientId2 = <<"awake-source-reuse-2">>,
    TopicName = <<"awake/source/reuse">>,
    Payload1 = <<"inflight-for-first-awake-client">>,
    Payload2 = <<"queued-for-first-awake-client">>,
    MsgId = 30,
    Dup = 0,
    Retain = 0,
    WillBit = 0,
    CleanSession = 0,
    {ok, Socket} = gen_udp:open(0, [binary]),
    {ok, Socket2} = gen_udp:open(0, [binary]),
    ok = setup_connection_closed_spy(),
    try
        send_connect_msg(Socket, ClientId1, CleanSession),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        send_subscribe_msg_normal_topic(Socket, QoS, TopicName, MsgId),
        SubAck = receive_response(Socket),
        ?assertMatch(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                _TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            SubAck
        ),
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId:16, MsgId:16,
            ?SN_RC_ACCEPTED>> =
            SubAck,

        send_disconnect_msg(Socket, 5),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload1)),
        timer:sleep(100),

        send_pingreq_msg(Socket, ClientId1),
        UdpData = receive_response(Socket),
        _PubMsgId = check_publish_msg_on_udp(
            {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId, Payload1},
            UdpData
        ),

        ?retry(50, 20, #{conn_state := awake} = emqx_gateway_cm:get_chan_info(mqttsn, ClientId1)),

        send_connect_msg(Socket, ClientId2),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),

        ?retry(
            50,
            20,
            begin
                #{conn_state := disconnected} =
                    emqx_gateway_cm:get_chan_info(mqttsn, ClientId1),
                {ok, Subscriptions} =
                    emqx_gateway_cm:call(mqttsn, ClientId1, subscriptions),
                {TopicName, _} = lists:keyfind(TopicName, 1, Subscriptions)
            end
        ),
        ?assertNot(received_connection_closed(ClientId1)),
        emqx_broker:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload2)),
        timer:sleep(100),

        ?assertEqual(udp_receive_timeout, receive_response(Socket, 500)),

        send_connect_msg(Socket2, ClientId1, CleanSession),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket2)),
        assert_publish_received(Socket2, TopicId, Payload2)
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId1),
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId2),
        gen_udp:close(Socket),
        gen_udp:close(Socket2),
        meck:unload(emqx_gateway_ctx)
    end.

-doc """
* Buffered delivery to a client in wake-up requires an acknowledged topic registration.
* PINGRESP confirms completion of delivery, including QoS1 acknowledgements.
""".
t_asleep_test04_to_awake_qos1_dl_msg(_) ->
    QoS = 1,
    Duration = 5,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillPayload),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    % subscribe
    TopicName1 = <<"a/+/c">>,
    MsgId1 = 25,
    TopicId0 = 0,
    WillBit = 0,
    Retain = 0,
    CleanSession = 0,
    ReturnCode = 0,
    send_subscribe_msg_normal_topic(Socket, QoS, TopicName1, MsgId1),
    ?assertEqual(
        <<8, ?SN_SUBACK, ?DUP(0), QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId0:16, MsgId1:16, ReturnCode>>,
        receive_response(Socket)
    ),

    % goto asleep state
    send_disconnect_msg(Socket, 1),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(300),

    %% send downlink data in asleep state. This message should be send to device once it wake up
    Payload1 = <<55, 66, 77, 88, 99>>,
    Payload2 = <<55, 66, 77, 88, 100>>,

    {ok, C} = emqtt:start_link(),
    {ok, _} = emqtt:connect(C),
    {ok, _} = emqtt:publish(C, <<"a/b/c">>, Payload1, QoS),
    {ok, _} = emqtt:publish(C, <<"a/b/c">>, Payload2, QoS),
    timer:sleep(100),
    ok = emqtt:disconnect(C),

    timer:sleep(300),

    % goto awake state, receive downlink messages, and go back to asleep
    send_pingreq_msg(Socket, ClientId),

    %% 1. get REGISTER first, since this topic has never been registered
    UdpData1 = receive_response(Socket),
    {TopicIdNew, MsgId3} = check_register_msg_on_udp(<<"a/b/c">>, UdpData1),

    %% 2. but before we reply the REGACK, the sn-gateway should not send any PUBLISH
    ?assertError(_, receive_publish(Socket)),

    send_regack_msg(Socket, TopicIdNew, MsgId3),

    UdpData2 = receive_response(Socket),
    MsgId_udp2 = check_publish_msg_on_udp(
        {_Dup = 1, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicIdNew, Payload1},
        UdpData2
    ),
    send_puback_msg(Socket, TopicIdNew, MsgId_udp2),

    UdpData3 = receive_response(Socket),
    MsgId_udp3 = check_publish_msg_on_udp(
        {0, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicIdNew, Payload2}, UdpData3
    ),
    send_puback_msg(Socket, TopicIdNew, MsgId_udp3),

    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    timer:sleep(8000),

    ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId)),

    gen_udp:close(Socket).

receive_publish(Socket) ->
    UdpData3 = receive_response(Socket, 1000),
    <<HeaderUdp:5/binary, _:16, _/binary>> = UdpData3,
    <<_:8, ?SN_PUBLISH, _/binary>> = HeaderUdp.

-doc "Wake-up drains queued QoS0 across multiple session timer continuations before PINGRESP.".
t_awake_qos0_batch_continuation(_) ->
    ClientId = ?CLIENTID,
    Socket = asleep_subscriber(ClientId, ?PREDEF_TOPIC_ID1),
    Count = 2 * ?DEFAULT_BATCH_N + 1,
    queue_qos0_messages(ClientId, ?PREDEF_TOPIC_NAME1, 1, Count),
    send_pingreq_msg(Socket, ClientId),
    receive_qos0_messages(Socket, ?PREDEF_TOPIC_ID1, 1, Count),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),
    ensure_channel_gone(ClientId),
    gen_udp:close(Socket).

-doc "Reconnect applies replay timer effects and drains all queued QoS0 in order.".
t_resume_qos0_batch_continuation(_) ->
    ClientId = ?CLIENTID,
    Socket = asleep_subscriber(ClientId, ?PREDEF_TOPIC_ID1),
    Count = 2 * ?DEFAULT_BATCH_N + 1,
    queue_qos0_messages(ClientId, ?PREDEF_TOPIC_NAME1, 1, Count),
    NSocket = ensure_connected_client(ClientId, 0),
    receive_qos0_messages(NSocket, ?PREDEF_TOPIC_ID1, 1, Count),
    ensure_channel_gone(ClientId),
    gen_udp:close(NSocket),
    gen_udp:close(Socket).

-doc "Wake-up and PUBACK drain queued QoS0 across multiple batches while QoS1 remains inflight.".
t_puback_qos0_batch_continuation(_) ->
    ClientId = ?CLIENTID,
    Socket = asleep_subscriber(ClientId, ?PREDEF_TOPIC_ID1),
    emqx_broker:publish(msg(?QOS_1, ?PREDEF_TOPIC_NAME1, ~"first")),
    Count = 2 * ?DEFAULT_BATCH_N + 1,
    queue_qos0_messages(ClientId, ?PREDEF_TOPIC_NAME1, 1, Count),
    emqx_broker:publish(msg(?QOS_1, ?PREDEF_TOPIC_NAME1, ~"second")),
    queue_qos0_messages(ClientId, ?PREDEF_TOPIC_NAME1, Count + 1, 2 * Count),
    ?assertMatch(
        #{mqueue_len := L} when L =:= 2 * Count + 2,
        channel_stats(ClientId)
    ),
    send_pingreq_msg(Socket, ClientId),
    MsgId1 = check_publish_msg_on_udp(
        {0, ?QOS_1, 0, 0, 0, ?SN_PREDEFINED_TOPIC, ?PREDEF_TOPIC_ID1, ~"first"},
        receive_response(Socket)
    ),
    %% Replay drains every QoS0, stops at the second QoS1/2.
    receive_qos0_messages(Socket, ?PREDEF_TOPIC_ID1, 1, 2 * Count),
    ?assertEqual(udp_receive_timeout, receive_response(Socket, 100)),
    send_puback_msg(Socket, ?PREDEF_TOPIC_ID1, MsgId1),
    MsgId2 = check_publish_msg_on_udp(
        {0, ?QOS_1, 0, 0, 0, ?SN_PREDEFINED_TOPIC, ?PREDEF_TOPIC_ID1, ~"second"},
        receive_response(Socket)
    ),
    ?assertEqual(udp_receive_timeout, receive_response(Socket, 100)),
    send_puback_msg(Socket, ?PREDEF_TOPIC_ID1, MsgId2),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),
    ensure_channel_gone(ClientId),
    gen_udp:close(Socket).

-doc "Wake-up and PUBCOMP drain queued QoS0 across multiple batches while QoS2 remains inflight.".
t_pubcomp_qos0_batch_continuation(_) ->
    ClientId = ?CLIENTID,
    Socket = asleep_subscriber(ClientId, ?PREDEF_TOPIC_ID1),
    emqx_broker:publish(msg(?QOS_2, ?PREDEF_TOPIC_NAME1, ~"first")),
    Count = 2 * ?DEFAULT_BATCH_N + 1,
    queue_qos0_messages(ClientId, ?PREDEF_TOPIC_NAME1, 1, Count),
    emqx_broker:publish(msg(?QOS_2, ?PREDEF_TOPIC_NAME1, ~"second")),
    queue_qos0_messages(ClientId, ?PREDEF_TOPIC_NAME1, Count + 1, 2 * Count),
    ?assertMatch(
        #{mqueue_len := L} when L =:= 2 * Count + 2,
        channel_stats(ClientId)
    ),
    send_pingreq_msg(Socket, ClientId),
    MsgId1 = check_publish_msg_on_udp(
        {0, ?QOS_2, 0, 0, 0, ?SN_PREDEFINED_TOPIC, ?PREDEF_TOPIC_ID1, ~"first"},
        receive_response(Socket)
    ),
    %% Replay drains every QoS0, then stops at the second QoS1/2.
    receive_qos0_messages(Socket, ?PREDEF_TOPIC_ID1, 1, Count * 2),
    ?assertEqual(udp_receive_timeout, receive_response(Socket, 100)),
    send_pubrec_msg(Socket, MsgId1),
    ?assertEqual(<<4, ?SN_PUBREL, MsgId1:16>>, receive_response(Socket)),
    send_pubcomp_msg(Socket, MsgId1),
    MsgId2 = check_publish_msg_on_udp(
        {0, ?QOS_2, 0, 0, 0, ?SN_PREDEFINED_TOPIC, ?PREDEF_TOPIC_ID1, ~"second"},
        receive_response(Socket)
    ),
    ?assertEqual(udp_receive_timeout, receive_response(Socket, 100)),
    send_pubrec_msg(Socket, MsgId2),
    ?assertEqual(<<4, ?SN_PUBREL, MsgId2:16>>, receive_response(Socket)),
    send_pubcomp_msg(Socket, MsgId2),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),
    ensure_channel_gone(ClientId),
    gen_udp:close(Socket).

-doc """
Sleep cancels delivery retries and wake-up replays unacknowledged messages, clearly
marked as retransmissions.
""".
t_delivery_retry_pauses_during_sleep(_) ->
    ClientId = ?CLIENTID,
    RetryInveral = 250,
    override_conf([mqtt, retry_interval], RetryInveral),
    Socket = connected_subscriber(ClientId, ?PREDEF_TOPIC_ID1),
    emqx_broker:publish(msg(?QOS_1, ?PREDEF_TOPIC_NAME1, ~"retry")),
    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_1:2, 0:3, ?SN_PREDEFINED_TOPIC:2, ?PREDEF_TOPIC_ID1:16,
        MsgId:16, "retry">> = receive_response(Socket),
    <<_, ?SN_PUBLISH, ?DUP(1), ?QOS_1:2, 0:3, ?SN_PREDEFINED_TOPIC:2, ?PREDEF_TOPIC_ID1:16,
        MsgId:16, "retry">> = receive_response(Socket),
    send_disconnect_msg(Socket, 60),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    %% Stay asleep for more than two retry intervals.
    ?assertEqual(udp_receive_timeout, receive_response(Socket, 600)),
    send_pingreq_msg(Socket, ClientId),
    <<_, ?SN_PUBLISH, ?DUP(1), ?QOS_1:2, 0:3, ?SN_PREDEFINED_TOPIC:2, ?PREDEF_TOPIC_ID1:16,
        MsgId:16, "retry">> = receive_response(Socket),
    send_puback_msg(Socket, ?PREDEF_TOPIC_ID1, MsgId),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),
    ensure_channel_gone(ClientId),
    gen_udp:close(Socket).

-doc """
Disconnect cancels delivery retries and reconnect replays unacknowledged messages,
clearly marked as retransmissions.
""".
t_disconnect_cancels_delivery_retry(_) ->
    ClientId = ?CLIENTID,
    RetryInveral = 250,
    override_conf([mqtt, retry_interval], RetryInveral),
    Socket = connected_subscriber(ClientId, 0, ?PREDEF_TOPIC_ID1),
    emqx_broker:publish(msg(?QOS_1, ?PREDEF_TOPIC_NAME1, ~"retry")),
    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_1:2, 0:3, ?SN_PREDEFINED_TOPIC:2, ?PREDEF_TOPIC_ID1:16,
        MsgId:16, "retry">> = receive_response(Socket),
    <<_, ?SN_PUBLISH, ?DUP(1), ?QOS_1:2, 0:3, ?SN_PREDEFINED_TOPIC:2, ?PREDEF_TOPIC_ID1:16,
        MsgId:16, "retry">> = receive_response(Socket),
    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    %% Stay disconnected for several retry intervals.
    ?assertEqual(udp_receive_timeout, receive_response(Socket, 3 * RetryInveral)),
    NSocket = ensure_connected_client(ClientId, 0),
    <<_, ?SN_PUBLISH, ?DUP(1), ?QOS_1:2, 0:3, ?SN_PREDEFINED_TOPIC:2, ?PREDEF_TOPIC_ID1:16,
        MsgId:16, "retry">> = receive_response(NSocket),
    send_puback_msg(NSocket, ?PREDEF_TOPIC_ID1, MsgId),
    ensure_channel_gone(ClientId),
    gen_udp:close(NSocket),
    gen_udp:close(Socket).

-doc "Takeover cancels delivery retries while the old channel continues processing ACKs.".
t_takeover_cancels_delivery_retry(_) ->
    ClientId = ?CLIENTID,
    RetryInterval = 250,
    override_conf([mqtt, retry_interval], RetryInterval),
    Socket = connected_subscriber(ClientId, ?PREDEF_TOPIC_ID1),
    emqx_broker:publish(msg(?QOS_1, ?PREDEF_TOPIC_NAME1, ~"retry")),
    <<_, ?SN_PUBLISH, _:1, ?QOS_1:2, 0:3, ?SN_PREDEFINED_TOPIC:2, ?PREDEF_TOPIC_ID1:16, MsgId:16,
        "retry">> = receive_response(Socket),
    ChanPid = channel_pid(ClientId),
    ?assertMatch(
        {ok, #{
            session := #{registry := _, session := _},
            clientinfo := #{clientid := ClientId}
        }},
        emqx_gateway_conn:call(ChanPid, {takeover, 'begin', {self(), make_ref()}, undefined})
    ),
    %% Retries stop even though the message has not been acknowledged yet.
    ?assertEqual(udp_receive_timeout, receive_response(Socket, 2 * RetryInterval)),
    send_puback_msg(Socket, ?PREDEF_TOPIC_ID1, MsgId),
    ?retry(20, 50, ?assertMatch(#{inflight_cnt := 0}, channel_stats(ClientId))),
    %% CONNECT takeovers ignore attempt identity.
    ?assertEqual([], emqx_gateway_conn:call(ChanPid, {takeover, 'end', {self(), make_ref()}})),
    ensure_channel_gone(ClientId),
    gen_udp:close(Socket).

-doc "A completion from a rolled-back attempt cannot complete a subsequent takeover.".
t_takeover_rejects_stale_completion(_) ->
    ClientId = ?CLIENTID,
    Socket = asleep_subscriber(ClientId, ?PREDEF_TOPIC_ID1),
    OldPid = channel_pid(ClientId),
    Mode = {resume, #{peercert => nossl}},
    ?assertEqual(
        {error, no_takeover_in_progress}, emqx_gateway_conn:call(OldPid, {takeover, 'end'})
    ),
    FirstAttempt = make_ref(),
    {ok, ChanRef, _} = emqx_gateway_cm_takeover:begin_(
        mqttsn, ClientId, OldPid, Mode, FirstAttempt
    ),
    ?assertEqual(
        {error, takeover_in_progress},
        emqx_gateway_conn:call(OldPid, {takeover, 'begin', {self(), make_ref()}, undefined})
    ),
    ?assertEqual(
        {error, takeover_in_progress},
        emqx_gateway_cm_takeover:begin_(mqttsn, ClientId, OldPid, Mode, make_ref())
    ),
    TRef = resume_takeover_timer(OldPid),
    OldPid ! {timeout, TRef, resume_takeover},
    SecondAttempt = make_ref(),
    {ok, ChanRef, _} = emqx_gateway_cm_takeover:begin_(
        mqttsn, ClientId, OldPid, Mode, SecondAttempt
    ),
    ?assertEqual(
        {error, not_takeover_owner},
        emqx_gateway_cm_takeover:finish(mqttsn, ChanRef, Mode, FirstAttempt)
    ),
    ?assertEqual(
        {ok, []}, emqx_gateway_cm_takeover:finish(mqttsn, ChanRef, Mode, SecondAttempt)
    ),
    ensure_channel_gone(ClientId),
    gen_udp:close(Socket).

-doc "Rollback replays unacknowledged messages and drains deliveries buffered during takeover.".
t_session_timer_takeover_rollback(_) ->
    TCRunner = self(),
    ClientId = ?CLIENTID,
    Socket = asleep_subscriber(ClientId, ?PREDEF_TOPIC_ID1),
    emqx_broker:publish(msg(?QOS_1, ?PREDEF_TOPIC_NAME1, ~"inflight")),
    ?assertMatch(#{mqueue_len := 1}, channel_stats(ClientId)),
    send_pingreq_msg(Socket, ClientId),
    <<_, ?SN_PUBLISH, _:1, ?QOS_1:2, 0:3, ?SN_PREDEFINED_TOPIC:2, ?PREDEF_TOPIC_ID1:16, MsgId:16,
        "inflight">> = receive_response(Socket),
    ChanPid = channel_pid(ClientId),
    Owner = spawn_link(fun() ->
        Result = emqx_gateway_conn:call(ChanPid, {takeover, 'begin', #{peercert => nossl}}),
        TCRunner ! {self(), Result},
        receive
            stop -> ok
        end
    end),
    ?assertReceive({Owner, {ok, #{session := _}}}),
    Count = 2 * ?DEFAULT_BATCH_N + 1,
    lists:foreach(
        fun(N) -> emqx_broker:publish(msg(?QOS_0, ?PREDEF_TOPIC_NAME1, N)) end,
        lists:seq(1, Count)
    ),
    ?assertEqual(udp_receive_timeout, receive_response(Socket, 100)),
    Owner ! stop,
    <<_, ?SN_PUBLISH, _:1, ?QOS_1:2, 0:3, ?SN_PREDEFINED_TOPIC:2, ?PREDEF_TOPIC_ID1:16, MsgId:16,
        "inflight">> = receive_response(Socket),
    receive_qos0_messages(Socket, ?PREDEF_TOPIC_ID1, 1, Count),
    ?assertEqual(udp_receive_timeout, receive_response(Socket, 100)),
    send_puback_msg(Socket, ?PREDEF_TOPIC_ID1, MsgId),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),
    ensure_channel_gone(ClientId),
    gen_udp:close(Socket).

queue_qos0_messages(ClientId, Topic, NStart, NEnd) ->
    lists:foreach(
        fun(N) -> emqx_broker:publish(msg(?QOS_0, Topic, N)) end,
        lists:seq(NStart, NEnd)
    ),
    %% Synchronize with the channel before waking it up through the socket.
    ?assertMatch(
        #{mqueue_len := N} when N >= NEnd - NStart + 1,
        channel_stats(ClientId)
    ).

receive_qos0_messages(Socket, TopicID, NStart, NEnd) ->
    lists:foreach(
        fun(N) ->
            Publish = {0, ?QOS_0, 0, 0, 0, ?SN_PREDEFINED_TOPIC, TopicID, emqx_utils_conv:bin(N)},
            ?assertEqual(0, check_publish_msg_on_udp(Publish, receive_response(Socket)))
        end,
        lists:seq(NStart, NEnd)
    ).

-doc """
* Client receives buffered QoS1 messages in order on wake-up, before returning to sleep.
* Gateway retains the sleeping session only for the negotiated sleep duration.
""".
t_asleep_test05_to_awake_qos1_dl_msg(_) ->
    QoS = 1,
    Duration = 5,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillPayload),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    % subscribe
    TopicName1 = <<"u/+/w">>,
    MsgId1 = 25,
    TopicId0 = 0,
    WillBit = 0,
    Dup = 0,
    Retain = 0,
    CleanSession = 0,
    ReturnCode = 0,
    send_subscribe_msg_normal_topic(Socket, QoS, TopicName1, MsgId1),
    ?assertEqual(
        <<8, ?SN_SUBACK, ?DUP(Dup), QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId0:16, MsgId1:16, ReturnCode>>,
        receive_response(Socket)
    ),

    % goto asleep state
    SleepDuration = 5,
    send_disconnect_msg(Socket, SleepDuration),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(300),

    %% send downlink data in asleep state. This message should be send to device once it wake up
    Payload2 = <<55, 66, 77, 88, 99>>,
    Payload3 = <<61, 71, 81>>,
    Payload4 = <<100, 101, 102, 103, 104, 105, 106, 107>>,
    TopicName_test5 = <<"u/v/w">>,
    {ok, C} = emqtt:start_link(),
    {ok, _} = emqtt:connect(C),
    {ok, _} = emqtt:publish(C, TopicName_test5, Payload2, QoS),
    timer:sleep(100),
    {ok, _} = emqtt:publish(C, TopicName_test5, Payload3, QoS),
    timer:sleep(100),
    {ok, _} = emqtt:publish(C, TopicName_test5, Payload4, QoS),
    timer:sleep(200),
    ok = emqtt:disconnect(C),
    timer:sleep(50),

    % goto awake state, receive downlink messages, and go back to asleep
    send_pingreq_msg(Socket, ClientId),

    UdpData_reg = receive_response(Socket),
    {TopicIdNew, MsgId_reg} = check_register_msg_on_udp(TopicName_test5, UdpData_reg),
    send_regack_msg(Socket, TopicIdNew, MsgId_reg),

    %% REGACK replays the inflight message with DUP set
    UdpData2 = receive_response(Socket),
    MsgId2 = check_publish_msg_on_udp(
        {_Dup = 1, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicIdNew, Payload2},
        UdpData2
    ),
    send_puback_msg(Socket, TopicIdNew, MsgId2),
    timer:sleep(50),

    UdpData3 = wrap_receive_response(Socket),
    MsgId3 = check_publish_msg_on_udp(
        {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicIdNew, Payload3}, UdpData3
    ),
    send_puback_msg(Socket, TopicIdNew, MsgId3),
    timer:sleep(50),

    case receive_response(Socket) of
        <<2, 23>> ->
            ok;
        UdpData4 ->
            MsgId4 = check_publish_msg_on_udp(
                {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicIdNew, Payload4},
                UdpData4
            ),
            send_puback_msg(Socket, TopicIdNew, MsgId4)
    end,
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    timer:sleep(8000),
    ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId)),

    gen_udp:close(Socket).

t_asleep_test06_to_awake_qos2_dl_msg(_) ->
    QoS = 2,
    Duration = 1,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillPayload),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    % subscribe
    TopicName_tom = <<"tom">>,
    MsgId1 = 25,
    WillBit = 0,
    Dup = 0,
    Retain = 0,
    CleanSession = 0,
    ReturnCode = 0,
    send_register_msg(Socket, TopicName_tom, MsgId1),
    timer:sleep(50),
    TopicId_tom = check_regack_msg_on_udp(MsgId1, receive_response(Socket)),
    send_subscribe_msg_predefined_topic(Socket, QoS, TopicId_tom, MsgId1),
    ?assertEqual(
        <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId_tom:16, MsgId1:16, ReturnCode>>,
        receive_response(Socket)
    ),

    % goto asleep state
    SleepDuration = 5,
    send_disconnect_msg(Socket, SleepDuration),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(100),

    %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
    %% send downlink data in asleep state. This message should be send to device once it wake up
    %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
    Payload1 = <<55, 66, 77, 88, 99>>,
    {ok, C} = emqtt:start_link(),
    {ok, _} = emqtt:connect(C),
    {ok, _} = emqtt:publish(C, TopicName_tom, Payload1, QoS),
    timer:sleep(100),
    ok = emqtt:disconnect(C),
    timer:sleep(300),

    % goto awake state, receive downlink messages, and go back to asleep
    send_pingreq_msg(Socket, ClientId),

    UdpData = wrap_receive_response(Socket),
    MsgId_udp = check_publish_msg_on_udp(
        {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicId_tom, Payload1}, UdpData
    ),
    send_pubrec_msg(Socket, MsgId_udp),
    ?assertMatch(<<_:8, ?SN_PUBREL:8, _/binary>>, receive_response(Socket)),
    send_pubcomp_msg(Socket, MsgId_udp),

    %% verify the pingresp is received after receiving all the buffered qos2 msgs
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    timer:sleep(8000),
    ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId)),

    gen_udp:close(Socket).

t_asleep_test07_to_connected(_) ->
    QoS = 1,
    Keepalive_Duration = 10,
    SleepDuration = 1,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    ok = emqx_broker:subscribe(WillTopic),
    try
        send_connect_msg_with_will(Socket, Keepalive_Duration, ClientId),
        ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
        send_willtopic_msg(Socket, WillTopic, QoS),
        ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
        send_willmsg_msg(Socket, WillPayload),
        ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

        % subscribe
        TopicName_tom = <<"tom">>,
        MsgId1 = 25,
        WillBit = 0,
        Dup = 0,
        Retain = 0,
        CleanSession = 0,
        ReturnCode = 0,
        send_register_msg(Socket, TopicName_tom, MsgId1),
        TopicId_tom = check_regack_msg_on_udp(MsgId1, receive_response(Socket)),
        send_subscribe_msg_predefined_topic(Socket, QoS, TopicId_tom, MsgId1),
        ?assertEqual(
            <<8, ?SN_SUBACK, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
                TopicId_tom:16, MsgId1:16, ReturnCode>>,
            receive_response(Socket)
        ),

        % goto asleep state
        send_disconnect_msg(Socket, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

        timer:sleep(100),

        %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
        %% send connect message, and goto connected state
        %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
        send_connect_msg(Socket, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),

        timer:sleep(1500),
        %% The old asleep timer must not terminate the resumed connection.
        ?assertMatch(
            #{conn_state := connected},
            emqx_gateway_cm:get_chan_info(mqttsn, ClientId)
        ),

        send_disconnect_msg(Socket, undefined),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
        ?assertNotReceive({deliver, WillTopic, #message{payload = WillPayload}}, 1000)
    after
        ok = emqx_broker:unsubscribe(WillTopic),
        gen_udp:close(Socket)
    end.

t_asleep_test08_to_disconnected(_) ->
    QoS = 1,
    Keepalive_Duration = 3,
    SleepDuration = 1,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Keepalive_Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillPayload),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    % goto asleep state
    send_disconnect_msg(Socket, SleepDuration),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(100),

    %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
    %% send disconnect message, and goto disconnected state
    %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(8000),
    % it is a normal termination, without will message
    ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId)),

    gen_udp:close(Socket).

t_asleep_test10_client_disconnect(_) ->
    QoS = 1,
    Keepalive_Duration = 10,
    SleepDuration = 1,
    WillTopic = <<"asleep/client-disconnect/will">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    ok = emqx_broker:subscribe(WillTopic),
    try
        send_connect_msg_with_will1(Socket, Keepalive_Duration, ClientId),
        ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
        send_willtopic_msg(Socket, WillTopic, QoS),
        ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
        send_willmsg_msg(Socket, WillPayload),
        ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

        send_disconnect_msg(Socket, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
        timer:sleep(100),

        send_disconnect_msg(Socket, undefined),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
        ?retry(
            50,
            20,
            #{conn_state := disconnected} = emqx_gateway_cm:get_chan_info(mqttsn, ClientId)
        ),
        %% Wait past the original asleep deadline to prove its timer was cancelled.
        timer:sleep(1500),
        ?assertMatch(
            #{conn_state := disconnected},
            emqx_gateway_cm:get_chan_info(mqttsn, ClientId)
        ),
        ?assertNotReceive({deliver, WillTopic, #message{payload = WillPayload}}, 1000)
    after
        ok = emqx_broker:unsubscribe(WillTopic),
        _ = emqx_gateway_cm:discard_session(mqttsn, ClientId),
        gen_udp:close(Socket)
    end.

t_asleep_transport_close_preserves_session(_) ->
    QoS = 1,
    KeepaliveDuration = 10,
    SleepDuration = 10,
    WillTopic = <<"asleep/transport-close/will">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    ok = emqx_broker:subscribe(WillTopic),
    try
        send_connect_msg_with_will(Socket, KeepaliveDuration, ClientId),
        ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
        send_willtopic_msg(Socket, WillTopic, QoS),
        ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
        send_willmsg_msg(Socket, WillPayload),
        ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

        send_disconnect_msg(Socket, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
        [ConnPid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),

        ?check_trace(
            begin
                ConnPid ! udp_proxy_closed,
                {ok, _} = ?block_until(
                    #{
                        ?snk_kind := mqttsn_asleep_sock_closed_ignored,
                        clientid := ClientId
                    },
                    2000
                ),
                ?assertMatch(
                    #{conn_state := asleep},
                    emqx_gateway_cm:get_chan_info(mqttsn, ClientId)
                ),
                ?assertNotReceive(
                    {deliver, WillTopic, #message{payload = WillPayload}},
                    1000
                )
            end,
            fun(Trace) ->
                ?assertMatch(
                    [#{reason := normal}],
                    ?of_kind(mqttsn_asleep_sock_closed_ignored, Trace)
                )
            end
        )
    after
        ok = emqx_broker:unsubscribe(WillTopic),
        _ = emqx_gateway_cm:discard_session(mqttsn, ClientId),
        gen_udp:close(Socket)
    end.

t_awake_transport_close_publishes_will(_) ->
    QoS = 1,
    KeepaliveDuration = 10,
    SleepDuration = 10,
    WillTopic = <<"awake/transport-close/will">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    TopicId = ?PREDEF_TOPIC_ID1,
    TopicName = ?PREDEF_TOPIC_NAME1,
    Payload = <<55, 66, 77, 88, 99>>,
    MsgId = 1000,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    ok = emqx_broker:subscribe(WillTopic),
    try
        send_connect_msg_with_will(Socket, KeepaliveDuration, ClientId),
        ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
        send_willtopic_msg(Socket, WillTopic, QoS),
        ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
        send_willmsg_msg(Socket, WillPayload),
        ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

        send_subscribe_msg_predefined_topic(Socket, QoS, TopicId, MsgId),
        ?assertMatch(
            <<8, ?SN_SUBACK, _Flags:8, TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>,
            receive_response(Socket)
        ),
        send_disconnect_msg(Socket, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

        _ = emqx:publish2(emqx_message:make(<<"ct">>, QoS, TopicName, Payload)),
        send_pingreq_msg(Socket, ClientId),
        Publish = receive_response(Socket),
        _ = check_publish_msg_on_udp(
            {0, QoS, 0, 0, 0, ?SN_PREDEFINED_TOPIC, TopicId, Payload},
            Publish
        ),
        ?assertMatch(
            #{conn_state := awake},
            emqx_gateway_cm:get_chan_info(mqttsn, ClientId)
        ),

        [ConnPid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
        ConnPid ! udp_proxy_closed,
        ?assertReceive({deliver, WillTopic, #message{payload = WillPayload}}, 2000),
        ?retry(
            50,
            20,
            ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId))
        )
    after
        ok = emqx_broker:unsubscribe(WillTopic),
        _ = emqx_gateway_cm:discard_session(mqttsn, ClientId),
        gen_udp:close(Socket)
    end.

t_connect_from_asleep_restarts_keepalive(_) ->
    QoS = 1,
    KeepaliveDuration = 1,
    SleepDuration = 10,
    WillTopic = <<"asleep/reconnect/keepalive/will">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    ok = emqx_broker:subscribe(WillTopic),
    try
        send_connect_msg_with_will(Socket, KeepaliveDuration, ClientId),
        ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
        send_willtopic_msg(Socket, WillTopic, QoS),
        ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
        send_willmsg_msg(Socket, WillPayload),
        ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

        send_disconnect_msg(Socket, SleepDuration),
        ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

        %% Let the original keepalive timer expire while the client is asleep.
        {ok, _} = ?block_until(
            #{
                ?snk_kind := mqttsn_keepalive_timeout_ignored,
                conn_state := asleep
            },
            3000
        ),
        send_connect_msg(Socket, ClientId, 0, KeepaliveDuration),
        ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),
        ?assertMatch(
            #{conn_state := connected},
            emqx_gateway_cm:get_chan_info(mqttsn, ClientId)
        ),

        ?assertReceive({deliver, WillTopic, #message{payload = WillPayload}}, 5000),
        ?retry(
            50,
            20,
            ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId))
        )
    after
        ok = emqx_broker:unsubscribe(WillTopic),
        _ = emqx_gateway_cm:discard_session(mqttsn, ClientId),
        gen_udp:close(Socket)
    end.

-doc """
* Successive wake-ups deliver only outstanding buffered messages.
* Empty buffer is confirmed by PINGRESP without redelivering acknowledged messages.
""".
t_asleep_test09_to_awake_again_qos1_dl_msg(_) ->
    QoS = 1,
    Duration = 5,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillPayload),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    % subscribe
    TopicName1 = <<"u/+/k">>,
    MsgId1 = 25,
    TopicId0 = 0,
    WillBit = 0,
    Retain = 0,
    CleanSession = 0,
    ReturnCode = 0,
    send_subscribe_msg_normal_topic(Socket, QoS, TopicName1, MsgId1),
    ?assertEqual(
        <<8, ?SN_SUBACK, ?DUP(0), QoS:2, Retain:1, WillBit:1, CleanSession:1, ?SN_NORMAL_TOPIC:2,
            TopicId0:16, MsgId1:16, ReturnCode>>,
        receive_response(Socket)
    ),
    % goto asleep state
    SleepDuration = 5,
    send_disconnect_msg(Socket, SleepDuration),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(200),

    %% send downlink data in asleep state. This message should be send to device once it wake up
    Payload2 = <<55, 66, 77, 88, 99>>,
    Payload3 = <<61, 71, 81>>,
    Payload4 = <<100, 101, 102, 103, 104, 105, 106, 107>>,
    TopicName_test9 = <<"u/v/k">>,
    {ok, C} = emqtt:start_link(),
    {ok, _} = emqtt:connect(C),
    {ok, _} = emqtt:publish(C, TopicName_test9, Payload2, QoS),
    timer:sleep(100),
    {ok, _} = emqtt:publish(C, TopicName_test9, Payload3, QoS),
    timer:sleep(100),
    {ok, _} = emqtt:publish(C, TopicName_test9, Payload4, QoS),
    timer:sleep(200),
    ok = emqtt:disconnect(C),

    % goto awake state, receive downlink messages, and go back to asleep
    send_pingreq_msg(Socket, ClientId),

    UdpData_reg = receive_response(Socket),
    {TopicIdNew, MsgId_reg} = check_register_msg_on_udp(TopicName_test9, UdpData_reg),
    send_regack_msg(Socket, TopicIdNew, MsgId_reg),

    %% REGACK replays the inflight message with DUP set
    case wrap_receive_response(Socket) of
        udp_receive_timeout ->
            ok;
        UdpData2 ->
            Dup = 1,
            MsgId2 = check_publish_msg_on_udp(
                {Dup, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicIdNew, Payload2},
                UdpData2
            ),
            send_puback_msg(Socket, TopicIdNew, MsgId2)
    end,
    timer:sleep(100),

    case wrap_receive_response(Socket) of
        udp_receive_timeout ->
            ok;
        UdpData3 ->
            MsgId3 = check_publish_msg_on_udp(
                {0, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicIdNew, Payload3},
                UdpData3
            ),
            send_puback_msg(Socket, TopicIdNew, MsgId3)
    end,
    timer:sleep(100),

    case wrap_receive_response(Socket) of
        udp_receive_timeout ->
            ok;
        UdpData4 ->
            MsgId4 = check_publish_msg_on_udp(
                {0, QoS, Retain, WillBit, CleanSession, ?SN_NORMAL_TOPIC, TopicIdNew, Payload4},
                UdpData4
            ),
            send_puback_msg(Socket, TopicIdNew, MsgId4)
    end,
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    %% send PINGREQ again to enter awake state
    send_pingreq_msg(Socket, ClientId),
    %% will not receive any buffered PUBLISH messages buffered before last
    %% awake, only receive PINGRESP here
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    timer:sleep(10000),
    ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId)),

    gen_udp:close(Socket).

t_awake_test01_to_connected(_) ->
    QoS = 1,
    Keepalive_Duration = 3,
    SleepDuration = 1,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Keepalive_Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillPayload),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    % goto asleep state
    send_disconnect_msg(Socket, SleepDuration),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(100),

    %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
    %% send connect message, and goto connected state
    %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, ?SN_RC_ACCEPTED>>, receive_response(Socket)),

    timer:sleep(1500),
    %% Reconnecting from asleep cancels the old sleep timer.
    ?assertMatch(
        #{conn_state := connected},
        emqx_gateway_cm:get_chan_info(mqttsn, ClientId)
    ),
    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_awake_test02_to_disconnected(_) ->
    QoS = 1,
    Keepalive_Duration = 3,
    SleepDuration = 1,
    WillTopic = <<"dead">>,
    WillPayload = <<10, 11, 12, 13, 14>>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    ClientId = ?CLIENTID,
    send_connect_msg_with_will(Socket, Keepalive_Duration, ClientId),
    ?assertEqual(<<2, ?SN_WILLTOPICREQ>>, receive_response(Socket)),
    send_willtopic_msg(Socket, WillTopic, QoS),
    ?assertEqual(<<2, ?SN_WILLMSGREQ>>, receive_response(Socket)),
    send_willmsg_msg(Socket, WillPayload),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),

    % goto asleep state
    send_disconnect_msg(Socket, SleepDuration),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    timer:sleep(100),

    % goto awake state
    send_pingreq_msg(Socket, ClientId),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(Socket)),

    %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
    %% send disconnect message, and goto disconnected state
    %%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

    %% asleep timeout
    timer:sleep(8000),
    ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId)),

    gen_udp:close(Socket).

t_broadcast_test1(_) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_searchgw_msg(Socket),
    ?assertEqual(<<3, ?SN_GWINFO, 1>>, receive_response(Socket)),
    timer:sleep(600),
    gen_udp:close(Socket).

t_register_subs_resume_on(_) ->
    update_mqttsn_with_subs_resume_on(),
    MsgId = 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, <<"test">>, 0),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    send_subscribe_msg_normal_topic(Socket, ?QOS_2, <<"topic-a">>, MsgId + 1),
    <<_, ?SN_SUBACK, 2#01000000, TopicIdA:16, _:16, ?SN_RC_ACCEPTED>> = receive_response(Socket),

    send_subscribe_msg_normal_topic(Socket, ?QOS_2, <<"topic-b">>, MsgId + 2),
    <<_, ?SN_SUBACK, 2#01000000, TopicIdB:16, _:16, ?SN_RC_ACCEPTED>> = receive_response(Socket),

    _ = emqx:publish2(
        emqx_message:make(test, ?QOS_1, <<"topic-a">>, <<"test-a">>)
    ),
    _ = emqx:publish2(
        emqx_message:make(test, ?QOS_1, <<"topic-b">>, <<"test-b">>)
    ),

    <<_, ?SN_PUBLISH, 2#00100000, TopicIdA:16, MsgId1:16, "test-a">> = receive_response(Socket),
    send_puback_msg(Socket, TopicIdA, MsgId1, ?SN_RC_ACCEPTED),

    <<_, ?SN_PUBLISH, 2#00100000, TopicIdB:16, MsgId2:16, "test-b">> = receive_response(Socket),
    send_puback_msg(Socket, TopicIdB, MsgId2, ?SN_RC_ACCEPTED),

    send_disconnect_msg(Socket, undefined),
    ?assertMatch(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket),

    %% offline messages will be queued into the MQTT-SN session
    _ = emqx:publish2(emqx_message:make(test, ?QOS_0, <<"topic-a">>, <<"m1">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_1, <<"topic-a">>, <<"m2">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_2, <<"topic-a">>, <<"m3">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_0, <<"topic-b">>, <<"m1">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_1, <<"topic-b">>, <<"m2">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_2, <<"topic-b">>, <<"m3">>)),

    {ok, NSocket} = gen_udp:open(0, [binary]),
    send_connect_msg(NSocket, <<"test">>, 0),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(NSocket)
    ),

    %% receive subs register requests
    <<_, ?SN_REGISTER, TopicIdA:16, RegMsgIdA:16, "topic-a">> = receive_response(NSocket),
    send_regack_msg(NSocket, TopicIdA, RegMsgIdA),

    <<_, ?SN_REGISTER, TopicIdB:16, RegMsgIdB:16, "topic-b">> = receive_response(NSocket),
    send_regack_msg(NSocket, TopicIdB, RegMsgIdB),

    %% receive the queued messages

    <<_, ?SN_PUBLISH, 2#00000000, TopicIdA:16, 0:16, "m1">> = receive_response(NSocket),

    <<_, ?SN_PUBLISH, 2#00100000, TopicIdA:16, MsgIdA1:16, "m2">> = receive_response(NSocket),
    <<_, ?SN_PUBLISH, 2#00000000, TopicIdB:16, 0:16, "m1">> = receive_response(NSocket),
    send_puback_msg(NSocket, TopicIdA, MsgIdA1, ?SN_RC_ACCEPTED),

    <<_, ?SN_PUBLISH, 2#01000000, TopicIdA:16, MsgIdA2:16, "m3">> = receive_response(NSocket),
    send_pubrec_msg(NSocket, MsgIdA2),

    <<_, ?SN_PUBREL, MsgIdA2:16>> = receive_response(NSocket),
    send_pubcomp_msg(NSocket, MsgIdA2),

    <<_, ?SN_PUBLISH, 2#00100000, TopicIdB:16, MsgIdB1:16, "m2">> = receive_response(NSocket),
    send_puback_msg(NSocket, TopicIdB, MsgIdB1, ?SN_RC_ACCEPTED),

    <<_, ?SN_PUBLISH, 2#01000000, TopicIdB:16, MsgIdB2:16, "m3">> = receive_response(NSocket),
    send_pubrec_msg(NSocket, MsgIdB2),
    <<_, ?SN_PUBREL, MsgIdB2:16>> = receive_response(NSocket),
    send_pubcomp_msg(NSocket, MsgIdB2),

    %% no more messages
    ?assertEqual(udp_receive_timeout, receive_response(NSocket)),

    gen_udp:close(NSocket),
    {ok, NSocket1} = gen_udp:open(0, [binary]),
    send_connect_msg(NSocket1, <<"test">>),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(NSocket1)
    ),
    send_disconnect_msg(NSocket1, undefined),
    ?assertMatch(<<2, ?SN_DISCONNECT>>, receive_response(NSocket1)),
    gen_udp:close(NSocket1),
    update_mqttsn_with_subs_resume_off().

t_register_subs_resume_on_same_source_tuple(_) ->
    update_mqttsn_with_subs_resume_on(),
    ClientId = ?CLIENTID,
    MsgId = 1,
    TopicName = ?PREDEF_TOPIC_NAME1,
    Payload = <<"same-source-offline">>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket, ClientId, 0),
        ?assertMatch(
            <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
            receive_response(Socket)
        ),

        send_subscribe_msg_predefined_topic(Socket, ?QOS_1, ?PREDEF_TOPIC_ID1, MsgId),
        <<_, ?SN_SUBACK, 2#00100000, ?PREDEF_TOPIC_ID1:16, _:16, ?SN_RC_ACCEPTED>> =
            receive_response(Socket),

        send_disconnect_msg(Socket, undefined),
        ?assertMatch(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),

        timer:sleep(100),
        _ = emqx:publish2(
            emqx_message:make(test, ?QOS_1, TopicName, Payload)
        ),
        timer:sleep(100),

        send_connect_msg(Socket, ClientId, 0),
        ?assertMatch(
            <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
            receive_response(Socket)
        ),

        <<_, ?SN_REGISTER, ?PREDEF_TOPIC_ID1:16, RegMsgId:16, TopicName/binary>> =
            receive_response(Socket),
        send_regack_msg(Socket, ?PREDEF_TOPIC_ID1, RegMsgId),

        <<_, ?SN_PUBLISH, 2#00100001, ?PREDEF_TOPIC_ID1:16, PubMsgId:16, Payload/binary>> =
            receive_response(Socket),
        send_puback_msg(Socket, ?PREDEF_TOPIC_ID1, PubMsgId, ?SN_RC_ACCEPTED)
    after
        _ = catch emqx_gateway_cm:kick_session(mqttsn, ClientId),
        gen_udp:close(Socket),
        update_mqttsn_with_subs_resume_off()
    end.

-doc """
* With automatic topic re-registration disabled, persistent session resumes unfinished
  QoS2 exchanges and buffered delivery.
* Unknown topic IDs are recovered on demand, preserve QoS1/2 message identity and
  distinguish retransmissions from new deliveries.
""".
t_register_subs_resume_off(_) ->
    MsgId = 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, <<"test">>, 0),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    send_subscribe_msg_normal_topic(Socket, ?QOS_1, <<"topic-a">>, MsgId + 1),
    <<_, ?SN_SUBACK, ?DUP(0), ?QOS_1:2, 0:5, TopicIdA:16, _:16, ?SN_RC_ACCEPTED>> =
        receive_response(Socket),

    send_subscribe_msg_normal_topic(Socket, ?QOS_2, <<"topic-b">>, MsgId + 2),
    <<_, ?SN_SUBACK, ?DUP(0), ?QOS_2:2, 0:5, TopicIdB:16, _:16, ?SN_RC_ACCEPTED>> =
        receive_response(Socket),

    _ = emqx:publish2(
        emqx_message:make(test, ?QOS_1, <<"topic-a">>, <<"test-a">>)
    ),
    _ = emqx:publish2(
        emqx_message:make(test, ?QOS_2, <<"topic-b">>, <<"test-b">>)
    ),

    %% This is a QoS 1 message
    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_1:2, 0:5, TopicIdA:16, MsgId1:16, "test-a">> =
        receive_response(Socket),
    send_puback_msg(Socket, TopicIdA, MsgId1, ?SN_RC_ACCEPTED),

    %% This is a QoS 2 message
    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_2:2, 0:5, TopicIdB:16, MsgId2:16, "test-b">> =
        receive_response(Socket),
    send_pubrec_msg(Socket, MsgId2),
    %% discard PUBREL message
    <<_, ?SN_PUBREL, MsgId2:16>> = receive_response(Socket),

    send_disconnect_msg(Socket, undefined),
    ?assertMatch(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket),

    %% offline messages will be queued into the MQTT-SN session
    _ = emqx:publish2(emqx_message:make(test, ?QOS_1, <<"topic-a">>, <<"m1">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_1, <<"topic-a">>, <<"m2">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_1, <<"topic-a">>, <<"m3">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_2, <<"topic-b">>, <<"m1">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_2, <<"topic-b">>, <<"m2">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_2, <<"topic-b">>, <<"m3">>)),

    {ok, NSocket} = gen_udp:open(0, [binary]),
    send_connect_msg(NSocket, <<"test">>, 0),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(NSocket)
    ),

    %% qos1

    %% receive PUBREL for `test-b' again
    <<_, ?SN_PUBREL, MsgId2:16>> = receive_response(NSocket),
    send_pubcomp_msg(NSocket, MsgId2),
    %% received the resume messages
    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_1:2, 0:5, TopicIdA:16, MsgIdA0:16, "m1">> =
        receive_response(NSocket),
    %% only one qos1/qos2 inflight
    ?assertEqual(udp_receive_timeout, receive_response(NSocket)),
    send_puback_msg(NSocket, TopicIdA, MsgIdA0, ?SN_RC_INVALID_TOPIC_ID),
    %% recv register
    <<_, ?SN_REGISTER, TopicIdA:16, RegMsgIdA:16, "topic-a">> = receive_response(NSocket),
    send_regack_msg(NSocket, TopicIdA, RegMsgIdA),
    %% Replay preserves the packet ID and sets DUP.
    <<_, ?SN_PUBLISH, ?DUP(1), ?QOS_1:2, 0:5, TopicIdA:16, MsgIdA1:16, "m1">> =
        receive_response(NSocket),
    ?assertEqual(MsgIdA0, MsgIdA1),
    send_puback_msg(NSocket, TopicIdA, MsgIdA1, ?SN_RC_ACCEPTED),

    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_1:2, 0:5, TopicIdA:16, MsgIdA2:16, "m2">> =
        receive_response(NSocket),
    send_puback_msg(NSocket, TopicIdA, MsgIdA2, ?SN_RC_ACCEPTED),

    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_1:2, 0:5, TopicIdA:16, MsgIdA3:16, "m3">> =
        receive_response(NSocket),
    send_puback_msg(NSocket, TopicIdA, MsgIdA3, ?SN_RC_ACCEPTED),

    %% qos2
    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_2:2, 0:5, TopicIdB:16, MsgIdB0:16, "m1">> =
        receive_response(NSocket),
    %% only one qos1/qos2 inflight
    ?assertEqual(udp_receive_timeout, receive_response(NSocket)),
    send_puback_msg(NSocket, TopicIdB, MsgIdB0, ?SN_RC_INVALID_TOPIC_ID),
    %% recv register
    <<_, ?SN_REGISTER, TopicIdB:16, RegMsgIdB:16, "topic-b">> = receive_response(NSocket),
    send_regack_msg(NSocket, TopicIdB, RegMsgIdB),
    %% Replay preserves the packet ID and sets DUP.
    <<_, ?SN_PUBLISH, ?DUP(1), ?QOS_2:2, 0:5, TopicIdB:16, MsgIdB1:16, "m1">> =
        receive_response(NSocket),
    ?assertEqual(MsgIdB0, MsgIdB1),
    send_pubrec_msg(NSocket, MsgIdB1),
    <<_, ?SN_PUBREL, MsgIdB1:16>> = receive_response(NSocket),
    send_pubcomp_msg(NSocket, MsgIdB1),

    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_2:2, 0:5, TopicIdB:16, MsgIdB2:16, "m2">> =
        receive_response(NSocket),
    send_pubrec_msg(NSocket, MsgIdB2),
    <<_, ?SN_PUBREL, MsgIdB2:16>> = receive_response(NSocket),
    send_pubcomp_msg(NSocket, MsgIdB2),

    <<_, ?SN_PUBLISH, ?DUP(0), ?QOS_2:2, 0:5, TopicIdB:16, MsgIdB3:16, "m3">> =
        receive_response(NSocket),
    send_pubrec_msg(NSocket, MsgIdB3),
    <<_, ?SN_PUBREL, MsgIdB3:16>> = receive_response(NSocket),
    send_pubcomp_msg(NSocket, MsgIdB3),

    %% no more messages
    ?assertEqual(udp_receive_timeout, receive_response(NSocket)),

    gen_udp:close(NSocket),
    {ok, NSocket1} = gen_udp:open(0, [binary]),
    send_connect_msg(NSocket1, <<"test">>),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(NSocket1)
    ),
    send_disconnect_msg(NSocket1, undefined),
    ?assertMatch(<<2, ?SN_DISCONNECT>>, receive_response(NSocket1)),
    gen_udp:close(NSocket1).

t_register_skip_failure_topic_name_and_reach_max_retry_times(_) ->
    update_mqttsn_with_subs_resume_on(),
    MsgId = 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, <<"test">>, 0),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    send_subscribe_msg_normal_topic(Socket, ?QOS_2, <<"topic-a">>, MsgId + 1),
    <<_, ?SN_SUBACK, 2#01000000, TopicIdA:16, _:16, ?SN_RC_ACCEPTED>> = receive_response(Socket),

    send_subscribe_msg_normal_topic(Socket, ?QOS_2, <<"topic-b">>, MsgId + 2),
    <<_, ?SN_SUBACK, 2#01000000, TopicIdB:16, _:16, ?SN_RC_ACCEPTED>> = receive_response(Socket),

    send_disconnect_msg(Socket, undefined),
    ?assertMatch(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket),

    {ok, NSocket} = gen_udp:open(0, [binary]),
    send_connect_msg(NSocket, <<"test">>, 0),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(NSocket)
    ),

    %% receive subs register requests

    %% registered failured topic-name will be skipped
    <<_, ?SN_REGISTER, TopicIdA:16, RegMsgIdA:16, "topic-a">> = receive_response(NSocket),
    send_regack_msg(NSocket, TopicIdA, RegMsgIdA, ?SN_RC_INVALID_TOPIC_ID),

    %% the gateway try to shutdown this client if it reached max-retry-times
    %%
    %% times-0
    <<_, ?SN_REGISTER, TopicIdB:16, RegMsgIdB:16, "topic-b">> = receive_response(NSocket),
    %% times-1

    %% RETYRY_TIMEOUT
    timer:sleep(5000),
    <<_, ?SN_REGISTER, TopicIdB:16, RegMsgIdB:16, "topic-b">> = receive_response(NSocket),
    %% times-2

    %% RETYRY_TIMEOUT
    timer:sleep(5000),
    <<_, ?SN_REGISTER, TopicIdB:16, RegMsgIdB:16, "topic-b">> = receive_response(NSocket),
    %% just a ping
    send_pingreq_msg(NSocket, <<"test">>),
    ?assertEqual(<<2, ?SN_PINGRESP>>, receive_response(NSocket)),
    %% times-3

    %% RETYRY_TIMEOUT
    timer:sleep(5000),
    <<_, ?SN_REGISTER, TopicIdB:16, RegMsgIdB:16, "topic-b">> = receive_response(NSocket),
    %% shutdown due to reached max retry times

    %% RETYRY_TIMEOUT
    timer:sleep(5000),
    ?assertMatch(<<2, ?SN_DISCONNECT>>, receive_response(NSocket)),
    gen_udp:close(NSocket),
    update_mqttsn_with_subs_resume_off().

t_register_enqueue_delivering_messages(_) ->
    update_mqttsn_with_subs_resume_on(),
    MsgId = 1,
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, <<"test">>, 0),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(Socket)
    ),

    send_subscribe_msg_normal_topic(Socket, ?QOS_2, <<"topic-a">>, MsgId + 1),
    <<_, ?SN_SUBACK, 2#01000000, TopicIdA:16, _:16, ?SN_RC_ACCEPTED>> = receive_response(Socket),

    send_disconnect_msg(Socket, undefined),
    ?assertMatch(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket),

    {ok, NSocket} = gen_udp:open(0, [binary]),
    send_connect_msg(NSocket, <<"test">>, 0),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(NSocket)
    ),

    %% receive subs register requests

    %% registered failured topic-name will be skipped
    <<_, ?SN_REGISTER, TopicIdA:16, RegMsgIdA:16, "topic-a">> = receive_response(NSocket),

    _ = emqx:publish2(emqx_message:make(test, ?QOS_0, <<"topic-a">>, <<"m1">>)),
    _ = emqx:publish2(emqx_message:make(test, ?QOS_1, <<"topic-a">>, <<"m2">>)),

    send_regack_msg(NSocket, TopicIdA, RegMsgIdA, ?SN_RC_ACCEPTED),

    %% receive the queued messages

    <<_, ?SN_PUBLISH, 2#00000000, TopicIdA:16, 0:16, "m1">> = receive_response(NSocket),

    <<_, ?SN_PUBLISH, 2#00100000, TopicIdA:16, MsgIdA1:16, "m2">> = receive_response(NSocket),
    send_puback_msg(NSocket, TopicIdA, MsgIdA1, ?SN_RC_ACCEPTED),

    %% no more messages
    ?assertEqual(udp_receive_timeout, receive_response(NSocket)),

    gen_udp:close(NSocket),
    {ok, NSocket1} = gen_udp:open(0, [binary]),
    send_connect_msg(NSocket1, <<"test">>),
    ?assertMatch(
        <<_, ?SN_CONNACK, ?SN_RC_ACCEPTED>>,
        receive_response(NSocket1)
    ),
    send_disconnect_msg(NSocket1, undefined),
    ?assertMatch(<<2, ?SN_DISCONNECT>>, receive_response(NSocket1)),
    gen_udp:close(NSocket1),
    update_mqttsn_with_subs_resume_off().

t_socket_passvice(_) ->
    %% TODO: test this gateway enter the passvie event
    ok.

t_clients_api(_) ->
    TsNow = emqx_utils_calendar:now_to_rfc3339(millisecond),
    ClientId = <<"client_id_test1">>,
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    %% list
    {200, #{data := [Client1]}} = request(get, "/gateways/mqttsn/clients"),
    #{clientid := ClientId} = Client1,
    %% searching
    {200, #{data := [Client2]}} =
        request(get, "/gateways/mqttsn/clients", [{<<"clientid">>, ClientId}]),
    {200, #{data := [Client3]}} =
        request(
            get,
            "/gateways/mqttsn/clients",
            [
                {<<"like_clientid">>, <<"test1">>},
                {<<"proto_ver">>, <<"1.2">>},
                {<<"ip_address">>, <<"127.0.0.1">>},
                {<<"conn_state">>, <<"connected">>},
                {<<"clean_start">>, <<"true">>},
                {<<"gte_connected_at">>, TsNow}
            ]
        ),
    %% lookup
    {200, Client4} =
        request(get, "/gateways/mqttsn/clients/client_id_test1"),
    %% assert
    Client1 = Client2 = Client3 = Client4,
    %% assert keepalive
    ?assertEqual(10, maps:get(keepalive, Client4)),
    %% kickout
    {204, _} =
        request(delete, "/gateways/mqttsn/clients/client_id_test1"),
    timer:sleep(100),
    {200, #{data := []}} = request(get, "/gateways/mqttsn/clients"),

    send_disconnect_msg(Socket, undefined),
    gen_udp:close(Socket).

t_clients_subscription_api(_) ->
    ClientId = <<"client_id_test1">>,
    Path = "/gateways/mqttsn/clients/client_id_test1/subscriptions",
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    %% list
    {200, []} = request(get, Path),
    %% create
    SubReq = #{
        topic => <<"tx">>,
        qos => 1,
        nl => 0,
        rap => 0,
        rh => 0
    },
    {201, SubsResp} = request(post, Path, SubReq),

    {200, [SubsResp]} = request(get, Path),

    {204, _} = request(delete, Path ++ "/tx"),

    {200, []} = request(get, Path),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

t_clients_api_complex_id(_) ->
    ClientId = <<"!@#$%^&*()_+{}:\"<>?/">>,
    ClientIdUriEncoded = cow_qs:urlencode(ClientId),
    Path = "/gateways/mqttsn/clients/" ++ binary_to_list(ClientIdUriEncoded),
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    %% get
    {200, Client} = request(get, Path),
    ?assertMatch(#{clientid := ClientId}, Client),
    %% subscription list
    {200, []} = request(get, Path ++ "/subscriptions"),
    %% kickout
    {204, _} = request(delete, Path),
    gen_udp:close(Socket).

t_update_info_after_subscribed_via_api(_) ->
    ClientId = <<"client_id_test1">>,
    Path = "/gateways/mqttsn/clients/client_id_test1/subscriptions",
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, ClientId),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    %% create
    SubReq = #{
        topic => <<"tx">>,
        qos => 1,
        nl => 0,
        rap => 0,
        rh => 0
    },
    {201, _SubsResp} = request(post, Path, SubReq),
    timer:sleep(500),
    %% assert
    {200, Client} = request(get, "/gateways/mqttsn/clients/client_id_test1"),
    ?assertMatch(#{subscriptions_cnt := 1}, Client),

    send_disconnect_msg(Socket, undefined),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    gen_udp:close(Socket).

%%--------------------------------------------------------------------
%% Helper funcs
%%--------------------------------------------------------------------

override_conf(Path, Config) ->
    ConfigWas = emqx_config:get(Path),
    emqx_common_test_helpers:on_exit(fun() -> emqx_config:put(Path, ConfigWas) end),
    emqx_config:put(Path, Config).

msg(QoS, Topic, Payload) ->
    emqx_message:make(?MODULE, QoS, Topic, emqx_utils_conv:bin(Payload)).

send_searchgw_msg(Socket) ->
    Length = 3,
    MsgType = ?SN_SEARCHGW,
    Radius = 0,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, <<Length:8, MsgType:8, Radius:8>>).

make_connect_msg(ClientId, CleanSession) ->
    make_connect_msg(ClientId, CleanSession, 10).

make_connect_msg(ClientId, CleanSession, Duration) when
    CleanSession == 0;
    CleanSession == 1
->
    Length = 6 + byte_size(ClientId),
    MsgType = ?SN_CONNECT,
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    TopicIdType = 0,
    ProtocolId = 1,
    <<Length:8, MsgType:8, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
        ProtocolId:8, Duration:16, ClientId/binary>>.

make_pingreq_msg(undefined) ->
    <<2, ?SN_PINGREQ>>;
make_pingreq_msg(ClientId) ->
    <<(2 + byte_size(ClientId)):8, ?SN_PINGREQ, ClientId/binary>>.

make_subscribe_msg_normal_topic(QoS, Topic, MsgId) ->
    Length = 5 + byte_size(Topic),
    <<Length:8, ?SN_SUBSCRIBE, ?FNU:1, QoS:2, ?FNU:1, ?FNU:1, ?FNU:1, ?SN_NORMAL_TOPIC:2, MsgId:16,
        Topic/binary>>.

make_puback_msg(TopicId, MsgId) ->
    <<7, ?SN_PUBACK, TopicId:16, MsgId:16, ?SN_RC_ACCEPTED>>.

dtls_client_opts(Config, Extra) ->
    [
        binary,
        {active, false},
        {protocol, dtls},
        {cacertfile, ?config(cacertfile, Config)}
        | Extra ++ emqx_common_test_helpers:ssl_verify_fun_allow_any_host()
    ].

send_connect_msg(Socket, ClientId) ->
    send_connect_msg(Socket, ClientId, 1).

send_connect_msg(Socket, ClientId, CleanSession) ->
    send_connect_msg(Socket, ClientId, CleanSession, 10).

send_connect_msg(Socket, ClientId, CleanSession, Duration) ->
    Packet = make_connect_msg(ClientId, CleanSession, Duration),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, Packet).

send_connect_msg_with_will(Socket, Duration, ClientId) ->
    Length = 6 + byte_size(ClientId),
    Will = 1,
    CleanSession = 1,
    ProtocolId = 1,
    ConnectPacket =
        <<Length:8, ?SN_CONNECT:8, ?FNU:4, Will:1, CleanSession:1, ?FNU:2, ProtocolId:8,
            Duration:16, ClientId/binary>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, ConnectPacket).

send_connect_msg_with_will1(Socket, Duration, ClientId) ->
    Length = 6 + byte_size(ClientId),
    Will = 1,
    CleanSession = 0,
    ProtocolId = 1,
    ConnectPacket =
        <<Length:8, ?SN_CONNECT:8, ?FNU:4, Will:1, CleanSession:1, ?FNU:2, ProtocolId:8,
            Duration:16, ClientId/binary>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, ConnectPacket).

send_willtopic_msg(Socket, Topic, QoS) ->
    Length = 3 + byte_size(Topic),
    MsgType = ?SN_WILLTOPIC,
    Retain = 0,
    WillTopicPacket = <<Length:8, MsgType:8, ?FNU:1, QoS:2, Retain:1, ?FNU:4, Topic/binary>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, WillTopicPacket).

send_willtopic_empty_msg(Socket) ->
    Length = 2,
    MsgType = ?SN_WILLTOPIC,
    WillTopicPacket = <<Length:8, MsgType:8>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, WillTopicPacket).

send_willmsg_msg(Socket, Msg) ->
    Length = 2 + byte_size(Msg),
    WillMsgPacket = <<Length:8, ?SN_WILLMSG:8, Msg/binary>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, WillMsgPacket).

send_willtopicupd_msg(Socket, Topic, QoS) ->
    Length = 3 + byte_size(Topic),
    MsgType = ?SN_WILLTOPICUPD,
    Retain = 0,
    WillTopicPacket = <<Length:8, MsgType:8, ?FNU:1, QoS:2, Retain:1, ?FNU:4, Topic/binary>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, WillTopicPacket).

send_willtopicupd_empty_msg(Socket) ->
    Length = 2,
    MsgType = ?SN_WILLTOPICUPD,
    WillTopicPacket = <<Length:8, MsgType:8>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, WillTopicPacket).

send_willmsgupd_msg(Socket, Msg) ->
    Length = 2 + byte_size(Msg),
    MsgType = ?SN_WILLMSGUPD,
    WillTopicPacket = <<Length:8, MsgType:8, Msg/binary>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, WillTopicPacket).

send_register_msg(Socket, TopicName, MsgId) ->
    Length = 6 + byte_size(TopicName),
    MsgType = ?SN_REGISTER,
    TopicId = 0,
    RegisterPacket = <<Length:8, MsgType:8, TopicId:16, MsgId:16, TopicName/binary>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, RegisterPacket).

send_regack_msg(Socket, TopicId, MsgId) ->
    send_regack_msg(Socket, TopicId, MsgId, ?SN_RC_ACCEPTED).

send_regack_msg(Socket, TopicId, MsgId, Rc) ->
    Length = 7,
    MsgType = ?SN_REGACK,
    Packet = <<Length:8, MsgType:8, TopicId:16, MsgId:16, Rc>>,
    ok = gen_udp:send(Socket, ?HOST, ?PORT, Packet).

send_publish_msg_normal_topic(Socket, QoS, MsgId, TopicId, Data) ->
    Length = 7 + byte_size(Data),
    MsgType = ?SN_PUBLISH,
    Dup = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = ?SN_NORMAL_TOPIC,
    PublishPacket =
        <<Length:8, MsgType:8, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            TopicId:16, MsgId:16, Data/binary>>,
    ?LOG("send_publish_msg_normal_topic TopicId=~p, Data=~p", [TopicId, Data]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, PublishPacket).

send_publish_msg_predefined_topic(Socket, QoS, MsgId, TopicId, Data) ->
    Length = 7 + byte_size(Data),
    MsgType = ?SN_PUBLISH,
    Dup = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = ?SN_PREDEFINED_TOPIC,
    PublishPacket =
        <<Length:8, MsgType:8, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            TopicId:16, MsgId:16, Data/binary>>,
    ?LOG("send_publish_msg_predefined_topic TopicId=~p, Data=~p", [TopicId, Data]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, PublishPacket).

send_publish_msg_short_topic(Socket, QoS, MsgId, TopicName, Data) ->
    Length = 7 + byte_size(Data),
    MsgType = ?SN_PUBLISH,
    Dup = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = 2,
    PublishPacket =
        <<Length:8, MsgType:8, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            TopicName/binary, MsgId:16, Data/binary>>,
    ?LOG("send_publish_msg_short_topic TopicName=~p, Data=~p", [TopicName, Data]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, PublishPacket).

send_puback_msg(Socket, TopicId, MsgId) ->
    send_puback_msg(Socket, TopicId, MsgId, ?SN_RC_ACCEPTED).

send_puback_msg(Socket, TopicId, MsgId, Rc) ->
    Length = 7,
    MsgType = ?SN_PUBACK,
    PubAckPacket = <<Length:8, MsgType:8, TopicId:16, MsgId:16, Rc:8>>,
    ?LOG("send_puback_msg TopicId=~p, MsgId=~p", [TopicId, MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, PubAckPacket).

send_pubrec_msg(Socket, MsgId) ->
    Length = 4,
    MsgType = ?SN_PUBREC,
    PubRecPacket = <<Length:8, MsgType:8, MsgId:16>>,
    ?LOG("send_pubrec_msg MsgId=~p", [MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, PubRecPacket).

send_pubrel_msg(Socket, MsgId) ->
    Length = 4,
    MsgType = ?SN_PUBREL,
    PubRelPacket = <<Length:8, MsgType:8, MsgId:16>>,
    ?LOG("send_pubrel_msg MsgId=~p", [MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, PubRelPacket).

send_pubcomp_msg(Socket, MsgId) ->
    Length = 4,
    MsgType = ?SN_PUBCOMP,
    PubCompPacket = <<Length:8, MsgType:8, MsgId:16>>,
    ?LOG("send_pubcomp_msg MsgId=~p", [MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, PubCompPacket).

send_subscribe_msg_normal_topic(Socket, QoS, Topic, MsgId) ->
    MsgType = ?SN_SUBSCRIBE,
    Dup = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = ?SN_NORMAL_TOPIC,
    Length = byte_size(Topic) + 5,
    SubscribePacket =
        <<Length:8, MsgType:8, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            MsgId:16, Topic/binary>>,
    ?LOG("send_subscribe_msg_normal_topic Topic=~p, MsgId=~p", [Topic, MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, SubscribePacket).

send_subscribe_msg_predefined_topic(Socket, QoS, TopicId, MsgId) ->
    Length = 7,
    MsgType = ?SN_SUBSCRIBE,
    Dup = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = ?SN_PREDEFINED_TOPIC,
    SubscribePacket =
        <<Length:8, MsgType:8, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            MsgId:16, TopicId:16>>,
    ?LOG("send_subscribe_msg_predefined_topic TopicId=~p, MsgId=~p", [TopicId, MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, SubscribePacket).

send_subscribe_msg_short_topic(Socket, QoS, Topic, MsgId) ->
    Length = 7,
    MsgType = ?SN_SUBSCRIBE,
    Dup = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = ?SN_SHORT_TOPIC,
    SubscribePacket =
        <<Length:8, MsgType:8, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            MsgId:16, Topic/binary>>,
    ?LOG("send_subscribe_msg_short_topic Topic=~p, MsgId=~p", [Topic, MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, SubscribePacket).

send_subscribe_msg_reserved_topic(Socket, QoS, TopicId, MsgId) ->
    Length = 7,
    MsgType = ?SN_SUBSCRIBE,
    Dup = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = ?SN_RESERVED_TOPIC,
    SubscribePacket =
        <<Length:8, MsgType:8, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            MsgId:16, TopicId:16>>,
    ?LOG("send_subscribe_msg_reserved_topic TopicId=~p, MsgId=~p", [TopicId, MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, SubscribePacket).

send_unsubscribe_msg_predefined_topic(Socket, TopicId, MsgId) ->
    Length = 7,
    MsgType = ?SN_UNSUBSCRIBE,
    Dup = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = ?SN_PREDEFINED_TOPIC,
    UnSubscribePacket =
        <<Length:8, MsgType:8, Dup:1, 0:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            MsgId:16, TopicId:16>>,
    ?LOG("send_unsubscribe_msg_predefined_topic TopicId=~p, MsgId=~p", [TopicId, MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, UnSubscribePacket).

send_unsubscribe_msg_normal_topic(Socket, TopicName, MsgId) ->
    MsgType = ?SN_UNSUBSCRIBE,
    Dup = 0,
    QoS = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = ?SN_NORMAL_TOPIC,
    Length = 5 + byte_size(TopicName),
    UnSubscribePacket =
        <<Length:8, MsgType:8, Dup:1, QoS:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            MsgId:16, TopicName/binary>>,
    ?LOG("send_unsubscribe_msg_normal_topic TopicName=~p, MsgId=~p", [TopicName, MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, UnSubscribePacket).

send_unsubscribe_msg_short_topic(Socket, TopicId, MsgId) ->
    Length = 7,
    MsgType = ?SN_UNSUBSCRIBE,
    Dup = 0,
    Retain = 0,
    Will = 0,
    CleanSession = 0,
    TopicIdType = ?SN_SHORT_TOPIC,
    UnSubscribePacket =
        <<Length:8, MsgType:8, Dup:1, ?QOS_0:2, Retain:1, Will:1, CleanSession:1, TopicIdType:2,
            MsgId:16, TopicId/binary>>,
    ?LOG("send_unsubscribe_msg_short_topic TopicId=~p, MsgId=~p", [TopicId, MsgId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, UnSubscribePacket).

send_pingreq_msg(Socket, ClientId) ->
    Length = 2,
    MsgType = ?SN_PINGREQ,
    PingReqPacket =
        case ClientId of
            undefined ->
                <<Length:8, MsgType:8>>;
            Other ->
                Size = byte_size(Other) + 2,
                <<Size:8, MsgType:8, Other/binary>>
        end,
    ?LOG("send_pingreq_msg ClientId=~p", [ClientId]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, PingReqPacket).

make_disconnect_msg(Duration) ->
    Length = 2,
    Length2 = 4,
    MsgType = ?SN_DISCONNECT,
    case Duration of
        undefined -> <<Length:8, MsgType:8>>;
        Other -> <<Length2:8, MsgType:8, Other:16>>
    end.

send_disconnect_msg(Socket, Duration) ->
    DisConnectPacket = make_disconnect_msg(Duration),
    ?LOG("send_disconnect_msg Duration=~p", [Duration]),
    ok = gen_udp:send(Socket, ?HOST, ?PORT, DisConnectPacket).

mid(Id) -> Id.
tid(Id) -> Id.

%% filter <<2, 23>> pingresp packet
wrap_receive_response(Socket) ->
    case receive_response(Socket) of
        <<2, 23>> ->
            ct:log("PingResp"),
            wrap_receive_response(Socket);
        Other ->
            ct:log("Other: ~p", [Other]),
            Other
    end.
receive_response(Socket) ->
    receive_response(Socket, 2000).
receive_response(Socket, Timeout) ->
    receive
        {udp, Socket, _, _, Bin} ->
            ?LOG("receive_response Bin=~p~n", [Bin]),
            Bin;
        {mqttc, From, Data2} ->
            ?LOG("receive_response() ignore mqttc From=~p, Data2=~p~n", [From, Data2]),
            receive_response(Socket)
    after Timeout ->
        udp_receive_timeout
    end.

%% Wait until the channel of ClientId has reached the `disconnected' state
%% (kept alive for session resumption) and return its pid.
wait_for_disconnected_channel(ClientId) ->
    ?retry(
        100,
        20,
        begin
            [Pid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
            #{conn_state := disconnected} =
                emqx_gateway_cm:get_chan_info(mqttsn, ClientId, Pid),
            Pid
        end
    ).

%% Retire any lingering channel of ClientId and wait until it is gone.
ensure_channel_gone(ClientId) ->
    _ = emqx_gateway_cm:discard_session(mqttsn, ClientId),
    ?retry(
        100,
        20,
        ?assertEqual([], emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId))
    ),
    ok.

received_connection_closed(ClientId) ->
    receive
        {connection_closed, ClientId} ->
            true
    after 100 ->
        false
    end.

setup_connection_closed_spy() ->
    TestPid = self(),
    ok = meck:new(emqx_gateway_ctx, [passthrough, no_history, no_link]),
    ok = meck:expect(
        emqx_gateway_ctx,
        connection_closed,
        fun(Ctx, ClientId) ->
            TestPid ! {connection_closed, ClientId},
            meck:passthrough([Ctx, ClientId])
        end
    ).

with_gateway_authz_result(Protocol, ActionType, Topic, Result, Fun) ->
    Action = {?MODULE, gateway_authz_result, [Protocol, ActionType, Topic, Result]},
    ok = emqx_hooks:put('client.authorize', Action, ?HP_HIGHEST),
    try
        Fun()
    after
        ok = emqx_hooks:del('client.authorize', Action)
    end.

gateway_authz_result(
    #{protocol := Protocol},
    #{action_type := ActionType},
    Topic,
    _DefaultResult,
    Protocol,
    ActionType,
    Topic,
    Result
) ->
    {stop, #{result => Result, from => test, is_cacheable => false}};
gateway_authz_result(
    _ClientInfo,
    _Action,
    _Topic,
    DefaultResult,
    _Protocol,
    _ActionType,
    _ExpectedTopic,
    _Result
) ->
    {ok, DefaultResult}.

check_dispatched_message(Dup, QoS, Retain, TopicIdType, TopicId, Payload, Socket) ->
    PubMsg = receive_response(Socket),
    Length = 7 + byte_size(Payload),
    ?LOG("check_dispatched_message ~p~n", [PubMsg]),
    ?LOG(
        "expected ~p xx ~p~n",
        [
            <<Length, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, ?FNU:2, TopicIdType:2, TopicId:16>>,
            Payload
        ]
    ),
    <<Length, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, ?FNU:2, TopicIdType:2, TopicId:16, MsgId:16,
        Payload/binary>> = PubMsg,
    case QoS of
        0 ->
            ok;
        1 ->
            send_puback_msg(Socket, TopicId, MsgId);
        2 ->
            send_pubrel_msg(Socket, MsgId),
            ?assertEqual(<<4, ?SN_PUBCOMP, MsgId:16>>, receive_response(Socket))
    end,
    ok.

assert_publish_received(Socket, TopicId, ExpectedPayload) ->
    assert_publish_received(Socket, TopicId, ExpectedPayload, 3).

assert_publish_received(_Socket, _TopicId, ExpectedPayload, 0) ->
    error({expected_publish_not_received, ExpectedPayload});
assert_publish_received(Socket, TopicId, ExpectedPayload, Attempts) ->
    case receive_response(Socket) of
        <<_Length, ?SN_PUBLISH, _Dup:1, QoS:2, _Retain:1, ?FNU:2, ?SN_NORMAL_TOPIC:2, TopicId:16,
            MsgId:16, ExpectedPayload/binary>> ->
            QoS == 1 andalso send_puback_msg(Socket, TopicId, MsgId),
            ok;
        <<_Length, ?SN_PUBLISH, _Dup:1, QoS:2, _Retain:1, ?FNU:2, ?SN_NORMAL_TOPIC:2, TopicId:16,
            MsgId:16, _OtherPayload/binary>> ->
            QoS == 1 andalso send_puback_msg(Socket, TopicId, MsgId),
            assert_publish_received(Socket, TopicId, ExpectedPayload, Attempts - 1);
        Other ->
            error({unexpected_publish_response, Other})
    end.

current_udp_proxy_id(Pid) ->
    {esockd_udp_proxy, ProxyId, _Sock} = element(2, sys:get_state(Pid)),
    ProxyId.

get_udp_broadcast_address() ->
    "255.255.255.255".

check_publish_msg_on_udp(
    {Dup, QoS, Retain, WillBit, CleanSession, TopicType, TopicId, Payload}, UdpData
) ->
    <<HeaderUdp:5/binary, MsgId:16, PayloadIn/binary>> = UdpData,
    ct:pal("UdpData: ~p, Payload: ~p, PayloadIn: ~p", [UdpData, Payload, PayloadIn]),
    Size9 = byte_size(Payload) + 7,
    Eexp =
        <<Size9:8, ?SN_PUBLISH, Dup:1, QoS:2, Retain:1, WillBit:1, CleanSession:1, TopicType:2,
            TopicId:16>>,
    % mqtt-sn header should be same
    ?assertEqual(Eexp, HeaderUdp),
    % payload should be same
    ?assertEqual(Payload, PayloadIn),
    MsgId.

check_register_msg_on_udp(TopicName, UdpData) ->
    ct:log("UdpData: ~p~n", [UdpData]),
    <<HeaderUdp:2/binary, TopicId:16, MsgId:16, PayloadIn/binary>> = UdpData,
    Size = byte_size(TopicName) + 6,
    ?assertEqual(<<Size:8, ?SN_REGISTER>>, HeaderUdp),
    ?assertEqual(TopicName, PayloadIn),
    {TopicId, MsgId}.

check_regack_msg_on_udp(MsgId, UdpData) ->
    <<7, ?SN_REGACK, TopicId:16, MsgId:16, 0:8>> = UdpData,
    TopicId.

flush() ->
    flush([]).
flush(Msgs) ->
    receive
        M -> flush([M | Msgs])
    after 0 -> lists:reverse(Msgs)
    end.

asleep_subscriber(ClientId, TopicId) ->
    asleep_subscriber(ClientId, 1, TopicId).

asleep_subscriber(ClientId, CleanSession, TopicId) ->
    Socket = connected_subscriber(ClientId, CleanSession, TopicId),
    send_disconnect_msg(Socket, 60),
    ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket)),
    Socket.

connected_subscriber(ClientId, TopicId) ->
    connected_subscriber(ClientId, 1, TopicId).

connected_subscriber(ClientId, CleanSession, TopicId) ->
    Socket = ensure_connected_client(ClientId, CleanSession),
    emqx_common_test_helpers:on_exit(fun() -> ensure_channel_gone(ClientId) end),
    send_subscribe_msg_predefined_topic(Socket, ?QOS_2, TopicId, 1),
    ?assertMatch(<<8, ?SN_SUBACK, _, ?PREDEF_TOPIC_ID1:16, 1:16, 0>>, receive_response(Socket)),
    Socket.

ensure_connected_client(ClientId) ->
    ensure_connected_client(ClientId, 1).

ensure_connected_client(ClientId, CleanSession) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    send_connect_msg(Socket, ClientId, CleanSession),
    ?assertEqual(<<3, ?SN_CONNACK, 0>>, receive_response(Socket)),
    Socket.

channel_pid(ClientId) ->
    [ChanPid] = emqx_gateway_cm:lookup_by_clientid(mqttsn, ClientId),
    ChanPid.

channel_stats(ClientId) ->
    maps:from_list(emqx_gateway_conn:stats(channel_pid(ClientId))).

resume_takeover_timer(Pid) ->
    channel_timer(Pid, resume_takeover).

channel_timer(Pid, Timer) ->
    maps:get(Timer, channel_timers(Pid)).

channel_timers(Pid) ->
    Channel = element(11, sys:get_state(Pid)),
    element(15, Channel).

-doc "MQTT-SN maps MQTT quota rejection to congestion and accepts connections after recovery.".
t_connect_hook_quota_rejection(_) ->
    ClientId = ?CLIENTID,
    emqx_gateway_test_utils:with_connect_rejection(?RC_QUOTA_EXCEEDED, fun() ->
        check_hook_connect(ClientId, ?SN_RC_CONGESTION)
    end),
    check_hook_connect(ClientId, ?SN_RC_ACCEPTED).

check_hook_connect(ClientId, ReturnCode) ->
    {ok, Socket} = gen_udp:open(0, [binary]),
    try
        send_connect_msg(Socket, ClientId),
        ?assertEqual(<<3, ?SN_CONNACK, ReturnCode>>, receive_response(Socket)),
        case ReturnCode of
            ?SN_RC_ACCEPTED ->
                send_disconnect_msg(Socket, undefined),
                ?assertEqual(<<2, ?SN_DISCONNECT>>, receive_response(Socket));
            _ ->
                ok
        end
    after
        gen_udp:close(Socket)
    end.
