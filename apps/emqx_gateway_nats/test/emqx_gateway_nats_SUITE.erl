%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_gateway_nats_SUITE).

-include("emqx_nats.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-compile(export_all).
-compile(nowarn_export_all).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    application:load(emqx_gateway_nats),
    Apps = emqx_cth_suite:start(
        [
            emqx,
            emqx_conf,
            emqx_auth,
            emqx_gateway,
            emqx_management,
            {emqx_dashboard, "dashboard.listeners.http { enable = true, bind = 18083 }"},
            emqx_gateway_nats
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    emqx_common_test_http:create_default_app(),
    _ = application:ensure_all_started(emqx_gateway_nats),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_common_test_http:delete_default_app(),
    emqx_cth_suite:stop(?config(apps, Config)),
    ok.

init_per_testcase(_TestCase, Config) ->
    _ = emqx_gateway_conf:unload_gateway(nats),
    ct:sleep(100),
    case needs_gateway(_TestCase) of
        true ->
            Port = emqx_common_test_helpers:select_free_port(tcp),
            Conf = nats_conf(Port),
            {ok, _} = emqx_gateway_conf:load_gateway(nats, Conf),
            ok = assert_can_connect(Port, 10),
            _ = emqx_gateway_test_utils:disable_gateway_auth(<<"nats">>),
            [
                {client_opts, default_client_opts(Port)},
                {group_name, tcp},
                {nats_port, Port}
                | Config
            ];
        false ->
            Config
    end.

end_per_testcase(TestCase, _Config) ->
    case needs_gateway(TestCase) of
        true ->
            _ = emqx_gateway_conf:unload_gateway(nats),
            ok;
        false ->
            ok
    end.

%%--------------------------------------------------------------------
%% Test Cases
%%--------------------------------------------------------------------

t_load_badconf_listener_in_use(_Config) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    {ok, LSock} = gen_tcp:listen(Port, [binary, {active, false}]),
    Conf = nats_conf(Port),
    try
        ?assertMatch({error, {badconf, _}}, emqx_gateway_conf:load_gateway(nats, Conf))
    after
        gen_tcp:close(LSock)
    end.

t_load_update_unload(_Config) ->
    Port1 = emqx_common_test_helpers:select_free_port(tcp),
    Port2 = emqx_common_test_helpers:select_free_port(tcp),
    Conf1 = nats_conf(Port1),
    {ok, _} = emqx_gateway_conf:load_gateway(nats, Conf1),
    ok = assert_can_connect(Port1, 10),
    Raw0 = emqx:get_raw_config([gateway]),
    Raw1 = Raw0#{<<"nats">> => nats_raw_conf(Port2)},
    ?assertMatch({ok, _}, emqx:update_config([gateway], Raw1)),
    ok = assert_can_connect(Port2, 10),
    ok = emqx_gateway_conf:unload_gateway(nats),
    ?assertMatch({error, _}, gen_tcp:connect("127.0.0.1", Port2, [binary], 1000)).

t_update_error_listener_in_use(_Config) ->
    Port1 = emqx_common_test_helpers:select_free_port(tcp),
    Port2 = emqx_common_test_helpers:select_free_port(tcp),
    Conf1 = nats_conf(Port1),
    {ok, _} = emqx_gateway_conf:load_gateway(nats, Conf1),
    {ok, LSock} = gen_tcp:listen(Port2, [binary, {active, false}]),
    try
        GwConf0 = emqx:get_config([gateway, nats]),
        GwConf1 = emqx_utils_maps:deep_put([listeners, tcp, default, bind], GwConf0, Port2),
        ?assertMatch({error, _}, emqx_gateway:update(nats, GwConf1))
    after
        gen_tcp:close(LSock),
        _ = emqx_gateway_conf:unload_gateway(nats)
    end.

t_gateway_client_management(Config) ->
    ClientOpts = maps:merge(
        ?config(client_opts, Config),
        #{
            user => <<"test_user">>,
            verbose => true
        }
    ),

    %% Start a client
    {ok, Client} = emqx_nats_client:start_link(ClientOpts),
    {ok, [_]} = emqx_nats_client:receive_message(Client),
    ok = emqx_nats_client:connect(Client),
    {ok, [_]} = emqx_nats_client:receive_message(Client),

    %% Test list clients
    %% the channel is registered into the gateway connection-manager
    %% asynchronously after the connect ack is sent, so retry until the
    %% client appears in the list
    [ClientInfo0] = ?retry(
        100, 30, [_] = emqx_gateway_test_utils:list_gateway_clients(<<"nats">>)
    ),
    ?assertEqual(<<"test_user">>, maps:get(username, ClientInfo0)),
    %% ClientId assigned by emqx_gateway_nats, it's a random string.
    %% We can get it from the client info.
    ClientId = maps:get(clientid, ClientInfo0),

    %% Test get client info
    ClientInfo = emqx_gateway_test_utils:get_gateway_client(<<"nats">>, ClientId),
    ?assertEqual(ClientId, maps:get(clientid, ClientInfo)),
    ?assertEqual(true, maps:get(connected, ClientInfo)),

    %% Test kick client
    ok = emqx_gateway_test_utils:kick_gateway_client(<<"nats">>, ClientId),
    {ok, [ErrorMsg]} = emqx_nats_client:receive_message(Client),
    ?assertMatch(
        #nats_frame{
            operation = ?OP_ERR,
            message = <<"Kicked out">>
        },
        ErrorMsg
    ),

    emqx_nats_client:stop(Client).

t_gateway_client_subscription_management(Config) ->
    ClientOpts = maps:merge(
        ?config(client_opts, Config),
        #{
            user => <<"test_user">>,
            verbose => true
        }
    ),
    Topic = <<"test/subject">>,
    Subject = <<"test.subject">>,
    QueueSubject = <<"test.subject.queue">>,
    Queue = <<"queue-1">>,
    %% Start a client
    {ok, Client} = emqx_nats_client:start_link(ClientOpts),
    {ok, [_]} = emqx_nats_client:receive_message(Client),
    ok = emqx_nats_client:connect(Client),
    {ok, [_]} = emqx_nats_client:receive_message(Client),

    %% the channel is registered into the gateway connection-manager
    %% asynchronously after the connect ack is sent, so retry until the
    %% client appears in the list
    [ClientInfo0] = ?retry(
        100, 30, [_] = emqx_gateway_test_utils:list_gateway_clients(<<"nats">>)
    ),
    ?assertEqual(<<"test_user">>, maps:get(username, ClientInfo0)),
    ClientId = maps:get(clientid, ClientInfo0),

    %% Create subscription by client
    ok = emqx_nats_client:subscribe(Client, Subject, <<"sid-1">>),
    {ok, [SubAck]} = emqx_nats_client:receive_message(Client),
    ?assertMatch(
        #nats_frame{
            operation = ?OP_OK
        },
        SubAck
    ),

    %% Create queue subscription by client
    ok = emqx_nats_client:subscribe(Client, QueueSubject, <<"sid-2">>, Queue),
    {ok, [SubAck2]} = emqx_nats_client:receive_message(Client),
    ?assertMatch(
        #nats_frame{
            operation = ?OP_OK
        },
        SubAck2
    ),

    %% Verify subscription list
    Subscriptions = emqx_gateway_test_utils:get_gateway_client_subscriptions(<<"nats">>, ClientId),
    ?assertEqual(2, length(Subscriptions)),

    %% XXX: Not implemented yet
    ?assertMatch(
        {400, _},
        emqx_gateway_test_utils:create_gateway_client_subscription(<<"nats">>, ClientId, Topic)
    ),

    %% XXX: Not implemented yet
    ?assertMatch(
        {400, _},
        emqx_gateway_test_utils:delete_gateway_client_subscription(<<"nats">>, ClientId, Topic)
    ),

    %% Delete subscription by client
    ok = emqx_nats_client:unsubscribe(Client, <<"sid-1">>),
    {ok, [UnsubAck]} = emqx_nats_client:receive_message(Client),
    ?assertMatch(
        #nats_frame{
            operation = ?OP_OK
        },
        UnsubAck
    ),
    %% Delete queue subscription by client
    ok = emqx_nats_client:unsubscribe(Client, <<"sid-2">>),
    {ok, [UnsubAck2]} = emqx_nats_client:receive_message(Client),
    ?assertMatch(
        #nats_frame{
            operation = ?OP_OK
        },
        UnsubAck2
    ),

    ?assertEqual(
        [], emqx_gateway_test_utils:get_gateway_client_subscriptions(<<"nats">>, ClientId)
    ),

    emqx_nats_client:stop(Client).

t_clientinfo_override_with_empty_clientid(Config) ->
    update_nats_with_clientinfo_override(#{<<"clientid">> => <<>>}),

    ClientOpts = maps:merge(
        ?config(client_opts, Config),
        #{
            user => <<"test_user">>,
            pass => <<"password">>,
            verbose => true
        }
    ),
    {ok, Client} = emqx_nats_client:start_link(ClientOpts),
    {ok, [_]} = emqx_nats_client:receive_message(Client),
    ok = emqx_nats_client:connect(Client),
    {ok, [_]} = emqx_nats_client:receive_message(Client),

    %% The gateway registers the client after CONNECT asynchronously.
    [ClientInfo] = ?retry(100, 50, [_] = find_client_by_username(<<"test_user">>)),
    ?assertNotEqual(undefined, maps:get(clientid, ClientInfo)),
    ?assertNotEqual(<<>>, maps:get(clientid, ClientInfo)),

    emqx_nats_client:stop(Client).

t_clientinfo_override_with_prefix_and_empty_clientid(Config) ->
    update_nats_with_clientinfo_override(#{<<"clientid">> => <<"prefix-${Packet.clientid}">>}),

    ClientOpts = maps:merge(
        ?config(client_opts, Config),
        #{
            user => <<"test_user">>,
            pass => <<"password">>,
            verbose => true
        }
    ),
    {ok, Client} = emqx_nats_client:start_link(ClientOpts),
    {ok, [_]} = emqx_nats_client:receive_message(Client),
    ok = emqx_nats_client:connect(Client),
    {ok, [_]} = emqx_nats_client:receive_message(Client),

    %% The gateway registers the client after CONNECT asynchronously.
    [ClientInfo] = ?retry(100, 50, [_] = find_client_by_username(<<"test_user">>)),
    ?assertNotEqual(undefined, maps:get(clientid, ClientInfo)),
    ?assertEqual(<<"prefix-">>, maps:get(clientid, ClientInfo)),

    update_nats_with_clientinfo_override(#{}),
    emqx_nats_client:stop(Client).

-doc """
After a successful CONNECT, the channel info does not contain the password:
not in the client info and not in the stored CONNECT parameters.
""".
t_connect_credentials_not_kept(Config) ->
    Password = <<"nats-password-not-kept">>,
    ClientOpts = maps:merge(
        ?config(client_opts, Config),
        #{
            user => <<"test_user">>,
            pass => Password,
            verbose => true
        }
    ),
    {ok, Client} = emqx_nats_client:start_link(ClientOpts),
    try
        {ok, [_]} = emqx_nats_client:receive_message(Client),
        ok = emqx_nats_client:connect(Client),
        {ok, [_]} = emqx_nats_client:receive_message(Client),
        [#{clientid := ClientId}] = ?retry(100, 50, [_] = find_client_by_username(<<"test_user">>)),
        Info = emqx_gateway_cm:get_chan_info(nats, ClientId),
        ?assertMatch(#{conninfo := #{conn_params := #{<<"user">> := <<"test_user">>}}}, Info),
        ?assertNot(maps:is_key(password, maps:get(clientinfo, Info))),
        Rendered = unicode:characters_to_binary(io_lib:format("~0p", [Info])),
        ?assertEqual(nomatch, binary:match(Rendered, Password))
    after
        emqx_nats_client:stop(Client)
    end.

t_schema_coverage(_Config) ->
    _ = emqx_nats_schema:fields(wss_listener),
    _ = emqx_nats_schema:desc(wss_listener),
    ok.

-doc "The NATS gateway exchanges INFO and PING/PONG after an upgrade without a subprotocol.".
t_ws_optional_subprotocol(_Config) ->
    {ok, _} = application:ensure_all_started(gun),
    lists:foreach(fun check_ws_optional_subprotocol/1, [<<>>, <<"NATS">>]).

check_ws_optional_subprotocol(SupportedSubprotocols) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    Listener = #{
        <<"type">> => <<"ws">>,
        <<"name">> => <<"default">>,
        <<"bind">> => Port,
        <<"websocket">> => #{
            <<"path">> => <<"/nats">>,
            <<"fail_if_no_subprotocol">> => false,
            <<"supported_subprotocols">> => SupportedSubprotocols
        }
    },
    {ok, _} = emqx_gateway_conf:load_gateway(nats, nats_conf_list([Listener])),
    try
        check_nats_ws_exchange(Port)
    after
        _ = emqx_gateway_conf:unload_gateway(nats)
    end.

check_nats_ws_exchange(Port) ->
    {ok, ConnPid} = gun:open("127.0.0.1", Port, #{retry => 0, protocols => [http]}),
    try
        {ok, _} = gun:await_up(ConnPid, 5000),
        StreamRef = gun:ws_upgrade(ConnPid, "/nats"),
        receive
            {gun_upgrade, ConnPid, StreamRef, [<<"websocket">>], Headers} ->
                ?assertEqual(false, lists:keymember(<<"sec-websocket-protocol">>, 1, Headers));
            {gun_response, ConnPid, StreamRef, _, Status, _} ->
                ct:fail({unexpected_upgrade_status, Status});
            {gun_error, ConnPid, StreamRef, Reason} ->
                ct:fail({ws_upgrade_error, Reason})
        after 5000 ->
            ct:fail(ws_upgrade_timeout)
        end,
        receive
            {gun_ws, ConnPid, StreamRef, {binary, <<"INFO ", _/binary>>}} -> ok
        after 5000 ->
            ct:fail(nats_info_timeout)
        end,
        ok = gun:ws_send(ConnPid, StreamRef, {text, <<"PING", 13, 10>>}),
        receive
            {gun_ws, ConnPid, StreamRef, {binary, <<"PONG", 13, 10>>}} -> ok
        after 5000 ->
            ct:fail(nats_pong_timeout)
        end
    after
        gun:close(ConnPid)
    end.

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

nats_conf(Port) ->
    nats_conf_list([listener(<<"default">>, Port)]).

nats_conf_list(Listeners) ->
    #{
        <<"server_id">> => <<"emqx_nats_gateway">>,
        <<"server_name">> => <<"emqx_nats_gateway">>,
        <<"default_heartbeat_interval">> => <<"2s">>,
        <<"heartbeat_wait_timeout">> => <<"1s">>,
        <<"protocol">> => #{<<"max_payload_size">> => 1024},
        <<"listeners">> => Listeners
    }.

listener(Name, Port) ->
    #{
        <<"type">> => <<"tcp">>,
        <<"name">> => Name,
        <<"bind">> => Port
    }.

nats_raw_conf(Port) ->
    #{
        <<"server_id">> => <<"emqx_nats_gateway">>,
        <<"server_name">> => <<"emqx_nats_gateway">>,
        <<"default_heartbeat_interval">> => <<"2s">>,
        <<"heartbeat_wait_timeout">> => <<"1s">>,
        <<"protocol">> => #{<<"max_payload_size">> => 1024},
        <<"listeners">> => #{
            <<"tcp">> => #{
                <<"default">> => #{<<"bind">> => Port}
            }
        }
    }.

assert_can_connect(_Port, 0) ->
    exit({connect_failed, timeout});
assert_can_connect(Port, Attempts) ->
    case gen_tcp:connect("127.0.0.1", Port, [binary], 1000) of
        {ok, Socket} ->
            gen_tcp:close(Socket),
            ok;
        _Error ->
            timer:sleep(200),
            assert_can_connect(Port, Attempts - 1)
    end.

default_client_opts(Port) ->
    #{
        host => "tcp://127.0.0.1",
        port => Port,
        verbose => false
    }.

needs_gateway(TestCase) ->
    lists:member(
        TestCase,
        [
            t_connect_hook_rejection,
            t_gateway_client_management,
            t_gateway_client_subscription_management,
            t_clientinfo_override_with_empty_clientid,
            t_clientinfo_override_with_prefix_and_empty_clientid,
            t_connect_credentials_not_kept
        ]
    ).

update_nats_with_clientinfo_override(ClientInfoOverride) ->
    DefaultOverride = #{
        <<"username">> => <<"${Packet.user}">>,
        <<"password">> => <<"${Packet.pass}">>
    },
    ClientInfoOverride1 = maps:merge(DefaultOverride, ClientInfoOverride),
    Conf = emqx:get_raw_config([gateway, nats]),
    emqx_gateway_conf:update_gateway(
        nats,
        Conf#{<<"clientinfo_override">> => ClientInfoOverride1}
    ).

find_client_by_username(Username) ->
    ClientInfos = emqx_gateway_test_utils:list_gateway_clients(<<"nats">>),
    lists:filter(
        fun(ClientInfo) ->
            maps:get(username, ClientInfo) =:= Username
        end,
        ClientInfos
    ).

-doc "NATS returns a numeric hook rejection as -ERR and connects after the hook is removed.".
t_connect_hook_rejection(Config) ->
    Port = ?config(nats_port, Config),
    emqx_gateway_test_utils:with_quota_exceeded(fun() ->
        check_hook_connect(Port, rejected)
    end),
    ListenerId = emqx_gateway_utils:listener_id(nats, tcp, default),
    ?retry(
        20,
        100,
        ?assertEqual(
            1,
            proplists:get_value(quota_exceeded, esockd:get_shutdown_count({ListenerId, Port}))
        )
    ),
    check_hook_connect(Port, accepted).

check_hook_connect(Port, Expected) ->
    Options = maps:put(verbose, true, default_client_opts(Port)),
    {ok, Client} = emqx_nats_client:start_link(Options),
    try
        ?assertMatch(
            {ok, [#nats_frame{operation = ?OP_INFO}]},
            emqx_nats_client:receive_message(Client)
        ),
        ok = emqx_nats_client:connect(Client),
        case Expected of
            rejected ->
                ?assertMatch(
                    {ok, [
                        #nats_frame{
                            operation = ?OP_ERR, message = <<"Login Failed: Quota exceeded">>
                        },
                        tcp_closed
                    ]},
                    emqx_nats_client:receive_message(Client, 2)
                );
            accepted ->
                ?assertMatch(
                    {ok, [#nats_frame{operation = ?OP_OK}]},
                    emqx_nats_client:receive_message(Client)
                ),
                ok = emqx_nats_client:ping(Client),
                ?assertMatch(
                    {ok, [#nats_frame{operation = ?OP_PONG}]},
                    emqx_nats_client:receive_message(Client)
                )
        end
    after
        emqx_nats_client:stop(Client)
    end.
