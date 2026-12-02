%%--------------------------------------------------------------------
%% Copyright (c) 2018-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_listeners_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("emqx/include/asserts.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(SERVER_KEY_PASSWORD, "sErve7r8Key$!").

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    generate_tls_certs(Config),
    WorkDir = emqx_cth_suite:work_dir(Config),
    Apps = emqx_cth_suite:start([quicer, emqx], #{work_dir => WorkDir}),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(apps, Config)).

init_per_testcase(Case, Config) when
    Case =:= t_start_stop_listeners;
    Case =:= t_restart_listeners;
    Case =:= t_wait_for_stop_listeners;
    Case =:= t_restart_listeners_with_hibernate_after_disabled
->
    ok = emqx_listeners:stop(),
    Config;
init_per_testcase(_, Config) ->
    ok = emqx_listeners:start(),
    Config.

end_per_testcase(_, _Config) ->
    ok.

t_start_stop_listeners(_) ->
    ok = emqx_listeners:start(),
    ?assertException(error, _, emqx_listeners:start_listener(ws, {"127.0.0.1", 8083}, #{})),
    ok = emqx_listeners:stop().

t_wait_for_stop_listeners(_) ->
    ok = emqx_listeners:start(),
    meck:new([cowboy], [passthrough, no_history, no_link]),
    %% mock stop_listener return ok but listen port is still open
    meck:expect(cowboy, stop_listener, fun(_) -> ok end),
    List = [
        {<<"ws:default">>, {"127.0.0.1", 8083}},
        {<<"wss:default">>, {"127.0.0.1", 8084}}
    ],
    lists:foreach(
        fun({Id, ListenerOn}) ->
            Start = erlang:system_time(seconds),
            ok = emqx_listeners:stop_listener(Id),
            ?assertEqual(timeout, emqx_listeners:wait_listener_stopped(ListenerOn)),
            End = erlang:system_time(seconds),
            ?assert(End - Start >= 9, "wait_listener_stopped should wait at least 9 seconds")
        end,
        List
    ),
    meck:unload(cowboy),
    lists:foreach(
        fun({Id, ListenerOn}) ->
            ok = emqx_listeners:stop_listener(Id),
            ?assertEqual(ok, emqx_listeners:wait_listener_stopped(ListenerOn))
        end,
        List
    ),
    ok = emqx_listeners:stop(),
    ok.

t_restart_listeners(_) ->
    ok = emqx_listeners:start(),
    ok = emqx_listeners:stop(),
    ok = emqx_listeners:restart(),
    ok = emqx_listeners:stop().

t_restart_listeners_with_hibernate_after_disabled(_Config) ->
    OldLConf = emqx_config:get([listeners]),
    maps:foreach(
        fun(LType, Listeners) ->
            maps:foreach(
                fun(Name, Opts) ->
                    case maps:is_key(ssl_options, Opts) of
                        true ->
                            emqx_config:put(
                                [
                                    listeners,
                                    LType,
                                    Name,
                                    ssl_options,
                                    hibernate_after
                                ],
                                undefined
                            );
                        _ ->
                            skip
                    end
                end,
                Listeners
            )
        end,
        OldLConf
    ),
    ok = emqx_listeners:start(),
    ok = emqx_listeners:stop(),
    ok = emqx_listeners:restart(),
    ok = emqx_listeners:stop(),
    emqx_config:put([listeners], OldLConf).

t_client_attr_as_mountpoint(_Config) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    ListenerConf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"mountpoint">> => <<"groups/${client_attrs.ns}/">>
    },
    {ok, Compiled} = emqx_variform:compile("nth(1,tokens(clientid,'-'))"),
    emqx_config:put_zone_conf(default, [mqtt, client_attrs_init], [
        #{
            expression => Compiled,
            set_as_attr => <<"ns">>
        }
    ]),
    with_listener(tcp, attr_as_moutpoint, ListenerConf, fun() ->
        {ok, Client} = emqtt:start_link(#{
            hosts => [{"127.0.0.1", Port}],
            clientid => <<"abc-123">>
        }),
        unlink(Client),
        {ok, _} = emqtt:connect(Client),
        TopicPrefix = atom_to_binary(?FUNCTION_NAME),
        SubTopic = <<TopicPrefix/binary, "/#">>,
        MatchTopic = <<"groups/abc/", TopicPrefix/binary, "/1">>,
        {ok, _, [1]} = emqtt:subscribe(Client, SubTopic, 1),
        ?assertMatch([_], emqx_router:match_routes(MatchTopic)),
        emqtt:stop(Client)
    end),
    emqx_config:put_zone_conf(default, [mqtt, client_attrs_init], []),
    ok.

-doc """
A listener whose mountpoint renders to a value with `+` or `#` refuses the client.
""".
t_mountpoint_wildcard_level_refused(_Config) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    ListenerConf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"mountpoint">> => <<"t/${clientid}/">>
    },
    with_listener(tcp, ?FUNCTION_NAME, ListenerConf, fun() ->
        ?assertMatch(
            {error, {not_authorized, _}},
            mqtt_connect(Port, #{clientid => <<"+">>, proto_ver => v5})
        ),
        ?assertMatch(
            {error, {unauthorized_client, _}},
            mqtt_connect(Port, #{clientid => <<"#">>, proto_ver => v4})
        ),
        ?assertMatch(
            {error, {not_authorized, _}},
            mqtt_connect(Port, #{clientid => <<"a#b">>, proto_ver => v5})
        ),
        ?assertMatch(
            {error, {not_authorized, _}},
            mqtt_connect(Port, #{clientid => <<"a+b">>, proto_ver => v5})
        ),
        ?assertEqual([], emqx_cm:lookup_channels(<<"+">>)),
        ?assertEqual([], emqx_cm:lookup_channels(<<"a#b">>)),
        ?assertEqual([], emqx_cm:lookup_channels(<<"a+b">>)),
        ok = assert_mounted_pubsub(Port, #{clientid => <<"abc">>}, <<"t/abc/data">>)
    end).

-doc "Same as `t_mountpoint_wildcard_level_refused`, with the username in the mountpoint.".
t_mountpoint_wildcard_level_refused_username(_Config) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    ListenerConf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"mountpoint">> => <<"${username}/">>
    },
    with_listener(tcp, ?FUNCTION_NAME, ListenerConf, fun() ->
        ?assertMatch(
            {error, {not_authorized, _}},
            mqtt_connect(Port, #{clientid => <<"c1">>, username => <<"+">>, proto_ver => v5})
        ),
        ?assertMatch(
            {error, {unauthorized_client, _}},
            mqtt_connect(Port, #{clientid => <<"c2">>, username => <<"#">>, proto_ver => v4})
        ),
        ?assertMatch(
            {error, {not_authorized, _}},
            mqtt_connect(Port, #{
                clientid => <<"c3">>, username => <<"u+1@example.com">>, proto_ver => v5
            })
        ),
        ok = assert_mounted_pubsub(
            Port,
            #{clientid => <<"c4">>, username => <<"u1@example.com">>},
            <<"u1@example.com/data">>
        )
    end).

mqtt_connect(Port, Opts) ->
    {ok, Client} = emqtt:start_link(Opts#{hosts => [{"127.0.0.1", Port}]}),
    unlink(Client),
    case emqtt:connect(Client) of
        {ok, _} ->
            {ok, Client};
        Error ->
            catch emqtt:stop(Client),
            Error
    end.

assert_mounted_pubsub(Port, Opts, MountedTopic) ->
    {ok, Client} = mqtt_connect(Port, Opts),
    try
        {ok, _, [1]} = emqtt:subscribe(Client, <<"data">>, 1),
        ?assertMatch([_], emqx_router:match_routes(MountedTopic)),
        {ok, _} = emqtt:publish(Client, <<"data">>, <<"hello">>, 1),
        receive
            {publish, #{topic := Topic, payload := Payload}} ->
                ?assertEqual({<<"data">>, <<"hello">>}, {Topic, Payload})
        after 1000 ->
            ct:fail({no_message_received, Opts})
        end
    after
        emqtt:stop(Client)
    end.

t_current_conns_tcp(_Config) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    Conf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"max_connections">> => 42
    },
    with_listener(tcp, curconns, Conf, fun() ->
        ?assertEqual(
            0,
            emqx_listeners:current_conns('tcp:curconns', {{127, 0, 0, 1}, Port})
        )
    end).

t_tcp_chunk_parsing_conn(_Config) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    Conf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"tcp_backend">> => <<"gen_tcp">>,
        <<"parse_unit">> => <<"chunk">>
    },
    with_listener(tcp, ?FUNCTION_NAME, Conf, fun() ->
        Client = emqtt_connect_tcp({127, 0, 0, 1}, Port),
        pong = emqtt:ping(Client),
        CState = emqx_cth_broker:connection_state(Client),
        ?assertMatch(#{listener := {tcp, ?FUNCTION_NAME}}, CState),
        ?assertMatch(#{parser := Tuple} when element(1, Tuple) =:= options, CState)
    end).

t_tcp_socket_conn(_Config) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    Conf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"tcp_backend">> => <<"socket">>
    },
    with_listener(tcp, ?FUNCTION_NAME, Conf, fun() ->
        Client = emqtt_connect_tcp({127, 0, 0, 1}, Port),
        pong = emqtt:ping(Client),
        ?assertEqual(
            emqx_socket_connection,
            emqx_cth_broker:connection_info(connmod, Client)
        )
    end).

t_ssl_chunk_parsing_conn(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Port = emqx_common_test_helpers:select_free_port(ssl),
    Conf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => filename:join(PrivDir, "ca.pem"),
            <<"certfile">> => filename:join(PrivDir, "server.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server.key")
        },
        <<"parse_unit">> => <<"chunk">>
    },
    with_listener(ssl, ?FUNCTION_NAME, Conf, fun() ->
        Client = emqtt_connect_ssl({127, 0, 0, 1}, Port, [{verify, verify_none}]),
        pong = emqtt:ping(Client),
        ClientId = proplists:get_value(clientid, emqtt:info(Client)),
        [CPid] = emqx_cm:lookup_channels(ClientId),
        CState = emqx_connection:get_state(CPid),
        ?assertMatch(#{listener := {ssl, ?FUNCTION_NAME}}, CState),
        ?assertMatch(#{parser := Tuple} when element(1, Tuple) =:= options, CState)
    end).

t_wss_conn(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Port = emqx_common_test_helpers:select_free_port(ssl),
    Conf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => filename:join(PrivDir, "ca.pem"),
            <<"certfile">> => filename:join(PrivDir, "server.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server.key")
        }
    },
    with_listener(wss, wssconn, Conf, fun() ->
        {ok, Socket} = ssl:connect({127, 0, 0, 1}, Port, [{verify, verify_none}], 1000),
        ok = ssl:close(Socket)
    end).

t_tls13_session_resumption(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Port = emqx_common_test_helpers:select_free_port(ssl),
    %% Generate a valid session ticket seed (at least 16 bytes)
    Seed = base64:encode(crypto:strong_rand_bytes(32), #{padding => false, mode => urlsafe}),
    %% Configure node-level session ticket seed
    OldSeed = emqx_config:get([node, tls_stateless_tickets_seed], <<>>),
    emqx_config:put([node, tls_stateless_tickets_seed], Seed),
    %% Setup base SSL options for client
    %% Note: server.pem and client.pem are signed by ca-next, so use ca-next.pem as CA
    ClientSslOpts = [
        {verify, verify_peer},
        {versions, ['tlsv1.3']},
        {session_tickets, manual},
        {active, true},
        {keyfile, filename:join(PrivDir, "client.key")},
        {certfile, filename:join(PrivDir, "client.pem")},
        {cacertfile, filename:join(PrivDir, "ca-next.pem")},
        {customize_hostname_check, [
            {match_fun, fun(_CertDomain, _UserDomain) -> true end}
        ]}
    ],
    Conf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => filename:join(PrivDir, "ca-next.pem"),
            <<"certfile">> => filename:join(PrivDir, "server.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server.key"),
            <<"session_tickets">> => <<"stateless">>
        }
    },
    try
        with_listener(ssl, ?FUNCTION_NAME, Conf, fun() ->
            %% Test TLS 1.3 session resumption
            Result = emqx_tls13_client:run2("127.0.0.1", Port, ClientSslOpts),
            ?assertEqual(ok, Result)
        end)
    after
        %% Restore original seed config
        emqx_config:put([node, tls_stateless_tickets_seed], OldSeed)
    end.

t_tls13_session_resumption_disabled(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Port = emqx_common_test_helpers:select_free_port(ssl),
    %% Ensure seed is empty (default) so no tickets will be generated
    OldSeed = emqx_config:get([node, tls_stateless_tickets_seed], <<>>),
    emqx_config:put([node, tls_stateless_tickets_seed], <<>>),
    %% Setup base SSL options for client
    ClientSslOpts = [
        {verify, verify_peer},
        {versions, ['tlsv1.3']},
        {session_tickets, manual},
        {active, true},
        {keyfile, filename:join(PrivDir, "client.key")},
        {certfile, filename:join(PrivDir, "client.pem")},
        {cacertfile, filename:join(PrivDir, "ca-next.pem")},
        {customize_hostname_check, [
            {match_fun, fun(_CertDomain, _UserDomain) -> true end}
        ]}
    ],
    Conf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => filename:join(PrivDir, "ca-next.pem"),
            <<"certfile">> => filename:join(PrivDir, "server.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server.key"),
            <<"session_tickets">> => <<"stateless">>
        }
    },
    try
        with_listener(ssl, ?FUNCTION_NAME, Conf, fun() ->
            %% Test that no session ticket is received when seed is empty
            %% The client should fail with no_session_ticket_received
            Result = emqx_tls13_client:run2("127.0.0.1", Port, ClientSslOpts),
            ?assertMatch({error, no_session_ticket_received}, Result)
        end)
    after
        %% Restore original seed config
        emqx_config:put([node, tls_stateless_tickets_seed], OldSeed)
    end.

t_quic_conn(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Port = emqx_common_test_helpers:select_free_port(quic),
    Conf = #{
        <<"bind">> => format_bind({"127.0.0.1", Port}),
        <<"ssl_options">> => #{
            <<"password">> => ?SERVER_KEY_PASSWORD,
            <<"certfile">> => filename:join(PrivDir, "server-password.pem"),
            <<"cacertfile">> => filename:join(PrivDir, "ca.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server-password.key")
        }
    },
    with_listener(quic, ?FUNCTION_NAME, Conf, fun() ->
        {ok, Conn} = quicer:connect(
            {127, 0, 0, 1},
            Port,
            [
                {verify, verify_none},
                {alpn, ["mqtt"]}
            ],
            1000
        ),
        ok = quicer:close_connection(Conn)
    end).

t_ssl_password_cert(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Port = emqx_common_test_helpers:select_free_port(ssl),
    SSLOptsPWD = #{
        <<"password">> => ?SERVER_KEY_PASSWORD,
        <<"certfile">> => filename:join(PrivDir, "server-password.pem"),
        <<"cacertfile">> => filename:join(PrivDir, "ca.pem"),
        <<"keyfile">> => filename:join(PrivDir, "server-password.key")
    },
    LConf = #{
        <<"enable">> => true,
        <<"bind">> => format_bind({{127, 0, 0, 1}, Port}),
        <<"ssl_options">> => SSLOptsPWD
    },
    with_listener(ssl, ?FUNCTION_NAME, LConf, fun() ->
        {ok, SSLSocket} = ssl:connect("127.0.0.1", Port, [{verify, verify_none}]),
        ssl:close(SSLSocket)
    end).

t_ssl_update_opts(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Host = "127.0.0.1",
    Port = emqx_common_test_helpers:select_free_port(ssl),
    Conf = #{
        <<"enable">> => true,
        <<"bind">> => format_bind({Host, Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => filename:join(PrivDir, "ca.pem"),
            <<"password">> => ?SERVER_KEY_PASSWORD,
            <<"certfile">> => filename:join(PrivDir, "server-password.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server-password.key"),
            <<"verify">> => verify_none
        }
    },
    ClientSSLOpts = [
        {verify, verify_peer},
        {customize_hostname_check, [{match_fun, fun(_, _) -> true end}]}
    ],
    Name = ?FUNCTION_NAME,
    with_listener(ssl, Name, Conf, fun() ->
        %% Client connects successfully.
        ct:pal("attempting successful connection"),
        C1 = emqtt_connect_ssl(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca.pem")} | ClientSSLOpts
        ]),

        %% Change the listener SSL configuration: another set of cert/key files.
        ct:pal("updating config"),
        {ok, _} = emqx:update_config(
            [listeners, ssl, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"cacertfile">> => filename:join(PrivDir, "ca-next.pem"),
                    <<"certfile">> => filename:join(PrivDir, "server.pem"),
                    <<"keyfile">> => filename:join(PrivDir, "server.key")
                }
            }}
        ),

        %% Unable to connect with old SSL options, server's cert is signed by another CA.
        ct:pal("attempting connection with unknown CA"),
        ?assertError(
            {tls_alert, {unknown_ca, _}},
            emqtt_connect_ssl(Host, Port, [
                {cacertfile, filename:join(PrivDir, "ca.pem")} | ClientSSLOpts
            ])
        ),

        C2 = emqtt_connect_ssl(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca-next.pem")} | ClientSSLOpts
        ]),

        %% Change the listener SSL configuration: require peer certificate.
        {ok, _} = emqx:update_config(
            [listeners, ssl, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"verify">> => verify_peer,
                    <<"fail_if_no_peer_cert">> => true
                }
            }}
        ),

        %% Unable to connect with old SSL options, certificate is now required.
        try
            emqtt_connect_ssl(Host, Port, [
                {cacertfile, filename:join(PrivDir, "ca-next.pem")} | ClientSSLOpts
            ]),
            ct:fail("l ~b: unexpected success", [?LINE])
        catch
            error:{tls_alert, {certificate_required, _}} ->
                ok;
            error:closed ->
                ok;
            error:ssl_closed ->
                ok;
            error:connack_timeout ->
                ok;
            K:E:S ->
                error({unexpected_exception, {K, E, S}})
        end,

        C3 = emqtt_connect_ssl(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca-next.pem")},
            {certfile, filename:join(PrivDir, "client.pem")},
            {keyfile, filename:join(PrivDir, "client.key")}
            | ClientSSLOpts
        ]),

        %% Both pre- and post-update clients should be alive.
        ?assertEqual(pong, emqtt:ping(C1)),
        ?assertEqual(pong, emqtt:ping(C2)),
        ?assertEqual(pong, emqtt:ping(C3)),

        ok = emqtt:stop(C1),
        ok = emqtt:stop(C2),
        ok = emqtt:stop(C3)
    end).

t_ssl_update_versions(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Name = ?FUNCTION_NAME,
    Host = "127.0.0.1",
    Port = emqx_common_test_helpers:select_free_port(ssl),
    Conf = #{
        <<"enable">> => true,
        <<"bind">> => format_bind({Host, Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => filename:join(PrivDir, "ca-next.pem"),
            <<"certfile">> => filename:join(PrivDir, "server.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server.key"),
            <<"verify">> => verify_none
        }
    },
    ClientSSLOpts = [
        {cacertfile, filename:join(PrivDir, "ca-next.pem")},
        {verify, verify_peer},
        {customize_hostname_check, [{match_fun, fun(_, _) -> true end}]}
    ],
    with_listener(ssl, Name, Conf, fun() ->
        %% Client connects successfully.
        ct:pal("attempting successful connection"),
        C1 = emqtt_connect_ssl(Host, Port, ClientSSLOpts),

        %% Change the listener SSL configuration: force TLSv1.3.
        ct:pal("updating config"),
        {ok, _} = emqx:update_config(
            [listeners, ssl, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"versions">> => [<<"tlsv1.3">>]
                }
            }}
        ),

        C2 = emqtt_connect_ssl(Host, Port, ClientSSLOpts),

        %% Change the listener SSL configuration: require peer certificate.
        {ok, _} = emqx:update_config(
            [listeners, ssl, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"versions">> => [<<"tlsv1.2">>, <<"tlsv1.3">>],
                    <<"verify">> => verify_peer,
                    <<"fail_if_no_peer_cert">> => true,
                    <<"client_renegotiation">> => false
                }
            }}
        ),

        C3 = emqtt_connect_ssl(Host, Port, [
            {certfile, filename:join(PrivDir, "client.pem")},
            {keyfile, filename:join(PrivDir, "client.key")}
            | ClientSSLOpts
        ]),

        %% Both pre- and post-update clients should be alive.
        ?assertEqual(pong, emqtt:ping(C1)),
        ?assertEqual(pong, emqtt:ping(C2)),
        ?assertEqual(pong, emqtt:ping(C3)),

        ok = emqtt:stop(C1),
        ok = emqtt:stop(C2),
        ok = emqtt:stop(C3)
    end).

t_wss_update_opts(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Host = "127.0.0.1",
    Port = emqx_common_test_helpers:select_free_port(ssl),
    Conf = #{
        <<"enable">> => true,
        <<"bind">> => format_bind({Host, Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => filename:join(PrivDir, "ca.pem"),
            <<"certfile">> => filename:join(PrivDir, "server-password.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server-password.key"),
            <<"password">> => ?SERVER_KEY_PASSWORD,
            <<"verify">> => verify_none
        }
    },
    ClientSSLOpts = [
        {verify, verify_peer},
        {customize_hostname_check, [{match_fun, fun(_, _) -> true end}]}
    ],
    Name = ?FUNCTION_NAME,
    with_listener(wss, Name, Conf, fun() ->
        %% Start a client.
        ct:pal("attempting successful connection"),
        C1 = emqtt_connect_wss(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca.pem")}
            | ClientSSLOpts
        ]),

        %% Change the listener SSL configuration.
        %% 1. Another set of (password protected) cert/key files.
        %% 2. Require peer certificate.
        ct:pal("changing config"),
        {ok, _} = emqx:update_config(
            [listeners, wss, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"cacertfile">> => filename:join(PrivDir, "ca-next.pem"),
                    <<"certfile">> => filename:join(PrivDir, "server.pem"),
                    <<"keyfile">> => filename:join(PrivDir, "server.key")
                }
            }}
        ),

        %% Unable to connect with old SSL options, server's cert is signed by another CA.
        ct:pal("attempting connection with unknown CA"),
        ?assertError(
            {down, {shutdown, {tls_alert, {unknown_ca, _}}}},
            emqtt_connect_wss(Host, Port, [
                {cacerts, public_key:cacerts_get()}
                | ClientSSLOpts
            ])
        ),

        ct:pal("attempting connection with another CA"),
        C2 = emqtt_connect_wss(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca-next.pem")}
            | ClientSSLOpts
        ]),

        %% Change the listener SSL configuration: require peer certificate.
        ct:pal("updating config"),
        {ok, _} = emqx:update_config(
            [listeners, wss, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"verify">> => verify_peer,
                    <<"fail_if_no_peer_cert">> => true
                }
            }}
        ),

        %% Unable to connect with old SSL options, certificate is now required.
        ct:pal("asserting certificate required error"),
        CertReqErr =
            try
                emqtt_connect_wss(Host, Port, [
                    {cacertfile, filename:join(PrivDir, "ca-next.pem")}
                    | ClientSSLOpts
                ]),
                {error, <<"didn't raise any errors!">>}
            catch
                error:Reason ->
                    Reason
            end,
        case CertReqErr of
            %% these errors may race
            {ws_upgrade_failed, {closed, {tls_alert, {certificate_required, _}}}} ->
                ok;
            {ws_upgrade_failed, {tls_alert, {certificate_required, _}}} ->
                ok;
            {ws_upgrade_failed, {error, closed}} ->
                ok;
            {ws_upgrade_failed, {error, einval}} ->
                ok;
            _ ->
                error({unexpected_error, CertReqErr})
        end,

        ct:pal("connecting client with new ca"),
        C3 = emqtt_connect_wss(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca-next.pem")},
            {certfile, filename:join(PrivDir, "client.pem")},
            {keyfile, filename:join(PrivDir, "client.key")}
            | ClientSSLOpts
        ]),

        %% Both pre- and post-update clients should be alive.
        ct:pal("checking clients are still alive"),
        ?assertEqual(pong, emqtt:ping(C1)),
        ?assertEqual(pong, emqtt:ping(C2)),
        ?assertEqual(pong, emqtt:ping(C3)),

        ok = emqtt:stop(C1),
        ok = emqtt:stop(C2),
        ok = emqtt:stop(C3)
    end).

t_quic_update_opts(Config) ->
    ListenerType = quic,
    ConnectFun = connect_fun(ListenerType),
    PrivDir = ?config(priv_dir, Config),
    Host = "127.0.0.1",
    Port = emqx_common_test_helpers:select_free_port(ListenerType),
    ok = emqx_config:put_zone_conf(?FUNCTION_NAME, [mqtt, max_topic_levels], 2),

    Conf = #{
        <<"enable">> => true,
        <<"bind">> => format_bind({Host, Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => filename:join(PrivDir, "ca.pem"),
            <<"password">> => ?SERVER_KEY_PASSWORD,
            <<"certfile">> => filename:join(PrivDir, "server-password.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server-password.key"),
            <<"verify">> => verify_none
        }
    },
    ClientSSLOpts = [
        {verify, verify_peer},
        {customize_hostname_check, [{match_fun, fun(_, _) -> true end}]}
    ],
    Name = ?FUNCTION_NAME,
    with_listener(ListenerType, Name, Conf, fun() ->
        %% Client connects successfully.
        C1 = ConnectFun(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca.pem")} | ClientSSLOpts
        ]),

        %% Change the listener SSL configuration: another set of cert/key files.
        {ok, _} = emqx:update_config(
            [listeners, ListenerType, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"cacertfile">> => filename:join(PrivDir, "ca-next.pem"),
                    <<"certfile">> => filename:join(PrivDir, "server.pem"),
                    <<"keyfile">> => filename:join(PrivDir, "server.key")
                }
            }}
        ),

        %% Unable to connect with old SSL options, server's cert is signed by another CA.
        ?assertError(
            {transport_down, #{error := _, status := Status}} when
                ((Status =:= bad_certificate orelse
                    Status =:= cert_untrusted_root orelse
                    Status =:= unknown_certificate orelse
                    Status =:= handshake_failure)),
            ConnectFun(Host, Port, [
                {cacertfile, filename:join(PrivDir, "ca.pem")} | ClientSSLOpts
            ])
        ),

        C2 = ConnectFun(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca-next.pem")} | ClientSSLOpts
        ]),

        %% Change the listener SSL configuration: require peer certificate.
        {ok, _} = emqx:update_config(
            [listeners, ListenerType, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"verify">> => verify_peer,
                    <<"fail_if_no_peer_cert">> => true
                }
            }}
        ),

        %% Unable to connect with old SSL options, certificate is now required.
        ?assertExceptionOneOf(
            {exit, _},
            {error, _},
            ConnectFun(Host, Port, [
                {cacertfile, filename:join(PrivDir, "ca-next.pem")} | ClientSSLOpts
            ])
        ),

        C3 = ConnectFun(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca-next.pem")},
            {certfile, filename:join(PrivDir, "client.pem")},
            {keyfile, filename:join(PrivDir, "client.key")}
            | ClientSSLOpts
        ]),

        %% Change the listener port and zone
        NewPort = emqx_common_test_helpers:select_free_port(ListenerType),
        {ok, _} = emqx:update_config(
            [listeners, ListenerType, Name],
            {update, #{
                <<"bind">> => format_bind({Host, NewPort}),
                <<"zone">> => ?FUNCTION_NAME
            }}
        ),

        %% Connect to old port fail
        ?assertExceptionOneOf(
            {exit, _},
            {error, _},
            ConnectFun(Host, Port, [
                {cacertfile, filename:join(PrivDir, "ca-next.pem")},
                {certfile, filename:join(PrivDir, "client.pem")},
                {keyfile, filename:join(PrivDir, "client.key")}
                | ClientSSLOpts
            ])
        ),

        %% Connect to new port successfully.
        C4 = ConnectFun(Host, NewPort, [
            {cacertfile, filename:join(PrivDir, "ca-next.pem")},
            {certfile, filename:join(PrivDir, "client.pem")},
            {keyfile, filename:join(PrivDir, "client.key")}
            | ClientSSLOpts
        ]),

        %% Both pre- and post-update clients should be alive.
        ?assertEqual(pong, emqtt:ping(C1)),
        ?assertEqual(pong, emqtt:ping(C2)),
        ?assertEqual(pong, emqtt:ping(C3)),
        ?assertEqual(pong, emqtt:ping(C4)),

        ?assertMatch({ok, _, [?RC_GRANTED_QOS_1]}, emqtt:subscribe(C1, <<"test/2/3">>, 1)),
        ?assertMatch({ok, _, [?RC_UNSPECIFIED_ERROR]}, emqtt:subscribe(C4, <<"test/2/3">>, 1)),

        ok = emqtt:stop(C1),
        ok = emqtt:stop(C2),
        ok = emqtt:stop(C3),
        ok = emqtt:stop(C4)
    end).

t_quic_update_opts_fail(Config) ->
    ListenerType = quic,
    ConnectFun = connect_fun(ListenerType),
    PrivDir = ?config(priv_dir, Config),
    Host = "127.0.0.1",
    Port = emqx_common_test_helpers:select_free_port(ListenerType),
    Conf = #{
        <<"enable">> => true,
        <<"bind">> => format_bind({Host, Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => filename:join(PrivDir, "ca.pem"),
            <<"password">> => ?SERVER_KEY_PASSWORD,
            <<"certfile">> => filename:join(PrivDir, "server-password.pem"),
            <<"keyfile">> => filename:join(PrivDir, "server-password.key"),
            <<"verify">> => verify_none
        }
    },
    ClientSSLOpts = [
        {verify, verify_peer},
        {customize_hostname_check, [{match_fun, fun(_, _) -> true end}]}
    ],
    Name = ?FUNCTION_NAME,
    with_listener(ListenerType, Name, Conf, fun() ->
        %% GIVEN: an working Listener that client could connect to.
        C1 = ConnectFun(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca.pem")} | ClientSSLOpts
        ]),

        %% WHEN: reload the listener with invalid SSL options (certfile and keyfile missmatch).
        UpdateResult1 = emqx:update_config(
            [listeners, ListenerType, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"cacertfile">> => filename:join(PrivDir, "ca-next.pem"),
                    <<"certfile">> => filename:join(PrivDir, "server.pem"),
                    <<"keyfile">> => filename:join(PrivDir, "server-password.key")
                }
            }}
        ),

        %% THEN: Reload failed but old listener is rollbacked.
        ?assertMatch(
            {error, {post_config_update, emqx_listeners, {rollbacked, {error, tls_error}}}},
            UpdateResult1
        ),

        %% THEN: Client with old TLS options could still connect
        C2 = ConnectFun(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca.pem")} | ClientSSLOpts
        ]),

        %% WHEN: Change the listener SSL configuration again
        UpdateResult2 = emqx:update_config(
            [listeners, ListenerType, Name],
            {update, #{
                <<"ssl_options">> => #{
                    <<"cacertfile">> => filename:join(PrivDir, "ca-next.pem"),
                    <<"certfile">> => filename:join(PrivDir, "server.pem"),
                    <<"keyfile">> => filename:join(PrivDir, "server.key")
                }
            }}
        ),
        %% THEN: update should success
        ?assertMatch({ok, _}, UpdateResult2),

        %% THEN: Client with old TLS options could not connect
        %% Unable to connect with old SSL options, server's cert is signed by another CA.
        ?assertError(
            {transport_down, #{error := _, status := Status}} when
                ((Status =:= bad_certificate orelse
                    Status =:= cert_untrusted_root orelse
                    Status =:= unknown_certificate orelse
                    Status =:= handshake_failure)),
            ConnectFun(Host, Port, [
                {cacertfile, filename:join(PrivDir, "ca.pem")} | ClientSSLOpts
            ])
        ),

        %% THEN: Client with new TLS options could connect
        C3 = ConnectFun(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca-next.pem")} | ClientSSLOpts
        ]),

        %% Both pre- and post-update clients should be alive.
        ?assertEqual(pong, emqtt:ping(C1)),
        ?assertEqual(pong, emqtt:ping(C2)),
        ?assertEqual(pong, emqtt:ping(C3)),

        ok = emqtt:stop(C1),
        ok = emqtt:stop(C2),
        ok = emqtt:stop(C3)
    end).

t_max_packet_size_update(_Config) ->
    case emqx_listeners:is_packet_parser_available(mqtt) of
        true ->
            test_max_packet_size_update();
        false ->
            ok
    end.

test_max_packet_size_update() ->
    Tester = self(),
    meck:new(emqx_listeners, [passthrough]),
    meck:expect(
        emqx_listeners,
        update_listener_for_zone_changes,
        fun(Type, Name, Conf) ->
            Tester ! {update, Type, Name, Conf},
            meck:passthrough([Type, Name, Conf])
        end
    ),
    KeyPath = [mqtt, max_packet_size],
    MaxPacketSize = emqx_config:get_zone_conf(default, KeyPath),
    emqx_config:put_zone_conf(default, KeyPath, MaxPacketSize + 1),
    %% two updates, one for tcp, one for ssl, without order
    ?assertReceive({update, Type, default, _} when Type =:= tcp orelse Type =:= ssl, 1000),
    ?assertReceive({update, Type, default, _} when Type =:= tcp orelse Type =:= ssl, 1000),
    ?assertNotReceive({update, ws, default, _}, 200),
    %% update without diff should not result in listener update
    emqx_config:put_zone_conf(default, KeyPath, MaxPacketSize + 1),
    ?assertNotReceive({update, _, default, _}, 200),
    %% restore the original value
    emqx_config:put_zone_conf(default, KeyPath, MaxPacketSize),
    ?assertReceive({update, Type, default, _} when Type =:= tcp orelse Type =:= ssl, 1000),
    ?assertReceive({update, Type, default, _} when Type =:= tcp orelse Type =:= ssl, 1000),
    %% Zone updates must not touch listeners when listener boot is disabled.
    BootModules = application:get_env(emqx, boot_modules),
    try
        ok = application:set_env(emqx, boot_modules, [broker]),
        emqx_config:put_zone_conf(default, KeyPath, MaxPacketSize + 1),
        ?assertNotReceive({update, _, default, _}, 200)
    after
        emqx_config:put_zone_conf(default, KeyPath, MaxPacketSize),
        case BootModules of
            {ok, Value} -> application:set_env(emqx, boot_modules, Value);
            undefined -> application:unset_env(emqx, boot_modules)
        end
    end,
    ok.

t_symlink_certs(Config) ->
    PrivDir = ?config(priv_dir, Config),
    Host = "127.0.0.1",
    Port = emqx_common_test_helpers:select_free_port(ssl),
    Cacertfile = filename:join(PrivDir, "ca-next.pem"),
    Certfile = filename:join(PrivDir, "server.pem"),
    Keyfile = filename:join(PrivDir, "server.key"),
    CacertfileSymlink = filename:join(PrivDir, "ca-next-symlink.pem"),
    CertfileSymlink = filename:join(PrivDir, "server-symlink.pem"),
    KeyfileSymlink = filename:join(PrivDir, "server-symlink.key"),
    ok = file:make_symlink(Cacertfile, CacertfileSymlink),
    ok = file:make_symlink(Certfile, CertfileSymlink),
    ok = file:make_symlink(Keyfile, KeyfileSymlink),
    Conf = #{
        <<"enable">> => true,
        <<"bind">> => format_bind({Host, Port}),
        <<"ssl_options">> => #{
            <<"cacertfile">> => CacertfileSymlink,
            <<"certfile">> => CertfileSymlink,
            <<"keyfile">> => KeyfileSymlink,
            <<"verify">> => <<"verify_peer">>
        }
    },
    Name = ?FUNCTION_NAME,
    Type = ssl,
    with_listener(Type, Name, Conf, fun() ->
        ClientSSLOpts = [
            {verify, verify_peer},
            {customize_hostname_check, [{match_fun, fun(_, _) -> true end}]}
        ],
        C1 = emqtt_connect_ssl(Host, Port, [
            {cacertfile, filename:join(PrivDir, "ca-next.pem")},
            {certfile, filename:join(PrivDir, "client.pem")},
            {keyfile, filename:join(PrivDir, "client.key")}
            | ClientSSLOpts
        ]),
        emqtt:stop(C1),
        ok
    end),
    ok.

with_listener(Type, Name, Config, Then) ->
    {ok, _} = emqx:update_config([listeners, Type, Name], {create, Config}),
    try
        Then()
    after
        ok = emqx_listeners:stop(),
        emqx:remove_config([listeners, Type, Name])
    end.

emqtt_connect_tcp(Host, Port) ->
    emqtt_connect(fun emqtt:connect/1, #{
        host => Host,
        port => Port,
        connect_timeout => 500
    }).

emqtt_connect_ssl(Host, Port, SSLOpts) ->
    emqtt_connect(fun emqtt:connect/1, #{
        hosts => [{Host, Port}],
        connect_timeout => 500,
        ssl => true,
        ssl_opts => SSLOpts
    }).

emqtt_connect_quic(Host, Port, SSLOpts) ->
    emqtt_connect(fun emqtt:quic_connect/1, #{
        hosts => [{Host, Port}],
        connect_timeout => 500,
        ssl => true,
        ssl_opts => SSLOpts
    }).

emqtt_connect_wss(Host, Port, SSLOpts) ->
    emqtt_connect(fun emqtt:ws_connect/1, #{
        hosts => [{Host, Port}],
        connect_timeout => 500,
        ws_transport_options => [
            {protocols, [http]},
            {transport, tls},
            {tls_opts, SSLOpts}
        ]
    }).

emqtt_connect(Connect, Opts) ->
    case emqtt:start_link(Opts) of
        {ok, Client} ->
            true = erlang:unlink(Client),
            case Connect(Client) of
                {ok, _} -> Client;
                {error, Reason} -> error(Reason, [Opts])
            end;
        {error, Reason} ->
            error(Reason, [Opts])
    end.

t_format_bind(_) ->
    ?assertEqual(
        ":1883",
        lists:flatten(emqx_listeners:format_bind(1883))
    ),
    ?assertEqual(
        "0.0.0.0:1883",
        lists:flatten(emqx_listeners:format_bind({{0, 0, 0, 0}, 1883}))
    ),
    ?assertEqual(
        "[::]:1883",
        lists:flatten(emqx_listeners:format_bind({{0, 0, 0, 0, 0, 0, 0, 0}, 1883}))
    ),
    ?assertEqual(
        "127.0.0.1:1883",
        lists:flatten(emqx_listeners:format_bind({{127, 0, 0, 1}, 1883}))
    ),
    ?assertEqual(
        ":1883",
        lists:flatten(emqx_listeners:format_bind("1883"))
    ),
    ?assertEqual(
        ":1883",
        lists:flatten(emqx_listeners:format_bind(":1883"))
    ).

generate_tls_certs(Config) ->
    PrivDir = ?config(priv_dir, Config),
    emqx_common_test_helpers:gen_ca(PrivDir, "ca"),
    emqx_common_test_helpers:gen_ca(PrivDir, "ca-next"),
    %% The QUIC test cases connect to 127.0.0.1 with verify_peer. msquic 2.5.11
    %% validates the connect target against the certificate SAN, so the server
    %% certificates must carry an IP SAN for 127.0.0.1 in addition to the DNS
    %% entry. The client certificate is not hostname-checked, so it needs none.
    emqx_common_test_helpers:gen_host_cert("server", "ca-next", PrivDir, #{
        san_ip => "127.0.0.1"
    }),
    emqx_common_test_helpers:gen_host_cert("client", "ca-next", PrivDir, #{}),
    emqx_common_test_helpers:gen_host_cert("server-password", "ca", PrivDir, #{
        password => ?SERVER_KEY_PASSWORD,
        san_ip => "127.0.0.1"
    }).

format_bind(Bind) ->
    iolist_to_binary(emqx_listeners:format_bind(Bind)).

connect_fun(ssl) ->
    fun emqtt_connect_ssl/3;
connect_fun(quic) ->
    fun emqtt_connect_quic/3;
connect_fun(wss) ->
    fun emqtt_connect_wss/3.
