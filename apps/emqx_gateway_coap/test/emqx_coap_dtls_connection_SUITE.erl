%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_coap_dtls_connection_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-import(emqx_gateway_test_utils, [request/2, request/3]).

-include_lib("er_coap_client/include/coap.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").

-define(CONF_DEFAULT, """
    gateway.coap {
        idle_timeout = 30s
        enable_stats = false
        mountpoint = ""
        notify_type = qos
        connection_required = true
        subscribe_qos = qos1
        publish_qos = qos1

        listeners.dtls.default {
            bind = 5684
            enable_authn = false
            dtls_options {
                verify = verify_none
            }
        }

        listeners.udp.default {
            bind = 5683
        }
    }
""").

%% A second listener that asks the client for a certificate.
-define(CONF_MTLS, """
    gateway.coap {
        listeners.dtls.mtls {
            bind = 5685
            dtls_options {
                cacertfile = "${cacertfile}"
                certfile = "${certfile}"
                keyfile = "${keyfile}"
                verify = verify_peer
                fail_if_no_peer_cert = true
            }
        }
    }
""").

-define(MQTT_PREFIX, "coaps://127.0.0.1/mqtt").

all() -> [{group, legacy}, {group, hardened}].

groups() ->
    Tests = emqx_common_test_helpers:all(?MODULE),
    [{legacy, [], Tests}, {hardened, [], Tests}].

init_per_suite(Config) ->
    emqx_common_test_helpers:clear_security_profile(),
    Config.

end_per_suite(_Config) ->
    emqx_common_test_helpers:clear_security_profile().

init_per_group(Profile, Config) when Profile =:= legacy; Profile =:= hardened ->
    ok = emqx_common_test_helpers:set_security_profile(Profile),
    application:load(emqx_gateway_coap),
    PrivDir = filename:join(?config(priv_dir, Config), atom_to_list(Profile)),
    ok = filelib:ensure_dir(filename:join(PrivDir, "cert")),
    Root = emqx_cth_tls:gen_cert(#{key => ec, issuer => root}),
    Server = emqx_cth_tls:gen_cert(#{key => ec, issuer => Root}),
    {CACertfile, _} = emqx_cth_tls:write_cert(PrivDir, Root),
    {Certfile, Keyfile} = emqx_cth_tls:write_cert(PrivDir, Server),
    %% `client1_reissued` has the subject of `client1` and another key.
    ClientCerts = [
        {Name, emqx_cth_tls:write_cert(PrivDir, atom_to_list(Name), gen_client_cert(Root, CN))}
     || {Name, CN} <- [
            {client1, "Client1"},
            {client1_reissued, "Client1"},
            {client2, "Client2"}
        ]
    ],
    ConfMTLS = emqx_template:render_strict(
        emqx_template:parse(?CONF_MTLS),
        #{cacertfile => CACertfile, certfile => Certfile, keyfile => Keyfile}
    ),
    Apps = emqx_cth_suite:start(
        [
            {emqx_conf, iolist_to_binary([?CONF_DEFAULT, "\n", ConfMTLS])},
            emqx_gateway,
            emqx_auth,
            emqx_management,
            {emqx_dashboard, "dashboard.listeners.http { enable = true, bind = 18083 }"}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Profile, Config)}
    ),
    emqx_common_test_http:create_default_app(),
    [{suite_apps, Apps}, {security_profile, Profile}, {client_certs, ClientCerts} | Config].

gen_client_cert(Root, CN) ->
    emqx_cth_tls:gen_cert(#{key => ec, issuer => Root, subject => #{name => CN}}).

end_per_group(_Profile, Config) ->
    emqx_cth_suite:stop(?config(suite_apps, Config)),
    emqx_config:delete_override_conf_files(),
    emqx_common_test_helpers:clear_security_profile().

init_per_testcase(_CaseName, Config) ->
    Config.

end_per_testcase(t_token_resume_keeps_subscriptions, Config) ->
    emqx_coap_SUITE:update_coap_with_mountpoint(<<>>),
    end_per_testcase(default, Config);
end_per_testcase(_CaseName, Config) ->
    Config.

%%--------------------------------------------------------------------
%% Test Cases
%%--------------------------------------------------------------------

-doc "Use new Block2 Tokens within one DTLS session and reject a different authorization context.".
t_observe_block2_new_tokens(_Config) ->
    emqx_coap_SUITE:with_blockwise_max_size(16, fun() ->
        {ok, Sock, Channel} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
            {verify, verify_none}
        ]),
        try
            ConnectionURI = emqx_coap_SUITE:compose_uri(
                ?MQTT_PREFIX ++ "/connection",
                #{"clientid" => <<"block2-dtls">>},
                false
            ),
            {ok, created, Data} = emqx_coap_SUITE:do_request(
                Channel, ConnectionURI, emqx_coap_SUITE:make_req(post)
            ),
            #coap_content{payload = ConnectionToken} = Data,
            URI = emqx_coap_SUITE:compose_uri(
                "coaps://127.0.0.1/ps/coap/block2_dtls",
                #{"clientid" => <<"block2-dtls">>, "token" => ConnectionToken},
                false
            ),
            ObserveToken = emqx_coap_SUITE:observe_block2_uri(Channel, URI),
            Payload = emqx_coap_SUITE:blockwise_payload(<<"A">>, <<"B">>, <<"C">>),
            _ = emqx_coap_SUITE:publish(<<"coap/block2_dtls">>, 1, Payload),
            Notify = emqx_coap_SUITE:assert_block2_notify(
                Channel, con, binary:copy(<<"A">>, 16), {0, true, 16}
            ),
            ?assertEqual(ObserveToken, Notify#coap_message.token),
            emqx_coap_SUITE:ack_if_con(Channel, Notify),
            reject_other_dtls_block2_session(ObserveToken),
            _ = emqx_coap_SUITE:assert_block2_followup(
                Channel, URI, <<"dtls-1">>, 1, binary:copy(<<"B">>, 16), {1, true, 16}
            ),
            _ = emqx_coap_SUITE:assert_block2_followup(
                Channel, URI, <<"dtls-2">>, 2, binary:copy(<<"C">>, 8), {2, false, 16}
            )
        after
            er_coap_channel:close(Channel),
            er_coap_dtls_socket:close(Sock)
        end
    end).

reject_other_dtls_block2_session(ObserveToken) ->
    {ok, Sock, Channel} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),
    try
        URI = emqx_coap_SUITE:compose_uri(
            "coaps://127.0.0.1/ps/coap/block2_dtls",
            #{"clientid" => <<"other-client">>, "token" => <<"wrong-token">>},
            false
        ),
        Req = (emqx_coap_SUITE:make_req(get, <<>>, [{block2, {1, false, 16}}]))#coap_message{
            token = ObserveToken
        },
        ?assertMatch(
            {error, unauthorized, _}, emqx_coap_SUITE:do_message_request(Channel, URI, Req)
        )
    after
        er_coap_channel:close(Channel),
        er_coap_dtls_socket:close(Sock)
    end.

-doc "Isolate identical resource requests between two valid connectionless DTLS sessions.".
t_observe_block2_session_isolation(_) ->
    OldConf = emqx:get_raw_config([gateway, coap]),
    {ok, _} = emqx_gateway_conf:update_gateway(coap, OldConf#{
        <<"connection_required">> => false, <<"notify_type">> => <<"non">>
    }),
    try
        emqx_coap_SUITE:with_blockwise_max_size(16, fun() ->
            with_dtls_channel(fun(Channel) ->
                Topic = <<"coap/block2_dtls_isolation">>,
                URI = "coaps://127.0.0.1/ps/coap/block2_dtls_isolation",
                ObserveToken = emqx_coap_SUITE:observe_block2_uri(Channel, URI),
                Payload = emqx_coap_SUITE:blockwise_payload(<<"A">>, <<"B">>, <<"C">>),
                _ = emqx_coap_SUITE:publish(Topic, 0, Payload),
                _ = emqx_coap_SUITE:assert_block2_notify(
                    Channel, non, binary:copy(<<"A">>, 16), {0, true, 16}
                ),
                with_dtls_channel(fun(Other) ->
                    OtherToken = emqx_coap_SUITE:observe_block2_uri(Other, URI),
                    Req = (emqx_coap_SUITE:make_req(get, <<>>, [{block2, {1, false, 16}}]))#coap_message{
                        token = ObserveToken
                    },
                    ?assertMatch(
                        {error, bad_request, _}, emqx_coap_SUITE:do_message_request(Other, URI, Req)
                    ),
                    _ = emqx_coap_SUITE:assert_block2_followup(
                        Channel, URI, <<"isolate1">>, 1, binary:copy(<<"B">>, 16), {1, true, 16}
                    ),
                    _ = emqx_coap_SUITE:assert_block2_followup(
                        Channel, URI, <<"isolate2">>, 2, binary:copy(<<"C">>, 8), {2, false, 16}
                    ),
                    _ = emqx_coap_SUITE:publish(Topic, 0, <<"both valid">>),
                    One = emqx_coap_SUITE:assert_notify(Channel, non, <<"both valid">>),
                    Two = emqx_coap_SUITE:assert_notify(Other, non, <<"both valid">>),
                    ?assertEqual(ObserveToken, One#coap_message.token),
                    ?assertEqual(OtherToken, Two#coap_message.token)
                end)
            end)
        end)
    after
        {ok, _} = emqx_gateway_conf:update_gateway(coap, OldConf)
    end.

with_dtls_channel(Fun) ->
    {ok, Sock, Channel} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [{verify, verify_none}]),
    try
        Fun(Channel)
    after
        er_coap_channel:close(Channel),
        er_coap_dtls_socket:close(Sock)
    end.

t_connection(_Config) ->
    emqx_gateway_test_utils:meck_emqx_hook_calls(),

    {ok, Sock, Channel} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),

    Prefix = ?MQTT_PREFIX ++ "/connection",
    Queries0 = #{
        "clientid" => <<"client1">>,
        "username" => <<"admin">>,
        "password" => <<"public">>
    },
    URI0 = emqx_coap_SUITE:compose_uri(Prefix, Queries0, false),
    Req0 = emqx_coap_SUITE:make_req(post),
    {ok, created, Data} = emqx_coap_SUITE:do_request(Channel, URI0, Req0),
    #coap_content{payload = BinToken} = Data,
    Token = binary_to_list(BinToken),

    timer:sleep(100),
    ?assertNotEqual(
        [],
        emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>)
    ),

    ?assertMatch(
        ['client.connect' | _],
        emqx_gateway_test_utils:collect_emqx_hooks_calls()
    ),

    %% heartbeat
    Queries1 = #{
        "clientid" => <<"client1">>,
        "token" => Token
    },
    URI1 = emqx_coap_SUITE:compose_uri(Prefix, Queries1, false),
    Req1 = emqx_coap_SUITE:make_req(put),
    {ok, changed, _} = emqx_coap_SUITE:do_request(Channel, URI1, Req1),
    ok = emqx_coap_SUITE:disconnection(Channel, Token),

    er_coap_channel:close(Channel),
    er_coap_dtls_socket:close(Sock).

t_same_dtls_session_token_request(_Config) ->
    {ok, Sock, Channel} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),

    Prefix = ?MQTT_PREFIX ++ "/connection",
    Queries0 = #{
        "clientid" => <<"client1">>,
        "username" => <<"admin">>,
        "password" => <<"public">>
    },
    URI0 = emqx_coap_SUITE:compose_uri(Prefix, Queries0, false),
    Req0 = emqx_coap_SUITE:make_req(post),
    {ok, created, Data} = emqx_coap_SUITE:do_request(Channel, URI0, Req0),
    #coap_content{payload = BinToken} = Data,
    Token = binary_to_list(BinToken),

    URI1 = emqx_coap_SUITE:compose_uri(
        "coaps://127.0.0.1/ps/coap/same_session",
        #{
            "clientid" => <<"client1">>,
            "token" => Token
        },
        false
    ),
    Req1 = emqx_coap_SUITE:make_req(post, <<"x">>),
    {ok, changed, _} = emqx_coap_SUITE:do_request(Channel, URI1, Req1),
    ok = emqx_coap_SUITE:disconnection(Channel, Token),

    er_coap_channel:close(Channel),
    er_coap_dtls_socket:close(Sock).

t_token_takeover_across_dtls_sessions(_Config) ->
    {ok, Sock1, Channel1} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),

    Prefix = ?MQTT_PREFIX ++ "/connection",
    Queries0 = #{
        "clientid" => <<"client1">>,
        "username" => <<"admin">>,
        "password" => <<"public">>
    },
    URI0 = emqx_coap_SUITE:compose_uri(Prefix, Queries0, false),
    Req0 = emqx_coap_SUITE:make_req(post),
    {ok, created, Data} = emqx_coap_SUITE:do_request(Channel1, URI0, Req0),
    #coap_content{payload = BinToken} = Data,
    Token = binary_to_list(BinToken),

    timer:sleep(100),
    ?assertNotEqual(
        [],
        emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>)
    ),

    er_coap_channel:close(Channel1),
    er_coap_dtls_socket:close(Sock1),

    timer:sleep(100),
    ?assertNotEqual(
        [],
        emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>)
    ),

    {ok, Sock2, Channel2} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),

    URI1 = emqx_coap_SUITE:compose_uri(
        "coaps://127.0.0.1/ps/coap/test",
        #{
            "clientid" => <<"client1">>,
            "token" => Token
        },
        false
    ),
    Req1 = emqx_coap_SUITE:make_req(post, <<"x">>),
    {ok, changed, _} = emqx_coap_SUITE:do_request(Channel2, URI1, Req1),

    timer:sleep(100),
    ?assertEqual(
        1,
        length(emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>))
    ),
    ok = emqx_coap_SUITE:disconnection(Channel2, Token),

    er_coap_channel:close(Channel2),
    er_coap_dtls_socket:close(Sock2).

t_invalid_token_rejected(_Config) ->
    {ok, Sock1, Channel1} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),

    Prefix = ?MQTT_PREFIX ++ "/connection",
    Queries0 = #{
        "clientid" => <<"client1">>,
        "username" => <<"admin">>,
        "password" => <<"public">>
    },
    URI0 = emqx_coap_SUITE:compose_uri(Prefix, Queries0, false),
    Req0 = emqx_coap_SUITE:make_req(post),
    {ok, created, Data} = emqx_coap_SUITE:do_request(Channel1, URI0, Req0),
    #coap_content{payload = BinToken} = Data,
    Token = binary_to_list(BinToken),

    er_coap_channel:close(Channel1),
    er_coap_dtls_socket:close(Sock1),

    timer:sleep(100),
    ?assertNotEqual(
        [],
        emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>)
    ),

    {ok, Sock2, Channel2} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),
    URI1 = emqx_coap_SUITE:compose_uri(
        "coaps://127.0.0.1/ps/coap/test",
        #{
            "clientid" => <<"client1">>,
            "token" => <<"wrong-token">>
        },
        false
    ),
    Req1 = emqx_coap_SUITE:make_req(post, <<"x">>),
    case emqx_coap_SUITE:do_request(Channel2, URI1, Req1) of
        {error, unauthorized, _} -> ok;
        {error, uauthorized, _} -> ok
    end,
    ok = emqx_coap_SUITE:disconnection(Channel2, Token),

    er_coap_channel:close(Channel2),
    er_coap_dtls_socket:close(Sock2).

t_wrong_clientid_with_valid_token_rejected(_Config) ->
    {ok, Sock1, Channel1} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),

    Prefix = ?MQTT_PREFIX ++ "/connection",
    Queries0 = #{
        "clientid" => <<"client1">>,
        "username" => <<"admin">>,
        "password" => <<"public">>
    },
    URI0 = emqx_coap_SUITE:compose_uri(Prefix, Queries0, false),
    Req0 = emqx_coap_SUITE:make_req(post),
    {ok, created, Data} = emqx_coap_SUITE:do_request(Channel1, URI0, Req0),
    #coap_content{payload = BinToken} = Data,
    Token = binary_to_list(BinToken),

    er_coap_channel:close(Channel1),
    er_coap_dtls_socket:close(Sock1),

    timer:sleep(100),
    ?assertNotEqual(
        [],
        emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>)
    ),

    {ok, Sock2, Channel2} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),
    URI1 = emqx_coap_SUITE:compose_uri(
        "coaps://127.0.0.1/ps/coap/test",
        #{
            "clientid" => <<"client2">>,
            "token" => Token
        },
        false
    ),
    Req1 = emqx_coap_SUITE:make_req(post, <<"x">>),
    ?assertMatch({error, unauthorized, _}, emqx_coap_SUITE:do_request(Channel2, URI1, Req1)),
    ok = emqx_coap_SUITE:disconnection(Channel2, Token),

    er_coap_channel:close(Channel2),
    er_coap_dtls_socket:close(Sock2).

t_partial_token_params_rejected(_Config) ->
    {ok, Sock, Channel} = er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [
        {verify, verify_none}
    ]),

    Prefix = ?MQTT_PREFIX ++ "/connection",
    Queries0 = #{
        "clientid" => <<"client1">>,
        "username" => <<"admin">>,
        "password" => <<"public">>
    },
    URI0 = emqx_coap_SUITE:compose_uri(Prefix, Queries0, false),
    Req0 = emqx_coap_SUITE:make_req(post),
    {ok, created, Data} = emqx_coap_SUITE:do_request(Channel, URI0, Req0),
    #coap_content{payload = BinToken} = Data,
    Token = binary_to_list(BinToken),

    URI1 = emqx_coap_SUITE:compose_uri(
        "coaps://127.0.0.1/ps/coap/missing_token",
        #{
            "clientid" => <<"client1">>
        },
        false
    ),
    Req1 = emqx_coap_SUITE:make_req(post, <<"x">>),
    {error, bad_request, _} = emqx_coap_SUITE:do_request(Channel, URI1, Req1),

    URI2 = emqx_coap_SUITE:compose_uri(
        "coaps://127.0.0.1/ps/coap/missing_clientid",
        #{
            "token" => Token
        },
        false
    ),
    Req2 = emqx_coap_SUITE:make_req(post, <<"x">>),
    {error, bad_request, _} = emqx_coap_SUITE:do_request(Channel, URI2, Req2),
    ok = emqx_coap_SUITE:disconnection(Channel, Token),

    er_coap_channel:close(Channel),
    er_coap_dtls_socket:close(Sock).

-doc """
A channel that already serves a client refuses a request that names another
client ID, also when the request carries the valid token of that client.  Both
clients keep their channels.
""".
t_connected_channel_refuses_request_for_other_client(_Config) ->
    {ok, Sock1, Channel1} = dtls_connect(),
    {ok, Sock2, Channel2} = dtls_connect(),
    try
        Token1 = connection(Channel1, <<"client1">>),
        Token2 = connection(Channel2, <<"client2">>),
        [Pid1] = emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>),
        [Pid2] = emqx_gateway_cm_registry:lookup_channels(coap, <<"client2">>),
        URI1 = publish_uri(<<"client1">>, Token1),
        URI2 = publish_uri(<<"client2">>, Token2),
        Req = emqx_coap_SUITE:make_req(post, <<"x">>),

        ?assertMatch({error, unauthorized, _}, emqx_coap_SUITE:do_request(Channel2, URI1, Req)),

        ?assertEqual([Pid1], emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>)),
        ?assertEqual([Pid2], emqx_gateway_cm_registry:lookup_channels(coap, <<"client2">>)),
        ?assertMatch(
            #{clientinfo := #{clientid := <<"client2">>}}, emqx_gateway_conn:info(Pid2)
        ),
        ?assertMatch({ok, changed, _}, emqx_coap_SUITE:do_request(Channel1, URI1, Req)),
        ?assertMatch({ok, changed, _}, emqx_coap_SUITE:do_request(Channel2, URI2, Req))
    after
        _ = catch emqx_gateway_cm:kick_session(coap, <<"client1">>),
        _ = catch emqx_gateway_cm:kick_session(coap, <<"client2">>),
        er_coap_channel:close(Channel2),
        er_coap_dtls_socket:close(Sock2),
        er_coap_channel:close(Channel1),
        er_coap_dtls_socket:close(Sock1)
    end.

-doc """
A client that opens a new DTLS session resumes with its client ID and token:
the new channel has no client of its own yet, so it takes the session over.
""".
t_token_resumes_on_new_dtls_session(_Config) ->
    {ok, Sock1, Channel1} = dtls_connect(),
    Token = connection(Channel1, <<"client1">>),
    [Pid1] = emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>),
    er_coap_channel:close(Channel1),
    er_coap_dtls_socket:close(Sock1),

    {ok, Sock2, Channel2} = dtls_connect(),
    try
        Req = emqx_coap_SUITE:make_req(post, <<"x">>),
        ?assertMatch(
            {ok, changed, _},
            emqx_coap_SUITE:do_request(Channel2, publish_uri(<<"client1">>, Token), Req)
        ),
        Pid2 = resumed_channel(<<"client1">>, [Pid1]),
        ?assertNotEqual(Pid1, Pid2),
        ?assertMatch(
            #{clientinfo := #{clientid := <<"client1">>}}, emqx_gateway_conn:info(Pid2)
        )
    after
        _ = catch emqx_gateway_cm:kick_session(coap, <<"client1">>),
        er_coap_channel:close(Channel2),
        er_coap_dtls_socket:close(Sock2)
    end.

-doc """
A client logs in and the login returns ACL rules and a client attribute. The
client then resumes its session on a new DTLS session with its client ID and
token. The channel that resumes the session has the same rules and attributes
in its client info, and applies them.
""".
t_token_resume_keeps_acl_and_client_attrs(_Config) ->
    %% The second rule applies only to a client that has the attribute.
    Rules = [
        emqx_authz_rule:compile({deny, all, publish, [<<"coap/acl/denied">>]}),
        emqx_authz_rule:compile(
            {deny, {client_attr, <<"tenant">>, <<"tenant-1">>}, publish, [
                <<"coap/acl/tenant_denied">>
            ]}
        )
    ],
    Acl = #{rules => Rules},
    ClientAttrs = #{<<"tenant">> => <<"tenant-1">>},
    ok = meck:expect(
        emqx_access_control,
        authenticate,
        fun(_) -> {ok, #{acl => Acl, client_attrs => ClientAttrs}} end
    ),
    {ok, Sock1, Channel1} = dtls_connect(),
    Token = connection(Channel1, <<"client1">>),
    try
        ?assertMatch({ok, changed, _}, publish(Channel1, "coap/acl/allowed", Token)),
        ?assertEqual({error, unauthorized}, publish(Channel1, "coap/acl/denied", Token)),
        ?assertEqual({error, unauthorized}, publish(Channel1, "coap/acl/tenant_denied", Token))
    after
        er_coap_channel:close(Channel1),
        er_coap_dtls_socket:close(Sock1)
    end,
    OldPids = emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>),

    {ok, Sock2, Channel2} = dtls_connect(),
    try
        %% The first request on the new DTLS session resumes the session.
        ?assertMatch({ok, changed, _}, publish(Channel2, "coap/acl/allowed", Token)),
        Pid2 = resumed_channel(<<"client1">>, OldPids),
        ?assertMatch(
            #{clientinfo := #{acl := Acl, client_attrs := ClientAttrs}},
            emqx_gateway_conn:info(Pid2)
        ),
        %% Denied by authorization: the reply has no payload.
        ?assertEqual({error, unauthorized}, publish(Channel2, "coap/acl/denied", Token)),
        ?assertEqual({error, unauthorized}, publish(Channel2, "coap/acl/tenant_denied", Token)),
        ?assertMatch({ok, changed, _}, publish(Channel2, "coap/acl/allowed", Token))
    after
        _ = catch emqx_gateway_cm:kick_session(coap, <<"client1">>),
        er_coap_channel:close(Channel2),
        er_coap_dtls_socket:close(Sock2)
    end.

-doc """
A client that resumes its session on a new DTLS session stays visible in the
management API. The channel that takes the session writes its channel info, so
the client is in the client list, the lookup by client ID answers, and the
gateway counts the connection.
""".
t_token_resume_writes_channel_info(_Config) ->
    ClientId = <<"client1">>,
    %% A channel of an earlier case can still be on its way out.
    wait_until(fun() -> listed_clients() =:= [] end),
    {ok, Sock1, Channel1} = dtls_connect(),
    Token = connection(Channel1, ClientId),
    [Pid1] = emqx_gateway_cm_registry:lookup_channels(coap, ClientId),
    wait_chan_info(ClientId, Pid1),
    ?assertEqual([ClientId], listed_clients()),
    ?assertEqual(1, current_connections()),
    er_coap_channel:close(Channel1),
    er_coap_dtls_socket:close(Sock1),
    MRef = monitor(process, Pid1),

    {ok, Sock2, Channel2} = dtls_connect(),
    try
        %% The first request on the new DTLS session resumes the session.
        ?assertMatch({ok, changed, _}, publish(Channel2, "coap/dtls_takeover", Token)),
        Pid2 = resumed_channel(ClientId, [Pid1]),
        %% The channel that gave up the session exits and removes its own row.
        receive
            {'DOWN', MRef, process, Pid1, _} -> ok
        after 5000 -> error(first_channel_is_alive)
        end,
        wait_chan_info(ClientId, Pid2),
        ?assertEqual([ClientId], listed_clients()),
        ?assertMatch(
            {200, #{clientid := ClientId}},
            request(get, "/gateways/coap/clients/client1")
        ),
        ?assertEqual(1, current_connections())
    after
        _ = catch emqx_gateway_cm:kick_session(coap, ClientId),
        er_coap_channel:close(Channel2),
        er_coap_dtls_socket:close(Sock2)
    end.

-doc """
A client logs in on a DTLS session with a client certificate. Its session is
resumed only by a DTLS session that presents the same certificate. A session
with another certificate, with a certificate of the same subject and another
key, or with no certificate is refused like a wrong token, and the first
session keeps serving the client.
""".
t_token_resume_checks_peercert(Config) ->
    OldPids0 = emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>),
    {ok, Sock1, Channel1} = mtls_connect(Config, client1),
    Token = connection(Channel1, <<"client1">>),
    Pid1 = resumed_channel(<<"client1">>, OldPids0),
    try
        ?assertMatch(#{conninfo := #{peercert := <<_/binary>>}}, emqx_gateway_conn:info(Pid1)),
        lists:foreach(
            fun({Name, Connect}) ->
                {ok, Sock2, Channel2} = Connect(),
                try
                    ?assertMatch(
                        {error, unauthorized, _},
                        publish(Channel2, "coap/dtls_takeover", Token),
                        #{session => Name}
                    )
                after
                    er_coap_channel:close(Channel2),
                    er_coap_dtls_socket:close(Sock2)
                end
            end,
            [
                {other_certificate, fun() -> mtls_connect(Config, client2) end},
                {reissued_certificate, fun() -> mtls_connect(Config, client1_reissued) end},
                {no_certificate, fun dtls_connect/0}
            ]
        ),
        %% A call in the form of an earlier release names no certificate.
        ?assertEqual(
            false,
            emqx_gateway_cm:call(
                coap, <<"client1">>, {check_token_and_get_clientinfo, list_to_binary(Token)}
            )
        ),
        ?assertEqual(Pid1, resumed_channel(<<"client1">>, OldPids0)),
        ?assertMatch({ok, changed, _}, publish(Channel1, "coap/dtls_takeover", Token))
    after
        er_coap_channel:close(Channel1),
        er_coap_dtls_socket:close(Sock1)
    end,

    OldPids1 = emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>),
    {ok, Sock3, Channel3} = mtls_connect(Config, client1),
    try
        ?assertMatch({ok, changed, _}, publish(Channel3, "coap/dtls_takeover", Token)),
        Pid3 = resumed_channel(<<"client1">>, OldPids1),
        ?assertMatch(
            #{clientinfo := #{clientid := <<"client1">>, cn := <<"Client1">>}},
            emqx_gateway_conn:info(Pid3)
        )
    after
        _ = catch emqx_gateway_cm:kick_session(coap, <<"client1">>),
        er_coap_channel:close(Channel3),
        er_coap_dtls_socket:close(Sock3)
    end.

-doc """
A session that was created without a client certificate answers the token check
in the form of an earlier release, and the reply has no password.
""".
t_token_check_call_without_peercert(_Config) ->
    {ok, Sock, Channel} = dtls_connect(),
    Token = connection(Channel, <<"client1">>),
    try
        Call = fun(Req) -> emqx_gateway_cm:call(coap, <<"client1">>, Req) end,
        BinToken = list_to_binary(Token),
        {ok, ClientInfo} = Call({check_token_and_get_clientinfo, BinToken}),
        ?assertMatch(#{clientid := <<"client1">>}, ClientInfo),
        ?assertNot(maps:is_key(password, ClientInfo)),
        ?assertEqual(
            {ok, ClientInfo}, Call({check_token_and_get_clientinfo, BinToken, undefined})
        ),
        ?assertEqual(false, Call({check_token_and_get_clientinfo, <<"wrong">>, undefined}))
    after
        _ = catch emqx_gateway_cm:kick_session(coap, <<"client1">>),
        er_coap_channel:close(Channel),
        er_coap_dtls_socket:close(Sock)
    end.

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

-doc """
On a gateway with a mountpoint, a client observes a topic and gets a
subscription through the REST API. It then resumes its session on a new DTLS
session with its client ID and token. The channel that resumes the session has
both subscriptions, with the mountpoint, and the new DTLS session gets the
notifications of the observed topic with the token of the observe request.
""".
t_token_resume_keeps_subscriptions(_Config) ->
    ClientId = <<"client1">>,
    emqx_coap_SUITE:update_coap_with_mountpoint(<<"mp/">>),
    {ok, Sock1, Channel1} = dtls_connect(),
    Token = connection(Channel1, ClientId),
    [Pid1] = emqx_gateway_cm_registry:lookup_channels(coap, ClientId),
    ok = emqx_coap_SUITE:observe_topic(Channel1, Token, <<"t/observe">>, <<"observe1">>),
    SubReq = #{topic => <<"t/api">>, qos => 0, nl => 0, rap => 0, rh => 0},
    {201, _} = request(post, "/gateways/coap/clients/client1/subscriptions", SubReq),
    emqx_coap_SUITE:publish(<<"mp/t/observe">>, 0, <<"before-resume">>),
    %% The CoAP client of the test sends the observe request with a token of
    %% its own.
    #coap_message{token = ObserveToken} =
        emqx_coap_SUITE:assert_notify(Channel1, non, <<"before-resume">>),
    er_coap_channel:close(Channel1),
    er_coap_dtls_socket:close(Sock1),
    MRef = monitor(process, Pid1),

    {ok, Sock2} = raw_dtls_connect(),
    try
        %% The first request on the new DTLS session resumes the session.
        ?assertMatch(#coap_message{method = {ok, changed}}, raw_publish(Sock2, Token)),
        Pid2 = resumed_channel(ClientId, [Pid1]),
        %% The subscriptions of the channel that gave up the session end with
        %% its process.
        receive
            {'DOWN', MRef, process, Pid1, _} -> ok
        after 5000 -> error(first_channel_is_alive)
        end,
        ?assertEqual(
            [<<"mp/t/api">>, <<"mp/t/observe">>],
            lists:sort([Topic || {Topic, _} <- emqx_broker:subscriptions(Pid2)])
        ),
        emqx_coap_SUITE:publish(<<"mp/t/observe">>, 0, <<"after-resume">>),
        ?assertMatch(
            #coap_message{type = non, token = ObserveToken, payload = <<"after-resume">>},
            raw_recv(Sock2)
        )
    after
        _ = catch emqx_gateway_cm:kick_session(coap, ClientId),
        _ = catch ssl:close(Sock2)
    end.

-doc """
On a gateway with a mountpoint, a client observes a shared subscription and
gets another shared subscription through the REST API, then resumes its session
on a new DTLS session with its client ID and token. The resumed channel keeps
both mounted shared subscriptions and delivers notifications for the observed
shared subscription with the original Observe token.
""".
t_token_resume_keeps_shared_subscriptions(_Config) ->
    ClientId = <<"client1">>,
    emqx_coap_SUITE:update_coap_with_mountpoint(<<"mp/">>),
    {ok, Sock1, Channel1} = dtls_connect(),
    try
        Token = connection(Channel1, ClientId),
        [Pid1] = emqx_gateway_cm_registry:lookup_channels(coap, ClientId),
        ok = emqx_coap_SUITE:observe_topic(
            Channel1, Token, <<"$share/g1/t/observe">>, <<"observe-shared">>
        ),
        SubReq = #{topic => <<"$share/g1/t/api">>, qos => 0, nl => 0, rap => 0, rh => 0},
        {201, _} = request(post, "/gateways/coap/clients/client1/subscriptions", SubReq),
        emqx_coap_SUITE:publish(<<"mp/t/observe">>, 0, <<"before-resume">>),
        #coap_message{token = ObserveToken} =
            emqx_coap_SUITE:assert_notify(Channel1, non, <<"before-resume">>),
        er_coap_channel:close(Channel1),
        er_coap_dtls_socket:close(Sock1),
        MRef = monitor(process, Pid1),

        {ok, Sock2} = raw_dtls_connect(),
        try
            ?assertMatch(#coap_message{method = {ok, changed}}, raw_publish(Sock2, Token)),
            Pid2 = resumed_channel(ClientId, [Pid1]),
            receive
                {'DOWN', MRef, process, Pid1, _} -> ok
            after 5000 -> error(first_channel_is_alive)
            end,
            ExpectedSubs = lists:sort([
                emqx_topic:make_shared_record(<<"g1">>, <<"mp/t/api">>),
                emqx_topic:make_shared_record(<<"g1">>, <<"mp/t/observe">>)
            ]),
            ?assertEqual(
                ExpectedSubs,
                lists:sort([Topic || {Topic, _} <- emqx_broker:subscriptions(Pid2)])
            ),
            emqx_coap_SUITE:publish(<<"mp/t/observe">>, 0, <<"after-resume">>),
            ?assertMatch(
                #coap_message{type = non, token = ObserveToken, payload = <<"after-resume">>},
                raw_recv(Sock2)
            )
        after
            _ = catch ssl:close(Sock2)
        end
    after
        _ = catch er_coap_channel:close(Channel1),
        _ = catch er_coap_dtls_socket:close(Sock1),
        _ = catch emqx_gateway_cm:kick_session(coap, ClientId),
        emqx_coap_SUITE:update_coap_with_mountpoint(<<>>)
    end.

-doc """
A new DTLS session resumes the session of a client, and then the channel that
holds the session fails to hand it over. The new DTLS session is refused, and
its channel drops the subscriptions that the resume made.
""".
t_token_resume_without_handover_drops_subscriptions(_Config) ->
    ClientId = <<"client1">>,
    Topic = <<"coap/dtls_resume_no_handover">>,
    {ok, Sock1, Channel1} = dtls_connect(),
    Token = connection(Channel1, ClientId),
    ok = emqx_coap_SUITE:observe_topic(Channel1, Token, Topic, <<"observe1">>),
    ok = meck:new(emqx_coap_channel, [passthrough, no_history]),
    ok = meck:expect(
        emqx_coap_channel,
        handle_call,
        fun
            ({takeover, 'end', _Owner}, _From, _Channel) ->
                meck:exception(exit, {shutdown, handover_failed});
            ({takeover, 'end'}, _From, _Channel) ->
                meck:exception(exit, {shutdown, handover_failed});
            (Req, From, Channel) ->
                meck:passthrough([Req, From, Channel])
        end
    ),
    {ok, Sock2} = raw_dtls_connect(),
    try
        ?assertMatch(#coap_message{method = {error, unauthorized}}, raw_publish(Sock2, Token)),
        %% The first channel stops on the failed handover, and the second
        %% channel keeps no subscription.
        wait_until(fun() -> emqx_broker:subscribers(Topic) =:= [] end)
    after
        meck:unload(emqx_coap_channel),
        _ = catch emqx_gateway_cm:kick_session(coap, ClientId),
        _ = catch ssl:close(Sock2),
        er_coap_channel:close(Channel1),
        er_coap_dtls_socket:close(Sock1)
    end.

-doc """
With a UDP and a DTLS listener, a UDP datagram that names a client connected
over DTLS is not handled by the channel of that client, also when it has the
message ID of the client's connection request or carries the client's token.
The client keeps its DTLS transport.
""".
t_udp_datagram_for_dtls_client_dropped(_Config) ->
    {ok, DSock} = raw_dtls_connect(),
    {ok, USock} = gen_udp:open(0, [binary, {active, false}]),
    MsgId = 16#2345,
    ConnURI = emqx_coap_SUITE:connection_uri(<<"client1">>),
    try
        #coap_message{method = {ok, created}, payload = Token} =
            raw_dtls_exchange(DSock, raw_req(MsgId, ConnURI)),
        [Pid] = emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>),
        SockInfo = sock_info(Pid),

        NoCredsURI = emqx_coap_SUITE:compose_uri(
            ?MQTT_PREFIX ++ "/connection", #{"clientid" => <<"client1">>}, false
        ),
        ok = udp_send(USock, raw_req(MsgId, NoCredsURI)),
        ?assertEqual({error, timeout}, gen_udp:recv(USock, 0, 500)),
        ok = udp_send(USock, raw_req(MsgId + 1, publish_uri(<<"client1">>, Token))),
        ?assertEqual({error, timeout}, gen_udp:recv(USock, 0, 500)),

        ?assertEqual([Pid], emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>)),
        ?assertEqual(SockInfo, sock_info(Pid)),
        ?assertMatch(
            #coap_message{method = {ok, changed}},
            raw_dtls_exchange(DSock, raw_req(MsgId + 2, publish_uri(<<"client1">>, Token)))
        )
    after
        _ = catch emqx_gateway_cm:kick_session(coap, <<"client1">>),
        gen_udp:close(USock),
        _ = catch ssl:close(DSock)
    end.

raw_req(MsgId, URI) ->
    emqx_coap_SUITE:raw_req(post, MsgId, crypto:strong_rand_bytes(4), URI).

raw_dtls_exchange(Sock, Req) ->
    ok = ssl:send(Sock, er_coap_message_parser:encode(Req)),
    raw_recv(Sock).

udp_send(Sock, Req) ->
    gen_udp:send(Sock, {127, 0, 0, 1}, 5683, er_coap_message_parser:encode(Req)).

sock_info(Pid) ->
    #{sockinfo := #{socktype := Type, peername := Peer}} = emqx_gateway_conn:info(Pid),
    {Type, Peer}.

dtls_connect() ->
    er_coap_dtls_socket:connect({127, 0, 0, 1}, 5684, [{verify, verify_none}]).

%% A DTLS session without the CoAP client of the test. The CoAP client resets a
%% notification for a request that it did not send itself.
raw_dtls_connect() ->
    ssl:connect({127, 0, 0, 1}, 5684, [
        binary, {protocol, dtls}, {active, false}, {verify, verify_none}
    ]).

raw_publish(Sock, Token) ->
    Req = emqx_coap_SUITE:make_req(post, <<"x">>),
    {_, _, Path, Query} = er_coap_client:resolve_uri(publish_uri(<<"client1">>, Token)),
    ok = ssl:send(
        Sock,
        er_coap_message_parser:encode(Req#coap_message{
            id = erlang:unique_integer([positive]) band 16#FFFF,
            token = crypto:strong_rand_bytes(4),
            options = [{uri_path, Path}, {uri_query, Query}]
        })
    ),
    raw_recv(Sock).

raw_recv(Sock) ->
    {ok, Data} = ssl:recv(Sock, 0, 5000),
    emqx_coap_SUITE:parse_udp_message(Data).

%% Connect to the listener that asks for a client certificate.
mtls_connect(Config, Name) ->
    {Certfile, Keyfile} = proplists:get_value(Name, ?config(client_certs, Config)),
    er_coap_dtls_socket:connect({127, 0, 0, 1}, 5685, [
        {verify, verify_none}, {certfile, Certfile}, {keyfile, Keyfile}
    ]).

%% The connection process writes the channel info after it sends the reply.
wait_chan_info(ClientId, Pid) ->
    wait_until(fun() -> is_map(emqx_gateway_cm:get_chan_info(coap, ClientId, Pid)) end).

wait_until(Fun) ->
    emqx_common_test_helpers:wait_for(?FUNCTION_NAME, ?LINE, Fun, 5000).

%% The client IDs in the client list of the gateway.
listed_clients() ->
    {200, #{data := Clients}} = request(get, "/gateways/coap/clients"),
    [ClientId || #{clientid := ClientId} <- Clients].

%% The connection count in the gateway list.
current_connections() ->
    {200, Gateways} = request(get, "/gateways"),
    [Count] = [N || #{name := <<"coap">>, current_connections := N} <- Gateways],
    Count.

%% The channel that is registered for the client now and was not before.
%% A channel that gave up its session stays in the registry until its process
%% exits.
resumed_channel(ClientId, OldPids) ->
    [Pid] = emqx_gateway_cm_registry:lookup_channels(coap, ClientId) -- OldPids,
    Pid.

%% The client sends on the DTLS session of `Channel`. The host and port of the
%% URI are not used.
publish(Channel, Topic, Token) ->
    URI = emqx_coap_SUITE:compose_uri(
        "coaps://127.0.0.1/ps/" ++ Topic,
        #{"clientid" => <<"client1">>, "token" => Token},
        false
    ),
    emqx_coap_SUITE:do_request(Channel, URI, emqx_coap_SUITE:make_req(post, <<"x">>)).

connection(Channel, ClientId) ->
    URI = emqx_coap_SUITE:compose_uri(
        ?MQTT_PREFIX ++ "/connection",
        #{"clientid" => ClientId, "username" => <<"admin">>, "password" => <<"public">>},
        false
    ),
    {ok, created, #coap_content{payload = Token}} =
        emqx_coap_SUITE:do_request(Channel, URI, emqx_coap_SUITE:make_req(post)),
    binary_to_list(Token).

publish_uri(ClientId, Token) ->
    emqx_coap_SUITE:compose_uri(
        "coaps://127.0.0.1/ps/coap/dtls_takeover",
        #{"clientid" => ClientId, "token" => Token},
        false
    ).
