%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_coap_dtls_connection_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("er_coap_client/include/coap.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(CONF_DEFAULT, <<
    "\n"
    "gateway.coap {\n"
    "  idle_timeout = 30s\n"
    "  enable_stats = false\n"
    "  mountpoint = \"\"\n"
    "  notify_type = qos\n"
    "  connection_required = true\n"
    "  subscribe_qos = qos1\n"
    "  publish_qos = qos1\n"
    "  listeners.dtls.default {\n"
    "    bind = 5684\n"
    "    dtls_options {\n"
    "      verify = verify_none\n"
    "    }\n"
    "  }\n"
    "}\n"
>>).

-define(MQTT_PREFIX, "coaps://127.0.0.1/mqtt").

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    application:load(emqx_gateway_coap),
    Apps = emqx_cth_suite:start(
        [
            {emqx_conf, ?CONF_DEFAULT},
            emqx_gateway,
            emqx_auth
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{suite_apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(?config(suite_apps, Config)),
    emqx_config:delete_override_conf_files(),
    ok.

init_per_testcase(_CaseName, Config) ->
    ok = meck:new(emqx_access_control, [passthrough]),
    Config.

end_per_testcase(_CaseName, _Config) ->
    ok = meck:unload(emqx_access_control).

%%--------------------------------------------------------------------
%% Test Cases
%%--------------------------------------------------------------------

t_connection(_Config) ->
    emqx_gateway_test_utils:meck_emqx_hook_calls(),

    {ok, Sock, Channel} = emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [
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
    {ok, deleted, _} = emqx_coap_SUITE:disconnection(Channel, Token),

    er_coap_channel:close(Channel),
    emqx_coap_dtls_client_socket:close(Sock).

t_same_dtls_session_token_request(_Config) ->
    {ok, Sock, Channel} = emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [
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
    {ok, deleted, _} = emqx_coap_SUITE:disconnection(Channel, Token),

    er_coap_channel:close(Channel),
    emqx_coap_dtls_client_socket:close(Sock).

t_token_takeover_across_dtls_sessions(_Config) ->
    {ok, Sock1, Channel1} = emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [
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

    wait_until_channels_non_empty(<<"client1">>),

    er_coap_channel:close(Channel1),
    emqx_coap_dtls_client_socket:close(Sock1),

    wait_until_channels_non_empty(<<"client1">>),

    {ok, Sock2, Channel2} = emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [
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

    wait_until_channels_count(<<"client1">>, 1),
    {ok, deleted, _} = emqx_coap_SUITE:disconnection(Channel2, Token),

    er_coap_channel:close(Channel2),
    emqx_coap_dtls_client_socket:close(Sock2).

t_invalid_token_rejected(_Config) ->
    {ok, Sock1, Channel1} = emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [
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
    emqx_coap_dtls_client_socket:close(Sock1),

    wait_until_channels_non_empty(<<"client1">>),

    {ok, Sock2, Channel2} = emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [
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
    assert_unauthorized_error(emqx_coap_SUITE:do_request(Channel2, URI1, Req1)),
    {ok, deleted, _} = emqx_coap_SUITE:disconnection(Channel2, Token),

    er_coap_channel:close(Channel2),
    emqx_coap_dtls_client_socket:close(Sock2).

t_wrong_clientid_with_valid_token_rejected(_Config) ->
    {ok, Sock1, Channel1} = emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [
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
    emqx_coap_dtls_client_socket:close(Sock1),

    wait_until_channels_non_empty(<<"client1">>),

    {ok, Sock2, Channel2} = emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [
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
    assert_unauthorized_error(emqx_coap_SUITE:do_request(Channel2, URI1, Req1)),
    {ok, deleted, _} = emqx_coap_SUITE:disconnection(Channel2, Token),

    er_coap_channel:close(Channel2),
    emqx_coap_dtls_client_socket:close(Sock2).

t_partial_token_params_rejected(_Config) ->
    {ok, Sock, Channel} = emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [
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
    {ok, deleted, _} = emqx_coap_SUITE:disconnection(Channel, Token),

    er_coap_channel:close(Channel),
    emqx_coap_dtls_client_socket:close(Sock).

assert_unauthorized_error({error, unauthorized, _}) ->
    ok;
assert_unauthorized_error(Result0) ->
    Result = normalize_unauthorized_error(Result0),
    ?assertMatch({error, unauthorized, _}, Result).

normalize_unauthorized_error({error, uauthorized, Payload}) ->
    {error, unauthorized, Payload};
normalize_unauthorized_error(Result) ->
    Result.

wait_until_channels_non_empty(ClientId) ->
    wait_until(fun() ->
        emqx_gateway_cm_registry:lookup_channels(coap, ClientId) =/= []
    end).

wait_until_channels_count(ClientId, Count) ->
    wait_until(fun() ->
        length(emqx_gateway_cm_registry:lookup_channels(coap, ClientId)) =:= Count
    end).

wait_until(Pred) ->
    wait_until(Pred, 30).

wait_until(Pred, 0) ->
    ?assert(Pred());
wait_until(Pred, RetriesLeft) ->
    case Pred() of
        true ->
            ok;
        false ->
            timer:sleep(100),
            wait_until(Pred, RetriesLeft - 1)
    end.

%% A channel that already serves a client refuses a request that names another
%% client ID, also when the request carries the valid token of that client.  Both
%% clients keep their channels.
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
        emqx_coap_dtls_client_socket:close(Sock2),
        er_coap_channel:close(Channel1),
        emqx_coap_dtls_client_socket:close(Sock1)
    end.

%% A client that opens a new DTLS session resumes with its client ID and token:
%% the new channel has no client of its own yet, so it takes the session over.
t_token_resumes_on_new_dtls_session(_Config) ->
    {ok, Sock1, Channel1} = dtls_connect(),
    Token = connection(Channel1, <<"client1">>),
    [Pid1] = emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>),
    er_coap_channel:close(Channel1),
    emqx_coap_dtls_client_socket:close(Sock1),

    {ok, Sock2, Channel2} = dtls_connect(),
    try
        Req = emqx_coap_SUITE:make_req(post, <<"x">>),
        ?assertMatch(
            {ok, changed, _},
            emqx_coap_SUITE:do_request(Channel2, publish_uri(<<"client1">>, Token), Req)
        ),
        [Pid2] = emqx_gateway_cm_registry:lookup_channels(coap, <<"client1">>),
        ?assertNotEqual(Pid1, Pid2),
        ?assertMatch(
            #{clientinfo := #{clientid := <<"client1">>}}, emqx_gateway_conn:info(Pid2)
        )
    after
        _ = catch emqx_gateway_cm:kick_session(coap, <<"client1">>),
        er_coap_channel:close(Channel2),
        emqx_coap_dtls_client_socket:close(Sock2)
    end.

%% A client logs in and the login returns ACL rules and a client attribute. The
%% client then resumes its session on a new DTLS session with its client ID and
%% token. The channel that resumes the session has the same rules and attributes
%% in its client info, and applies them.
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
        emqx_coap_dtls_client_socket:close(Sock1)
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
        emqx_coap_dtls_client_socket:close(Sock2)
    end.

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

dtls_connect() ->
    emqx_coap_dtls_client_socket:connect({127, 0, 0, 1}, 5684, [{verify, verify_none}]).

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
