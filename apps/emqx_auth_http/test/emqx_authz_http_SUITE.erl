%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authz_http_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("emqx_auth/include/emqx_authz.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/emqx_placeholder.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

%% Keep below the ephemeral port range (net.ipv4.ip_local_port_range, 32768-60999
%% on CI): a port inside that range can be picked as the source port of an
%% outbound connection, making this listener fail to bind with eaddrinuse.
-define(HTTP_PORT, 32335).
-define(HTTP_PATH, "/authz/[...]").

-define(AUTHZ_HTTP_RESP(Result, Req),
    cowboy_req:reply(
        200,
        #{<<"content-type">> => <<"application/json">>},
        "{\"result\": \"" ++ atom_to_list(Result) ++ "\"}",
        Req
    )
).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [
            emqx,
            {emqx_conf, "authorization.no_match = deny, authorization.cache.enable = false"},
            emqx_auth,
            emqx_auth_http
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{suite_apps, Apps} | Config].

end_per_suite(_Config) ->
    ok = emqx_authz_test_lib:restore_authorizers(),
    emqx_cth_suite:stop(?config(suite_apps, _Config)).

init_per_testcase(t_bad_response = TestCase, Config) ->
    TCApps = emqx_cth_suite:start_apps(
        [emqx_management, emqx_mgmt_api_test_util:emqx_dashboard()],
        #{work_dir => emqx_cth_suite:work_dir(TestCase, Config)}
    ),
    init_per_testcase(common, [{tc_apps, TCApps} | Config]);
init_per_testcase(_TestCase, Config) ->
    ok = emqx_authz_test_lib:reset_authorizers(),
    {ok, _} = emqx_utils_http_test_server:start_link(?HTTP_PORT, ?HTTP_PATH),
    Config.

end_per_testcase(t_bad_response, Config) ->
    TCApps = ?config(tc_apps, Config),
    emqx_cth_suite:stop_apps(TCApps),
    end_per_testcase(common, Config);
end_per_testcase(_TestCase, _Config) ->
    ok = emqx_authz_test_lib:enable_node_cache(false),
    try
        ok = emqx_utils_http_test_server:stop()
    catch
        exit:noproc ->
            ok
    end,
    snabbkaffe:stop(),
    ok.

%%------------------------------------------------------------------------------
%% Tests
%%------------------------------------------------------------------------------

t_response_handling(_Config) ->
    ClientInfo = #{
        clientid => <<"clientid">>,
        username => <<"username">>,
        peerhost => {127, 0, 0, 1},
        zone => default,
        listener => 'tcp:default'
    },

    %% OK, get, body & headers
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            {ok, ?AUTHZ_HTTP_RESP(allow, Req0), State}
        end,
        #{}
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ),

    %% Not OK, get, no body
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            Req = cowboy_req:reply(200, Req0),
            {ok, Req, State}
        end,
        #{}
    ),

    deny = emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>),

    %% OK, get, 204
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            Req = cowboy_req:reply(204, Req0),
            {ok, Req, State}
        end,
        #{}
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ),

    %% Not OK, get, 400
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            Req = cowboy_req:reply(400, Req0),
            {ok, Req, State}
        end,
        #{}
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ),

    %% Not OK, get, 400 + body & headers
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            Req = cowboy_req:reply(
                400,
                #{<<"content-type">> => <<"text/plain">>},
                "Response body",
                Req0
            ),
            {ok, Req, State}
        end,
        #{}
    ),

    ?assertEqual(
        deny,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ),

    %% the server cannot be reached; should skip to the next
    %% authorizer in the chain.
    ok = emqx_utils_http_test_server:stop(),

    ?check_trace(
        ?assertEqual(
            deny,
            emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
        ),
        fun(Trace) ->
            ?assertMatch(
                [
                    #{
                        ?snk_kind := authz_http_request_failure,
                        error := {recoverable_error, econnrefused}
                    }
                ],
                ?of_kind(authz_http_request_failure, Trace)
            ),
            ?assert(
                ?strict_causality(
                    #{?snk_kind := authz_http_request_failure},
                    #{?snk_kind := authz_non_superuser, result := nomatch},
                    Trace
                )
            ),
            ok
        end
    ),

    ok.

t_query_params(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            #{
                username := <<"user name">>,
                clientid := <<"client id">>,
                peerhost := <<"127.0.0.1">>,
                peerport := <<"9876">>,
                proto_name := <<"MQTT">>,
                mountpoint := <<"MOUNTPOINT">>,
                topic := <<"t/1">>,
                action := <<"publish">>,
                access := <<"2">>,
                qos := <<"1">>,
                retain := <<"false">>
            } = cowboy_req:match_qs(
                [
                    username,
                    clientid,
                    peerhost,
                    peerport,
                    proto_name,
                    mountpoint,
                    topic,
                    action,
                    access,
                    qos,
                    retain
                ],
                Req0
            ),
            {ok, ?AUTHZ_HTTP_RESP(allow, Req0), State}
        end,
        #{
            <<"url">> => <<
                "http://127.0.0.1:32335/authz/users/?"
                "username=${username}&"
                "clientid=${clientid}&"
                "peerhost=${peerhost}&"
                "peerport=${peerport}&"
                "proto_name=${proto_name}&"
                "mountpoint=${mountpoint}&"
                "topic=${topic}&"
                "action=${action}&"
                "access=${access}&"
                "qos=${qos}&"
                "retain=${retain}"
            >>
        }
    ),

    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        peerport => 9876,
        protocol => <<"MQTT">>,
        mountpoint => <<"MOUNTPOINT">>,
        zone => default,
        listener => 'tcp:default'
    },

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH(1, false), <<"t/1">>)
    ).

t_path(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            ?assertEqual(
                <<
                    "/authz/use+rs/"
                    "user+name/"
                    "client+id/"
                    "127.0.0.1/"
                    "MQTT/"
                    "MOUNTPOINT/"
                    "t%2F1/"
                    "publish/"
                    "2/"
                    "1/"
                    "false"
                >>,
                cowboy_req:path(Req0)
            ),
            {ok, ?AUTHZ_HTTP_RESP(allow, Req0), State}
        end,
        #{
            <<"url">> => <<
                "http://127.0.0.1:32335/authz/use+rs/"
                "${username}/"
                "${clientid}/"
                "${peerhost}/"
                "${proto_name}/"
                "${mountpoint}/"
                "${topic}/"
                "${action}/"
                "${access}/"
                "${qos}/"
                "${retain}"
            >>
        }
    ),

    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        protocol => <<"MQTT">>,
        mountpoint => <<"MOUNTPOINT">>,
        zone => default,
        listener => 'tcp:default'
    },

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH(1, false), <<"t/1">>)
    ).

t_json_body(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            ?assertEqual(
                <<"/authz/users/">>,
                cowboy_req:path(Req0)
            ),

            {ok, RawBody, Req1} = cowboy_req:read_body(Req0),

            ?assertMatch(
                #{
                    <<"username">> := <<"user name">>,
                    <<"CLIENT">> := <<"client id">>,
                    <<"peerhost">> := <<"127.0.0.1">>,
                    <<"peerport">> := <<"9876">>,
                    <<"proto_name">> := <<"MQTT">>,
                    <<"mountpoint">> := <<"MOUNTPOINT">>,
                    <<"topic">> := <<"t">>,
                    <<"action">> := <<"publish">>,
                    <<"access">> := <<"2">>,
                    <<"qos">> := <<"1">>,
                    <<"retain">> := <<"false">>
                },
                emqx_utils_json:decode(RawBody)
            ),
            {ok, ?AUTHZ_HTTP_RESP(allow, Req1), State}
        end,
        #{
            <<"method">> => <<"post">>,
            <<"body">> => #{
                <<"username">> => <<"${username}">>,
                <<"CLIENT">> => <<"${clientid}">>,
                <<"peerhost">> => <<"${peerhost}">>,
                <<"peerport">> => <<"${peerport}">>,
                <<"proto_name">> => <<"${proto_name}">>,
                <<"mountpoint">> => <<"${mountpoint}">>,
                <<"topic">> => <<"${topic}">>,
                <<"action">> => <<"${action}">>,
                <<"access">> => <<"${access}">>,
                <<"qos">> => <<"${qos}">>,
                <<"retain">> => <<"${retain}">>
            }
        }
    ),

    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        peerport => 9876,
        protocol => <<"MQTT">>,
        mountpoint => <<"MOUNTPOINT">>,
        zone => default,
        listener => 'tcp:default'
    },

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH(1, false), <<"t">>)
    ).

-doc "Verify that ${peerport} is rendered in HTTP authz body templates.".
t_peerport_rendered_in_body(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            {ok, RawBody, Req1} = cowboy_req:read_body(Req0),
            ?assertMatch(
                #{
                    <<"peerport">> := <<"9876">>
                },
                emqx_utils_json:decode(RawBody)
            ),
            {ok, ?AUTHZ_HTTP_RESP(allow, Req1), State}
        end,
        #{
            <<"method">> => <<"post">>,
            <<"body">> => #{
                <<"peerport">> => <<"${peerport}">>
            }
        }
    ),

    ClientInfo = #{
        clientid => <<"clientid">>,
        username => <<"username">>,
        peerhost => {127, 0, 0, 1},
        peerport => 9876,
        zone => default,
        listener => 'tcp:default'
    },

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH(1, false), <<"t">>)
    ).

-doc "Verify that ${peername} is rendered as \"IP:PORT\" in HTTP authz body templates.".
t_peername_rendered_in_body(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            {ok, RawBody, Req1} = cowboy_req:read_body(Req0),
            ?assertMatch(
                #{
                    <<"peername">> := <<"127.0.0.1:9876">>
                },
                emqx_utils_json:decode(RawBody)
            ),
            {ok, ?AUTHZ_HTTP_RESP(allow, Req1), State}
        end,
        #{
            <<"method">> => <<"post">>,
            <<"body">> => #{
                <<"peername">> => <<"${peername}">>
            }
        }
    ),

    ClientInfo = #{
        clientid => <<"clientid">>,
        username => <<"username">>,
        peerhost => {127, 0, 0, 1},
        peername => {{127, 0, 0, 1}, 9876},
        zone => default,
        listener => 'tcp:default'
    },

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH(1, false), <<"t">>)
    ).

t_placeholder_and_body(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            ?assertEqual(
                <<"/authz/users/">>,
                cowboy_req:path(Req0)
            ),

            <<"g1">> = cowboy_req:header(<<"the_group">>, Req0),
            {ok, PostVars, Req1} = cowboy_req:read_urlencoded_body(Req0),

            ?assertMatch(
                #{
                    <<"username">> := <<"user name">>,
                    <<"clientid">> := <<"client id">>,
                    <<"peerhost">> := <<"127.0.0.1">>,
                    <<"proto_name">> := <<"MQTT">>,
                    <<"mountpoint">> := <<"MOUNTPOINT">>,
                    <<"topic">> := <<"t">>,
                    <<"action">> := <<"publish">>,
                    <<"access">> := <<"2">>,
                    <<"the_group">> := <<"g1">>,
                    <<"CN">> := ?PH_CERT_CN_NAME,
                    <<"CS">> := ?PH_CERT_SUBJECT,
                    <<"listener_id">> := <<"tcp:default">>
                },
                maps:from_list(PostVars)
            ),
            {ok, ?AUTHZ_HTTP_RESP(allow, Req1), State}
        end,
        #{
            <<"method">> => <<"post">>,
            <<"body">> => #{
                <<"username">> => <<"${username}">>,
                <<"clientid">> => <<"${clientid}">>,
                <<"peerhost">> => <<"${peerhost}">>,
                <<"proto_name">> => <<"${proto_name}">>,
                <<"mountpoint">> => <<"${mountpoint}">>,
                <<"topic">> => <<"${topic}">>,
                <<"action">> => <<"${action}">>,
                <<"access">> => <<"${access}">>,
                <<"the_group">> => <<"${client_attrs.group}">>,
                <<"CN">> => ?PH_CERT_CN_NAME,
                <<"CS">> => ?PH_CERT_SUBJECT,
                <<"listener_id">> => <<"${listener}">>
            },
            <<"headers">> => #{
                <<"content-type">> => <<"application/x-www-form-urlencoded">>,
                <<"the_group">> => <<"${client_attrs.group}">>
            }
        }
    ),

    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        protocol => <<"MQTT">>,
        mountpoint => <<"MOUNTPOINT">>,
        zone => default,
        listener => 'tcp:default',
        client_attrs => #{<<"group">> => <<"g1">>},
        cn => ?PH_CERT_CN_NAME,
        dn => ?PH_CERT_SUBJECT
    },

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ).

%% Checks that we don't crash when receiving an unsupported content-type back.
t_bad_response_content_type(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            ?assertEqual(
                <<"/authz/users/">>,
                cowboy_req:path(Req0)
            ),

            {ok, _PostVars, Req1} = cowboy_req:read_urlencoded_body(Req0),

            Req = cowboy_req:reply(
                200,
                #{<<"content-type">> => <<"text/csv">>},
                "hi",
                Req1
            ),
            {ok, Req, State}
        end,
        #{
            <<"method">> => <<"post">>,
            <<"body">> => #{
                <<"username">> => <<"${username}">>,
                <<"clientid">> => <<"${clientid}">>,
                <<"peerhost">> => <<"${peerhost}">>,
                <<"proto_name">> => <<"${proto_name}">>,
                <<"mountpoint">> => <<"${mountpoint}">>,
                <<"topic">> => <<"${topic}">>,
                <<"action">> => <<"${action}">>,
                <<"access">> => <<"${access}">>,
                <<"CN">> => ?PH_CERT_CN_NAME,
                <<"CS">> => ?PH_CERT_SUBJECT
            },
            <<"headers">> => #{
                <<"accept">> => <<"text/plain">>,
                <<"content-type">> => <<"application/json">>
            }
        }
    ),

    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        protocol => <<"MQTT">>,
        mountpoint => <<"MOUNTPOINT">>,
        zone => default,
        listener => 'tcp:default',
        cn => ?PH_CERT_CN_NAME,
        dn => ?PH_CERT_SUBJECT
    },

    ?check_trace(
        ?assertEqual(
            deny,
            emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
        ),
        fun(Trace) ->
            ?assertMatch(
                [#{reason := <<"unsupported content-type", _/binary>>}],
                ?of_kind(bad_authz_http_response, Trace)
            ),
            ok
        end
    ).

%% Checks that we bump the correct metrics when we receive an error response
t_bad_response(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            ?assertEqual(
                <<"/authz/users/">>,
                cowboy_req:path(Req0)
            ),

            {ok, _PostVars, Req1} = cowboy_req:read_urlencoded_body(Req0),

            Req = cowboy_req:reply(
                400,
                #{<<"content-type">> => <<"application/json">>},
                "{\"error\":true}",
                Req1
            ),
            {ok, Req, State}
        end,
        #{
            <<"method">> => <<"post">>,
            <<"body">> => #{
                <<"username">> => <<"${username}">>
            },
            <<"headers">> => #{}
        }
    ),

    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        protocol => <<"MQTT">>,
        mountpoint => <<"MOUNTPOINT">>,
        zone => default,
        listener => 'tcp:default',
        cn => ?PH_CERT_CN_NAME,
        dn => ?PH_CERT_SUBJECT
    },

    ?assertEqual(
        deny,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ),
    ?assertMatch(
        #{
            counters := #{
                total := 1,
                ignore := 1,
                nomatch := 0,
                allow := 0,
                deny := 0
            },
            'authorization.superuser' := 0,
            'authorization.matched.allow' := 0,
            'authorization.matched.deny' := 0,
            'authorization.nomatch' := 1
        },
        get_metrics()
    ),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"ignore">> := 1,
                <<"nomatch">> := 0,
                <<"allow">> := 0,
                <<"deny">> := 0,
                <<"total">> := 1
            },
            <<"node_metrics">> := [
                #{
                    <<"metrics">> := #{
                        <<"ignore">> := 1,
                        <<"nomatch">> := 0,
                        <<"allow">> := 0,
                        <<"deny">> := 0,
                        <<"total">> := 1
                    }
                }
            ]
        }},
        get_status_api()
    ),
    ok.

t_no_value_for_placeholder(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            ?assertEqual(
                <<"/authz/users/">>,
                cowboy_req:path(Req0)
            ),

            {ok, RawBody, Req1} = cowboy_req:read_body(Req0),

            ?assertMatch(
                #{
                    <<"mountpoint">> := <<"[]">>
                },
                emqx_utils_json:decode(RawBody)
            ),
            {ok, ?AUTHZ_HTTP_RESP(allow, Req1), State}
        end,
        #{
            <<"method">> => <<"post">>,
            <<"body">> => #{
                <<"mountpoint">> => <<"[${mountpoint}]">>
            }
        }
    ),

    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        protocol => <<"MQTT">>,
        zone => default,
        listener => 'tcp:default'
    },

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ).

t_node_cache(_Config) ->
    ok = setup_handler_and_config(
        fun(#{path := Path} = Req, State) ->
            case {Path, cowboy_req:match_qs([username, cn], Req)} of
                {<<"/authz/clientid">>, #{username := <<"username">>, cn := <<"cn">>}} ->
                    {ok, ?AUTHZ_HTTP_RESP(allow, Req), State};
                _ ->
                    {ok, ?AUTHZ_HTTP_RESP(deny, Req), State}
            end
        end,
        #{
            <<"method">> => <<"get">>,
            <<"url">> => <<"http://127.0.0.1:32335/authz/${clientid}?username=${username}">>,
            <<"body">> => #{<<"cn">> => <<"${cert_common_name}">>}
        }
    ),
    ok = emqx_authz_test_lib:enable_node_cache(true),

    %% We authorize twice, the second time should be cached
    ClientInfo = #{
        clientid => <<"clientid">>,
        username => <<"username">>,
        peerhost => {127, 0, 0, 1},
        protocol => <<"MQTT">>,
        zone => default,
        listener => 'tcp:default',
        cn => <<"cn">>,
        dn => <<"dn">>
    },
    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ),
    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ),
    ?assertMatch(
        #{hits := #{value := 1}, misses := #{value := 1}},
        emqx_auth_cache:metrics(?AUTHZ_CACHE)
    ),
    %% Now change a var in each interpolated part, the cache should NOT be hit
    ?assertEqual(
        deny,
        emqx_access_control:authorize(ClientInfo#{cn => <<"cn2">>}, ?AUTHZ_PUBLISH, <<"t">>)
    ),
    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            ClientInfo#{clientid => <<"clientid2">>}, ?AUTHZ_PUBLISH, <<"t">>
        )
    ),
    ?assertEqual(
        deny,
        emqx_access_control:authorize(
            ClientInfo#{username => <<"username2">>}, ?AUTHZ_PUBLISH, <<"t">>
        )
    ),
    ?assertMatch(
        #{hits := #{value := 1}, misses := #{value := 4}},
        emqx_auth_cache:metrics(?AUTHZ_CACHE)
    ).

t_disallowed_placeholders_preserved(_Config) ->
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            {ok, Body, Req1} = cowboy_req:read_body(Req0),
            ?assertMatch(
                #{
                    <<"cname">> := <<>>,
                    <<"usertypo">> := <<"${usertypo}">>
                },
                emqx_utils_json:decode(Body)
            ),
            {ok, ?AUTHZ_HTTP_RESP(allow, Req1), State}
        end,
        #{
            <<"method">> => <<"post">>,
            <<"body">> => #{
                <<"cname">> => ?PH_CERT_CN_NAME,
                <<"usertypo">> => <<"${usertypo}">>
            }
        }
    ),

    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        protocol => <<"MQTT">>,
        zone => default,
        listener => 'tcp:default'
    },

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ).

t_disallowed_placeholders_path(_Config) ->
    ok = setup_handler_and_config(
        fun(Req, State) ->
            {ok, ?AUTHZ_HTTP_RESP(allow, Req), State}
        end,
        #{
            <<"url">> => <<"http://127.0.0.1:32335/authz/use+rs/${typo}">>
        }
    ),

    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        protocol => <<"MQTT">>,
        zone => default,
        listener => 'tcp:default'
    },

    % % NOTE: disallowed placeholder left intact, which makes the URL invalid
    ?assertEqual(
        deny,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ).

-doc """
A path placeholder value that gives a `.` or `..` segment in the URL path makes the authorizer
send no request and deny the action, also when `authorization.no_match` is `allow`. A slash in
the value also ends a segment.
""".
t_path_dot_segment(_Config) ->
    TestPid = self(),
    Handler = fun(Req0, State) ->
        TestPid ! {http_request, cowboy_req:path(Req0)},
        {ok, cowboy_req:reply(204, Req0), State}
    end,
    ClientInfo = #{
        clientid => <<"client id">>,
        username => <<"user name">>,
        peerhost => {127, 0, 0, 1},
        zone => default,
        listener => 'tcp:default'
    },
    %% The static `x` segment keeps the path that the test server resolves inside its route.
    Check = fun(Placeholder, Field, Value, Topic) ->
        ok = setup_handler_and_config(
            Handler,
            #{<<"url">> => <<"http://127.0.0.1:32335/authz/x/", Placeholder/binary, "/check">>}
        ),
        Result = emqx_access_control:authorize(
            ClientInfo#{Field => Value}, ?AUTHZ_PUBLISH, Topic
        ),
        {Field, Value, Topic, Result, receive_http_requests()}
    end,
    CheckAll = fun() ->
        [
            Check(<<"${username}">>, username, <<"..">>, <<"t">>),
            Check(<<"${username}">>, username, <<".">>, <<"t">>),
            Check(<<"${clientid}">>, clientid, <<"..">>, <<"t">>),
            Check(<<"${topic}">>, clientid, <<"c">>, <<"..">>),
            Check(<<"${topic}">>, clientid, <<"c">>, <<".">>),
            Check(<<"${topic}">>, clientid, <<"c">>, <<"../x">>),
            Check(<<"${topic}">>, clientid, <<"c">>, <<"x/../../y">>),
            Check(<<"${clientid}">>, clientid, <<"x/../../y">>, <<"t">>),
            Check(<<"${topic}">>, clientid, <<"c">>, <<"t/1">>),
            Check(<<"${username}">>, username, <<"a..b">>, <<"t">>)
        ]
    end,
    Expected = [
        {username, <<"..">>, <<"t">>, deny, []},
        {username, <<".">>, <<"t">>, deny, []},
        {clientid, <<"..">>, <<"t">>, deny, []},
        {clientid, <<"c">>, <<"..">>, deny, []},
        {clientid, <<"c">>, <<".">>, deny, []},
        {clientid, <<"c">>, <<"../x">>, deny, []},
        {clientid, <<"c">>, <<"x/../../y">>, deny, []},
        {clientid, <<"x/../../y">>, <<"t">>, deny, []},
        {clientid, <<"c">>, <<"t/1">>, allow, [<<"/authz/x/t%2F1/check">>]},
        {username, <<"a..b">>, <<"t">>, allow, [<<"/authz/x/a..b/check">>]}
    ],
    NoMatch = emqx:get_config([authorization, no_match]),
    try
        lists:foreach(
            fun(NoMatchValue) ->
                emqx_config:put([authorization, no_match], NoMatchValue),
                ?assertEqual(Expected, CheckAll(), {no_match, NoMatchValue})
            end,
            [deny, allow]
        )
    after
        emqx_config:put([authorization, no_match], NoMatch)
    end.

receive_http_requests() ->
    receive
        {http_request, Path} -> [Path | receive_http_requests()]
    after 100 -> []
    end.

t_create_replace(_Config) ->
    ClientInfo = #{
        clientid => <<"clientid">>,
        username => <<"username">>,
        peerhost => {127, 0, 0, 1},
        zone => default,
        listener => 'tcp:default'
    },

    ValidConfig = raw_http_authz_config(),

    %% Create with valid URL
    ok = setup_handler_and_config(
        fun(Req0, State) ->
            {ok, ?AUTHZ_HTTP_RESP(allow, Req0), State}
        end,
        #{
            <<"url">> =>
                <<"http://127.0.0.1:32335/authz/users/?topic=${topic}&action=${action}">>
        }
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ),

    %% Changing to valid config
    OkConfig = ValidConfig#{
        <<"url">> =>
            <<"http://127.0.0.1:32335/authz/users/?topic=${topic}&action=${action}">>
    },

    ?assertMatch(
        {ok, _},
        emqx_authz:update({?CMD_REPLACE, http}, OkConfig)
    ),

    ?assertEqual(
        allow,
        emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)
    ),

    ?assertMatch(
        {error, _},
        emqx_authz:update({?CMD_REPLACE, http}, ValidConfig#{
            <<"url">> => <<"localhost">>
        })
    ),

    ?assertMatch(
        {error, _},
        emqx_authz:update({?CMD_REPLACE, http}, ValidConfig#{
            <<"url">> => <<"//foo.bar/x/y?q=z">>
        })
    ),

    ?assertMatch(
        {error, _},
        emqx_authz:update({?CMD_REPLACE, http}, ValidConfig#{
            <<"url">> =>
                <<"http://127.0.0.1:32335/authz/users/?topic=${topic}&action=${action}#fragment">>
        })
    ).

t_resource_status(_Config) ->
    EnabledConfig = raw_http_authz_config(),
    DisabledConfig =
        EnabledConfig#{<<"enable">> => false},

    %% Create enabled, update to disabled
    ok = emqx_authz_test_lib:setup_config(EnabledConfig, #{}),
    #{resource_id := ResourceId0} = emqx_authz:lookup_state(http),
    ?assertEqual({ok, connected}, emqx_resource:health_check(ResourceId0)),
    ?assertMatch(
        {ok, _},
        emqx_authz:update({?CMD_REPLACE, http}, DisabledConfig)
    ),
    ?assertEqual({error, resource_is_stopped}, emqx_resource:health_check(ResourceId0)),

    %% Cleanup
    emqx_authz_test_lib:reset_authorizers(),

    %% Now, create disabled, update to enabled
    ok = emqx_authz_test_lib:setup_config(DisabledConfig, #{}),
    #{resource_id := ResourceId1} = emqx_authz:lookup_state(http),
    ?assertEqual({error, resource_is_stopped}, emqx_resource:health_check(ResourceId1)),
    ?assertMatch(
        {ok, _},
        emqx_authz:update({?CMD_REPLACE, http}, EnabledConfig)
    ),
    ?assertEqual({ok, connected}, emqx_resource:health_check(ResourceId1)),

    %% Cleanup
    emqx_authz_test_lib:reset_authorizers().

t_uri_normalization(_Config) ->
    ok = emqx_authz_test_lib:setup_config(
        raw_http_authz_config(),
        #{
            <<"url">> =>
                <<"http://127.0.0.1:32335?topic=${topic}&action=${action}">>
        }
    ).

t_oauth2_client_credentials(_Config) ->
    Token = <<"authz-oauth2-token">>,
    BaseURL = iolist_to_binary(["http://127.0.0.1:", integer_to_list(?HTTP_PORT)]),
    Handler = fun(Req0, State) ->
        case cowboy_req:path(Req0) of
            <<"/authz/token">> ->
                {ok, Body, Req1} = cowboy_req:read_body(Req0),
                Form = uri_string:dissect_query(Body),
                ?assert(lists:member({<<"grant_type">>, <<"client_credentials">>}, Form)),
                Req = cowboy_req:reply(
                    200,
                    #{<<"content-type">> => <<"application/json">>},
                    emqx_utils_json:encode(#{
                        access_token => Token,
                        expires_in => 3600,
                        token_type => <<"Bearer">>
                    }),
                    Req1
                ),
                {ok, Req, State};
            <<"/authz/check">> ->
                Headers = cowboy_req:headers(Req0),
                ?assertEqual(<<"Bearer ", Token/binary>>, maps:get(<<"authorization">>, Headers)),
                {ok, ?AUTHZ_HTTP_RESP(allow, Req0), State}
        end
    end,
    ok = setup_handler_and_config(Handler, #{
        <<"url">> => <<BaseURL/binary, "/authz/check">>,
        <<"oauth2">> => oauth2_config(<<BaseURL/binary, "/authz/token">>)
    }),
    ClientInfo = #{
        clientid => <<"clientid">>,
        username => <<"username">>,
        peerhost => {127, 0, 0, 1},
        zone => default,
        listener => 'tcp:default'
    },
    ?assertEqual(allow, emqx_access_control:authorize(ClientInfo, ?AUTHZ_PUBLISH, <<"t">>)).

%%------------------------------------------------------------------------------
%% Helpers
%%------------------------------------------------------------------------------

raw_http_authz_config() ->
    #{
        <<"enable">> => <<"true">>,
        <<"type">> => <<"http">>,
        <<"max_inactive">> => <<"10s">>,
        <<"method">> => <<"get">>,
        <<"url">> => <<"http://127.0.0.1:32335/authz/users/?topic=${topic}&action=${action}">>,
        <<"headers">> => #{<<"X-Test-Header">> => <<"Test Value">>}
    }.

oauth2_config(TokenEndpoint) ->
    #{
        <<"enable">> => true,
        <<"grant_type">> => <<"client_credentials">>,
        <<"token_endpoint">> => TokenEndpoint,
        <<"client_id">> => <<"client-id">>,
        <<"client_secret">> => <<"client-secret">>
    }.

setup_handler_and_config(Handler, Config) ->
    ok = emqx_utils_http_test_server:set_handler(Handler),
    ok = emqx_authz_test_lib:setup_config(
        raw_http_authz_config(),
        Config
    ).

get_metrics() ->
    Metrics = emqx_metrics_worker:get_metrics(authz_metrics, http),
    lists:foldl(
        fun(Name, Acc) ->
            Acc#{Name => emqx_metrics:val(Name)}
        end,
        Metrics,
        [
            'authorization.superuser',
            'authorization.matched.allow',
            'authorization.matched.deny',
            'authorization.nomatch'
        ]
    ).

get_status_api() ->
    Path = emqx_mgmt_api_test_util:uri(["authorization", "sources", "http", "status"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Opts = #{return_all => true},
    Res0 = emqx_mgmt_api_test_util:request_api(get, Path, _QParams = [], Auth, _Body = [], Opts),
    {Status, RawBody} = emqx_mgmt_api_test_util:simplify_result(Res0),
    {Status, emqx_utils_json:decode(RawBody)}.
