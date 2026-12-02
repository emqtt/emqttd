%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_mgmt_api_clients_SUITE).
-compile(export_all).
-compile(nowarn_export_all).

-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/emqx_router.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("proper/include/proper.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("emqx/src/emqx_tracepoints.hrl").
-include_lib("emqx/include/asserts.hrl").

-define(HTTP200, {"HTTP/1.1", 200, "OK"}).
-define(HTTP201, {"HTTP/1.1", 201, "Created"}).
-define(HTTP204, {"HTTP/1.1", 204, "No Content"}).
-define(HTTP400, {"HTTP/1.1", 400, "Bad Request"}).
-define(HTTP404, {"HTTP/1.1", 404, "Not Found"}).

-define(assertContainsClientids(RES, EXPECTED), assert_contains_clientids(RES, EXPECTED, ?LINE)).

-define(CLIENTID(SUFFIX), <<(atom_to_binary(?FUNCTION_NAME))/binary, "_", SUFFIX/binary>>).

all() ->
    [
        {group, general},
        {group, persistence_enabled},
        {group, persistence_disabled_cluster}
    ].

groups() ->
    AllTCs = emqx_common_test_helpers:all(?MODULE),
    GeneralTCs =
        AllTCs --
            (persistent_session_testcases() ++
                persistence_disabled_cluster_testcases() ++ client_msgs_testcases()),
    [
        {general, [
            {group, msgs_base64_encoding},
            {group, msgs_plain_encoding}
            | GeneralTCs
        ]},
        {persistence_enabled, persistent_session_testcases()},
        {persistence_disabled_cluster, persistence_disabled_cluster_testcases()},
        {msgs_base64_encoding, client_msgs_testcases()},
        {msgs_plain_encoding, client_msgs_testcases()}
    ].

persistent_session_testcases() ->
    [
        t_persistent_sessions1,
        t_persistent_sessions2,
        t_persistent_sessions3,
        t_persistent_sessions4,
        t_persistent_sessions5,
        t_persistent_sessions_exact_clientid_query,
        t_persistent_sessions_filters,
        t_persistent_sessions_subscriptions1,
        t_persistent_session_idle_client_stats,
        t_list_clients_v2,
        t_list_clients_v2_limit,
        t_list_clients_v2_limit2,
        t_delete_offline_durable_session,
        t_list_clients_v2_exact_filters,
        t_list_clients_v2_regular_filters,
        t_list_clients_v2_bad_query_string_parameters,
        t_list_clients_v2_remote_cursor,
        t_list_clients_v2_remote_cursor_owner_down
    ].
persistence_disabled_cluster_testcases() ->
    [
        t_list_clients_exact_lookup_node,
        t_bulk_subscribe,
        t_list_clients_cluster_stats
    ].
client_msgs_testcases() ->
    [
        t_inflight_messages,
        t_mqueue_messages
    ].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_group(general, Config) ->
    Apps = emqx_cth_suite:start(
        [
            {emqx_conf, "listeners.quic.test { enable = true, bind = 1883, mountpoint = \"a\"}"},
            emqx_management,
            emqx_mgmt_api_test_util:emqx_dashboard()
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [
        {apps, Apps},
        {api_auth_header, emqx_mgmt_api_test_util:auth_header_()}
        | Config
    ];
init_per_group(persistence_enabled, Config0) ->
    EMQXConf =
        #{
            <<"durable_sessions">> =>
                #{
                    <<"disconnected_session_count_refresh_interval">> => <<"100ms">>,
                    <<"checkpoint_interval">> => 0
                }
        },
    Opts = #{emqx_conf => EMQXConf},
    AppSpecs = [emqx_management],
    Dashboard = emqx_mgmt_api_test_util:emqx_dashboard(),
    ClusterSpecs = [
        {emqx_mgmt_api_clients_SUITE1, #{apps => AppSpecs ++ [Dashboard]}},
        {emqx_mgmt_api_clients_SUITE2, #{apps => AppSpecs}}
    ],
    Config = emqx_common_test_helpers:start_cluster_ds(Config0, ClusterSpecs, Opts),
    [N1 | _] = ?config(cluster_nodes, Config),
    [
        {api_auth_header, erpc:call(N1, emqx_mgmt_api_test_util, auth_header_, [])}
        | Config
    ];
init_per_group(persistence_disabled_cluster, Config) ->
    AppSpecs = [
        emqx,
        emqx_conf,
        emqx_management
    ],
    Dashboard = emqx_mgmt_api_test_util:emqx_dashboard(),
    Cluster = [
        {mgmt_api_clients_SUITE1, #{apps => AppSpecs ++ [Dashboard]}},
        {mgmt_api_clients_SUITE2, #{apps => AppSpecs}}
    ],
    Nodes =
        [N1 | _] = emqx_cth_cluster:start(
            Cluster,
            #{work_dir => emqx_cth_suite:work_dir(Config)}
        ),
    [
        {nodes, Nodes},
        {api_auth_header, erpc:call(N1, emqx_mgmt_api_test_util, auth_header_, [])}
        | Config
    ];
init_per_group(msgs_base64_encoding, Config) ->
    [{payload_encoding, base64} | Config];
init_per_group(msgs_plain_encoding, Config) ->
    [{payload_encoding, plain} | Config];
init_per_group(_Group, Config) ->
    Config.

end_per_group(general, Config) ->
    Apps = ?config(apps, Config),
    ok = emqx_cth_suite:stop(Apps);
end_per_group(Group, Config) when
    Group =:= persistence_enabled
->
    emqx_common_test_helpers:run_cleanups(Config);
end_per_group(Group, Config) when
    Group =:= persistence_disabled_cluster
->
    Nodes = ?config(nodes, Config),
    ok = emqx_cth_cluster:stop(Nodes);
end_per_group(_Group, _Config) ->
    ok.

init_per_testcase(t_format_old_style_client_stats_defaults_total_payload_bytes, Config) ->
    Config;
init_per_testcase(t_list_clients_cluster_stats, Config) ->
    %% Selects its own rows, so a client of an earlier case does not matter.
    Config;
init_per_testcase(_TC, Config) ->
    %% NOTE
    %% Wait until there are no stale clients data before running the testcase.
    %% Also check that the count is 0 to ensure the persistent session bookkeeper's
    %% cached disconnected session count has been refreshed.
    ?retry(
        _Timeout = 100,
        _N = 10,
        ?assertMatch(
            {ok, {?HTTP200, _, #{<<"data">> := [], <<"meta">> := #{<<"count">> := 0}}}},
            list_request(Config)
        )
    ),
    ok = snabbkaffe:start_trace(),
    Config.

end_per_testcase(t_format_old_style_client_stats_defaults_total_payload_bytes, _Config) ->
    ok;
end_per_testcase(t_list_clients_cluster_stats, _Config) ->
    ok;
end_per_testcase(TC, _Config) when
    TC =:= t_inflight_messages;
    TC =:= t_mqueue_messages
->
    ok = snabbkaffe:stop(),
    ClientId = atom_to_binary(TC),
    lists:foreach(fun(P) -> exit(P, kill) end, emqx_cm:lookup_channels(local, ClientId)),
    ok = emqx_common_test_helpers:wait_for(
        ?FUNCTION_NAME,
        ?LINE,
        fun() -> [] =:= emqx_cm:lookup_channels(local, ClientId) end,
        5000
    ),
    ok = snabbkaffe:stop(),
    ok;
end_per_testcase(_TC, _Config) ->
    ok = snabbkaffe:stop(),
    ok.

t_clients(Config) ->
    Username1 = <<"user1">>,
    ClientId1 = <<"client1">>,

    Username2 = <<"user2">>,
    ClientId2 = <<"client2">>,

    Topic = <<"topic_1">>,
    Qos = 0,

    {ok, C1} = emqtt:start_link(#{
        username => Username1,
        clientid => ClientId1,
        proto_ver => v5,
        properties => #{'Session-Expiry-Interval' => 120}
    }),
    {ok, _} = emqtt:connect(C1),
    {ok, C2} = emqtt:start_link(#{username => Username2, clientid => ClientId2}),
    {ok, _} = emqtt:quic_connect(C2),

    timer:sleep(300),

    %% get /clients
    ClientsPath = emqx_mgmt_api_test_util:api_path(["clients"]),
    {ok, {?HTTP200, _, Clients}} = request(get, ClientsPath, Config),
    ClientsMeta = maps:get(<<"meta">>, Clients),
    ClientsPage = maps:get(<<"page">>, ClientsMeta),
    ClientsLimit = maps:get(<<"limit">>, ClientsMeta),
    ClientsCount = maps:get(<<"count">>, ClientsMeta),
    ?assertEqual(ClientsPage, 1),
    ?assertEqual(ClientsLimit, emqx_mgmt:default_row_limit()),
    ?assertEqual(ClientsCount, 2),

    %% get /clients/:clientid
    Client1Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId1]),
    {ok, {?HTTP200, _, Client1}} = request(get, Client1Path, Config),
    ?assertEqual(Username1, maps:get(<<"username">>, Client1)),
    ?assertEqual(ClientId1, maps:get(<<"clientid">>, Client1)),
    ?assertEqual(120, maps:get(<<"expiry_interval">>, Client1)),

    %% delete /clients/:clientid kickout
    true = erlang:unlink(C2),
    MRef = erlang:monitor(process, C2),
    Client2Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId2]),
    {ok, {?HTTP204, _, _}} = request(delete, Client2Path, [], Config),
    ?assertReceive({'DOWN', MRef, process, C2, _}),
    %% Client info is cleared after DOWN event
    ?retry(_Interval = 100, _Attempts = 5, begin
        ?assertMatch(
            {error, {?HTTP404, _, _}},
            request(get, Client2Path, Config)
        )
    end),

    %% get /clients/:clientid/authorization/cache should have no authz cache
    Client1AuthzCachePath = emqx_mgmt_api_test_util:api_path([
        "clients",
        ClientId1,
        "authorization",
        "cache"
    ]),
    ?assertMatch(
        {ok, {?HTTP200, _, []}},
        request(get, Client1AuthzCachePath, Config)
    ),

    %% post /clients/:clientid/subscribe
    SubscribeBody = #{topic => Topic, qos => Qos, nl => 1, rh => 1},
    SubscribePath = emqx_mgmt_api_test_util:api_path(["clients", ClientId1, "subscribe"]),
    {ok, {?HTTP200, _, _}} = request(post, SubscribePath, SubscribeBody, Config),
    timer:sleep(100),
    {_, [{AfterSubTopic, #{qos := AfterSubQos}}]} = emqx_mgmt:list_client_subscriptions(ClientId1),
    ?assertEqual(AfterSubTopic, Topic),
    ?assertEqual(AfterSubQos, Qos),

    %% get /clients/:clientid/subscriptions
    SubscriptionsPath = emqx_mgmt_api_test_util:api_path(["clients", ClientId1, "subscriptions"]),
    ?assertMatch(
        {ok,
            {?HTTP200, _, [
                #{
                    <<"clientid">> := ClientId1,
                    <<"nl">> := 1,
                    <<"rap">> := 0,
                    <<"rh">> := 1,
                    <<"node">> := _,
                    <<"qos">> := Qos,
                    <<"topic">> := Topic
                }
            ]}},
        request(get, SubscriptionsPath, Config)
    ),

    %% post /clients/:clientid/unsubscribe
    UnSubscribePath = emqx_mgmt_api_test_util:api_path(["clients", ClientId1, "unsubscribe"]),
    UnSubscribeBody = #{topic => Topic},
    ?assertMatch(
        {ok, {?HTTP204, _, _}},
        request(post, UnSubscribePath, UnSubscribeBody, Config)
    ),
    timer:sleep(100),
    ?assertEqual([], emqx_mgmt:list_client_subscriptions(ClientId1)),

    %% testcase cleanup, kickout client1
    disconnect_and_destroy_session(C1).

t_persistent_sessions1(Config) ->
    [N1, _N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),

    ?assertMatch({ok, {?HTTP200, _, #{<<"data">> := []}}}, list_request(Config)),

    ?check_trace(
        begin
            %% Scenario 1
            %% 1) Client connects and is listed as connected.
            ?tp(notice, "scenario 1", #{}),
            ClientId = <<"c1">>,
            C1 = connect_client(#{port => Port1, clientid => ClientId}),
            assert_single_client(#{node => N1, clientid => ClientId, status => connected}, Config),
            %% 2) Client disconnects and is listed as disconnected.
            ok = emqtt:disconnect(C1),
            assert_single_client(
                #{node => N1, clientid => ClientId, status => disconnected}, Config
            ),
            %% 3) Client reconnects and is listed as connected.
            C2 = connect_client(#{port => Port1, clientid => ClientId}),
            assert_single_client(#{node => N1, clientid => ClientId, status => connected}, Config),
            %% 4) Client disconnects.
            %% 5) Session is GC'ed, client is removed from list.
            disconnect_and_destroy_session(C2),
            ?retry(
                100,
                20,
                ?assertMatch(
                    {ok, {?HTTP200, _, #{<<"data">> := []}}},
                    list_request(Config)
                )
            ),
            ok
        end,
        []
    ),
    ok.

-doc """
`GET /clients/:clientid` for an idle client with a durable session returns the
same fields as a dense stats row would produce, with 0 for the stats that the
channel info table does not store.
""".
t_persistent_session_idle_client_stats(Config) ->
    [N1, _N2] = ?config(cluster_nodes, Config),
    ClientId = <<"idle-durable">>,
    C = connect_client(#{port => get_mqtt_port(N1, tcp), clientid => ClientId}),
    try
        assert_idle_client_stats(N1, ClientId, Config)
    after
        disconnect_and_destroy_session(C)
    end.

t_persistent_sessions2(Config) ->
    [N1, _N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),

    ?assertMatch({ok, {?HTTP200, _, #{<<"data">> := []}}}, list_request(Config)),

    ?check_trace(
        begin
            %% Scenario 2
            %% 1) Client connects and is listed as connected.
            ?tp(notice, "scenario 2", #{}),
            ClientId = <<"c2">>,
            C1 = connect_client(#{port => Port1, clientid => ClientId}),
            assert_single_client(#{node => N1, clientid => ClientId, status => connected}, Config),
            unlink(C1),
            %% 2) Client connects to the same node and takes over, listed only once.
            C2 = connect_client(#{port => Port1, clientid => ClientId}),
            assert_single_client(#{node => N1, clientid => ClientId, status => connected}, Config),
            disconnect_and_destroy_session(C2)
        end,
        []
    ),
    ok.

t_persistent_sessions3(Config) ->
    [N1, N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    Port2 = get_mqtt_port(N2, tcp),

    ?assertMatch({ok, {?HTTP200, _, #{<<"data">> := []}}}, list_request(Config)),

    ?check_trace(
        begin
            %% Scenario 3
            %% 1) Client connects and is listed as connected.
            ?tp(notice, "scenario 3", #{}),
            ClientId = <<"c3">>,
            C1 = connect_client(#{port => Port1, clientid => ClientId}),
            assert_single_client(#{node => N1, clientid => ClientId, status => connected}, Config),
            unlink(C1),
            %% 2) Client connects to *another node* and takes over, listed only once.
            C2 = connect_client(#{port => Port2, clientid => ClientId}),
            assert_single_client(#{node => N2, clientid => ClientId, status => connected}, Config),
            %% Doesn't show up in the other node while alive
            ?retry(
                100,
                20,
                ?assertMatch(
                    {ok, {?HTTP200, _, #{<<"data">> := []}}},
                    list_request(#{node => N1}, Config)
                )
            ),
            disconnect_and_destroy_session(C2)
        end,
        []
    ),
    ok.

t_persistent_sessions4(Config) ->
    [N1, N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    Port2 = get_mqtt_port(N2, tcp),

    ?assertMatch({ok, {?HTTP200, _, #{<<"data">> := []}}}, list_request(Config)),

    ?check_trace(
        begin
            %% Scenario 4
            %% 1) Client connects and is listed as connected.
            ?tp(notice, "scenario 4", #{}),
            ClientId = <<"c4">>,
            C1 = connect_client(#{port => Port1, clientid => ClientId}),
            assert_single_client(#{node => N1, clientid => ClientId, status => connected}, Config),
            %% 2) Client disconnects and is listed as disconnected.
            ok = emqtt:stop(C1),
            %% While disconnected, shows up in both nodes.
            assert_single_client(
                #{node => N1, clientid => ClientId, status => disconnected}, Config
            ),
            assert_single_client(
                #{node => N2, clientid => ClientId, status => disconnected}, Config
            ),
            %% 3) Client reconnects to *another node* and is listed as connected once.
            C2 = connect_client(#{port => Port2, clientid => ClientId}),
            assert_single_client(#{node => N2, clientid => ClientId, status => connected}, Config),
            %% Doesn't show up in the other node while alive
            ?retry(
                100,
                20,
                ?assertMatch(
                    {ok, {?HTTP200, _, #{<<"data">> := []}}},
                    list_request(#{node => N1}, Config)
                )
            ),
            disconnect_and_destroy_session(C2)
        end,
        []
    ),
    ok.

t_persistent_sessions5(Config) ->
    [N1, N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    Port2 = get_mqtt_port(N2, tcp),

    ?assertMatch({ok, {?HTTP200, _, #{<<"data">> := []}}}, list_request(Config)),

    ?check_trace(
        begin
            %% Pagination with mixed clients
            ClientId1 = <<"c5">>,
            ClientId2 = <<"c6">>,
            ClientId3 = <<"c7">>,
            ClientId4 = <<"c8">>,
            ClientIds = [ClientId1, ClientId2, ClientId3, ClientId4],
            %% persistent
            C1 = connect_client(#{port => Port1, clientid => ClientId1}),
            C2 = connect_client(#{port => Port2, clientid => ClientId2}),
            %% in-memory
            C3 = connect_client(#{
                port => Port1, clientid => ClientId3, expiry => 0, clean_start => true
            }),
            C4 = connect_client(#{
                port => Port2, clientid => ClientId4, expiry => 0, clean_start => true
            }),
            ct:sleep(200),

            P1 = list_request(#{limit => 3, page => 1}, Config),
            P2 = list_request(#{limit => 3, page => 2}, Config),
            ?assertMatch(
                {ok,
                    {?HTTP200, _, #{
                        <<"data">> := [_, _, _],
                        <<"meta">> := #{
                            <<"count">> := 4
                        }
                    }}},
                P1
            ),
            ?assertMatch(
                {ok,
                    {?HTTP200, _, #{
                        <<"data">> := [_],
                        <<"meta">> := #{
                            <<"count">> := 4
                        }
                    }}},
                P2
            ),
            {ok, {_, _, #{<<"data">> := R1}}} = P1,
            {ok, {_, _, #{<<"data">> := R2}}} = P2,
            ?assertEqual(
                lists:sort(ClientIds),
                lists:sort(lists:map(fun(#{<<"clientid">> := CId}) -> CId end, R1 ++ R2))
            ),
            ?assertMatch(
                {ok,
                    {?HTTP200, _, #{
                        <<"data">> := [_, _],
                        <<"meta">> := #{
                            <<"count">> := 4
                        }
                    }}},
                list_request(#{limit => 2, page => 1}, Config)
            ),
            %% Disconnect persistent sessions
            lists:foreach(fun stop_and_commit/1, [C1, C2]),

            %% the order of the durable session list is not stable
            %% so we make sure one request is to list all in-mem,
            %% and then the next is to list all durable.
            P3 =
                ?retry(200, 10, begin
                    P3a = list_request(#{limit => 2, page => 1}, Config),
                    ?assertMatch(
                        {ok,
                            {?HTTP200, _, #{
                                <<"data">> := [_, _],
                                <<"meta">> := #{
                                    <<"count">> := 4
                                }
                            }}},
                        P3a
                    ),
                    P3a
                end),
            P4 =
                ?retry(200, 10, begin
                    P4a = list_request(#{limit => 2, page => 2}, Config),
                    ?assertMatch(
                        {ok,
                            {?HTTP200, _, #{
                                <<"data">> := [_, _],
                                <<"meta">> := #{
                                    <<"count">> := 4
                                }
                            }}},
                        P4a
                    ),
                    P4a
                end),
            {ok, {_, _, #{<<"data">> := R3}}} = P3,
            {ok, {_, _, #{<<"data">> := R4}}} = P4,
            ?assertEqual(
                lists:sort(ClientIds),
                lists:sort(lists:map(fun(#{<<"clientid">> := CId}) -> CId end, R3 ++ R4))
            ),

            lists:foreach(fun disconnect_and_destroy_session/1, [C3, C4]),
            C1B = connect_client(#{port => Port1, clientid => ClientId1}),
            C2B = connect_client(#{port => Port2, clientid => ClientId2}),
            lists:foreach(fun disconnect_and_destroy_session/1, [C1B, C2B]),

            ok
        end,
        []
    ),
    ok.

-doc """
Tests that a disconnected durable session is found by an exact-clientid
query, which resolves it through the direct-lookup fast path's fallback to
durable session storage — and that the node-scoped variant does not return
it, since a disconnected durable session is not attached to any node.
""".
t_persistent_sessions_exact_clientid_query(Config) ->
    [N1, _N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    ClientId = ?CLIENTID(<<"1">>),
    C1 = connect_client(#{port => Port1, clientid => ClientId}),
    ?assertMatch(
        {ok, {?HTTP200, _, #{<<"data">> := [#{<<"connected">> := true}]}}},
        list_request(#{clientid => ClientId}, Config)
    ),
    ok = emqtt:disconnect(C1),
    ?retry(
        100,
        20,
        ?assertMatch(
            {ok,
                {?HTTP200, _, #{
                    <<"data">> := [#{<<"clientid">> := ClientId, <<"connected">> := false}],
                    <<"meta">> := #{<<"count">> := 1, <<"hasnext">> := false}
                }}},
            list_request(#{clientid => ClientId}, Config)
        )
    ),
    %% Node-scoped exact-ID queries only inspect live connections on the given
    %% node: the disconnected durable session is not attached to any node and
    %% is not returned.
    ?assertMatch(
        {ok, {?HTTP200, _, #{<<"data">> := [], <<"meta">> := #{<<"count">> := 0}}}},
        list_request(#{clientid => ClientId, node => N1}, Config)
    ),
    %% Cleanup: reconnect and destroy the session.
    C2 = connect_client(#{port => Port1, clientid => ClientId}),
    disconnect_and_destroy_session(C2).

-doc """
Tests that `GET /clients` filters also apply to disconnected durable sessions,
which are appended to the result after the ETS scan (#15682).
""".
t_persistent_sessions_filters(Config) ->
    [N1, _N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    Auth = ?config(api_auth_header, Config),

    ?assertMatch({ok, {?HTTP200, _, #{<<"data">> := []}}}, list_request(Config)),

    ?check_trace(
        begin
            ConnectedId = ?CLIENTID(<<"connected">>),
            DisconnectedId = ?CLIENTID(<<"disconnected">>),
            C1 = connect_client(#{
                port => Port1, clientid => ConnectedId, username => <<"u-connected">>
            }),
            C2 = connect_client(#{
                port => Port1, clientid => DisconnectedId, username => <<"u-disconnected">>
            }),
            ok = stop_and_commit(C2),
            %% Wait until the disconnected durable session is listed.
            ?retry(
                100,
                20,
                ?assertMatch(
                    {ok, {?HTTP200, _, #{<<"data">> := [_, _]}}},
                    list_request(Config)
                )
            ),
            %% The reported bug: `conn_state=connected` returned disconnected
            %% durable sessions too.
            ?assertEqual([ConnectedId], get_clients(Auth, "conn_state=connected")),
            ?assertEqual([DisconnectedId], get_clients(Auth, "conn_state=disconnected")),
            %% The other filters share the same code path: disconnected durable
            %% sessions were appended to the result regardless of any filter.
            ?assertEqual([ConnectedId], get_clients(Auth, "clientid=" ++ b2l(ConnectedId))),
            ?assertEqual(
                [DisconnectedId], get_clients(Auth, "clientid=" ++ b2l(DisconnectedId))
            ),
            ?assertEqual([ConnectedId], get_clients(Auth, "username=u-connected")),
            ?assertEqual([DisconnectedId], get_clients(Auth, "username=u-disconnected")),
            ?assertEqual([ConnectedId], get_clients(Auth, "like_username=u-conn")),
            ?assertEqual([DisconnectedId], get_clients(Auth, "like_username=u-disconn")),
            ?assertEqual([], get_clients(Auth, "username=no-such-user")),
            ?assertEqual([], get_clients(Auth, "ip_address=1.2.3.4")),
            %% A `gte_' + `lte_' pair produces one query clause with both bounds.
            FutureMs = integer_to_list(erlang:system_time(millisecond) + 60_000),
            ?assertEqual(
                lists:sort([ConnectedId, DisconnectedId]),
                lists:sort(
                    get_clients(Auth, "gte_created_at=0&lte_created_at=" ++ FutureMs)
                )
            ),
            ?assertEqual([], get_clients(Auth, "gte_created_at=1&lte_created_at=2")),
            %% `conn_state=connected` skips the durable-session tail query, so the
            %% count stays exact.
            ?assertMatch(
                {ok, {?HTTP200, _, #{<<"meta">> := #{<<"count">> := 1}}}},
                list_request("conn_state=connected", Config)
            ),
            ok = disconnect_and_destroy_session(C1),
            ok = erpc:call(N1, emqx_persistent_session_ds, purge_session, [DisconnectedId])
        end,
        []
    ),
    ok.

b2l(B) -> binary_to_list(B).

%% Check that the output of `/clients/:clientid/subscriptions' has the expected keys.
t_persistent_sessions_subscriptions1(Config) ->
    [N1, _N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),

    ?assertMatch({ok, {?HTTP200, _, #{<<"data">> := []}}}, list_request(Config)),

    ?check_trace(
        begin
            ClientId = <<"c1">>,
            C1 = connect_client(#{port => Port1, clientid => ClientId}),
            {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(C1, <<"topic/1">>, 1),
            ?assertMatch(
                {ok,
                    {?HTTP200, _, [
                        #{
                            <<"durable">> := true,
                            <<"node">> := <<_/binary>>,
                            <<"clientid">> := ClientId,
                            <<"qos">> := 1,
                            <<"rap">> := 0,
                            <<"rh">> := 0,
                            <<"nl">> := 0,
                            <<"topic">> := <<"topic/1">>
                        }
                    ]}},
                get_subscriptions_request(ClientId, Config)
            ),

            %% Just disconnect
            ok = emqtt:disconnect(C1),
            ?assertMatch(
                {ok,
                    {?HTTP200, _, [
                        #{
                            <<"durable">> := true,
                            <<"node">> := null,
                            <<"clientid">> := ClientId,
                            <<"qos">> := 1,
                            <<"rap">> := 0,
                            <<"rh">> := 0,
                            <<"nl">> := 0,
                            <<"topic">> := <<"topic/1">>
                        }
                    ]}},
                get_subscriptions_request(ClientId, Config)
            ),

            C2 = connect_client(#{port => Port1, clientid => ClientId}),
            disconnect_and_destroy_session(C2),
            ok
        end,
        []
    ),
    ok.

t_clients_bad_value_type(Config) ->
    %% get /clients
    ClientsPath = emqx_mgmt_api_test_util:api_path(["clients"]),
    QS = cow_qs:qs([{<<"ip_address">>, <<"127.0.0.1:8080">>}]),
    ?assertMatch(
        {error,
            {?HTTP400, _, #{
                <<"code">> := <<"INVALID_PARAMETER">>,
                <<"message">> :=
                    <<"the ip_address parameter expected type is ip, but the value is 127.0.0.1:8080">>
            }}},
        request(get, ClientsPath, [], QS, Config)
    ).

t_authz_cache(Config) ->
    ClientId = <<"client_authz">>,

    {ok, C} = emqtt:start_link(#{clientid => ClientId}),
    {ok, _} = emqtt:connect(C),
    %% NOTE: subscribe authz results are not cached, use publish instead
    {ok, _} = emqtt:publish(C, <<"topic/1">>, <<"payload">>, 1),

    ClientAuthzCachePath = emqx_mgmt_api_test_util:api_path([
        "clients",
        binary_to_list(ClientId),
        "authorization",
        "cache"
    ]),
    ?assertMatch(
        {ok,
            {{_HTTP, 200, _}, _, [
                #{
                    <<"access">> := #{
                        <<"action_type">> := <<"publish">>,
                        <<"qos">> := 1,
                        <<"retain">> := false
                    },
                    <<"result">> := <<"allow">>,
                    <<"topic">> := <<"topic/1">>,
                    <<"updated_time">> := _
                }
            ]}},
        request(get, ClientAuthzCachePath, Config)
    ),

    ok = emqtt:stop(C).

t_kickout_clients(Config) ->
    ClientId1 = <<"client1">>,
    ClientId2 = <<"client2">>,
    ClientId3 = <<"client3">>,

    {ok, C1} = emqtt:start_link(#{
        clientid => ClientId1,
        proto_ver => v5,
        properties => #{'Session-Expiry-Interval' => 120}
    }),
    {ok, _} = emqtt:connect(C1),
    {ok, C2} = emqtt:start_link(#{clientid => ClientId2}),
    {ok, _} = emqtt:connect(C2),
    {ok, C3} = emqtt:start_link(#{clientid => ClientId3}),
    {ok, _} = emqtt:connect(C3),

    _MRefs = [erlang:unlink(C) andalso erlang:monitor(process, C) || C <- [C1, C2, C3]],

    emqx_common_test_helpers:wait_for(
        ?FUNCTION_NAME,
        ?LINE,
        fun() ->
            try
                [_] = emqx_cm:lookup_channels(ClientId1),
                [_] = emqx_cm:lookup_channels(ClientId2),
                [_] = emqx_cm:lookup_channels(ClientId3),
                true
            catch
                error:badmatch ->
                    false
            end
        end,
        2000
    ),

    %% get /clients
    ClientsPath = emqx_mgmt_api_test_util:api_path(["clients"]),
    {ok, {{_HTTP, 200, _}, _, Clients}} = request(get, ClientsPath, Config),
    ClientsMeta = maps:get(<<"meta">>, Clients),
    ClientsPage = maps:get(<<"page">>, ClientsMeta),
    ClientsLimit = maps:get(<<"limit">>, ClientsMeta),
    ClientsCount = maps:get(<<"count">>, ClientsMeta),
    ?assertEqual(ClientsPage, 1),
    ?assertEqual(ClientsLimit, emqx_mgmt:default_row_limit()),
    ?assertEqual(ClientsCount, 3),

    %% kickout clients
    KickoutPath = emqx_mgmt_api_test_util:api_path(["clients", "kickout", "bulk"]),
    KickoutBody = [ClientId1, ClientId2, ClientId3],
    ?assertMatch(
        {ok, {{_HTTP, 204, _}, _, _}},
        request(post, KickoutPath, KickoutBody, Config)
    ),
    ?assertReceive({'DOWN', _MRef, process, C1, _}),
    ?assertReceive({'DOWN', _MRef, process, C2, _}),
    ?assertReceive({'DOWN', _MRef, process, C3, _}),
    %% The emqtt clients are down, but the broker unregisters the kicked
    %% channels asynchronously (emqx_cm 'DOWN' monitor -> emqx_pool clean_down
    %% -> emqx_cm:do_unregister_channel/1). Until that runs, GET /clients still
    %% counts the lingering channel-info rows (meta.count is
    %% ets:info(?CHAN_INFO_TAB, size)). Wait for the broker-side cleanup to
    %% finish first. do_unregister_channel/1 deletes ?CHAN_INFO_TAB before
    %% ?CHAN_TAB, so once lookup_channels/2 is empty the count is guaranteed 0.
    lists:foreach(
        fun(ClientId) ->
            ?retry(
                _Interval = 100,
                _Attempts = 50,
                ?assertEqual([], emqx_cm:lookup_channels(local, ClientId))
            )
        end,
        [ClientId1, ClientId2, ClientId3]
    ),
    ?assertMatch(
        {ok, {_200, _, #{<<"meta">> := #{<<"count">> := 0}}}},
        request(get, ClientsPath, Config)
    ).

t_query_clients_with_time(Config) ->
    Username1 = <<"user1">>,
    ClientId1 = <<"client1">>,

    Username2 = <<"user2">>,
    ClientId2 = <<"client2">>,

    {ok, C1} = emqtt:start_link(#{username => Username1, clientid => ClientId1}),
    {ok, _} = emqtt:connect(C1),
    {ok, C2} = emqtt:start_link(#{username => Username2, clientid => ClientId2}),
    {ok, _} = emqtt:connect(C2),

    timer:sleep(100),

    ClientsPath = emqx_mgmt_api_test_util:api_path(["clients"]),
    %% get /clients with time(rfc3339)
    NowTimeStampInt = erlang:system_time(millisecond),
    %% Do not uri_encode `=` to `%3D`
    Rfc3339String = emqx_http_lib:uri_encode(
        binary:bin_to_list(
            emqx_utils_calendar:epoch_to_rfc3339(NowTimeStampInt)
        )
    ),
    TimeStampString = emqx_http_lib:uri_encode(integer_to_list(NowTimeStampInt)),

    LteKeys = ["lte_created_at=", "lte_connected_at="],
    GteKeys = ["gte_created_at=", "gte_connected_at="],
    LteParamRfc3339 = [Param ++ Rfc3339String || Param <- LteKeys],
    LteParamStamp = [Param ++ TimeStampString || Param <- LteKeys],
    GteParamRfc3339 = [Param ++ Rfc3339String || Param <- GteKeys],
    GteParamStamp = [Param ++ TimeStampString || Param <- GteKeys],

    RequestResults = [
        begin
            {ok, {?HTTP200, _, Result}} = request(get, ClientsPath, [], Param, Config),
            Result
        end
     || Param <- LteParamRfc3339 ++ LteParamStamp ++ GteParamRfc3339 ++ GteParamStamp
    ],
    {LteResponseDecodeds, GteResponseDecodeds} = lists:split(4, RequestResults),
    %% EachData :: list()
    [
        ?assert(time_string_to_epoch_millisecond(CreatedAt) < NowTimeStampInt)
     || #{<<"data">> := EachData} <- LteResponseDecodeds,
        #{<<"created_at">> := CreatedAt} <- EachData
    ],
    [
        ?assert(time_string_to_epoch_millisecond(ConnectedAt) < NowTimeStampInt)
     || #{<<"data">> := EachData} <- LteResponseDecodeds,
        #{<<"connected_at">> := ConnectedAt} <- EachData
    ],
    [
        ?assertEqual(EachData, [])
     || #{<<"data">> := EachData} <- GteResponseDecodeds
    ],

    %% testcase cleanup, stop client1 and client2
    ok = emqtt:stop(C1),
    ok = emqtt:stop(C2).

t_query_multiple_clients(Config) ->
    ClientIdsUsers = [
        {<<"multi_client1">>, <<"multi_user1">>},
        {<<"multi_client1-1">>, <<"multi_user1">>},
        {<<"multi_client2">>, <<"multi_user2">>},
        {<<"multi_client2-1">>, <<"multi_user2">>},
        {<<"multi_client3">>, <<"multi_user3">>},
        {<<"multi_client3-1">>, <<"multi_user3">>},
        {<<"multi_client4">>, <<"multi_user4">>},
        {<<"multi_client4-1">>, <<"multi_user4">>}
    ],
    _Clients = lists:map(
        fun({ClientId, Username}) ->
            {ok, C} = emqtt:start_link(#{clientid => ClientId, username => Username}),
            {ok, _} = emqtt:connect(C),
            C
        end,
        ClientIdsUsers
    ),
    timer:sleep(100),

    Auth = ?config(api_auth_header, Config),

    %% Not found clients/users
    ?assertEqual([], get_clients(Auth, "clientid=no_such_client")),
    ?assertEqual([], get_clients(Auth, "clientid=no_such_client&clientid=no_such_client1")),
    %% Duplicates must cause no issues
    ?assertEqual([], get_clients(Auth, "clientid=no_such_client&clientid=no_such_client")),
    ?assertEqual([], get_clients(Auth, "username=no_such_user&clientid=no_such_user1")),
    ?assertEqual([], get_clients(Auth, "username=no_such_user&clientid=no_such_user")),
    ?assertEqual(
        [],
        get_clients(
            Auth,
            "clientid=no_such_client&clientid=no_such_client"
            "username=no_such_user&clientid=no_such_user1"
        )
    ),

    %% Requested ClientId / username values relate to different clients
    ?assertEqual([], get_clients(Auth, "clientid=multi_client1&username=multi_user2")),
    ?assertEqual(
        [],
        get_clients(
            Auth,
            "clientid=multi_client1&clientid=multi_client1-1"
            "&username=multi_user2&username=multi_user3"
        )
    ),
    ?assertEqual([<<"multi_client1">>], get_clients(Auth, "clientid=multi_client1")),
    %% Duplicates must cause no issues
    ?assertEqual(
        [<<"multi_client1">>], get_clients(Auth, "clientid=multi_client1&clientid=multi_client1")
    ),
    ?assertEqual(
        [<<"multi_client1">>], get_clients(Auth, "clientid=multi_client1&username=multi_user1")
    ),
    ?assertEqual(
        lists:sort([<<"multi_client1">>, <<"multi_client1-1">>]),
        lists:sort(get_clients(Auth, "username=multi_user1"))
    ),
    ?assertEqual(
        lists:sort([<<"multi_client1">>, <<"multi_client1-1">>]),
        lists:sort(get_clients(Auth, "clientid=multi_client1&clientid=multi_client1-1"))
    ),
    ?assertEqual(
        lists:sort([<<"multi_client1">>, <<"multi_client1-1">>]),
        lists:sort(
            get_clients(
                Auth,
                "clientid=multi_client1&clientid=multi_client1-1"
                "&username=multi_user1"
            )
        )
    ),
    ?assertEqual(
        lists:sort([<<"multi_client1">>, <<"multi_client1-1">>]),
        lists:sort(
            get_clients(
                Auth,
                "clientid=no-such-client&clientid=multi_client1&clientid=multi_client1-1"
                "&username=multi_user1"
            )
        )
    ),
    ?assertEqual(
        lists:sort([<<"multi_client1">>, <<"multi_client1-1">>]),
        lists:sort(
            get_clients(
                Auth,
                "clientid=no-such-client&clientid=multi_client1&clientid=multi_client1-1"
                "&username=multi_user1&username=no-such-user"
            )
        )
    ),

    AllQsFun = fun(QsKey, Pos) ->
        QsParts = [
            QsKey ++ "=" ++ binary_to_list(element(Pos, ClientUser))
         || ClientUser <- ClientIdsUsers
        ],
        lists:flatten(lists:join("&", QsParts))
    end,
    AllClientsQs = AllQsFun("clientid", 1),
    AllUsersQs = AllQsFun("username", 2),
    AllClientIds = lists:sort([C || {C, _U} <- ClientIdsUsers]),

    ?assertEqual(AllClientIds, lists:sort(get_clients(Auth, AllClientsQs))),
    ?assertEqual(AllClientIds, lists:sort(get_clients(Auth, AllUsersQs))),
    ?assertEqual(AllClientIds, lists:sort(get_clients(Auth, AllClientsQs ++ "&" ++ AllUsersQs))),

    %% Test with other filter params
    NodeQs = "&node=" ++ atom_to_list(node()),
    NoNodeQs = "&node=nonode@nohost",
    ?assertEqual(
        AllClientIds, lists:sort(get_clients(Auth, AllClientsQs ++ "&" ++ AllUsersQs ++ NodeQs))
    ),
    ?assertMatch(
        {error, _}, get_clients_expect_error(Auth, AllClientsQs ++ "&" ++ AllUsersQs ++ NoNodeQs)
    ),

    %% fuzzy search (like_{key}) must be ignored if accurate filter ({key}) is present
    ?assertEqual(
        AllClientIds,
        lists:sort(get_clients(Auth, AllClientsQs ++ "&" ++ AllUsersQs ++ "&like_clientid=multi"))
    ),
    ?assertEqual(
        AllClientIds,
        lists:sort(get_clients(Auth, AllClientsQs ++ "&" ++ AllUsersQs ++ "&like_username=multi"))
    ),
    ?assertEqual(
        AllClientIds,
        lists:sort(
            get_clients(Auth, AllClientsQs ++ "&" ++ AllUsersQs ++ "&like_clientid=does-not-matter")
        )
    ),
    ?assertEqual(
        AllClientIds,
        lists:sort(
            get_clients(Auth, AllClientsQs ++ "&" ++ AllUsersQs ++ "&like_username=does-not-matter")
        )
    ),

    %% Combining multiple clientids with like_username and vice versa must narrow down search results
    ?assertEqual(
        lists:sort([<<"multi_client1">>, <<"multi_client1-1">>]),
        lists:sort(get_clients(Auth, AllClientsQs ++ "&like_username=user1"))
    ),
    ?assertEqual(
        lists:sort([<<"multi_client1">>, <<"multi_client1-1">>]),
        lists:sort(get_clients(Auth, AllUsersQs ++ "&like_clientid=client1"))
    ),
    ?assertEqual([], get_clients(Auth, AllClientsQs ++ "&like_username=nouser")),
    ?assertEqual([], get_clients(Auth, AllUsersQs ++ "&like_clientid=nouser")).

t_query_multiple_clients_urlencode(Config) ->
    ClientIdsUsers = [
        {<<"multi_client=a?">>, <<"multi_user=a?">>},
        {<<"mutli_client=b?">>, <<"multi_user=b?">>}
    ],
    _Clients = lists:map(
        fun({ClientId, Username}) ->
            {ok, C} = emqtt:start_link(#{clientid => ClientId, username => Username}),
            {ok, _} = emqtt:connect(C),
            C
        end,
        ClientIdsUsers
    ),
    timer:sleep(100),

    Auth = ?config(api_auth_header, Config),
    ClientsQs = uri_string:compose_query([{<<"clientid">>, C} || {C, _} <- ClientIdsUsers]),
    UsersQs = uri_string:compose_query([{<<"username">>, U} || {_, U} <- ClientIdsUsers]),
    ExpectedClients = lists:sort([C || {C, _} <- ClientIdsUsers]),
    ?assertEqual(ExpectedClients, lists:sort(get_clients(Auth, ClientsQs))),
    ?assertEqual(ExpectedClients, lists:sort(get_clients(Auth, UsersQs))).

-doc """
Tests that `GET /clients?conn_state=...` filters clients by connection state (#15682).
""".
t_query_clients_conn_state(Config) ->
    ConnectedId = ?CLIENTID(<<"connected">>),
    DisconnectedId = ?CLIENTID(<<"disconnected">>),
    C1 = connect_client(#{port => 1883, clientid => ConnectedId, expiry => 120}),
    C2 = connect_client(#{port => 1883, clientid => DisconnectedId, expiry => 120}),
    ok = emqtt:disconnect(C2),
    Auth = ?config(api_auth_header, Config),
    %% Wait until the disconnected client is listed as disconnected.
    ?retry(
        100,
        20,
        ?assertMatch(
            {ok,
                {?HTTP200, _, #{
                    <<"data">> := [_, _],
                    <<"meta">> := #{<<"count">> := 2}
                }}},
            list_request(Config)
        )
    ),
    ?assertEqual([ConnectedId], get_clients(Auth, "conn_state=connected")),
    ?assertEqual([DisconnectedId], get_clients(Auth, "conn_state=disconnected")),
    %% The count metadata must reflect the filter.
    ?assertMatch(
        {ok, {?HTTP200, _, #{<<"meta">> := #{<<"count">> := 1}}}},
        list_request("conn_state=connected", Config)
    ),
    ok = disconnect_and_destroy_session(C1),
    DisconnectedPath = emqx_mgmt_api_test_util:api_path(["clients", DisconnectedId]),
    {ok, {?HTTP204, _, _}} = request(delete, DisconnectedPath, [], Config),
    ok.

-doc """
Tests that `GET /clients` filters clients by `clean_start`, `proto_ver` and
`ip_address`.  Regression coverage for the query-string parsing path shared
with `conn_state` (#15682).
""".
t_query_clients_more_filters(Config) ->
    V5Id = ?CLIENTID(<<"v5">>),
    V4Id = ?CLIENTID(<<"v4">>),
    C1 = connect_client(#{port => 1883, clientid => V5Id, clean_start => true}),
    {ok, C2} = emqtt:start_link(#{clientid => V4Id, proto_ver => v4, clean_start => false}),
    {ok, _} = emqtt:connect(C2),
    Auth = ?config(api_auth_header, Config),
    ?retry(
        100,
        20,
        ?assertMatch(
            {ok, {?HTTP200, _, #{<<"meta">> := #{<<"count">> := 2}}}},
            list_request(Config)
        )
    ),
    ?assertEqual([V5Id], get_clients(Auth, "clean_start=true")),
    ?assertEqual([V4Id], get_clients(Auth, "clean_start=false")),
    ?assertEqual([V5Id], get_clients(Auth, "proto_ver=5")),
    ?assertEqual([V4Id], get_clients(Auth, "proto_ver=4")),
    ?assertEqual(
        lists:sort([V5Id, V4Id]),
        lists:sort(get_clients(Auth, "ip_address=127.0.0.1"))
    ),
    ?assertEqual([], get_clients(Auth, "ip_address=1.2.3.4")),
    ok = disconnect_and_destroy_session(C1),
    ok = emqtt:disconnect(C2),
    V4Path = emqx_mgmt_api_test_util:api_path(["clients", V4Id]),
    {ok, {?HTTP204, _, _}} = request(delete, V4Path, [], Config),
    ok.

t_query_clients_with_fields(Config) ->
    TCBin = atom_to_binary(?FUNCTION_NAME),
    ClientId = <<TCBin/binary, "_client">>,
    Username = <<TCBin/binary, "_user">>,
    {ok, C} = emqtt:start_link(#{clientid => ClientId, username => Username}),
    {ok, _} = emqtt:connect(C),
    timer:sleep(100),

    Auth = ?config(api_auth_header, Config),
    ?assertEqual([#{<<"clientid">> => ClientId}], get_clients_all_fields(Auth, "fields=clientid")),
    ?assertMatch(
        {ok,
            {?HTTP200, _, #{
                <<"data">> := [#{<<"client_attrs">> := #{}}]
            }}},
        list_request(#{fields => client_attrs}, Config)
    ),
    ?assertEqual(
        [#{<<"clientid">> => ClientId, <<"username">> => Username}],
        get_clients_all_fields(Auth, "fields=clientid,username")
    ),
    ?assertEqual(
        [
            #{
                <<"clientid">> => ClientId,
                <<"total_payload_bytes">> => 0
            }
        ],
        get_clients_all_fields(Auth, "fields=clientid,total_payload_bytes")
    ),

    AllFields = get_clients_all_fields(Auth, "fields=all"),
    DefaultFields = get_clients_all_fields(Auth, ""),

    %% The process stats are read from the process on each request.
    ?assertEqual(without_process_stats(AllFields), without_process_stats(DefaultFields)),
    ?assertMatch(
        [#{<<"clientid">> := ClientId, <<"username">> := Username}],
        AllFields
    ),
    ?assert(map_size(hd(AllFields)) > 2),
    ?assertMatch({error, _}, get_clients_expect_error(Auth, "fields=bad_field_name")),
    ?assertMatch({error, _}, get_clients_expect_error(Auth, "fields=all,bad_field_name")),
    ?assertMatch({error, _}, get_clients_expect_error(Auth, "fields=all,username,clientid")).

-doc """
Tests that an exact-clientid query (the direct-lookup fast path) renders
clients identically to `GET /clients/:clientid`, dedupes repeated IDs,
skips unknown IDs, returns rows in requested-ID order, computes the
single-page meta, applies the `fields` projection, and that combining
exact IDs with another filter still narrows the result (generic path).
""".
t_list_clients_exact_lookup(Config) ->
    ClientId1 = ?CLIENTID(<<"1">>),
    ClientId2 = ?CLIENTID(<<"2">>),
    Username1 = <<(atom_to_binary(?FUNCTION_NAME))/binary, "_user1">>,
    {ok, C1} = emqtt:start_link(#{clientid => ClientId1, username => Username1}),
    {ok, _} = emqtt:connect(C1),
    {ok, C2} = emqtt:start_link(#{clientid => ClientId2}),
    {ok, _} = emqtt:connect(C2),
    timer:sleep(100),

    %% Same rendering as the single-client endpoint (modulo runtime counters).
    {ok, {?HTTP200, _, SingleBody}} = get_client_request(ClientId1, Config),
    {ok, {?HTTP200, _, #{<<"data">> := [ListedBody], <<"meta">> := Meta1}}} =
        list_request(#{clientid => ClientId1}, Config),
    Volatile = [
        <<"heap_size">>,
        <<"mailbox_len">>,
        <<"recv_cnt">>,
        <<"recv_oct">>,
        <<"recv_pkt">>,
        <<"reductions">>,
        <<"send_cnt">>,
        <<"send_oct">>,
        <<"send_pkt">>
    ],
    ?assertEqual(lists:sort(maps:keys(SingleBody)), lists:sort(maps:keys(ListedBody))),
    ?assertEqual(maps:without(Volatile, SingleBody), maps:without(Volatile, ListedBody)),
    ?assertMatch(#{<<"count">> := 1, <<"hasnext">> := false}, Meta1),

    %% Duplicate and unknown IDs: deduped, unknowns skipped.
    Qs = [
        {<<"clientid">>, ClientId1},
        {<<"clientid">>, ClientId1},
        {<<"clientid">>, ClientId2},
        {<<"clientid">>, <<"no_such_client">>}
    ],
    {ok, {?HTTP200, _, #{<<"data">> := Rows, <<"meta">> := Meta2}}} = list_request(Qs, Config),
    ?assertEqual(
        lists:sort([ClientId1, ClientId2]),
        lists:sort([Id || #{<<"clientid">> := Id} <- Rows])
    ),
    ?assertMatch(#{<<"count">> := 2, <<"hasnext">> := false}, Meta2),

    %% Rows are returned in requested-ID order (first occurrence wins).
    {ok, {?HTTP200, _, #{<<"data">> := OrderedRows}}} =
        list_request([{<<"clientid">>, ClientId2}, {<<"clientid">>, ClientId1}], Config),
    ?assertEqual([ClientId2, ClientId1], [Id || #{<<"clientid">> := Id} <- OrderedRows]),

    %% Only unknown IDs: empty page.
    ?assertMatch(
        {ok, {?HTTP200, _, #{<<"data">> := [], <<"meta">> := #{<<"count">> := 0}}}},
        list_request(#{clientid => <<"no_such_client">>}, Config)
    ),

    %% Exact IDs combined with another filter must keep narrowing (generic path).
    QsWithUsername = [
        {<<"clientid">>, ClientId1},
        {<<"clientid">>, ClientId2},
        {<<"username">>, Username1}
    ],
    {ok, {?HTTP200, _, #{<<"data">> := NarrowedRows}}} = list_request(QsWithUsername, Config),
    ?assertEqual([ClientId1], [Id || #{<<"clientid">> := Id} <- NarrowedRows]),

    %% `fields` projection applies on the fast path.
    QsWithFields = [
        {<<"clientid">>, ClientId1},
        {<<"fields">>, <<"clientid,username">>}
    ],
    ?assertMatch(
        {ok,
            {?HTTP200, _, #{
                <<"data">> := [#{<<"clientid">> := ClientId1, <<"username">> := Username1}]
            }}},
        list_request(QsWithFields, Config)
    ),
    {ok, {?HTTP200, _, #{<<"data">> := [ProjectedRow]}}} = list_request(QsWithFields, Config),
    ?assertEqual(2, map_size(ProjectedRow)),

    ok = emqtt:disconnect(C1),
    ok = emqtt:disconnect(C2).

-doc """
Tests page/limit slicing on the exact-clientid direct-lookup fast path:
more IDs than `limit` produce correct `count`, `hasnext` and disjoint pages
covering all clients.
""".
t_list_clients_exact_lookup_pagination(Config) ->
    ClientIds = [?CLIENTID(<<"1">>), ?CLIENTID(<<"2">>), ?CLIENTID(<<"3">>)],
    Clients = lists:map(
        fun(ClientId) ->
            {ok, C} = emqtt:start_link(#{clientid => ClientId}),
            {ok, _} = emqtt:connect(C),
            C
        end,
        ClientIds
    ),
    timer:sleep(100),
    IdParams = [{<<"clientid">>, Id} || Id <- ClientIds],
    Page1Qs = IdParams ++ [{<<"page">>, <<"1">>}, {<<"limit">>, <<"2">>}],
    {ok, {?HTTP200, _, #{<<"data">> := Page1, <<"meta">> := Meta1}}} = list_request(
        Page1Qs, Config
    ),
    ?assertMatch(
        #{<<"count">> := 3, <<"hasnext">> := true, <<"page">> := 1, <<"limit">> := 2}, Meta1
    ),
    ?assertEqual(2, length(Page1)),
    Page2Qs = IdParams ++ [{<<"page">>, <<"2">>}, {<<"limit">>, <<"2">>}],
    {ok, {?HTTP200, _, #{<<"data">> := Page2, <<"meta">> := Meta2}}} = list_request(
        Page2Qs, Config
    ),
    ?assertMatch(#{<<"count">> := 3, <<"hasnext">> := false}, Meta2),
    ?assertEqual(1, length(Page2)),
    ?assertEqual(
        lists:sort(ClientIds),
        lists:sort([Id || #{<<"clientid">> := Id} <- Page1 ++ Page2])
    ),
    %% Page past the end: empty.
    Page3Qs = IdParams ++ [{<<"page">>, <<"3">>}, {<<"limit">>, <<"2">>}],
    ?assertMatch(
        {ok, {?HTTP200, _, #{<<"data">> := [], <<"meta">> := #{<<"hasnext">> := false}}}},
        list_request(Page3Qs, Config)
    ),
    lists:foreach(fun emqtt:disconnect/1, Clients).

-doc """
`GET /clients/:clientid` for idle TCP and WebSocket clients returns the fields
that the stats of the connection process produce, with the values of the stats
array of the channel info row.
""".
t_idle_client_stats(Config) ->
    lists:foreach(
        fun({ClientId, Connect, Opts}) ->
            {ok, C} = emqtt:start_link([{clientid, ClientId} | Opts]),
            {ok, _} = Connect(C),
            try
                assert_idle_client_stats(node(), ClientId, Config)
            after
                ok = emqtt:disconnect(C)
            end
        end,
        [
            {<<"idle-tcp">>, fun emqtt:connect/1, []},
            {<<"idle-ws">>, fun emqtt:ws_connect/1, [{port, 8083}]}
        ]
    ).

%% The REST response has the fields that the formatter produces from the stats
%% of the connection process, with the values of the stats array of the row.
assert_idle_client_stats(Node, ClientId, Config) ->
    [ChanPid] = erpc:call(Node, emqx_cm, lookup_channels, [local, ClientId]),
    Chan = {ClientId, ChanPid},
    [{Chan, Info, StatsRef}] = erpc:call(Node, ets, lookup, [emqx_channel_info, Chan]),
    ?assert(is_reference(StatsRef)),
    #{conninfo := #{conn_mod := ConnMod}} = Info,
    FromProcess = erpc:call(Node, ConnMod, stats, [ChanPid]),
    FromTable =
        erpc:call(Node, emqx_chan_stats, to_list, [StatsRef]) ++
            erpc:call(Node, emqx_utils, proc_stats, [ChanPid]),
    ?assertEqual(
        lists:sort(proplists:get_keys(FromProcess)),
        lists:sort(proplists:get_keys(FromTable)),
        ConnMod
    ),
    Expected = emqx_utils_maps:binary_key_map(
        erpc:call(Node, emqx_mgmt_api_clients, format_channel_info, [Node, {Chan, Info, FromTable}])
    ),
    {ok, {?HTTP200, _, Client}} = get_client_request(ClientId, Config),
    ?assertEqual(lists:sort(maps:keys(Expected)), lists:sort(maps:keys(Client)), ConnMod),
    %% The counters of an idle client do not change between the reads.
    lists:foreach(
        fun(K) ->
            KBin = atom_to_binary(K),
            ?assertEqual(proplists:get_value(K, FromTable), maps:get(KBin, Client), {ConnMod, K})
        end,
        [recv_pkt, send_pkt, recv_msg, send_msg, subscriptions_cnt, mqueue_len, inflight_cnt]
    ).

-doc """
`emqx_mgmt_api:do_query/2`, which other nodes call, returns the rows of the
channel info table with the stats proplist in place of the stats array
reference, which is only valid on the node of the channel.
""".
t_query_rows_materialize_stats(_Config) ->
    ClientId = <<"query-rows-stats">>,
    {ok, C} = emqtt:start_link([{clientid, ClientId}, {proto_ver, v5}]),
    {ok, _} = emqtt:connect(C),
    try
        [ChanPid] = emqx_cm:lookup_channels(ClientId),
        StatsRef = ets:lookup_element(emqx_channel_info, {ClientId, ChanPid}, 3),
        ?assert(is_reference(StatsRef)),
        QueryState = #{
            table => emqx_channel_info,
            match_spec => [{{{ClientId, '_'}, '_', '_'}, [], ['$_']}],
            limit => 10,
            complete => false,
            fuzzy_fun => undefined
        },
        {[{_Chan, #{session := #{durable := false}}, Stats}], _} =
            emqx_mgmt_api:do_query(node(), QueryState),
        %% The process stats come last and move between two reads.
        ArrayStats = emqx_chan_stats:to_list(StatsRef),
        ?assertEqual(ArrayStats, lists:sublist(Stats, length(ArrayStats))),
        ?assertMatch(#{recv_pkt := 1, reductions := R} when is_integer(R), maps:from_list(Stats))
    after
        ok = emqtt:disconnect(C)
    end.

-doc """
`GET /clients/:clientid` shows the traffic of a client as it happens: the
packet and message counters are read from the stats array of the connection,
and the subscription count is written when the SUBACK goes out, not on the
next stats timer.
""".
t_client_stats_after_traffic(Config) ->
    ClientId = <<"stats-after-traffic">>,
    Topic = <<"stats/after/traffic">>,
    {ok, C} = emqtt:start_link([{clientid, ClientId}, {proto_ver, v5}]),
    {ok, _} = emqtt:connect(C),
    try
        {ok, _, [1]} = emqtt:subscribe(C, Topic, qos1),
        lists:foreach(
            fun(N) ->
                {ok, _} = emqtt:publish(C, Topic, integer_to_binary(N), qos1),
                ?assertReceive({publish, #{topic := Topic}})
            end,
            lists:seq(1, 3)
        ),
        {ok, {?HTTP200, _, Client}} = get_client_request(ClientId, Config),
        ?assertMatch(
            #{
                <<"subscriptions_cnt">> := 1,
                <<"recv_msg">> := 3,
                <<"recv_msg.qos1">> := 3,
                <<"send_msg">> := 3,
                <<"send_msg.qos1">> := 3,
                <<"durable">> := false,
                <<"subscriptions_max">> := <<"infinity">>,
                <<"awaiting_rel_max">> := _
            },
            Client
        ),
        %% CONNECT, SUBSCRIBE, 3 PUBLISH and 3 PUBACK
        ?assert(maps:get(<<"recv_pkt">>, Client) >= 8, Client),
        %% CONNACK, SUBACK, 3 PUBLISH and 3 PUBACK
        ?assert(maps:get(<<"send_pkt">>, Client) >= 8, Client),
        ?assert(maps:get(<<"recv_oct">>, Client) > 0, Client),
        %% Kept for compatibility, with the values of the packet counters.
        ?assertEqual(maps:get(<<"recv_pkt">>, Client), maps:get(<<"recv_cnt">>, Client), Client),
        ?assertEqual(maps:get(<<"send_pkt">>, Client), maps:get(<<"send_cnt">>, Client), Client)
    after
        ok = emqtt:disconnect(C)
    end.

-doc """
A fuzzy search returns the stats of the clients it matches, and builds the
stats only for those: the fuzzy filter reads the info map, so it runs before
the stats arrays and the process stats are read.
""".
t_fuzzy_query_clients_stats(Config) ->
    ClientIds = [<<"fuzzy_stats_a1">>, <<"fuzzy_stats_a2">>, <<"fuzzy_stats_b1">>],
    Clients = lists:map(
        fun(ClientId) ->
            {ok, C} = emqtt:start_link([{clientid, ClientId}]),
            {ok, _} = emqtt:connect(C),
            C
        end,
        ClientIds
    ),
    ok = meck:new(emqx_chan_stats, [passthrough, no_link]),
    try
        {ok, {?HTTP200, _, #{<<"data">> := Found}}} =
            list_request(#{like_clientid => "fuzzy_stats_a"}, Config),
        ?assertEqual(
            [<<"fuzzy_stats_a1">>, <<"fuzzy_stats_a2">>],
            lists:sort([ClientId || #{<<"clientid">> := ClientId} <- Found])
        ),
        lists:foreach(
            fun(Client) ->
                ?assertMatch(
                    #{<<"recv_pkt">> := 1, <<"send_pkt">> := 1, <<"heap_size">> := H} when
                        is_integer(H),
                    Client
                )
            end,
            Found
        ),
        ?assertEqual(2, meck:num_calls(emqx_chan_stats, to_list, '_'))
    after
        meck:unload(emqx_chan_stats),
        lists:foreach(fun(C) -> ok = emqtt:disconnect(C) end, Clients)
    end.

-doc """
`GET /clients` lists the clients of every node with their stats: the node
that holds a row builds the stats proplist from its stats array before the
row goes to the node that serves the request.
""".
t_list_clients_cluster_stats(Config) ->
    [N1, N2] = ?config(nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    Port2 = get_mqtt_port(N2, tcp),
    ClientId1 = <<"cluster-stats-1">>,
    ClientId2 = <<"cluster-stats-2">>,
    C1 = connect_client(#{port => Port1, clientid => ClientId1, clean_start => true}),
    C2 = connect_client(#{port => Port2, clientid => ClientId2, clean_start => true}),
    try
        {ok, _, [1]} = emqtt:subscribe(C1, <<"cluster/stats/1">>, qos1),
        {ok, _, [1, 1]} = emqtt:subscribe(C2, [
            {<<"cluster/stats/2">>, qos1}, {<<"cluster/stats/3">>, qos1}
        ]),
        {ok, {?HTTP200, _, #{<<"data">> := Rows}}} = list_request(Config),
        #{ClientId1 := Row1, ClientId2 := Row2} = maps:from_list([
            {maps:get(<<"clientid">>, Row), Row}
         || Row <- Rows,
            lists:member(maps:get(<<"clientid">>, Row), [ClientId1, ClientId2])
        ]),
        ?assertEqual(lists:sort(maps:keys(Row1)), lists:sort(maps:keys(Row2))),
        ?assertMatch(
            #{<<"subscriptions_cnt">> := 1, <<"recv_pkt">> := 2, <<"durable">> := false},
            Row1
        ),
        ?assertMatch(
            #{<<"subscriptions_cnt">> := 2, <<"recv_pkt">> := 2, <<"durable">> := false},
            Row2
        ),
        ?assertEqual(atom_to_binary(N1), maps:get(<<"node">>, Row1)),
        ?assertEqual(atom_to_binary(N2), maps:get(<<"node">>, Row2)),
        {ok, {?HTTP200, _, Client2}} = get_client_request(ClientId2, Config),
        ?assertEqual(without_process_stats(Row2), without_process_stats(Client2))
    after
        ok = emqtt:disconnect(C1),
        ok = emqtt:disconnect(C2)
    end.

t_format_old_style_client_stats_defaults_total_payload_bytes(_) ->
    ClientId = <<"old-style-client-stats">>,
    ChanInfo = old_style_chan_info(ClientId, _Stats = [{mqueue_len, 0}]),
    ?assertEqual(
        #{clientid => ClientId, total_payload_bytes => 0},
        emqx_mgmt_api_clients:format_channel_info(
            node(),
            ChanInfo,
            #{fields => [clientid, total_payload_bytes]}
        )
    ),
    ?assertMatch(
        #{clientid := ClientId, total_payload_bytes := 0},
        emqx_mgmt_api_clients:format_channel_info(node(), ChanInfo, #{fields => all})
    ).

old_style_chan_info(ClientId, Stats) ->
    ClientInfo = #{
        clientid => ClientId,
        username => undefined,
        conn_state => connected,
        conninfo => #{
            clientid => ClientId,
            username => undefined,
            peername => {{127, 0, 0, 1}, 1883},
            expiry_interval => 0
        }
    },
    {{ClientId, self()}, ClientInfo, Stats}.

get_clients_all_fields(Auth, Qs) ->
    get_clients(Auth, Qs, false, false).

get_clients_expect_error(Auth, Qs) ->
    get_clients(Auth, Qs, true, true).

get_clients(Auth, Qs) ->
    get_clients(Auth, Qs, false, true).

get_clients(Auth, Qs, ExpectError, ClientIdOnly) ->
    ClientsPath = emqx_mgmt_api_test_util:api_path(["clients"]),
    Resp = emqx_mgmt_api_test_util:request_api(get, ClientsPath, Qs, Auth),
    case ExpectError of
        false ->
            ct:pal("get clients response:\n  ~p", [Resp]),
            {ok, Body} = Resp,
            #{<<"data">> := Clients} = emqx_utils_json:decode(Body),
            case ClientIdOnly of
                true -> [ClientId || #{<<"clientid">> := ClientId} <- Clients];
                false -> Clients
            end;
        true ->
            Resp
    end.

t_keepalive(Config) ->
    Username = "user_keepalive",
    ClientId = <<"client_keepalive">>,
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId, "keepalive"]),
    Body = #{interval => 11},
    ?assertMatch(
        {error, {?HTTP404, _, _}},
        request(put, Path, Body, Config)
    ),
    %% 65535 is the max value of keepalive
    MaxKeepalive = 65535,
    InitKeepalive = round(MaxKeepalive / 1.5 + 1),
    {ok, C1} = emqtt:start_link(#{
        username => Username, clientid => ClientId, keepalive => InitKeepalive
    }),
    {ok, _} = emqtt:connect(C1),
    %% will reset to max keepalive if keepalive > max keepalive
    ?assertMatch(
        #{conninfo := #{keepalive := InitKeepalive}},
        emqx_cm:get_chan_info(ClientId)
    ),
    ?assertMatch(
        #{max_idle_millisecond := 65536500},
        emqx_cth_broker:connection_info({channel, keepalive}, ClientId)
    ),

    ?retry(200, 10, begin
        ?assertMatch(
            {ok, {?HTTP200, _, #{<<"keepalive">> := 11}}},
            request(put, Path, Body, Config)
        )
    end),
    ?retry(200, 10, begin
        ?assertMatch(
            #{keepalive := 11},
            emqx_cth_broker:connection_info({channel, conninfo}, ClientId)
        )
    end),
    %% Disable keepalive
    ?retry(200, 10, begin
        ?assertMatch(
            {ok, {?HTTP200, _, #{<<"keepalive">> := 0}}},
            request(put, Path, #{interval => 0}, Config)
        )
    end),
    ?retry(200, 10, begin
        ?assertMatch(
            #{keepalive := 0},
            emqx_cth_broker:connection_info({channel, conninfo}, ClientId)
        )
    end),
    %% Maximal keepalive
    ?assertMatch(
        {error, {?HTTP400, _, #{<<"code">> := <<"BAD_REQUEST">>}}},
        request(put, Path, #{interval => 65536}, Config)
    ),
    ok = emqtt:disconnect(C1).

t_client_id_not_found(Config) ->
    Body = #{
        <<"code">> => <<"CLIENTID_NOT_FOUND">>,
        <<"message">> => <<"Client ID not found">>
    },

    PathFun = fun(Suffix) ->
        emqx_mgmt_api_test_util:api_path(["clients", "no_existed_clientid"] ++ Suffix)
    end,
    ReqFun = fun(Method, Path) ->
        request(Method, Path, [], [], Config)
    end,
    PostFun = fun(Method, Path, Data) ->
        request(Method, Path, Data, [], Config)
    end,

    %% Client lookup
    ?assertMatch({error, {?HTTP404, _, Body}}, ReqFun(get, PathFun([]))),
    %% Client kickout
    ?assertMatch({error, {?HTTP404, _, Body}}, ReqFun(delete, PathFun([]))),
    %% Client Subscription list
    ?assertMatch({error, {?HTTP404, _, Body}}, ReqFun(get, PathFun(["subscriptions"]))),
    %% AuthZ Cache lookup
    ?assertMatch({error, {?HTTP404, _, Body}}, ReqFun(get, PathFun(["authorization", "cache"]))),
    %% AuthZ Cache clean
    ?assertMatch(
        {error, {?HTTP404, _, Body}},
        ReqFun(delete, PathFun(["authorization", "cache"]))
    ),
    %% Client Subscribe
    SubBody = #{topic => <<"testtopic">>, qos => 1, nl => 1, rh => 1},
    ?assertMatch({error, {?HTTP404, _, Body}}, PostFun(post, PathFun(["subscribe"]), SubBody)),
    ?assertMatch(
        {error, {?HTTP404, _, Body}}, PostFun(post, PathFun(["subscribe", "bulk"]), [SubBody])
    ),
    %% Client Unsubscribe
    UnsubBody = #{topic => <<"testtopic">>},
    ?assertMatch(
        {error, {?HTTP404, _, Body}},
        PostFun(post, PathFun(["unsubscribe"]), UnsubBody)
    ),
    ?assertMatch(
        {error, {?HTTP404, _, Body}},
        PostFun(post, PathFun(["unsubscribe", "bulk"]), [UnsubBody])
    ),
    %% Mqueue messages
    ?assertMatch({error, {?HTTP404, _, Body}}, ReqFun(get, PathFun(["mqueue_messages"]))),
    %% Inflight messages
    ?assertMatch({error, {?HTTP404, _, Body}}, ReqFun(get, PathFun(["inflight_messages"]))).

t_sessions_count(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Topic = <<"t/test_sessions_count">>,
    Conf0 = emqx_config:get([broker]),
    Conf1 = hocon_maps:deep_merge(Conf0, #{session_history_retain => 5}),
    %% from 1 seconds ago, which is for sure less than histry retain duration
    %% hence force a call to the gen_server emqx_cm_registry_keeper
    Since = erlang:system_time(seconds) - 1,
    ok = emqx_config:put(#{broker => Conf1}),
    {ok, Client} = emqtt:start_link([
        {proto_ver, v5},
        {clientid, ClientId},
        {clean_start, true}
    ]),
    {ok, _} = emqtt:connect(Client),
    {ok, _, _} = emqtt:subscribe(Client, Topic, 1),
    Path = emqx_mgmt_api_test_util:api_path(["sessions_count"]),
    ?assertMatch(
        {ok, {?HTTP200, _, 1}},
        request(get, Path, [], "since=" ++ integer_to_list(Since), Config)
    ),
    ok = emqtt:disconnect(Client),
    %% simulate the situation in which the process is not running
    ok = supervisor:terminate_child(emqx_cm_sup, emqx_cm_registry_keeper),
    ?assertMatch(
        {error, {?HTTP400, _, _}},
        request(get, Path, [], "since=" ++ integer_to_list(Since), Config)
    ),
    %% restore default value
    ok = emqx_config:put(#{broker => Conf0}),
    ok = emqx_cm_registry_keeper:purge(),
    ok.

t_mqueue_messages(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Topic = <<"t/test_mqueue_msgs">>,
    Count = emqx_mgmt:default_row_limit(),
    ok = client_with_mqueue(ClientId, Topic, Count),
    assert_total_payload_bytes(ClientId, payloads_bytes(Count), Config),
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId, "mqueue_messages"]),
    ?assert(Count =< emqx:get_config([mqtt, max_mqueue_len])),

    AuthHeader = ?config(api_auth_header, Config),
    PayloadEncoding = ?config(payload_encoding, Config),
    test_messages(Path, Topic, Count, AuthHeader, PayloadEncoding, _IsMqueue = true),

    ?assertMatch(
        {error, {?HTTP400, _, #{<<"code">> := <<"INVALID_PARAMETER">>}}},
        request(get, Path, [], "limit=10&position=not-valid", Config)
    ),
    ?assertMatch(
        {error, {?HTTP400, _, #{<<"code">> := <<"BAD_REQUEST">>}}},
        request(get, Path, [], "limit=-5&position=not-valid", Config)
    ).

-doc "The inflight message cursor round-trips through JSON and rejects other formats.".
t_message_cursor_codec(_) ->
    Values = [
        42,
        {1700000000000000, 65535},
        {0, 0}
    ],
    lists:foreach(
        fun(Value) ->
            Encoded = emqx_mgmt_api_clients:encode_pos(Value),
            ?assertEqual(nomatch, binary:match(Encoded, [<<"+">>, <<"/">>, <<"=">>])),
            ?assertEqual(Value, emqx_mgmt_api_clients:decode_pos(inflight_msgs, Encoded))
        end,
        Values
    ),
    ?assertEqual(
        1700000000000000123,
        emqx_mgmt_api_clients:decode_pos(inflight_msgs, <<"1700000000000000123">>)
    ),
    ?assertError(
        badarg, emqx_mgmt_api_clients:decode_pos(inflight_msgs, <<"1700000000000000_42">>)
    ),
    %% A JSON cursor with other fields or value types:
    lists:foreach(
        fun(Json) ->
            ?assertError(
                badarg,
                emqx_mgmt_api_clients:decode_pos(inflight_msgs, emqx_utils_cursor:encode_json(Json))
            )
        end,
        [#{<<"t">> => 1}, #{<<"t">> => <<"1">>, <<"p">> => 1}, #{<<"unknown">> => 1}]
    ),
    %% A cursor in the Erlang term format:
    TermCursor = cow_base64url:encode(term_to_binary({1700000000000000, 1}), #{padding => false}),
    ?assertError(_, emqx_mgmt_api_clients:decode_pos(inflight_msgs, TermCursor)),
    ?assertError(_, emqx_mgmt_api_clients:decode_pos(inflight_msgs, <<"!">>)).

t_inflight_messages(Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Topic = <<"t/test_inflight_msgs">>,
    PubCount = emqx_mgmt:default_row_limit(),
    {ok, Client} = client_with_inflight(ClientId, Topic, PubCount),
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId, "inflight_messages"]),
    InflightLimit = emqx:get_config([mqtt, max_inflight]),

    AuthHeader = ?config(api_auth_header, Config),
    PayloadEncoding = ?config(payload_encoding, Config),
    test_messages(Path, Topic, InflightLimit, AuthHeader, PayloadEncoding, _IsMqueue = false),

    ?assertMatch(
        {error, {?HTTP400, _, #{<<"code">> := <<"INVALID_PARAMETER">>}}},
        request(get, Path, [], "limit=10&position=not-int", Config)
    ),
    ?assertMatch(
        {error, {?HTTP400, _, #{<<"code">> := <<"BAD_REQUEST">>}}},
        request(get, Path, [], "limit=-5&position=invalid-int", Config)
    ),
    %% Packet identifier out of range:
    InvalidCursor = emqx_mgmt_api_clients:encode_pos({1, 70000}),
    ?assertMatch(
        {ok, {?HTTP200, _, #{<<"data">> := []}}},
        request(get, Path, [], "limit=10&position=" ++ binary_to_list(InvalidCursor), Config)
    ),
    %% Invalid pagination cursor must not terminate the MQTT client.
    ?assert(is_process_alive(Client)),
    emqtt:stop(Client).

-doc "Cursor-aware API formats legacy channel replies and preserves integer continuation positions.".
t_inflight_messages_legacy_reply(_) ->
    Ts = 1700000000000000123,
    Msg0 = emqx_message:make(clientid, ?QOS_1, <<"t">>, <<"payload">>),
    Msg = Msg0#message{extra = #{inflight_insert_ts => Ts}},
    Msg2 = Msg0#message{extra = #{inflight_insert_ts => Ts + 1}},
    ok = meck:new(emqx_mgmt, [passthrough, no_link]),
    try
        ok = meck:expect(emqx_mgmt, list_client_msgs, fun(inflight_msgs, _, Params) ->
            case maps:get(position, Params, none) of
                none ->
                    ?assertEqual(none, maps:get(cursor, Params)),
                    {[Msg, Msg2], #{start => Ts, position => Ts + 1}};
                Ts ->
                    ?assertNot(maps:is_key(cursor, Params)),
                    {[Msg2], #{start => Ts, position => Ts + 1}}
            end
        end),
        Query = #{<<"limit">> => 1, <<"payload">> => plain, <<"max_payload_bytes">> => 100},
        Request = #{bindings => #{clientid => <<"legacy">>}, query_string => Query},
        {200, _, Body} = emqx_mgmt_api_clients:inflight_msgs(get, Request),
        TsBin = integer_to_binary(Ts),
        ?assertMatch(
            #{
                <<"data">> := [#{<<"inserted_at">> := TsBin}],
                <<"meta">> := #{<<"start">> := TsBin, <<"position">> := TsBin}
            },
            emqx_utils_json:decode(Body)
        ),
        {200, _, NextBody} = emqx_mgmt_api_clients:inflight_msgs(get, Request#{
            query_string := Query#{<<"position">> => TsBin}
        }),
        NextTsBin = integer_to_binary(Ts + 1),
        ?assertMatch(
            #{
                <<"data">> := [#{<<"inserted_at">> := NextTsBin}],
                <<"meta">> := #{<<"position">> := <<"end_of_data">>}
            },
            emqx_utils_json:decode(NextBody)
        ),
        {200, _, TruncatedBody} = emqx_mgmt_api_clients:inflight_msgs(get, Request#{
            query_string := Query#{<<"limit">> := 10, <<"max_payload_bytes">> := 7}
        }),
        ?assertMatch(
            #{<<"data">> := [_], <<"meta">> := #{<<"position">> := TsBin}},
            emqx_utils_json:decode(TruncatedBody)
        )
    after
        meck:unload(emqx_mgmt)
    end.

client_with_mqueue(ClientId, Topic, Count) ->
    {ok, Client} = emqtt:start_link([
        {proto_ver, v5},
        {clientid, ClientId},
        {clean_start, true},
        {properties, #{'Session-Expiry-Interval' => 120}}
    ]),
    {ok, _} = emqtt:connect(Client),
    {ok, _, _} = emqtt:subscribe(Client, Topic, 1),
    ct:sleep(300),
    ok = emqtt:disconnect(Client),
    ct:sleep(100),
    publish_msgs(Topic, Count),
    ok.

client_with_inflight(ClientId, Topic, Count) ->
    {ok, Client} = emqtt:start_link([
        {proto_ver, v5},
        {clientid, ClientId},
        {clean_start, true},
        {auto_ack, never}
    ]),
    {ok, _} = emqtt:connect(Client),
    {ok, _, _} = emqtt:subscribe(Client, Topic, 1),
    publish_msgs(Topic, Count),
    {ok, Client}.

publish_msgs(Topic, Count) ->
    lists:foreach(
        fun(Seq) ->
            emqx_broker:publish2(
                emqx_message:make(undefined, ?QOS_1, Topic, integer_to_binary(Seq))
            )
        end,
        lists:seq(1, Count)
    ).

assert_total_payload_bytes(ClientId, ExpectedBytes, Config) ->
    ?retry(100, 20, begin
        ?assertMatch(
            {ok, {?HTTP200, _, #{<<"total_payload_bytes">> := ExpectedBytes}}},
            get_client_request(ClientId, Config)
        ),
        ?assertMatch(
            {ok,
                {?HTTP200, _, #{
                    <<"data">> := [
                        #{
                            <<"clientid">> := ClientId,
                            <<"total_payload_bytes">> := ExpectedBytes
                        }
                    ]
                }}},
            list_request(
                [
                    {"clientid", ClientId},
                    {"fields", "clientid,total_payload_bytes"}
                ],
                Config
            )
        )
    end).

payloads_bytes(Count) ->
    lists:sum([byte_size(integer_to_binary(Seq)) || Seq <- lists:seq(1, Count)]).

test_messages(Path, Topic, Count, AuthHeader, PayloadEncoding, IsMqueue) ->
    Qs0 = io_lib:format("payload=~s&limit=~p", [PayloadEncoding, Count]),

    {Msgs, StartPos} = ?retry(500, 10, begin
        {ok, MsgsResp} = emqx_mgmt_api_test_util:request_api(get, Path, Qs0, AuthHeader),
        #{<<"meta">> := Meta, <<"data">> := Msgs} = emqx_utils_json:decode(MsgsResp),
        #{<<"start">> := StartPos, <<"position">> := Position} = Meta,

        assert_msg_pos(StartPos, hd(Msgs), IsMqueue),
        ?assertEqual(<<"end_of_data">>, Position),
        ?assertEqual(length(Msgs), Count),

        {Msgs, StartPos}
    end),

    lists:foreach(
        fun({Seq, #{<<"payload">> := P} = M}) ->
            ?assertEqual(Seq, binary_to_integer(decode_payload(P, PayloadEncoding))),
            ?assertMatch(
                #{
                    <<"msgid">> := _,
                    <<"topic">> := Topic,
                    <<"qos">> := _,
                    <<"publish_at">> := _,
                    <<"from_clientid">> := _,
                    <<"from_username">> := _,
                    <<"inserted_at">> := _
                },
                M
            ),
            IsMqueue andalso ?assertMatch(#{<<"mqueue_priority">> := _}, M)
        end,
        lists:zip(lists:seq(1, Count), Msgs)
    ),

    %% The first message payload is <<"1">>,
    %% and when it is urlsafe base64 encoded (with no padding), it's <<"MQ">>,
    %% so we cover both cases:
    %% - when total payload size exceeds the limit,
    %% - when the first message payload already exceeds the limit but is still returned in the response.
    %% Use a small page limit so that intermediate requests exercise both source-page
    %% lookahead and max_payload_bytes truncation.
    PayloadPageLimit = 2,
    QsPayloadLimit = io_lib:format("payload=~s&max_payload_bytes=1&limit=~p", [
        PayloadEncoding, PayloadPageLimit
    ]),
    {ok, LimitedMsgsResp} = emqx_mgmt_api_test_util:request_api(
        get, Path, QsPayloadLimit, AuthHeader
    ),
    #{<<"meta">> := #{<<"position">> := TruncatedPos}, <<"data">> := FirstMsgOnly} =
        emqx_utils_json:decode(LimitedMsgsResp),
    ?assertEqual(1, length(FirstMsgOnly)),
    ?assertEqual(
        <<"1">>, decode_payload(maps:get(<<"payload">>, hd(FirstMsgOnly)), PayloadEncoding)
    ),
    %% When `max_payload_bytes` cuts the page short, the position must point at the last
    %% returned message, not at the last message walked before the cut, so that paging
    %% skips no message.
    assert_msg_pos(TruncatedPos, hd(FirstMsgOnly), IsMqueue),
    ?assertNotEqual(<<"end_of_data">>, TruncatedPos),
    %% Page through the remaining messages one message per page.
    lists:foldl(
        fun(Seq, PosIn) ->
            PageQs = io_lib:format(
                "payload=~s&max_payload_bytes=1&limit=~p&position=~s",
                [PayloadEncoding, PayloadPageLimit, PosIn]
            ),
            {ok, PageResp} = emqx_mgmt_api_test_util:request_api(get, Path, PageQs, AuthHeader),
            #{<<"meta">> := #{<<"position">> := PosOut}, <<"data">> := PageMsgs} =
                emqx_utils_json:decode(PageResp),
            ?assertEqual(1, length(PageMsgs)),
            ?assertEqual(
                integer_to_binary(Seq),
                decode_payload(maps:get(<<"payload">>, hd(PageMsgs)), PayloadEncoding)
            ),
            case Seq =:= Count of
                true -> ?assertEqual(<<"end_of_data">>, PosOut);
                false -> assert_msg_pos(PosOut, hd(PageMsgs), IsMqueue)
            end,
            PosOut
        end,
        TruncatedPos,
        lists:seq(2, Count)
    ),

    Limit = 19,
    LastPos = lists:foldl(
        fun(PageSeq, ThisPos) ->
            Qs = io_lib:format("payload=~s&position=~s&limit=~p", [PayloadEncoding, ThisPos, Limit]),
            {ok, MsgsRespPage} = emqx_mgmt_api_test_util:request_api(get, Path, Qs, AuthHeader),
            #{
                <<"meta">> := #{<<"position">> := NextPos, <<"start">> := ThisStart},
                <<"data">> := MsgsPage
            } = emqx_utils_json:decode(MsgsRespPage),

            ?assertNotEqual(<<"end_of_data">>, NextPos),
            assert_msg_pos(NextPos, lists:last(MsgsPage), IsMqueue),
            %% Start position is the same in every response and points to the first msg
            ?assertEqual(StartPos, ThisStart),

            ?assertEqual(length(MsgsPage), Limit),
            ExpFirstPayload = integer_to_binary(PageSeq * Limit - Limit + 1),
            ExpLastPayload = integer_to_binary(PageSeq * Limit),
            ?assertEqual(
                ExpFirstPayload,
                decode_payload(maps:get(<<"payload">>, hd(MsgsPage)), PayloadEncoding)
            ),
            ?assertEqual(
                ExpLastPayload,
                decode_payload(maps:get(<<"payload">>, lists:last(MsgsPage)), PayloadEncoding)
            ),
            NextPos
        end,
        none,
        lists:seq(1, Count div 19)
    ),
    LastPartialPage = Count div 19 + 1,
    LastQs = io_lib:format("payload=~s&position=~s&limit=~p", [PayloadEncoding, LastPos, Limit]),
    {ok, MsgsRespLastP} = emqx_mgmt_api_test_util:request_api(get, Path, LastQs, AuthHeader),
    #{<<"meta">> := #{<<"position">> := <<"end_of_data">>}, <<"data">> := MsgsLastPage} = emqx_utils_json:decode(
        MsgsRespLastP
    ),
    ExpectedLastPageSize = Count rem Limit,
    ?assertEqual(ExpectedLastPageSize, length(MsgsLastPage)),
    ?assert(length(MsgsLastPage) =< Limit),

    ?assertEqual(
        integer_to_binary(LastPartialPage * Limit - Limit + 1),
        decode_payload(maps:get(<<"payload">>, hd(MsgsLastPage)), PayloadEncoding)
    ),
    ?assertEqual(
        integer_to_binary(Count),
        decode_payload(maps:get(<<"payload">>, lists:last(MsgsLastPage)), PayloadEncoding)
    ),
    ?assertEqual(lists:last(Msgs), lists:last(MsgsLastPage)),

    ExceedPos = position_after_msg(lists:last(MsgsLastPage), IsMqueue),
    ExceedQs = io_lib:format("payload=~s&position=~s&limit=~p", [
        PayloadEncoding, ExceedPos, Limit
    ]),
    {ok, MsgsEmptyResp} = emqx_mgmt_api_test_util:request_api(get, Path, ExceedQs, AuthHeader),
    ?assertMatch(
        #{
            <<"data">> := [],
            <<"meta">> := #{<<"position">> := <<"end_of_data">>, <<"start">> := StartPos}
        },
        emqx_utils_json:decode(MsgsEmptyResp)
    ),

    %% Invalid common page params
    ?assertMatch(
        {error, {_, 400, _}},
        emqx_mgmt_api_test_util:request_api(get, Path, "limit=0", AuthHeader)
    ),
    ?assertMatch(
        {error, {_, 400, _}},
        emqx_mgmt_api_test_util:request_api(get, Path, "limit=limit", AuthHeader)
    ),

    %% Invalid max_paylod_bytes param
    ?assertMatch(
        {error, {_, 400, _}},
        emqx_mgmt_api_test_util:request_api(get, Path, "max_payload_bytes=0", AuthHeader)
    ),
    ?assertMatch(
        {error, {_, 400, _}},
        emqx_mgmt_api_test_util:request_api(get, Path, "max_payload_bytes=-1", AuthHeader)
    ),
    ?assertMatch(
        {error, {_, 400, _}},
        emqx_mgmt_api_test_util:request_api(get, Path, "max_payload_bytes=-1MB", AuthHeader)
    ),
    ?assertMatch(
        {error, {_, 400, _}},
        emqx_mgmt_api_test_util:request_api(get, Path, "max_payload_bytes=0MB", AuthHeader)
    ).

assert_msg_pos(Pos, #{<<"inserted_at">> := Ts, <<"mqueue_priority">> := Prio}, true) ->
    ?assertEqual(<<Ts/binary, "_", (emqx_utils_conv:bin(Prio))/binary>>, Pos);
assert_msg_pos(Pos, #{<<"inserted_at">> := TsBin}, false) ->
    {Ts, PacketId} = emqx_mgmt_api_clients:decode_pos(inflight_msgs, Pos),
    ?assertEqual(binary_to_integer(TsBin), Ts * 1000),
    ?assert(PacketId >= 0).

position_after_msg(#{<<"inserted_at">> := TsBin, <<"mqueue_priority">> := Prio}, true) ->
    %% Mqueue positions use nanoseconds:
    %% Advance by one nanosecond at the same priority.
    NextTs = integer_to_binary(binary_to_integer(TsBin) + 1),
    Suffix = emqx_utils_conv:bin(Prio),
    <<NextTs/binary, "_", Suffix/binary>>;
position_after_msg(#{<<"inserted_at">> := TsBin}, false) ->
    %% Inflight cursors use microseconds while `inserted_at` are nanoseconds:
    %% Advance by one microsecond, so packet ID 0 sorts after every ID at original time.
    emqx_mgmt_api_clients:encode_pos({binary_to_integer(TsBin) div 1000 + 1, 0}).

decode_payload(Payload, base64) ->
    base64:decode(Payload);
decode_payload(Payload, _) ->
    Payload.

t_subscribe_shared_topic(Config) ->
    ClientId = <<"client_subscribe_shared">>,

    {ok, C} = emqtt:start_link(#{clientid => ClientId}),
    {ok, _} = emqtt:connect(C),

    ClientPuber = <<"publish_client">>,
    {ok, PC} = emqtt:start_link(#{clientid => ClientPuber}),
    {ok, _} = emqtt:connect(PC),

    PathFun = fun(Suffix) ->
        emqx_mgmt_api_test_util:api_path(["clients", ClientId] ++ Suffix)
    end,

    SharedT = <<"$share/group/testtopic">>,
    NonSharedT = <<"t/#">>,

    SubBodyFun = fun(T) -> #{topic => T, qos => 1, nl => 0, rh => 1} end,
    UnSubBodyFun = fun(T) -> #{topic => T} end,

    %% ====================
    %% Client Subscribe
    ?assertMatch(
        {ok, {?HTTP200, _, _}},
        request(post, PathFun(["subscribe"]), SubBodyFun(SharedT), Config)
    ),
    ?assertMatch(
        {ok, {?HTTP200, _, _}},
        request(
            post,
            PathFun(["subscribe", "bulk"]),
            [SubBodyFun(T) || T <- [SharedT, NonSharedT]],
            Config
        )
    ),

    %% assert subscription
    ?retry(
        200,
        10,
        ?assertMatch(
            [
                #share{group = <<"group">>, topic = <<"testtopic">>},
                <<"t/#">>
            ],
            lists:sort([Topic || {_, Topic} <- ets:tab2list(?SUBSCRIPTION)])
        )
    ),

    ?retry(
        200,
        10,
        ?assertMatch(
            [
                {{#share{group = <<"group">>, topic = <<"testtopic">>}, _}, #{
                    nl := 0, qos := 1, rh := 1, rap := 0
                }},
                {{<<"t/#">>, _}, #{nl := 0, qos := 1, rh := 1, rap := 0}}
            ],
            lists:sort(ets:tab2list(?SUBOPTION))
        )
    ),
    ?retry(
        200,
        10,
        ?assertMatch(
            [{emqx_shared_subscription, <<"group">>, <<"testtopic">>, _}],
            ets:tab2list(emqx_shared_subscription)
        )
    ),

    %% assert subscription virtual
    _ = emqtt:publish(PC, <<"testtopic">>, <<"msg1">>, [{qos, 0}]),
    ?assertReceive({publish, #{topic := <<"testtopic">>, payload := <<"msg1">>}}),
    _ = emqtt:publish(PC, <<"t/1">>, <<"msg2">>, [{qos, 0}]),
    ?assertReceive({publish, #{topic := <<"t/1">>, payload := <<"msg2">>}}),

    %% ====================
    %% Client Unsubscribe
    ?assertMatch(
        {ok, {?HTTP204, _, _}},
        request(post, PathFun(["unsubscribe"]), UnSubBodyFun(SharedT), Config)
    ),
    ?assertMatch(
        {ok, {?HTTP204, _, _}},
        request(
            post,
            PathFun(["unsubscribe", "bulk"]),
            [UnSubBodyFun(T) || T <- [SharedT, NonSharedT]],
            Config
        )
    ),

    %% assert subscription
    ?retry(200, 10, ?assertEqual([], ets:tab2list(?SUBSCRIPTION))),
    ?assertEqual([], ets:tab2list(?SUBOPTION)),
    ?assertEqual([], ets:tab2list(emqx_shared_subscription)),
    %% Routing is torn down asynchronously by the router syncer, after the local
    %% subscription tables are cleared. Wait until no route matches the topics,
    %% otherwise a late-routed publish races the assertNotReceive below.
    ?retry(200, 10, ?assertEqual([], emqx_router:match_routes(<<"t/1">>))),
    ?retry(200, 10, ?assertEqual([], emqx_router:match_routes(<<"testtopic">>))),

    %% assert subscription virtual
    _ = emqtt:publish(PC, <<"testtopic">>, <<"msg3">>, [{qos, 0}]),
    _ = emqtt:publish(PC, <<"t/1">>, <<"msg4">>, [{qos, 0}]),
    ?assertNotReceive({publish, #{topic := <<"testtopic">>, payload := <<"msg3">>}}),
    ?assertNotReceive({publish, #{topic := <<"t/1">>, payload := <<"msg4">>}}).

t_subscribe_shared_topic_nl(Config) ->
    ClientId = <<"client_subscribe_shared">>,
    {ok, C} = emqtt:start_link(#{clientid => ClientId}),
    {ok, _} = emqtt:connect(C),

    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId, "subscribe"]),
    Topic = <<"$share/group/testtopic">>,
    ?assertMatch(
        {error,
            {?HTTP400, _, #{
                <<"code">> := <<"INVALID_PARAMETER">>,
                <<"message">> :=
                    <<"Invalid Subscribe options: `no_local` not allowed for shared-sub", _/bytes>>
            }}},
        request(post, Path, #{topic => Topic, qos => 1, nl => 1, rh => 1}, Config)
    ).

-doc """
Tests the node-scoped exact-clientid fast path: `clientid` + `node` finds a
client connected to that node, misses on another node, and unknown or down
nodes produce the node-down error.
""".
t_list_clients_exact_lookup_node(Config) ->
    [N1, N2] = ?config(nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    ClientId = ?CLIENTID(<<"1">>),
    C = connect_client(#{port => Port1, clientid => ClientId, expiry => 0}),
    N1Bin = atom_to_binary(N1),
    ?assertMatch(
        {ok,
            {?HTTP200, _, #{
                <<"data">> := [#{<<"clientid">> := ClientId, <<"node">> := N1Bin}],
                <<"meta">> := #{<<"count">> := 1, <<"hasnext">> := false}
            }}},
        list_request(#{clientid => ClientId, node => N1}, Config)
    ),
    ?assertMatch(
        {ok, {?HTTP200, _, #{<<"data">> := [], <<"meta">> := #{<<"count">> := 0}}}},
        list_request(#{clientid => ClientId, node => N2}, Config)
    ),
    %% Down node (existing atom).
    ?assertMatch(
        {error, {{_, 500, _}, _, #{<<"code">> := <<"NODE_DOWN">>}}},
        list_request(#{clientid => ClientId, node => <<"nonode@nohost">>}, Config)
    ),
    %% Unknown node name (atom does not exist).
    ?assertMatch(
        {error, {{_, 500, _}, _, #{<<"code">> := <<"NODE_DOWN">>}}},
        list_request(#{clientid => ClientId, node => <<"no_such_node@no.such.host">>}, Config)
    ),
    ok = emqtt:disconnect(C).

%% Checks that we can use the bulk subscribe API on a different node than the one a client
%% is connected to.
t_bulk_subscribe(Config) ->
    [N1, N2] = ?config(nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    Port2 = get_mqtt_port(N2, tcp),
    ?check_trace(
        begin
            ClientId1 = <<"bulk-sub1">>,
            _C1 = connect_client(#{port => Port2, clientid => ClientId1, clean_start => true}),
            ClientId2 = <<"bulk-sub2">>,
            C2 = connect_client(#{port => Port1, clientid => ClientId2, clean_start => true}),
            Topic = <<"testtopic">>,
            BulkSub = [#{topic => Topic, qos => 1, nl => 1, rh => 1}],
            ?assertMatch({200, [_]}, bulk_subscribe_request(ClientId1, Config, BulkSub)),
            ?retry(
                100,
                5,
                ?assertMatch(
                    {200, [_]},
                    get_subscriptions_request(ClientId1, Config, #{simplify_result => true})
                )
            ),
            ok = emqx_cth_cluster:sync_routes([N1, N2], 10_000),
            {ok, _} = emqtt:publish(C2, Topic, <<"hi1">>, [{qos, 1}]),
            ?assertReceive({publish, #{topic := Topic, payload := <<"hi1">>}}),
            BulkUnsub = [#{topic => Topic}],
            ?assertMatch({204, _}, bulk_unsubscribe_request(ClientId1, Config, BulkUnsub)),
            ?retry(
                100,
                5,
                ?assertMatch(
                    {200, []},
                    get_subscriptions_request(ClientId1, Config, #{simplify_result => true})
                )
            ),
            {ok, _} = emqtt:publish(C2, Topic, <<"hi2">>, [{qos, 1}]),
            ?assertNotReceive({publish, _}),
            ok
        end,
        []
    ),
    ok.

t_list_clients_v2(Config) ->
    [N1, N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    Port2 = get_mqtt_port(N2, tcp),
    ClientId1 = <<"ca1">>,
    ClientId2 = <<"c2">>,
    ClientId3 = <<"c3">>,
    ClientId4 = <<"ca4">>,
    ClientId5 = <<"ca5">>,
    ClientId6 = <<"c6">>,
    AllClientIds = [
        ClientId1,
        ClientId2,
        ClientId3,
        ClientId4,
        ClientId5,
        ClientId6
    ],

    ?check_trace(
        try
            C1 = connect_client(#{port => Port1, clientid => ClientId1, clean_start => true}),
            C2 = connect_client(#{port => Port2, clientid => ClientId2, clean_start => true}),
            C3 = connect_client(#{port => Port1, clientid => ClientId3, clean_start => true}),
            C4 = connect_client(#{port => Port2, clientid => ClientId4, clean_start => true}),
            %% in-memory clients
            C5 = connect_client(#{
                port => Port1, clientid => ClientId5, expiry => 0, clean_start => true
            }),
            C6 = connect_client(#{
                port => Port2, clientid => ClientId6, expiry => 0, clean_start => true
            }),
            %% offline persistent clients
            lists:foreach(fun stop_and_commit/1, [C3, C4]),

            %% one by one
            QueryParams1 = #{limit => "1"},
            Res1 = list_all_v2(QueryParams1, Config),
            ?assertMatch(
                [
                    #{
                        <<"data">> := [_],
                        <<"meta">> :=
                            #{
                                <<"count">> := 1,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_],
                        <<"meta">> :=
                            #{
                                <<"count">> := 1,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_],
                        <<"meta">> :=
                            #{
                                <<"count">> := 1,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_],
                        <<"meta">> :=
                            #{
                                <<"count">> := 1,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_],
                        <<"meta">> :=
                            #{
                                <<"count">> := 1,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_],
                        <<"meta">> :=
                            #{
                                <<"count">> := 1
                            }
                    }
                ],
                Res1
            ),
            ?assertContainsClientids(Res1, AllClientIds),

            %% Reusing the same cursors yield the same pages
            traverse_in_reverse_v2(QueryParams1, Res1, Config),

            %% paging
            QueryParams2 = #{limit => "4"},
            Res2 = list_all_v2(QueryParams2, Config),
            ?assertMatch(
                [
                    #{
                        <<"data">> := [_, _, _, _],
                        <<"meta">> :=
                            #{
                                <<"count">> := 4,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_, _],
                        <<"meta">> :=
                            #{
                                <<"count">> := 2
                            }
                    }
                ],
                Res2
            ),
            ?assertContainsClientids(Res2, AllClientIds),
            traverse_in_reverse_v2(QueryParams2, Res2, Config),

            QueryParams3 = #{limit => "2"},
            Res3 = list_all_v2(QueryParams3, Config),
            ?assertMatch(
                [
                    #{
                        <<"data">> := [_, _],
                        <<"meta">> :=
                            #{
                                <<"count">> := 2,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_, _],
                        <<"meta">> :=
                            #{
                                <<"count">> := 2,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_, _],
                        <<"meta">> :=
                            #{
                                <<"count">> := 2
                            }
                    }
                ],
                Res3
            ),
            ?assertContainsClientids(Res3, AllClientIds),
            traverse_in_reverse_v2(QueryParams3, Res3, Config),

            %% fuzzy filters
            QueryParams4 = #{limit => "100", like_clientid => "ca"},
            Res4 = list_all_v2(QueryParams4, Config),
            ?assertMatch(
                [
                    #{
                        <<"data">> := [_, _, _],
                        <<"meta">> :=
                            #{
                                <<"count">> := 3
                            }
                    }
                ],
                Res4
            ),
            ?assertContainsClientids(Res4, [ClientId1, ClientId4, ClientId5]),
            traverse_in_reverse_v2(QueryParams4, Res4, Config),
            QueryParams5 = #{limit => "1", like_clientid => "ca"},
            Res5 = list_all_v2(QueryParams5, Config),
            ?assertMatch(
                [
                    #{
                        <<"data">> := [_],
                        <<"meta">> :=
                            #{
                                <<"count">> := 1,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_],
                        <<"meta">> :=
                            #{
                                <<"count">> := 1,
                                <<"cursor">> := _
                            }
                    },
                    #{
                        <<"data">> := [_],
                        <<"meta">> :=
                            #{
                                <<"count">> := 1
                            }
                    }
                ],
                Res5
            ),
            ?assertContainsClientids(Res5, [ClientId1, ClientId4, ClientId5]),
            traverse_in_reverse_v2(QueryParams5, Res5, Config),

            lists:foreach(
                fun(C) ->
                    {_, {ok, _}} =
                        ?wait_async_action(
                            emqtt:stop(C),
                            #{?snk_kind := emqx_cm_clean_down}
                        )
                end,
                [C1, C2, C5, C6]
            ),

            %% Verify that a malicious cursor that could generate an atom on the node is
            %% rejected
            EvilAtomBin0 = <<131, 100, 0, 5, "some_atom_that_doesnt_exist_on_the_remote_node">>,
            EvilAtomBin = base64:encode(EvilAtomBin0, #{mode => urlsafe, padding => false}),

            ?assertMatch(
                {error, {{_, 400, _}, _, #{<<"message">> := <<"bad cursor">>}}},
                list_v2_request(#{limit => "1", cursor => EvilAtomBin}, Config)
            ),
            %% Verify that the atom was not created
            erpc:call(N1, fun() ->
                ?assertError(badarg, binary_to_term(EvilAtomBin0, [safe]))
            end),
            ?assert(is_atom(binary_to_term(EvilAtomBin0))),

            %% select only a few output fields
            {ok,
                {{_, 200, _}, _, #{
                    <<"data">> := [ResFields1]
                }}} = list_v2_request(
                #{limit => "1", fields => "clientid"},
                Config
            ),
            ?assertEqual([<<"clientid">>], lists:sort(maps:keys(ResFields1))),
            {ok,
                {{_, 200, _}, _, #{
                    <<"data">> := [ResFields2]
                }}} = list_v2_request(
                #{limit => "1", fields => "connected_at,clientid,clean_start"},
                Config
            ),
            ?assertEqual(
                [<<"clean_start">>, <<"clientid">>, <<"connected_at">>],
                lists:sort(maps:keys(ResFields2))
            )
        after
            lists:foreach(
                fun(ClientId) ->
                    erpc:call(N1, emqx_persistent_session_ds, purge_session, [ClientId])
                end,
                AllClientIds
            )
        end,
        []
    ),
    ok.

%% This testcase verifies pagination of durable sessions:
t_list_clients_v2_limit(Config) ->
    [Node1, Node2] = ?config(cluster_nodes, Config),
    Nclients = 10,
    %% Create clients:
    Clients = [
        begin
            Node =
                case I rem 2 of
                    0 -> Node1;
                    1 -> Node2
                end,
            ClientId = ?CLIENTID((integer_to_binary(I))),
            Pid = connect_client(#{
                port => get_mqtt_port(Node, tcp),
                clientid => ClientId,
                clean_start => true
            }),
            {ClientId, Node, Pid}
        end
     || I <- lists:seq(1, Nclients)
    ],
    {ClientIds, _, _} = lists:unzip3(Clients),
    try
        ct:sleep(1000),
        %% Set pagination options:
        Limit = 8,
        QP = #{<<"limit">> => integer_to_binary(Limit)},
        %% 1. Verify API output when all clients are online:
        (fun() ->
            %% Since we have 10 clients in total, we should get all results on 2 pages.
            {ok, {{_, 200, _}, _, Res1}} = list_v2_request(
                QP,
                Config
            ),
            #{<<"meta">> := #{<<"count">> := 8, <<"cursor">> := Cursor1}, <<"data">> := _} = Res1,
            {ok, {{_, 200, _}, _, Res2}} = list_v2_request(
                QP#{<<"cursor">> => Cursor1},
                Config
            ),
            #{<<"meta">> := Meta2 = #{<<"count">> := 2}, <<"data">> := _} = Res2,
            ?assertNot(maps:is_key(<<"cursor">>, Meta2), Meta2),
            ?assertContainsClientids([Res1, Res2], ClientIds)
        end)(),
        %% 2. Verify output when half of the clients is offline:
        {_Keep, Stop} = lists:split(Nclients div 2, Clients),
        (fun() ->
            %% Shutdown half of the clients:
            [
                begin
                    ct:pal("Disconnecting ~p", [ClientId]),
                    emqtt:stop(Pid)
                end
             || {ClientId, _, Pid} <- Stop
            ],
            ct:sleep(2000),
            %% Verify result:
            {ok, {{_, 200, _}, _, Res1}} = list_v2_request(
                QP,
                Config
            ),
            #{<<"meta">> := #{<<"count">> := 8, <<"cursor">> := Cursor1}, <<"data">> := _} = Res1,
            {ok, {{_, 200, _}, _, Res2}} = list_v2_request(
                QP#{<<"cursor">> => Cursor1},
                Config
            ),
            #{<<"meta">> := Meta2 = #{<<"count">> := 2}, <<"data">> := _} = Res2,
            ?assertNot(maps:is_key(<<"cursor">>, Meta2), Meta2),
            ?assertContainsClientids([Res1, Res2], ClientIds)
        end)()
    after
        %% 3. Cleanup:
        _ = [
            begin
                try
                    emqtt:stop(Pid)
                catch
                    _:_ -> ok
                end,
                erpc:call(Node, emqx_persistent_session_ds, kick_offline_session, [ClientId])
            end
         || {ClientId, Node, Pid} <- Clients
        ],
        ok
    end.

-doc """
Regression case for https://github.com/emqx/emqx/issues/18531

If we have all clients on a single node, all memory sessions, and ask for the total number
of clients, we don't get a cursor in the response, since there's no more data to fetch.
""".
t_list_clients_v2_limit2(Config) ->
    [Node1 | _] = ?config(cluster_nodes, Config),
    NClients = 20,
    %% Create clients:
    Clients = [
        begin
            ClientId = ?CLIENTID((integer_to_binary(I))),
            Pid = connect_client(#{
                port => get_mqtt_port(Node1, tcp),
                clientid => ClientId,
                expiry => 0,
                clean_start => true
            }),
            {ClientId, Node1, Pid}
        end
     || I <- lists:seq(1, NClients)
    ],
    QP = #{<<"limit">> => integer_to_binary(NClients)},
    {ok, {{_, 200, _}, _, Res1}} = list_v2_request(
        QP,
        Config
    ),
    %% shouldn't contain a cursor, so the client doesn't have the terrible burden of
    %% fetching an empty page...  oh, the horror!
    try
        #{
            <<"meta">> := Meta1,
            <<"data">> := Data1
        } = Res1,
        ?assertMatch(#{<<"count">> := 20}, Meta1),
        ?assertNotMatch(#{<<"cursor">> := _}, Meta1),
        ?assertEqual(NClients, length(Data1)),
        ok
    after
        _ = [
            begin
                try
                    emqtt:stop(Pid)
                catch
                    _:_ -> ok
                end,
                erpc:call(Node, emqx_persistent_session_ds, kick_offline_session, [ClientId])
            end
         || {ClientId, Node, Pid} <- Clients
        ],
        ok
    end.

-doc """
Regression case for https://github.com/emqx/emqx/issues/19699

`DELETE /clients/:clientid` returned 204 for an offline durable session without
removing it. The session must be purged by the DELETE call, long before its
natural expiry.
""".
t_delete_offline_durable_session(Config) ->
    [Node1 | _] = ?config(cluster_nodes, Config),
    ClientId = ?CLIENTID(<<"delete-offline">>),
    C = connect_client(#{
        port => get_mqtt_port(Node1, tcp),
        clientid => ClientId,
        clean_start => true,
        expiry => 120
    }),
    %% Graceful disconnect leaves the offline durable session behind:
    ok = emqtt:stop(C),
    ?retry(
        _Interval0 = 100,
        _Attempts0 = 30,
        ?assertMatch(
            {ok, {{_, 200, _}, _, #{<<"connected">> := false, <<"is_persistent">> := true}}},
            get_client_request(ClientId, Config)
        )
    ),
    ?assertMatch(
        {ok, {{_, 204, _}, _, _}},
        request(delete, emqx_mgmt_api_test_util:api_path(["clients", ClientId]), Config)
    ),
    %% The session must be gone well before its natural (120 s) expiry:
    ?retry(
        _Interval1 = 100,
        _Attempts1 = 20,
        ?assertMatch(
            {error, {{_, 404, _}, _, _}},
            get_client_request(ClientId, Config)
        )
    ).

%% Checks that exact match filters (username) works in clients_v2 API.
t_list_clients_v2_exact_filters(Config) ->
    [N1, N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    Port2 = get_mqtt_port(N2, tcp),
    Id = fun(Bin) -> iolist_to_binary([atom_to_binary(?FUNCTION_NAME), <<"-">>, Bin]) end,
    ?check_trace(
        begin
            ClientId1 = Id(<<"ps1">>),
            ClientId2 = Id(<<"ps2">>),
            ClientId3 = Id(<<"ps3-offline">>),
            ClientId4 = Id(<<"ps4-offline">>),
            ClientId5 = Id(<<"mem2">>),
            ClientId6 = Id(<<"mem3">>),
            Username1 = Id(<<"u1">>),
            Username2 = Id(<<"u2">>),
            C1 = connect_client(#{
                port => Port1,
                clientid => ClientId1,
                clean_start => true,
                username => Username1
            }),
            C2 = connect_client(#{
                port => Port2,
                clientid => ClientId2,
                clean_start => true,
                username => Username2
            }),
            C3 = connect_client(#{port => Port1, clientid => ClientId3, clean_start => true}),
            C4 = connect_client(#{port => Port2, clientid => ClientId4, clean_start => true}),
            %% in-memory clients
            C5 = connect_client(#{
                port => Port1,
                clientid => ClientId5,
                expiry => 0,
                clean_start => true,
                username => Username1
            }),
            C6 = connect_client(#{
                port => Port2,
                clientid => ClientId6,
                expiry => 0,
                clean_start => true,
                username => Username2
            }),
            %% offline persistent clients
            lists:foreach(fun stop_and_commit/1, [C3, C4]),

            %% Username query
            QueryParams1 = [
                {"limit", "100"},
                {"username", Username1}
            ],
            Res1 = list_all_v2(QueryParams1, Config),
            ?assertContainsClientids(Res1, [ClientId1, ClientId5]),

            QueryParams2 = [
                {"limit", "100"},
                {"username", Username1},
                {"username", Username2}
            ],
            Res2 = list_all_v2(QueryParams2, Config),
            ?assertContainsClientids(Res2, [ClientId1, ClientId2, ClientId5, ClientId6]),

            N1Bin = atom_to_binary(N1),
            N2Bin = atom_to_binary(N2),
            BogusNode = <<"weird@node.com">>,

            QueryParams3 = [
                {"limit", "100"},
                {"node", N1Bin}
            ],
            Res3 = list_all_v2(QueryParams3, Config),
            ?assertContainsClientids(Res3, [ClientId1, ClientId3, ClientId5]),

            QueryParams4 = [
                {"limit", "100"},
                {"node", N2Bin}
            ],
            Res4 = list_all_v2(QueryParams4, Config),
            ?assertContainsClientids(Res4, [ClientId2, ClientId4, ClientId6]),

            QueryParams5 = [
                {"limit", "100"},
                {"node", BogusNode}
            ],
            Res5 = list_all_v2(QueryParams5, Config),
            ?assertContainsClientids(Res5, []),

            C3B = connect_client(#{port => Port1, clientid => ClientId3}),
            C4B = connect_client(#{port => Port2, clientid => ClientId4}),

            lists:foreach(fun disconnect_and_destroy_session/1, [C1, C2, C3B, C4B]),
            lists:foreach(fun emqtt:stop/1, [C5, C6]),

            ok
        end,
        []
    ),
    ok.

%% Checks that regular filters (non fuzzy and not username) work in clients_v2 API.
t_list_clients_v2_regular_filters(Config) ->
    [N1, _N2] = ?config(cluster_nodes, Config),
    Port1 = get_mqtt_port(N1, tcp),
    Id = fun(Bin) -> iolist_to_binary([atom_to_binary(?FUNCTION_NAME), <<"-">>, Bin]) end,
    ClientId1 = Id(<<"ps1-offline">>),
    Username1 = Id(<<"u1">>),
    ?check_trace(
        try
            ConnectedAt = binary_to_list(emqx_utils_calendar:now_to_rfc3339()),
            C1 = connect_client(#{
                port => Port1,
                clientid => ClientId1,
                clean_start => false,
                username => Username1
            }),
            stop_and_commit(C1),
            %% Let the client goes offline from emqx_cm
            timer:sleep(100),

            QueryParams1 = [
                {"limit", "100"},
                {"gte_connected_at", ConnectedAt}
            ],
            Res1 = list_all_v2(QueryParams1, Config),
            ?assertContainsClientids(Res1, [ClientId1]),

            QueryParams2 = [
                {"limit", "100"},
                {"lte_connected_at", ConnectedAt}
            ],
            Res2 = list_all_v2(QueryParams2, Config),
            ?assertMatch(
                [
                    #{
                        <<"data">> := [],
                        <<"meta">> := #{<<"count">> := 0}
                    }
                ],
                Res2
            ),

            QueryParams3 = [
                {"limit", "100"},
                {"conn_state", "connected"}
            ],
            Res3 = list_all_v2(QueryParams3, Config),
            ?assertMatch(
                [
                    #{
                        <<"data">> := [],
                        <<"meta">> := #{<<"count">> := 0}
                    }
                ],
                Res3
            )
        after
            ?tp(warning, destroy_session, #{clientid => ClientId1}),
            erpc:call(N1, emqx_persistent_session_ds, purge_session, [ClientId1])
        end,
        []
    ),
    ok.

%% Checks that we return pretty errors when user uses bad value types for a query string
%% parameter.
t_list_clients_v2_bad_query_string_parameters(Config) ->
    ?check_trace(
        begin
            QueryParams1 = [
                {"ip_address", "10.50.0.0:60748"}
            ],
            Res1 = simplify_result(list_v2_request(QueryParams1, Config)),
            ?assertMatch(
                {400, #{
                    <<"message">> :=
                        <<"the ip_address parameter expected type is ip, but the value is",
                            _/binary>>
                }},
                Res1
            ),
            ok
        end,
        []
    ),
    ok.

-doc "A cursor ID that one node issued is looked up on that node when another node receives it.".
t_list_clients_v2_remote_cursor(Config) ->
    [N1, N2] = ?config(cluster_nodes, Config),
    %% The first ETS page on the first node
    CursorTerm = [1, 1, #{1 => 1, 2 => undefined}],
    Id = erpc:call(N2, emqx_mgmt_cursor, store, [clients_v2, CursorTerm]),
    ?assertEqual({ok, CursorTerm}, erpc:call(N1, emqx_mgmt_cursor, lookup, [clients_v2, Id])),
    ?assertMatch({ok, {{_, 200, _}, _, _}}, list_v2_request(#{limit => "1", cursor => Id}, Config)),
    ok.

-doc """
A cursor is bad while the cursor process of the node that issued it is not running, and stays
bad after that process starts again.
""".
t_list_clients_v2_remote_cursor_owner_down(Config) ->
    [N1, N2] = ?config(cluster_nodes, Config),
    CursorTerm = [1, 1, #{1 => 1, 2 => undefined}],
    Id = erpc:call(N2, emqx_mgmt_cursor, store, [clients_v2, CursorTerm]),
    ?assertEqual({ok, CursorTerm}, erpc:call(N1, emqx_mgmt_cursor, lookup, [clients_v2, Id])),
    ok = erpc:call(N2, supervisor, terminate_child, [emqx_mgmt_sup, emqx_mgmt_cursor]),
    try
        ?assertEqual(
            {error, bad_cursor},
            erpc:call(N1, emqx_mgmt_cursor, lookup, [clients_v2, Id])
        ),
        ?assertMatch(
            {error, {{_, 400, _}, _, #{<<"message">> := <<"bad cursor">>}}},
            list_v2_request(#{limit => "1", cursor => Id}, Config)
        )
    after
        {ok, _} = erpc:call(N2, supervisor, restart_child, [emqx_mgmt_sup, emqx_mgmt_cursor])
    end,
    ?assertEqual({error, bad_cursor}, erpc:call(N1, emqx_mgmt_cursor, lookup, [clients_v2, Id])),
    ok.

-doc "`GET /clients_v2` accepts only a cursor ID that a node issued.".
t_list_clients_v2_unknown_cursor(Config) ->
    CursorTerm = [1, 1, #{1 => 1, 2 => undefined}],
    Base62 = emqx_base62:encode(term_to_binary(CursorTerm)),
    Base64 = base64:encode(term_to_binary(CursorTerm), #{mode => urlsafe, padding => false}),
    UnknownId = base64:encode(
        <<(crypto:strong_rand_bytes(16))/binary, (atom_to_binary(node()))/binary>>,
        #{mode => urlsafe, padding => false}
    ),
    lists:foreach(
        fun(Cursor) ->
            ?assertMatch(
                {error, {{_, 400, _}, _, #{<<"message">> := <<"bad cursor">>}}},
                list_v2_request(#{limit => "1", cursor => Cursor}, Config)
            )
        end,
        [Base62, Base64, UnknownId]
    ),
    ok.

-doc "When a node has too many open cursors, a new cursor drops the oldest one.".
t_list_clients_v2_cursor_limit(Config) ->
    Clients = [
        begin
            {ok, C} = emqtt:start_link(#{clientid => ClientId}),
            {ok, _} = emqtt:connect(C),
            C
        end
     || ClientId <- [<<"cursor_limit1">>, <<"cursor_limit2">>]
    ],
    try
        application:set_env(emqx_management, cursor_max_open, 1),
        {ok, {{_, 200, _}, _, #{<<"meta">> := #{<<"cursor">> := Cursor1}}}} =
            list_v2_request(#{limit => "1"}, Config),
        {ok, {{_, 200, _}, _, #{<<"meta">> := #{<<"cursor">> := Cursor2}}}} =
            list_v2_request(#{limit => "1"}, Config),
        ?assertMatch(
            {error, {{_, 400, _}, _, #{<<"message">> := <<"bad cursor">>}}},
            list_v2_request(#{limit => "1", cursor => Cursor1}, Config)
        ),
        ?assertMatch(
            {ok, {{_, 200, _}, _, _}},
            list_v2_request(#{limit => "1", cursor => Cursor2}, Config)
        )
    after
        application:unset_env(emqx_management, cursor_max_open),
        lists:foreach(fun emqtt:stop/1, Clients)
    end,
    ok.

-doc """
Namespaced users (administrator or viewer) must not be able to read MQTT
message content via the per-client mqueue / inflight endpoints. RBAC owns
this whole-endpoint restriction, so we use a bogus clientid: 403 confirms
the request is rejected before the handler resolves the client, while 404
would mean the request leaked through.
""".
t_namespaced_user_message_endpoints(TCConfig0) ->
    ClientId = <<"some_client">>,
    lists:foreach(
        fun(AuthHeader) ->
            TCConfig = [{api_auth_header, AuthHeader} | TCConfig0],
            ?assertMatch({403, _}, get_client_mqueue_messages_simple(ClientId, TCConfig)),
            ?assertMatch({403, _}, get_client_inflight_messages_simple(ClientId, TCConfig))
        end,
        [namespaced_admin_headers(), namespaced_viewer_headers()]
    ),
    ok.

t_cursor_serde_prop(_Config) ->
    ?assert(proper:quickcheck(cursor_serde_prop(), [{numtests, 100}, {to_file, user}])).

cursor_serde_prop() ->
    ?FORALL(
        NumNodes,
        range(1, 10),
        ?FORALL(
            Cursor,
            list_clients_cursor_gen(NumNodes),
            begin
                Nodes = lists:seq(1, NumNodes),
                Bin = emqx_mgmt_api_clients:serialize_cursor(Cursor),
                Res = emqx_mgmt_api_clients:parse_cursor(Bin, Nodes),
                ?WHENFAIL(
                    ct:pal("original:\n  ~p\nroundtrip:\n  ~p", [Cursor, Res]),
                    {ok, Cursor} =:= Res
                )
            end
        )
    ).

list_clients_cursor_gen(NumNodes) ->
    oneof([
        lists_clients_ets_cursor_gen(NumNodes),
        lists_clients_ds_cursor_gen()
    ]).

-define(CURSOR_TYPE_ETS, 1).
-define(CURSOR_TYPE_DS, 2).

lists_clients_ets_cursor_gen(NumNodes) ->
    ?LET(
        {NodeIdx, Cont},
        {range(1, NumNodes), oneof([undefined, tuple()])},
        #{
            type => ?CURSOR_TYPE_ETS,
            node => NodeIdx,
            node_idx => NodeIdx,
            cont => Cont
        }
    ).

lists_clients_ds_cursor_gen() ->
    ?LET(
        Iter,
        oneof(['$end_of_table', list(term())]),
        #{
            type => ?CURSOR_TYPE_DS,
            iterator => Iter
        }
    ).

time_string_to_epoch_millisecond(DateTime) ->
    time_string_to_epoch(DateTime, millisecond).

time_string_to_epoch(DateTime, Unit) when is_binary(DateTime) ->
    try binary_to_integer(DateTime) of
        TimeStamp when is_integer(TimeStamp) -> TimeStamp
    catch
        error:badarg ->
            calendar:rfc3339_to_system_time(
                binary_to_list(DateTime), [{unit, Unit}]
            )
    end.

get_mqtt_port(Node, Type) ->
    {_IP, Port} = erpc:call(Node, emqx_config, get, [[listeners, Type, default, bind]]),
    Port.

request(Method, Path, Config) ->
    request(Method, Path, _Params = [], _QueryParams = "", Config).

request(Method, Path, Params, Config) ->
    request(Method, Path, Params, _QueryParams = "", Config).

request(Method, Path, Params, QueryParams, Config) ->
    AuthHeader = ?config(api_auth_header, Config),
    Opts = #{return_all => true},
    case emqx_mgmt_api_test_util:request_api(Method, Path, QueryParams, AuthHeader, Params, Opts) of
        {ok, {Status, Headers, Body0}} ->
            Body = maybe_json_decode(Body0),
            {ok, {Status, Headers, Body}};
        {error, {Status, Headers, Body0}} ->
            Body =
                case emqx_utils_json:safe_decode(Body0) of
                    {ok, Decoded0 = #{<<"message">> := Msg0}} ->
                        Msg = maybe_json_decode(Msg0),
                        Decoded0#{<<"message">> := Msg};
                    {ok, Decoded0} ->
                        Decoded0;
                    {error, _} ->
                        Body0
                end,
            {error, {Status, Headers, Body}};
        Error ->
            Error
    end.

maybe_json_decode(X) ->
    case emqx_utils_json:safe_decode(X) of
        {ok, Decoded} -> Decoded;
        {error, _} -> X
    end.

get_subscriptions_request(ClientId, Config) ->
    get_subscriptions_request(ClientId, Config, _Opts = #{}).

get_subscriptions_request(ClientId, Config, Opts) ->
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId, "subscriptions"]),
    Res = request(get, Path, [], Config),
    Simplify = maps:get(simplify_result, Opts, false),
    case Simplify of
        true -> simplify_result(Res);
        false -> Res
    end.

get_client_request(ClientId, Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId]),
    request(get, Path, [], Config).

%% The process stats of a client are read from its process on each request,
%% so two reads differ in them.
without_process_stats(Clients) when is_list(Clients) ->
    lists:map(fun without_process_stats/1, Clients);
without_process_stats(Client) when is_map(Client) ->
    maps:without([<<"reductions">>, <<"heap_size">>, <<"mailbox_len">>], Client).

list_request(Config) ->
    list_request(_QueryString = "", Config).

list_request(QueryParams, Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["clients"]),
    request(get, Path, [], compose_query_string(QueryParams), Config).

bulk_subscribe_request(ClientId, Config, Body) ->
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId, "subscribe", "bulk"]),
    simplify_result(request(post, Path, Body, Config)).

bulk_unsubscribe_request(ClientId, Config, Body) ->
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId, "unsubscribe", "bulk"]),
    simplify_result(request(post, Path, Body, Config)).

get_client_mqueue_messages_simple(ClientId, Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId, "mqueue_messages"]),
    simplify_result(request(get, Path, [], Config)).

get_client_inflight_messages_simple(ClientId, Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId, "inflight_messages"]),
    simplify_result(request(get, Path, [], Config)).

namespaced_admin_headers() ->
    emqx_bridge_v2_testlib:create_namespaced_admin_headers(#{}).

namespaced_viewer_headers() ->
    emqx_bridge_v2_testlib:create_namespaced_admin_headers(#{
        params => #{
            <<"username">> => <<"nsviewer">>,
            <<"role">> => <<"ns:ns1::viewer">>
        }
    }).

simplify_result(Res) ->
    case Res of
        {error, {{_, Status, _}, _, Body}} ->
            {Status, Body};
        {ok, {{_, Status, _}, _, Body}} ->
            {Status, Body}
    end.

list_v2_request(QueryParams, Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["clients_v2"]),
    request(get, Path, [], compose_query_string(QueryParams), Config).

list_all_v2(QueryParams, Config) ->
    do_list_all_v2(QueryParams, Config, _Acc = []).

do_list_all_v2(QueryParams, Config, Acc) ->
    case list_v2_request(QueryParams, Config) of
        {ok, {{_, 200, _}, _, Resp = #{<<"meta">> := #{<<"cursor">> := Cursor}}}} ->
            do_list_all_v2(QueryParams#{cursor => Cursor}, Config, [Resp | Acc]);
        {ok, {{_, 200, _}, _, #{<<"data">> := []} = Resp}} ->
            case Acc of
                [] ->
                    [Resp];
                _ ->
                    lists:reverse(Acc)
            end;
        {ok, {{_, 200, _}, _, Resp}} ->
            lists:reverse([Resp | Acc]);
        Other ->
            error(
                {unexpected_response, #{
                    acc_so_far => Acc,
                    response => Other,
                    query_params => QueryParams
                }}
            )
    end.

lookup_request(ClientId, Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["clients", ClientId]),
    request(get, Path, [], Config).

compose_query_string(QueryParams = #{}) ->
    QPList = maps:to_list(QueryParams),
    compose_query_string(QPList);
compose_query_string([{_, _} | _] = QueryParams) ->
    uri_string:compose_query(
        [{emqx_utils_conv:bin(K), emqx_utils_conv:bin(V)} || {K, V} <- QueryParams]
    );
compose_query_string(QueryString) when is_list(QueryString) ->
    QueryString.

assert_single_client(Opts, Config) ->
    #{
        clientid := ClientId,
        node := Node,
        status := Connected
    } = Opts,
    IsConnected =
        case Connected of
            connected -> true;
            disconnected -> false
        end,
    ?retry(
        100,
        20,
        ?assertMatch(
            {ok,
                {{_, 200, _}, _, #{
                    <<"data">> := [#{<<"connected">> := IsConnected}],
                    <<"meta">> := #{<<"count">> := 1}
                }}},
            list_request(Config)
        )
    ),
    ?retry(
        100,
        20,
        ?assertMatch(
            {ok, {{_, 200, _}, _, #{<<"data">> := [#{<<"connected">> := IsConnected}]}}},
            list_request("node=" ++ atom_to_list(Node), Config),
            #{node => Node}
        )
    ),
    ?assertMatch(
        {ok, {{_, 200, _}, _, #{<<"connected">> := IsConnected}}},
        lookup_request(ClientId, Config)
    ),
    ?assertMatch(
        {ok,
            {{_, 200, _}, _, #{
                <<"connected">> := IsConnected,
                <<"is_persistent">> := true,
                %% contains statistics from disconnect time
                <<"recv_pkt">> := _,
                %% contains channel info from disconnect time
                <<"listener">> := _,
                <<"clean_start">> := _
            }}},
        get_client_request(ClientId, Config)
    ),
    ok.

connect_client(Opts) ->
    Defaults = #{
        expiry => 30,
        clean_start => false
    },
    #{
        port := _Port,
        clientid := _ClientId,
        expiry := EI
    } = ConnOpts0 = maps:merge(Defaults, Opts),
    ConnOpts1 = maps:without([expiry], ConnOpts0),
    ConnOpts = emqx_utils_maps:deep_merge(
        #{
            proto_ver => v5,
            properties => #{'Session-Expiry-Interval' => EI}
        },
        ConnOpts1
    ),
    {ok, C} = emqtt:start_link(ConnOpts),
    {ok, _} = emqtt:connect(C),
    C.

assert_contains_clientids(Results, ExpectedClientIds, Line) ->
    ContainedClientIds = [
        ClientId
     || #{<<"data">> := Rows} <- Results,
        #{<<"clientid">> := ClientId} <- Rows
    ],
    snabbkaffe_diff:assert_lists_eq(
        lists:sort(ExpectedClientIds),
        lists:sort(ContainedClientIds),
        #{comment => Line}
    ).

traverse_in_reverse_v2(QueryParams0, Results, Config) ->
    Cursors = [C || #{<<"meta">> := #{<<"cursor">> := C}} <- lists:droplast(Results)],
    CursorParams = [#{} | [#{cursor => C} || C <- Cursors]],
    DirectOrderClientIds = [
        ClientId
     || #{<<"data">> := Rows} <- Results,
        #{<<"clientid">> := ClientId} <- Rows
    ],
    ReverseCursorParams = lists:reverse(CursorParams),
    do_traverse_in_reverse_v2(
        QueryParams0, Config, ReverseCursorParams, DirectOrderClientIds, _Acc = []
    ).

do_traverse_in_reverse_v2(_QueryParams0, _Config, [], DirectOrderClientIds, Acc) ->
    ?assertEqual(DirectOrderClientIds, Acc);
do_traverse_in_reverse_v2(QueryParams0, Config, [CursorParam | Rest], DirectOrderClientIds, Acc) ->
    QueryParams = maps:merge(QueryParams0, CursorParam),
    Res0 = list_v2_request(QueryParams, Config),
    ?assertMatch({ok, {{_, 200, _}, _, #{<<"data">> := _}}}, Res0),
    {ok, {{_, 200, _}, _, #{<<"data">> := Rows}}} = Res0,
    ClientIds = [ClientId || #{<<"clientid">> := ClientId} <- Rows],
    do_traverse_in_reverse_v2(QueryParams0, Config, Rest, DirectOrderClientIds, ClientIds ++ Acc).

disconnect_and_destroy_session(Client) ->
    ok = emqtt:disconnect(Client, ?RC_SUCCESS, #{'Session-Expiry-Interval' => 0}).

%% To avoid a race condition where we try to delete the session while it's terminating and
%% committing.  This shouldn't happen realistically, because we have a safe grace period
%% before attempting to GC a session.
%% Also, we need to wait until offline metadata is committed before checking the v2 client
%% list, to avoid flaky batch results.
stop_and_commit(Client) ->
    {ok, {ok, _}} =
        ?wait_async_action(
            emqtt:stop(Client),
            #{?snk_kind := ?sessds_terminate}
        ),
    ok.
