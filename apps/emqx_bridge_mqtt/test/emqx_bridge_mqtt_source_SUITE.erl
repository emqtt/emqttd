%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_bridge_mqtt_source_SUITE).

-moduledoc """
This suite holds test cases for the `mqtt` source.

For cases where a single connector has both actions and sources, see
`emqx_bridge_mqtt_hybrid_SUITE`.
""".

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("emqx_resource/include/emqx_resource.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").

%%------------------------------------------------------------------------------
%% Defs
%%------------------------------------------------------------------------------

-import(emqx_common_test_helpers, [on_exit/1]).

-define(CONNECTOR_TYPE, mqtt).
-define(CONNECTOR_TYPE_BIN, <<"mqtt">>).
-define(SOURCE_TYPE, mqtt).
-define(SOURCE_TYPE_BIN, <<"mqtt">>).

-define(local, local).
-define(cluster, cluster).

-define(clean_start, clean_start).
-define(unclean_start, unclean_start).
-define(proto_v3, proto_v3).
-define(proto_v5, proto_v5).

-define(ON(NODE, BODY), erpc:call(NODE, fun() -> BODY end)).
-define(ON_ALL(NODES, BODY), erpc:multicall(NODES, fun() -> BODY end)).

-define(assertReceivePublish(EXPR, GUARD, EXTRA, TIMEOUT),
    (fun() ->
        lists:foreach(
            fun(Pub0___) ->
                Pub___ = maps:update_with(
                    payload,
                    fun emqx_utils_json:decode/1,
                    Pub0___
                ),
                self() ! {decoded, Pub___}
            end,
            drain_publishes([])
        ),
        {decoded, __X} = ?assertReceive({decoded, EXPR} when ((GUARD)), TIMEOUT, EXTRA),
        __X
    end)()
).
-define(assertReceivePublish(EXPR), ?assertReceivePublish(EXPR, true, #{}, 1_000)).
-define(assertReceivePublish(EXPR, EXTRA), ?assertReceivePublish(EXPR, true, EXTRA, 1_000)).
-define(assertReceivePublish(EXPR, GUARD, EXTRA), ?assertReceivePublish(EXPR, GUARD, EXTRA, 1_000)).

%%------------------------------------------------------------------------------
%% CT boilerplate
%%------------------------------------------------------------------------------

all() ->
    [
        {group, ?cluster},
        {group, ?local}
    ].

groups() ->
    AllTCs0 = emqx_common_test_helpers:all_with_matrix(?MODULE),
    AllTCs = lists:filter(
        fun
            ({group, _}) -> false;
            (_) -> true
        end,
        AllTCs0
    ),
    CustomMatrix = emqx_common_test_helpers:groups_with_matrix(?MODULE),
    LocalTCs = merge_custom_groups(?local, AllTCs, CustomMatrix),
    ClusterTCs = merge_custom_groups(?cluster, cluster_testcases(), CustomMatrix),
    [
        {?cluster, ClusterTCs},
        {?local, LocalTCs}
    ].

merge_custom_groups(RootGroup, GroupTCs, CustomMatrix0) ->
    CustomMatrix =
        lists:flatmap(
            fun
                ({G, _, SubGroup}) when G == RootGroup ->
                    SubGroup;
                (_) ->
                    []
            end,
            CustomMatrix0
        ),
    CustomMatrix ++ GroupTCs.

cluster_testcases() ->
    Key = ?cluster,
    lists:filter(
        fun
            ({testcase, TestCase, _Opts}) ->
                emqx_common_test_helpers:get_tc_prop(?MODULE, TestCase, Key, false);
            (TestCase) ->
                emqx_common_test_helpers:get_tc_prop(?MODULE, TestCase, Key, false)
        end,
        emqx_common_test_helpers:all(?MODULE)
    ).

init_per_suite(TCConfig) ->
    TCConfig.

end_per_suite(_TCConfig) ->
    ok.

init_per_group(?cluster = Group, TCConfig) ->
    AppSpecs = [
        emqx,
        emqx_conf,
        emqx_connector,
        emqx_bridge_mqtt,
        emqx_bridge,
        emqx_rule_engine,
        emqx_management
    ],
    Nodes = emqx_cth_cluster:start(
        [
            {bridge_mqtt_pub1, #{
                role => core,
                apps => AppSpecs ++ [emqx_mgmt_api_test_util:emqx_dashboard()]
            }},
            {bridge_mqtt_pub2, #{
                role => core,
                apps => AppSpecs
            }},
            {bridge_mqtt_pub3, #{
                role => core,
                apps => AppSpecs
            }}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Group, TCConfig)}
    ),
    [{nodes, Nodes} | TCConfig];
init_per_group(?local, TCConfig) ->
    Apps = emqx_cth_suite:start(
        [
            emqx,
            emqx_conf,
            emqx_connector,
            emqx_bridge_mqtt,
            emqx_bridge,
            emqx_rule_engine,
            emqx_management,
            emqx_mgmt_api_test_util:emqx_dashboard()
        ],
        #{work_dir => emqx_cth_suite:work_dir(TCConfig)}
    ),
    [{apps, Apps} | TCConfig];
init_per_group(_Group, TCConfig) ->
    TCConfig.

end_per_group(?cluster, TCConfig) ->
    Nodes = get_config(nodes, TCConfig),
    ok = emqx_cth_cluster:stop(Nodes),
    ok;
end_per_group(?local, TCConfig) ->
    Apps = get_config(apps, TCConfig),
    emqx_cth_suite:stop(Apps),
    ok;
end_per_group(_Group, _TCConfig) ->
    ok.

init_per_testcase(TestCase, TCConfig) ->
    Path = group_path(TCConfig, no_groups),
    ct:pal(asciiart:visible($%, "~p - ~s", [Path, TestCase])),
    ConnectorName = atom_to_binary(TestCase),
    ConnectorConfig = connector_config(#{}),
    SourceName = ConnectorName,
    SourceConfig = source_config(#{
        <<"connector">> => ConnectorName
    }),
    setup_auth_header(TCConfig),
    snabbkaffe:start_trace(),
    [
        {bridge_kind, source},
        {connector_type, ?CONNECTOR_TYPE},
        {connector_name, ConnectorName},
        {connector_config, ConnectorConfig},
        {source_type, ?SOURCE_TYPE},
        {source_name, SourceName},
        {source_config, SourceConfig}
        | TCConfig
    ].

end_per_testcase(_TestCase, TCConfig) ->
    snabbkaffe:stop(),
    emqx_bridge_v2_testlib:delete_all_rules(),
    emqx_bridge_v2_testlib:delete_all_bridges_and_connectors(),
    maybe
        {nodes, Nodes} ?= lists:keyfind(nodes, 1, TCConfig),
        ?ON_ALL(Nodes, emqx_bridge_v2_testlib:delete_all_rules()),
        ?ON_ALL(Nodes, emqx_bridge_v2_testlib:delete_all_bridges_and_connectors())
    end,
    emqx_common_test_helpers:call_janitor(),
    ok.

%%------------------------------------------------------------------------------
%% Helper fns
%%------------------------------------------------------------------------------

drain_publishes(Acc) ->
    receive
        {publish, Msg} ->
            drain_publishes([Msg | Acc])
    after 200 ->
        lists:reverse(Acc)
    end.

connector_config(Overrides) ->
    emqx_bridge_schema_testlib:mqtt_connector_config(Overrides).

source_config(Overrides) ->
    emqx_bridge_schema_testlib:mqtt_source_config(Overrides).

get_config(K, TCConfig) -> emqx_bridge_v2_testlib:get_value(K, TCConfig).
get_config(K, TCConfig, Default) -> proplists:get_value(K, TCConfig, Default).

group_path(Config, Default) ->
    case emqx_common_test_helpers:group_path(Config) of
        [] -> Default;
        Path -> Path
    end.

get_tc_prop(TestCase, Key, Default) ->
    maybe
        true ?= erlang:function_exported(?MODULE, TestCase, 0),
        {Key, Val} ?= proplists:lookup(Key, ?MODULE:TestCase()),
        Val
    else
        _ -> Default
    end.

connector_resource_id(Config) ->
    emqx_bridge_v2_testlib:connector_resource_id(Config).

create_connector_api(TCConfig, Overrides) ->
    emqx_bridge_v2_testlib:simplify_result(
        emqx_bridge_v2_testlib:create_connector_api(TCConfig, Overrides)
    ).

update_source_api(Config, Overrides) ->
    emqx_bridge_v2_testlib:update_bridge_api2(Config, Overrides).

update_connector_api(TCConfig, Overrides) ->
    #{
        connector_type := Type,
        connector_name := Name,
        connector_config := Cfg0
    } =
        emqx_bridge_v2_testlib:get_common_values_with_configs(TCConfig),
    Cfg = emqx_utils_maps:deep_merge(Cfg0, Overrides),
    emqx_bridge_v2_testlib:simplify_result(
        emqx_bridge_v2_testlib:update_connector_api(Name, Type, Cfg)
    ).

get_connector_api(TCConfig) ->
    #{connector_type := Type, connector_name := Name} =
        emqx_bridge_v2_testlib:get_common_values(TCConfig),
    emqx_bridge_v2_testlib:simplify_result(
        emqx_bridge_v2_testlib:get_connector_api(Type, Name)
    ).

create_source_api(Config, Overrides) ->
    emqx_bridge_v2_testlib:create_source_api(Config, Overrides).

delete_source_api(TCConfig) ->
    #{type := Type, name := Name} = emqx_bridge_v2_testlib:get_common_values(TCConfig),
    Opts = #{query_params => #{<<"also_delete_dep_actions">> => <<"true">>}},
    emqx_bridge_v2_testlib:delete_kind_api(source, Type, Name, Opts).

get_source_api(TCConfig) ->
    #{type := Type, name := Name} =
        emqx_bridge_v2_testlib:get_common_values(TCConfig),
    emqx_bridge_v2_testlib:simplify_result(
        emqx_bridge_v2_testlib:get_source_api(Type, Name)
    ).

get_source_metrics_api(Config) ->
    emqx_bridge_v2_testlib:get_source_metrics_api(
        Config
    ).

simple_create_rule_api(TCConfig) ->
    emqx_bridge_v2_testlib:simple_create_rule_api(TCConfig).

start_client(TCConfigOrNode) ->
    start_client(TCConfigOrNode, _Opts = #{}).

start_client(TCConfig, Opts) when is_list(TCConfig) ->
    case get_config(nodes, TCConfig, undefined) of
        [N | _] ->
            start_client(N, Opts);
        _ ->
            start_client(node(), Opts)
    end;
start_client(Node, Opts) when is_atom(Node) ->
    Port = emqx_cth_cluster:get_tcp_mqtt_port(Node),
    {ok, C} = emqtt:start_link(Opts#{port => Port, proto_ver => v5}),
    on_exit(fun() -> catch emqtt:stop(C) end),
    {ok, _} = emqtt:connect(C),
    C.

setup_auth_header(TCConfig) ->
    case get_config(nodes, TCConfig, undefined) of
        [N1 | _] ->
            Fun = fun() -> ?ON(N1, emqx_mgmt_api_test_util:auth_header_()) end,
            emqx_bridge_v2_testlib:set_auth_header_getter(Fun);
        _ ->
            ok
    end.

clean_start_of(TCConfig) ->
    emqx_common_test_helpers:get_matrix_prop(
        TCConfig, [?clean_start, ?unclean_start], ?clean_start
    ).

proto_ver_of(TCConfig) ->
    emqx_common_test_helpers:get_matrix_prop(TCConfig, [?proto_v3, ?proto_v5], ?proto_v5).

create_connector_with_session(TCConfig, ClientId) ->
    NodeBin = atom_to_binary(node()),
    {201, #{<<"status">> := <<"connected">>}} = create_connector_api(TCConfig, #{
        <<"clean_start">> => false,
        <<"proto_ver">> => <<"v3">>,
        <<"static_clientids">> => [#{<<"node">> => NodeBin, <<"ids">> => [ClientId]}]
    }),
    on_exit(fun() -> emqx_cm:kick_session(ClientId) end),
    ok.

%% Removes the bridges from their connectors while the node is not ready, as
%% `stop_apps/0' does, then stops the connector, which closes the connection to the
%% remote broker.
stop_bridges_as_on_shutdown(TCConfig) ->
    stop_bridges_as_on_shutdown(node(), TCConfig).

stop_bridges_as_on_shutdown(Node, TCConfig) ->
    ConnResId = connector_resource_id(TCConfig),
    on_exit(fun() -> ?ON(Node, emqx_node_readiness:mark_ready()) end),
    on_exit(fun() -> ?ON(Node, application:ensure_all_started(emqx_bridge)) end),
    ?ON(Node, begin
        ok = emqx_node_readiness:mark_not_ready(),
        ok = application:stop(emqx_bridge),
        ?retry(
            100,
            20,
            ?assertMatch(
                {ok, _, #{added_channels := Channels}} when map_size(Channels) =:= 0,
                emqx_resource_manager:lookup(ConnResId)
            )
        ),
        ok = emqx_resource_manager:stop(ConnResId)
    end).

%% The node must be ready before the connector starts when it is also the remote broker:
%% a node refuses connections while it is not ready.
restart_bridges(TCConfig) ->
    restart_bridges(node(), TCConfig).

restart_bridges(Node, TCConfig) ->
    ConnResId = connector_resource_id(TCConfig),
    ?ON(Node, begin
        ok = emqx_node_readiness:mark_ready(),
        {ok, _} = application:ensure_all_started(emqx_bridge),
        ok = emqx_resource_manager:start(ConnResId, #{})
    end),
    ?retry(
        200,
        10,
        ?assertMatch({200, #{<<"status">> := <<"connected">>}}, get_connector_api(TCConfig))
    ).

%%------------------------------------------------------------------------------
%% Test cases
%%------------------------------------------------------------------------------

t_start_stop(TCConfig) when is_list(TCConfig) ->
    emqx_bridge_v2_testlib:t_start_stop(TCConfig, mqtt_connector_stopped).

t_on_get_status(TCConfig) when is_list(TCConfig) ->
    emqx_bridge_v2_testlib:t_on_get_status(TCConfig).

t_consume(TCConfig) when is_list(TCConfig) ->
    #{<<"parameters">> := #{<<"topic">> := RemoteTopic}} =
        get_config(source_config, TCConfig),
    Payload = <<"hello">>,
    ProduceFn = fun() ->
        emqx:publish(emqx_message:make(RemoteTopic, Payload))
    end,
    CheckFn = fun(Message) ->
        ?assertMatch(#{topic := RemoteTopic, payload := Payload}, Message)
    end,
    Opts = #{
        produce_fn => ProduceFn,
        check_fn => CheckFn,
        produce_tracepoint => ?match_event(#{?snk_kind := "mqtt_ingress_processed_message"})
    },
    emqx_bridge_v2_testlib:t_consume(TCConfig, Opts).

t_mqtt_conn_bridge_ingress_full_context(TCConfig) ->
    {201, _} = create_connector_api(TCConfig, #{}),
    {201, #{<<"parameters">> := #{<<"topic">> := RemoteTopic}}} =
        create_source_api(TCConfig, #{}),
    #{id := RuleId, topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    C = start_client(TCConfig),
    {ok, _, [_]} = emqtt:subscribe(C, RepublishTopic, [{qos, 2}]),
    emqtt:publish(C, RemoteTopic, #{'User-Property' => [{<<"a">>, <<"b">>}]}, <<"hello">>, [
        {qos, 1}
    ]),
    {publish, #{payload := PayloadBin}} = ?assertReceive({publish, _}),
    ?assertMatch(
        #{
            <<"dup">> := false,
            <<"id">> := _,
            <<"message_received_at">> := _,
            <<"payload">> := <<"hello">>,
            <<"pub_props">> := #{<<"User-Property">> := #{<<"a">> := <<"b">>}},
            <<"qos">> := 1,
            <<"retain">> := false,
            <<"server">> := <<"127.0.0.1:1883">>,
            <<"topic">> := RemoteTopic
        },
        emqx_utils_json:decode(PayloadBin)
    ),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"matched">> := 0,
                <<"received">> := 1,
                <<"failed">> := 0,
                <<"success">> := 0
            }
        }},
        get_source_metrics_api(TCConfig)
    ),
    ?assertMatch(
        #{
            counters := #{
                'matched' := 1,
                'passed' := 1,
                'failed' := 0,
                'failed.exception' := 0,
                'failed.no_result' := 0,
                'actions.total' := 1,
                'actions.success' := 1,
                'actions.failed' := 0,
                'actions.failed.out_of_service' := 0,
                'actions.failed.unknown' := 0
            }
        },
        emqx_bridge_v2_testlib:get_rule_metrics(RuleId)
    ),
    ok.

t_mqtt_conn_bridge_ingress_shared_subscription(TCConfig) ->
    PoolSize = 4,
    {201, _} = create_connector_api(TCConfig, #{
        <<"pool_size">> => PoolSize
    }),
    RemoteTopic = <<"remote/topic">>,
    {201, _} =
        create_source_api(TCConfig, #{
            <<"parameters">> => #{
                <<"topic">> => iolist_to_binary(["$share/ingress/", RemoteTopic, "/#"]),
                <<"qos">> => 1
            }
        }),
    #{topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    C = start_client(TCConfig),
    {ok, _, [_]} = emqtt:subscribe(C, RepublishTopic, [{qos, 2}]),

    Ns = lists:seq(1, 10),
    emqx_utils:pforeach(
        fun emqx:publish/1,
        [emqx_message:make(RemoteTopic, <<>>) || _ <- Ns]
    ),
    lists:foreach(fun(_) -> ?assertReceive({publish, _}) end, Ns),
    ?assertEqual(
        PoolSize,
        length(emqx_shared_sub:subscribers(<<"ingress">>, <<RemoteTopic/binary, "/#">>))
    ),
    ok.

-doc "MQTT ingress dispatches queue deliveries by Subscription Identifier.".
t_mqtt_conn_bridge_ingress_subid_dispatch(TCConfig) ->
    {201, _} = create_connector_api(TCConfig, #{}),
    {201, _} =
        create_source_api(TCConfig, #{
            <<"parameters">> => #{
                <<"topic">> => <<"$queue/orders/t/#">>,
                <<"qos">> => 1
            }
        }),
    ConnResId = connector_resource_id(TCConfig),
    {ok, _, #{state := #{installed_channels := InstalledChannels}}} =
        emqx_resource:get_instance(ConnResId),
    ?assertMatch(
        [
            #{
                remote := #{topic := <<"$queue/orders/t/#">>},
                ingress_list := [
                    #{
                        remote := #{topic := <<"$queue/orders/t/#">>},
                        subscription_id := 1
                    }
                ]
            }
        ],
        maps:values(InstalledChannels)
    ),
    #{topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    C = start_client(TCConfig),
    {ok, _, [_]} = emqtt:subscribe(C, RepublishTopic, [{qos, 1}]),
    {ok, _} = emqtt:publish(C, <<"orders/t/1">>, <<"hello">>, [{qos, 1}]),
    {publish, #{topic := RepublishTopic, payload := PayloadBin}} =
        ?assertReceive({publish, _}, 3_000),
    ?assertMatch(#{<<"payload">> := <<"hello">>}, emqx_utils_json:decode(PayloadBin)),
    ?assertNotReceive({publish, _}),
    ok.

-doc "MQTT ingress rejects queue subscriptions when Subscription Identifiers are unavailable.".
t_mqtt_conn_bridge_rejects_queue_source_without_subscription_identifier(TCConfig) ->
    {201, _} = create_connector_api(TCConfig, #{
        <<"proto_ver">> => <<"v3">>
    }),
    {400, #{
        <<"message">> := #{
            <<"kind">> := <<"validation_error">>,
            <<"reason">> := <<"queue subscriptions require connector proto_ver = v5">>
        }
    }} =
        create_source_api(TCConfig, #{
            <<"parameters">> => #{
                <<"topic">> => <<"$queue/orders/t/#">>,
                <<"qos">> => 1
            }
        }),
    ok.

-doc "MQTT ingress retries normal topic subscriptions without Subscription Identifier on SUBACK 0xA1.".
t_mqtt_conn_bridge_ingress_retries_without_subid_on_a1() ->
    [{matrix, true}].
t_mqtt_conn_bridge_ingress_retries_without_subid_on_a1(matrix) ->
    [[?cluster]];
t_mqtt_conn_bridge_ingress_retries_without_subid_on_a1(TCConfig) ->
    Self = self(),
    Nodes = get_config(nodes, TCConfig),
    on_exit(fun() -> ?ON_ALL(Nodes, meck:unload([emqtt])) end),
    MeckResults =
        ?ON_ALL(
            Nodes,
            begin
                ok = meck:new(emqtt, [passthrough, no_link, no_history]),
                ok = meck:expect(
                    emqtt,
                    subscribe,
                    fun(Pid, Props, Topic, Opts) ->
                        case maps:is_key('Subscription-Identifier', Props) of
                            true ->
                                Self ! subscribe_with_subid,
                                {ok, #{}, [?RC_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED]};
                            false ->
                                Self ! subscribe_without_subid,
                                meck:passthrough([Pid, Props, Topic, Opts])
                        end
                    end
                ),
                ok
            end
        ),
    ?assert(lists:all(fun(Result) -> Result =:= {ok, ok} end, MeckResults)),

    [N1 | _] = Nodes,
    Port = emqx_cth_cluster:get_tcp_mqtt_port(N1),
    {201, _} = create_connector_api(TCConfig, #{
        <<"proto_ver">> => <<"v5">>,
        <<"server">> => <<"127.0.0.1:", (integer_to_binary(Port))/binary>>
    }),
    {201, #{<<"status">> := <<"connected">>, <<"parameters">> := #{<<"topic">> := RemoteTopic}}} =
        create_source_api(TCConfig, #{<<"parameters">> => #{<<"qos">> => 1}}),
    #{topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    Sub = start_client(TCConfig),
    {ok, _, [_]} = emqtt:subscribe(Sub, RepublishTopic, [{qos, 2}]),
    Pub = start_client(TCConfig),
    {ok, _} = emqtt:publish(Pub, RemoteTopic, <<"hello">>, [{qos, 1}]),
    ?assertReceivePublish(
        #{
            topic := RepublishTopic,
            payload := #{<<"payload">> := <<"hello">>}
        },
        true,
        #{republish_topic => RepublishTopic},
        3_000
    ),
    ?assertReceive(subscribe_with_subid, 1_000),
    ?assertReceive(subscribe_without_subid, 1_000),
    ok.

t_mqtt_conn_bridge_ingress_downgrades_qos_2(TCConfig) ->
    {201, _} = create_connector_api(TCConfig, #{}),
    {201, #{<<"parameters">> := #{<<"topic">> := RemoteTopic}}} =
        create_source_api(TCConfig, #{<<"parameters">> => #{<<"qos">> => 2}}),
    #{topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    C = start_client(TCConfig),
    {ok, _, [_]} = emqtt:subscribe(C, RepublishTopic, [{qos, 2}]),
    emqtt:publish(C, RemoteTopic, <<"hey">>, [{qos, 2}]),
    {publish, #{payload := PayloadBin}} = ?assertReceive({publish, _}),
    ?assertMatch(#{<<"qos">> := 1}, emqx_utils_json:decode(PayloadBin)),
    ok.

t_static_clientids() ->
    [{matrix, true}].
t_static_clientids(matrix) ->
    [[?cluster]];
t_static_clientids(TCConfig) ->
    [N1, N2, N3] = Nodes = get_config(nodes, TCConfig),
    [N1Bin, N2Bin, N3Bin] = lists:map(fun atom_to_binary/1, Nodes),
    Port = emqx_cth_cluster:get_tcp_mqtt_port(N1),
    ct:pal("creating connector"),
    {201, _} = create_connector_api(TCConfig, #{
        <<"server">> => <<"127.0.0.1:", (integer_to_binary(Port))/binary>>,
        <<"static_clientids">> =>
            [
                #{<<"node">> => N1Bin, <<"ids">> => []},
                #{<<"node">> => N2Bin, <<"ids">> => [<<"1">>, <<"3">>]},
                #{<<"node">> => N3Bin, <<"ids">> => [<<"2">>]}
            ]
    }),

    %% Nodes without any workers should report as disconnected.
    ct:pal("checking connector health"),
    ?retry(
        500,
        10,
        ?assertMatch(
            {200, #{
                <<"status">> := <<"inconsistent">>,
                <<"node_status">> := [
                    #{
                        <<"status">> := <<"disconnected">>,
                        <<"status_reason">> := <<"{unhealthy_target,", _/binary>>
                    },
                    #{<<"status">> := <<"connected">>},
                    #{<<"status">> := <<"connected">>}
                ]
            }},
            get_connector_api(TCConfig)
        )
    ),
    ConnResId = connector_resource_id(TCConfig),
    GetWorkerClientids = fun() ->
        Clientids = lists:map(
            fun({_WorkerId, WorkerPid}) ->
                {ok, Client} = ecpool_worker:client(WorkerPid),
                Info = emqtt:info(Client),
                proplists:get_value(clientid, Info)
            end,
            ecpool:workers(ConnResId)
        ),
        lists:sort(Clientids)
    end,
    ?assertEqual([], ?ON(N1, GetWorkerClientids())),
    ?assertEqual([<<"1">>, <<"3">>], ?ON(N2, GetWorkerClientids())),
    ?assertEqual([<<"2">>], ?ON(N3, GetWorkerClientids())),

    %% Sources using this connector should be created just fine as well
    ct:pal("creating source"),
    {201, #{<<"parameters">> := #{<<"topic">> := RemoteTopic}}} = create_source_api(TCConfig, #{}),
    ct:pal("checking source health"),
    ?retry(
        500,
        10,
        ?assertMatch(
            {200, #{
                <<"status">> := <<"inconsistent">>,
                <<"node_status">> := [
                    #{<<"status">> := <<"disconnected">>},
                    #{<<"status">> := <<"connected">>},
                    #{<<"status">> := <<"connected">>}
                ]
            }},
            get_source_api(TCConfig)
        )
    ),

    ct:pal("creating rule"),
    #{topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    C0 = start_client(N1),
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(C0, RepublishTopic, ?QOS_1),
    Clients = lists:map(fun start_client/1, Nodes),
    emqx_cth_cluster:sync_routes(Nodes, 10_000),

    ct:pal("publishing messages"),
    lists:foreach(
        fun({N, C}) ->
            {ok, _} = emqtt:publish(C, RemoteTopic, integer_to_binary(N), ?QOS_1)
        end,
        lists:enumerate(Clients)
    ),
    %% We've sent 3 messages (one for each node), and each node with a static clientid
    %% forwards the messages it receives to the control subscriber `C0'.
    NumClients = length(Nodes),
    NodesWithClientids = 2,
    ExpectedPublishes = NumClients * NodesWithClientids,
    Publishes0 = emqx_common_test_helpers:wait_publishes(ExpectedPublishes, 1_000),
    Publishes =
        maps:groups_from_list(
            fun(#{<<"node">> := N}) -> N end,
            fun(#{<<"payload">> := P}) -> P end,
            lists:map(
                fun(#{payload := P}) -> emqx_utils_json:decode(P) end,
                Publishes0
            )
        ),
    #{N2Bin := Msgs2, N3Bin := Msgs3} = Publishes,
    ?assertEqual([<<"1">>, <<"2">>, <<"3">>], lists:sort(Msgs2)),
    ?assertEqual([<<"1">>, <<"2">>, <<"3">>], lists:sort(Msgs3)),
    ?assertEqual([], emqx_common_test_helpers:wait_publishes(10, 100)),
    ?retry(
        500,
        10,
        ?assertMatch(
            {200, #{
                <<"metrics">> := #{<<"received">> := 6},
                <<"node_metrics">> := [
                    #{<<"metrics">> := #{<<"received">> := 0}},
                    #{<<"metrics">> := #{<<"received">> := 3}},
                    #{<<"metrics">> := #{<<"received">> := 3}}
                ]
            }},
            get_source_metrics_api(TCConfig)
        )
    ),

    ok.

t_connect_with_more_clients_than_the_broker_accepts(TCConfig) ->
    OrgConf = emqx_mgmt_listeners_conf:get_raw(tcp, default),
    on_exit(fun() ->
        emqx_mgmt_listeners_conf:update(tcp, default, OrgConf)
    end),
    NewConf = OrgConf#{<<"max_connections">> => 3},
    {ok, _} = emqx_mgmt_listeners_conf:update(tcp, default, NewConf),
    ?check_trace(
        #{timetrap => 10_000},
        begin
            %% The listener rejects the extra connections, so the pool cannot be
            %% started and the reason is the connection error itself.  It is not
            %% explained as a listener capacity problem: the connector cannot know
            %% why the peer closed the connection.
            ?assertMatch(
                {201, #{
                    <<"status">> := <<"disconnected">>,
                    <<"status_reason">> := <<"tcp_closed">>
                }},
                create_connector_api(
                    TCConfig,
                    #{<<"pool_size">> => 100}
                )
            ),
            ?block_until(#{?snk_kind := emqx_bridge_mqtt_connector_tcp_closed}),
            ?assertMatch(
                {200, #{
                    <<"status">> := <<"disconnected">>,
                    <<"status_reason">> := <<"tcp_closed">>
                }},
                get_connector_api(TCConfig)
            ),
            ok
        end,
        fun(Trace) ->
            ?assertMatch([_ | _], ?of_kind(emqx_bridge_mqtt_connector_tcp_closed, Trace)),
            ok
        end
    ),
    ok.

t_shared_subscription(TCConfig) ->
    {201, _} = create_connector_api(TCConfig, #{<<"pool_size">> => 1}),
    SharedTopic1 = <<"$share/t/test/#">>,
    {201, _} =
        create_source_api(TCConfig, #{
            <<"parameters">> => #{
                <<"topic">> => SharedTopic1
            }
        }),
    #{topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    Client = start_client(TCConfig),
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(Client, RepublishTopic, [{qos, 1}]),

    %% Check that it's working as intended.
    PublishTopic = <<"test/1">>,
    {ok, _} = emqtt:publish(Client, PublishTopic, <<"1">>, [{qos, 1}]),
    {publish, #{payload := PayloadBin1}} = ?assertReceive({publish, _}),
    ?assertMatch(#{<<"payload">> := <<"1">>}, emqx_utils_json:decode(PayloadBin1)),
    ?assertNotReceive({publish, _}),

    %% Update the shared subscription; should still republish only one message.
    SharedTopic2 = <<"$share/t/test/1">>,
    {200, _} = update_source_api(TCConfig, #{
        <<"parameters">> => #{
            <<"topic">> => SharedTopic2
        }
    }),

    {ok, _} = emqtt:publish(Client, PublishTopic, <<"2">>, [{qos, 1}]),
    {publish, #{payload := PayloadBin2}} = ?assertReceive({publish, _}),
    ?assertMatch(#{<<"payload">> := <<"2">>}, emqx_utils_json:decode(PayloadBin2)),
    ?assertNotReceive({publish, _}),

    ok.

%% Verifies that we re-subscribe source topics when reconnecting after a connection
%% failure that happens before connector health check can catch it.
t_resubscribe_on_fast_failure() ->
    [{matrix, true}].
t_resubscribe_on_fast_failure(matrix) ->
    [
        [?cluster, ProtoVer, CleanStart]
     || ProtoVer <- [?proto_v3, ?proto_v5],
        CleanStart <- [?clean_start, ?unclean_start]
    ];
t_resubscribe_on_fast_failure(TCConfig) when is_list(TCConfig) ->
    CleanStart =
        case clean_start_of(TCConfig) of
            ?clean_start -> true;
            ?unclean_start -> false
        end,
    ProtoVer =
        case proto_ver_of(TCConfig) of
            ?proto_v3 -> <<"v3">>;
            ?proto_v5 -> <<"v5">>
        end,
    SupportsQueueSubscription = proto_ver_of(TCConfig) =:= ?proto_v5,
    TopicA =
        case SupportsQueueSubscription of
            true -> <<"$queue/t/#">>;
            false -> <<"t/#">>
        end,
    #{<<"pool_size">> := PoolSize} = get_config(connector_config, TCConfig),
    [N1 | _] = Nodes = get_config(nodes, TCConfig),
    ?ON(N1, emqx_logger:set_log_level(debug)),
    NumNodes = length(Nodes),
    SourceNSpecs = emqx_cth_cluster:mk_nodespecs(
        [
            {source1, #{
                role => core,
                apps => [
                    emqx,
                    {emqx_conf,
                        "log.console.level = debug\n"
                        "log.console.enable = true"},
                    emqx_connector,
                    emqx_bridge_mqtt,
                    emqx_bridge
                ],
                base_port => 20100
            }}
        ],
        #{work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, TCConfig)}
    ),
    [Source] = emqx_cth_cluster:start(SourceNSpecs),
    on_exit(fun() -> emqx_cth_cluster:stop([Source]) end),

    Port = emqx_cth_cluster:get_tcp_mqtt_port(Source),
    {201, #{<<"status">> := <<"connected">>}} = create_connector_api(TCConfig, #{
        <<"server">> => <<"127.0.0.1:", (integer_to_binary(Port))/binary>>,
        <<"proto_ver">> => ProtoVer,
        <<"clean_start">> => CleanStart,
        <<"resource_opts">> => #{<<"health_check_interval">> => <<"10m">>}
    }),
    %% Let's create two sources; their reconnect should be independent.
    SourceNameA = <<"a">>,
    SourceNameB = <<"b">>,
    TCConfigA = lists:keyreplace(source_name, 1, TCConfig, {source_name, SourceNameA}),
    TCConfigB = lists:keyreplace(source_name, 1, TCConfig, {source_name, SourceNameB}),
    {201, #{<<"status">> := <<"connected">>}} =
        create_source_api(TCConfigA, #{
            <<"parameters">> => #{
                <<"topic">> => TopicA,
                <<"qos">> => 1
            },
            <<"resource_opts">> => #{<<"health_check_interval">> => <<"10m">>}
        }),
    {201, #{<<"status">> := <<"connected">>}} =
        create_source_api(TCConfigB, #{
            <<"parameters">> => #{
                <<"topic">> => <<"u/#">>,
                <<"qos">> => 1
            },
            <<"resource_opts">> => #{<<"health_check_interval">> => <<"10m">>}
        }),
    #{topic := RepublishTopicA} = simple_create_rule_api(TCConfigA),
    #{topic := RepublishTopicB} = simple_create_rule_api(TCConfigB),
    Sub = start_client(N1),
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(Sub, RepublishTopicA, ?QOS_1),
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(Sub, RepublishTopicB, ?QOS_1),
    %% Every bridge node can republish to the subscriber on N1.
    ok = emqx_cth_cluster:sync_routes(Nodes, 10_000),
    Pub1 = start_client(Source),
    emqtt:publish(Pub1, <<"t/a">>, <<"1">>),
    emqtt:publish(Pub1, <<"u/a">>, <<"2">>),
    %% Sanity check: sources should be working.
    case SupportsQueueSubscription of
        true ->
            ?assertReceivePublish(
                #{
                    payload := #{<<"payload">> := <<"1">>},
                    topic := RepublishTopicA
                }
            );
        false ->
            lists:foreach(
                fun(_) ->
                    ?assertReceivePublish(
                        #{
                            payload := #{<<"payload">> := <<"1">>},
                            topic := RepublishTopicA
                        }
                    )
                end,
                lists:seq(1, NumNodes)
            )
    end,
    %% We receive this multiple times because it's an ordinary subscription, so each node
    %% receives and forwards it.
    lists:foreach(
        fun(_) ->
            ?assertReceivePublish(
                #{
                    payload := #{<<"payload">> := <<"2">>},
                    topic := RepublishTopicB
                }
            )
        end,
        lists:seq(1, NumNodes)
    ),
    emqtt:stop(Pub1),

    %% Now, we restart the source's node.  The health check interval is large enough so
    %% that it doesn't "notice" that the connection went down.
    ct:pal("Restarting source node (1)"),
    {ok, SRef0} = snabbkaffe:subscribe(
        ?match_event(#{?snk_kind := "mqtt_source_reconnected"}),
        %% Every cluster node runs 2 sources with PoolSize workers each, and
        %% every worker emits the event after it resubscribed. Waiting for
        %% fewer events lets the publishes below race the remaining
        %% subscriptions, and the QoS 1 messages are lost.
        NumNodes * 2 * PoolSize,
        %% Timeout
        30_000
    ),
    [Source] = emqx_cth_cluster:restart(SourceNSpecs),

    %% Source should recover.
    {ok, _} = snabbkaffe:receive_events(SRef0),
    ct:pal("Restarted source node (1)"),

    Pub2 = start_client(Source),
    emqtt:publish(Pub2, <<"t/a">>, <<"3">>, [{qos, 1}]),
    emqtt:publish(Pub2, <<"u/a">>, <<"4">>, [{qos, 1}]),
    emqtt:stop(Pub2),

    case SupportsQueueSubscription of
        true ->
            ?assertReceivePublish(
                #{
                    payload := #{<<"payload">> := <<"3">>},
                    topic := RepublishTopicA
                },
                true,
                #{},
                3_000
            );
        false ->
            lists:foreach(
                fun(_) ->
                    ?assertReceivePublish(
                        #{
                            payload := #{<<"payload">> := <<"3">>},
                            topic := RepublishTopicA
                        },
                        true,
                        #{},
                        3_000
                    )
                end,
                lists:seq(1, NumNodes)
            )
    end,
    lists:foreach(
        fun(N) ->
            ct:pal("expecting B message ~b", [N]),
            ?assertReceivePublish(
                #{
                    payload := #{<<"payload">> := <<"4">>},
                    topic := RepublishTopicB
                },
                true,
                #{},
                3_000
            )
        end,
        lists:seq(1, NumNodes)
    ),

    %% Remove one of the sources and restart again.  Removing the reconnect callback of
    %% one shouldn't affect the other.
    ct:pal("Deleting source"),
    {204, _} = delete_source_api(TCConfigB),

    ct:pal("Restarting source node (2)"),
    {ok, SRef1} = snabbkaffe:subscribe(
        ?match_event(#{?snk_kind := "mqtt_source_reconnected"}),
        %% 1 remaining source (B is deleted), PoolSize workers per node.
        NumNodes * 1 * PoolSize,
        %% Timeout
        30_000
    ),
    [Source] = emqx_cth_cluster:restart(SourceNSpecs),
    {ok, _} = snabbkaffe:receive_events(SRef1),
    ct:pal("Restarted source node (2)"),

    Pub3 = start_client(Source),
    emqtt:publish(Pub3, <<"t/a">>, <<"5">>),
    emqtt:publish(Pub3, <<"u/a">>, <<"6">>),
    emqtt:stop(Pub3),

    case SupportsQueueSubscription of
        true ->
            ?assertReceivePublish(
                #{
                    payload := #{<<"payload">> := <<"5">>},
                    topic := RepublishTopicA
                },
                true,
                #{},
                3_000
            );
        false ->
            lists:foreach(
                fun(_) ->
                    ?assertReceivePublish(
                        #{
                            payload := #{<<"payload">> := <<"5">>},
                            topic := RepublishTopicA
                        },
                        true,
                        #{},
                        3_000
                    )
                end,
                lists:seq(1, NumNodes)
            )
    end,
    ?assertNotReceive({publish, _}),

    ok.

-doc """
Verifies the following scenario:

1) Create a connector, source and rule pointing to a toxiproxy server, which can point to
   the broker itself.
2) Cut the connection with toxiproxy.
3) Send a few QoS 1 messages to the source’s topic.
4) Wait for 2 connector health checks, so that the connector state is wiped out by the
   resource manager restart attempts.
5) Restore the connection in toxiproxy.

When connection is reestablished, the messages that were queued up in the connector's
session should trigger the rule actions.
""".
t_reconnect_with_session() ->
    [{matrix, true}].
t_reconnect_with_session(matrix) ->
    [[?local, ?proto_v3, ?unclean_start]];
t_reconnect_with_session(TCConfig) when is_list(TCConfig) ->
    ProxyName = <<"mqtt_self_tcp">>,
    ProxyHost = "toxiproxy",
    ProxyPort = 8474,
    emqx_common_test_helpers:reset_proxy(ProxyHost, ProxyPort),

    NodeBin = atom_to_binary(node()),
    ClientId = atom_to_binary(?FUNCTION_NAME),
    ProtoVer = <<"v3">>,
    {201, #{<<"status">> := <<"connected">>}} = create_connector_api(TCConfig, #{
        <<"server">> => <<"toxiproxy:1883">>,
        <<"clean_start">> => false,
        <<"proto_ver">> => ProtoVer,
        <<"static_clientids">> => [#{<<"node">> => NodeBin, <<"ids">> => [ClientId]}],
        <<"resource_opts">> => #{
            %% Quick interval so we can wait for a couple attempts before proceeding.
            <<"health_check_interval">> => <<"200ms">>
        }
    }),
    {201, #{<<"parameters">> := #{<<"topic">> := RemoteTopic}}} =
        create_source_api(TCConfig, #{}),
    #{id := RuleId, topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    C = start_client(TCConfig),
    {ok, _, [_]} = emqtt:subscribe(C, RepublishTopic, [{qos, 2}]),
    %% Sanity check: source is initially working fine.
    emqx:publish(emqx_message:make(RemoteTopic, <<"1">>)),
    ?assertReceivePublish(#{payload := #{<<"payload">> := <<"1">>}}),

    %% Cut the connection
    on_exit(fun() -> emqx_common_test_helpers:reset_proxy(ProxyHost, ProxyPort) end),
    {ok, _} = emqx_common_test_helpers:enable_failure(down, ProxyName, ProxyHost, ProxyPort),

    %% Enqueue some messages into the session.
    lists:foreach(
        fun(N) ->
            Payload = integer_to_binary(N),
            emqx:publish(emqx_message:make(<<"me">>, 1, RemoteTopic, Payload))
        end,
        lists:seq(2, 4)
    ),

    %% Wait for at least 2 health checks.
    ct:sleep(2 * 200 + 100),
    ?retry(
        200,
        10,
        ?assertMatch(
            {200, #{<<"status">> := <<"disconnected">>}},
            get_connector_api(TCConfig)
        )
    ),
    ?assertMatch(
        #{
            counters := #{
                %% only the smoke test message
                'matched' := 1,
                'passed' := 1,
                'failed' := 0,
                'failed.exception' := 0,
                'failed.no_result' := 0,
                'actions.total' := 1,
                'actions.success' := 1,
                'actions.failed' := 0,
                'actions.failed.out_of_service' := 0,
                'actions.failed.unknown' := 0
            }
        },
        emqx_bridge_v2_testlib:get_rule_metrics(RuleId)
    ),

    %% Restore connection.  Should trigger rule actions.
    {ok, _} = emqx_common_test_helpers:heal_failure(down, ProxyName, ProxyHost, ProxyPort),

    ?retry(
        200,
        10,
        ?assertMatch(
            {200, #{<<"status">> := <<"connected">>}},
            get_connector_api(TCConfig)
        )
    ),
    ?retry(
        500,
        10,
        ?assertMatch(
            #{
                counters := #{
                    'matched' := 4,
                    'passed' := 4,
                    'failed' := 0,
                    'failed.exception' := 0,
                    'failed.no_result' := 0,
                    'actions.total' := 4,
                    'actions.success' := 4,
                    'actions.failed' := 0,
                    'actions.failed.out_of_service' := 0,
                    'actions.failed.unknown' := 0
                }
            },
            emqx_bridge_v2_testlib:get_rule_metrics(RuleId)
        )
    ),
    ?assertReceivePublish(#{payload := #{<<"payload">> := <<"2">>}}),
    ?assertReceivePublish(#{payload := #{<<"payload">> := <<"3">>}}),
    ?assertReceivePublish(#{payload := #{<<"payload">> := <<"4">>}}),

    ok.

-doc """
With `clean_start = false`, stopping the node leaves the source's subscription in the
remote session, so messages published while the node is down reach the rule once the
source's bridges and connector start again.  Deleting the source on a ready node
unsubscribes.
""".
t_shutdown_keeps_remote_subscription() ->
    [{matrix, true}].
t_shutdown_keeps_remote_subscription(matrix) ->
    [[?local, ?proto_v3, ?unclean_start]];
t_shutdown_keeps_remote_subscription(TCConfig) when is_list(TCConfig) ->
    ok = create_connector_with_session(TCConfig, atom_to_binary(?FUNCTION_NAME)),
    {201, #{<<"parameters">> := #{<<"topic">> := RemoteTopic}}} =
        create_source_api(TCConfig, #{}),
    #{id := RuleId, topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    C = start_client(TCConfig),
    {ok, _, [_]} = emqtt:subscribe(C, RepublishTopic, [{qos, 2}]),
    emqx:publish(emqx_message:make(RemoteTopic, <<"1">>)),
    ?assertReceivePublish(#{payload := #{<<"payload">> := <<"1">>}}),

    ok = stop_bridges_as_on_shutdown(TCConfig),
    SubscribersWhileDown = emqx_broker:subscribers(RemoteTopic),
    lists:foreach(
        fun(N) ->
            emqx:publish(emqx_message:make(<<"me">>, 1, RemoteTopic, integer_to_binary(N)))
        end,
        lists:seq(2, 4)
    ),
    restart_bridges(TCConfig),

    ?assertMatch([_], SubscribersWhileDown),
    ?assertReceivePublish(#{payload := #{<<"payload">> := <<"2">>}}),
    ?assertReceivePublish(#{payload := #{<<"payload">> := <<"3">>}}),
    ?assertReceivePublish(#{payload := #{<<"payload">> := <<"4">>}}),
    ?retry(
        200,
        10,
        ?assertMatch(
            #{counters := #{'matched' := 4, 'actions.success' := 4}},
            emqx_bridge_v2_testlib:get_rule_metrics(RuleId)
        )
    ),

    {204, _} = delete_source_api(TCConfig),
    ?retry(200, 10, ?assertEqual([], emqx_broker:subscribers(RemoteTopic))),
    ok.

-doc """
With `clean_start = false` and no other cluster node running, stopping the node also
leaves a shared subscription in the remote session, so a message published to the shared
topic while the node is down reaches the rule once the source's bridges and connector
start again.  Deleting the source on a ready node unsubscribes.
""".
t_shutdown_keeps_shared_subscription() ->
    [{matrix, true}].
t_shutdown_keeps_shared_subscription(matrix) ->
    [[?local, ?proto_v3, ?unclean_start]];
t_shutdown_keeps_shared_subscription(TCConfig) when is_list(TCConfig) ->
    ok = create_connector_with_session(TCConfig, atom_to_binary(?FUNCTION_NAME)),
    Topic = <<"remote/shared">>,
    {201, _} = create_source_api(TCConfig, #{
        <<"parameters">> => #{<<"topic">> => <<"$share/g/", Topic/binary>>}
    }),
    #{topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    C = start_client(TCConfig),
    {ok, _, [_]} = emqtt:subscribe(C, RepublishTopic, [{qos, 2}]),

    ok = stop_bridges_as_on_shutdown(TCConfig),
    SubscribersWhileDown = emqx_shared_sub:subscribers(<<"g">>, Topic),
    emqx:publish(emqx_message:make(<<"me">>, 1, Topic, <<"1">>)),
    restart_bridges(TCConfig),

    ?assertMatch([_], SubscribersWhileDown),
    ?assertReceivePublish(#{payload := #{<<"payload">> := <<"1">>}}),

    {204, _} = delete_source_api(TCConfig),
    ?retry(200, 10, ?assertEqual([], emqx_shared_sub:subscribers(<<"g">>, Topic))),
    ok.

-doc """
With `clean_start = false`, a source disabled while the node is down does not run its
rule for the messages that the remote session queued for it.
""".
t_shutdown_then_disable_source() ->
    [{matrix, true}].
t_shutdown_then_disable_source(matrix) ->
    [[?local, ?proto_v3, ?unclean_start]];
t_shutdown_then_disable_source(TCConfig) when is_list(TCConfig) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    ok = create_connector_with_session(TCConfig, ClientId),
    {201, #{<<"parameters">> := #{<<"topic">> := RemoteTopic}}} =
        create_source_api(TCConfig, #{}),
    #{id := RuleId} = simple_create_rule_api(TCConfig),

    ok = stop_bridges_as_on_shutdown(TCConfig),
    emqx:publish(emqx_message:make(<<"me">>, 1, RemoteTopic, <<"1">>)),
    [OfflineChanPid] = emqx_cm:lookup_channels(ClientId),
    ?retry(
        200,
        10,
        ?assertEqual(1, proplists:get_value(mqueue_len, emqx_connection:stats(OfflineChanPid)))
    ),
    ok = emqx_node_readiness:mark_ready(),
    {ok, _} = application:ensure_all_started(emqx_bridge),
    {200, _} = update_source_api(TCConfig, #{<<"enable">> => false}),
    ok = emqx_resource_manager:start(connector_resource_id(TCConfig), #{}),
    ?retry(
        200,
        10,
        ?assertMatch({200, #{<<"status">> := <<"connected">>}}, get_connector_api(TCConfig))
    ),

    [ChanPid] = emqx_cm:lookup_channels(ClientId),
    ?retry(
        200,
        10,
        ?assertMatch(
            #{mqueue_len := 0, inflight_cnt := 0},
            maps:from_list(emqx_connection:stats(ChanPid))
        )
    ),
    ?assertMatch(
        #{counters := #{'matched' := 0}},
        emqx_bridge_v2_testlib:get_rule_metrics(RuleId)
    ),
    ok.

-doc """
With `clean_start = false` and other cluster nodes running, stopping a node removes its
shared subscription from the remote session, so the members on the running nodes receive
every message published to the shared topic.
""".
t_shutdown_removes_shared_subscription() ->
    [{matrix, true}].
t_shutdown_removes_shared_subscription(matrix) ->
    [[?cluster, ?proto_v3, ?unclean_start]];
t_shutdown_removes_shared_subscription(TCConfig) when is_list(TCConfig) ->
    [N1, N2 | _] = Nodes = get_config(nodes, TCConfig),
    ClientIds = [
        <<(atom_to_binary(N))/binary, "-", (atom_to_binary(?FUNCTION_NAME))/binary>>
     || N <- Nodes
    ],
    on_exit(fun() -> ?ON(N1, lists:foreach(fun emqx_cm:kick_session/1, ClientIds)) end),
    Port = emqx_cth_cluster:get_tcp_mqtt_port(N1),
    {201, _} = create_connector_api(TCConfig, #{
        <<"server">> => <<"127.0.0.1:", (integer_to_binary(Port))/binary>>,
        <<"clean_start">> => false,
        <<"proto_ver">> => <<"v3">>,
        <<"static_clientids">> => [
            #{<<"node">> => atom_to_binary(N), <<"ids">> => [Id]}
         || {N, Id} <- lists:zip(Nodes, ClientIds)
        ]
    }),
    Topic = <<"remote/shared">>,
    {201, _} = create_source_api(TCConfig, #{
        <<"parameters">> => #{<<"topic">> => <<"$share/g/", Topic/binary>>}
    }),
    #{topic := RepublishTopic} = simple_create_rule_api(TCConfig),
    C = start_client(N1),
    {ok, _, [_]} = emqtt:subscribe(C, RepublishTopic, [{qos, 2}]),
    emqx_cth_cluster:sync_routes(Nodes, 10_000),
    GetSubscribers = fun() -> ?ON(N1, emqx_shared_sub:subscribers(<<"g">>, Topic)) end,
    NumNodes = length(Nodes),
    ?retry(200, 10, ?assertEqual(NumNodes, length(GetSubscribers()))),

    ok = stop_bridges_as_on_shutdown(N2, TCConfig),
    SubscribersWhileDown = GetSubscribers(),
    %% The publisher's channel picks the group members in turn.
    Payloads = [integer_to_binary(N) || N <- lists:seq(1, 6)],
    lists:foreach(fun(P) -> {ok, _} = emqtt:publish(C, Topic, P, [{qos, 1}]) end, Payloads),
    PublishesWhileDown = emqx_common_test_helpers:wait_publishes(length(Payloads), 3_000),
    restart_bridges(N2, TCConfig),

    ?assertEqual(NumNodes - 1, length(SubscribersWhileDown)),
    ?assertEqual(
        Payloads,
        lists:sort(
            lists:map(
                fun(#{payload := Bin}) ->
                    #{<<"payload">> := P} = emqx_utils_json:decode(Bin),
                    P
                end,
                PublishesWhileDown
            )
        )
    ),
    ok.

-doc """
With `proto_ver = v5` and the default `retain_as_published`, the bridge
subscribes to the remote topic with the Retain As Published option set,
so the upstream broker preserves the `retain` flag on forwarded PUBLISH
packets.
""".
t_retain_as_published_v5_default_preserves_retain(TCConfig) ->
    assert_rap_subopt(TCConfig, _ParamsOverrides = #{}, _ExpectedRAP = true).

-doc """
With `proto_ver = v5` and `retain_as_published = false`, the bridge
subscribes without the Retain As Published option, so the upstream broker
clears the `retain` flag on forwarded PUBLISH packets.
""".
t_retain_as_published_v5_false_clears_retain(TCConfig) ->
    assert_rap_subopt(
        TCConfig,
        #{<<"retain_as_published">> => false},
        false
    ).

assert_rap_subopt(TCConfig, ParamsOverrides, ExpectedRAP) ->
    %% The broker's subopts table stores the SUBSCRIBE flags in their
    %% wire-format integer representation, not as booleans.
    ExpectedRAPFlag =
        case ExpectedRAP of
            true -> 1;
            false -> 0
        end,
    UniqueNum = integer_to_binary(erlang:unique_integer([positive])),
    RemoteTopic = <<"rap/test/", UniqueNum/binary>>,
    {201, _} = create_connector_api(TCConfig, #{<<"proto_ver">> => <<"v5">>}),
    Params = maps:merge(
        #{<<"topic">> => RemoteTopic, <<"qos">> => 1},
        ParamsOverrides
    ),
    {201, _} =
        create_source_api(TCConfig, #{<<"parameters">> => Params}),
    %% The bridge subscribes to the local broker — peek the broker's
    %% subopts table to confirm the Retain As Published flag made it
    %% onto the SUBSCRIBE.
    ?retry(
        200,
        25,
        ?assertMatch(
            [{{RemoteTopic, _SubPid}, #{rap := ExpectedRAPFlag}}],
            emqx_broker:subscriptions_via_topic(RemoteTopic)
        )
    ),
    ok.

-doc """
With `proto_ver = v3`, the `retain_as_published` option is accepted by the
schema (so existing configs do not break) but has no effect at the wire
level, since MQTT 3.1.1 has no Retain As Published subscription option.
The bridge subscription is still established successfully.
""".
t_retain_as_published_v3_is_no_op(TCConfig) ->
    {201, _} = create_connector_api(TCConfig, #{<<"proto_ver">> => <<"v3">>}),
    ?assertMatch(
        {201, #{<<"status">> := <<"connected">>}},
        create_source_api(TCConfig, #{
            <<"parameters">> => #{
                <<"qos">> => 1,
                <<"retain_as_published">> => true
            }
        })
    ),
    ok.

-doc """
With `bridge_mode = true` and `proto_ver = v5`, the connector starts
successfully and emits a single warning log to surface that the legacy
bridge-mode flag has no effect under MQTT 5.0.
""".
t_bridge_mode_v5_logs_warning(TCConfig) ->
    ?check_trace(
        #{timetrap => 10_000},
        begin
            {201, #{<<"status">> := <<"connected">>}} = create_connector_api(TCConfig, #{
                <<"proto_ver">> => <<"v5">>,
                <<"bridge_mode">> => true
            }),
            ok
        end,
        fun(Trace) ->
            ?assertMatch(
                [_ | _], ?of_kind("bridge_mode_ignored_for_mqtt_v5", Trace)
            )
        end
    ),
    ok.

t_ecpool_on_reconnect_callback_consistency(TCConfig) ->
    emqx_bridge_v2_testlib:t_ecpool_on_reconnect_callback_consistency(TCConfig, #{
        callback_mod => emqx_bridge_mqtt_ingress,
        reconnect_callback_fns => [on_reconnect]
    }).
