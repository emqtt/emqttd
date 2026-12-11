%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_rule_engine_api_2_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("emqx/include/emqx_config.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").

%%------------------------------------------------------------------------------
%% Definitions
%%------------------------------------------------------------------------------

-import(emqx_common_test_helpers, [on_exit/1]).

-define(local, local).
-define(custom_cluster, custom_cluster).
-define(global_namespace, global_namespace).
-define(namespaced, namespaced).

-define(NS, <<"some_namespace">>).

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
        {group, ?local},
        {group, ?custom_cluster}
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
    ClusterTCs = merge_custom_groups(?custom_cluster, [], CustomMatrix),
    [
        {?local, LocalTCs},
        {?custom_cluster, ClusterTCs}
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

init_per_suite(TCConfig) ->
    TCConfig.

end_per_suite(_TCConfig) ->
    ok.

app_specs_no_dashboard() ->
    [
        {emqx, #{
            before_start =>
                fun(App, AppOpts) ->
                    %% We need this in the tests because `emqx_cth_suite` does not start apps in
                    %% the exact same way as the release works: in the release,
                    %% `emqx_conf_schema` is the root schema that knows all root keys.  In
                    %% CTH, we need to manually load the schema below so that when
                    %% `emqx_config:init_load` runs and encounters a namespaced root key, it knows
                    %% the schema module for it.
                    Mods = [
                        emqx_rule_engine_schema,
                        emqx_bridge_v2_schema,
                        emqx_connector_schema
                    ],
                    lists:foreach(
                        fun(Mod) ->
                            emqx_config:init_load(Mod, <<"">>)
                        end,
                        Mods
                    ),
                    emqx_config:add_allowed_namespaced_config_root([
                        <<"connectors">>, <<"actions">>, <<"sources">>, <<"rule_engine">>
                    ]),
                    emqx_cth_suite:inhibit_config_loader(App, AppOpts)
                end
        }},
        {emqx_conf, #{
            config => #{log => #{audit => #{enable => true, level => info}}},
            %% `emqx_cth_suite' picks a schema by app name that does not declare
            %% `log.audit', so name the one that does.
            schema_mod => emqx_conf_schema
        }},
        rule_engine_app_spec(),
        emqx_audit,
        emqx_management
    ].

rule_engine_app_spec() ->
    {emqx_rule_engine, #{
        config => #{<<"rule_engine">> => #{<<"limit_selects_in_namespace">> => false}},
        after_start => fun() ->
            ok = emqx_hooks:add(
                'namespace.resource_pre_create',
                {?MODULE, on_namespace_resource_pre_create, []},
                ?HP_HIGHEST
            )
        end
    }}.

app_specs() ->
    app_specs_no_dashboard() ++ [emqx_mgmt_api_test_util:emqx_dashboard()].

init_per_group(?local, TCConfig) ->
    Apps = emqx_cth_suite:start(
        app_specs(),
        #{work_dir => emqx_cth_suite:work_dir(TCConfig)}
    ),
    [{apps, Apps}, {node, node()} | TCConfig];
init_per_group(?custom_cluster, TCConfig) ->
    TCConfig;
init_per_group(_Group, TCConfig) ->
    TCConfig.

end_per_group(?local, TCConfig) ->
    Apps = get_value(apps, TCConfig),
    ok = emqx_cth_suite:stop(Apps),
    ok;
end_per_group(?custom_cluster, _TCConfig) ->
    ok;
end_per_group(_Group, _TCConfig) ->
    ok.

init_per_testcase(_TestCase, Config) ->
    Config.

end_per_testcase(_TestCase, _Config) ->
    emqx_bridge_v2_testlib:delete_all_rules(),
    emqx_common_test_helpers:call_janitor(),
    ok.

%%------------------------------------------------------------------------------
%% Helper fns
%%------------------------------------------------------------------------------

on_namespace_resource_pre_create(#{namespace := _Namespace}, ResCtx) ->
    {stop, ResCtx#{exists := true}}.

drain_publishes(Acc) ->
    receive
        {publish, Msg} ->
            drain_publishes([Msg | Acc])
    after 200 ->
        lists:reverse(Acc)
    end.

maybe_json_decode(X) ->
    case emqx_utils_json:safe_decode(X) of
        {ok, Decoded} -> Decoded;
        {error, _} -> X
    end.

request(Method, Path, Params) ->
    Opts = #{return_all => true},
    request(Method, Path, Params, Opts).

request(Method, Path, Params, Opts) ->
    request(Method, Path, Params, _QueryParams = [], Opts).

request(Method, Path, Params, QueryParams0, Opts) when is_list(QueryParams0) ->
    AuthHeader = emqx_mgmt_api_test_util:auth_header_(),
    QueryParams = uri_string:compose_query(QueryParams0, [{encoding, utf8}]),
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

sql_test_api(Params) ->
    Method = post,
    Path = emqx_mgmt_api_test_util:api_path(["rule_test"]),
    ct:pal("sql test (http):\n  ~p", [Params]),
    Res = request(Method, Path, Params),
    ct:pal("sql test (http) result:\n  ~p", [Res]),
    Res.

list_rules(QueryParams) when is_list(QueryParams) ->
    Method = get,
    Path = emqx_mgmt_api_test_util:api_path(["rules"]),
    Opts = #{return_all => true},
    Res = request(Method, Path, _Body = [], QueryParams, Opts),
    emqx_mgmt_api_test_util:simplify_result(Res).

list_rules_just_ids(QueryParams) when is_list(QueryParams) ->
    case list_rules(QueryParams) of
        {200, #{<<"data">> := Results0}} ->
            Results = lists:sort([Id || #{<<"id">> := Id} <- Results0]),
            {200, Results};
        Res ->
            Res
    end.

rule_config(Overrides) ->
    Default = #{
        <<"enable">> => true,
        <<"sql">> => <<"select true from t">>
    },
    emqx_utils_maps:deep_merge(Default, Overrides).

create_rule() ->
    create_rule(_Overrides = #{}).

create_rule(Overrides) ->
    Params = rule_config(Overrides),
    Method = post,
    Path = emqx_mgmt_api_test_util:api_path(["rules"]),
    Res = request(Method, Path, Params),
    case emqx_mgmt_api_test_util:simplify_result(Res) of
        {201, #{<<"id">> := RuleId}} = SRes ->
            on_exit(fun() ->
                {ok, _} = emqx_conf:remove([rule_engine, rules, RuleId], #{override_to => cluster})
            end),
            SRes;
        SRes ->
            SRes
    end.

update_rule(Id, Params) ->
    Method = put,
    Path = emqx_mgmt_api_test_util:api_path(["rules", Id]),
    Res = request(Method, Path, Params),
    emqx_mgmt_api_test_util:simplify_result(Res).

delete_rule(RuleId) ->
    emqx_mgmt_api_test_util:simple_request(#{
        method => delete,
        url => emqx_mgmt_api_test_util:api_path(["rules", RuleId])
    }).

list_rules() ->
    Method = get,
    Path = emqx_mgmt_api_test_util:api_path(["rules"]),
    Res = request(Method, Path, _Params = ""),
    emqx_mgmt_api_test_util:simplify_result(Res).

get_rule(Id) ->
    Method = get,
    Path = emqx_mgmt_api_test_util:api_path(["rules", Id]),
    Res = request(Method, Path, _Params = ""),
    emqx_mgmt_api_test_util:simplify_result(Res).

simulate_rule(Id, Params) ->
    Method = post,
    Path = emqx_mgmt_api_test_util:api_path(["rules", Id, "test"]),
    Res = request(Method, Path, Params),
    emqx_mgmt_api_test_util:simplify_result(Res).

get_value(Key, TCConfig) ->
    emqx_bridge_v2_testlib:get_value(Key, TCConfig).

ensure_namespaced_api_key(Namespace, TCConfig) ->
    ensure_namespaced_api_key(Namespace, _Opts = #{}, TCConfig).
ensure_namespaced_api_key(Namespace, Opts0, TCConfig) ->
    Node = get_value(node, TCConfig),
    Opts = Opts0#{namespace => Namespace},
    ?ON(Node, emqx_bridge_v2_testlib:ensure_namespaced_api_key(Opts)).

auth_header(TCConfig) ->
    maybe
        undefined ?= ?config(auth_header, TCConfig),
        APIKey = get_value(api_key, TCConfig),
        emqx_common_test_http:auth_header(APIKey)
    end.

qp_of(Opts) ->
    case maps:find(ns, Opts) of
        {ok, Ns} when is_binary(Ns) ->
            [{<<"ns">>, Ns}];
        _ ->
            []
    end.

list_qp_of(Opts) ->
    QP0 = qp_of(Opts),
    case maps:find(only_global, Opts) of
        {ok, OnlyGlobal} when is_boolean(OnlyGlobal) ->
            [{<<"only_global">>, atom_to_binary(OnlyGlobal)} | QP0];
        _ ->
            QP0
    end.

list(TCConfig) ->
    list(TCConfig, _Opts = #{}).

list(TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = list_qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => get,
            url => emqx_mgmt_api_test_util:api_path(["rules"]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

create(Config, TCConfig) ->
    create(Config, TCConfig, _Opts = #{}).

create(Config, TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["rules"]),
            body => Config,
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

get(Id, TCConfig) ->
    get(Id, TCConfig, _Opts = #{}).

get(Id, TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => get,
            url => emqx_mgmt_api_test_util:api_path(["rules", Id]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

update(Id, Config, TCConfig) ->
    update(Id, Config, TCConfig, _Opts = #{}).

update(Id, Config, TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => put,
            url => emqx_mgmt_api_test_util:api_path(["rules", Id]),
            body => Config,
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

delete(Id, TCConfig) ->
    delete(Id, TCConfig, _Opts = #{}).

delete(Id, TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => delete,
            url => emqx_mgmt_api_test_util:api_path(["rules", Id]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

get_metrics(Id, TCConfig) ->
    get_metrics(Id, TCConfig, _Opts = #{}).

get_metrics(Id, TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => get,
            url => emqx_mgmt_api_test_util:api_path(["rules", Id, "metrics"]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

reset_metrics(Id, TCConfig) ->
    reset_metrics(Id, TCConfig, _Opts = #{}).

reset_metrics(Id, TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => put,
            url => emqx_mgmt_api_test_util:api_path(["rules", Id, "metrics", "reset"]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

simulate(Id, Params, TCConfig) ->
    simulate(Id, Params, TCConfig, _Opts = #{}).

simulate(Id, Params, TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["rules", Id, "test"]),
            body => Params,
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

get_rule_engine_config(TCConfig) ->
    get_rule_engine_config(TCConfig, _Opts = #{}).

get_rule_engine_config(TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => get,
            url => emqx_mgmt_api_test_util:api_path(["rule_engine"]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

set_rule_engine_config(Config, TCConfig) ->
    set_rule_engine_config(Config, TCConfig, _Opts = #{}).

set_rule_engine_config(Config, TCConfig, Opts) ->
    Node = get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => put,
            url => emqx_mgmt_api_test_util:api_path(["rule_engine"]),
            body => Config,
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

sources_sql(Sources) ->
    Froms = iolist_to_binary(lists:join(<<", ">>, lists:map(fun source_from/1, Sources))),
    <<"select * from ", Froms/binary>>.

source_from({v1, Id}) ->
    <<"\"$bridges/", Id/binary, "\" ">>;
source_from({v2, Id}) ->
    <<"\"$sources/", Id/binary, "\" ">>.

spy_action(Selected, Envs, #{pid := TestPidBin}) ->
    TestPid = list_to_pid(binary_to_list(TestPidBin)),
    TestPid ! {rule_called, #{selected => Selected, envs => Envs}},
    ok.

event_type(EventTopic) ->
    EventAtom = emqx_rule_events:event_name(EventTopic),
    emqx_rule_api_schema:event_to_event_type(EventAtom).

fmt(Template, Context) ->
    Parsed = emqx_template:parse(Template),
    iolist_to_binary(emqx_template:render_strict(Parsed, Context)).

do_rule_simulation_simple(Case) ->
    #{
        topic := Topic,
        context := Context,
        expected := Expected
    } = Case,
    SQL = fmt(<<"select * from \"${topic}\" ">>, #{topic => Topic}),
    {201, #{<<"id">> := Id}} = create_rule(#{<<"sql">> => SQL}),
    Params = #{
        <<"context">> => Context,
        <<"stop_action_after_template_rendering">> => false
    },
    {Code, Resp} = simulate_rule(Id, Params),
    maybe
        {ok, ExpectedCode} ?= maps:find(code, Expected),
        true ?= ExpectedCode == Code,
        false
    else
        _ ->
            {true, #{
                expected => Expected,
                hint => maps:get(hint, Case, <<>>),
                input => Context,
                got => {Code, Resp}
            }}
    end.

client_connected_context() ->
    #{
        <<"clientid">> => <<"c_emqx">>,
        <<"event_type">> => <<"client_connected">>,
        <<"peername">> => <<"127.0.0.1:64001">>,
        <<"username">> => <<"u_emqx">>
    }.

get_tcp_mqtt_port(Node) ->
    emqx_common_test_helpers:listener_port(
        erpc:call(Node, emqx_config, get, [[listeners, tcp, default, bind]])
    ).

setup_namespaced_actions_sources_scenario(TCConfig0) ->
    Node = proplists:get_value(node, TCConfig0, node()),
    MQTTPort = get_tcp_mqtt_port(Node),
    {ok, APIKey} = erpc:call(Node, emqx_common_test_http, create_default_app, []),
    TCConfig = [{node, Node}, {api_key, APIKey} | TCConfig0],

    AuthHeaderGlobal = emqx_common_test_http:auth_header(APIKey),
    TCConfigGlobal = [{auth_header, AuthHeaderGlobal} | TCConfig],
    NS1 = <<"ns1">>,
    AuthHeaderNS1 = ensure_namespaced_api_key(NS1, TCConfig),
    TCConfigNS1 = [{auth_header, AuthHeaderNS1} | TCConfig],
    NS2 = <<"ns2">>,
    AuthHeaderNS2 = ensure_namespaced_api_key(NS2, TCConfig),
    TCConfigNS2 = [{auth_header, AuthHeaderNS2} | TCConfig],

    %% Sanity checks
    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfigGlobal)),
    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfigNS1)),
    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfigNS2)),

    %% setup connectors for each namespace
    on_exit(fun() -> emqx_bridge_v2_testlib:delete_all_bridges_and_connectors() end),
    Server = <<"127.0.0.1:", (integer_to_binary(MQTTPort))/binary>>,
    ConnectorType = <<"mqtt">>,
    ConnectorName = <<"conn">>,
    ConnectorConfigGlobal = emqx_bridge_v2_api_SUITE:source_connector_create_config(#{
        <<"description">> => <<"global">>,
        <<"pool_size">> => 1,
        <<"server">> => Server
    }),
    ConnectorConfigNS1 = emqx_bridge_v2_api_SUITE:source_connector_create_config(#{
        <<"description">> => <<"ns1">>,
        <<"pool_size">> => 1,
        <<"server">> => Server
    }),
    ConnectorConfigNS2 = emqx_bridge_v2_api_SUITE:source_connector_create_config(#{
        <<"description">> => <<"ns2">>,
        <<"pool_size">> => 1,
        <<"server">> => Server
    }),
    {201, #{<<"status">> := <<"connected">>}} =
        emqx_connector_api_SUITE:create(
            ConnectorType, ConnectorName, ConnectorConfigGlobal, TCConfigGlobal
        ),
    {201, #{<<"status">> := <<"connected">>}} =
        emqx_connector_api_SUITE:create(
            ConnectorType, ConnectorName, ConnectorConfigNS1, TCConfigNS1
        ),
    {201, #{<<"status">> := <<"connected">>}} =
        emqx_connector_api_SUITE:create(
            ConnectorType, ConnectorName, ConnectorConfigNS2, TCConfigNS2
        ),

    %% Create actions/sources
    Type = <<"mqtt">>,
    Name = <<"channel1">>,
    RemoteTopic = <<"remote/t">>,
    ConfigGlobal = emqx_bridge_v2_api_SUITE:source_update_config(#{
        <<"description">> => <<"global">>,
        <<"connector">> => ConnectorName,
        <<"parameters">> => #{<<"topic">> => RemoteTopic}
    }),
    ConfigNS1 = emqx_bridge_v2_api_SUITE:source_update_config(#{
        <<"description">> => <<"ns1">>,
        <<"connector">> => ConnectorName,
        <<"parameters">> => #{<<"topic">> => RemoteTopic}
    }),
    ConfigNS2 = emqx_bridge_v2_api_SUITE:source_update_config(#{
        <<"description">> => <<"ns2">>,
        <<"connector">> => ConnectorName,
        <<"parameters">> => #{<<"topic">> => RemoteTopic}
    }),

    ?assertMatch(
        {201, #{<<"description">> := <<"global">>, <<"status">> := <<"connected">>}},
        emqx_bridge_v2_api_SUITE:create(Type, Name, ConfigGlobal, TCConfigGlobal)
    ),
    ?assertMatch(
        {201, #{<<"description">> := <<"ns1">>, <<"status">> := <<"connected">>}},
        emqx_bridge_v2_api_SUITE:create(Type, Name, ConfigNS1, TCConfigNS1)
    ),
    ?assertMatch(
        {201, #{<<"description">> := <<"ns2">>, <<"status">> := <<"connected">>}},
        emqx_bridge_v2_api_SUITE:create(Type, Name, ConfigNS2, TCConfigNS2)
    ),

    BridgeId = emqx_bridge_resource:bridge_id(Type, Name),

    #{
        mqtt_port => MQTTPort,
        remote_topic => RemoteTopic,
        namespaces => [?global_ns, NS1, NS2],
        tc_configs => #{
            ?global_ns => TCConfigGlobal,
            NS1 => TCConfigNS1,
            NS2 => TCConfigNS2
        },
        connector_type => ConnectorType,
        connector_name => ConnectorName,
        kind => emqx_bridge_v2_api_SUITE:kind_of(TCConfig),
        type => Type,
        name => Name,
        bridge_id => BridgeId
    }.

%% Sets up only one namespace with both an action and a source with a rule referencing
%% both.
setup_namespaced_actions_sources_scenario2(TCConfig0) ->
    Namespace = proplists:get_value(namespace, TCConfig0, <<"my_namespace">>),
    Node = get_value(node, TCConfig0),
    MQTTPort = get_tcp_mqtt_port(Node),
    Server = <<"127.0.0.1:", (integer_to_binary(MQTTPort))/binary>>,

    AuthHeader = ?ON(
        Node, emqx_bridge_v2_testlib:ensure_namespaced_api_key(#{namespace => Namespace})
    ),
    TCConfigNS = [{auth_header, AuthHeader} | TCConfig0],

    ConnectorType = <<"mqtt">>,
    ConnectorName = <<"conn">>,
    ConnectorConfig = emqx_bridge_v2_api_SUITE:source_connector_create_config(#{
        <<"description">> => <<"connector ns1">>,
        <<"pool_size">> => 1,
        <<"server">> => Server
    }),
    {201, _} = emqx_connector_api_SUITE:create(
        ConnectorType, ConnectorName, ConnectorConfig, TCConfigNS
    ),

    ActionType = <<"mqtt">>,
    ActionName = <<"channel1">>,
    ActionConfig = emqx_bridge_v2_api_SUITE:source_update_config(#{
        <<"description">> => <<"action ns1">>,
        <<"connector">> => ConnectorName
    }),
    {201, _} = emqx_bridge_v2_api_SUITE:create(
        ActionType,
        ActionName,
        ActionConfig,
        [{conf_root_key, actions} | TCConfigNS]
    ),

    SourceType = <<"mqtt">>,
    SourceName = <<"channel2">>,
    SourceConfig = emqx_bridge_v2_api_SUITE:source_update_config(#{
        <<"description">> => <<"source ns1">>,
        <<"connector">> => ConnectorName
    }),
    {201, _} = emqx_bridge_v2_api_SUITE:create(
        SourceType,
        SourceName,
        SourceConfig,
        [{conf_root_key, sources} | TCConfigNS]
    ),

    ActionId = emqx_bridge_resource:bridge_id(ActionType, ActionName),
    SourceId = emqx_bridge_resource:bridge_id(SourceType, SourceName),
    SourceHookPoint = emqx_bridge_v2:source_hookpoint(SourceId),
    RuleConfig = rule_config(#{
        <<"id">> => <<"somerule">>,
        <<"description">> => <<"rule ns1">>,
        <<"sql">> => fmt(<<"select * from \"${t}\" ">>, #{t => SourceHookPoint}),
        <<"actions">> => [ActionId]
    }),

    {201, _} = create(RuleConfig, TCConfigNS),

    #{
        namespace => Namespace,
        action_name => ActionName,
        source_name => SourceName,
        connector_name => ConnectorName,
        auth_header => AuthHeader,
        source_hookpoint => SourceHookPoint,
        tc_config => TCConfigNS
    }.

peer_name(TestCase, N) ->
    binary_to_atom(emqx_bridge_v2_testlib:fmt(<<"${tc}_${n}">>, #{tc => TestCase, n => N})).

setup_namespaced_actions_sources_deletion_scenario(TestCase, TCConfig0) ->
    Apps = [
        emqx_conf,
        emqx_mt,
        emqx_bridge_mqtt,
        emqx_bridge,
        rule_engine_app_spec(),
        emqx_management
    ],
    Dashboard = [emqx_mgmt_api_test_util:emqx_dashboard()],
    DashboardNoListener = [
        emqx_mgmt_api_test_util:emqx_dashboard(
            "dashboard.listeners.http { enable = false }"
        )
    ],
    Nodes = emqx_cth_cluster:start(
        [
            {peer_name(TestCase, 1), #{apps => Apps ++ Dashboard}},
            {peer_name(TestCase, 2), #{apps => Apps ++ DashboardNoListener}}
        ],
        #{work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, TCConfig0)}
    ),
    on_exit(fun() -> ok = emqx_cth_cluster:stop(Nodes) end),
    [N1 | _] = Nodes,
    TCConfig1 = [{node, N1} | TCConfig0],
    Namespace = <<"some_namespace">>,
    GlobalAuthHeader = ?ON(N1, emqx_mgmt_api_test_util:auth_header_()),
    GlobalAdminHeader = ?ON(N1, emqx_dashboard_admin_SUITE:create_superuser()),
    emqx_mt_api_SUITE:put_auth_header(GlobalAuthHeader),

    {204, _} = emqx_mt_api_SUITE:create_managed_ns(Namespace),
    Username = <<"iminans">>,
    Password = <<"superSecureP@ss">>,
    AdminRole = <<"ns:", Namespace/binary, "::administrator">>,
    {200, #{<<"namespace">> := Namespace}} = emqx_dashboard_admin_SUITE:create_user_api(
        #{
            <<"username">> => Username,
            <<"password">> => Password,
            <<"role">> => AdminRole,
            <<"description">> => <<"???">>
        },
        GlobalAdminHeader
    ),
    #{
        action_name := ActionName,
        source_name := SourceName,
        connector_name := ConnectorName,
        tc_config := TCConfigNS,
        source_hookpoint := SourceHookPoint
    } = setup_namespaced_actions_sources_scenario2([
        {namespace, Namespace}
        | TCConfig1
    ]),

    %% Sanity checks: resources were created
    ?assertMatch(
        [_Connector],
        ?ON(N1, emqx_resource:list_instances())
    ),
    ?assertMatch(
        [_Rule],
        ?ON(N1, emqx_rule_engine:get_rules_for_topic(SourceHookPoint))
    ),
    ?assertMatch(
        [_User],
        ?ON(N1, emqx_dashboard_admin:lookup_user(Username))
    ),
    #{
        tc_config => TCConfigNS,
        source_hookpoint => SourceHookPoint,
        namespace => Namespace,
        action_name => ActionName,
        source_name => SourceName,
        connector_name => ConnectorName,
        username => Username,
        nodes => Nodes
    }.

namespace_of(TCConfig) ->
    emqx_common_test_helpers:get_matrix_prop(
        TCConfig, [?global_namespace, ?namespaced], ?global_namespace
    ).

start_client(Node, Opts) when is_atom(Node) ->
    Port = get_tcp_mqtt_port(Node),
    {ok, C} = emqtt:start_link(Opts#{port => Port, proto_ver => v5}),
    on_exit(fun() -> catch emqtt:stop(C) end),
    {ok, _} = emqtt:connect(C),
    C.

%%------------------------------------------------------------------------------
%% Test cases
%%------------------------------------------------------------------------------

t_rule_test_smoke(_Config) ->
    %% Example inputs recorded from frontend on 2023-12-04
    Publish = [
        #{
            expected => #{code => 200},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"message_publish">>,
                            <<"payload">> => <<"{\"msg\": \"hello\"}">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            hint => <<"wrong topic">>,
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"message_publish">>,
                            <<"payload">> => <<"{\"msg\": \"hello\"}">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            hint => <<
                "Currently, the frontend doesn't try to match against "
                "$events/message_published, but it may start sending "
                "the event topic in the future."
            >>,
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"message_publish">>,
                            <<"payload">> => <<"{\"msg\": \"hello\"}">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"$events/message_published\"">>
                }
        }
    ],
    %% Default input SQL doesn't match any event topic
    DefaultNoMatch = [
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx_2">>,
                            <<"event_type">> => <<"message_delivered">>,
                            <<"from_clientid">> => <<"c_emqx_1">>,
                            <<"from_username">> => <<"u_emqx_1">>,
                            <<"payload">> => <<"{\"msg\": \"hello\"}">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx_2">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx_2">>,
                            <<"event_type">> => <<"message_acked">>,
                            <<"from_clientid">> => <<"c_emqx_1">>,
                            <<"from_username">> => <<"u_emqx_1">>,
                            <<"payload">> => <<"{\"msg\": \"hello\"}">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx_2">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"message_dropped">>,
                            <<"payload">> => <<"{\"msg\": \"hello\"}">>,
                            <<"qos">> => 1,
                            <<"reason">> => <<"no_subscribers">>,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"client_connected">>,
                            <<"peername">> => <<"127.0.0.1:52918">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"client_disconnected">>,
                            <<"reason">> => <<"normal">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"client_connack">>,
                            <<"reason_code">> => <<"success">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"action">> => <<"publish">>,
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"client_check_authz_complete">>,
                            <<"result">> => <<"allow">>,
                            <<"topic">> => <<"t/1">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"client_check_authn_complete">>,
                            <<"reason_code">> => <<"success">>,
                            <<"is_superuser">> => true,
                            <<"is_anonymous">> => false,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"client_check_authn_complete">>,
                            <<"reason_code">> => <<"sucess">>,
                            <<"is_superuser">> => true,
                            <<"is_anonymous">> => false,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"session_subscribed">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"session_unsubscribed">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx_2">>,
                            <<"event_type">> => <<"delivery_dropped">>,
                            <<"from_clientid">> => <<"c_emqx_1">>,
                            <<"from_username">> => <<"u_emqx_1">>,
                            <<"payload">> => <<"{\"msg\": \"hello\"}">>,
                            <<"qos">> => 1,
                            <<"reason">> => <<"queue_full">>,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx_2">>
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
                }
        }
    ],
    MultipleFrom = [
        #{
            expected => #{code => 200},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"message_publish">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> =>
                        <<"SELECT\n  *\nFROM\n  \"t/#\", \"$bridges/mqtt:source\" ">>
                }
        },
        #{
            expected => #{code => 200},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"message_publish">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> =>
                        <<"SELECT\n  *\nFROM\n  \"t/#\", \"$sources/mqtt:source\" ">>
                }
        },
        #{
            expected => #{code => 200},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"session_unsubscribed">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> =>
                        <<"SELECT\n  *\nFROM\n  \"t/#\", \"$events/session_unsubscribed\" ">>
                }
        },
        #{
            expected => #{code => 200},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"session_unsubscribed">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> =>
                        <<"SELECT\n  *\nFROM\n  \"$events/message_dropped\", \"$events/session_unsubscribed\" ">>
                }
        },
        #{
            expected => #{code => 412},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"clientid">> => <<"c_emqx">>,
                            <<"event_type">> => <<"session_unsubscribed">>,
                            <<"qos">> => 1,
                            <<"topic">> => <<"t/a">>,
                            <<"username">> => <<"u_emqx">>
                        },
                    <<"sql">> =>
                        <<"SELECT\n  *\nFROM\n  \"$events/message_dropped\", \"$events/client_connected\" ">>
                }
        }
    ],
    Cases = Publish ++ DefaultNoMatch ++ MultipleFrom,
    FailedCases = lists:filtermap(fun do_t_rule_test_smoke/1, Cases),
    ?assertEqual([], FailedCases),
    ok.

%% Checks the behavior of MQTT wildcards when used with events (`$events/#`,
%% `$events/sys/+`, etc.).
t_rule_test_wildcards(_Config) ->
    Cases = [
        #{
            expected => #{code => 200},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"event_type">> => <<"alarm_activated">>,
                            <<"name">> => <<"alarm_name">>,
                            <<"details">> => #{
                                <<"some_key_that_is_not_a_known_atom">> => <<"yes">>
                            },
                            <<"message">> => <<"boom">>,
                            <<"activated_at">> => 1736512728666
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"$events/sys/+\"">>
                }
        },
        #{
            expected => #{code => 200},
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"event_type">> => <<"alarm_deactivated">>,
                            <<"name">> => <<"alarm_name">>,
                            <<"details">> => #{
                                <<"some_key_that_is_not_a_known_atom">> => <<"yes">>
                            },
                            <<"message">> => <<"boom">>,
                            <<"activated_at">> => 1736512728666,
                            <<"deactivated_at">> => 1736512728966
                        },
                    <<"sql">> => <<"SELECT\n  *\nFROM\n  \"$events/sys/+\"">>
                }
        }
    ],
    FailedCases = lists:filtermap(fun do_t_rule_test_smoke/1, Cases),
    ?assertEqual([], FailedCases),
    ok.

%% validate check_schema is function with bad content_type
t_rule_test_with_bad_content_type(_Config) ->
    Params =
        #{
            <<"context">> =>
                #{
                    <<"clientid">> => <<"c_emqx">>,
                    <<"event_type">> => <<"message_publish">>,
                    <<"payload">> => <<"{\"msg\": \"hello\"}">>,
                    <<"qos">> => 1,
                    <<"topic">> => <<"t/a">>,
                    <<"username">> => <<"u_emqx">>
                },
            <<"sql">> => <<"SELECT\n  *\nFROM\n  \"t/#\"">>
        },
    Method = post,
    Path = emqx_mgmt_api_test_util:api_path(["rule_test"]),
    Opts = #{return_all => true, 'content-type' => "application/xml"},
    ?assertMatch(
        {error,
            {
                {"HTTP/1.1", 415, "Unsupported Media Type"},
                _Headers,
                #{
                    <<"code">> := <<"UNSUPPORTED_MEDIA_TYPE">>,
                    <<"message">> := <<"content-type:application/json Required">>
                }
            }},
        request(Method, Path, Params, Opts)
    ),
    ok.

do_t_rule_test_smoke(#{input := Input, expected := #{code := ExpectedCode}} = Case) ->
    {_ErrOrOk, {{_, Code, _}, _, Body}} = sql_test_api(Input),
    case Code =:= ExpectedCode of
        true ->
            false;
        false ->
            {true, #{
                expected => ExpectedCode,
                hint => maps:get(hint, Case, <<>>),
                input => Input,
                got => Code,
                resp_body => Body
            }}
    end.

%% Checks that each event is recognized by `/rule_test' and the examples are valid.
t_rule_test_examples(_Config) ->
    AllEventInfos = emqx_rule_events:event_info(),
    Failures = lists:filtermap(
        fun
            (#{event := <<"$bridges/mqtt:*">>}) ->
                %% Currently, our frontend doesn't support simulating source events.
                false;
            (EventInfo) ->
                #{
                    sql_example := SQL,
                    test_columns := TestColumns,
                    event := EventTopic
                } = EventInfo,
                EventType = event_type(EventTopic),
                Context = lists:foldl(
                    fun
                        ({Field, [ExampleValue, _Description]}, Acc) ->
                            Acc#{Field => ExampleValue};
                        ({Field, ExampleValue}, Acc) ->
                            Acc#{Field => ExampleValue}
                    end,
                    #{<<"event_type">> => EventType},
                    TestColumns
                ),
                Case = #{
                    expected => #{code => 200},
                    input => #{<<"context">> => Context, <<"sql">> => SQL}
                },
                do_t_rule_test_smoke(Case)
        end,
        AllEventInfos
    ),
    ?assertEqual([], Failures),
    ok.

%% Tests filtering the rule list by used actions and/or sources.
t_filter_by_source_and_action(_Config) ->
    ?assertMatch(
        {200, #{<<"data">> := []}},
        list_rules([])
    ),

    ActionId1 = <<"mqtt:a1">>,
    ActionId2 = <<"mqtt:a2">>,
    SourceId1 = <<"mqtt:s1">>,
    SourceId2 = <<"mqtt:s2">>,
    {201, #{<<"id">> := Id1}} = create_rule(#{<<"actions">> => [ActionId1]}),
    {201, #{<<"id">> := Id2}} = create_rule(#{<<"actions">> => [ActionId2]}),
    {201, #{<<"id">> := Id3}} = create_rule(#{<<"actions">> => [ActionId2, ActionId1]}),
    {201, #{<<"id">> := Id4}} = create_rule(#{<<"sql">> => sources_sql([{v1, SourceId1}])}),
    {201, #{<<"id">> := Id5}} = create_rule(#{<<"sql">> => sources_sql([{v2, SourceId2}])}),
    {201, #{<<"id">> := Id6}} = create_rule(#{
        <<"sql">> => sources_sql([{v2, SourceId1}, {v2, SourceId1}])
    }),
    {201, #{<<"id">> := Id7}} = create_rule(#{
        <<"sql">> => sources_sql([{v2, SourceId1}]),
        <<"actions">> => [ActionId1]
    }),

    ?assertMatch(
        {200, [_, _, _, _, _, _, _]},
        list_rules_just_ids([])
    ),

    ?assertEqual(
        {200, lists:sort([Id1, Id3, Id7])},
        list_rules_just_ids([{<<"action">>, ActionId1}])
    ),

    ?assertEqual(
        {200, lists:sort([Id1, Id2, Id3, Id7])},
        list_rules_just_ids([{<<"action">>, ActionId1}, {<<"action">>, ActionId2}])
    ),

    ?assertEqual(
        {200, lists:sort([Id4, Id6, Id7])},
        list_rules_just_ids([{<<"source">>, SourceId1}])
    ),

    ?assertEqual(
        {200, lists:sort([Id4, Id5, Id6, Id7])},
        list_rules_just_ids([{<<"source">>, SourceId1}, {<<"source">>, SourceId2}])
    ),

    %% When mixing source and action id filters, we use AND.
    ?assertEqual(
        {200, lists:sort([])},
        list_rules_just_ids([{<<"source">>, SourceId2}, {<<"action">>, ActionId2}])
    ),
    ?assertEqual(
        {200, lists:sort([Id7])},
        list_rules_just_ids([{<<"source">>, SourceId1}, {<<"action">>, ActionId1}])
    ),

    ok.

%% A repeated single-value query parameter uses its first value, as in the APIs that check
%% their query parameters against the schema.
t_repeated_enable_uses_first_value(_Config) ->
    {201, #{<<"id">> := EnabledId}} = create_rule(#{<<"enable">> => true}),
    {201, #{<<"id">> := DisabledId}} = create_rule(#{<<"enable">> => false}),
    ?assertEqual(
        {200, [EnabledId]},
        list_rules_just_ids([{<<"enable">>, <<"true">>}, {<<"enable">>, <<"false">>}])
    ),
    ?assertEqual(
        {200, [DisabledId]},
        list_rules_just_ids([{<<"enable">>, <<"false">>}, {<<"enable">>, <<"true">>}])
    ),
    ok.

t_repeated_pager_params_use_first_value(_Config) ->
    lists:foreach(fun(_) -> {201, _} = create_rule() end, lists:seq(1, 3)),
    {200, Single} = list_rules([{<<"page">>, <<"2">>}, {<<"limit">>, <<"1">>}]),
    ?assertMatch(#{<<"meta">> := #{<<"page">> := 2, <<"limit">> := 1}, <<"data">> := [_]}, Single),
    ?assertEqual(
        {200, Single},
        list_rules([
            {<<"page">>, <<"2">>},
            {<<"page">>, <<"1">>},
            {<<"limit">>, <<"1">>},
            {<<"limit">>, <<"3">>}
        ])
    ),
    ok.

t_repeated_filter_params_use_first_value(_Config) ->
    {201, _} = create_rule(#{<<"id">> => <<"aaa">>, <<"sql">> => <<"select true from \"t/a\"">>}),
    {201, _} = create_rule(#{<<"id">> => <<"bbb">>, <<"sql">> => <<"select true from \"t/b\"">>}),
    ?assertEqual(
        {200, [<<"aaa">>]},
        list_rules_just_ids([{<<"like_id">>, <<"aa">>}, {<<"like_id">>, <<"bb">>}])
    ),
    ?assertEqual(
        {200, [<<"bbb">>]},
        list_rules_just_ids([{<<"from">>, <<"t/b">>}, {<<"from">>, <<"t/a">>}])
    ),
    ok.

%% The first `ns' value is the namespace that is both authorized and queried.
t_repeated_ns_uses_first_value(TCConfig0) when is_list(TCConfig0) ->
    Node = node(),
    {ok, APIKey} = erpc:call(Node, emqx_common_test_http, create_default_app, []),
    TCConfig = [{node, Node}, {api_key, APIKey} | TCConfig0],
    AuthHeaderGlobal = emqx_common_test_http:auth_header(APIKey),
    NS1 = <<"ns1">>,
    NS2 = <<"ns2">>,
    AuthHeaderNS1 = ensure_namespaced_api_key(NS1, TCConfig),
    AuthHeaderNS2 = ensure_namespaced_api_key(NS2, TCConfig),
    {201, _} = create(rule_config(#{<<"id">> => <<"r1">>}), [
        {auth_header, AuthHeaderNS1} | TCConfig
    ]),
    {201, _} = create(rule_config(#{<<"id">> => <<"r2">>}), [
        {auth_header, AuthHeaderNS2} | TCConfig
    ]),
    ListNs = fun(AuthHeader, Namespaces) ->
        emqx_bridge_v2_testlib:simple_request(#{
            method => get,
            url => emqx_mgmt_api_test_util:api_path(["rules"]),
            auth_header => AuthHeader,
            query_params => [{<<"ns">>, NS} || NS <- Namespaces]
        })
    end,
    ?assertMatch(
        {200, #{<<"data">> := [#{<<"id">> := <<"r1">>}]}},
        ListNs(AuthHeaderGlobal, [NS1, NS2])
    ),
    ?assertMatch(
        {200, #{<<"data">> := [#{<<"id">> := <<"r2">>}]}},
        ListNs(AuthHeaderGlobal, [NS2, NS1])
    ),
    ?assertMatch(
        {200, #{<<"data">> := [#{<<"id">> := <<"r1">>}]}},
        ListNs(AuthHeaderNS1, [NS1, NS2])
    ),
    ?assertMatch({403, _}, ListNs(AuthHeaderNS1, [NS2, NS1])),
    ok.

%% Checks that creating a rule with a `null' JSON value id is forbidden.
t_create_rule_with_null_id(_Config) ->
    ?assertMatch(
        {400, #{<<"message">> := <<"rule id must be a string">>}},
        create_rule(#{<<"id">> => null})
    ),
    %% The string `"null"' should be fine.
    ?assertMatch(
        {201, _},
        create_rule(#{<<"id">> => <<"null">>})
    ),
    ?assertMatch({201, _}, create_rule(#{})),
    ?assertMatch(
        {200, #{<<"data">> := [_, _]}},
        list_rules([])
    ),
    ok.

%% Smoke tests for `$events/sys/alarm_activated' and `$events/sys/alarm_deactivated'.
t_alarm_events(Config) ->
    TestPidBin = list_to_binary(pid_to_list(self())),
    {201, _} = create_rule(#{
        <<"id">> => <<"alarms">>,
        <<"sql">> => iolist_to_binary([
            <<" select * from ">>,
            <<" \"$events/sys/alarm_activated\", ">>,
            <<" \"$events/sys/alarm_deactivated\" ">>
        ]),
        <<"actions">> => [
            #{
                <<"function">> => <<?MODULE_STRING, ":spy_action">>,
                <<"args">> => #{<<"pid">> => TestPidBin}
            }
        ]
    }),
    do_t_alarm_events(Config).

%% Smoke tests for `$events/sys/+'.
t_alarm_events_plus(Config) ->
    TestPidBin = list_to_binary(pid_to_list(self())),
    {201, _} = create_rule(#{
        <<"id">> => <<"alarms">>,
        <<"sql">> => iolist_to_binary([
            <<" select * from ">>,
            <<" \"$events/sys/+\" ">>
        ]),
        <<"actions">> => [
            #{
                <<"function">> => <<?MODULE_STRING, ":spy_action">>,
                <<"args">> => #{<<"pid">> => TestPidBin}
            }
        ]
    }),
    do_t_alarm_events(Config).

%% Smoke tests for `$events/#'.
t_alarm_events_hash(Config) ->
    TestPidBin = list_to_binary(pid_to_list(self())),
    RuleId = <<"alarms_hash">>,
    {201, _} = create_rule(#{
        <<"id">> => RuleId,
        <<"sql">> => iolist_to_binary([
            <<" select * from ">>,
            <<" \"$events/#\" ">>
        ]),
        <<"actions">> => [
            #{
                <<"function">> => <<?MODULE_STRING, ":spy_action">>,
                <<"args">> => #{<<"pid">> => TestPidBin}
            }
        ]
    }),
    do_t_alarm_events(Config),
    %% Message publish shouldn't match `$events/#`, but can match other events such as
    %% `$events/message_dropped`.
    emqx:publish2(emqx_message:make(<<"t">>, <<"hey">>)),
    ?assertReceive(
        {rule_called, #{
            selected := #{event := 'message.dropped'},
            envs := #{
                metadata := #{
                    matched := <<"$events/#">>,
                    trigger := <<"$events/message/dropped">>
                }
            }
        }}
    ),
    {ok, _} = emqx_conf:remove([rule_engine, rules, RuleId], #{override_to => cluster}),
    %% Shouldn't match anymore.
    emqx:publish2(emqx_message:make(<<"t">>, <<"hey">>)),
    ?assertNotReceive({rule_called, _}),
    ok.

%% Smoke tests for `$events/sys/alarm_activated' and `$events/sys/alarm_deactivated', when
%% `limit_selects_in_namespace = true`.
t_alarm_events_limit_selects_in_namespace(Config) ->
    on_exit(fun() ->
        {ok, _} = emqx_conf:update(
            [rule_engine, limit_selects_in_namespace],
            false,
            #{override_to => cluster}
        )
    end),
    {ok, _} = emqx_conf:update(
        [rule_engine, limit_selects_in_namespace],
        true,
        #{override_to => cluster}
    ),
    TestPidBin = list_to_binary(pid_to_list(self())),
    {201, _} = create_rule(#{
        <<"id">> => <<"alarms">>,
        <<"sql">> => iolist_to_binary([
            <<" select * from ">>,
            <<" \"$events/sys/alarm_activated\", ">>,
            <<" \"$events/sys/alarm_deactivated\" ">>
        ]),
        <<"actions">> => [
            #{
                <<"function">> => <<?MODULE_STRING, ":spy_action">>,
                <<"args">> => #{<<"pid">> => TestPidBin}
            }
        ]
    }),
    do_t_alarm_events(Config).

do_t_alarm_events(_Config) ->
    AlarmName = <<"some_alarm">>,
    Details = #{more => details},
    Message = [<<"some">>, $\s | [<<"io">>, "list"]],
    emqx_alarm:activate(AlarmName, Details, Message),
    ?assertReceive(
        {rule_called, #{
            selected :=
                #{
                    message := <<"some iolist">>,
                    details := #{more := details},
                    name := AlarmName,
                    activated_at := _,
                    event := 'alarm.activated'
                }
        }}
    ),

    %% Activating an active alarm shouldn't trigger the event again.
    emqx_alarm:activate(AlarmName, Details, Message),
    emqx_alarm:activate(AlarmName, Details),
    emqx_alarm:activate(AlarmName),
    emqx_alarm:safe_activate(AlarmName, Details, Message),
    ?assertNotReceive({rule_called, _}),

    DeactivateMessage = <<"deactivating">>,
    DeactivateDetails = #{new => details},
    emqx_alarm:deactivate(AlarmName, DeactivateDetails, DeactivateMessage),
    ?assertReceive(
        {rule_called, #{
            selected :=
                #{
                    message := DeactivateMessage,
                    details := DeactivateDetails,
                    name := AlarmName,
                    activated_at := _,
                    deactivated_at := _,
                    event := 'alarm.deactivated'
                }
        }}
    ),

    %% Deactivating an inactive alarm shouldn't trigger the event again.
    emqx_alarm:deactivate(AlarmName),
    emqx_alarm:deactivate(AlarmName, Details),
    emqx_alarm:deactivate(AlarmName, Details, Message),
    emqx_alarm:safe_deactivate(AlarmName),
    ?assertNotReceive({rule_called, _}),

    ok.

%% Smoke tests for `$events/client/ping`.
t_ping_event(_TCConfig) ->
    TestPidBin = list_to_binary(pid_to_list(self())),
    RuleId = <<"client_ping">>,
    {201, _} = create_rule(#{
        <<"id">> => RuleId,
        <<"sql">> => iolist_to_binary([
            <<" select * from ">>,
            <<" \"$events/client/ping\" ">>
        ]),
        <<"actions">> => [
            #{
                <<"function">> => <<?MODULE_STRING, ":spy_action">>,
                <<"args">> => #{<<"pid">> => TestPidBin}
            }
        ]
    }),
    {ok, C} = emqtt:start_link(),
    {ok, _} = emqtt:connect(C),
    pong = emqtt:ping(C),
    ok = emqtt:stop(C),
    ?assertReceive(
        {rule_called, #{
            selected := #{event := 'client.ping'},
            envs := #{
                metadata := #{
                    matched := <<"$events/client/ping">>,
                    trigger := <<"$events/client/ping">>
                }
            }
        }}
    ),
    ok.

%% Checks that, when removing a rule with a wildcard, we remove the hook function for each
%% event for which such rule is the last referencing one.
t_remove_rule_with_wildcard(_Config) ->
    %% This only hooks on `'message.publish'`.
    RuleId1 = <<"simple">>,
    {201, _} = create_rule(#{
        <<"id">> => RuleId1,
        <<"sql">> => iolist_to_binary([
            <<" select * from ">>,
            <<" \"concrete/topic\" ">>
        ]),
        <<"actions">> => []
    }),
    %% This hooks on all `$events/#`
    RuleId2 = <<"all">>,
    {201, _} = create_rule(#{
        <<"id">> => RuleId2,
        <<"sql">> => iolist_to_binary([
            <<" select * from ">>,
            <<" \"$events/#\" ">>
        ]),
        <<"actions">> => []
    }),
    Events = ['message.publish' | emqx_rule_events:match_event_names(<<"$events/#">>)],
    ListRuleHooks = fun() ->
        [
            E
         || E <- Events,
            {callback, {emqx_rule_events, _, _}, _, _} <- emqx_hooks:lookup(E)
        ]
    end,
    ?assertEqual(lists:sort(Events), lists:sort(ListRuleHooks())),
    {204, _} = delete_rule(RuleId2),
    %% Should have cleared up all hooks but `'message.publish'``.
    ?retry(100, 10, ?assertMatch(['message.publish'], ListRuleHooks())),
    {204, _} = delete_rule(RuleId1),
    ?assertMatch([], ListRuleHooks()),
    ok.

%% Smoke tests for `last_modified_at' field when creating/updating a rule.
t_last_modified_at(_Config) ->
    Id = <<"last_mod_at">>,
    CreateParams = #{
        <<"id">> => Id,
        <<"sql">> => iolist_to_binary([
            <<" select * from \"t/a\" ">>
        ]),
        <<"actions">> => [
            #{<<"function">> => <<"console">>}
        ]
    },
    {201, Res} = create_rule(CreateParams),
    ?assertMatch(
        #{
            <<"created_at">> := CreatedAt,
            <<"last_modified_at">> := CreatedAt
        },
        Res
    ),
    ?assertMatch(
        {200, #{
            <<"created_at">> := CreatedAt,
            <<"last_modified_at">> := CreatedAt
        }},
        get_rule(Id)
    ),
    ?assertMatch(
        {200, #{
            <<"data">> := [
                #{
                    <<"created_at">> := CreatedAt,
                    <<"last_modified_at">> := CreatedAt
                }
            ]
        }},
        list_rules()
    ),
    #{
        <<"created_at">> := CreatedAt,
        <<"last_modified_at">> := CreatedAt
    } = Res,
    ct:sleep(10),
    UpdateParams = maps:without([<<"id">>], CreateParams),
    {200, UpdateRes} = update_rule(Id, UpdateParams),
    ?assertMatch(
        #{
            <<"created_at">> := CreatedAt,
            <<"last_modified_at">> := LastModifiedAt
        } when LastModifiedAt =/= CreatedAt,
        UpdateRes,
        #{created_at => CreatedAt}
    ),
    #{<<"last_modified_at">> := LastModifiedAt} = UpdateRes,
    ?assertMatch(
        {200, #{
            <<"created_at">> := CreatedAt,
            <<"last_modified_at">> := LastModifiedAt
        }},
        get_rule(Id)
    ),
    ?assertMatch(
        {200, #{
            <<"data">> := [
                #{
                    <<"created_at">> := CreatedAt,
                    <<"last_modified_at">> := LastModifiedAt
                }
            ]
        }},
        list_rules()
    ),
    ok.

%% This verifies that we don't attempt to transform keys in the `details' value of an
%% alarm activated/deactivated rule test to atoms.
t_alarm_details_with_unknown_atom_key(_Config) ->
    Cases = [
        #{
            expected => #{code => 200},
            hint => <<
                "the original bug was that this failed with 500 when"
                " trying to convert a binary to existing atom"
            >>,
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"event_type">> => <<"alarm_activated">>,
                            <<"name">> => <<"alarm_name">>,
                            <<"details">> => #{
                                <<"some_key_that_is_not_a_known_atom">> => <<"yes">>
                            },
                            <<"message">> => <<"boom">>,
                            <<"activated_at">> => 1736512728666
                        },
                    <<"sql">> =>
                        <<"SELECT\n  *\nFROM\n  \"$events/sys/alarm_activated\" ">>
                }
        },
        #{
            expected => #{code => 200},
            hint => <<
                "the original bug was that this failed with 500 when"
                " trying to convert a binary to existing atom"
            >>,
            input =>
                #{
                    <<"context">> =>
                        #{
                            <<"event_type">> => <<"alarm_deactivated">>,
                            <<"name">> => <<"alarm_name">>,
                            <<"details">> => #{
                                <<"some_key_that_is_not_a_known_atom">> => <<"yes">>
                            },
                            <<"message">> => <<"boom">>,
                            <<"activated_at">> => 1736512728666,
                            <<"deactivated_at">> => 1736512828666
                        },
                    <<"sql">> =>
                        <<"SELECT\n  *\nFROM\n  \"$events/sys/alarm_deactivated\" ">>
                }
        }
    ],
    Failures = lists:filtermap(fun do_t_rule_test_smoke/1, Cases),
    ?assertEqual([], Failures),
    ok.

%% Verifies that we enrich the list response with status about the Actions in each rule,
%% if available.
t_action_details() ->
    [{matrix, true}].
t_action_details(matrix) ->
    [
        [?local, ?global_namespace],
        [?local, ?namespaced]
    ];
t_action_details(TCConfig0) ->
    ExtraAppSpecs = [
        emqx_bridge_mqtt,
        emqx_bridge
    ],
    ExtraApps = emqx_cth_suite:start_apps(
        ExtraAppSpecs,
        #{work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, TCConfig0)}
    ),
    on_exit(fun() -> emqx_cth_suite:stop_apps(ExtraApps) end),

    {ok, APIKey} = emqx_common_test_http:create_default_app(),
    TCConfig1 = [{api_key, APIKey} | TCConfig0],
    AuthHeader =
        case namespace_of(TCConfig1) of
            ?global_namespace -> auth_header(TCConfig1);
            ?namespaced -> ensure_namespaced_api_key(?NS, TCConfig1)
        end,
    TCConfig = [{auth_header, AuthHeader} | TCConfig1],

    CreateBridge = fun(Name, MQTTPort) ->
        TCConfig2 = [
            {connector_type, <<"mqtt">>},
            {connector_name, Name},
            {connector_config,
                emqx_bridge_schema_testlib:mqtt_connector_config(#{
                    <<"server">> => <<"127.0.0.1:", (integer_to_binary(MQTTPort))/binary>>
                })},
            {bridge_kind, action},
            {action_type, <<"mqtt">>},
            {action_name, Name},
            {action_config,
                emqx_bridge_schema_testlib:mqtt_action_config(#{
                    <<"connector">> => Name
                })}
            | TCConfig
        ],
        {201, _} = emqx_bridge_v2_testlib:create_connector_api2(TCConfig2, #{}),
        {201, _} = emqx_bridge_v2_testlib:create_action_api2(TCConfig2, #{}),
        ok
    end,
    on_exit(fun emqx_bridge_v2_testlib:delete_all_bridges_and_connectors/0),
    ok = CreateBridge(<<"a1">>, 1883),
    %% Bad port: will be disconnected
    ok = CreateBridge(<<"a2">>, 9999),

    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfig)),

    ActionId1 = <<"mqtt:a1">>,
    ActionId2 = <<"mqtt:a2">>,
    %% This onw does not exist.
    ActionId3 = <<"mqtt:a3">>,
    Base = #{<<"sql">> => <<"select true from t">>},
    {201, _} = create(Base#{<<"id">> => <<"1">>, <<"actions">> => [ActionId1]}, TCConfig),
    {201, _} = create(Base#{<<"id">> => <<"2">>, <<"actions">> => [ActionId2]}, TCConfig),
    {201, _} = create(
        Base#{<<"id">> => <<"3">>, <<"actions">> => [ActionId2, ActionId1]}, TCConfig
    ),
    {201, _} = create(Base#{<<"id">> => <<"4">>, <<"actions">> => [ActionId3]}, TCConfig),

    ?assertMatch(
        {200, #{
            <<"data">> := [
                #{
                    <<"action_details">> := [
                        #{
                            <<"type">> := <<"mqtt">>,
                            <<"name">> := <<"a3">>,
                            <<"status">> := <<"not_found">>
                        }
                    ]
                },
                #{
                    <<"action_details">> := [
                        #{
                            <<"type">> := <<"mqtt">>,
                            <<"name">> := <<"a2">>,
                            <<"status">> := <<"disconnected">>
                        },
                        #{
                            <<"type">> := <<"mqtt">>,
                            <<"name">> := <<"a1">>,
                            <<"status">> := <<"connected">>
                        }
                    ]
                },
                #{
                    <<"action_details">> := [
                        #{
                            <<"type">> := <<"mqtt">>,
                            <<"name">> := <<"a2">>,
                            <<"status">> := <<"disconnected">>
                        }
                    ]
                },
                #{
                    <<"action_details">> := [
                        #{
                            <<"type">> := <<"mqtt">>,
                            <<"name">> := <<"a1">>,
                            <<"status">> := <<"connected">>
                        }
                    ]
                }
            ]
        }},
        list(TCConfig)
    ),
    ok.

%% Checks that `/rules/:id/test` does not reply with 412 (no match) when the rule uses
%% legacy event topics.
t_rule_simulation_legacy_topics(_Config) ->
    Cases = [
        #{
            topic => <<"$events/client_connected">>,
            context => client_connected_context(),
            expected => #{code => 200}
        }
    ],
    Failures = lists:filtermap(fun do_rule_simulation_simple/1, Cases),
    ?assertEqual([], Failures),
    ok.

-doc """
Smoke tests for CRUD operations on namespaced rules.

  - Namespaced users should only see and be able to mutate resources in their namespaces.
""".
t_namespaced_crud(TCConfig0) when is_list(TCConfig0) ->
    %% Worth checking in a clustered setup?
    Node = node(),
    MQTTPort = get_tcp_mqtt_port(Node),
    {ok, APIKey} = erpc:call(Node, emqx_common_test_http, create_default_app, []),
    TCConfig = [{node, Node}, {api_key, APIKey} | TCConfig0],

    AuthHeaderGlobal = emqx_common_test_http:auth_header(APIKey),
    TCConfigGlobal = [{auth_header, AuthHeaderGlobal} | TCConfig],
    NS1 = <<"ns1">>,
    AuthHeaderNS1 = ensure_namespaced_api_key(NS1, TCConfig),
    TCConfigNS1 = [{auth_header, AuthHeaderNS1} | TCConfig],
    NS2 = <<"ns2">>,
    AuthHeaderNS2 = ensure_namespaced_api_key(NS2, TCConfig),
    TCConfigNS2 = [{auth_header, AuthHeaderNS2} | TCConfig],

    AuthHeaderViewerNS1 = ensure_namespaced_api_key(
        NS1, #{name => <<"viewer">>, role => viewer}, TCConfig
    ),
    TCConfigViewerNS1 = [{auth_header, AuthHeaderViewerNS1} | TCConfig],

    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfigGlobal)),
    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfigNS1)),
    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfigNS2)),

    %% Create a few simple rules (no references to actions/sources)
    RuleTopic1 = <<"t">>,
    IdGlobal = <<"id_global">>,
    IdNS1 = <<"id_ns1">>,
    IdNS2 = <<"id_ns2">>,
    RepublishAction = #{
        <<"function">> => <<"republish">>,
        <<"args">> => #{
            <<"topic">> => <<"rep/${.topic}/${.ns}">>,
            <<"qos">> => 2,
            <<"payload">> => <<"${.}">>
        }
    },
    ConfigGlobal = rule_config(#{
        <<"id">> => IdGlobal,
        <<"description">> => <<"global">>,
        <<"sql">> => fmt(<<"select *, 'global' as ns from ${t}">>, #{t => RuleTopic1}),
        <<"actions">> => [RepublishAction]
    }),
    ConfigNS1 = rule_config(#{
        <<"id">> => IdNS1,
        <<"description">> => <<"ns1">>,
        <<"sql">> => fmt(<<"select *, 'ns1' as ns from ${t}">>, #{t => RuleTopic1}),
        <<"actions">> => [RepublishAction]
    }),
    ConfigNS2 = rule_config(#{
        <<"id">> => IdNS2,
        <<"description">> => <<"ns2">>,
        <<"sql">> => fmt(<<"select *, 'ns2' as ns from ${t}">>, #{t => RuleTopic1}),
        <<"actions">> => [RepublishAction]
    }),

    ?assertMatch(
        {201, #{
            <<"namespace">> := null,
            <<"id">> := IdGlobal,
            <<"description">> := <<"global">>
        }},
        create(ConfigGlobal, TCConfigGlobal)
    ),
    ?assertMatch(
        {201, #{
            <<"namespace">> := NS1,
            <<"id">> := IdNS1,
            <<"description">> := <<"ns1">>
        }},
        create(ConfigNS1, TCConfigNS1)
    ),
    ?assertMatch(
        {201, #{
            <<"namespace">> := NS2,
            <<"id">> := IdNS2,
            <<"description">> := <<"ns2">>
        }},
        create(ConfigNS2, TCConfigNS2)
    ),

    %% Global admin sees all namespaces by default
    {200, #{<<"data">> := ListAll0}} = list(TCConfigGlobal),
    ?assertMatch(
        [
            #{
                <<"namespace">> := null,
                <<"id">> := IdGlobal,
                <<"description">> := <<"global">>
            },
            #{
                <<"namespace">> := NS1,
                <<"id">> := IdNS1,
                <<"description">> := NS1
            },
            #{
                <<"namespace">> := NS2,
                <<"id">> := IdNS2,
                <<"description">> := NS2
            }
        ],
        lists:sort(ListAll0)
    ),

    ?assertMatch(
        {200, #{
            <<"data">> := [
                #{
                    <<"namespace">> := null,
                    <<"id">> := IdGlobal,
                    <<"description">> := <<"global">>
                }
            ]
        }},
        list(TCConfigGlobal, #{only_global => true})
    ),
    ?assertMatch(
        {200, #{
            <<"data">> := [
                #{
                    <<"namespace">> := NS1,
                    <<"id">> := IdNS1,
                    <<"description">> := <<"ns1">>
                }
            ]
        }},
        list(TCConfigNS1)
    ),
    ?assertMatch(
        {200, #{
            <<"data">> := [
                #{
                    <<"namespace">> := NS2,
                    <<"id">> := IdNS2,
                    <<"description">> := <<"ns2">>
                }
            ]
        }},
        list(TCConfigNS2)
    ),

    ?assertMatch(
        {200, #{
            <<"namespace">> := null,
            <<"description">> := <<"global">>
        }},
        get(IdGlobal, TCConfigGlobal)
    ),
    ?assertMatch(
        {200, #{
            <<"namespace">> := NS1,
            <<"description">> := <<"ns1">>
        }},
        get(IdNS1, TCConfigNS1)
    ),
    ?assertMatch(
        {200, #{
            <<"namespace">> := NS2,
            <<"description">> := <<"ns2">>
        }},
        get(IdNS2, TCConfigNS2)
    ),

    ?assertMatch({404, _}, get(IdGlobal, TCConfigNS1)),
    ?assertMatch({404, _}, get(IdGlobal, TCConfigNS2)),
    ?assertMatch({404, _}, get(IdNS1, TCConfigGlobal)),
    ?assertMatch({404, _}, get(IdNS1, TCConfigNS2)),

    %% Update
    ?assertMatch(
        {200, #{
            <<"namespace">> := null,
            <<"id">> := IdGlobal,
            <<"description">> := <<"updated global">>
        }},
        update(IdGlobal, ConfigGlobal#{<<"description">> => <<"updated global">>}, TCConfigGlobal)
    ),
    ?assertMatch(
        {200, #{
            <<"namespace">> := NS1,
            <<"id">> := IdNS1,
            <<"description">> := <<"updated ns1">>
        }},
        update(IdNS1, ConfigNS1#{<<"description">> => <<"updated ns1">>}, TCConfigNS1)
    ),
    ?assertMatch(
        {200, #{
            <<"namespace">> := NS2,
            <<"id">> := IdNS2,
            <<"description">> := <<"updated ns2">>
        }},
        update(IdNS2, ConfigNS2#{<<"description">> => <<"updated ns2">>}, TCConfigNS2)
    ),

    ?assertMatch(
        {200, #{<<"data">> := [#{<<"id">> := IdGlobal, <<"description">> := <<"updated global">>}]}},
        list(TCConfigGlobal, #{only_global => true})
    ),
    ?assertMatch(
        {200, #{<<"data">> := [#{<<"id">> := IdNS1, <<"description">> := <<"updated ns1">>}]}},
        list(TCConfigNS1)
    ),
    ?assertMatch(
        {200, #{<<"data">> := [#{<<"id">> := IdNS2, <<"description">> := <<"updated ns2">>}]}},
        list(TCConfigNS2)
    ),

    ?assertMatch(
        {200, #{<<"description">> := <<"updated global">>}}, get(IdGlobal, TCConfigGlobal)
    ),
    ?assertMatch({200, #{<<"description">> := <<"updated ns1">>}}, get(IdNS1, TCConfigNS1)),
    ?assertMatch({200, #{<<"description">> := <<"updated ns2">>}}, get(IdNS2, TCConfigNS2)),

    ?assertMatch({404, _}, get(IdGlobal, TCConfigNS1)),
    ?assertMatch({404, _}, get(IdGlobal, TCConfigNS2)),
    ?assertMatch({404, _}, get(IdNS1, TCConfigGlobal)),
    ?assertMatch({404, _}, get(IdNS1, TCConfigNS2)),

    %% Trigger rule / check topic index
    {ok, C} = emqtt:start_link(#{port => MQTTPort, proto_ver => v5}),
    {ok, _} = emqtt:connect(C),
    {ok, _, _} = emqtt:subscribe(C, <<"rep/#">>, [{qos, 2}]),

    %% Same rule topic is used by all rules here.
    {ok, _} = emqtt:publish(C, RuleTopic1, <<"hello!">>, [{qos, 2}]),
    ?assertReceivePublish(
        #{
            payload := #{<<"metadata">> := #{<<"rule_id">> := IdGlobal}},
            topic := <<"rep/t/global">>
        }
    ),
    ?assertReceivePublish(
        #{
            payload := #{<<"metadata">> := #{<<"rule_id">> := IdNS1}},
            topic := <<"rep/t/ns1">>
        }
    ),
    ?assertReceivePublish(
        #{
            payload := #{<<"metadata">> := #{<<"rule_id">> := IdNS2}},
            topic := <<"rep/t/ns2">>
        }
    ),
    ?assertNotReceive({publish, _}),

    %% Metrics
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"actions.discarded">> := 0,
                <<"actions.failed">> := 0,
                <<"actions.failed.out_of_service">> := 0,
                <<"actions.failed.unknown">> := 0,
                <<"actions.success">> := 1,
                <<"actions.total">> := 1,
                <<"failed">> := 0,
                <<"failed.exception">> := 0,
                <<"failed.no_result">> := 0,
                <<"matched">> := 1,
                <<"matched.rate">> := _,
                <<"matched.rate.last5m">> := _,
                <<"matched.rate.max">> := _,
                <<"passed">> := 1
            }
        }},
        get_metrics(IdGlobal, TCConfigGlobal)
    ),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"actions.discarded">> := 0,
                <<"actions.failed">> := 0,
                <<"actions.failed.out_of_service">> := 0,
                <<"actions.failed.unknown">> := 0,
                <<"actions.success">> := 1,
                <<"actions.total">> := 1,
                <<"failed">> := 0,
                <<"failed.exception">> := 0,
                <<"failed.no_result">> := 0,
                <<"matched">> := 1,
                <<"matched.rate">> := _,
                <<"matched.rate.last5m">> := _,
                <<"matched.rate.max">> := _,
                <<"passed">> := 1
            }
        }},
        get_metrics(IdNS1, TCConfigNS1)
    ),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"actions.discarded">> := 0,
                <<"actions.failed">> := 0,
                <<"actions.failed.out_of_service">> := 0,
                <<"actions.failed.unknown">> := 0,
                <<"actions.success">> := 1,
                <<"actions.total">> := 1,
                <<"failed">> := 0,
                <<"failed.exception">> := 0,
                <<"failed.no_result">> := 0,
                <<"matched">> := 1,
                <<"matched.rate">> := _,
                <<"matched.rate.last5m">> := _,
                <<"matched.rate.max">> := _,
                <<"passed">> := 1
            }
        }},
        get_metrics(IdNS2, TCConfigNS2)
    ),

    ?assertMatch({204, _}, reset_metrics(IdNS2, TCConfigNS2)),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"actions.total">> := 1,
                <<"matched">> := 1,
                <<"passed">> := 1
            }
        }},
        get_metrics(IdGlobal, TCConfigGlobal)
    ),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"actions.total">> := 1,
                <<"matched">> := 1,
                <<"passed">> := 1
            }
        }},
        get_metrics(IdNS1, TCConfigNS1)
    ),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"actions.total">> := 0,
                <<"matched">> := 0,
                <<"passed">> := 0
            }
        }},
        get_metrics(IdNS2, TCConfigNS2)
    ),

    ?assertMatch({204, _}, reset_metrics(IdGlobal, TCConfigGlobal)),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"actions.total">> := 0,
                <<"matched">> := 0,
                <<"passed">> := 0
            }
        }},
        get_metrics(IdGlobal, TCConfigGlobal)
    ),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"actions.total">> := 1,
                <<"matched">> := 1,
                <<"passed">> := 1
            }
        }},
        get_metrics(IdNS1, TCConfigNS1)
    ),
    ?assertMatch(
        {200, #{
            <<"metrics">> := #{
                <<"actions.total">> := 0,
                <<"matched">> := 0,
                <<"passed">> := 0
            }
        }},
        get_metrics(IdNS2, TCConfigNS2)
    ),

    %% Simulate
    %% Non-simulation tests don't have anything that depends on namespaces.  Simulate
    %% exercises existing real rules.
    SimulatedEncPayload = emqx_utils_json:encode(#{<<"just">> => <<"testing">>}),
    SimulateParams = #{
        <<"context">> => #{
            <<"clientid">> => <<"c_emqx">>,
            <<"event_type">> => <<"message_publish">>,
            <<"username">> => <<"u_emqx">>,
            <<"payload">> => SimulatedEncPayload,
            <<"qos">> => 1,
            <<"topic">> => RuleTopic1
        },
        <<"stop_action_after_template_rendering">> => false
    },
    ?assertMatch({200, _}, simulate(IdGlobal, SimulateParams, TCConfigGlobal)),
    ?assertMatch({200, _}, simulate(IdNS1, SimulateParams, TCConfigNS1)),
    ?assertMatch({200, _}, simulate(IdNS2, SimulateParams, TCConfigNS2)),

    ?assertReceivePublish(
        #{
            payload := #{
                <<"payload">> := SimulatedEncPayload,
                <<"metadata">> := #{<<"rule_id">> := IdGlobal}
            },
            topic := <<"rep/t/global">>
        }
    ),
    ?assertReceivePublish(
        #{
            payload := #{
                <<"payload">> := SimulatedEncPayload,
                <<"metadata">> := #{<<"rule_id">> := IdNS1}
            },
            topic := <<"rep/t/ns1">>
        }
    ),
    ?assertReceivePublish(
        #{
            payload := #{
                <<"payload">> := SimulatedEncPayload,
                <<"metadata">> := #{<<"rule_id">> := IdNS2}
            },
            topic := <<"rep/t/ns2">>
        }
    ),
    ?assertNotReceive({publish, _}),

    %% Rule engine settings belong to the cluster.
    {200, RootConfig0} = get_rule_engine_config(TCConfigGlobal),
    ?assertMatch(
        {200, #{<<"jq_function_default_timeout">> := 1_000}},
        set_rule_engine_config(
            RootConfig0#{<<"jq_function_default_timeout">> := 1_000}, TCConfigGlobal
        )
    ),
    lists:foreach(
        fun(TCConfigNS) ->
            ?assertEqual({200, #{}}, get_rule_engine_config(TCConfigNS)),
            ?assertEqual({200, #{}}, set_rule_engine_config(#{}, TCConfigNS)),
            ?assertMatch(
                {400, _},
                set_rule_engine_config(#{<<"jq_function_default_timeout">> => 2_000}, TCConfigNS)
            ),
            ?assertMatch({200, #{<<"data">> := [_]}}, list(TCConfigNS))
        end,
        [TCConfigNS1, TCConfigNS2]
    ),
    ?assertMatch(
        {200, #{<<"jq_function_default_timeout">> := 1_000}},
        get_rule_engine_config(TCConfigGlobal)
    ),

    %% Viewer cannot mutate anything
    ?assertMatch({404, _}, get(IdNS2, TCConfigViewerNS1)),

    ?assertMatch({200, #{<<"data">> := [_]}}, list(TCConfigViewerNS1)),
    ?assertMatch({200, _}, get(IdNS1, TCConfigViewerNS1)),
    ?assertMatch({200, _}, get_metrics(IdNS1, TCConfigViewerNS1)),

    ?assertMatch({403, _}, create(ConfigNS1, TCConfigViewerNS1)),
    ?assertMatch({403, _}, update(IdNS1, ConfigNS1, TCConfigViewerNS1)),
    ?assertMatch({403, _}, delete(IdNS1, TCConfigViewerNS1)),
    ?assertMatch({403, _}, simulate(IdNS1, SimulateParams, TCConfigViewerNS1)),
    ?assertMatch({403, _}, reset_metrics(IdNS1, TCConfigViewerNS1)),

    ct:pal("Cross namespace requests"),

    ct:pal("Namespaced admin is confined to its own namespace."),
    ?assertMatch({403, _}, list(TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, get(IdNS2, TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, get(IdNS1, TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, get_metrics(IdNS1, TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, create(ConfigNS1, TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, update(IdNS1, ConfigNS1, TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, delete(IdNS1, TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, simulate(IdNS1, SimulateParams, TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, reset_metrics(IdNS1, TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, get_rule_engine_config(TCConfigNS1, #{ns => NS2})),
    ?assertMatch({403, _}, set_rule_engine_config(RootConfig0, TCConfigNS1, #{ns => NS2})),

    ct:pal("Global admin can read and mutate any namespace."),
    ?assertMatch(
        {200, #{<<"data">> := [#{<<"namespace">> := NS2, <<"id">> := IdNS2}]}},
        list(TCConfigGlobal, #{ns => NS2})
    ),
    ?assertMatch(
        {200, #{<<"data">> := [#{<<"namespace">> := NS1, <<"id">> := IdNS1}]}},
        list(TCConfigGlobal, #{ns => NS1})
    ),
    ?assertMatch({200, _}, get(IdNS2, TCConfigGlobal, #{ns => NS2})),
    ?assertMatch({200, _}, get_metrics(IdNS2, TCConfigGlobal, #{ns => NS2})),
    ?assertMatch({201, _}, create(ConfigNS1, TCConfigGlobal, #{ns => NS2})),
    ?assertMatch({200, _}, update(IdNS1, ConfigNS1, TCConfigGlobal, #{ns => NS2})),
    ?assertMatch({200, _}, simulate(IdNS1, SimulateParams, TCConfigGlobal, #{ns => NS2})),
    ?assertMatch({204, _}, reset_metrics(IdNS1, TCConfigGlobal, #{ns => NS2})),
    ?assertEqual({200, #{}}, get_rule_engine_config(TCConfigGlobal, #{ns => NS2})),
    ?assertEqual({200, #{}}, set_rule_engine_config(#{}, TCConfigGlobal, #{ns => NS2})),
    ?assertMatch({400, _}, set_rule_engine_config(RootConfig0, TCConfigGlobal, #{ns => NS2})),
    ?assertMatch({204, _}, delete(IdNS1, TCConfigGlobal, #{ns => NS2})),

    %% Delete
    ?assertMatch({204, _}, delete(IdNS2, TCConfigNS2)),

    ?assertMatch({200, #{<<"data">> := [_]}}, list(TCConfigGlobal, #{only_global => true})),
    ?assertMatch({200, #{<<"data">> := [_]}}, list(TCConfigNS1)),
    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfigNS2)),

    ?assertMatch({200, _}, get(IdGlobal, TCConfigGlobal)),
    ?assertMatch({200, _}, get(IdNS1, TCConfigNS1)),
    ?assertMatch({404, _}, get(IdNS2, TCConfigNS2)),

    ?assertMatch({200, _}, get_metrics(IdGlobal, TCConfigGlobal)),
    ?assertMatch({200, _}, get_metrics(IdNS1, TCConfigNS1)),
    ?assertMatch({404, _}, get_metrics(IdNS2, TCConfigNS2)),

    ?assertMatch({204, _}, reset_metrics(IdGlobal, TCConfigGlobal)),
    ?assertMatch({204, _}, reset_metrics(IdNS1, TCConfigNS1)),
    ?assertMatch({404, _}, reset_metrics(IdNS2, TCConfigNS2)),

    ?assertMatch({200, _}, update(IdGlobal, ConfigGlobal, TCConfigGlobal)),
    ?assertMatch({200, _}, update(IdNS1, ConfigNS1, TCConfigNS1)),
    ?assertMatch({404, _}, update(IdNS2, ConfigNS2, TCConfigNS2)),

    ?assertMatch({404, _}, simulate(IdNS2, SimulateParams, TCConfigNS2)),

    ?assertMatch({204, _}, delete(IdGlobal, TCConfigGlobal)),

    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfigGlobal, #{only_global => true})),
    ?assertMatch({200, #{<<"data">> := [_]}}, list(TCConfigNS1)),
    ?assertMatch({200, #{<<"data">> := []}}, list(TCConfigNS2)),

    ?assertMatch({404, _}, get(IdGlobal, TCConfigGlobal)),
    ?assertMatch({200, _}, get(IdNS1, TCConfigNS1)),
    ?assertMatch({404, _}, get(IdNS2, TCConfigNS2)),

    ?assertMatch({204, _}, delete(IdNS1, TCConfigNS1)),

    ok = emqtt:stop(C),

    ok.

%% Verifies that the rule engine SQL kv_store_* functions are scoped to the
%% namespace bound to the API key used to exercise `/rule_test'.
t_namespaced_kv_store(TCConfig0) when is_list(TCConfig0) ->
    Node = node(),
    {ok, APIKey} = erpc:call(Node, emqx_common_test_http, create_default_app, []),
    TCConfig = [{node, Node}, {api_key, APIKey} | TCConfig0],
    TCConfigGlobal = [{auth_header, emqx_common_test_http:auth_header(APIKey)} | TCConfig],
    NS1 = <<"kv_ns1">>,
    NS2 = <<"kv_ns2">>,
    TCConfigNS1 = [{auth_header, ensure_namespaced_api_key(NS1, TCConfig)} | TCConfig],
    TCConfigNS2 = [{auth_header, ensure_namespaced_api_key(NS2, TCConfig)} | TCConfig],
    Key = <<"k">>,
    try
        ok = rule_test_kv_del(Key, TCConfigNS1),
        ok = rule_test_kv_del(Key, TCConfigNS2),
        ok = rule_test_kv_del(Key, TCConfigGlobal),

        ok = rule_test_kv_put(Key, <<"ns1">>, TCConfigNS1),
        ?assertEqual(<<"ns1">>, rule_test_kv_get(Key, TCConfigNS1)),
        ?assertEqual(undefined, rule_test_kv_get(Key, TCConfigNS2)),
        ?assertEqual(undefined, rule_test_kv_get(Key, TCConfigGlobal)),

        ok = rule_test_kv_put(Key, <<"global">>, TCConfigGlobal),
        ?assertEqual(<<"global">>, rule_test_kv_get(Key, TCConfigGlobal)),
        ?assertEqual(<<"ns1">>, rule_test_kv_get(Key, TCConfigNS1)),
        ?assertEqual(undefined, rule_test_kv_get(Key, TCConfigNS2)),
        ok
    after
        ok = rule_test_kv_del(Key, TCConfigNS1),
        ok = rule_test_kv_del(Key, TCConfigNS2),
        ok = rule_test_kv_del(Key, TCConfigGlobal)
    end.

rule_test_kv_put(Key, Val, TCConfig) ->
    SQL = <<
        "select kv_store_put('",
        Key/binary,
        "', '",
        Val/binary,
        "') as r from \"t/kv_store\""
    >>,
    {200, _} = rule_test(#{<<"sql">> => SQL, <<"context">> => rule_test_context()}, TCConfig),
    ok.

rule_test_kv_get(Key, TCConfig) ->
    SQL = <<"select kv_store_get('", Key/binary, "') as v from \"t/kv_store\"">>,
    {200, Body} = rule_test(#{<<"sql">> => SQL, <<"context">> => rule_test_context()}, TCConfig),
    %% Missing values are serialized as the string <<"undefined">> by the API.
    case maps:get(<<"v">>, Body, null) of
        null -> undefined;
        <<"undefined">> -> undefined;
        Val -> Val
    end.

rule_test_kv_del(Key, TCConfig) ->
    SQL = <<"select kv_store_del('", Key/binary, "') as r from \"t/kv_store\"">>,
    {200, _} = rule_test(#{<<"sql">> => SQL, <<"context">> => rule_test_context()}, TCConfig),
    ok.

rule_test_context() ->
    #{
        <<"clientid">> => <<"c_emqx">>,
        <<"event_type">> => <<"message_publish">>,
        <<"payload">> => <<"{}">>,
        <<"qos">> => 0,
        <<"topic">> => <<"t/kv_store">>,
        <<"username">> => <<"u_emqx">>
    }.

rule_test(Params, TCConfig) ->
    Node = get_value(node, TCConfig),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["rule_test"]),
            body => Params,
            auth_header => AuthHeader
        })
    end).

-doc """
Regression test for #18653/#18664's class of bug: audit records for a rule
creation must identify the namespace, both for a global admin's
implicit-global rule and a namespaced admin's implicit-own-namespace rule
(no `?ns=' in either case).
""".
t_rule_audit_records_namespace(TCConfig0) when is_list(TCConfig0) ->
    Node = node(),
    {ok, APIKey} = erpc:call(Node, emqx_common_test_http, create_default_app, []),
    TCConfig = [{node, Node}, {api_key, APIKey} | TCConfig0],
    AuthHeaderGlobal = emqx_common_test_http:auth_header(APIKey),
    TCConfigGlobal = [{auth_header, AuthHeaderGlobal} | TCConfig],
    Ns = <<"rule_audit_ns">>,
    AuthHeaderNs = ensure_namespaced_api_key(Ns, TCConfig),
    TCConfigNs = [{auth_header, AuthHeaderNs} | TCConfig],

    StartAt = erlang:system_time(microsecond),
    RuleTopic = <<"t">>,
    ConfigGlobal = rule_config(#{
        <<"id">> => <<"audit_rule_global">>,
        <<"sql">> => fmt(<<"select * from ${t}">>, #{t => RuleTopic})
    }),
    ConfigNs = rule_config(#{
        <<"id">> => <<"audit_rule_ns">>,
        <<"sql">> => fmt(<<"select * from ${t}">>, #{t => RuleTopic})
    }),
    ?assertMatch({201, #{<<"namespace">> := null}}, create(ConfigGlobal, TCConfigGlobal)),
    ?assertMatch({201, #{<<"namespace">> := Ns}}, create(ConfigNs, TCConfigNs)),

    Entries = wait_for_audit_entries(<<"/rules">>, StartAt, 2, 2000),
    Namespaces = lists:sort([audit_namespace_of(E) || E <- Entries]),
    ?assertEqual(lists:sort([<<"global">>, Ns]), Namespaces),
    ok.

%% The audit write happens after the HTTP response is already sent (see
%% minirest_handler:init/2), so poll for a bit rather than assume the record
%% is there the instant the request returns.
wait_for_audit_entries(_OperationId, _StartAt, _ExpectedCount, RemainMs) when RemainMs =< 0 ->
    ct:fail(audit_entries_not_found_in_time);
wait_for_audit_entries(OperationId, StartAt, ExpectedCount, RemainMs) ->
    Entries = audit_entries_since(OperationId, StartAt),
    case length(Entries) >= ExpectedCount of
        true ->
            Entries;
        false ->
            SleepMs = 100,
            ct:sleep(SleepMs),
            wait_for_audit_entries(OperationId, StartAt, ExpectedCount, RemainMs - SleepMs)
    end.

audit_entries_since(OperationId, StartAt) ->
    URL = emqx_mgmt_api_test_util:api_path(["audit"]),
    QueryParams = #{
        <<"operation_id">> => OperationId,
        <<"gte_created_at">> => integer_to_binary(StartAt),
        <<"limit">> => <<"100">>
    },
    {200, #{<<"data">> := Data}} =
        emqx_bridge_v2_testlib:simple_request(#{
            method => get, url => URL, query_params => QueryParams
        }),
    Data.

audit_namespace_of(#{<<"http_request">> := #{<<"namespace">> := Ns}}) -> Ns.

-doc """
Verifies that rules referencing actions are restricted to their namespaces.
""".
t_namespaced_actions() ->
    [{matrix, true}].
t_namespaced_actions(matrix) ->
    [[?local, actions]];
t_namespaced_actions(TCConfig0) when is_list(TCConfig0) ->
    %% Worth checking in a clustered setup?
    Node = node(),
    TCConfig = [{node, Node} | TCConfig0],
    #{
        bridge_id := BridgeId,
        remote_topic := RemoteTopic,
        mqtt_port := MQTTPort,
        namespaces := [?global_ns, NS1, NS2]
    } = Params = setup_namespaced_actions_sources_scenario(TCConfig),
    #{
        tc_configs := #{
            ?global_ns := TCConfigGlobal,
            NS1 := TCConfigNS1,
            NS2 := TCConfigNS2
        }
    } = Params,

    RuleTopicGlobal = <<"global">>,
    RuleTopicNS1 = <<"ns1">>,
    RuleTopicNS2 = <<"ns2">>,
    IdGlobal = <<"id_global">>,
    IdNS1 = <<"id_ns1">>,
    IdNS2 = <<"id_ns2">>,
    ConfigGlobal = rule_config(#{
        <<"id">> => IdGlobal,
        <<"description">> => <<"global">>,
        <<"sql">> => fmt(<<"select *, 'global' as ns from ${t}">>, #{t => RuleTopicGlobal}),
        <<"actions">> => [BridgeId]
    }),
    ConfigNS1 = rule_config(#{
        <<"id">> => IdNS1,
        <<"description">> => <<"ns1">>,
        <<"sql">> => fmt(<<"select *, 'ns1' as ns from ${t}">>, #{t => RuleTopicNS1}),
        <<"actions">> => [BridgeId]
    }),
    ConfigNS2 = rule_config(#{
        <<"id">> => IdNS2,
        <<"description">> => <<"ns2">>,
        <<"sql">> => fmt(<<"select *, 'ns2' as ns from ${t}">>, #{t => RuleTopicNS2}),
        <<"actions">> => [BridgeId]
    }),

    ?assertMatch(
        {201, #{<<"id">> := IdGlobal, <<"description">> := <<"global">>}},
        create(ConfigGlobal, TCConfigGlobal)
    ),
    ?assertMatch(
        {201, #{<<"id">> := IdNS1, <<"description">> := <<"ns1">>}},
        create(ConfigNS1, TCConfigNS1)
    ),
    ?assertMatch(
        {201, #{<<"id">> := IdNS2, <<"description">> := <<"ns2">>}},
        create(ConfigNS2, TCConfigNS2)
    ),

    {ok, C} = emqtt:start_link(#{port => MQTTPort, proto_ver => v5}),
    {ok, _} = emqtt:connect(C),
    {ok, _, _} = emqtt:subscribe(C, RemoteTopic, [{qos, 2}]),

    {ok, _} = emqtt:publish(C, RuleTopicNS1, <<"hello ns1">>, [{qos, 2}]),
    ?assertReceivePublish(
        #{
            payload := #{
                <<"ns">> := <<"ns1">>,
                <<"metadata">> := #{<<"rule_id">> := IdNS1}
            },
            topic := RemoteTopic
        }
    ),
    ?assertNotReceive({publish, _}),

    {ok, _} = emqtt:publish(C, RuleTopicGlobal, <<"hello global">>, [{qos, 2}]),
    ?assertReceivePublish(
        #{
            payload := #{
                <<"ns">> := <<"global">>,
                <<"metadata">> := #{<<"rule_id">> := IdGlobal}
            },
            topic := RemoteTopic
        }
    ),
    ?assertNotReceive({publish, _}),

    ok = emqtt:stop(C),

    ok.

-doc """
Verifies that rules referencing sources are restricted to their namespaces.
""".
t_namespaced_sources() ->
    [{matrix, true}].
t_namespaced_sources(matrix) ->
    [[?local, sources]];
t_namespaced_sources(TCConfig0) when is_list(TCConfig0) ->
    %% Worth checking in a clustered setup?
    Node = node(),
    TCConfig = [{node, Node} | TCConfig0],
    #{
        bridge_id := BridgeId,
        remote_topic := RemoteTopic,
        mqtt_port := MQTTPort,
        namespaces := [?global_ns, NS1, NS2]
    } = Params = setup_namespaced_actions_sources_scenario(TCConfig),
    #{
        tc_configs := #{
            ?global_ns := TCConfigGlobal,
            NS1 := TCConfigNS1,
            NS2 := TCConfigNS2
        }
    } = Params,
    HookPoint = emqx_bridge_v2:source_hookpoint(BridgeId),

    IdGlobal = <<"id_global">>,
    IdNS1 = <<"id_ns1">>,
    IdNS2 = <<"id_ns2">>,
    RepublishAction = #{
        <<"function">> => <<"republish">>,
        <<"args">> => #{
            <<"topic">> => <<"rep/${.topic}/${.ns}">>,
            <<"qos">> => 2,
            <<"payload">> => <<"${.}">>
        }
    },
    ConfigGlobal = rule_config(#{
        <<"id">> => IdGlobal,
        <<"description">> => <<"global">>,
        <<"sql">> => fmt(<<"select *, 'global' as ns from \"${t}\"">>, #{t => HookPoint}),
        <<"actions">> => [RepublishAction]
    }),
    ConfigNS1 = rule_config(#{
        <<"id">> => IdNS1,
        <<"description">> => <<"ns1">>,
        <<"sql">> => fmt(<<"select *, 'ns1' as ns from \"${t}\"">>, #{t => HookPoint}),
        <<"actions">> => [RepublishAction]
    }),
    ConfigNS2 = rule_config(#{
        <<"id">> => IdNS2,
        <<"description">> => <<"ns2">>,
        <<"sql">> => fmt(<<"select *, 'ns2' as ns from \"${t}\"">>, #{t => HookPoint}),
        <<"actions">> => [RepublishAction]
    }),

    ?assertMatch(
        {201, #{<<"id">> := IdGlobal, <<"description">> := <<"global">>}},
        create(ConfigGlobal, TCConfigGlobal)
    ),
    ?assertMatch(
        {201, #{<<"id">> := IdNS1, <<"description">> := <<"ns1">>}},
        create(ConfigNS1, TCConfigNS1)
    ),
    ?assertMatch(
        {201, #{<<"id">> := IdNS2, <<"description">> := <<"ns2">>}},
        create(ConfigNS2, TCConfigNS2)
    ),

    {ok, C} = emqtt:start_link(#{port => MQTTPort, proto_ver => v5}),
    {ok, _} = emqtt:connect(C),
    {ok, _, _} = emqtt:subscribe(C, <<"rep/#">>, [{qos, 2}]),

    {ok, _} = emqtt:publish(C, RemoteTopic, <<"hello all sources">>, [{qos, 2}]),
    ?assertReceivePublish(
        #{
            payload := #{
                <<"ns">> := <<"global">>,
                <<"metadata">> := #{<<"rule_id">> := IdGlobal}
            },
            topic := <<"rep/remote/t/global">>
        }
    ),
    ?assertReceivePublish(
        #{
            payload := #{
                <<"ns">> := <<"ns1">>,
                <<"metadata">> := #{<<"rule_id">> := IdNS1}
            },
            topic := <<"rep/remote/t/ns1">>
        }
    ),
    ?assertReceivePublish(
        #{
            payload := #{
                <<"ns">> := <<"ns2">>,
                <<"metadata">> := #{<<"rule_id">> := IdNS2}
            },
            topic := <<"rep/remote/t/ns2">>
        }
    ),
    ?assertNotReceive({publish, _}),

    ok = emqtt:stop(C),

    ok.

-doc """
Asserts that a node restarts fine when there are namespaced rules in its config.
""".
t_namespaced_restart() ->
    [{matrix, true}].
t_namespaced_restart(matrix) ->
    [[?custom_cluster]];
t_namespaced_restart(TCConfig0) when is_list(TCConfig0) ->
    NodeSpecs = emqx_cth_cluster:mk_nodespecs(
        [
            {rule_namespaced_restart1, #{apps => app_specs()}},
            {rule_namespaced_restart2, #{apps => app_specs_no_dashboard()}}
        ],
        #{
            work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, TCConfig0),
            shutdown => 10_000
        }
    ),
    [N1Spec | _] = NodeSpecs,
    Nodes = [Node | _] = emqx_cth_cluster:start(NodeSpecs),
    on_exit(fun() -> ok = emqx_cth_cluster:stop(Nodes) end),

    {ok, APIKey} = erpc:call(Node, emqx_common_test_http, create_default_app, []),
    TCConfig = [{node, Node}, {api_key, APIKey} | TCConfig0],
    NS1 = <<"ns1">>,
    AuthHeaderNS1 = ensure_namespaced_api_key(NS1, TCConfig),
    TCConfigNS1 = [{auth_header, AuthHeaderNS1} | TCConfig],

    RuleTopic1 = <<"t">>,
    IdNS1 = <<"id_ns1">>,
    RepublishAction = #{
        <<"function">> => <<"republish">>,
        <<"args">> => #{
            <<"topic">> => <<"rep/${.topic}/${.ns}">>,
            <<"qos">> => 2,
            <<"payload">> => <<"${.}">>
        }
    },
    ConfigNS1 = rule_config(#{
        <<"id">> => IdNS1,
        <<"description">> => <<"ns1">>,
        <<"sql">> => fmt(<<"select *, 'ns1' as ns from ${t}">>, #{t => RuleTopic1}),
        <<"actions">> => [RepublishAction]
    }),

    ?assertMatch({201, _}, create(ConfigNS1, TCConfigNS1)),

    ?assertMatch(
        {200, #{<<"data">> := [#{<<"description">> := <<"ns1">>}]}},
        list(TCConfigNS1)
    ),

    ct:pal("restarting node"),
    [Node] = emqx_cth_cluster:restart([N1Spec]),

    ?assertMatch(
        {200, #{<<"data">> := [#{<<"description">> := <<"ns1">>}]}},
        list(TCConfigNS1)
    ),

    MQTTPort = get_tcp_mqtt_port(Node),

    {ok, C} = emqtt:start_link(#{port => MQTTPort, proto_ver => v5}),
    {ok, _} = emqtt:connect(C),
    {ok, _, _} = emqtt:subscribe(C, <<"rep/#">>, [{qos, 2}]),

    %% Same rule topic is used by all rules here.
    {ok, _} = emqtt:publish(C, RuleTopic1, <<"hello!">>, [{qos, 2}]),
    ?assertReceivePublish(
        #{
            payload := #{<<"metadata">> := #{<<"rule_id">> := IdNS1}},
            topic := <<"rep/t/ns1">>
        }
    ),
    ok = emqtt:stop(C),

    ok.

t_direct_dispatch_empty_string(_Config) ->
    ?check_trace(
        begin
            {201, _} = create_rule(#{
                <<"sql">> => <<"select * from t">>,
                <<"actions">> => [
                    #{
                        <<"function">> => <<"republish">>,
                        <<"args">> => #{
                            <<"direct_dispatch">> => <<"">>,
                            <<"topic">> => <<"rep">>
                        }
                    }
                ]
            }),
            emqx:subscribe(<<"rep">>),
            emqx:publish2(emqx_message:make(<<"t">>, <<"hey">>)),
            ?assertReceive({deliver, <<"rep">>, _}),
            ok
        end,
        []
    ),
    ok.

-doc """
Verifies that we are able to export and import namespaced connector/action/source/rule
configurations.
""".
t_namespaced_export_import_config_api() ->
    [{matrix, true}].
t_namespaced_export_import_config_api(matrix) ->
    [[?custom_cluster]];
t_namespaced_export_import_config_api(TCConfig0) when is_list(TCConfig0) ->
    Apps = [
        emqx_conf,
        emqx_bridge_mqtt,
        emqx_bridge,
        rule_engine_app_spec(),
        emqx_management
    ],
    Dashboard = [emqx_mgmt_api_test_util:emqx_dashboard()],
    Nodes = emqx_cth_cluster:start(
        [
            {ns_import_api1, #{apps => Apps ++ Dashboard}},
            {ns_import_api2, #{apps => Apps}}
        ],
        #{work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, TCConfig0)}
    ),
    on_exit(fun() -> ok = emqx_cth_cluster:stop(Nodes) end),
    [N1 | _] = Nodes,
    TCConfig1 = [{node, N1} | TCConfig0],
    #{
        tc_config := TCConfigNS,
        auth_header := AuthHeader
    } = setup_namespaced_actions_sources_scenario2(TCConfig1),

    {200, #{<<"filename">> := BackupFilename}} =
        emqx_bridge_v2_testlib:export_backup_api(#{}, #{auth_header => AuthHeader}),
    CleanUp = fun() ->
        ?ON(N1, begin
            emqx_bridge_v2_testlib:delete_all_rules(),
            emqx_bridge_v2_testlib:delete_all_bridges_and_connectors()
        end)
    end,
    CleanUp(),

    %% Sanity checks
    {200, []} = emqx_connector_api_SUITE:list(TCConfigNS),
    {200, []} = emqx_bridge_v2_api_SUITE:list([{conf_root_key, actions} | TCConfigNS]),
    {200, []} = emqx_bridge_v2_api_SUITE:list([{conf_root_key, sources} | TCConfigNS]),
    {200, #{<<"data">> := []}} = list(TCConfigNS),

    {204, _} = emqx_bridge_v2_testlib:import_backup_api(
        #{<<"filename">> => BackupFilename},
        #{auth_header => AuthHeader}
    ),

    ?assertMatch(
        {200, [#{<<"description">> := <<"connector ns1">>}]},
        emqx_connector_api_SUITE:list(TCConfigNS)
    ),
    ?assertMatch(
        {200, [#{<<"description">> := <<"action ns1">>}]},
        emqx_bridge_v2_api_SUITE:list([{conf_root_key, actions} | TCConfigNS])
    ),
    ?assertMatch(
        {200, [#{<<"description">> := <<"source ns1">>}]},
        emqx_bridge_v2_api_SUITE:list([{conf_root_key, sources} | TCConfigNS])
    ),
    ?assertMatch(
        {200, #{<<"data">> := [#{<<"description">> := <<"rule ns1">>}]}},
        list(TCConfigNS)
    ),

    %% Filtering root keys work for namespaced configs
    {200, #{<<"filename">> := BackupFilename2}} =
        emqx_bridge_v2_testlib:export_backup_api(
            #{<<"root_keys">> => [<<"connectors">>]},
            #{auth_header => AuthHeader}
        ),
    CleanUp(),

    {204, _} = emqx_bridge_v2_testlib:import_backup_api(
        #{<<"filename">> => BackupFilename2},
        #{auth_header => AuthHeader}
    ),

    ?assertMatch(
        {200, [#{<<"description">> := <<"connector ns1">>}]},
        emqx_connector_api_SUITE:list(TCConfigNS)
    ),
    ?assertMatch(
        {200, []},
        emqx_bridge_v2_api_SUITE:list([{conf_root_key, actions} | TCConfigNS])
    ),
    ?assertMatch(
        {200, []},
        emqx_bridge_v2_api_SUITE:list([{conf_root_key, sources} | TCConfigNS])
    ),
    ?assertMatch(
        {200, #{<<"data">> := []}},
        list(TCConfigNS)
    ),

    ok.

-doc """
Verifies that, when we delete a managed namespace, we "cascade" delete all its resources.

  - Configs (including config roots)
  - Connectors
  - Sources
  - Actions
  - Rules
  - Dashboard users (and their tokens)
  - API keys
""".
t_namespaced_resources_cleanup_on_ns_deletion() ->
    [{matrix, true}].
t_namespaced_resources_cleanup_on_ns_deletion(matrix) ->
    [[?custom_cluster]];
t_namespaced_resources_cleanup_on_ns_deletion(TCConfig0) when is_list(TCConfig0) ->
    #{
        tc_config := TCConfigNS,
        source_hookpoint := SourceHookPoint,
        namespace := Namespace,
        username := Username,
        nodes := [N1 | _]
    } = setup_namespaced_actions_sources_deletion_scenario(?FUNCTION_NAME, TCConfig0),

    {204, _} = emqx_mt_api_SUITE:delete_managed_ns(Namespace),
    ct:pal("waiting for tombstone to be cleared"),
    ?retry(250, 40, false = ?ON(N1, emqx_mt_state:is_tombstoned(Namespace))),

    ?assertMatch(
        deleted,
        ?ON(N1, emqx_config:get_raw_namespaced([connectors], Namespace, deleted))
    ),
    ?assertMatch(
        deleted,
        ?ON(N1, emqx_config:get_raw_namespaced([sources], Namespace, deleted))
    ),
    ?assertMatch(
        deleted,
        ?ON(N1, emqx_config:get_raw_namespaced([actions], Namespace, deleted))
    ),
    ?assertMatch(
        deleted,
        ?ON(N1, emqx_config:get_raw_namespaced([rule_engine], Namespace, deleted))
    ),

    %% Hooks should have cleared the resources
    ?assertMatch(
        [],
        ?ON(N1, emqx_resource:list_instances())
    ),
    ?assertMatch(
        [],
        ?ON(N1, emqx_rule_engine:get_rules_for_topic(SourceHookPoint))
    ),
    ?assertMatch(
        [],
        ?ON(N1, emqx_dashboard_admin:lookup_user(Username))
    ),

    %% After deleting the namespace, namespaced users / api keys are deleted.
    ?assertMatch(
        {401, _},
        emqx_connector_api_SUITE:list(TCConfigNS)
    ),
    ?assertMatch(
        {401, _},
        emqx_bridge_v2_api_SUITE:list([{conf_root_key, actions} | TCConfigNS])
    ),
    ?assertMatch(
        {401, _},
        emqx_bridge_v2_api_SUITE:list([{conf_root_key, sources} | TCConfigNS])
    ),
    ?assertMatch(
        {401, _},
        list(TCConfigNS)
    ),

    ok.

-doc """
Same as `t_namespaced_resources_cleanup_on_ns_deletion`, but simulates failures while
attempting to "delete cascade" configurations in a namespace.

In this case, we should not remove this namespace's tombstone, so retries may be attempted
by the janitor process.  Configuration should be kept as well, until all resources are
successfully removed.
""".
t_namespaced_delete_cascade_partial_failure() ->
    [{matrix, true}].
t_namespaced_delete_cascade_partial_failure(matrix) ->
    [[?custom_cluster]];
t_namespaced_delete_cascade_partial_failure(TCConfig0) when is_list(TCConfig0) ->
    #{
        tc_config := _TCConfigNS,
        source_hookpoint := _SourceHookPoint,
        namespace := Namespace,
        username := _Username,
        nodes := [N1 | _] = Nodes
    } = setup_namespaced_actions_sources_deletion_scenario(?FUNCTION_NAME, TCConfig0),

    %% Simulating some failure during resource deletion.
    SetupMock = fun() ->
        ok = meck:new(emqx_connector, [passthrough, no_history]),
        ok = meck:expect(emqx_connector, post_config_update, fun(
            _KeyPath, _Req, _NewConf, _OldConf, _AppEnv, _ExtraContext
        ) ->
            throw(mocked_error)
        end),
        receive
            die -> ok
        end
    end,
    MockerPids = lists:map(fun(N) -> spawn_link(N, SetupMock) end, Nodes),

    InitialConnectorConfig =
        #{} =
        ?ON(N1, emqx_config:get_raw_namespaced([connectors], Namespace)),

    ct:pal("deleting namespace"),
    ct:timetrap({seconds, 15}),
    ok = snabbkaffe:start_trace(),
    {{204, _}, {ok, _}} =
        ?wait_async_action(
            ?ON(N1, emqx_mt_api_SUITE:delete_managed_ns(Namespace)),
            #{?snk_kind := "mt_janitor_finished_ns", failed := true}
        ),
    ct:pal("checking if still tombstoned"),
    ?assert(?ON(N1, emqx_mt_state:is_tombstoned(Namespace))),
    %% Stuff that failed to be removed
    ?assertMatch(
        [_Connector],
        ?ON(N1, emqx_resource:list_instances())
    ),
    ?assertEqual(
        InitialConnectorConfig,
        ?ON(N1, emqx_config:get_raw_namespaced([connectors], Namespace, deleted))
    ),

    %% Janitor should keep retrying the cleanup.
    ct:pal("removing failure and waiting for retry"),
    {ok, {ok, _}} =
        ?wait_async_action(
            lists:foreach(fun(Pid) -> Pid ! die end, MockerPids),
            #{?snk_kind := "mt_janitor_finished_ns", failed := false}
        ),
    %% The janitor clears the tombstone on the core node that owns this namespace, which
    %% is not `N1'.  The table is replicated asynchronously, so poll instead of reading
    %% `N1' once.
    ?retry(250, 40, false = ?ON(N1, emqx_mt_state:is_tombstoned(Namespace))),
    ?assertMatch(
        [],
        ?ON(N1, emqx_resource:list_instances())
    ),
    ?assertEqual(
        deleted,
        ?ON(N1, emqx_config:get_raw_namespaced([connectors], Namespace, deleted))
    ),

    ok.

-doc """
Checks that we can (re-)import self-contained configurations and the resources will be
created in the correct order.  i.e., connectors < actions/sources < rules.
""".
t_namespaced_bulk_import_order() ->
    [{matrix, true}].
t_namespaced_bulk_import_order(matrix) ->
    [[?custom_cluster]];
t_namespaced_bulk_import_order(TCConfig0) when is_list(TCConfig0) ->
    #{
        tc_config := TCConfigNS,
        source_hookpoint := _SourceHookPoint,
        namespace := Namespace,
        action_name := ActionName,
        username := _Username,
        nodes := Nodes
    } = setup_namespaced_actions_sources_deletion_scenario(?FUNCTION_NAME, TCConfig0),
    {200, OriginalConfig} = emqx_mt_api_SUITE:bulk_export_ns_configs(#{
        <<"namespaces">> => [Namespace]
    }),
    %% Clear all resource befores re-importing
    ?ON_ALL(Nodes, begin
        emqx_bridge_v2_testlib:delete_all_rules(),
        emqx_bridge_v2_testlib:delete_all_bridges_and_connectors()
    end),
    %% Sanity check
    [{ok, []}] = lists:usort(?ON_ALL(Nodes, emqx_resource:list_instances())),
    [{ok, missing}] =
        lists:usort(
            ?ON_ALL(
                Nodes, emqx:get_namespaced_config(Namespace, [actions, mqtt, ActionName], missing)
            )
        ),
    %% Re-importing the config should work.
    %% The original issue was that actions could be created before their connectors.
    ?check_trace(
        begin
            ?assertMatch(
                {200, _},
                emqx_mt_api_SUITE:bulk_import_ns_configs(#{
                    <<"configs">> => OriginalConfig,
                    <<"dry_run">> => false
                })
            ),
            ?assertMatch(
                [{ok, [_]}],
                lists:usort(?ON_ALL(Nodes, emqx_resource:list_instances()))
            ),
            ?assertMatch(
                [{ok, <<"action ns1">>}],
                lists:usort(
                    ?ON_ALL(
                        Nodes,
                        emqx:get_namespaced_config(
                            Namespace, [actions, mqtt, ActionName, description], missing
                        )
                    )
                )
            ),
            ?assertMatch(
                {200, [
                    #{
                        <<"description">> := <<"action ns1">>,
                        <<"status">> := <<"connected">>
                    }
                ]},
                emqx_bridge_v2_api_SUITE:list([{conf_root_key, actions} | TCConfigNS])
            ),
            ?assertMatch(
                {200, [
                    #{
                        <<"description">> := <<"source ns1">>,
                        <<"status">> := <<"connected">>
                    }
                ]},
                emqx_bridge_v2_api_SUITE:list([{conf_root_key, sources} | TCConfigNS])
            ),
            ok
        end,
        fun(Trace) ->
            %% Must be in the expected order
            ?assert(
                ?strict_causality(
                    #{?snk_kind := "mt_bulk_importing_config", root_key := <<"connectors">>},
                    #{?snk_kind := "mt_bulk_importing_config", root_key := <<"actions">>},
                    Trace
                )
            ),
            ?assert(
                ?strict_causality(
                    #{?snk_kind := "mt_bulk_importing_config", root_key := <<"actions">>},
                    #{?snk_kind := "mt_bulk_importing_config", root_key := <<"rule_engine">>},
                    Trace
                )
            ),
            ok
        end
    ),
    ok.

-doc """
Some configurations from older clusters might reference bridge types which have been
renamed between the legacy bridge v1 schemas and the current v2.

This test checks that we automatically upgrade such actions when detecting them, so that
the rule keeps working without the user making the effort of renaming the actions.
""".
t_legacy_bridge_v1_action_migration(_TCConfig) ->
    DeprecatedTypes =
        [
            <<"gcp_pubsub">>,
            <<"influxdb_api_v1">>,
            <<"influxdb_api_v2">>,
            <<"kafka">>,
            <<"kinesis_producer">>,
            <<"mongodb_rs">>,
            <<"mongodb_sharded">>,
            <<"mongodb_single">>,
            <<"pulsar_producer">>,
            <<"redis_cluster">>,
            <<"redis_sentinel">>,
            <<"redis_single">>,
            <<"webhook">>
        ],
    LegacyActions = lists:map(fun(T) -> iolist_to_binary([T, ":", T]) end, DeprecatedTypes),
    ?check_trace(
        lists:foreach(
            fun(LegacyAction) ->
                ok = snabbkaffe:start_trace(),
                {201, _} = create_rule(#{
                    <<"sql">> => <<"select * from t">>,
                    <<"actions">> => [LegacyAction]
                }),
                ok
            end,
            LegacyActions
        ),
        fun(Trace) ->
            Upgraded = ?of_kind("action_references_deprecated_bridge_v1", Trace),
            ct:pal("upgraded: ~p", [Upgraded]),
            TraceDeprecatedTypes =
                lists:map(fun(#{deprecated_type := T}) -> atom_to_binary(T) end, Upgraded),
            ?assertEqual(lists:sort(DeprecatedTypes), lists:sort(TraceDeprecatedTypes), #{
                missing_upgrades => DeprecatedTypes -- TraceDeprecatedTypes
            }),
            TraceCorrectTypes = [_ | _] = ?projection([correct_type], Upgraded),
            WrongTypes =
                lists:filter(fun(T) -> not emqx_action_info:is_action(T) end, TraceCorrectTypes),
            ?assertEqual([], WrongTypes),
            lists:foreach(
                fun(DT) ->
                    ?assertEqual(
                        undefined,
                        emqx_action_info:get_action_info_module(DT),
                        #{deprecated_type => DT}
                    )
                end,
                DeprecatedTypes
            ),
            ok
        end
    ),
    ok.

-doc """
Verifies that when `rule_engine.limit_selects_in_namespace = true`, rules are only
triggered if the publishing client's namespace matches the rule's namespace.

When rules run, they see the a potentially mounted topic (e.g., prefixed with a
namespace).

A rule from a namespace `A` could say `select ... from B/t`, and then run on messages that
are namespaced for namespace `B`.  With `limit_selects_in_namespace = true`, we forbid
this behavior.
""".
t_limit_selects_in_namespace() ->
    [{matrix, true}].
t_limit_selects_in_namespace(matrix) ->
    [[?custom_cluster]];
t_limit_selects_in_namespace(TCConfig0) when is_list(TCConfig0) ->
    NodeSpecs = emqx_cth_cluster:mk_nodespecs(
        [{limit_selects1, #{apps => app_specs()}}],
        #{
            work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, TCConfig0),
            shutdown => 10_000
        }
    ),
    Nodes = [Node | _] = emqx_cth_cluster:start(NodeSpecs),
    on_exit(fun() -> ok = emqx_cth_cluster:stop(Nodes) end),

    ?ON(Node, begin
        {ok, _} = emqx_conf:update(
            [rule_engine, limit_selects_in_namespace],
            true,
            #{override_to => cluster}
        ),

        {ok, _} = emqx_conf:update(
            [mqtt, client_attrs_init],
            [
                #{
                    <<"expression">> => <<"username">>,
                    <<"set_as_attr">> => <<"tns">>
                }
            ],
            #{override_to => cluster}
        ),
        {ok, _} = emqx_conf:update(
            [mqtt, namespace_as_mountpoint],
            true,
            #{override_to => cluster}
        ),
        ok
    end),

    {ok, APIKey} = erpc:call(Node, emqx_common_test_http, create_default_app, []),
    TCConfigGlobal = [{node, Node}, {api_key, APIKey} | TCConfig0],

    NS1 = <<"ns1">>,
    AuthHeaderNS1 = ensure_namespaced_api_key(NS1, TCConfigGlobal),
    TCConfigNS1 = [{auth_header, AuthHeaderNS1} | TCConfigGlobal],

    NS2 = <<"ns2">>,
    AuthHeaderNS2 = ensure_namespaced_api_key(NS2, TCConfigGlobal),
    TCConfigNS2 = [{auth_header, AuthHeaderNS2} | TCConfigGlobal],

    RepublishAction = #{
        <<"function">> => <<"republish">>,
        <<"args">> => #{
            <<"topic">> => <<"${.ns}/rep/${.topic}/${.ns}">>,
            <<"qos">> => 2,
            <<"payload">> => <<"${.}">>
        }
    },

    %% Honest rule: it selects from namespaced topics intended for its own namespace.
    IdNS1 = <<"rule_ns1">>,
    ConfigNS1 = rule_config(#{
        <<"id">> => IdNS1,
        <<"description">> => <<"ns1">>,
        <<"sql">> => fmt(<<"select *, '${ns}' as ns from \"${ns}/t\"">>, #{ns => NS1}),
        <<"actions">> => [RepublishAction]
    }),
    ?assertMatch({201, _}, create(ConfigNS1, TCConfigNS1)),
    %% Dishonest rule: it selects from namespaced topics intended for namespace `NS1`, but
    %% lives in `NS2`
    IdNS2 = <<"rule_ns2">>,
    ConfigNS2 = rule_config(#{
        <<"id">> => IdNS2,
        <<"description">> => <<"snooping ns1 messages">>,
        <<"sql">> => fmt(<<"select *, '${my_ns}' as ns from \"${other_ns}/t\"">>, #{
            other_ns => NS1,
            my_ns => NS2
        }),
        <<"actions">> => [RepublishAction]
    }),
    ?assertMatch({201, _}, create(ConfigNS2, TCConfigNS2)),

    C1 = start_client(Node, #{username => NS1}),
    {ok, _, _} = emqtt:subscribe(C1, <<"rep/#">>, [{qos, 2}]),

    C2 = start_client(Node, #{username => NS2}),
    {ok, _, _} = emqtt:subscribe(C2, <<"rep/#">>, [{qos, 2}]),

    emqtt:publish(C1, <<"t">>, <<"hello from ns1">>),

    %% The client in `NS2` shouldn't receive anything.
    ?assertNotReceive({publish, #{client_pid := C2}}),
    %% The client in `NS1` should receive the republish as expected.
    ?assertReceivePublish(#{client_pid := C1, payload := #{<<"payload">> := <<"hello from ns1">>}}),

    %% When the flag is off, this restriction is lifted.
    ?ON(
        Node,
        {ok, _} = emqx_conf:update(
            [rule_engine, limit_selects_in_namespace],
            false,
            #{override_to => cluster}
        )
    ),

    emqtt:publish(C1, <<"t">>, <<"hello from ns1">>),

    ?assertReceivePublish(#{client_pid := C2, payload := #{<<"payload">> := <<"hello from ns1">>}}),
    ?assertReceivePublish(#{client_pid := C1, payload := #{<<"payload">> := <<"hello from ns1">>}}),

    emqtt:stop(C1),
    emqtt:stop(C2),
    ok.

-doc """
Regression test: with `rule_engine.limit_selects_in_namespace = true` (the default), a
*global* rule must keep matching messages from clients that carry a tenant namespace
(`client_attrs.tns`).

This reproduces a customer report after a 6.0 -> 6.2.x upgrade: a metrics-only global rule
(no action output) stopped matching traffic on its `FROM` topic because the publishing
clients carried a `tns` attribute, so messages resolved to a non-global namespace and the
restriction dropped the global rule.  Global rules retain system-wide visibility.
""".
t_global_rule_matches_namespaced_traffic() ->
    [{matrix, true}].
t_global_rule_matches_namespaced_traffic(matrix) ->
    [[?custom_cluster]];
t_global_rule_matches_namespaced_traffic(TCConfig0) when is_list(TCConfig0) ->
    NodeSpecs = emqx_cth_cluster:mk_nodespecs(
        [{global_rule_ns_traffic, #{apps => app_specs()}}],
        #{
            work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, TCConfig0),
            shutdown => 10_000
        }
    ),
    Nodes = [Node | _] = emqx_cth_cluster:start(NodeSpecs),
    on_exit(fun() -> ok = emqx_cth_cluster:stop(Nodes) end),

    ?ON(Node, begin
        {ok, _} = emqx_conf:update(
            [rule_engine, limit_selects_in_namespace],
            true,
            #{override_to => cluster}
        ),
        %% Clients get a tenant namespace from their username, but the published topic is
        %% NOT namespace-prefixed (no mountpoint), mirroring the customer's setup.
        {ok, _} = emqx_conf:update(
            [mqtt, client_attrs_init],
            [
                #{
                    <<"expression">> => <<"username">>,
                    <<"set_as_attr">> => <<"tns">>
                }
            ],
            #{override_to => cluster}
        )
    end),

    {ok, APIKey} = erpc:call(Node, emqx_common_test_http, create_default_app, []),
    TCConfigGlobal = [{node, Node}, {api_key, APIKey} | TCConfig0],

    %% A global, metrics-only rule (no action output) on the customer's topic pattern.
    RuleId = <<"global_geo_metrics">>,
    RuleConfig = rule_config(#{
        <<"id">> => RuleId,
        <<"description">> => <<"global metrics rule">>,
        <<"sql">> => <<"select * from \"hhag/v1/+/+/geolocation\"">>,
        <<"actions">> => []
    }),
    ?assertMatch({201, _}, create(RuleConfig, TCConfigGlobal)),

    %% A client carrying a tenant namespace (tns = its username) publishing to the topic.
    %% Use MQTT v3 to mirror the customer report and confirm version is irrelevant here.
    Port = get_tcp_mqtt_port(Node),
    {ok, C} = emqtt:start_link(#{port => Port, proto_ver => v3, username => <<"tenant1">>}),
    on_exit(fun() -> catch emqtt:stop(C) end),
    {ok, _} = emqtt:connect(C),
    {ok, _} = emqtt:publish(C, <<"hhag/v1/a/b/geolocation">>, <<"hi">>, [{qos, 1}]),

    %% The global rule must have matched the namespaced client's message.
    ?retry(
        200,
        10,
        ?assertMatch(
            {200, #{<<"metrics">> := #{<<"matched">> := 1, <<"passed">> := 1}}},
            get_metrics(RuleId, TCConfigGlobal)
        )
    ),

    emqtt:stop(C),
    ok.
