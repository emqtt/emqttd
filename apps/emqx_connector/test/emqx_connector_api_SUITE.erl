%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_connector_api_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-import(emqx_mgmt_api_test_util, [uri/1]).
-import(emqx_common_test_helpers, [on_exit/1]).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/test_macros.hrl").
-include_lib("emqx_resource/include/emqx_resource.hrl").
-include_lib("emqx/include/emqx_config.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").

%%------------------------------------------------------------------------------
%% Defs
%%------------------------------------------------------------------------------

-define(CONNECTOR_IMPL, dummy_connector_impl).
-define(CONNECTOR_NAME, (atom_to_binary(?FUNCTION_NAME))).
-define(RESOURCE(NAME, TYPE), #{
    %<<"ssl">> => #{<<"enable">> => false},
    <<"type">> => TYPE,
    <<"name">> => NAME
}).

-define(CONNECTOR_TYPE_STR, "kafka_producer").
-define(CONNECTOR_TYPE, <<?CONNECTOR_TYPE_STR>>).
-define(KAFKA_BOOTSTRAP_HOST, <<"127.0.0.1:9092">>).
-define(KAFKA_CONNECTOR_BASE(BootstrapHosts), #{
    <<"authentication">> => <<"none">>,
    <<"bootstrap_hosts">> => BootstrapHosts,
    <<"connect_timeout">> => <<"5s">>,
    <<"enable">> => true,
    <<"metadata_request_timeout">> => <<"5s">>,
    <<"min_metadata_refresh_interval">> => <<"3s">>,
    <<"socket_opts">> =>
        #{
            <<"nodelay">> => true,
            <<"recbuf">> => <<"1024KB">>,
            <<"sndbuf">> => <<"1024KB">>,
            <<"tcp_keepalive">> => <<"none">>
        }
}).
-define(KAFKA_CONNECTOR_BASE, ?KAFKA_CONNECTOR_BASE(?KAFKA_BOOTSTRAP_HOST)).
-define(KAFKA_CONNECTOR(Name, BootstrapHosts),
    maps:merge(
        ?RESOURCE(Name, ?CONNECTOR_TYPE),
        ?KAFKA_CONNECTOR_BASE(BootstrapHosts)
    )
).
-define(KAFKA_CONNECTOR(Name), ?KAFKA_CONNECTOR(Name, ?KAFKA_BOOTSTRAP_HOST)).

%% The error message of a request from a namespace with a `file://' secret in its body.
-define(NAMESPACED_FILE_SECRET, #{
    <<"reason">> := <<"A 'file://' secret is not allowed in a namespace", _/binary>>
}).

-define(BRIDGE_NAME, (atom_to_binary(?FUNCTION_NAME))).
-define(BRIDGE_TYPE_STR, "kafka_producer").
-define(BRIDGE_TYPE, <<?BRIDGE_TYPE_STR>>).
-define(KAFKA_BRIDGE(Name, Connector), ?RESOURCE(Name, ?BRIDGE_TYPE)#{
    <<"enable">> => true,
    <<"connector">> => Connector,
    <<"kafka">> => #{
        <<"buffer">> => #{
            <<"memory_overload_protection">> => true,
            <<"mode">> => <<"hybrid">>,
            <<"per_partition_limit">> => <<"2GB">>,
            <<"segment_bytes">> => <<"100MB">>
        },
        <<"compression">> => <<"no_compression">>,
        <<"kafka_ext_headers">> => [
            #{
                <<"kafka_ext_header_key">> => <<"clientid">>,
                <<"kafka_ext_header_value">> => <<"${clientid}">>
            },
            #{
                <<"kafka_ext_header_key">> => <<"topic">>,
                <<"kafka_ext_header_value">> => <<"${topic}">>
            }
        ],
        <<"kafka_header_value_encode_mode">> => <<"none">>,
        <<"kafka_headers">> => <<"${pub_props}">>,
        <<"max_linger_time">> => <<"1ms">>,
        <<"max_linger_bytes">> => <<"1MB">>,
        <<"max_batch_bytes">> => <<"896KB">>,
        <<"max_inflight">> => 10,
        <<"message">> => #{
            <<"key">> => <<"${.clientid}">>,
            <<"timestamp">> => <<"${.timestamp}">>,
            <<"value">> => <<"${.}">>
        },
        <<"partition_count_refresh_interval">> => <<"60s">>,
        <<"partition_strategy">> => <<"random">>,
        <<"required_acks">> => <<"all_isr">>,
        <<"topic">> => <<"kafka-topic">>
    },
    <<"resource_opts">> => #{
        <<"health_check_interval">> => <<"32s">>
    }
}).
-define(KAFKA_BRIDGE(Name), ?KAFKA_BRIDGE(Name, ?CONNECTOR_NAME)).

-define(APPSPECS, [
    {emqx, #{
        before_start => fun(App, AppConfig) ->
            %% We need this in the tests because `emqx_cth_suite` does not start apps in
            %% the exact same way as the release works: in the release,
            %% `emqx_conf_schema` is the root schema that knows all root keys.  In
            %% CTH, we need to manually load the schema below so that when
            %% `emqx_config:init_load` runs and encounters a namespaced root key, it knows
            %% the schema module for it.
            emqx_config:init_load(emqx_connector_schema, <<"">>),
            emqx_config:add_allowed_namespaced_config_root(<<"connectors">>),
            ok = emqx_schema_hooks:inject_from_modules([?MODULE]),
            emqx_cth_suite:inhibit_config_loader(App, AppConfig)
        end
    }},
    {emqx_conf, #{
        config => #{log => #{audit => #{enable => true, level => info}}},
        %% `emqx_cth_suite' picks a schema by app name that does not declare
        %% `log.audit', so name the one that does.
        schema_mod => emqx_conf_schema
    }},
    emqx_auth,
    emqx_audit,
    {emqx_connector, #{
        after_start => fun() ->
            ok = emqx_hooks:add(
                'namespace.resource_pre_create',
                {?MODULE, on_namespace_resource_pre_create, []},
                ?HP_HIGHEST
            )
        end
    }},
    emqx_bridge_http,
    emqx_bridge,
    emqx_rule_engine,
    emqx_management
]).

-define(APPSPEC_DASHBOARD,
    {emqx_dashboard, "dashboard.listeners.http { enable = true, bind = 18083 }"}
).

-define(ON(NODE, BODY), erpc:call(NODE, fun() -> BODY end)).

%%------------------------------------------------------------------------------
%% CT boilerplate
%%------------------------------------------------------------------------------

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [
        {group, single},
        {group, cluster}
    ].

groups() ->
    AllTCs = emqx_common_test_helpers:all(?MODULE),
    SingleOnlyTests = [
        t_connectors_probe,
        t_fail_delete_with_action,
        t_actions_field,
        t_update_with_failed_validation,
        t_create_with_failed_root_validation,
        t_create_or_update_with_unexpected_error_term,
        %% Namespace resolution and audit logging are not cluster-specific;
        %% no need to exercise this under the `cluster` group too.
        t_connector_audit_records_namespace
    ],
    ClusterOnlyTests = [
        t_inconsistent_state,
        t_namespaced_load_on_restart
    ],
    [
        {single, [], AllTCs -- ClusterOnlyTests},
        {cluster, [], AllTCs -- SingleOnlyTests}
    ].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_group(cluster = Name, Config) ->
    {NodeSpecs, Nodes = [NodePrimary | _]} = mk_cluster(Name, Config),
    init_api([
        {group, Name},
        {cluster_nodes, Nodes},
        {node_specs, NodeSpecs},
        {node, NodePrimary}
        | Config
    ]);
init_per_group(Name, Config) ->
    WorkDir = filename:join(?config(priv_dir, Config), Name),
    Apps = emqx_cth_suite:start(?APPSPECS ++ [?APPSPEC_DASHBOARD], #{work_dir => WorkDir}),
    init_api([{group, single}, {group_apps, Apps}, {node, node()} | Config]).

end_per_group(Group, Config) when
    Group =:= cluster;
    Group =:= cluster_later_join
->
    ok = emqx_cth_cluster:stop(?config(cluster_nodes, Config));
end_per_group(_, Config) ->
    emqx_cth_suite:stop(?config(group_apps, Config)),
    ok.

init_per_testcase(TestCase, Config) ->
    case ?config(cluster_nodes, Config) of
        undefined ->
            init_mocks(TestCase);
        Nodes ->
            [erpc:call(Node, ?MODULE, init_mocks, [TestCase]) || Node <- Nodes]
    end,
    Config.

end_per_testcase(TestCase, Config) ->
    Node = ?config(node, Config),
    ok = erpc:call(Node, ?MODULE, clear_resources, [TestCase]),
    case ?config(cluster_nodes, Config) of
        undefined ->
            meck:unload();
        Nodes ->
            [erpc:call(N, meck, unload, []) || N <- Nodes]
    end,
    ok = emqx_common_test_helpers:call_janitor(),
    ok.

%%------------------------------------------------------------------------------
%% Helper fns
%%------------------------------------------------------------------------------

on_namespace_resource_pre_create(#{namespace := _Namespace}, ResCtx) ->
    {stop, ResCtx#{exists := true}}.

init_api(Config) ->
    Node = ?config(node, Config),
    {ok, ApiKey} = erpc:call(Node, emqx_common_test_http, create_default_app, []),
    [{api_key, ApiKey} | Config].

mk_cluster(Name, Config) ->
    mk_cluster(Name, Config, #{}).

mk_cluster(Name, Config, Opts) ->
    Node1Apps = ?APPSPECS ++ [?APPSPEC_DASHBOARD],
    Node2Apps = ?APPSPECS,
    NodeSpecs = emqx_cth_cluster:mk_nodespecs(
        [
            {emqx_connector_api_SUITE_1, Opts#{role => core, apps => Node1Apps}},
            {emqx_connector_api_SUITE_2, Opts#{role => core, apps => Node2Apps}}
        ],
        #{work_dir => filename:join(?config(priv_dir, Config), Name)}
    ),
    Nodes = emqx_cth_cluster:start(NodeSpecs),
    {NodeSpecs, Nodes}.

init_mocks(_TestCase) ->
    meck:new(emqx_connector_resource, [passthrough, no_link]),
    meck:expect(emqx_connector_resource, connector_to_resource_type, 1, ?CONNECTOR_IMPL),
    meck:new(?CONNECTOR_IMPL, [non_strict, no_link]),
    meck:expect(?CONNECTOR_IMPL, resource_type, 0, dummy),
    meck:expect(?CONNECTOR_IMPL, callback_mode, 0, async_if_possible),
    meck:expect(
        ?CONNECTOR_IMPL,
        on_start,
        fun
            (<<"connector:", ?CONNECTOR_TYPE_STR, ":bad_", _/binary>>, _C) ->
                {ok, bad_connector_state};
            (_I, #{bootstrap_hosts := <<"nope:9092">>}) ->
                {ok, worst_connector_state};
            (_I, _C) ->
                {ok, connector_state}
        end
    ),
    meck:expect(?CONNECTOR_IMPL, on_stop, 2, ok),
    meck:expect(
        ?CONNECTOR_IMPL,
        on_get_status,
        fun
            (_, bad_connector_state) ->
                connecting;
            (_, worst_connector_state) ->
                {?status_disconnected, [
                    #{
                        host => <<"nope:9092">>,
                        reason => unresolvable_hostname
                    }
                ]};
            (_, _) ->
                connected
        end
    ),
    meck:expect(?CONNECTOR_IMPL, on_add_channel, 4, {ok, connector_state}),
    meck:expect(?CONNECTOR_IMPL, on_remove_channel, 3, {ok, connector_state}),
    meck:expect(?CONNECTOR_IMPL, on_get_channel_status, 3, connected),
    meck:expect(
        ?CONNECTOR_IMPL,
        on_get_channels,
        fun(ResId) ->
            emqx_bridge_v2:get_channels_for_connector(ResId)
        end
    ),
    [?CONNECTOR_IMPL, emqx_connector_resource].

clear_resources(_) ->
    emqx_bridge_v2_testlib:delete_all_rules(),
    emqx_bridge_v2_testlib:delete_all_bridges_and_connectors(),
    ok.

clear_mocks(TCConfig) ->
    case ?config(cluster_nodes, TCConfig) of
        undefined ->
            meck:unload();
        Nodes ->
            [erpc:call(Node, meck, unload, []) || Node <- Nodes]
    end.

%% `emqx_schema_hooks' callback
injected_fields() ->
    #{
        'connectors.validators' => [fun ?MODULE:dummy_validator/1]
    }.

dummy_validator(RootRawConf) ->
    case persistent_term:get({?MODULE, validator}, undefined) of
        Fn when is_function(Fn, 1) ->
            Fn(RootRawConf);
        _ ->
            ok
    end.

set_validator(Fn) when is_function(Fn, 1) ->
    persistent_term:put({?MODULE, validator}, Fn).

clear_validator() ->
    persistent_term:erase({?MODULE, validator}).

listen_on_random_port() ->
    SockOpts = [binary, {active, false}, {packet, raw}, {reuseaddr, true}, {backlog, 1000}],
    case gen_tcp:listen(0, SockOpts) of
        {ok, Sock} ->
            {ok, Port} = inet:port(Sock),
            {Port, Sock};
        {error, Reason} when Reason /= eaddrinuse ->
            {error, Reason}
    end.

request(Method, URL, Config) ->
    request(Method, URL, [], Config).

request(Method, {operation, Type, Op, BridgeID}, Body, Config) ->
    URL = operation_path(Type, Op, BridgeID, Config),
    request(Method, URL, Body, Config);
request(Method, URL, Body, Config) ->
    AuthHeader = auth_header(Config),
    Opts = #{compatible_mode => true, httpc_req_opts => [{body_format, binary}]},
    emqx_mgmt_api_test_util:request_api(Method, URL, [], AuthHeader, Body, Opts).

auth_header(TCConfig) ->
    maybe
        undefined ?= ?config(auth_header, TCConfig),
        APIKey = emqx_bridge_v2_testlib:get_value(api_key, TCConfig),
        emqx_common_test_http:auth_header(APIKey)
    end.

request(Method, URL, Body, Decoder, Config) ->
    case request(Method, URL, Body, Config) of
        {ok, Code, Response} ->
            case Decoder(Response) of
                {error, _} = Error -> Error;
                Decoded -> {ok, Code, Decoded}
            end;
        Otherwise ->
            Otherwise
    end.

request_json(Method, URLLike, Config) ->
    request(Method, URLLike, [], fun json/1, Config).

request_json(Method, URLLike, Body, Config) ->
    request(Method, URLLike, Body, fun json/1, Config).

operation_path(node, Oper, ConnectorID, Config) ->
    uri(["nodes", ?config(node, Config), "connectors", ConnectorID, Oper]);
operation_path(cluster, Oper, ConnectorID, _Config) ->
    uri(["connectors", ConnectorID, Oper]).

enable_path(Enable, ConnectorID) ->
    uri(["connectors", ConnectorID, "enable", Enable]).

publish_message(Topic, Body, Config) ->
    Node = ?config(node, Config),
    erpc:call(Node, emqx, publish, [emqx_message:make(Topic, Body)]).

update_config(Path, Value, Config) ->
    Node = ?config(node, Config),
    erpc:call(Node, emqx, update_config, [Path, Value]).

get_raw_config(Path, Config) ->
    Node = ?config(node, Config),
    erpc:call(Node, emqx, get_raw_config, [Path]).

add_user_auth(Chain, AuthenticatorID, User, Config) ->
    Node = ?config(node, Config),
    erpc:call(Node, emqx_authentication, add_user, [Chain, AuthenticatorID, User]).

delete_user_auth(Chain, AuthenticatorID, User, Config) ->
    Node = ?config(node, Config),
    erpc:call(Node, emqx_authentication, delete_user, [Chain, AuthenticatorID, User]).

str(S) when is_list(S) -> S;
str(S) when is_binary(S) -> binary_to_list(S).

json(B) when is_binary(B) ->
    case emqx_utils_json:safe_decode(B) of
        {ok, Term} ->
            Term;
        {error, Reason} = Error ->
            ct:pal("Failed to decode json: ~p~n~p", [Reason, B]),
            Error
    end.

suspend_connector_resource(ConnectorResID, Config) ->
    Node = ?config(node, Config),
    Pid = erpc:call(Node, fun() ->
        [Pid] = [
            Pid
         || {ID, Pid, worker, _} <- supervisor:which_children(emqx_resource_manager_sup),
            ID =:= ConnectorResID
        ],
        sys:suspend(Pid),
        Pid
    end),
    on_exit(fun() -> erpc:call(Node, fun() -> catch sys:resume(Pid) end) end),
    ok.

resume_connector_resource(ConnectorResID, Config) ->
    Node = ?config(node, Config),
    erpc:call(Node, fun() ->
        [Pid] = [
            Pid
         || {ID, Pid, worker, _} <- supervisor:which_children(emqx_resource_manager_sup),
            ID =:= ConnectorResID
        ],
        sys:resume(Pid),
        ok
    end),
    ok.

http_connector_config() ->
    http_connector_config(_Overrides = #{}).
http_connector_config(Overrides) ->
    emqx_bridge_schema_testlib:http_connector_config(
        emqx_utils_maps:deep_merge(
            #{<<"url">> => <<"http://127.0.0.1:18083">>},
            Overrides
        )
    ).

ensure_namespaced_api_key(Namespace, TCConfig) ->
    ensure_namespaced_api_key(Namespace, _Opts = #{}, TCConfig).
ensure_namespaced_api_key(Namespace, Opts0, TCConfig) ->
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    Opts = Opts0#{namespace => Namespace},
    ?ON(Node, emqx_bridge_v2_testlib:ensure_namespaced_api_key(Opts)).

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

get_resource(Namespace, Type, Name, TCConfig) ->
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    ?ON(Node, begin
        ConnResId = emqx_connector_resource:resource_id(Namespace, Type, Name),
        emqx_resource:get_instance(ConnResId)
    end).

list(TCConfig) ->
    list(TCConfig, _Opts = #{}).

list(TCConfig, Opts) ->
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    QueryParams = list_qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => get,
            url => emqx_mgmt_api_test_util:api_path(["connectors"]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

get(Type, Name, TCConfig) ->
    get(Type, Name, TCConfig, _Opts = #{}).

get(Type, Name, TCConfig, Opts) ->
    ConnectorId = emqx_connector_resource:connector_id(Type, Name),
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => get,
            url => emqx_mgmt_api_test_util:api_path(["connectors", ConnectorId]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

create(Type, Name, Config, TCConfig) ->
    create(Type, Name, Config, TCConfig, _Opts = #{}).

create(Type, Name, Config, TCConfig, Opts) ->
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["connectors"]),
            body => Config#{
                <<"type">> => Type,
                <<"name">> => Name
            },
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

update(Type, Name, Config, TCConfig) ->
    update(Type, Name, Config, TCConfig, _Opts = #{}).

update(Type, Name, Config, TCConfig, Opts) ->
    ConnectorId = emqx_connector_resource:connector_id(Type, Name),
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => put,
            url => emqx_mgmt_api_test_util:api_path(["connectors", ConnectorId]),
            body => Config,
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

probe(Type, Name, Config, TCConfig) ->
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["connectors_probe"]),
            body => Config#{
                <<"type">> => Type,
                <<"name">> => Name
            },
            auth_header => AuthHeader
        })
    end).

delete(Type, Name, TCConfig) ->
    delete(Type, Name, TCConfig, _Opts = #{}).

delete(Type, Name, TCConfig, Opts) ->
    ConnectorId = emqx_connector_resource:connector_id(Type, Name),
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => delete,
            url => emqx_mgmt_api_test_util:api_path(["connectors", ConnectorId]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

start(Type, Name, TCConfig) ->
    start(Type, Name, TCConfig, _Opts = #{}).

start(Type, Name, TCConfig, Opts) ->
    ConnectorId = emqx_connector_resource:connector_id(Type, Name),
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["connectors", ConnectorId, "start"]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

start_on_node(Type, Name, TCConfig) ->
    start_on_node(Type, Name, TCConfig, _Opts = #{}).

start_on_node(Type, Name, TCConfig, Opts) ->
    ConnectorId = emqx_connector_resource:connector_id(Type, Name),
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    NodeBin = atom_to_binary(Node),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(
                ["nodes", NodeBin, "connectors", ConnectorId, "start"]
            ),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

enable(Type, Name, TCConfig) ->
    enable(Type, Name, TCConfig, _Opts = #{}).

enable(Type, Name, TCConfig, Opts) ->
    do_enable_or_disable(Type, Name, "true", TCConfig, Opts).

disable(Type, Name, TCConfig) ->
    disable(Type, Name, TCConfig, _Opts = #{}).

disable(Type, Name, TCConfig, Opts) ->
    do_enable_or_disable(Type, Name, "false", TCConfig, Opts).

do_enable_or_disable(Type, Name, Enable, TCConfig, Opts) ->
    ConnectorId = emqx_connector_resource:connector_id(Type, Name),
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    QueryParams = qp_of(Opts),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => put,
            url => emqx_mgmt_api_test_util:api_path(["connectors", ConnectorId, "enable", Enable]),
            auth_header => AuthHeader,
            query_params => QueryParams
        })
    end).

%%------------------------------------------------------------------------------
%% Test cases
%%------------------------------------------------------------------------------

t_connectors_lifecycle(Config) ->
    %% assert we there's no bridges at first
    {ok, 200, []} = request_json(get, uri(["connectors"]), Config),

    {ok, 404, _} = request(get, uri(["connectors", "foo"]), Config),
    {ok, 404, _} = request(get, uri(["connectors", "kafka_producer:foo"]), Config),

    %% need a var for patterns below
    ConnectorName = ?CONNECTOR_NAME,
    ?assertMatch(
        {ok, 201, #{
            <<"type">> := ?CONNECTOR_TYPE,
            <<"name">> := ConnectorName,
            <<"enable">> := true,
            <<"bootstrap_hosts">> := _,
            <<"status">> := <<"connected">>,
            <<"node_status">> := [_ | _]
        }},
        request_json(
            post,
            uri(["connectors"]),
            ?KAFKA_CONNECTOR(?CONNECTOR_NAME),
            Config
        )
    ),

    %% list all connectors, assert Connector is in it
    ?assertMatch(
        {ok, 200, [
            #{
                <<"type">> := ?CONNECTOR_TYPE,
                <<"name">> := ConnectorName,
                <<"enable">> := true,
                <<"status">> := _,
                <<"node_status">> := [_ | _]
            }
        ]},
        request_json(get, uri(["connectors"]), Config)
    ),

    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, ?CONNECTOR_NAME),

    ?assertMatch(
        {ok, 200, #{
            <<"type">> := ?CONNECTOR_TYPE,
            <<"name">> := ConnectorName,
            <<"bootstrap_hosts">> := <<"foobla:1234">>,
            <<"status">> := _,
            <<"node_status">> := [_ | _]
        }},
        request_json(
            put,
            uri(["connectors", ConnectorID]),
            ?KAFKA_CONNECTOR_BASE(<<"foobla:1234">>),
            Config
        )
    ),

    %% list all connectors, assert Connector is in it
    ?assertMatch(
        {ok, 200, [
            #{
                <<"type">> := ?CONNECTOR_TYPE,
                <<"name">> := ConnectorName,
                <<"enable">> := true,
                <<"status">> := _,
                <<"node_status">> := [_ | _]
            }
        ]},
        request_json(get, uri(["connectors"]), Config)
    ),

    %% get the connector by id
    ?assertMatch(
        {ok, 200, #{
            <<"type">> := ?CONNECTOR_TYPE,
            <<"name">> := ConnectorName,
            <<"enable">> := true,
            <<"status">> := _,
            <<"node_status">> := [_ | _]
        }},
        request_json(get, uri(["connectors", ConnectorID]), Config)
    ),

    ?assertMatch(
        {ok, 400, #{
            <<"code">> := <<"BAD_REQUEST">>,
            <<"message">> := _
        }},
        request_json(post, uri(["connectors", ConnectorID, "brababbel"]), Config)
    ),

    %% delete the connector
    {ok, 204, <<>>} = request(delete, uri(["connectors", ConnectorID]), Config),
    {ok, 200, []} = request_json(get, uri(["connectors"]), Config),

    %% update a deleted connector returns an error
    ?assertMatch(
        {ok, 404, #{
            <<"code">> := <<"NOT_FOUND">>,
            <<"message">> := _
        }},
        request_json(
            put,
            uri(["connectors", ConnectorID]),
            ?KAFKA_CONNECTOR_BASE,
            Config
        )
    ),

    %% Deleting a non-existing connector should result in an error
    ?assertMatch(
        {ok, 404, #{
            <<"code">> := <<"NOT_FOUND">>,
            <<"message">> := _
        }},
        request_json(delete, uri(["connectors", ConnectorID]), Config)
    ),

    %% try delete unknown connector id
    ?assertMatch(
        {ok, 404, #{
            <<"code">> := <<"NOT_FOUND">>,
            <<"message">> := <<"Invalid connector ID", _/binary>>
        }},
        request_json(delete, uri(["connectors", "foo"]), Config)
    ),

    %% Try create connector with bad characters as name
    {ok, 400, _} = request(post, uri(["connectors"]), ?KAFKA_CONNECTOR(<<"隋达"/utf8>>), Config),
    ok.

t_start_connector_unknown_node(Config) ->
    {ok, 404, _} =
        request(
            post,
            uri(["nodes", "thisbetterbenotanatomyet", "connectors", "kafka_producer:foo", start]),
            Config
        ),
    {ok, 404, _} =
        request(
            post,
            uri(["nodes", "undefined", "connectors", "kafka_producer:foo", start]),
            Config
        ).

t_start_connector_node(Config) ->
    do_start_connector(node, Config).

t_start_connector_cluster(Config) ->
    do_start_connector(cluster, Config).

do_start_connector(TestType, Config) ->
    %% assert we there's no connectors at first
    {ok, 200, []} = request_json(get, uri(["connectors"]), Config),

    Name = atom_to_binary(TestType),
    ?assertMatch(
        {ok, 201, #{
            <<"type">> := ?CONNECTOR_TYPE,
            <<"name">> := Name,
            <<"enable">> := true,
            <<"status">> := <<"connected">>,
            <<"node_status">> := [_ | _]
        }},
        request_json(
            post,
            uri(["connectors"]),
            ?KAFKA_CONNECTOR(Name),
            Config
        )
    ),

    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, Name),

    %% Starting a healthy connector shouldn't do any harm
    {ok, 204, <<>>} = request(post, {operation, TestType, start, ConnectorID}, Config),
    ?assertMatch(
        {ok, 200, #{<<"status">> := <<"connected">>}},
        request_json(get, uri(["connectors", ConnectorID]), Config)
    ),

    ExpectedStatus =
        case ?config(group, Config) of
            cluster when TestType == node ->
                <<"inconsistent">>;
            _ ->
                <<"stopped">>
        end,

    %% stop it
    case ?config(group, Config) of
        cluster ->
            case TestType of
                node ->
                    Node = ?config(node, Config),
                    ok = rpc:call(
                        Node,
                        emqx_connector_resource,
                        stop,
                        [?global_ns, ?CONNECTOR_TYPE, Name],
                        500
                    );
                cluster ->
                    Nodes = ?config(cluster_nodes, Config),
                    [{ok, ok}, {ok, ok}] = erpc:multicall(
                        Nodes,
                        emqx_connector_resource,
                        stop,
                        [?global_ns, ?CONNECTOR_TYPE, Name],
                        500
                    )
            end;
        _ ->
            ok = emqx_connector_resource:stop(?global_ns, ?CONNECTOR_TYPE, Name)
    end,
    ?assertMatch(
        {ok, 200, #{<<"status">> := ExpectedStatus}},
        request_json(get, uri(["connectors", ConnectorID]), Config)
    ),
    %% start again
    {ok, 204, <<>>} = request(post, {operation, TestType, start, ConnectorID}, Config),
    ?assertMatch(
        {ok, 200, #{<<"status">> := <<"connected">>}},
        request_json(get, uri(["connectors", ConnectorID]), Config)
    ),

    %% test invalid op
    {ok, 400, _} = request(post, {operation, TestType, invalidop, ConnectorID}, Config),

    %% delete the connector
    {ok, 204, <<>>} = request(delete, uri(["connectors", ConnectorID]), Config),
    {ok, 200, []} = request_json(get, uri(["connectors"]), Config),

    %% Fail parse-id check
    {ok, 404, _} = request(post, {operation, TestType, start, <<"wreckbook_fugazi">>}, Config),
    %% Looks ok but doesn't exist
    {ok, 404, _} = request(post, {operation, TestType, start, <<"webhook:cptn_hook">>}, Config),

    %% Create broken connector
    {ListenPort, Sock} = listen_on_random_port(),
    %% Connecting to this endpoint should always timeout
    BadServer = iolist_to_binary(io_lib:format("localhost:~B", [ListenPort])),
    BadName = <<"bad_", (atom_to_binary(TestType))/binary>>,
    ?assertMatch(
        {ok, 201, #{
            <<"type">> := ?CONNECTOR_TYPE,
            <<"name">> := BadName,
            <<"enable">> := true,
            <<"bootstrap_hosts">> := BadServer,
            <<"status">> := <<"connecting">>,
            <<"node_status">> := [_ | _]
        }},
        request_json(
            post,
            uri(["connectors"]),
            (?KAFKA_CONNECTOR(BadName, BadServer))#{
                <<"resource_opts">> => #{
                    <<"start_timeout">> => <<"10ms">>
                }
            },
            Config
        )
    ),
    BadConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, BadName),
    %% Checks that an `emqx_resource_manager:start' timeout when waiting for the resource to
    %% be connected doesn't return a 500 error.
    ?assertMatch(
        %% request from product: return 400 on such errors
        {ok, 400, _},
        request(post, {operation, TestType, start, BadConnectorID}, Config)
    ),
    ok = gen_tcp:close(Sock),
    ok.

t_enable_disable_connectors(Config) ->
    %% assert we there's no connectors at first
    {ok, 200, []} = request_json(get, uri(["connectors"]), Config),

    Name = ?CONNECTOR_NAME,
    ?assertMatch(
        {ok, 201, #{
            <<"type">> := ?CONNECTOR_TYPE,
            <<"name">> := Name,
            <<"enable">> := true,
            <<"status">> := <<"connected">>,
            <<"node_status">> := [_ | _]
        }},
        request_json(
            post,
            uri(["connectors"]),
            ?KAFKA_CONNECTOR(Name),
            Config
        )
    ),
    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, Name),
    %% disable it
    {ok, 204, <<>>} = request(put, enable_path(false, ConnectorID), Config),
    ?assertMatch(
        {ok, 200, #{<<"status">> := <<"stopped">>}},
        request_json(get, uri(["connectors", ConnectorID]), Config)
    ),
    %% enable again
    {ok, 204, <<>>} = request(put, enable_path(true, ConnectorID), Config),
    ?assertMatch(
        {ok, 200, #{<<"status">> := <<"connected">>}},
        request_json(get, uri(["connectors", ConnectorID]), Config)
    ),
    %% enable an already started connector
    {ok, 204, <<>>} = request(put, enable_path(true, ConnectorID), Config),
    ?assertMatch(
        {ok, 200, #{<<"status">> := <<"connected">>}},
        request_json(get, uri(["connectors", ConnectorID]), Config)
    ),
    %% disable it again
    {ok, 204, <<>>} = request(put, enable_path(false, ConnectorID), Config),

    %% bad param
    {ok, 400, _} = request(put, enable_path(foo, ConnectorID), Config),
    {ok, 404, _} = request(put, enable_path(true, "foo"), Config),
    {ok, 404, _} = request(put, enable_path(true, "webhook:foo"), Config),

    {ok, 400, Res} = request(post, {operation, node, start, ConnectorID}, <<>>, fun json/1, Config),
    ?assertEqual(
        #{
            <<"code">> => <<"BAD_REQUEST">>,
            <<"message">> => <<"Forbidden operation, connector not enabled">>
        },
        Res
    ),
    {ok, 400, Res} = request(
        post, {operation, cluster, start, ConnectorID}, <<>>, fun json/1, Config
    ),

    %% enable a stopped connector
    {ok, 204, <<>>} = request(put, enable_path(true, ConnectorID), Config),
    ?assertMatch(
        {ok, 200, #{<<"status">> := <<"connected">>}},
        request_json(get, uri(["connectors", ConnectorID]), Config)
    ),
    %% delete the connector
    {ok, 204, <<>>} = request(delete, uri(["connectors", ConnectorID]), Config),
    {ok, 200, []} = request_json(get, uri(["connectors"]), Config).

t_with_redact_update(Config) ->
    Name = <<"redact_update">>,
    Password = <<"123456">>,
    Template = (?KAFKA_CONNECTOR(Name))#{
        <<"authentication">> => #{
            <<"mechanism">> => <<"plain">>,
            <<"username">> => <<"test">>,
            <<"password">> => Password
        }
    },

    {ok, 201, _} = request(
        post,
        uri(["connectors"]),
        Template,
        Config
    ),

    %% update with redacted config
    ConnectorUpdatedConf = maps:without([<<"name">>, <<"type">>], emqx_utils:redact(Template)),
    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, Name),
    {ok, 200, _} = request(put, uri(["connectors", ConnectorID]), ConnectorUpdatedConf, Config),
    ?assertEqual(
        Password,
        get_raw_config([connectors, ?CONNECTOR_TYPE, Name, authentication, password], Config)
    ),
    ok.

t_connectors_probe(Config) ->
    {ok, 204, <<>>} = request(
        post,
        uri(["connectors_probe"]),
        ?KAFKA_CONNECTOR(?CONNECTOR_NAME),
        Config
    ),

    %% second time with same name is ok since no real connector created
    {ok, 204, <<>>} = request(
        post,
        uri(["connectors_probe"]),
        ?KAFKA_CONNECTOR(?CONNECTOR_NAME),
        Config
    ),

    meck:expect(?CONNECTOR_IMPL, on_start, 2, {error, on_start_error}),

    ?assertMatch(
        {ok, 400, #{
            <<"code">> := <<"TEST_FAILED">>,
            <<"message">> := _
        }},
        request_json(
            post,
            uri(["connectors_probe"]),
            ?KAFKA_CONNECTOR(<<"broken_connector">>, <<"brokenhost:1234">>),
            Config
        )
    ),

    meck:expect(?CONNECTOR_IMPL, on_start, 2, {ok, connector_state}),

    ?assertMatch(
        {ok, 400, #{<<"code">> := <<"BAD_REQUEST">>}},
        request_json(
            post,
            uri(["connectors_probe"]),
            ?RESOURCE(<<"broken_connector">>, <<"unknown_type">>),
            Config
        )
    ),
    ok.

t_create_with_bad_name(Config) ->
    ConnectorName = <<"test_哈哈"/utf8>>,
    Conf0 = ?KAFKA_CONNECTOR(ConnectorName),
    %% Note: must contain SSL options to trigger original bug.
    Cacertfile = emqx_common_test_helpers:app_path(
        emqx,
        filename:join(["etc", "certs", "cacert.pem"])
    ),
    Conf = Conf0#{<<"ssl">> => #{<<"cacertfile">> => Cacertfile}},
    {ok, 400, #{
        <<"code">> := <<"BAD_REQUEST">>,
        <<"message">> := Msg0
    }} = request_json(
        post,
        uri(["connectors"]),
        Conf,
        Config
    ),
    Msg = emqx_utils_json:decode(Msg0),
    ?assertMatch(#{<<"kind">> := <<"validation_error">>}, Msg),
    ok.

%% Checks that we correctly handle `throw({bad_ssl_config, _})' from
%% `emqx_connector_ssl:convert_certs' and massage the error message accordingly.
t_create_with_bad_tls_files(Config) ->
    ConnectorName = atom_to_binary(?FUNCTION_NAME),
    Conf0 = ?KAFKA_CONNECTOR(ConnectorName),
    Conf = Conf0#{
        <<"ssl">> => #{
            <<"enable">> => true,
            <<"cacertfile">> => <<"bad_pem_file">>
        }
    },
    ?check_trace(
        begin
            {ok, 400, #{
                <<"message">> := Msg0
            }} = request_json(
                post,
                uri(["connectors"]),
                Conf,
                Config
            ),
            ?assertMatch(
                #{
                    <<"kind">> := <<"validation_error">>,
                    <<"reason">> := <<"bad_ssl_config">>,
                    <<"details">> :=
                        <<"Failed to access certificate / key file: No such file or directory">>,
                    <<"bad_field">> := <<"cacertfile">>
                },
                json(Msg0)
            ),
            ok
        end,
        []
    ),
    ok.

t_actions_field(Config) ->
    Name = ?CONNECTOR_NAME,
    ?assertMatch(
        {ok, 201, #{
            <<"type">> := ?CONNECTOR_TYPE,
            <<"name">> := Name,
            <<"enable">> := true,
            <<"status">> := <<"connected">>,
            <<"node_status">> := [_ | _],
            <<"actions">> := []
        }},
        request_json(
            post,
            uri(["connectors"]),
            ?KAFKA_CONNECTOR(Name),
            Config
        )
    ),
    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, Name),
    BridgeName = ?BRIDGE_NAME,
    ?assertMatch(
        {ok, 201, #{
            <<"type">> := ?BRIDGE_TYPE,
            <<"name">> := BridgeName,
            <<"enable">> := true,
            <<"status">> := <<"connected">>,
            <<"node_status">> := [_ | _],
            <<"connector">> := Name,
            <<"parameters">> := #{},
            <<"resource_opts">> := _
        }},
        request_json(
            post,
            uri(["actions"]),
            ?KAFKA_BRIDGE(?BRIDGE_NAME),
            Config
        )
    ),
    ?assertMatch(
        {ok, 200, #{
            <<"type">> := ?CONNECTOR_TYPE,
            <<"name">> := Name,
            <<"enable">> := true,
            <<"status">> := <<"connected">>,
            <<"node_status">> := [_ | _],
            <<"actions">> := [BridgeName]
        }},
        request_json(
            get,
            uri(["connectors", ConnectorID]),
            Config
        )
    ),
    ok.

t_fail_delete_with_action(Config) ->
    Name = ?CONNECTOR_NAME,
    ?assertMatch(
        {ok, 201, #{
            <<"type">> := ?CONNECTOR_TYPE,
            <<"name">> := Name,
            <<"enable">> := true,
            <<"status">> := <<"connected">>,
            <<"node_status">> := [_ | _]
        }},
        request_json(
            post,
            uri(["connectors"]),
            ?KAFKA_CONNECTOR(Name),
            Config
        )
    ),
    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, Name),
    BridgeName = ?BRIDGE_NAME,
    ?assertMatch(
        {ok, 201, #{
            <<"type">> := ?BRIDGE_TYPE,
            <<"name">> := BridgeName,
            <<"enable">> := true,
            <<"status">> := <<"connected">>,
            <<"node_status">> := [_ | _],
            <<"connector">> := Name,
            <<"parameters">> := #{},
            <<"resource_opts">> := _
        }},
        request_json(
            post,
            uri(["actions"]),
            ?KAFKA_BRIDGE(?BRIDGE_NAME),
            Config
        )
    ),

    %% delete the connector
    ?assertMatch(
        {ok, 400, #{
            <<"code">> := <<"BAD_REQUEST">>,
            <<"message">> :=
                <<"{<<\"Cannot delete connector while there are active channels",
                    " defined for this connector\">>,", _/binary>>
        }},
        request_json(delete, uri(["connectors", ConnectorID]), Config)
    ),
    ok.

t_list_disabled_channels(Config) ->
    ConnectorParams = ?KAFKA_CONNECTOR(?CONNECTOR_NAME),
    ?assertMatch(
        {ok, 201, _},
        request_json(
            post,
            uri(["connectors"]),
            ConnectorParams,
            Config
        )
    ),
    ActionName = ?BRIDGE_NAME,
    ActionParams = (?KAFKA_BRIDGE(ActionName))#{<<"enable">> := false},
    ?assertMatch(
        {ok, 201, #{<<"enable">> := false}},
        request_json(
            post,
            uri(["actions"]),
            ActionParams,
            Config
        )
    ),
    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, ?CONNECTOR_NAME),
    ActionID = emqx_bridge_resource:bridge_id(?BRIDGE_TYPE, ActionName),
    ?assertMatch(
        {ok, 200, #{
            <<"status">> := <<"disconnected">>,
            <<"status_reason">> := <<"Not installed">>,
            <<"error">> := <<"Not installed">>
        }},
        request_json(
            get,
            uri(["actions", ActionID]),
            Config
        )
    ),
    %% This should be fast even if the connector resource process is unresponsive.
    ConnectorResID = emqx_connector_resource:resource_id(
        ?global_ns, ?CONNECTOR_TYPE, ?CONNECTOR_NAME
    ),
    suspend_connector_resource(ConnectorResID, Config),
    try
        ?assertMatch(
            {ok, 200, #{<<"actions">> := [ActionName]}},
            request_json(
                get,
                uri(["connectors", ConnectorID]),
                Config
            )
        ),
        ok
    after
        resume_connector_resource(ConnectorResID, Config)
    end,
    ok.

t_raw_config_response_defaults(Config) ->
    Params = maps:without([<<"enable">>, <<"resource_opts">>], ?KAFKA_CONNECTOR(?CONNECTOR_NAME)),
    ?assertMatch(
        {ok, 201, #{<<"enable">> := true, <<"resource_opts">> := #{}}},
        request_json(
            post,
            uri(["connectors"]),
            Params,
            Config
        )
    ),
    ok.

t_inconsistent_state(Config) ->
    [_, Node2] = ?config(cluster_nodes, Config),
    Params = ?KAFKA_CONNECTOR(?CONNECTOR_NAME),
    ?assertMatch(
        {ok, 201, #{<<"enable">> := true, <<"resource_opts">> := #{}}},
        request_json(
            post,
            uri(["connectors"]),
            Params,
            Config
        )
    ),
    BadParams = maps:without(
        [<<"name">>, <<"type">>],
        Params#{<<"bootstrap_hosts">> := <<"nope:9092">>}
    ),
    {ok, _} = erpc:call(
        Node2,
        emqx,
        update_config,
        [[connectors, ?CONNECTOR_TYPE, ?CONNECTOR_NAME], BadParams, #{}]
    ),

    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, ?CONNECTOR_NAME),
    ?assertMatch(
        {ok, 200, #{
            <<"status">> := <<"inconsistent">>,
            <<"node_status">> := [
                #{<<"status">> := <<"connected">>},
                #{
                    <<"status">> := <<"disconnected">>,
                    <<"status_reason">> := _
                }
            ],
            <<"status_reason">> := _
        }},
        request_json(
            get,
            uri(["connectors", ConnectorID]),
            Config
        )
    ),

    ok.

%% Checks that we return a readable error when we attempt to update a connector and its
%% validation fails.
t_update_with_failed_validation(Config) ->
    Params = ?KAFKA_CONNECTOR(?CONNECTOR_NAME),
    ?assertMatch(
        {ok, 201, _},
        request_json(
            post,
            uri(["connectors"]),
            Params,
            Config
        )
    ),
    BadParams0 = emqx_utils_maps:deep_merge(
        Params,
        #{<<"bootstrap_hosts">> => <<"a:b:123:a">>}
    ),
    BadParams = maps:without([<<"type">>, <<"name">>], BadParams0),
    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, ?CONNECTOR_NAME),
    %% Has to be a validator that returns `{error, _}' instead of throwing stuff.
    on_exit(fun() -> meck:unload() end),
    ok = meck:new(emqx_schema, [passthrough]),
    MockedError = <<"mocked negative validator response">>,
    ok = meck:expect(emqx_schema, servers_validator, fun(_, _) ->
        fun(_) ->
            {error, MockedError}
        end
    end),
    {ok, 400, ResBin} = request(
        put,
        uri(["connectors", ConnectorID]),
        BadParams,
        Config
    ),
    #{<<"message">> := MessageBin} = emqx_utils_json:decode(ResBin),
    ct:pal("error message:\n  ~s", [MessageBin]),
    Message = emqx_utils_json:decode(MessageBin),
    ?assertMatch(
        #{
            <<"kind">> := <<"validation_error">>,
            <<"reason">> := MockedError
        },
        Message
    ),
    ok.

%% Checks that we return a readable error when we attempt to create a connector and a
%% global, root validation fails.
t_create_with_failed_root_validation(Config) ->
    on_exit(fun clear_validator/0),
    ErrorMsg = <<"mocked root error">>,
    set_validator(fun(_RootConf) -> {error, ErrorMsg} end),
    Params = ?KAFKA_CONNECTOR(?CONNECTOR_NAME),
    {ok, 400, #{<<"message">> := MsgBin}} =
        request_json(
            post,
            uri(["connectors"]),
            Params,
            Config
        ),
    Message = emqx_utils_json:decode(MsgBin),
    %% `value' shouldn't contain the whole connectors map, as it may be huge.  We focus on
    %% the config that was part of the request.
    ?assertMatch(
        #{
            <<"reason">> := ErrorMsg,
            <<"kind">> := <<"validation_error">>,
            <<"path">> := <<"connectors">>,
            <<"value">> := #{<<"bootstrap_hosts">> := _}
        },
        Message
    ),
    ok.

-doc """
Checks that an unexpected error term from the config update is reported as a readable
400, and not as a `case_clause' 500.

A schema validator may `throw' a bare string (e.g. `"not_expecting_scheme"'), which the
config handler surfaces verbatim as `{error, String}'.
""".
t_create_or_update_with_unexpected_error_term(Config) ->
    Params = ?KAFKA_CONNECTOR(?CONNECTOR_NAME),
    ?assertMatch(
        {ok, 201, _},
        request_json(post, uri(["connectors"]), Params, Config)
    ),
    ok = meck:new(emqx_conf, [passthrough, no_history, no_link]),
    ok = meck:expect(emqx_conf, update, fun(_Path, _Conf, _Opts) ->
        {error, "not_expecting_scheme"}
    end),
    ConnectorID = emqx_connector_resource:connector_id(?CONNECTOR_TYPE, ?CONNECTOR_NAME),
    ?assertMatch(
        {ok, 400, #{<<"message">> := <<"not_expecting_scheme">>}},
        request_json(
            put,
            uri(["connectors", ConnectorID]),
            maps:without([<<"type">>, <<"name">>], Params),
            Config
        )
    ),
    ?assertMatch(
        {ok, 400, #{<<"message">> := <<"not_expecting_scheme">>}},
        request_json(post, uri(["connectors"]), Params#{<<"name">> := <<"other">>}, Config)
    ),
    ok.

-doc """
Smoke tests for CRUD operations on namespaced connectors.

  - Namespaced users should only see and be able to mutate resources in their namespaces.
  - Global admin should be able to see and mutate resources in any namespace (including `global`).

""".
t_namespaced_crud(TCConfig) ->
    clear_mocks(TCConfig),
    NoNamespace = ?global_ns,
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

    ?assertMatch({200, []}, list(TCConfig)),
    ?assertMatch({200, []}, list(TCConfigNS1)),
    ?assertMatch({200, []}, list(TCConfigNS2)),

    ConnectorType = <<"http">>,
    ConnectorName1 = <<"conn1">>,
    ConnectorConfigGlobal1 = http_connector_config(#{<<"description">> => <<"global">>}),
    ConnectorConfigNS1 = http_connector_config(#{<<"description">> => NS1}),
    ConnectorConfigNS2 = http_connector_config(#{<<"description">> => NS2}),

    %% Creating connector with same name globally and in each NS should work.
    ?assertMatch(
        {201, #{
            <<"namespace">> := null,
            <<"description">> := <<"global">>
        }},
        create(ConnectorType, ConnectorName1, ConnectorConfigGlobal1, TCConfig)
    ),
    ?assertMatch(
        {201, #{
            <<"namespace">> := NS1,
            <<"description">> := NS1
        }},
        create(ConnectorType, ConnectorName1, ConnectorConfigNS1, TCConfigNS1)
    ),
    ?assertMatch(
        {201, #{
            <<"namespace">> := NS2,
            <<"description">> := NS2
        }},
        create(ConnectorType, ConnectorName1, ConnectorConfigNS2, TCConfigNS2)
    ),

    %% Global admin sees all namespaces by default
    {200, ListAll0} = list(TCConfig),
    ?assertMatch(
        [
            #{
                <<"namespace">> := null,
                <<"description">> := <<"global">>
            },
            #{
                <<"namespace">> := NS1,
                <<"description">> := NS1
            },
            #{
                <<"namespace">> := NS2,
                <<"description">> := NS2
            }
        ],
        lists:sort(ListAll0)
    ),

    ?assertMatch(
        {200, [
            #{
                <<"namespace">> := null,
                <<"description">> := <<"global">>
            }
        ]},
        list(TCConfig, #{only_global => true})
    ),
    ?assertMatch(
        {200, [
            #{
                <<"namespace">> := NS1,
                <<"description">> := NS1
            }
        ]},
        list(TCConfigNS1)
    ),
    ?assertMatch(
        {200, [
            #{
                <<"namespace">> := NS2,
                <<"description">> := NS2
            }
        ]},
        list(TCConfigNS2)
    ),

    ?assertMatch(
        {200, #{
            <<"namespace">> := null,
            <<"description">> := <<"global">>
        }},
        get(ConnectorType, ConnectorName1, TCConfig)
    ),
    ?assertMatch(
        {200, #{
            <<"namespace">> := NS1,
            <<"description">> := NS1
        }},
        get(ConnectorType, ConnectorName1, TCConfigNS1)
    ),
    ?assertMatch(
        {200, #{
            <<"namespace">> := NS2,
            <<"description">> := NS2
        }},
        get(ConnectorType, ConnectorName1, TCConfigNS2)
    ),

    %% Checking resource state directly to ensure their independency.
    ?assertMatch(
        {ok, _, #{config := #{description := <<"global">>}}},
        get_resource(NoNamespace, ConnectorType, ConnectorName1, TCConfig)
    ),
    ?assertMatch(
        {ok, _, #{config := #{description := NS1}}},
        get_resource(NS1, ConnectorType, ConnectorName1, TCConfigNS1)
    ),
    ?assertMatch(
        {ok, _, #{config := #{description := NS2}}},
        get_resource(NS2, ConnectorType, ConnectorName1, TCConfigNS2)
    ),

    %% Updating each one should be independent
    ?assertMatch(
        {200, #{
            <<"namespace">> := null,
            <<"description">> := <<"updated global">>
        }},
        update(
            ConnectorType,
            ConnectorName1,
            ConnectorConfigGlobal1#{<<"description">> => <<"updated global">>},
            TCConfig
        )
    ),
    ?assertMatch(
        {200, #{
            <<"namespace">> := NS1,
            <<"description">> := <<"updated ns1">>
        }},
        update(
            ConnectorType,
            ConnectorName1,
            ConnectorConfigGlobal1#{<<"description">> => <<"updated ns1">>},
            TCConfigNS1
        )
    ),
    ?assertMatch(
        {200, #{
            <<"namespace">> := NS2,
            <<"description">> := <<"updated ns2">>
        }},
        update(
            ConnectorType,
            ConnectorName1,
            ConnectorConfigGlobal1#{<<"description">> => <<"updated ns2">>},
            TCConfigNS2
        )
    ),

    ?assertMatch(
        {200, [#{<<"description">> := <<"updated global">>}]},
        list(TCConfig, #{only_global => true})
    ),
    ?assertMatch({200, [#{<<"description">> := <<"updated ns1">>}]}, list(TCConfigNS1)),
    ?assertMatch({200, [#{<<"description">> := <<"updated ns2">>}]}, list(TCConfigNS2)),

    ?assertMatch(
        {200, #{<<"description">> := <<"updated global">>}},
        get(ConnectorType, ConnectorName1, TCConfig)
    ),
    ?assertMatch(
        {200, #{<<"description">> := <<"updated ns1">>}},
        get(ConnectorType, ConnectorName1, TCConfigNS1)
    ),
    ?assertMatch(
        {200, #{<<"description">> := <<"updated ns2">>}},
        get(ConnectorType, ConnectorName1, TCConfigNS2)
    ),

    ?assertMatch(
        {ok, _, #{config := #{description := <<"updated global">>}}},
        get_resource(NoNamespace, ConnectorType, ConnectorName1, TCConfig)
    ),
    ?assertMatch(
        {ok, _, #{config := #{description := <<"updated ns1">>}}},
        get_resource(NS1, ConnectorType, ConnectorName1, TCConfigNS1)
    ),
    ?assertMatch(
        {ok, _, #{config := #{description := <<"updated ns2">>}}},
        get_resource(NS2, ConnectorType, ConnectorName1, TCConfigNS2)
    ),

    %% Enable/Disable/Start operations
    ?assertMatch({204, _}, disable(ConnectorType, ConnectorName1, TCConfig)),
    ?assertMatch({204, _}, disable(ConnectorType, ConnectorName1, TCConfigNS1)),
    ?assertMatch({204, _}, disable(ConnectorType, ConnectorName1, TCConfigNS2)),

    ?assertMatch({204, _}, enable(ConnectorType, ConnectorName1, TCConfig)),
    ?assertMatch({204, _}, enable(ConnectorType, ConnectorName1, TCConfigNS1)),
    ?assertMatch({204, _}, enable(ConnectorType, ConnectorName1, TCConfigNS2)),

    ?assertMatch({204, _}, start(ConnectorType, ConnectorName1, TCConfig)),
    ?assertMatch({204, _}, start(ConnectorType, ConnectorName1, TCConfigNS1)),
    ?assertMatch({204, _}, start(ConnectorType, ConnectorName1, TCConfigNS2)),

    ?assertMatch({204, _}, start_on_node(ConnectorType, ConnectorName1, TCConfig)),
    ?assertMatch({204, _}, start_on_node(ConnectorType, ConnectorName1, TCConfigNS1)),
    ?assertMatch({204, _}, start_on_node(ConnectorType, ConnectorName1, TCConfigNS2)),

    %% Create one extra namespaced connector
    ConnectorName2 = <<"conn2">>,
    ConnectorConfigNS1B = http_connector_config(#{<<"description">> => <<"another ns1">>}),
    ?assertMatch(
        {201, #{<<"description">> := <<"another ns1">>}},
        create(ConnectorType, ConnectorName2, ConnectorConfigNS1B, TCConfigNS1)
    ),
    ?assertMatch({200, [_]}, list(TCConfig, #{only_global => true})),
    ?assertMatch({200, [_, _]}, list(TCConfigNS1)),
    ?assertMatch({200, [_]}, list(TCConfigNS2)),
    ?assertMatch(
        {200, #{<<"description">> := <<"another ns1">>}},
        get(ConnectorType, ConnectorName2, TCConfigNS1)
    ),
    ?assertMatch({404, _}, get(ConnectorType, ConnectorName2, TCConfig)),
    ?assertMatch({404, _}, get(ConnectorType, ConnectorName2, TCConfigNS2)),

    %% Viewer cannot mutate anything, only read
    ?assertMatch({200, [_, _]}, list(TCConfigViewerNS1)),
    ?assertMatch({200, #{}}, get(ConnectorType, ConnectorName1, TCConfigViewerNS1)),
    ?assertMatch(
        {403, _},
        create(ConnectorType, ConnectorName1, ConnectorConfigNS1, TCConfigViewerNS1)
    ),
    ?assertMatch(
        {403, _},
        update(ConnectorType, ConnectorName1, ConnectorConfigNS1, TCConfigViewerNS1)
    ),
    ?assertMatch(
        {403, _},
        delete(ConnectorType, ConnectorName1, TCConfigViewerNS1)
    ),
    ?assertMatch(
        {403, _},
        start(ConnectorType, ConnectorName1, TCConfigViewerNS1)
    ),
    ?assertMatch(
        {403, _},
        disable(ConnectorType, ConnectorName1, TCConfigViewerNS1)
    ),
    ?assertMatch(
        {403, _},
        enable(ConnectorType, ConnectorName1, TCConfigViewerNS1)
    ),

    ct:pal("Cross namespace requests"),

    ct:pal("Namespaced admin is confined to its own namespace."),
    ?assertMatch({403, _}, list(TCConfigNS1, #{ns => NS2})),
    ?assertMatch(
        {403, _},
        get(ConnectorType, ConnectorName1, TCConfigNS1, #{ns => NS2})
    ),
    ?assertMatch(
        {403, _},
        create(ConnectorType, ConnectorName1, ConnectorConfigNS1, TCConfigNS1, #{
            ns => NS2
        })
    ),
    ?assertMatch(
        {403, _},
        update(ConnectorType, ConnectorName1, ConnectorConfigNS1, TCConfigNS1, #{
            ns => NS2
        })
    ),
    ?assertMatch(
        {403, _},
        delete(ConnectorType, ConnectorName1, TCConfigNS1, #{ns => NS2})
    ),
    ?assertMatch(
        {403, _},
        start(ConnectorType, ConnectorName1, TCConfigNS1, #{ns => NS2})
    ),
    ?assertMatch(
        {403, _},
        disable(ConnectorType, ConnectorName1, TCConfigNS1, #{ns => NS2})
    ),
    ?assertMatch(
        {403, _},
        enable(ConnectorType, ConnectorName1, TCConfigNS1, #{ns => NS2})
    ),
    ct:pal("Specifying its own namespace is fine."),
    ?assertMatch({200, _}, list(TCConfigNS1, #{ns => NS1})),

    ct:pal("Global admin can read and mutate any namespace."),
    ?assertMatch(
        {200, [#{<<"namespace">> := NS1}, #{<<"namespace">> := NS1}]},
        list(TCConfig, #{ns => NS1})
    ),
    ?assertMatch(
        {200, [
            #{
                <<"namespace">> := NS2,
                <<"description">> := <<"updated ns2">>
            }
        ]},
        list(TCConfig, #{ns => NS2})
    ),

    ?assertMatch(
        {200, #{
            <<"namespace">> := NS1,
            <<"description">> := <<"updated ns1">>
        }},
        get(ConnectorType, ConnectorName1, TCConfig, #{ns => NS1})
    ),
    ?assertMatch(
        {200, #{
            <<"namespace">> := NS2,
            <<"description">> := <<"updated ns2">>
        }},
        get(ConnectorType, ConnectorName1, TCConfig, #{ns => NS2})
    ),

    ?assertMatch(
        {201, #{<<"namespace">> := NS2}},
        create(ConnectorType, ConnectorName2, ConnectorConfigNS2, TCConfig, #{
            ns => NS2
        })
    ),
    ?assertMatch(
        {200, #{<<"namespace">> := NS2}},
        update(ConnectorType, ConnectorName2, ConnectorConfigNS2, TCConfig, #{
            ns => NS2
        })
    ),
    ?assertMatch(
        {204, _},
        start(ConnectorType, ConnectorName1, TCConfig, #{ns => NS2})
    ),
    ?assertMatch(
        {204, _},
        disable(ConnectorType, ConnectorName1, TCConfig, #{ns => NS2})
    ),
    ?assertMatch(
        {204, _},
        enable(ConnectorType, ConnectorName1, TCConfig, #{ns => NS2})
    ),
    ?assertMatch(
        {204, _},
        delete(ConnectorType, ConnectorName2, TCConfig, #{
            ns => NS2
        })
    ),
    ?assertMatch(
        {404, _},
        get(ConnectorType, ConnectorName2, TCConfig, #{ns => NS2})
    ),

    %% Delete
    ?assertMatch({204, _}, delete(ConnectorType, ConnectorName1, TCConfig)),
    ?assertMatch({200, []}, list(TCConfig, #{only_global => true})),
    ?assertMatch({200, [_, _]}, list(TCConfigNS1)),
    ?assertMatch({200, [_]}, list(TCConfigNS2)),
    ?assertMatch(
        {error, not_found},
        get_resource(NoNamespace, ConnectorType, ConnectorName1, TCConfig)
    ),
    ?assertMatch(
        {ok, _, _},
        get_resource(NS1, ConnectorType, ConnectorName1, TCConfigNS1)
    ),
    ?assertMatch(
        {ok, _, _},
        get_resource(NS2, ConnectorType, ConnectorName1, TCConfigNS1)
    ),

    ?assertMatch({204, _}, delete(ConnectorType, ConnectorName1, TCConfigNS1)),
    ?assertMatch({200, []}, list(TCConfig, #{only_global => true})),
    ?assertMatch({200, [_]}, list(TCConfigNS1)),
    ?assertMatch({200, [_]}, list(TCConfigNS2)),

    ?assertMatch({204, _}, delete(ConnectorType, ConnectorName1, TCConfigNS2)),
    ?assertMatch({200, []}, list(TCConfig, #{only_global => true})),
    ?assertMatch({200, [_]}, list(TCConfigNS1)),
    ?assertMatch({200, []}, list(TCConfigNS2)),
    ?assertMatch(
        {error, not_found},
        get_resource(NoNamespace, ConnectorType, ConnectorName1, TCConfig)
    ),
    ?assertMatch(
        {error, not_found},
        get_resource(NS1, ConnectorType, ConnectorName1, TCConfigNS1)
    ),
    ?assertMatch(
        {error, not_found},
        get_resource(NS2, ConnectorType, ConnectorName1, TCConfigNS2)
    ),

    ?assertMatch({204, _}, delete(ConnectorType, ConnectorName2, TCConfigNS1)),
    ?assertMatch({200, []}, list(TCConfig, #{only_global => true})),
    ?assertMatch({200, []}, list(TCConfigNS1)),
    ?assertMatch({200, []}, list(TCConfigNS2)),

    ok.

-doc """
Regression test for #18653/#18664's class of bug: audit records for a
connector creation must identify the namespace, both for a global admin's
implicit-global connector and a namespaced admin's implicit-own-namespace
connector (no `?ns=' in either case).
""".
t_connector_audit_records_namespace(TCConfig0) ->
    clear_mocks(TCConfig0),
    TCConfig =
        case proplists:get_value(node, TCConfig0) of
            undefined -> [{node, node()} | TCConfig0];
            _ -> TCConfig0
        end,
    Ns = <<"connector_audit_ns">>,
    AuthHeaderNs = ensure_namespaced_api_key(Ns, TCConfig),
    TCConfigNs = [{auth_header, AuthHeaderNs} | TCConfig],

    StartAt = erlang:system_time(microsecond),
    ConnectorType = <<"http">>,
    ConnectorNameGlobal = <<"conn_audit_global">>,
    ConnectorNameNs = <<"conn_audit_ns">>,
    ConnectorConfigGlobal = http_connector_config(#{<<"description">> => <<"global">>}),
    ConnectorConfigNs = http_connector_config(#{<<"description">> => Ns}),

    {201, _} = create(ConnectorType, ConnectorNameGlobal, ConnectorConfigGlobal, TCConfig),
    {201, _} = create(ConnectorType, ConnectorNameNs, ConnectorConfigNs, TCConfigNs),

    Entries = wait_for_audit_entries(<<"/connectors">>, StartAt, 2, 2000),
    Namespaces = lists:sort([namespace_of(E) || E <- Entries]),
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

namespace_of(#{<<"http_request">> := #{<<"namespace">> := Ns}}) -> Ns.

-doc """
A namespaced user cannot set a secret field to a `file://` path: in a create, an update or a
probe. The request fails before the file is read. A namespaced config update that does not come
through the API, for example from a data import, is rejected too. A global user can still use a
`file://` secret, and a namespaced user can use `file://` text in a field that is not a secret.
""".
t_namespaced_file_secret(TCConfig) ->
    clear_mocks(TCConfig),
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    NS1 = <<"ns1">>,
    AuthHeaderNS1 = ensure_namespaced_api_key(NS1, TCConfig),
    TCConfigNS1 = [{auth_header, AuthHeaderNS1} | TCConfig],
    Type = <<"http">>,
    Name = <<"conn1">>,
    FileSecret = <<"file:///etc/hostname">>,
    WithFileSecret = http_connector_config(#{
        <<"ssl">> => #{<<"enable">> => false, <<"password">> => FileSecret}
    }),
    ok = ?ON(Node, meck:new(emqx_secret_loader, [passthrough, no_link])),
    on_exit(fun() -> ?ON(Node, catch meck:unload(emqx_secret_loader)) end),
    IsDenied = fun
        ({400, #{<<"message">> := #{<<"path">> := <<"root.ssl.password">>, <<"reason">> := R}}}) ->
            nomatch =/= binary:match(R, <<"'file://' secret is not allowed in a namespace">>);
        (Other) ->
            ct:pal("unexpected response: ~p", [Other]),
            false
    end,

    ?assert(IsDenied(create(Type, Name, WithFileSecret, TCConfigNS1))),
    ?assertMatch({200, []}, list(TCConfigNS1)),
    ?assert(IsDenied(probe(Type, Name, WithFileSecret, TCConfigNS1))),

    %% `file://' text in a field that is not a secret is accepted.
    Plain = http_connector_config(#{<<"description">> => FileSecret}),
    ?assertMatch({201, #{<<"description">> := FileSecret}}, create(Type, Name, Plain, TCConfigNS1)),
    ?assert(IsDenied(update(Type, Name, WithFileSecret, TCConfigNS1))),
    {200, #{<<"ssl">> := SSL}} = get(Type, Name, TCConfigNS1),
    ?assertNotEqual(FileSecret, maps:get(<<"password">>, SSL, undefined)),
    ?assertEqual(0, ?ON(Node, meck:num_calls(emqx_secret_loader, load, '_'))),

    %% A namespaced update that does not come through the API.
    ?assertMatch(
        {error, _},
        ?ON(
            Node,
            emqx_conf:update([connectors, Type, Name], WithFileSecret, #{
                namespace => NS1, override_to => cluster
            })
        )
    ),
    ?assertEqual(0, ?ON(Node, meck:num_calls(emqx_secret_loader, load, '_'))),
    ?assertMatch({200, #{<<"description">> := FileSecret}}, get(Type, Name, TCConfigNS1)),

    %% A global user can still use a `file://' secret.
    ?assertMatch({201, _}, create(Type, Name, WithFileSecret, TCConfig)),
    ok.

-doc """
Checks that we correctly load and unload connectors already in the config when a node
restarts.
""".
t_namespaced_load_on_restart(TCConfig) ->
    [N1Spec | _] = emqx_bridge_v2_testlib:get_value(node_specs, TCConfig),
    [N1 | _] = emqx_bridge_v2_testlib:get_value(cluster_nodes, TCConfig),

    NS1 = <<"ns1">>,
    AuthHeaderNS1 = ensure_namespaced_api_key(NS1, TCConfig),
    TCConfigNS1 = [{auth_header, AuthHeaderNS1} | TCConfig],

    ConnectorType = <<"http">>,
    ConnectorName1 = <<"conn1">>,
    ConnectorConfigNS1 = http_connector_config(#{<<"description">> => NS1}),

    ?assertMatch(
        {201, #{<<"description">> := NS1, <<"status">> := <<"connected">>}},
        create(ConnectorType, ConnectorName1, ConnectorConfigNS1, TCConfigNS1)
    ),

    [N1] = emqx_cth_cluster:restart([N1Spec]),

    ?retry(500, 10, ?assertMatch({200, [#{<<"status">> := <<"connected">>}]}, list(TCConfigNS1))),
    ConnResId = emqx_connector_resource:resource_id(NS1, ConnectorType, ConnectorName1),
    ?assertMatch({ok, _, _}, ?ON(N1, emqx_resource:get_instance(ConnResId))),

    ok.

-doc """
A `file://` secret reads its file only when a pattern in `node.secret_file_allow_list`
matches the path. Otherwise the connector starts with an empty secret. The config is
saved in both cases. A probe fails with an error instead, and starts nothing.
""".
t_secret_file_allow_list(TCConfig) ->
    #{dir := Dir, inside := Inside, outside := Outside, content := Content} =
        setup_secret_files(?FUNCTION_NAME, TCConfig),
    set_secret_file_allow_list([iolist_to_binary([Dir, "/*"])], TCConfig),
    reset_denied_alarm(TCConfig),
    ?assertMatch(
        {201, _},
        create(?CONNECTOR_TYPE, <<"allowed">>, kafka_connector_with_password(Inside), TCConfig)
    ),
    ?assertEqual([Content], start_passwords(<<"allowed">>, TCConfig)),
    ?assertEqual([], denied_alarms(TCConfig)),
    ?assertMatch(
        {201, _},
        create(?CONNECTOR_TYPE, <<"denied">>, kafka_connector_with_password(Outside), TCConfig)
    ),
    %% Each call below reads the secret again. There is still one alarm.
    ?assertEqual([<<>>], start_passwords(<<"denied">>, TCConfig)),
    ?assertEqual([<<>>], start_passwords(<<"denied">>, TCConfig)),
    [#{message := AlarmMessage}] = denied_alarms(TCConfig),
    ?assertMatch({_, _}, binary:match(AlarmMessage, <<"error log">>)),
    ?assertMatch({_, _}, binary:match(AlarmMessage, <<"Deactivate it manually">>)),
    %% Nothing clears the alarm but the operator. The next denied read raises it again.
    ?assertMatch({204, _}, force_deactivate_denied_alarm(TCConfig)),
    ?assertEqual([], denied_alarms(TCConfig)),
    ?assertEqual([Content], start_passwords(<<"allowed">>, TCConfig)),
    ?assertEqual([], denied_alarms(TCConfig)),
    ?assertEqual([<<>>], start_passwords(<<"denied">>, TCConfig)),
    ?assertMatch([_], denied_alarms(TCConfig)),
    reset_denied_alarm(TCConfig),
    %% The config keeps the value as it was set.
    ?assertEqual(
        Outside,
        ?ON(
            ?config(node, TCConfig),
            emqx:get_raw_config([connectors, kafka_producer, <<"denied">>, authentication, password])
        )
    ),
    reset_start_history(TCConfig),
    {400, #{<<"code">> := <<"TEST_FAILED">>, <<"message">> := Message}} =
        probe(?CONNECTOR_TYPE, kafka_connector_with_password(Outside), TCConfig),
    <<"file://", OutsidePath/binary>> = Outside,
    ?assertMatch({_, _}, binary:match(Message, OutsidePath)),
    ?assertMatch({_, _}, binary:match(Message, <<"node.secret_file_allow_list">>)),
    ?assertEqual([], start_passwords(all, TCConfig)),
    ?assertMatch([_], denied_alarms(TCConfig)),
    reset_denied_alarm(TCConfig),
    ?assertMatch({204, _}, probe(?CONNECTOR_TYPE, kafka_connector_with_password(Inside), TCConfig)),
    ?assertEqual([Content], start_passwords(all, TCConfig)),
    ok.

-doc """
A connector in a namespace does not read `file://` secrets. A request cannot put such a
secret in the config of a namespace, but the config can have one from a node of an
earlier version. The connector then starts with an empty secret, also when
`node.secret_file_allow_list` allows the file. A probe fails with an error instead, and
starts nothing. A connector in the global namespace reads the same file.
""".
t_namespaced_secret_file(TCConfig) ->
    #{inside := File, content := Content} = setup_secret_files(?FUNCTION_NAME, TCConfig),
    TCConfigNS1 = [{auth_header, ensure_namespaced_api_key(<<"ns1">>, TCConfig)} | TCConfig],
    WithFile = kafka_connector_with_password(File),
    WithPlain = kafka_connector_with_password(<<"plain">>),
    reset_denied_alarm(TCConfig),
    ?assertMatch({201, _}, create(?CONNECTOR_TYPE, <<"in_global">>, WithFile, TCConfig)),
    ?assertEqual([Content], start_passwords(<<"in_global">>, TCConfig)),
    ?assertEqual([], denied_alarms(TCConfig)),
    %% From here to the end of the probes, nothing reads the file.
    Spy = start_file_read_spy(TCConfig),
    ?assertMatch(
        {201, _},
        as_earlier_version(TCConfig, fun() ->
            create(?CONNECTOR_TYPE, <<"in_ns1">>, WithFile, TCConfigNS1)
        end)
    ),
    ?assertEqual([<<>>], start_passwords(<<"in_ns1">>, TCConfig)),
    ?assertMatch([_], denied_alarms(TCConfig)),
    %% Update
    reset_start_history(TCConfig),
    ?assertMatch({200, _}, update(?CONNECTOR_TYPE, <<"in_ns1">>, WithPlain, TCConfigNS1)),
    ?assertEqual([<<"plain">>], start_passwords(<<"in_ns1">>, TCConfig)),
    reset_start_history(TCConfig),
    reset_denied_alarm(TCConfig),
    ?assertMatch(
        {200, _},
        as_earlier_version(TCConfig, fun() ->
            update(?CONNECTOR_TYPE, <<"in_ns1">>, WithFile, TCConfigNS1)
        end)
    ),
    ?assertEqual([<<>>], start_passwords(<<"in_ns1">>, TCConfig)),
    ?assertMatch([_], denied_alarms(TCConfig)),
    %% Probe
    reset_start_history(TCConfig),
    reset_denied_alarm(TCConfig),
    ?assertMatch(
        {400, #{<<"code">> := <<"BAD_REQUEST">>, <<"message">> := ?NAMESPACED_FILE_SECRET}},
        probe(?CONNECTOR_TYPE, WithFile, TCConfigNS1)
    ),
    ?assertMatch(
        {400, #{
            <<"code">> := <<"TEST_FAILED">>,
            <<"message">> := <<"A connector, an action or a source in a namespace", _/binary>>
        }},
        as_earlier_version(TCConfig, fun() -> probe(?CONNECTOR_TYPE, WithFile, TCConfigNS1) end)
    ),
    ?assertEqual([], start_passwords(all, TCConfig)),
    ?assertMatch([_], denied_alarms(TCConfig)),
    ?assertMatch({204, _}, probe(?CONNECTOR_TYPE, WithPlain, TCConfigNS1)),
    ?assertEqual([<<"plain">>], start_passwords(all, TCConfig)),
    ?assertEqual([], secret_file_reads(Spy, File, TCConfig)),
    reset_denied_alarm(TCConfig),
    reset_start_history(TCConfig),
    ?assertMatch({204, _}, probe(?CONNECTOR_TYPE, WithFile, TCConfig)),
    ?assertEqual([Content], start_passwords(all, TCConfig)),
    ok.

-doc """
An action in a namespace does not read `file://` secrets either. When its config has
one from a node of an earlier version, its connector gets an empty secret in the action
config. An action in the global namespace reads the file. A probe of an action fails
with an error when the action cannot read the file.
""".
t_namespaced_action_secret_file(TCConfig) ->
    #{inside := File, content := Content} = setup_secret_files(?FUNCTION_NAME, TCConfig),
    TCConfigNS1 = [{auth_header, ensure_namespaced_api_key(<<"ns1">>, TCConfig)} | TCConfig],
    %% Of the action types, only this one has a secret in the action config.
    Type = <<"snowflake">>,
    ConnectorConfig = #{
        <<"server">> => <<"org-account.snowflakecomputing.com">>,
        <<"account">> => <<"org-account">>,
        <<"dsn">> => <<"snowflake">>,
        <<"username">> => <<"user">>,
        <<"password">> => <<"plain">>
    },
    ActionConfig = #{
        <<"type">> => Type,
        <<"connector">> => <<"conn">>,
        <<"parameters">> => #{
            <<"mode">> => <<"aggregated">>,
            <<"aggregation">> => #{
                <<"container">> => #{<<"type">> => <<"csv">>},
                <<"time_interval">> => <<"1h">>,
                <<"max_records">> => 1000
            },
            <<"private_key">> => File,
            <<"database">> => <<"db">>,
            <<"schema">> => <<"public">>,
            <<"stage">> => <<"stage">>,
            <<"pipe">> => <<"pipe">>,
            <<"pipe_user">> => <<"user">>
        }
    },
    ?assertMatch({201, _}, create(Type, <<"conn">>, ConnectorConfig, TCConfig)),
    ?assertMatch({201, _}, create(Type, <<"conn">>, ConnectorConfig, TCConfigNS1)),
    ?assertMatch(
        {201, _}, create_action(ActionConfig#{<<"name">> => <<"in_global">>}, TCConfig)
    ),
    ?assertMatch(
        {201, _},
        as_earlier_version(TCConfig, fun() ->
            create_action(ActionConfig#{<<"name">> => <<"in_ns1">>}, TCConfigNS1)
        end)
    ),
    ?assertEqual([Content], channel_private_keys(<<"in_global">>, TCConfig)),
    ?assertEqual([<<>>], channel_private_keys(<<"in_ns1">>, TCConfig)),
    ?assertMatch([_], denied_alarms(TCConfig)),
    %% Probe
    reset_start_history(TCConfig),
    ?assertMatch(
        {400, #{<<"code">> := <<"BAD_REQUEST">>, <<"message">> := ?NAMESPACED_FILE_SECRET}},
        probe_action(ActionConfig, TCConfigNS1)
    ),
    ?assertMatch(
        {400, #{
            <<"code">> := <<"TEST_FAILED">>,
            <<"message">> := <<"A connector, an action or a source in a namespace", _/binary>>
        }},
        as_earlier_version(TCConfig, fun() -> probe_action(ActionConfig, TCConfigNS1) end)
    ),
    ?assertEqual([], channel_private_keys(all, TCConfig)),
    ?assertMatch({204, _}, probe_action(ActionConfig, TCConfig)),
    ?assertEqual([Content], channel_private_keys(all, TCConfig)),
    reset_start_history(TCConfig),
    set_secret_file_allow_list([<<"/no/such/dir/*">>], TCConfig),
    <<"file://", Path/binary>> = File,
    {400, #{<<"code">> := <<"TEST_FAILED">>, <<"message">> := Message}} =
        probe_action(ActionConfig, TCConfig),
    ?assertMatch({_, _}, binary:match(Message, Path)),
    ?assertEqual([], channel_private_keys(all, TCConfig)),
    reset_denied_alarm(TCConfig),
    ok.

-doc """
A schema validator reads the file of a `file://` secret only in an update or a probe
of the global config. For a namespace, no step reads the file: not the check of the
request body, not the update, not a probe. This holds when the check of the config
rejects the secret, and when it does not, as on a node of an earlier version. The
validator of this connector type looks at the value of its secret.
""".
t_secret_file_in_validator(TCConfig) ->
    #{inside := File} = setup_secret_files(?FUNCTION_NAME, TCConfig),
    <<"file://", Path/binary>> = File,
    TCConfigNS1 = [{auth_header, ensure_namespaced_api_key(<<"ns1">>, TCConfig)} | TCConfig],
    Type = <<"gcp_pubsub_producer">>,
    WithFile = #{
        <<"authentication">> => #{
            <<"type">> => <<"service_account_json">>,
            <<"service_account_json">> => File
        }
    },
    %% The file does not have a service account in it.
    Spy1 = start_file_read_spy(TCConfig),
    ?assertMatch(
        {400, #{
            <<"message">> := #{
                <<"kind">> := <<"validation_error">>,
                <<"reason">> := <<"not a json">>,
                <<"value">> := <<"******">>
            }
        }},
        create(Type, <<"in_global">>, WithFile, TCConfig)
    ),
    ?assertMatch([_ | _], secret_file_reads(Spy1, File, TCConfig)),
    ?assertMatch(
        {400, #{
            <<"code">> := <<"TEST_FAILED">>,
            <<"message">> := #{
                <<"kind">> := <<"validation_error">>,
                <<"reason">> := <<"not a json">>,
                <<"value">> := <<"******">>
            }
        }},
        probe(Type, WithFile, TCConfig)
    ),
    reset_denied_alarm(TCConfig),
    Spy2 = start_file_read_spy(TCConfig),
    ?assertMatch(
        {400, #{<<"code">> := <<"BAD_REQUEST">>, <<"message">> := ?NAMESPACED_FILE_SECRET}},
        create(Type, <<"in_ns1">>, WithFile, TCConfigNS1)
    ),
    ?assertMatch(
        {400, #{<<"code">> := <<"BAD_REQUEST">>, <<"message">> := ?NAMESPACED_FILE_SECRET}},
        probe(Type, WithFile, TCConfigNS1)
    ),
    ?assertEqual([], denied_alarms(TCConfig)),
    %% The same requests, when the check of the config does not reject the secret.
    as_earlier_version(TCConfig, fun() ->
        ?assertMatch({201, _}, create(Type, <<"in_ns1">>, WithFile, TCConfigNS1)),
        ?assertMatch({200, _}, update(Type, <<"in_ns1">>, WithFile, TCConfigNS1)),
        ?assertMatch(
            {400, #{
                <<"code">> := <<"TEST_FAILED">>,
                <<"message">> :=
                    <<"A connector, an action or a source in a namespace", _/binary>>
            }},
            probe(Type, WithFile, TCConfigNS1)
        )
    end),
    ?assertEqual([], secret_file_reads(Spy2, File, TCConfig)),
    ?assertMatch([_], denied_alarms(TCConfig)),
    reset_denied_alarm(TCConfig),
    %% With a service account in the file, the global config takes it.
    ServiceAccount = #{
        <<"type">> => <<"service_account">>,
        <<"project_id">> => <<"project">>,
        <<"private_key_id">> => <<"key-id">>,
        <<"private_key">> => <<"key">>,
        <<"client_email">> => <<"test@project.iam.gserviceaccount.com">>
    },
    ok = file:write_file(Path, emqx_utils_json:encode(ServiceAccount)),
    ?assertMatch({201, _}, create(Type, <<"in_global">>, WithFile, TCConfig)),
    ?assertEqual([], denied_alarms(TCConfig)),
    ok.

%% Run `Fun' while the check of a config accepts a `file://' secret in a namespace, as
%% a node of an earlier version does. What `Fun' saves stays in the config.
as_earlier_version(TCConfig, Fun) ->
    Nodes =
        case ?config(cluster_nodes, TCConfig) of
            undefined -> [?config(node, TCConfig)];
            ClusterNodes -> ClusterNodes
        end,
    lists:foreach(
        fun(Node) ->
            ok = ?ON(Node, meck:new(emqx_schema_secret, [passthrough, no_link])),
            ok = ?ON(Node, meck:expect(emqx_schema_secret, check_opts, fun(_Namespace) -> #{} end))
        end,
        Nodes
    ),
    try
        Fun()
    after
        lists:foreach(fun(Node) -> ok = ?ON(Node, meck:unload(emqx_schema_secret)) end, Nodes)
    end.

%% Start to record the files that the node of the test reads.
start_file_read_spy(TCConfig) ->
    Node = ?config(node, TCConfig),
    ?ON(Node, emqx_common_test_helpers:start_file_read_spy()).

%% Stop the spy, and return the reads of the file of `FileRef' since the spy started.
secret_file_reads(Spy, <<"file://", Path/binary>>, TCConfig) ->
    Node = ?config(node, TCConfig),
    Reads = ?ON(Node, emqx_common_test_helpers:stop_file_read_spy(Spy)),
    [Read || Read <- Reads, Read =:= binary_to_list(Path)].

%% The active alarms for a denied read of a secret file, on the node of the test.
denied_alarms(TCConfig) ->
    Node = ?config(node, TCConfig),
    [
        Alarm
     || #{name := secret_file_read_denied} = Alarm <-
            ?ON(Node, emqx_alarm:get_alarms(activated))
    ].

reset_denied_alarm(TCConfig) ->
    Nodes =
        case ?config(cluster_nodes, TCConfig) of
            undefined -> [?config(node, TCConfig)];
            ClusterNodes -> ClusterNodes
        end,
    lists:foreach(
        fun(Node) -> ok = ?ON(Node, emqx_alarm:ensure_deactivated(secret_file_read_denied)) end,
        Nodes
    ).

%% Deactivate the alarm as an operator does.
force_deactivate_denied_alarm(TCConfig) ->
    Node = ?config(node, TCConfig),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["alarms", "force_deactivate"]),
            body => #{<<"name">> => <<"secret_file_read_denied">>},
            auth_header => AuthHeader
        })
    end).

create_action(Config, TCConfig) ->
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["actions"]),
            body => Config,
            auth_header => AuthHeader
        })
    end).

probe_action(Config, TCConfig) ->
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["actions_probe"]),
            body => Config#{<<"name">> => <<"probed">>},
            auth_header => AuthHeader
        })
    end).

%% The private keys that the connector implementation gets with the config of an action,
%% as it reads them. `ActionNameOrAll' is the action name, or `all' for each action.
channel_private_keys(ActionNameOrAll, TCConfig) ->
    Node = ?config(node, TCConfig),
    ?ON(
        Node,
        lists:usort([
            emqx_secret:unwrap(PrivateKey)
         || {_Pid,
                {_, on_add_channel, [
                    _ResId, _State, ChanId, #{parameters := #{private_key := PrivateKey}}
                ]},
                _} <-
                meck:history(?CONNECTOR_IMPL),
            ActionNameOrAll =:= all orelse binary:match(ChanId, ActionNameOrAll) =/= nomatch
        ])
    ).

kafka_connector_with_password(Password) ->
    ?KAFKA_CONNECTOR_BASE#{
        <<"authentication">> => #{
            <<"mechanism">> => <<"plain">>,
            <<"username">> => <<"user">>,
            <<"password">> => Password
        }
    }.

%% Write one secret file inside a directory and one outside of it.
%% Returns the directory and both `file://' values.
setup_secret_files(TestCase, TCConfig) ->
    Base = filename:join(?config(priv_dir, TCConfig), TestCase),
    Dir = filename:join(Base, "secrets"),
    InsideFile = filename:join(Dir, "password.txt"),
    OutsideFile = filename:join(Base, "password.txt"),
    Content = <<"file-secret">>,
    ok = filelib:ensure_dir(InsideFile),
    ok = file:write_file(InsideFile, Content),
    ok = file:write_file(OutsideFile, Content),
    #{
        dir => Dir,
        inside => iolist_to_binary(["file://", InsideFile]),
        outside => iolist_to_binary(["file://", OutsideFile]),
        content => Content
    }.

%% `node.secret_file_allow_list' is read-only, so the test puts the value in the
%% config of the node directly.
set_secret_file_allow_list(Patterns, TCConfig) ->
    Node = ?config(node, TCConfig),
    KeyPath = [node, secret_file_allow_list],
    Old = ?ON(Node, emqx_config:get(KeyPath)),
    ?ON(Node, emqx_config:put(KeyPath, Patterns)),
    on_exit(fun() -> ?ON(Node, emqx_config:put(KeyPath, Old)) end),
    ok.

probe(Type, Config, TCConfig) ->
    Node = emqx_bridge_v2_testlib:get_value(node, TCConfig),
    ?ON(Node, begin
        AuthHeader = auth_header(TCConfig),
        emqx_bridge_v2_testlib:simple_request(#{
            method => post,
            url => emqx_mgmt_api_test_util:api_path(["connectors_probe"]),
            body => Config#{<<"type">> => Type, <<"name">> => <<"probed">>},
            auth_header => AuthHeader
        })
    end).

reset_start_history(TCConfig) ->
    Node = ?config(node, TCConfig),
    ?ON(Node, meck:reset(?CONNECTOR_IMPL)).

%% The passwords that the connector implementation gets when it starts, as it reads them.
%% `NameOrAll' is the connector name, or `all' for each started connector.
start_passwords(NameOrAll, TCConfig) ->
    Node = ?config(node, TCConfig),
    ?ON(
        Node,
        lists:usort([
            emqx_secret:unwrap(Password)
         || {_Pid, {_, on_start, [ResId, #{authentication := #{password := Password}}]}, _} <-
                meck:history(?CONNECTOR_IMPL),
            NameOrAll =:= all orelse binary:match(ResId, NameOrAll) =/= nomatch
        ])
    ).
