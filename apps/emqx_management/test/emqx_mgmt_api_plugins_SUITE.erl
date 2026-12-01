%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_mgmt_api_plugins_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(EMQX_PLUGIN_TEMPLATE_NAME, "my_emqx_plugin").
-define(EMQX_PLUGIN_TEMPLATE_APP_NAME, my_emqx_plugin).
-define(EMQX_PLUGIN_TEMPLATE_VSN, "5.9.0-beta.3").
-define(EMQX_PLUGIN_TEMPLATE_TAG, "5.9.0-beta.3").
-define(EMQX_PLUGIN_TEMPLATE_URL,
    "https://github.com/emqx/emqx-plugin-template/releases/download/"
).
-define(PACKAGE_SUFFIX, ".tar.gz").

-define(EMQX_PLUGIN, #{
    release_name => ?EMQX_PLUGIN_TEMPLATE_NAME,
    app_name => ?EMQX_PLUGIN_TEMPLATE_APP_NAME,
    git_url => ?EMQX_PLUGIN_TEMPLATE_URL,
    vsn => ?EMQX_PLUGIN_TEMPLATE_VSN,
    tag => ?EMQX_PLUGIN_TEMPLATE_TAG
}).

-define(CLUSTER_API_SERVER(PORT), ("http://127.0.0.1:" ++ (integer_to_list(PORT)))).

-define(ON(NODE, BODY), erpc:call(NODE, fun() -> BODY end)).

-import(emqx_common_test_helpers, [on_exit/1]).

all() ->
    ClusterCases = cluster_cases(),
    ClusterCases ++ [{group, legacy}, {group, hardened}].

groups() ->
    LocalCases = emqx_common_test_helpers:all(?MODULE) -- cluster_cases(),
    [{legacy, [], LocalCases}, {hardened, [], LocalCases}].

init_per_suite(Config) ->
    emqx_common_test_helpers:clear_security_profile(),
    Config.

end_per_suite(_Config) ->
    emqx_common_test_helpers:clear_security_profile().

init_per_group(Profile, Config) when Profile =:= legacy; Profile =:= hardened ->
    ok = emqx_common_test_helpers:set_security_profile(Profile),
    Apps = emqx_cth_suite:start(
        [
            emqx_conf,
            emqx_plugins,
            {emqx_management, #{
                after_start => fun emqx_mgmt_cli:load/0
            }},
            emqx_mgmt_api_test_util:emqx_dashboard()
        ],
        #{work_dir => emqx_cth_suite:work_dir(Profile, Config)}
    ),
    [{apps, Apps}, {security_profile, Profile} | Config].

end_per_group(Profile, Config) when Profile =:= legacy; Profile =:= hardened ->
    ok = emqx_cth_suite:stop(?config(apps, Config)),
    emqx_common_test_helpers:clear_security_profile().

init_per_testcase(t_cluster_update_order = TestCase, Config0) ->
    Config = [{api_port, emqx_common_test_helpers:select_free_port(tcp)} | Config0],
    Cluster = [Node1 | _] = cluster(TestCase, Config),
    {ok, API} = init_api(Node1),
    [
        {api, API},
        {cluster, Cluster}
        | Config
    ];
init_per_testcase(t_cluster_rejects_invalid_local_config_on_start = TestCase, Config0) ->
    Config = [{api_port, emqx_common_test_helpers:select_free_port(tcp)} | Config0],
    Cluster = [Node1 | _] = cluster(TestCase, Config),
    {ok, API} = init_api(Node1),
    [
        {api, API},
        {cluster, Cluster}
        | Config
    ];
init_per_testcase(TestCase, Config0) when
    TestCase =:= t_cluster_install_rejected_by_peer;
    TestCase =:= t_cluster_install_rejected_by_initiator
->
    Config = [{api_port, emqx_common_test_helpers:select_free_port(tcp)} | Config0],
    Cluster = [Node1 | _] = cluster(TestCase, Config),
    {ok, API} = init_api(Node1),
    [
        {api, API},
        {cluster, Cluster}
        | Config
    ];
init_per_testcase(t_cluster_rolls_back_partial_start_failure = TestCase, Config0) ->
    Config = [{api_port, emqx_common_test_helpers:select_free_port(tcp)} | Config0],
    Cluster = [Node1 | _] = cluster(TestCase, Config),
    {ok, API} = init_api(Node1),
    [
        {api, API},
        {cluster, Cluster}
        | Config
    ];
init_per_testcase(t_cluster_sync_reports_a_busy_peer = TestCase, Config0) ->
    Config = [{api_port, emqx_common_test_helpers:select_free_port(tcp)} | Config0],
    Cluster = [Node1 | _] = cluster(TestCase, Config),
    {ok, API} = init_api(Node1),
    [
        {api, API},
        {cluster, Cluster}
        | Config
    ];
init_per_testcase(TestCase, Config) ->
    ToInstallDir = filename:join(emqx_cth_suite:work_dir(TestCase, Config), "emqx_plugins"),
    emqx_plugins:put_config_internal(install_dir, ToInstallDir),
    Config.

end_per_testcase(TestCase, Config) when
    TestCase =:= t_cluster_update_order;
    TestCase =:= t_cluster_rejects_invalid_local_config_on_start;
    TestCase =:= t_cluster_rolls_back_partial_start_failure;
    TestCase =:= t_cluster_sync_reports_a_busy_peer;
    TestCase =:= t_cluster_install_rejected_by_peer;
    TestCase =:= t_cluster_install_rejected_by_initiator
->
    Cluster = ?config(cluster, Config),
    emqx_cth_cluster:stop(Cluster),
    end_per_testcase(common, Config);
end_per_testcase(_TestCase, _Config) ->
    emqx_common_test_helpers:call_janitor(),
    ok.

t_sync_plugin_validates_name(Config) ->
    WorkDir = emqx_cth_suite:work_dir(?FUNCTION_NAME, Config),
    Kept = filename:join(WorkDir, "kept-1"),
    Marker = filename:join(Kept, "marker"),
    ok = filelib:ensure_dir(Marker),
    ok = file:write_file(Marker, <<"original">>),
    Path = emqx_mgmt_api_test_util:api_path(["plugins", "cluster_sync"]),
    Names = [
        <<"../kept-1">>,
        list_to_binary(filename:absname(Kept)),
        <<"valid-1/../../kept-1">>,
        <<"..-1">>,
        <<".-1">>,
        <<"-1">>,
        <<"plugin-1\n">>,
        <<"plugin-1", 0>>,
        <<"plugin-1\\child">>,
        <<".emqx-plugin-staging">>,
        <<>>,
        123,
        [],
        #{},
        <<"p-", (binary:copy(<<"a">>, 255))/binary>>
    ],
    lists:foreach(
        fun(Name) ->
            ?assertMatch(
                {error, {_, 400, _}},
                emqx_mgmt_api_test_util:request_api(
                    post, Path, "", [], #{<<"name">> => Name}
                )
            ),
            ?assertEqual({ok, <<"original">>}, file:read_file(Marker))
        end,
        Names
    ),
    ?assertMatch(
        {error, {_, 400, _}}, emqx_mgmt_api_test_util:request_api(post, Path, "", [], #{})
    ),
    ?assertEqual({ok, <<"original">>}, file:read_file(Marker)),
    ?assertEqual([], emqx_plugins_fs:list_name_vsn()),
    ?assertMatch(
        {error, {_, 404, _}},
        emqx_mgmt_api_test_util:request_api(
            post, Path, "", [], #{<<"name">> => <<"missing_sync_plugin-1">>}
        )
    ).

t_install_callback_validates_name(_Config) ->
    ?assertMatch(
        {error, #{msg := "bad_plugin_package_name"}},
        emqx_mgmt_api_plugins:install_package_v4(<<"../plugin-1">>, <<>>)
    ).

t_sync_plugin_keeps_name_textual(_Config) ->
    Name = <<"sync_candidate_", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    NameVsn = <<Name/binary, "-1.0">>,
    ?assertError(badarg, binary_to_existing_atom(Name, utf8)),
    Path = emqx_mgmt_api_test_util:api_path(["plugins", "cluster_sync"]),
    ?assertMatch(
        {error, {_, 404, _}},
        emqx_mgmt_api_test_util:request_api(
            post, Path, "", [], #{<<"name">> => NameVsn}
        )
    ),
    ?assertError(badarg, binary_to_existing_atom(Name, utf8)).

-doc """
`POST /plugins/cluster_sync` that names the running version keeps that version
installed, running and enabled.
""".
t_sync_plugin_keeps_running_version(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_disabled(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    {ok, []} = update_plugin(NameVsn, "start"),
    ?assert(plugin_is_running(NameVsn)),
    Path = emqx_mgmt_api_test_util:api_path(["plugins", "cluster_sync"]),
    ?assertMatch(
        {ok, _},
        emqx_mgmt_api_test_util:request_api(
            post, Path, "", [], #{<<"name">> => list_to_binary(NameVsn)}
        )
    ),
    ?assert(plugin_is_running(NameVsn)),
    ?assertMatch(
        #{<<"running_status">> := [#{<<"status">> := <<"running">>}]},
        describe_plugin(NameVsn)
    ),
    ?assertEqual([#{name_vsn => NameVsn, enable => true}], emqx_plugins:configured()).

%% Every route and method which carries the `:name' binding must validate it.
%% The table below has to stay in sync with `paths/0' and `schema/1' of the
%% module; the 400/404 pair asserted for each entry is what proves that the
%% binding is wired to the validator.
t_name_in_path_validates_every_route(_Config) ->
    Path = fun(Name, Rest) -> emqx_mgmt_api_test_util:api_path(["plugins", Name | Rest]) end,
    Table = [
        {"/plugins/:name", get, fun(Name) ->
            emqx_mgmt_api_test_util:request_api(get, Path(Name, []))
        end},
        {"/plugins/:name", delete, fun(Name) ->
            emqx_mgmt_api_test_util:request_api(delete, Path(Name, []))
        end},
        {"/plugins/:name/:action", put, fun(Name) ->
            emqx_mgmt_api_test_util:request_api(put, Path(Name, ["start"]))
        end},
        {"/plugins/:name/config", get, fun(Name) ->
            emqx_mgmt_api_test_util:request_api(get, Path(Name, ["config"]))
        end},
        {"/plugins/:name/config", put, fun(Name) ->
            emqx_mgmt_api_test_util:request_api_with_body(put, Path(Name, ["config"]), #{})
        end},
        {"/plugins/:name/config/download", get, fun(Name) ->
            emqx_mgmt_api_test_util:request_api(get, Path(Name, ["config", "download"]))
        end},
        {"/plugins/:name/config/upload", post, fun(Name) ->
            emqx_dashboard_api_test_helpers:multipart_formdata_request(
                Path(Name, ["config", "upload"]), [], [
                    {config, "config.json", <<"{}">>}
                ]
            )
        end},
        {"/plugins/:name/schema", get, fun(Name) ->
            emqx_mgmt_api_test_util:request_api(get, Path(Name, ["schema"]))
        end},
        {"/plugins/:name/move", post, fun(Name) ->
            emqx_mgmt_api_test_util:request_api_with_body(
                post, Path(Name, ["move"]), #{<<"position">> => <<"front">>}
            )
        end}
    ],
    %% A route which carries a plugin identifier must bind it as `name', and the
    %% table above covers every method declared for it.
    NotNamed = [
        Route
     || Route <- emqx_mgmt_api_plugins:paths(),
        case [S || S <- string:split(Route, "/", all), S =/= [], hd(S) =:= $:] of
            [] -> false;
            [":name" | _] -> false;
            [_ | _] -> true
        end
    ],
    ?assertEqual([], NotNamed),
    ?assertEqual(
        lists:sort([{Route, Method} || {Route, Method, _Request} <- Table]),
        lists:sort([
            {Route, Method}
         || Route <- emqx_mgmt_api_plugins:paths(),
            string:find(Route, ":name") =/= nomatch,
            {Method, _Spec} <- maps:to_list(emqx_mgmt_api_plugins:schema(Route)),
            lists:member(Method, [get, put, post, delete, patch])
        ])
    ),
    Status = fun
        ({error, {_, Code, _}}) -> Code;
        ({ok, Code, _}) -> Code;
        ({ok, _Body}) -> 200;
        (Other) -> Other
    end,
    lists:foreach(
        fun({_Route, _Method, Request}) ->
            %% The invalid name is refused by the binding validator.
            ?assertEqual(400, Status(Request("-1"))),
            %% With a valid but absent name the very same request reaches the
            %% handler, so the 400 above can not come from the body or method.
            ?assertEqual(404, Status(Request("missing_plugin-1")))
        end,
        Table
    ),
    %% A relative multi component shaped name, the staging directory prefix and
    %% a name over the 256 byte limit are refused by the same binding.
    lists:foreach(
        fun(Name) ->
            Url = emqx_mgmt_api_test_util:api_path(["plugins", Name]),
            ?assertMatch({error, {_, 400, _}}, emqx_mgmt_api_test_util:request_api(get, Url))
        end,
        ["..-1", ".emqx-plugin-staging", "p-" ++ lists:duplicate(255, $a)]
    ).

t_install_validates_file_name(_Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["plugins", "install"]),
    ?assertMatch(
        {ok, 400, _},
        emqx_dashboard_api_test_helpers:multipart_formdata_request(Path, [], [
            {plugin, "../plugin-1.tar.gz", <<"not a package">>}
        ])
    ),
    ?assertEqual([], emqx_plugins_fs:list_name_vsn()).

t_plugins(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    %% Must allow via CLI first.
    ?assertMatch({ok, {{_, 403, _}, _, _}}, install_plugin(PackagePath)),
    ok = allow_package(PackagePath),
    %% Test disallow
    ok = disallow_installation(NameVsn),
    ?assertMatch({ok, {{_, 403, _}, _, _}}, install_plugin(PackagePath)),
    %% Now really allow it.
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    Node = atom_to_binary(node()),
    ?assertMatch(
        #{
            <<"running_status">> := [
                #{<<"node">> := Node, <<"status">> := <<"stopped">>}
            ]
        },
        describe_plugin(NameVsn)
    ),
    {ok, StopRes1} = update_plugin(NameVsn, "start"),
    ?assertEqual([], StopRes1),
    ?assertMatch(
        #{
            <<"running_status">> := [
                #{<<"node">> := Node, <<"status">> := <<"running">>}
            ]
        },
        describe_plugin(NameVsn)
    ),
    {ok, []} = update_plugin(NameVsn, "stop"),
    ?assertMatch(
        #{
            <<"running_status">> := [
                #{<<"node">> := Node, <<"status">> := <<"stopped">>}
            ]
        },
        describe_plugin(NameVsn)
    ),
    {ok, []} = uninstall_plugin(NameVsn),
    %% Should forget that we allowed installation after uninstall
    ?assertMatch({ok, {{_, 403, _}, _, _}}, install_plugin(PackagePath)),
    ok.

-doc """
A plugin in `node.pinned_plugins` is listed with the pinned marker, its config
can be read and changed, and every lifecycle request, start and stop included,
returns 409 `PLUGIN_PINNED`. Cluster calls from peers are skipped.
""".
t_pinned_plugin(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = list_to_binary(filename:basename(PackagePath, ?PACKAGE_SUFFIX)),
    OtherVsn = <<?EMQX_PLUGIN_TEMPLATE_NAME, "-9.9.9">>,
    InstallDir = emqx_plugins_fs:install_dir(),
    ok = filelib:ensure_path(InstallDir),
    ok = erl_tar:extract(PackagePath, [compressed, {cwd, InstallDir}]),
    emqx_config:put([node, pinned_plugins], [NameVsn]),
    on_exit(fun() ->
        _ = emqx_plugins:stop_pinned(NameVsn),
        _ = file:delete(emqx_plugins_fs:config_file_path(NameVsn)),
        emqx_config:put([node, pinned_plugins], []),
        emqx_plugins:put_configured([]),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ok = emqx_plugins:ensure_installed(),
    ok = emqx_plugins:ensure_started(),
    Node = atom_to_binary(node()),
    ?assertMatch(
        #{
            <<"pinned">> := true,
            <<"running_status">> := [
                #{<<"node">> := Node, <<"status">> := <<"running">>, <<"pinned">> := true}
            ]
        },
        describe_plugin(NameVsn)
    ),
    ?assertMatch([#{<<"pinned">> := true}], list_plugins()),
    %% The config is readable and can be changed.
    ConfigPath = emqx_mgmt_api_test_util:api_path(["plugins", NameVsn, "config"]),
    {200, Config0} = emqx_mgmt_api_test_util:simple_request(get, ConfigPath, ""),
    ?assertMatch(#{<<"hostname">> := <<"localhost">>}, Config0),
    %% The read API masks the password, and the update keeps the stored one.
    ?assertMatch(
        #{<<"auth">> := #{<<"password">> := #{<<"string">> := <<"******">>}}}, Config0
    ),
    Config1 = Config0#{<<"port">> => 3308},
    ?assertMatch({204, _}, emqx_mgmt_api_test_util:simple_request(put, ConfigPath, Config1)),
    ?assertEqual({200, Config1}, emqx_mgmt_api_test_util:simple_request(get, ConfigPath, "")),
    Stored1 = emqx_plugins:get_config(NameVsn),
    ?assertMatch(
        #{<<"port">> := 3308, <<"auth">> := #{<<"password">> := #{<<"string">> := _}}}, Stored1
    ),
    ?assert(filelib:is_regular(emqx_plugins_fs:config_file_path(NameVsn))),
    %% A node whose plugin discovery call crashes is still asked to update, so
    %% that a failure on it is reported instead of skipped.
    ok = meck:new(emqx_mgmt_api_plugins_proto_v4, [passthrough]),
    try
        ok = meck:expect(emqx_mgmt_api_plugins_proto_v4, describe_package, fun(_Nodes, _NV) ->
            {[{badrpc, {'EXIT', boom}}], []}
        end),
        ?assertMatch({204, _}, emqx_mgmt_api_test_util:simple_request(put, ConfigPath, Config1)),
        ?assertEqual(
            1,
            meck:num_calls(
                emqx_mgmt_api_plugins_proto_v4, update_plugin_config, [[node()], NameVsn, '_']
            )
        )
    after
        meck:unload(emqx_mgmt_api_plugins_proto_v4)
    end,
    %% The lifecycle operations are refused.
    Refused = [
        {delete, ["plugins", NameVsn], ""},
        {put, ["plugins", NameVsn, "stop"], ""},
        {put, ["plugins", NameVsn, "start"], ""},
        {put, ["plugins", OtherVsn, "stop"], ""},
        {post, ["plugins", NameVsn, "move"], #{<<"position">> => <<"front">>}},
        {post, ["plugins", "cluster_sync"], #{<<"name">> => NameVsn}}
    ],
    lists:foreach(
        fun({Method, Parts, Body}) ->
            Path = emqx_mgmt_api_test_util:api_path(Parts),
            Response = emqx_mgmt_api_test_util:simple_request(Method, Path, Body),
            ct:pal("~p ~p: ~p", [Method, Parts, Response]),
            ?assertMatch({409, #{<<"code">> := <<"PLUGIN_PINNED">>}}, Response)
        end,
        Refused
    ),
    ?assertMatch({_, {{_, 409, _}, _, _}}, install_plugin(PackagePath)),
    %% Calls from peers for the pinned name do not touch the plugin.
    ?assertEqual(ok, emqx_mgmt_api_plugins:ensure_action(OtherVsn, stop, #{})),
    ?assertMatch(
        [#{<<"name_vsn">> := _, <<"enable">> := false}],
        emqx:get_raw_config([plugins, states])
    ),
    ?assertEqual(ok, emqx_mgmt_api_plugins:delete_package(OtherVsn, #{})),
    ?assertEqual([], emqx:get_raw_config([plugins, states])),
    ?assertEqual(ok, emqx_mgmt_api_plugins:sync_plugin_cluster(node(), OtherVsn)),
    ?assertEqual(ok, emqx_mgmt_api_plugins:install_package_v4(OtherVsn, <<"not a package">>)),
    %% The config file is per plugin name, so an update for another version of
    %% the pinned name must not change the pinned config.
    ?assertEqual(
        ok,
        emqx_mgmt_api_plugins:do_update_plugin_config_v4(OtherVsn, #{<<"hostname">> => <<"x">>})
    ),
    ?assertEqual(Stored1, emqx_plugins:get_config(NameVsn)),
    ?assert(plugin_is_running(NameVsn)),
    ok.

-doc """
`GET /plugins` tolerates unreachable nodes and remote crashes in the
cluster-wide plugin listing RPC instead of crashing with badmatch.
""".
t_list_plugins_rpc_failure(_Config) ->
    ok = meck:new(emqx_mgmt_api_plugins_proto_v4, [passthrough]),
    try
        meck:expect(
            emqx_mgmt_api_plugins_proto_v4,
            get_plugins,
            fun(_Nodes) ->
                {[{node(), []}, {badrpc, {'EXIT', boom}}], ['badnode@nohost']}
            end
        ),
        ?assertEqual([], list_plugins())
    after
        meck:unload(emqx_mgmt_api_plugins_proto_v4)
    end.

t_install_plugin_sha256_match(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    {ok, Bin} = file:read_file(PackagePath),
    Sha = binary_to_list(binary:encode_hex(crypto:hash(sha256, Bin), lowercase)),
    ok = allow_installation(NameVsn, Sha),
    ok = install_plugin(PackagePath),
    ?assertMatch(#{<<"name">> := <<"my_emqx_plugin">>}, describe_plugin(NameVsn)),
    {ok, []} = uninstall_plugin(NameVsn),
    ok.

t_install_plugin_sha256_mismatch(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    %% Bind a hash that intentionally doesn't match the file bytes.
    BogusSha = string:copies("a", 64),
    ok = allow_installation(NameVsn, BogusSha),
    ?assertMatch({ok, {{_, 403, _}, _, _}}, install_plugin(PackagePath)),
    %% Clean up the leftover allow entry so other cases aren't affected.
    ok = disallow_installation(NameVsn),
    ok.

%% Unbound `plugins allow' is refused under hardened and the upload stays
%% forbidden; under legacy the unbound grant keeps working.
t_install_plugin_unbound_grant_by_profile(Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() -> _ = disallow_installation(NameVsn) end),
    ok = allow_installation(NameVsn),
    case ?config(security_profile, Config) of
        legacy ->
            ?assert(emqx_plugins:is_allowed_installation(NameVsn)),
            ok = install_plugin(PackagePath),
            {ok, []} = uninstall_plugin(NameVsn);
        hardened ->
            ?assertNot(emqx_plugins:is_allowed_installation(NameVsn)),
            {ok, {{_, 403, _}, _, Body}} = install_plugin(PackagePath),
            #{<<"message">> := Msg} = emqx_utils_json:decode(Body),
            ?assertNotEqual(nomatch, binary:match(Msg, <<"plugins allow">>))
    end,
    ok.

%% An unbound grant issued under legacy is not honoured by the upload path
%% once the profile requires the binding.
t_install_plugin_preexisting_unbound_grant_hardened(Config) ->
    case ?config(security_profile, Config) of
        legacy ->
            ok;
        hardened ->
            PackagePath = get_demo_plugin_package(),
            NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
            ok = emqx_plugins:ensure_uninstalled(NameVsn),
            ok = emqx_plugins:delete_package(NameVsn),
            on_exit(fun() -> _ = disallow_installation(NameVsn) end),
            ok = emqx_common_test_helpers:set_security_profile(legacy),
            ok = allow_installation(NameVsn),
            ok = emqx_common_test_helpers:set_security_profile(hardened),
            ?assert(emqx_plugins:is_allowed_installation(NameVsn)),
            {ok, {{_, 403, _}, _, Body}} = install_plugin(PackagePath),
            #{<<"message">> := Msg} = emqx_utils_json:decode(Body),
            ?assertNotEqual(nomatch, binary:match(Msg, <<"sha256">>)),
            ?assertMatch({error, _}, emqx_plugins:describe(NameVsn))
    end,
    ok.

t_install_plugin_with_invalid_schema_returns_bad_plugin_info(Config) ->
    PackagePath = make_test_plugin_package(
        Config,
        <<"not an avro schema">>,
        <<"foo = \"bar\"\n">>
    ),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    on_exit(fun() ->
        _ = disallow_installation(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ok = allow_package(PackagePath),
    {ok, {{"HTTP/1.1", 400, "Bad Request"}, _, Body}} = install_plugin(PackagePath),
    #{<<"code">> := <<"BAD_PLUGIN_INFO">>, <<"message">> := Message} =
        emqx_utils_json:decode(Body),
    ?assertNotEqual(nomatch, binary:match(Message, <<"invalid_plugin_config_schema">>)),
    ?assertNotEqual(nomatch, binary:match(Message, <<"Rebuild or reinstall">>)).

t_install_plugin_with_bad_app_file_returns_consistent_error(Config) ->
    PackagePath = make_test_plugin_package(
        Config,
        test_plugin_schema(),
        <<"foo = \"bar\"\n">>,
        <<"not an Erlang application resource file">>
    ),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    on_exit(fun() ->
        _ = disallow_installation(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ok = allow_package(PackagePath),
    {ok, {{"HTTP/1.1", 400, "Bad Request"}, _, Body}} = install_plugin(PackagePath),
    ?assertEqual(
        #{
            <<"code">> => <<"BAD_PLUGIN_INFO">>,
            <<"message">> =>
                iolist_to_binary([
                    "node ",
                    atom_to_binary(node()),
                    ": bad_plugin_app_file: Plugin package metadata is invalid or unreadable. ",
                    "Rebuild or reinstall a corrected plugin package and retry."
                ])
        },
        emqx_utils_json:decode(Body)
    ).

t_start_preflight_package_error_returns_400(Config) ->
    NameVsn = install_test_plugin(Config),
    [SchemaPath] = filelib:wildcard(
        filename:join([
            emqx_plugins_fs:plugin_dir(NameVsn),
            "*",
            "priv",
            "config_schema.avsc"
        ])
    ),
    ok = file:write_file(SchemaPath, <<"not an avro schema">>),
    {400, Response} = request_plugin_action(NameVsn, "start"),
    ?assertEqual(<<"PARAM_ERROR">>, maps:get(<<"code">>, Response)),
    ?assertNotEqual(
        nomatch,
        binary:match(maps:get(<<"message">>, Response), <<"invalid_plugin_config_schema:">>)
    ).

t_uninstall_conflicting_version_keeps_old_running(Config) ->
    OldPackagePath = make_test_plugin_package(
        Config,
        "1.0.0",
        "invalid_plugin_v1",
        "0.1.0",
        test_plugin_schema(),
        <<"foo = \"old\"\n">>
    ),
    NewPackagePath = make_test_plugin_package(
        Config,
        "2.0.0",
        "invalid_plugin_v2",
        "0.2.0",
        test_plugin_schema(),
        <<"foo = \"new\"\n">>
    ),
    OldNameVsn = filename:basename(OldPackagePath, ?PACKAGE_SUFFIX),
    NewNameVsn = filename:basename(NewPackagePath, ?PACKAGE_SUFFIX),
    on_exit(fun() ->
        lists:foreach(
            fun(NameVsn) ->
                _ = emqx_plugins:ensure_stopped(NameVsn),
                _ = emqx_plugins:ensure_disabled(NameVsn),
                _ = emqx_plugins:ensure_uninstalled(NameVsn),
                _ = emqx_plugins:delete_package(NameVsn)
            end,
            [OldNameVsn, NewNameVsn]
        )
    end),
    ok = allow_package(OldPackagePath),
    ok = allow_package(NewPackagePath),
    ok = install_plugin(OldPackagePath),
    ok = install_plugin(NewPackagePath),
    {ok, []} = update_plugin(OldNameVsn, "start"),
    ?assertMatch(
        #{
            <<"running_status">> := [
                #{<<"status">> := <<"running">>}
            ]
        },
        describe_plugin(OldNameVsn)
    ),
    {400, ConflictResponse} = request_plugin_action(NewNameVsn, "start"),
    ?assertEqual(<<"PARAM_ERROR">>, maps:get(<<"code">>, ConflictResponse)),
    ?assertNotEqual(
        nomatch,
        binary:match(
            maps:get(<<"message">>, ConflictResponse),
            <<"conflicting_plugin_version_running:">>
        )
    ),
    {ok, []} = uninstall_plugin(NewNameVsn),
    ?assertMatch(
        #{
            <<"running_status">> := [
                #{<<"status">> := <<"running">>}
            ]
        },
        describe_plugin(OldNameVsn)
    ).

t_update_config(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    OldConfig = emqx_plugins:get_config(NameVsn),
    %% Check config update when plugin is not started
    ?assertMatch(
        {ok, 400, _},
        update_plugin_config(NameVsn, OldConfig#{<<"hostname">> => <<"bad.host">>})
    ),
    ?assertMatch(
        {ok, 204, _},
        update_plugin_config(NameVsn, OldConfig#{<<"hostname">> => <<"localhost">>})
    ),
    %% Check config update when plugin is started
    {ok, _} = update_plugin(NameVsn, "start"),
    ?assertMatch(
        {ok, 400, _},
        update_plugin_config(NameVsn, OldConfig#{<<"hostname">> => <<"bad.host">>})
    ),
    ?assertMatch(
        {ok, 204, _},
        update_plugin_config(NameVsn, OldConfig#{<<"hostname">> => <<"localhost">>})
    ),
    {ok, []} = update_plugin(NameVsn, "stop"),
    %% Check config update when plugin is stopped
    ?assertMatch(
        {ok, 400, _},
        update_plugin_config(NameVsn, OldConfig#{<<"hostname">> => <<"bad.host">>})
    ),
    ?assertMatch(
        {ok, 204, _},
        update_plugin_config(NameVsn, OldConfig#{<<"hostname">> => <<"localhost">>})
    ),
    %% Clean up
    {ok, []} = uninstall_plugin(NameVsn).

t_update_config_with_invalid_type_returns_readable_error(Config0) ->
    PackagePath = make_test_plugin_package(
        Config0,
        test_plugin_schema(),
        <<"foo = \"bar\"\n">>
    ),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_disabled(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    PluginConfig = emqx_plugins:get_config(NameVsn),
    {ok, 400, Body} = update_plugin_config(NameVsn, PluginConfig#{<<"foo">> => 42}),
    ?assertEqual(
        #{
            <<"code">> => <<"BAD_CONFIG">>,
            <<"message">> =>
                <<"invalid_type: Invalid type for field 'foo': expected string, got integer">>
        },
        emqx_utils_json:decode(Body)
    ).

t_update_config_with_invalid_root_type_returns_readable_error(Config) ->
    NameVsn = install_test_plugin(Config),
    {ok, 400, Body} = update_plugin_config(NameVsn, 42),
    ?assertEqual(
        #{
            <<"code">> => <<"BAD_CONFIG">>,
            <<"message">> =>
                <<"invalid_type: Invalid type for field '$': expected invalid_plugin, got integer">>
        },
        emqx_utils_json:decode(Body)
    ).

t_upload_download_config(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    DownloadPath = emqx_mgmt_api_test_util:api_path(["plugins", NameVsn, "config", "download"]),
    ?assertMatch(
        {ok, _},
        emqx_mgmt_api_test_util:request_api(get, DownloadPath)
    ),
    OldConfig = emqx_plugins:get_config(NameVsn),
    JSONData = emqx_utils_json:encode(OldConfig),
    UploadPath = emqx_mgmt_api_test_util:api_path(["plugins", NameVsn, "config", "upload"]),
    ?assertMatch(
        {ok, 204, _},
        emqx_dashboard_api_test_helpers:multipart_formdata_request(UploadPath, [], [
            {config, "config.json", JSONData}
        ])
    ),
    %% Clean up
    {ok, []} = uninstall_plugin(NameVsn).

-doc """
The config read API masks credentials, the config update API keeps the stored values for
masked fields, and the download API returns the stored config. The test plugin has no code,
so the masking does not depend on plugin code.
""".
t_config_redaction(Config) ->
    %% A plain password, a string union credential, a header list, and a union
    %% whose record holds a password.
    Schema =
        ~"""
    {"type": "record", "name": "redact_plugin", "fields": [
        {"name": "foo", "type": "string"},
        {"name": "password", "type": "string"},
        {"name": "token", "type": ["null", "string"]},
        {"name": "headers", "type": {"type": "array", "items": {
            "type": "record", "name": "NameValue", "fields": [
                {"name": "name", "type": "string"},
                {"name": "value", "type": "string"}
            ]
        }}},
        {"name": "auth", "type": ["null", {
            "type": "record", "name": "Auth", "fields": [
                {"name": "user", "type": "string"},
                {"name": "password", "type": "string"}
            ]
        }]}
    ]}
    """,
    %% The plugin name is not used by other cases: the broker keeps the local
    %% config of a plugin by its name, also after the plugin is uninstalled.
    PackagePath = make_test_plugin_package(
        Config,
        "redact_plugin",
        "1.0.0",
        "redact_plugin",
        "0.1.0",
        Schema,
        ~"""
        foo = "bar"
        password = "secret"
        token {string = "token-secret"}
        headers = [
            {name = "Authorization", value = "Bearer token"},
            {name = "X-Label", value = "visible"}
        ]
        auth {Auth {user = "u", password = "auth-secret"}}
        """,
        <<"{application, redact_plugin, [{vsn, \"0.1.0\"}]}.\n">>
    ),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_disabled(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = file:delete(emqx_plugins_fs:config_file_path(NameVsn))
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    %% The read API masks every credential and keeps other values.
    ConfigPath = emqx_mgmt_api_test_util:api_path(["plugins", NameVsn, "config"]),
    {ok, ReadBody} = emqx_mgmt_api_test_util:request_api(get, ConfigPath),
    Redacted = emqx_utils_json:decode(ReadBody),
    ?assertEqual(
        #{
            <<"foo">> => <<"bar">>,
            <<"password">> => <<"******">>,
            <<"token">> => #{<<"string">> => <<"******">>},
            <<"headers">> => [
                #{<<"name">> => <<"Authorization">>, <<"value">> => <<"******">>},
                #{<<"name">> => <<"X-Label">>, <<"value">> => <<"visible">>}
            ],
            <<"auth">> => #{
                <<"Auth">> => #{<<"user">> => <<"u">>, <<"password">> => <<"******">>}
            }
        },
        Redacted
    ),
    %% The update with masked values keeps the stored credentials.
    ?assertMatch({ok, 204, _}, update_plugin_config(NameVsn, Redacted#{<<"foo">> => <<"baz">>})),
    Stored = #{
        <<"foo">> => <<"baz">>,
        <<"password">> => <<"secret">>,
        <<"token">> => #{<<"string">> => <<"token-secret">>},
        <<"headers">> => [
            #{<<"name">> => <<"Authorization">>, <<"value">> => <<"Bearer token">>},
            #{<<"name">> => <<"X-Label">>, <<"value">> => <<"visible">>}
        ],
        <<"auth">> => #{
            <<"Auth">> => #{<<"user">> => <<"u">>, <<"password">> => <<"auth-secret">>}
        }
    },
    ?assertEqual(Stored, emqx_plugins:get_config(NameVsn)),
    %% The download returns the stored config with the credentials.
    DownloadPath = emqx_mgmt_api_test_util:api_path(["plugins", NameVsn, "config", "download"]),
    {ok, DownloadBody} = emqx_mgmt_api_test_util:request_api(get, DownloadPath),
    ?assertEqual(Stored, emqx_utils_json:decode(DownloadBody)).

-doc """
A JSON body on the config upload endpoint returns 400 BAD_FORM_DATA, not 500.
""".
t_upload_config_json_body_returns_400(Config) ->
    NameVsn = install_test_plugin(Config),
    OldConfig = emqx_plugins:get_config(NameVsn),
    assert_bad_config_form_data(
        emqx_mgmt_api_test_util:request_api_with_body(post, config_upload_path(NameVsn), #{})
    ),
    ?assertEqual(OldConfig, emqx_plugins:get_config(NameVsn)).

-doc """
A `config` part without a filename returns 400 BAD_FORM_DATA, not 500.
""".
t_upload_config_without_filename_returns_400(Config) ->
    NameVsn = install_test_plugin(Config),
    OldConfig = emqx_plugins:get_config(NameVsn),
    assert_bad_config_form_data(
        emqx_dashboard_api_test_helpers:multipart_formdata_request(
            config_upload_path(NameVsn),
            [{config, emqx_utils_json:encode(#{<<"foo">> => <<"baz">>})}],
            []
        )
    ),
    ?assertEqual(OldConfig, emqx_plugins:get_config(NameVsn)).

-doc """
Two `config` file parts with different filenames return 400 BAD_FORM_DATA, not 500.
""".
t_upload_config_multiple_files_returns_400(Config) ->
    NameVsn = install_test_plugin(Config),
    OldConfig = emqx_plugins:get_config(NameVsn),
    assert_bad_config_form_data(
        emqx_dashboard_api_test_helpers:multipart_formdata_request(
            config_upload_path(NameVsn), [], [
                {config, "a.json", emqx_utils_json:encode(#{<<"foo">> => <<"a">>})},
                {config, "b.json", emqx_utils_json:encode(#{<<"foo">> => <<"b">>})}
            ]
        )
    ),
    ?assertEqual(OldConfig, emqx_plugins:get_config(NameVsn)).

-doc """
A malformed config upload for an absent plugin returns 400: the body is checked first.
""".
t_upload_config_malformed_for_absent_plugin_returns_400(_Config) ->
    assert_bad_config_form_data(
        emqx_mgmt_api_test_util:request_api_with_body(
            post, config_upload_path("missing_plugin-1"), #{}
        )
    ).

-doc """
A well-formed config upload for an absent plugin returns 404.
""".
t_upload_config_absent_plugin_returns_404(_Config) ->
    ?assertMatch(
        {ok, 404, _},
        emqx_dashboard_api_test_helpers:multipart_formdata_request(
            config_upload_path("missing_plugin-1"), [], [{config, "config.json", <<"{}">>}]
        )
    ).

-doc """
A well-formed config upload for an installed plugin returns 204 and stores the config.
""".
t_upload_config_stores_config(Config) ->
    NameVsn = install_test_plugin(Config),
    ?assertMatch(
        {ok, 204, _},
        emqx_dashboard_api_test_helpers:multipart_formdata_request(
            config_upload_path(NameVsn), [], [
                {config, "config.json", emqx_utils_json:encode(#{<<"foo">> => <<"baz">>})}
            ]
        )
    ),
    ?assertEqual(#{<<"foo">> => <<"baz">>}, emqx_plugins:get_config(NameVsn)).

-doc """
Two `plugin` file parts with different filenames return 400 BAD_FORM_DATA, not 500.
""".
t_install_multiple_files_returns_400(_Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["plugins", "install"]),
    {ok, 400, Body} = emqx_dashboard_api_test_helpers:multipart_formdata_request(Path, [], [
        {plugin, "a-1.tar.gz", <<"not a package">>},
        {plugin, "b-1.tar.gz", <<"not a package">>}
    ]),
    ?assertEqual(
        #{
            <<"code">> => <<"BAD_FORM_DATA">>,
            <<"message">> =>
                <<"form-data should be `plugin=@packagename-vsn.tar.gz;type=application/x-gzip`">>
        },
        emqx_utils_json:decode(iolist_to_binary(Body))
    ),
    ?assertEqual([], emqx_plugins_fs:list_name_vsn()).

t_health_status(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    OldConfig = emqx_plugins:get_config(NameVsn),
    Node = atom_to_binary(node()),
    %% No health status for stopped plugin
    ?assertNotMatch(
        #{
            <<"running_status">> := [
                #{<<"node">> := Node, <<"health_status">> := _}
            ]
        },
        describe_plugin(NameVsn)
    ),
    %% Check health status when plugin is started
    {ok, _} = update_plugin(NameVsn, "start"),
    ?assertMatch(
        #{
            <<"running_status">> := [
                #{<<"node">> := Node, <<"health_status">> := #{<<"status">> := <<"ok">>}}
            ]
        },
        describe_plugin(NameVsn)
    ),
    %% Check health status in /plugins
    ?assertMatch(
        [
            #{
                <<"running_status">> := [
                    #{<<"node">> := Node, <<"health_status">> := #{<<"status">> := <<"ok">>}}
                ]
            }
        ],
        list_plugins()
    ),
    %% Change config to make plugin unhealthy. Unhealthines for ports other than
    %% 3306 is baked in the plugin.
    ?assertMatch(
        {ok, 204, _},
        update_plugin_config(NameVsn, OldConfig#{<<"port">> => 3307})
    ),
    ?assertMatch(
        #{
            <<"running_status">> := [
                #{<<"node">> := Node, <<"health_status">> := #{<<"status">> := <<"error">>}}
            ]
        },
        describe_plugin(NameVsn)
    ),
    {ok, []} = update_plugin(NameVsn, "stop"),
    %% Check health status when plugin is stopped
    ?assertNotMatch(
        #{
            <<"running_status">> := [
                #{<<"node">> := Node, <<"health_status">> := _}
            ]
        },
        describe_plugin(NameVsn)
    ),
    %% Clean up
    {ok, []} = uninstall_plugin(NameVsn).

%% A plugin package whose tarball is present but which has never been unpacked
%% (copied by hand, or left behind by an install that was refused) is not an
%% installation.  Uploading it must not short-circuit to ALREADY_INSTALLED
%% before the allow gate: without a grant the upload is rejected with the
%% actionable 403, and with a grant it installs.
t_install_orphan_package_requires_allow(Config) ->
    PackagePath = make_test_plugin_package(Config, test_plugin_schema(), <<"foo = \"bar\"\n">>),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    %% Simulate the orphan tarball: bytes present, nothing unpacked.
    {ok, Bin} = file:read_file(PackagePath),
    ok = emqx_plugins:write_package(NameVsn, Bin),
    ?assertEqual(absent, emqx_plugins:install_state(NameVsn)),
    ?assertMatch({true, [_]}, emqx_plugins:is_package_present(NameVsn)),
    %% Not allowed yet: the upload must ask for `plugins allow', not claim
    %% that the package is already installed.
    {ok, {{_, 403, _}, _, Body}} = install_plugin(PackagePath),
    #{<<"code">> := <<"FORBIDDEN">>, <<"message">> := Msg} = emqx_utils_json:decode(Body),
    ?assertNotEqual(nomatch, binary:match(Msg, <<"plugins allow">>)),
    %% The rejected upload left no installation behind, and did not consume
    %% the orphan tarball.
    ?assertEqual(absent, emqx_plugins:install_state(NameVsn)),
    ?assertMatch({true, [_]}, emqx_plugins:is_package_present(NameVsn)),
    %% Once allowed, the very same upload installs the package.
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    ?assertMatch(#{<<"name">> := <<"invalid_plugin">>}, describe_plugin(NameVsn)),
    {ok, []} = uninstall_plugin(NameVsn),
    ok.

%% A complete installation is still an installation: the package which is
%% installed may be uploaded again (the retry of a cluster installation which
%% did not finish on some node) and the installed files are kept, while another
%% package is refused with ALREADY_INSTALLED.
t_install_over_complete_install_dir(Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    %% the applications declared by the package have all been unpacked
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    AppFiles = emqx_plugins_test_helpers:plugin_app_files(NameVsn),
    ?assertMatch([_ | _], AppFiles),
    %% the same package again: accepted, and the installation is left alone
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    emqx_plugins_test_helpers:assert_files_exist(AppFiles),
    %% another package for the same name-vsn: refused
    OtherPackagePath = create_modified_package(Config, PackagePath),
    ok = allow_package(OtherPackagePath),
    {ok, {{_, 400, _}, _, Body}} = install_plugin(OtherPackagePath),
    #{
        <<"code">> := <<"ALREADY_INSTALLED">>,
        <<"message">> := Message
    } = emqx_utils_json:decode(Body),
    %% the caller is told how to replace the installation which is in the way
    ?assertNotEqual(nomatch, binary:match(Message, <<"uninstall">>)),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    emqx_plugins_test_helpers:assert_files_exist(AppFiles),
    {ok, []} = uninstall_plugin(NameVsn),
    ok.

%% An unpack can stop right after `release.json' has been written, so the
%% directory holds a readable manifest without the applications it declares.
%% That is not an installation: the upload must go through the allow gate and
%% unpack the package instead of replying ALREADY_INSTALLED.
t_install_over_manifest_only_install_dir(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    %% keep `release.json' only, as if the unpack had been interrupted there
    ok = erl_tar:extract(PackagePath, [compressed, {cwd, emqx_plugins_fs:install_dir()}]),
    ok = emqx_plugins_test_helpers:delete_plugin_app_dirs(NameVsn),
    ?assertMatch({ok, _}, emqx_plugins:describe(NameVsn, #{})),
    ?assertEqual([], emqx_plugins_test_helpers:plugin_app_files(NameVsn)),
    %% Not allowed yet: the upload must ask for `plugins allow', not claim
    %% that the package is already installed.
    {ok, {{_, 403, _}, _, Body}} = install_plugin(PackagePath),
    #{<<"code">> := <<"FORBIDDEN">>, <<"message">> := Msg} = emqx_utils_json:decode(Body),
    ?assertNotEqual(nomatch, binary:match(Msg, <<"plugins allow">>)),
    %% Once allowed, the very same upload unpacks the package.
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ?assertMatch(#{<<"name">> := <<"my_emqx_plugin">>}, describe_plugin(NameVsn)),
    ?assertMatch([_ | _], emqx_plugins_test_helpers:plugin_app_files(NameVsn)),
    {ok, []} = uninstall_plugin(NameVsn),
    ok.

%% The configuration stored for the plugin on this node is validated while the
%% newly published tree can still be rolled back: a configuration which the
%% package can not read is refused, and the package which was installed is put
%% back.
t_install_refuses_a_package_the_stored_config_cannot_follow(Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ConfigFile = emqx_plugins_fs:config_file_path(NameVsn),
    _ = file:delete(ConfigFile),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = file:delete(ConfigFile),
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    TarFile = emqx_plugins_fs:tar_file_path(NameVsn),
    {ok, InstalledPackage} = file:read_file(TarFile),

    %% the configuration can not be read by the package, and the installation
    %% holds the leftovers of an interrupted unpack, so the upload replaces it
    ok = file:write_file(ConfigFile, <<"foo = {{{">>),
    ok = emqx_plugins_test_helpers:delete_plugin_app_dirs(NameVsn),
    ?assertEqual(incomplete, emqx_plugins:install_state(NameVsn)),
    OtherPackagePath = create_modified_package(Config, PackagePath),
    ok = allow_package(OtherPackagePath),
    {ok, {{"HTTP/1.1", 400, _}, _, Body}} = install_plugin(OtherPackagePath),
    #{
        <<"code">> := <<"BAD_PLUGIN_INFO">>,
        <<"message">> := Message
    } = emqx_utils_json:decode(Body),
    ?assertNotEqual(nomatch, binary:match(Message, <<"invalid_plugin_config">>)),
    %% the message names the file which has to be fixed, and does not suggest the
    %% uninstall which keeps that file
    ?assertNotEqual(nomatch, binary:match(Message, <<"config.hocon">>)),
    ?assertEqual(nomatch, binary:match(Message, <<"uninstall">>)),
    %% the uploaded package left nothing behind, and the previous one is back
    ?assertEqual({ok, InstalledPackage}, file:read_file(TarFile)),
    ?assertEqual(absent, emqx_plugins:install_state(NameVsn)),
    ?assertEqual([], emqx_plugins_test_helpers:staging_attempts(NameVsn)),
    ok.

%% A failure after the package was published keeps the package which was
%% uploaded: the files on disk come from it, so the node reports the
%% installation as not ready instead of reporting the package as invalid, and
%% the next attempt repeats the failing step without unpacking again.
t_install_keeps_the_written_package_when_the_installation_cannot_finish(Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    _ = file:delete(emqx_plugins_fs:config_file_path(NameVsn)),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    ok = emqx_plugins_test_helpers:delete_plugin_app_dirs(NameVsn),
    ?assertEqual(incomplete, emqx_plugins:install_state(NameVsn)),

    OtherPackagePath = create_modified_package(Config, PackagePath),
    {ok, OtherPackage} = file:read_file(OtherPackagePath),
    ok = allow_package(OtherPackagePath),
    ok = meck:new(emqx_plugins_local_config, [passthrough]),
    try
        %% the configuration which follows the publication fails
        ok = meck:expect(emqx_plugins_local_config, copy_default, fun(_NameVsn) ->
            {error, eacces}
        end),
        {ok, {{"HTTP/1.1", 500, _}, _, Body}} = install_plugin(OtherPackagePath),
        #{
            <<"code">> := <<"INTERNAL_ERROR">>,
            <<"message">> := Message
        } = emqx_utils_json:decode(Body),
        ?assertNotEqual(nomatch, binary:match(Message, <<"plugin_installed_but_not_ready">>)),
        ?assertNotEqual(nomatch, binary:match(Message, <<"uninstall">>))
    after
        ok = meck:unload(emqx_plugins_local_config)
    end,
    %% the uploaded package stays, and the files on disk are the ones it holds
    TarFile = emqx_plugins_fs:tar_file_path(NameVsn),
    ?assertEqual({ok, OtherPackage}, file:read_file(TarFile)),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    ?assert(
        filelib:is_regular(
            filename:join([emqx_plugins_fs:plugin_dir(NameVsn), "REVIEW_EXTRA.md"])
        )
    ),
    %% with the cause fixed, uploading the same package finishes the
    %% installation instead of reporting it as already installed
    ok = install_plugin(OtherPackagePath),
    ?assertMatch(#{<<"name">> := <<"my_emqx_plugin">>}, describe_plugin(NameVsn)),
    ok.

%% A package file which can not be written is a storage failure of the node, not
%% a package the caller has to fix, so the upload can be retried.
t_install_write_failure_is_a_server_error(Config) ->
    PackagePath = make_test_plugin_package(Config, test_plugin_schema(), <<"foo = \"bar\"\n">>),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = meck:new(emqx_plugins_fs, [passthrough]),
    try
        ok = meck:expect(emqx_plugins_fs, write_tar, fun(_NameVsn, _Content, _Backup) ->
            {error, #{
                msg => "failed_to_write_plugin_package",
                path => "/nonexistent/emqx_plugin-1.0.0.tar.gz",
                reason => enospc
            }}
        end),
        {ok, {{"HTTP/1.1", 500, _}, _, Body}} = install_plugin(PackagePath),
        #{<<"code">> := <<"INTERNAL_ERROR">>} = emqx_utils_json:decode(Body)
    after
        ok = meck:unload(emqx_plugins_fs)
    end,
    ?assertNot(filelib:is_dir(emqx_plugins_fs:plugin_dir(NameVsn))),
    ok.

%% The files of a plugin whose applications are running must not be replaced by
%% an upload, even when its metadata has become unreadable: the upload is
%% refused and the running plugin is left untouched.
t_install_running_plugin_broken_metadata(Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        %% restore the metadata, otherwise the plugin can not be stopped
        _ = emqx_plugins_test_helpers:restore_info_file_from_package(PackagePath, NameVsn),
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ok = emqx_plugins:ensure_started(NameVsn),
    ?assert(plugin_is_running(NameVsn)),
    AppFiles = emqx_plugins_test_helpers:plugin_app_files(NameVsn),
    ?assertMatch([_ | _], AppFiles),
    %% the metadata of the running plugin becomes unreadable
    ok = file:write_file(emqx_plugins_fs:info_file_path(NameVsn), <<"not json">>),
    ?assertMatch({error, _}, emqx_plugins:describe(NameVsn, #{})),
    %% the package that is installed now
    TarFile = emqx_plugins_fs:tar_file_path(NameVsn),
    {ok, InstalledPackage} = file:read_file(TarFile),
    {ok, InstalledChecksum} = file:read_file(TarFile ++ ".md5sum"),
    %% an upload which is refused must not destroy it: it may be the only
    %% local copy the broken installation can be repaired from
    RefusedPackage = create_modified_package(Config, PackagePath),
    ok = allow_package(RefusedPackage),
    {ok, {{_, 400, _}, _, Body}} = install_plugin(RefusedPackage),
    #{<<"code">> := <<"BAD_PLUGIN_INFO">>, <<"message">> := Msg} = emqx_utils_json:decode(Body),
    ?assertNotEqual(nomatch, binary:match(Msg, <<"plugin_is_in_use">>)),
    %% the message tells the user how to get out of the situation
    ?assertNotEqual(nomatch, binary:match(Msg, <<"emqx ctl plugins stop">>)),
    ?assertEqual({ok, InstalledPackage}, file:read_file(TarFile)),
    ?assertEqual({ok, InstalledChecksum}, file:read_file(TarFile ++ ".md5sum")),
    %% the running plugin is still running, from the same files
    ?assert(plugin_is_running(NameVsn)),
    emqx_plugins_test_helpers:assert_files_exist(AppFiles),
    %% the plugin can be stopped even though its metadata is unreadable, and
    %% the upload then replaces the broken installation
    ok = emqx_plugins:ensure_stopped(NameVsn),
    ?assertNot(plugin_is_running(NameVsn)),
    %% the grant of the refused upload bound that package, so this one takes
    %% its own
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    ok.

-doc """
An upload of another version of a loaded plugin is refused with a message that
names the loaded version. After that version is uninstalled, the upload
succeeds and the new version starts.
""".
t_install_other_version_of_loaded_plugin(Config) ->
    V1 = "invalid_plugin-1.0.0",
    V2 = "invalid_plugin-2.0.0",
    on_exit(fun() -> cleanup_test_plugins([V1, V2], [invalid_plugin]) end),
    Schema = test_plugin_schema(),
    DefaultConfig = <<"""
    foo = "bar"
    """>>,
    V1Path = make_test_plugin_package(
        Config, "1.0.0", "invalid_plugin", "1.0.0", Schema, DefaultConfig
    ),
    V2Path = make_test_plugin_package(
        Config, "2.0.0", "invalid_plugin", "2.0.0", Schema, DefaultConfig
    ),
    ok = allow_package(V1Path),
    ok = install_plugin(V1Path),
    {ok, _} = update_plugin(V1, "start"),
    ok = allow_package(V2Path),
    {ok, {{_, 400, _}, _, Body}} = install_plugin(V2Path),
    #{<<"code">> := <<"BAD_PLUGIN_INFO">>, <<"message">> := Msg} = emqx_utils_json:decode(Body),
    ?assertNotEqual(
        nomatch,
        binary:match(
            Msg,
            <<
                "plugin_app_loaded_outside_package: Plugin invalid_plugin-1.0.0 is loaded. "
                "Uninstall it or restart the node, then retry."
            >>
        ),
        Msg
    ),
    {ok, _} = update_plugin(V1, "stop"),
    {ok, _} = uninstall_plugin(V1),
    ok = allow_package(V2Path),
    ok = install_plugin(V2Path),
    {ok, _} = update_plugin(V2, "start"),
    ?assertMatch(
        #{<<"running_status">> := [#{<<"status">> := <<"running">>}]},
        describe_plugin(V2)
    ).

-doc """
An upload of a plugin that bundles an application loaded from a different
plugin, with a different `.app` file, is refused with a message that explains
when such an application can be shared.
""".
t_install_plugin_bundling_app_of_other_plugin(Config) ->
    Loaded = "invalid_plugin-1.0.0",
    Other = "other_plugin-1.0.0",
    on_exit(fun() -> cleanup_test_plugins([Loaded, Other], [invalid_plugin]) end),
    Schema = test_plugin_schema(),
    DefaultConfig = <<"""
    foo = "bar"
    """>>,
    LoadedPath = make_test_plugin_package(
        Config, "1.0.0", "invalid_plugin", "1.0.0", Schema, DefaultConfig
    ),
    OtherAppFile = <<"""
    {application, invalid_plugin, [{vsn, "1.0.0"}, {description, "other"}]}.
    """>>,
    OtherPath = make_test_plugin_package(
        Config,
        "other_plugin",
        "1.0.0",
        "invalid_plugin",
        "1.0.0",
        Schema,
        DefaultConfig,
        OtherAppFile
    ),
    ok = allow_package(LoadedPath),
    ok = install_plugin(LoadedPath),
    {ok, _} = update_plugin(Loaded, "start"),
    ok = allow_package(OtherPath),
    {ok, {{_, 400, _}, _, Body}} = install_plugin(OtherPath),
    #{<<"code">> := <<"BAD_PLUGIN_INFO">>, <<"message">> := Msg} = emqx_utils_json:decode(Body),
    ?assertNotEqual(
        nomatch,
        binary:match(
            Msg,
            <<
                "plugin_app_loaded_outside_package: Plugin application invalid_plugin is already "
                "loaded outside this plugin package. A package can bundle an application that "
                "another plugin has loaded only when the two .app files are identical."
            >>
        ),
        Msg
    ).

%% The package of the installation which is about to be replaced can not be
%% read, so the snapshot a failed attempt would be recovered from can not be
%% taken: the upload has to be refused before it overwrites the package.  The
%% checksum file is a directory here, which can not be read as a file whatever
%% the user the tests run as.
t_install_refuses_unreadable_installed_package(Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    TarFile = emqx_plugins_fs:tar_file_path(NameVsn),
    ChecksumFile = TarFile ++ ".md5sum",
    {ok, InstalledPackage} = file:read_file(TarFile),
    %% keep the manifest only, as if the unpack had stopped there: the state
    %% is then incomplete, so the upload goes through the allow gate and
    %% reaches the node callback which replaces the package
    ok = emqx_plugins_test_helpers:delete_plugin_app_dirs(NameVsn),
    ?assertEqual(incomplete, emqx_plugins:install_state(NameVsn)),
    ok = file:delete(ChecksumFile),
    ok = file:make_dir(ChecksumFile),
    RefusedPackage = create_modified_package(Config, PackagePath),
    ok = allow_package(RefusedPackage),
    {ok, {{_, 400, _}, _, Body}} = install_plugin(RefusedPackage),
    #{<<"code">> := <<"BAD_PLUGIN_INFO">>, <<"message">> := Msg} = emqx_utils_json:decode(Body),
    ?assertNotEqual(nomatch, binary:match(Msg, <<"failed_to_backup_plugin_package">>)),
    %% the message tells the user what to do
    ?assertNotEqual(
        nomatch, binary:match(Msg, <<"permissions of the plugins install directory">>)
    ),
    %% the package which could not be snapshotted is untouched
    ?assertEqual({ok, InstalledPackage}, file:read_file(TarFile)),
    ?assert(filelib:is_dir(ChecksumFile)),
    ok.

%% A node where the installation is complete does not unpack the upload
%% (`ensure_installed_from_tar/2' returns without touching the package), so
%% replacing the package would leave the uploaded bytes next to the files of
%% the previous one.  A cluster install runs the node callback on every node,
%% including the complete ones.
t_install_on_complete_installation_keeps_package(Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    TarFile = emqx_plugins_fs:tar_file_path(NameVsn),
    {ok, InstalledPackage} = file:read_file(TarFile),
    {ok, InstalledChecksum} = file:read_file(TarFile ++ ".md5sum"),
    AppFiles = emqx_plugins_test_helpers:plugin_app_files(NameVsn),
    ?assertMatch([_ | _], AppFiles),
    %% the same name-vsn with different bytes, as an upload which repairs
    %% another node of the cluster carries
    {ok, OtherPackage} = file:read_file(create_modified_package(Config, PackagePath)),
    ?assertNotEqual(InstalledPackage, OtherPackage),
    %% this is what the cluster install runs on this node
    ok = emqx_mgmt_api_plugins:install_package_v4(NameVsn, OtherPackage),
    %% the package still matches the files which are installed
    ?assertEqual({ok, InstalledPackage}, file:read_file(TarFile)),
    ?assertEqual({ok, InstalledChecksum}, file:read_file(TarFile ++ ".md5sum")),
    emqx_plugins_test_helpers:assert_files_exist(AppFiles),
    {ok, []} = uninstall_plugin(NameVsn),
    ok.

%% A package which carries entries of another plugin is refused, and nothing of
%% it is written: an installation may only ever write below its own name-vsn.
t_install_rejects_sibling_entries(Config) ->
    Existing = "invalid_plugin-1.0.0",
    DefaultConfig = <<"foo = \"bar\"\n">>,
    ExistingPackage = make_test_plugin_package(
        Config, "1.0.0", "invalid_plugin", "0.1.0", test_plugin_schema(), DefaultConfig
    ),
    ok = emqx_plugins:ensure_uninstalled(Existing),
    ok = emqx_plugins:delete_package(Existing),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(Existing),
        _ = emqx_plugins:ensure_uninstalled(Existing),
        _ = emqx_plugins:delete_package(Existing),
        _ = disallow_installation(Existing)
    end),
    ok = allow_package(ExistingPackage),
    ok = install_plugin(ExistingPackage),
    ?assertEqual(installed, emqx_plugins:install_state(Existing)),
    ExistingFiles = plugin_dir_files(Existing),

    %% The candidate is a valid package of `invalid_plugin-2.0.0' which
    %% additionally carries entries of the plugin installed above.
    NameVsn = "invalid_plugin-2.0.0",
    CandidatePackage = make_test_plugin_package(
        Config,
        "invalid_plugin",
        "2.0.0",
        "invalid_plugin",
        "0.1.0",
        test_plugin_schema(),
        DefaultConfig,
        <<"{application, invalid_plugin, [{vsn, \"0.1.0\"}]}.\n">>,
        [
            {filename:join(Existing, "release.json"), <<"replacement">>},
            {
                filename:join([Existing, "invalid_plugin-0.1.0", "ebin", "invalid_plugin.app"]),
                <<"replacement">>
            }
        ]
    ),
    on_exit(fun() ->
        _ = disallow_installation(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ok = allow_package(CandidatePackage),
    {ok, {{"HTTP/1.1", 400, "Bad Request"}, _, Body}} = install_plugin(CandidatePackage),
    #{<<"code">> := <<"BAD_PLUGIN_INFO">>} = emqx_utils_json:decode(Body),
    %% the existing installation is untouched, byte for byte, and still installed
    ?assertEqual(ExistingFiles, plugin_dir_files(Existing)),
    ?assertEqual(installed, emqx_plugins:install_state(Existing)),
    %% nothing of the refused package was written anywhere
    ?assertEqual(absent, emqx_plugins:install_state(NameVsn)),
    ?assertNot(filelib:is_dir(emqx_plugins_fs:plugin_dir(NameVsn))),
    ?assertEqual([], emqx_plugins_test_helpers:staging_attempts(NameVsn)).

%% A failed replacement must not destroy the package the installation can be
%% repaired from: the upload is refused and the previous package file (and its
%% checksum) are put back.
t_install_failure_keeps_previous_package_and_files(Config) ->
    NameVsn = "invalid_plugin-1.0.0",
    DefaultConfig = <<"foo = \"bar\"\n">>,
    InstalledPackage = make_test_plugin_package(
        Config, "1.0.0", "invalid_plugin", "0.1.0", test_plugin_schema(), DefaultConfig
    ),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    ok = allow_package(InstalledPackage),
    ok = install_plugin(InstalledPackage),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn)),
    TarFile = emqx_plugins_fs:tar_file_path(NameVsn),
    {ok, InstalledTar} = file:read_file(TarFile),
    {ok, InstalledChecksum} = file:read_file(TarFile ++ ".md5sum"),

    %% a complete installation is not replaced by an upload, so degrade it to
    %% the leftovers an interrupted unpack would leave
    ok = emqx_plugins_test_helpers:delete_plugin_app_dirs(NameVsn),
    ?assertEqual(incomplete, emqx_plugins:install_state(NameVsn)),

    %% the uploaded package has the right package root but an invalid schema
    RefusedPackage = make_test_plugin_package(
        Config,
        "1.0.0",
        "invalid_plugin",
        "0.1.0",
        <<"not an avro schema">>,
        DefaultConfig
    ),
    %% a successful install revokes the allow entry, so the package has to be
    %% authorized again for the refused attempt
    ok = allow_package(RefusedPackage),
    {ok, {{"HTTP/1.1", 400, "Bad Request"}, _, Body}} = install_plugin(RefusedPackage),
    #{<<"code">> := <<"BAD_PLUGIN_INFO">>} = emqx_utils_json:decode(Body),
    %% the previous package is back, so the installation can be repaired from it
    ?assertEqual({ok, InstalledTar}, file:read_file(TarFile)),
    ?assertEqual({ok, InstalledChecksum}, file:read_file(TarFile ++ ".md5sum")),
    ?assertEqual([], emqx_plugins_test_helpers:staging_attempts(NameVsn)).

%% An exception while the upload is installed must leave the package which was
%% there before the attempt: the caller sees the exception, but the installation
%% can still be repaired from its own package.
t_install_exception_restores_package(Config) ->
    PackagePath = make_test_plugin_package(Config, test_plugin_schema(), <<"foo = \"bar\"\n">>),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    {ok, Package} = file:read_file(PackagePath),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ok = meck:new(emqx_plugins_serde, [passthrough]),
    try
        lists:foreach(
            fun({Class, Previous}) ->
                ok = emqx_plugins:delete_package(NameVsn),
                case Previous of
                    absent -> ok;
                    present -> ok = emqx_plugins:write_package(NameVsn, <<"previous package">>)
                end,
                {ok, Before} = emqx_plugins:backup_package(NameVsn),
                ok = meck:expect(emqx_plugins_serde, check_schema, fun(_, _) ->
                    erlang:raise(Class, test_install_exception, [])
                end),
                ?assertException(
                    Class,
                    test_install_exception,
                    emqx_mgmt_api_plugins:install_package_v4(NameVsn, Package)
                ),
                ?assertEqual({ok, Before}, emqx_plugins:backup_package(NameVsn)),
                ?assertEqual(absent, emqx_plugins:install_state(NameVsn)),
                ?assertEqual([], emqx_plugins_test_helpers:staging_attempts(NameVsn))
            end,
            [{Class, Previous} || Class <- [error, throw, exit], Previous <- [absent, present]]
        )
    after
        ok = meck:unload(emqx_plugins_serde)
    end.

%% A failure which is not the package's fault is a server error: when the
%% installation lock of the plugin is held, the upload is refused with a 500
%% instead of a 400 which would tell the caller to fix the package.
t_install_lock_unavailable_is_a_server_error(Config) ->
    PackagePath = make_test_plugin_package(Config, test_plugin_schema(), <<"foo = \"bar\"\n">>),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn),
        _ = disallow_installation(NameVsn)
    end),
    ok = allow_installation(NameVsn),
    ok = emqx_plugins:with_installation_lock(NameVsn, fun() ->
        {ok, {{"HTTP/1.1", 500, _}, _, Body}} = install_plugin(PackagePath),
        ?assertMatch(#{<<"code">> := <<"INTERNAL_ERROR">>}, emqx_utils_json:decode(Body))
    end),
    %% Nothing was installed, and the upload left no package behind.
    ?assertEqual(absent, emqx_plugins:install_state(NameVsn)),
    ?assertEqual(false, emqx_plugins:is_package_present(NameVsn)).

%% A sync request which can not read the installation state because the
%% installation lock of the plugin is held is a transient failure the caller can
%% retry, not a missing plugin.
t_sync_install_lock_unavailable_is_a_server_error(_Config) ->
    NameVsn = <<"missing_sync_lock-1.0">>,
    Path = emqx_mgmt_api_test_util:api_path(["plugins", "cluster_sync"]),
    ok = emqx_plugins:with_installation_lock(NameVsn, fun() ->
        {error, {{"HTTP/1.1", 500, _}, _, Body}} = emqx_mgmt_api_test_util:request_api(
            post, Path, "", [], #{<<"name">> => NameVsn}, #{return_all => true}
        ),
        ?assertMatch(#{<<"code">> := <<"INTERNAL_ERROR">>}, emqx_utils_json:decode(Body))
    end),
    ok.

%% A complete installation is not a leftover to be replaced just because an
%% application of the same name is loaded from another version: the CLI reports
%% it as installed instead of purging it and failing for the vanished package.
t_install_state_ignores_other_version_running(Config) ->
    Schema = test_plugin_schema(),
    DefaultConfig = <<"foo = \"bar\"\n">>,
    Vsn1 = "1.0.0",
    Vsn2 = "2.0.0",
    Pkg1 = make_test_plugin_package(Config, Vsn1, "invalid_plugin", Vsn1, Schema, DefaultConfig),
    Pkg2 = make_test_plugin_package(Config, Vsn2, "invalid_plugin", Vsn2, Schema, DefaultConfig),
    NameVsn1 = "invalid_plugin-" ++ Vsn1,
    NameVsn2 = "invalid_plugin-" ++ Vsn2,
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn1),
        _ = emqx_plugins:ensure_uninstalled(NameVsn1),
        _ = emqx_plugins:ensure_uninstalled(NameVsn2),
        _ = emqx_plugins:delete_package(NameVsn1),
        _ = emqx_plugins:delete_package(NameVsn2),
        _ = disallow_installation(NameVsn1),
        _ = disallow_installation(NameVsn2)
    end),
    %% two complete installations, as a hand-made upgrade of a plugin leaves
    %% them behind
    ok = unpack_package(Pkg1),
    ok = unpack_package(Pkg2),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn1)),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn2)),
    %% version 1 is loaded and running, version 2 is complete on disk
    ok = emqx_plugins:ensure_started(NameVsn1),
    ?assert(plugin_is_running(NameVsn1)),
    ?assertEqual(installed, emqx_plugins:install_state(NameVsn2)),
    AppFiles = emqx_plugins_test_helpers:plugin_app_files(NameVsn2),
    ?assertMatch([_ | _], AppFiles),
    %% there is no local package left to unpack version 2 from: the pre-fix
    %% code purged the complete installation and then failed with
    %% `plugin_tarball_not_found'
    ok = emqx_plugins:delete_package(NameVsn2),
    %% the CLI install path is gated as well; the grant binds the package that
    %% was unpacked, which is still readable at its source path
    ok = allow_package(Pkg2),
    Output = cli_ensure_installed(NameVsn2),
    ?assertNotEqual(nomatch, binary:match(Output, <<"plugin_already_installed">>)),
    %% the complete installation has been kept
    emqx_plugins_test_helpers:assert_files_exist(AppFiles),
    ok.

%% Simulate an installation that was unpacked by hand instead of by the
%% install code.
unpack_package(PackagePath) ->
    erl_tar:extract(PackagePath, [compressed, {cwd, emqx_plugins_fs:install_dir()}]).

t_install_plugin_matching_exisiting_name(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    NameVsn1 = ?EMQX_PLUGIN_TEMPLATE_NAME ++ "_a" ++ "-" ++ ?EMQX_PLUGIN_TEMPLATE_VSN,
    PackagePath1 = create_renamed_package(PackagePath, NameVsn1),
    NameVsn1 = filename:basename(PackagePath1, ?PACKAGE_SUFFIX),
    ok = emqx_plugins:ensure_uninstalled(NameVsn1),
    ok = emqx_plugins:delete_package(NameVsn1),
    %% First, install plugin "emqx_plugin_template_a", then:
    %% "emqx_plugin_template" which matches the beginning
    %% of the previously installed plugin name
    ok = allow_package(PackagePath),
    ok = allow_package(PackagePath1),
    ok = install_plugin(PackagePath1),
    ok = install_plugin(PackagePath),
    _ = describe_plugin(NameVsn),
    _ = describe_plugin(NameVsn1),
    {ok, _} = update_plugin(NameVsn1, "start"),
    {ok, _} = update_plugin(NameVsn, "start"),
    _ = uninstall_plugin(NameVsn),
    _ = uninstall_plugin(NameVsn1).

t_install_plugin_with_bad_form_data(_Config) ->
    AuthHeader = emqx_common_test_http:default_auth_header(),
    Path = emqx_mgmt_api_test_util:api_path(["plugins", "install"]),
    {error, {"HTTP/1.1", 400, "Bad Request"}} = emqx_mgmt_api_test_util:request_api(
        post, Path, "", AuthHeader, #{}
    ).

t_bad_plugin(_Config) ->
    PackagePathOrig = get_demo_plugin_package(),
    BackupPath = filename:join(["/tmp", [filename:basename(PackagePathOrig), ".backup"]]),
    {ok, _} = file:copy(PackagePathOrig, BackupPath),
    on_exit(fun() -> {ok, _} = file:rename(BackupPath, PackagePathOrig) end),
    PackagePath = filename:join([
        filename:dirname(PackagePathOrig),
        "bad_plugin-1.0.0.tar.gz"
    ]),
    on_exit(fun() -> file:delete(PackagePath) end),
    ct:pal("package_location:~p orig:~p", [PackagePath, PackagePathOrig]),
    %% rename plugin tarball
    file:copy(PackagePathOrig, PackagePath),
    file:delete(PackagePathOrig),
    ok = allow_package(PackagePath),
    {ok, {{"HTTP/1.1", 400, "Bad Request"}, _, _}} = install_plugin(PackagePath),
    ?assertEqual(
        {error, enoent},
        file:delete(
            filename:join([
                emqx_plugins_fs:install_dir(),
                filename:basename(PackagePath)
            ])
        )
    ).

t_preinstall_step1_without_plugins_states_is_ignored_by_http_api(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    StalePluginPath = emqx_mgmt_api_test_util:api_path(["plugins", NameVsn]),
    StaleConfigPath = emqx_mgmt_api_test_util:api_path(["plugins", NameVsn, "config"]),
    StaleSchemaPath = emqx_mgmt_api_test_util:api_path(["plugins", NameVsn, "schema"]),
    StaleMovePath = emqx_mgmt_api_test_util:api_path(["plugins", NameVsn, "move"]),
    ClusterSyncPath = emqx_mgmt_api_test_util:api_path(["plugins", "cluster_sync"]),
    NameVsnBin = list_to_binary(NameVsn),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    ok = make_stale_plugin(PackagePath),
    on_exit(fun() ->
        emqx_plugins:put_configured([]),
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:purge(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ?assertMatch(
        {ok, #{config_status := not_configured, running_status := stopped}},
        emqx_plugins:describe(NameVsn, #{})
    ),

    ?assertNot(
        lists:any(fun(Plugin) -> plugin_json_name_vsn(Plugin) =:= NameVsnBin end, list_plugins())
    ),
    ?assertMatch({error, {_, 404, _}}, emqx_mgmt_api_test_util:request_api(get, StalePluginPath)),
    ?assertMatch({error, {_, 404, _}}, emqx_mgmt_api_test_util:request_api(get, StaleConfigPath)),
    ?assertMatch({error, {_, 404, _}}, emqx_mgmt_api_test_util:request_api(get, StaleSchemaPath)),
    ?assertMatch({error, {_, 404, _}}, update_plugin(NameVsn, "start")),
    ?assertMatch({error, {_, 404, _}}, uninstall_plugin(NameVsn)),
    ?assertMatch(
        {error, {_, 404, _}},
        emqx_mgmt_api_test_util:request_api(
            post, StaleMovePath, "", [], #{<<"position">> => <<"front">>}
        )
    ),
    ?assertMatch(
        {error, {_, 404, _}},
        emqx_mgmt_api_test_util:request_api(
            post, ClusterSyncPath, "", [], #{<<"name">> => NameVsnBin}
        )
    ),

    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    ?assert(
        lists:any(fun(Plugin) -> plugin_json_name_vsn(Plugin) =:= NameVsnBin end, list_plugins())
    ),
    {ok, []} = uninstall_plugin(NameVsn),
    ok.

t_preinstall_with_plugins_states_is_visible_to_http_api(_Config) ->
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    NameVsnBin = list_to_binary(NameVsn),
    ok = emqx_plugins:ensure_uninstalled(NameVsn),
    ok = emqx_plugins:delete_package(NameVsn),
    ok = preinstall_step1_extract_package(PackagePath),
    ok = emqx_plugins:put_configured([#{name_vsn => NameVsn, enable => false}]),
    ok = emqx_plugins:ensure_installed(),
    on_exit(fun() ->
        emqx_plugins:put_configured([]),
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:purge(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ?assertMatch(
        {ok, #{config_status := disabled, running_status := stopped}},
        emqx_plugins:describe(NameVsn, #{})
    ),

    ?assert(
        lists:any(fun(Plugin) -> plugin_json_name_vsn(Plugin) =:= NameVsnBin end, list_plugins())
    ),
    ?assertMatch(
        #{<<"running_status">> := [#{<<"status">> := <<"stopped">>}]},
        describe_plugin(NameVsn)
    ),
    ok.

t_delete_non_existing(_Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["plugins", "non_exists-1.0.0"]),
    ?assertMatch(
        {error, {_, 404, _}},
        emqx_mgmt_api_test_util:request_api(delete, Path)
    ),
    ok.

t_cluster_update_order(Config) ->
    [N1 | _] = ?config(cluster, Config),
    PackagePath1 = get_demo_plugin_package(),
    NameVsn1 = filename:basename(PackagePath1, ?PACKAGE_SUFFIX),
    Name2Str = ?EMQX_PLUGIN_TEMPLATE_NAME ++ "_a",
    NameVsn2 = Name2Str ++ "-" ++ ?EMQX_PLUGIN_TEMPLATE_VSN,
    PackagePath2 = create_renamed_package(PackagePath1, NameVsn2),
    Name1 = list_to_binary(?EMQX_PLUGIN_TEMPLATE_NAME),
    Name2 = list_to_binary(Name2Str),

    ?ON(N1, begin
        ok = allow_package(PackagePath1),
        ok = allow_package(PackagePath2)
    end),
    ok = install_plugin_into_cluster(Config, PackagePath1),
    ok = install_plugin_into_cluster(Config, PackagePath2),
    %% to get them configured...
    {ok, _} = update_plugin_in_cluster(Config, NameVsn1, "start"),
    {ok, _} = update_plugin_in_cluster(Config, NameVsn2, "start"),

    ?assertMatch(
        [
            #{<<"name">> := Name1},
            #{<<"name">> := Name2}
        ],
        list_plugins_from_cluster(Config)
    ),

    ct:pal("moving to rear"),
    ?assertMatch({ok, _}, update_boot_order(NameVsn1, #{position => rear}, Config)),
    ?assertMatch(
        [
            #{<<"name">> := Name2},
            #{<<"name">> := Name1}
        ],
        list_plugins_from_cluster(Config)
    ),

    ct:pal("moving to front"),
    ?assertMatch({ok, _}, update_boot_order(NameVsn1, #{position => front}, Config)),
    ?assertMatch(
        [
            #{<<"name">> := Name1},
            #{<<"name">> := Name2}
        ],
        list_plugins_from_cluster(Config)
    ),

    ct:pal("moving after"),
    NameVsn2Bin = list_to_binary(NameVsn2),
    ?assertMatch(
        {ok, _},
        update_boot_order(NameVsn1, #{position => <<"after:", NameVsn2Bin/binary>>}, Config)
    ),
    ?assertMatch(
        [
            #{<<"name">> := Name2},
            #{<<"name">> := Name1}
        ],
        list_plugins_from_cluster(Config)
    ),

    ct:pal("moving before"),
    ?assertMatch(
        {ok, _},
        update_boot_order(NameVsn1, #{position => <<"before:", NameVsn2Bin/binary>>}, Config)
    ),
    ?assertMatch(
        [
            #{<<"name">> := Name1},
            #{<<"name">> := Name2}
        ],
        list_plugins_from_cluster(Config)
    ),

    ok.

%% A peer which is installing the plugin holds its installation lock, so it can
%% not purge its other versions: the synchronization reports that as a
%% transient failure instead of answering 204.
t_cluster_sync_reports_a_busy_peer(Config) ->
    [Initiator, Peer] = ?config(cluster, Config),
    PackagePath = get_demo_plugin_package(),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ?ON(Initiator, ok = allow_package(PackagePath)),
    ok = install_plugin_into_cluster(Config, PackagePath),
    Parent = self(),
    Holder = ?ON(
        Peer,
        spawn(fun() ->
            ok = emqx_plugins_fs:with_installation_lock(NameVsn, fun() ->
                Parent ! {locked, self()},
                receive
                    release -> ok
                end
            end)
        end)
    ),
    Monitor = erlang:monitor(process, Holder),
    receive
        {locked, Holder} -> ok
    after 5000 ->
        error(installation_lock_not_held)
    end,
    try
        #{host := Host, auth := Auth} = get_host_and_auth(Config),
        Path = emqx_mgmt_api_test_util:api_path(Host, ["plugins", "cluster_sync"]),
        {error, {{"HTTP/1.1", 500, _}, _, Body}} = emqx_mgmt_api_test_util:request_api(
            post,
            Path,
            "",
            Auth,
            #{<<"name">> => list_to_binary(NameVsn)},
            #{return_all => true}
        ),
        ?assertMatch(#{<<"code">> := <<"INTERNAL_ERROR">>}, emqx_utils_json:decode(Body))
    after
        Holder ! release,
        receive
            {'DOWN', Monitor, process, Holder, _} -> ok
        after 5000 ->
            error(installation_lock_not_released)
        end
    end,
    ok.

t_cluster_rejects_invalid_local_config_on_start(Config) ->
    [Initiator, InvalidNode] = ?config(cluster, Config),
    PackagePath = make_test_plugin_package(
        Config,
        test_plugin_schema(),
        <<"foo = \"bar\"\n">>
    ),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ?ON(Initiator, ok = allow_package(PackagePath)),
    ok = install_plugin_into_cluster(Config, PackagePath),
    InvalidConfigPath = ?ON(InvalidNode, emqx_plugins_fs:config_file_path(NameVsn)),
    ok = file:write_file(InvalidConfigPath, <<"foo = 42\n">>),
    {400, StartResponse} = request_plugin_action_in_cluster(Config, NameVsn, "start"),
    ?assertEqual(<<"BAD_CONFIG">>, maps:get(<<"code">>, StartResponse)),
    ?assertNotEqual(
        nomatch,
        binary:match(maps:get(<<"message">>, StartResponse), <<"invalid_plugin_config:">>)
    ),
    ?assertEqual(
        [{ok, false}, {ok, false}],
        erpc:multicall(
            [Initiator, InvalidNode],
            fun() -> lists:keymember(invalid_plugin, 1, application:which_applications()) end
        )
    ),
    ok = file:write_file(InvalidConfigPath, <<"foo = \"bar\"\n">>),
    {ok, _} = update_plugin_in_cluster(Config, NameVsn, "start"),
    ?assertEqual(
        [{ok, true}, {ok, true}],
        erpc:multicall(
            [Initiator, InvalidNode],
            fun() -> lists:keymember(invalid_plugin, 1, application:which_applications()) end
        )
    ).

t_cluster_rolls_back_partial_start_failure(Config) ->
    [Initiator, FailingNode] = ?config(cluster, Config),
    PackagePath = make_test_plugin_package(
        Config,
        test_plugin_schema(),
        <<"foo = \"bar\"\n">>
    ),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ?ON(Initiator, ok = allow_package(PackagePath)),
    ok = install_plugin_into_cluster(Config, PackagePath),
    FailingAppFile = ?ON(FailingNode, test_plugin_app_file(NameVsn)),
    ok = ?ON(
        FailingNode,
        file:write_file(
            FailingAppFile,
            <<
                "{application, invalid_plugin, ["
                "{vsn, \"0.1.0\"},"
                "{applications, [missing_plugin_dependency]}"
                "]}.\n"
            >>
        )
    ),
    ok = ?ON(FailingNode, application:unload(invalid_plugin)),
    {500, StartResponse} = request_plugin_action_in_cluster(Config, NameVsn, "start"),
    ?assertEqual(<<"INTERNAL_ERROR">>, maps:get(<<"code">>, StartResponse)),
    ?assertMatch(
        <<"plugin_start_failed: ", _/binary>>,
        maps:get(<<"message">>, StartResponse)
    ),
    #{
        <<"running_status">> := RunningStatus
    } = describe_plugin_in_cluster(Config, NameVsn),
    ?assertEqual(
        [<<"stopped">>, <<"stopped">>],
        lists:sort([Status || #{<<"status">> := Status} <- RunningStatus])
    ).

-doc """
When a peer rejects an uploaded package, the upload returns 400 and names the
nodes that installed it. A DELETE removes it from every node.
""".
t_cluster_install_rejected_by_peer(Config) ->
    [_Initiator, Peer] = ?config(cluster, Config),
    cluster_install_rejected_by(Peer, Config).

-doc """
When the node that serves the upload rejects the package, the upload returns
400 and names the nodes that installed it. A DELETE through the same node, which
does not hold the package, removes it from every node.
""".
t_cluster_install_rejected_by_initiator(Config) ->
    [Initiator, _Peer] = ?config(cluster, Config),
    cluster_install_rejected_by(Initiator, Config).

cluster_install_rejected_by(RejectingNode, Config) ->
    Nodes = ?config(cluster, Config),
    [InstalledNode] = Nodes -- [RejectingNode],
    PackagePath = make_test_plugin_package(
        Config,
        test_plugin_schema(),
        <<"foo = \"bar\"\n">>
    ),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    %% `allow_package/1' rather than an unbound `allow_installation/1' grant: this
    %% branch's hardened profile requires the grant to bind the package sha256, and
    %% an unbound grant is answered 403 instead of the 400 this case asserts.
    ?ON(hd(Nodes), ok = allow_package(PackagePath)),
    ok = load_app_outside_package(RejectingNode),
    {400, Response} = upload_plugin_into_cluster(Config, PackagePath),
    ?assertEqual(<<"BAD_PLUGIN_INFO">>, maps:get(<<"code">>, Response)),
    Message = maps:get(<<"message">>, Response),
    ?assertMatch(
        {match, _},
        re:run(
            Message,
            [
                "^node ",
                atom_to_binary(RejectingNode),
                ": .*\\. The package was installed on node\\(s\\) ",
                atom_to_binary(InstalledNode),
                "\\. To remove it from the cluster, call DELETE /api/v5/plugins/",
                NameVsn,
                "$"
            ]
        ),
        Message
    ),
    ?assertEqual(
        [{N, N =:= InstalledNode} || N <- Nodes], nodes_holding_package(Nodes, NameVsn)
    ),
    ?assertMatch(
        {ok, {{"HTTP/1.1", 204, _}, _, _}},
        emqx_mgmt_api_test_util:request_api(
            delete, plugin_path_in_cluster(Config, NameVsn), [], auth(Config), [], #{
                return_all => true
            }
        )
    ),
    ?assertEqual([{N, false} || N <- Nodes], nodes_holding_package(Nodes, NameVsn)),
    ?assertEqual([{N, false} || N <- Nodes], nodes_configuring_plugin(Nodes, NameVsn)).

%% Load the application spec of the test plugin without an `ebin' directory in
%% the code path, so that the node refuses to install the test plugin package.
load_app_outside_package(Node) ->
    ?ON(Node, application:load({application, invalid_plugin, [{vsn, "0.1.0"}]})).

%% Whether each node holds the plugin package or its install directory.
nodes_holding_package(Nodes, NameVsn) ->
    [
        {Node,
            ?ON(
                Node,
                emqx_plugins:install_state(NameVsn) =/= absent orelse
                    emqx_plugins:is_package_present(NameVsn) =/= false
            )}
     || Node <- Nodes
    ].

%% Whether each node has the plugin in `plugins.states'.
nodes_configuring_plugin(Nodes, NameVsn) ->
    [
        {Node,
            ?ON(
                Node,
                lists:any(
                    fun(#{name_vsn := NV}) -> bin(NV) =:= bin(NameVsn) end,
                    emqx:get_config([plugins, states], [])
                )
            )}
     || Node <- Nodes
    ].

bin(X) -> iolist_to_binary(X).

upload_plugin_into_cluster(Config, FilePath) ->
    #{host := Host, auth := Auth} = get_host_and_auth(Config),
    Path = emqx_mgmt_api_test_util:api_path(Host, ["plugins", "install"]),
    case
        emqx_mgmt_api_test_util:upload_request(
            Path,
            FilePath,
            "plugin",
            <<"application/gzip">>,
            [],
            Auth
        )
    of
        {ok, {{"HTTP/1.1", 204, _}, _Headers, <<>>}} ->
            {204, <<>>};
        {ok, {{"HTTP/1.1", StatusCode, _}, _Headers, Body}} ->
            {StatusCode, emqx_utils_json:decode(Body)}
    end.

plugin_path_in_cluster(Config, NameVsn) ->
    #{host := Host} = get_host_and_auth(Config),
    emqx_mgmt_api_test_util:api_path(Host, ["plugins", NameVsn]).

auth(Config) ->
    #{auth := Auth} = get_host_and_auth(Config),
    Auth.

list_plugins_from_cluster(Config) ->
    #{host := Host, auth := Auth} = get_host_and_auth(Config),
    Path = emqx_mgmt_api_test_util:api_path(Host, ["plugins"]),
    case emqx_mgmt_api_test_util:request_api(get, Path, Auth) of
        {ok, Apps} -> emqx_utils_json:decode(Apps);
        {error, Reason} -> error(Reason)
    end.

list_plugins() ->
    Path = emqx_mgmt_api_test_util:api_path(["plugins"]),
    case emqx_mgmt_api_test_util:request_api(get, Path) of
        {ok, Apps} -> emqx_utils_json:decode(Apps);
        {error, Reason} -> error(Reason)
    end.

%% The applications of the plugin that are running from its install directory.
%% `emqx_plugins_apps:running_status/1' with a name-vsn compares the release vsn
%% with the application vsn, which differ for the demo package, so check the
%% directory instead.
plugin_is_running(NameVsn) ->
    emqx_plugins_apps:running_apps_from(emqx_plugins_fs:plugin_dir(NameVsn)) =/= [].

describe_plugin(Name) ->
    Path = emqx_mgmt_api_test_util:api_path(["plugins", Name]),
    case emqx_mgmt_api_test_util:request_api(get, Path) of
        {ok, Res} -> emqx_utils_json:decode(Res);
        {error, Reason} -> error(Reason)
    end.

describe_plugin_in_cluster(Config, Name) ->
    #{host := Host, auth := Auth} = get_host_and_auth(Config),
    Path = emqx_mgmt_api_test_util:api_path(Host, ["plugins", Name]),
    case emqx_mgmt_api_test_util:request_api(get, Path, Auth) of
        {ok, Res} -> emqx_utils_json:decode(Res);
        {error, Reason} -> error(Reason)
    end.

update_plugin_config(Name, Config) ->
    Path = emqx_mgmt_api_test_util:api_path(["plugins", Name, "config"]),
    case emqx_mgmt_api_test_util:request_api_with_body(put, Path, Config) of
        {ok, Res} -> {ok, emqx_utils_json:decode(Res)};
        Error -> Error
    end.

install_plugin(FilePath) ->
    {ok, #{token := Token}} = emqx_dashboard_admin:sign_token(
        <<"admin">>, emqx_dashboard_admin:default_password()
    ),
    Path = emqx_mgmt_api_test_util:api_path(["plugins", "install"]),
    case
        emqx_mgmt_api_test_util:upload_request(
            Path,
            FilePath,
            "plugin",
            <<"application/gzip">>,
            [],
            Token
        )
    of
        {ok, {{"HTTP/1.1", 204, "No Content"}, _Headers, <<>>}} -> ok;
        Error -> Error
    end.

install_plugin_into_cluster(Config, FilePath) ->
    #{host := Host, auth := Auth} = get_host_and_auth(Config),
    Path = emqx_mgmt_api_test_util:api_path(Host, ["plugins", "install"]),
    case
        emqx_mgmt_api_test_util:upload_request(
            Path,
            FilePath,
            "plugin",
            <<"application/gzip">>,
            [],
            Auth
        )
    of
        {ok, {{"HTTP/1.1", 204, "No Content"}, _Headers, <<>>}} -> ok;
        Error -> Error
    end.

update_plugin(Name, Action) ->
    Path = emqx_mgmt_api_test_util:api_path(["plugins", Name, Action]),
    emqx_mgmt_api_test_util:request_api(put, Path).

request_plugin_action(Name, Action) ->
    Path = emqx_mgmt_api_test_util:api_path(["plugins", Name, Action]),
    request_with_response(put, Path, emqx_mgmt_api_test_util:auth_header_()).

update_plugin_in_cluster(Config, Name, Action) when is_list(Config) ->
    #{host := Host, auth := Auth} = get_host_and_auth(Config),
    Path = emqx_mgmt_api_test_util:api_path(Host, ["plugins", Name, Action]),
    emqx_mgmt_api_test_util:request_api(put, Path, Auth).

request_plugin_action_in_cluster(Config, Name, Action) ->
    #{host := Host, auth := Auth} = get_host_and_auth(Config),
    Path = emqx_mgmt_api_test_util:api_path(Host, ["plugins", Name, Action]),
    request_with_response(put, Path, Auth).

request_with_response(Method, Path, Auth) ->
    Opts = #{return_all => true, httpc_req_opts => [{body_format, binary}]},
    Result = emqx_mgmt_api_test_util:request_api(Method, Path, [], Auth, [], Opts),
    case Result of
        {ok, {{"HTTP/1.1", StatusCode, _}, _Headers, Body}} ->
            {StatusCode, emqx_utils_json:decode(Body)};
        {error, {{"HTTP/1.1", StatusCode, _}, _Headers, Body}} ->
            {StatusCode, emqx_utils_json:decode(Body)}
    end.

update_boot_order(Name, MoveBody, Config) ->
    #{host := Host, auth := Auth} = get_host_and_auth(Config),
    Path = emqx_mgmt_api_test_util:api_path(Host, ["plugins", Name, "move"]),
    Opts = #{return_all => true},
    case emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, MoveBody, Opts) of
        {ok, Res} ->
            Resp =
                case emqx_utils_json:safe_decode(Res) of
                    {ok, Decoded} -> Decoded;
                    {error, _} -> Res
                end,
            ct:pal("update_boot_order response:\n  ~p", [Resp]),
            {ok, Resp};
        Error ->
            Error
    end.

uninstall_plugin(Name) ->
    DeletePath = emqx_mgmt_api_test_util:api_path(["plugins", Name]),
    emqx_mgmt_api_test_util:request_api(delete, DeletePath).

config_upload_path(NameVsn) ->
    emqx_mgmt_api_test_util:api_path(["plugins", NameVsn, "config", "upload"]).

assert_bad_config_form_data(Result) ->
    {ok, 400, Body} = Result,
    ?assertEqual(
        #{
            <<"code">> => <<"BAD_FORM_DATA">>,
            <<"message">> => <<"form-data should be `config=@config.json;type=application/json`">>
        },
        emqx_utils_json:decode(iolist_to_binary(Body))
    ).

install_test_plugin(Config) ->
    PackagePath = make_test_plugin_package(
        Config,
        test_plugin_schema(),
        <<"foo = \"bar\"\n">>
    ),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    on_exit(fun() ->
        _ = emqx_plugins:ensure_stopped(NameVsn),
        _ = emqx_plugins:ensure_disabled(NameVsn),
        _ = emqx_plugins:ensure_uninstalled(NameVsn),
        _ = emqx_plugins:delete_package(NameVsn)
    end),
    ok = allow_package(PackagePath),
    ok = install_plugin(PackagePath),
    NameVsn.

test_plugin_app_file(NameVsn) ->
    [AppFile] = filelib:wildcard(
        filename:join([
            emqx_plugins_fs:plugin_dir(NameVsn),
            "*",
            "ebin",
            "invalid_plugin.app"
        ])
    ),
    AppFile.

get_demo_plugin_package() ->
    PkgName = lists:flatten([
        ?EMQX_PLUGIN_TEMPLATE_NAME, "-", ?EMQX_PLUGIN_TEMPLATE_VSN, ?PACKAGE_SUFFIX
    ]),
    Pkg = filename:join(emqx_common_test_helpers:proj_root(), PkgName),
    case filelib:is_regular(Pkg) of
        true ->
            Pkg;
        false ->
            #{package := Pkg} = emqx_plugins_test_helpers:get_demo_plugin_package(
                maps:merge(?EMQX_PLUGIN, #{shdir => emqx_common_test_helpers:proj_root()})
            ),
            true = filelib:is_regular(Pkg),
            Pkg
    end.

make_stale_plugin(PackagePath) ->
    ok = preinstall_step1_extract_package(PackagePath),
    emqx_plugins:put_configured([]).

preinstall_step1_extract_package(PackagePath) ->
    InstallDir = emqx_plugins_fs:install_dir(),
    ok = filelib:ensure_dir(filename:join(InstallDir, "dummy")),
    {ok, _} = file:copy(PackagePath, filename:join(InstallDir, filename:basename(PackagePath))),
    ok = erl_tar:extract(PackagePath, [compressed, {cwd, InstallDir}]).

plugin_json_name_vsn(#{<<"name">> := Name, <<"rel_vsn">> := Vsn}) ->
    <<Name/binary, "-", Vsn/binary>>.

get_demo_plugin_package(Overrides) ->
    Opts = maps:merge(?EMQX_PLUGIN, Overrides),
    Result = emqx_plugins_test_helpers:get_demo_plugin_package(Opts),
    true = filelib:is_regular(maps:get(package, Result)),
    Result.

create_renamed_package(PackagePath, NewNameVsn) ->
    {ok, Content} = erl_tar:extract(PackagePath, [compressed, memory]),
    {NewName, _Vsn} = emqx_plugins_utils:parse_name_vsn(NewNameVsn),
    NewNameB = atom_to_binary(NewName, utf8),
    Content1 = lists:map(
        fun({F, B}) ->
            [_ | PathPart] = filename:split(F),
            B1 = update_release_json(PathPart, B, NewNameB),
            {filename:join([NewNameVsn | PathPart]), B1}
        end,
        Content
    ),
    NewPackagePath = filename:join(filename:dirname(PackagePath), NewNameVsn ++ ?PACKAGE_SUFFIX),
    ok = erl_tar:create(NewPackagePath, Content1, [compressed]),
    NewPackagePath.

%% The same plugin package with different bytes: a file is added, the name-vsn
%% stays the same, so an upload of it can only be told apart from the installed
%% package by comparing the bytes.
create_modified_package(Config, PackagePath) ->
    {ok, Content} = erl_tar:extract(PackagePath, [compressed, memory]),
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    ModifiedPath = filename:join([?config(priv_dir, Config), NameVsn ++ ?PACKAGE_SUFFIX]),
    ok = filelib:ensure_dir(ModifiedPath),
    ok = erl_tar:create(
        ModifiedPath,
        [{filename:join(NameVsn, "REVIEW_EXTRA.md"), <<"different bytes">>} | Content],
        [compressed]
    ),
    ModifiedPath.

%% The JSON the CLI prints for `emqx_plugins_cli_utils:ensure_installed/2'.
cli_ensure_installed(NameVsn) ->
    LogFun = fun(Fmt, Args) -> iolist_to_binary(io_lib:format(Fmt, Args)) end,
    emqx_plugins_cli_utils:ensure_installed(NameVsn, LogFun).

make_test_plugin_package(Config, Schema, DefaultConfig) ->
    make_test_plugin_package(
        Config,
        Schema,
        DefaultConfig,
        <<"{application, invalid_plugin, [{vsn, \"0.1.0\"}]}.\n">>
    ).

make_test_plugin_package(Config, Schema, DefaultConfig, AppFile) ->
    make_test_plugin_package(
        Config,
        "1.0.0",
        "invalid_plugin",
        "0.1.0",
        Schema,
        DefaultConfig,
        AppFile
    ).

make_test_plugin_package(Config, RelVsn, AppName, AppVsn, Schema, DefaultConfig) ->
    AppFile = iolist_to_binary(
        io_lib:format("{application, ~s, [{vsn, ~p}]}.\n", [AppName, AppVsn])
    ),
    make_test_plugin_package(Config, RelVsn, AppName, AppVsn, Schema, DefaultConfig, AppFile).

make_test_plugin_package(Config, RelVsn, AppName, AppVsn, Schema, DefaultConfig, AppFile) ->
    make_test_plugin_package(
        Config, "invalid_plugin", RelVsn, AppName, AppVsn, Schema, DefaultConfig, AppFile
    ).

make_test_plugin_package(
    Config, Name, RelVsn, AppName, AppVsn, Schema, DefaultConfig, AppFile
) ->
    make_test_plugin_package(
        Config, Name, RelVsn, AppName, AppVsn, Schema, DefaultConfig, AppFile, []
    ).

%% The same, with entries appended to the package: used to build a package
%% which also carries the entries of another plugin.
make_test_plugin_package(
    Config, Name, RelVsn, AppName, AppVsn, Schema, DefaultConfig, AppFile, ExtraEntries
) ->
    NameVsn = Name ++ "-" ++ RelVsn,
    PluginApp = AppName ++ "-" ++ AppVsn,
    PrivDir = filename:join([NameVsn, PluginApp, "priv"]),
    PackagePath = filename:join(
        ?config(priv_dir, Config),
        NameVsn ++ ?PACKAGE_SUFFIX
    ),
    ok = filelib:ensure_dir(PackagePath),
    Info = emqx_utils_json:encode(#{
        <<"name">> => list_to_binary(Name),
        <<"rel_vsn">> => list_to_binary(RelVsn),
        <<"rel_apps">> => [list_to_binary(PluginApp)],
        <<"description">> => <<"test">>,
        <<"with_config_schema">> => true
    }),
    ok = erl_tar:create(
        PackagePath,
        [
            {filename:join(NameVsn, "release.json"), Info},
            {
                filename:join([NameVsn, PluginApp, "ebin", AppName ++ ".app"]),
                AppFile
            },
            {filename:join(PrivDir, "config_schema.avsc"), Schema},
            {filename:join(PrivDir, "config.hocon"), DefaultConfig}
        ] ++ ExtraEntries,
        [compressed]
    ),
    PackagePath.

cleanup_test_plugins(NameVsns, Apps) ->
    lists:foreach(
        fun(NameVsn) ->
            _ = emqx_plugins:ensure_stopped(NameVsn),
            _ = emqx_plugins:ensure_disabled(NameVsn),
            _ = emqx_plugins:ensure_uninstalled(NameVsn),
            _ = emqx_plugins:delete_package(NameVsn),
            _ = disallow_installation(NameVsn)
        end,
        NameVsns
    ),
    lists:foreach(fun application:unload/1, Apps).

%% Every regular file of the plugin's install directory, with its bytes.
plugin_dir_files(NameVsn) ->
    Dir = emqx_plugins_fs:plugin_dir(NameVsn),
    lists:sort([
        {File, Content}
     || File <- filelib:wildcard(filename:join(Dir, "**")),
        filelib:is_regular(File),
        {ok, Content} <- [file:read_file(File)]
    ]).

to_list(Path) when is_binary(Path) -> unicode:characters_to_list(Path);
to_list(Path) -> Path.

test_plugin_schema() ->
    <<
        "{\"type\":\"record\",\"name\":\"invalid_plugin\","
        "\"fields\":[{\"name\":\"foo\",\"type\":\"string\"}]}"
    >>.

update_release_json(["release.json"], FileContent, NewName) ->
    ContentMap = emqx_utils_json:decode(FileContent),
    emqx_utils_json:encode(ContentMap#{<<"name">> => NewName});
update_release_json(_FileName, FileContent, _NewName) ->
    FileContent.

cluster(TestCase, Config) ->
    APIPort = ?config(api_port, Config),
    AppSpecs = app_specs(Config),
    Node1Apps = AppSpecs ++ [app_spec_dashboard(APIPort)],
    Node2Apps = AppSpecs,
    Node1Name = emqx_mgmt_api_plugins_SUITE1,
    Node1 = emqx_cth_cluster:node_name(Node1Name),
    emqx_cth_cluster:start(
        [
            {Node1Name, #{role => core, apps => Node1Apps, join_to => Node1}},
            {emqx_mgmt_api_plugins_SUITE2, #{role => core, apps => Node2Apps, join_to => Node1}}
        ],
        #{work_dir => emqx_cth_suite:work_dir(TestCase, Config)}
    ).

cluster_cases() ->
    [
        t_cluster_update_order,
        t_cluster_rejects_invalid_local_config_on_start,
        t_cluster_rolls_back_partial_start_failure,
        t_cluster_sync_reports_a_busy_peer,
        t_cluster_install_rejected_by_peer,
        t_cluster_install_rejected_by_initiator
    ].

app_specs(_Config) ->
    [
        emqx,
        emqx_conf,
        {emqx_management, #{
            after_start => fun emqx_mgmt_cli:load/0
        }},
        emqx_plugins
    ].

app_spec_dashboard(APIPort) ->
    {emqx_dashboard, #{
        config =>
            #{
                dashboard =>
                    #{
                        listeners =>
                            #{
                                http =>
                                    #{bind => APIPort}
                            }
                    }
            }
    }}.

init_api(Node) ->
    erpc:call(Node, emqx_common_test_http, create_default_app, []).

get_host_and_auth(Config) when is_list(Config) ->
    API = ?config(api, Config),
    APIPort = ?config(api_port, Config),
    Host = ?CLUSTER_API_SERVER(APIPort),
    Auth = emqx_common_test_http:auth_header(API),
    #{host => Host, auth => Auth}.

allow_installation(NameVsn) ->
    emqx_ctl:run_command(["plugins", "allow", NameVsn]).

%% Grant installation of the package at `PackagePath'. The hardened profile
%% requires the grant to bind the package sha256; legacy keeps the unbound grant.
allow_package(PackagePath) ->
    NameVsn = filename:basename(PackagePath, ?PACKAGE_SUFFIX),
    case emqx_security_profile:policy(plugin_install_sha256_binding) of
        optional ->
            allow_installation(NameVsn);
        required ->
            allow_installation(NameVsn, sha256_hex(PackagePath))
    end.

sha256_hex(PackagePath) ->
    {ok, Bin} = file:read_file(PackagePath),
    binary_to_list(binary:encode_hex(crypto:hash(sha256, Bin), lowercase)).

allow_installation(NameVsn, Sha256Hex) ->
    emqx_ctl:run_command(["plugins", "allow", NameVsn, "sha256:" ++ Sha256Hex]).

disallow_installation(NameVsn) ->
    emqx_ctl:run_command(["plugins", "disallow", NameVsn]).
