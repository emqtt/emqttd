%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_rule_engine_ssrf_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/emqx_config.hrl").

-define(CACHE_KEY, {emqx_utils_ssrf, cache}).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [
            emqx,
            emqx_conf,
            emqx_rule_engine
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    Apps = ?config(apps, Config),
    ok = emqx_cth_suite:stop(Apps),
    ok.

init_per_testcase(_TestCase, Config) ->
    %% Snapshot raw config and cache so each test starts from boot defaults.
    OldRaw = emqx_conf:get_raw([<<"rule_engine">>], #{}),
    OldCache = persistent_term:get(?CACHE_KEY, undefined),
    [{old_raw_rule_engine, OldRaw}, {old_ssrf_cache, OldCache} | Config].

end_per_testcase(_TestCase, Config) ->
    OldRaw = ?config(old_raw_rule_engine, Config),
    {ok, _} = emqx_conf:update(
        [rule_engine], OldRaw, #{override_to => cluster}
    ),
    case ?config(old_ssrf_cache, Config) of
        undefined -> _ = persistent_term:erase(?CACHE_KEY);
        Cache -> persistent_term:put(?CACHE_KEY, Cache)
    end,
    ok.

%%--------------------------------------------------------------------
%% Test cases
%%--------------------------------------------------------------------

t_api_policy(_Config) ->
    Policy = #{<<"enable">> => true},
    ?assertMatch({400, _}, put_settings(#{<<"ssrf">> => Policy})),
    lists:foreach(
        fun(Mode) ->
            ?assertMatch({400, _}, put_configs(Mode, <<"rule_engine.ssrf.enable = true">>))
        end,
        [merge, replace]
    ),
    ok = load_configs_merge(<<"rule_engine.ssrf.enable = true">>),
    {200, Settings} = emqx_rule_engine_api:'/rule_engine'(get, #{resolved_ns => ?global_ns}),
    ?assertMatch(#{ssrf := #{enable := true}}, Settings),
    RoundTrip = emqx_utils_maps:binary_key_map(Settings),
    ?assertMatch({200, _}, put_settings(RoundTrip)),
    ?assertMatch({200, _}, put_settings(#{})),
    lists:foreach(
        fun(Mode) ->
            ?assertEqual({200}, put_configs(Mode, <<"rule_engine {}">>)),
            ?assertMatch(#{enable := true}, ssrf_cache())
        end,
        [merge, replace]
    ).

t_api_policy_in_cluster_request(_Config) ->
    Policy = #{<<"enable">> => true, <<"deny_hosts">> => [<<"example.test">>]},
    {ok, _} = emqx_conf:update([rule_engine, ssrf], Policy, #{override_to => cluster}),
    Installed = emqx:get_raw_config([rule_engine, ssrf]),
    %% The replay log must include the complete installed policy even for partial API requests.
    AssertReplay = fun() ->
        #{latest := Id} = emqx_cluster_rpc:get_commit_lag(),
        {atomic, #{mfa := {emqx, update_config, [[_Root], Update, _Opts]}}} =
            emqx_cluster_rpc:query(Id),
        ?assertEqual(Installed, maps:get(<<"ssrf">>, Update, absent))
    end,
    ?assertMatch({200, _}, put_settings(#{<<"ssrf">> => #{<<"enable">> => true}})),
    AssertReplay(),
    lists:foreach(
        fun(Mode) ->
            ?assertEqual({200}, put_configs(Mode, <<"rule_engine.ignore_sys_message = true">>)),
            AssertReplay()
        end,
        [merge, replace]
    ),
    ?assertMatch(
        {ok, _},
        emqx_rule_engine_config:import_config(?global_ns, #{<<"rule_engine">> => #{}})
    ),
    AssertReplay().

t_cli_replace_policy(Config) ->
    Dir = ?config(priv_dir, Config),
    File = filename:join(Dir, "replace-rule-engine.conf"),
    LoadFile = filename:join(Dir, "load-rule-engine.conf"),
    ok = file:write_file(LoadFile, <<"rule_engine {}">>),
    OldFiles = emqx_config:config_files(),
    OldOverride = emqx_config:cluster_hocon_file(),
    ok = application:set_env(emqx, config_files, [File]),
    ok = application:set_env(emqx, cluster_hocon_file, filename:join(Dir, "test-cluster.hocon")),
    Base = maps:with([<<"node">>, <<"cluster">>], emqx:get_raw_config([])),
    try
        lists:foreach(
            fun(Replace) ->
                Enable = #{<<"ssrf">> => #{<<"enable">> => true}},
                ok = file:write_file(File, hocon_pp:do(Base#{<<"rule_engine">> => Enable}, #{})),
                ok = emqx_conf_cli:conf(["reload", "--replace"]),
                ?assertMatch(#{enable := true}, ssrf_cache()),
                ok = file:write_file(File, hocon_pp:do(Base#{<<"rule_engine">> => #{}}, #{})),
                ok = emqx_conf_cli:conf(Replace),
                ?assertMatch(#{enable := false}, ssrf_cache())
            end,
            [["reload", "--replace"], ["load", "--replace", LoadFile]]
        )
    after
        application:set_env(emqx, config_files, OldFiles),
        application:set_env(emqx, cluster_hocon_file, OldOverride)
    end.

t_namespaced_settings(_Config) ->
    Namespace = <<"policy-test">>,
    Req = #{auth_meta => #{namespace => Namespace}, resolved_ns => Namespace},
    ok = emqx_config:add_allowed_namespaced_config_root(<<"rule_engine">>),
    {200, _} = emqx_rule_engine_api:'/rule_engine'(put, Req#{body => #{}}),
    {200, Settings} = emqx_rule_engine_api:'/rule_engine'(get, Req),
    ?assertEqual(#{}, Settings),
    ok = load_configs_merge(<<"rule_engine.ssrf.enable = true">>),
    {200, Updated} = emqx_rule_engine_api:'/rule_engine'(put, Req#{body => #{}}),
    ?assertEqual(#{}, Updated),
    ?assertMatch(#{enable := true}, ssrf_cache()),
    BulkConfig = #{<<"rule_engine">> => #{}},
    Allowed = [<<"rule_engine">>],
    SchemaMod = emqx_conf:schema_module(),
    {ok, #{<<"rule_engine">> := Scoped}} =
        emqx_config:check_config_namespaced(SchemaMod, BulkConfig, Allowed, binary),
    ?assertEqual(#{<<"rules">> => #{}}, Scoped),
    WithPolicy = #{<<"rule_engine">> => #{<<"ssrf">> => #{<<"enable">> => true}}},
    ScopeError =
        {error, #{
            path => <<"rule_engine.ssrf">>, reason => <<"This path is not writable in a namespace">>
        }},
    ?assertEqual(
        ScopeError, emqx_config:check_config_namespaced(SchemaMod, WithPolicy, Allowed, binary)
    ),
    ?assertEqual(
        ScopeError, emqx_conf:update([rule_engine, ssrf, enable], true, #{namespace => Namespace})
    ),
    ?assertMatch(
        {error, [{<<"rule_engine.ssrf">>, _}]},
        emqx_conf_cli:load_config(
            Namespace, <<"rule_engine.ssrf.enable = false">>, #{source => api, mode => merge}
        )
    ),
    lists:foreach(
        fun({Key, Value}) ->
            ?assertMatch(
                {400, _}, emqx_rule_engine_api:'/rule_engine'(put, Req#{body => #{Key => Value}})
            )
        end,
        [
            {<<"ignore_sys_message">>, false},
            {<<"jq_function_default_timeout">>, <<"2s">>},
            {<<"limit_selects_in_namespace">>, false}
        ]
    ),
    lists:foreach(
        fun(Mode) ->
            ?assertMatch(
                {error, [{<<"rule_engine.ignore_sys_message">>, _}]},
                emqx_conf_cli:load_config(
                    Namespace, <<"rule_engine.ignore_sys_message = false">>, #{mode => Mode}
                )
            ),
            ?assertMatch(#{enable := true}, ssrf_cache()),
            ?assertMatch(
                {error, _},
                emqx_conf_cli:load_config(Namespace, <<"rule_engine.ssrf {}">>, #{mode => Mode})
            )
        end,
        [merge, replace]
    ),
    ?assertMatch(
        {400, _},
        emqx_rule_engine_api:'/rule_engine'(put, Req#{body => #{<<"ssrf">> => #{}}})
    ).

put_settings(Body) ->
    emqx_rule_engine_api:'/rule_engine'(put, #{body => Body, resolved_ns => ?global_ns}).

put_configs(Mode, Body) ->
    emqx_mgmt_api_configs:configs(put, #{body => Body, query_string => #{<<"mode">> => Mode}}, #{}).

t_runtime_direct_sub_path_update_refreshes_cache(_Config) ->
    ?assertMatch(#{enable := false}, ssrf_cache()),

    OldSsrfRaw = emqx_conf:get_raw([<<"rule_engine">>, <<"ssrf">>], #{}),
    NewSsrfRaw = OldSsrfRaw#{<<"enable">> => true},
    {ok, _} = emqx_conf:update(
        [rule_engine, ssrf], NewSsrfRaw, #{override_to => cluster}
    ),

    ?assertMatch(#{enable := true}, ssrf_cache()),
    ?assertMatch(
        {error, {denied, _, _, _}},
        emqx_utils_ssrf:check_host(<<"127.0.0.1">>)
    ),
    ok.

-doc """
Malformed CIDR strings — most commonly an IPv4 address with fewer than
four octets such as `10.0.0/24` — must be rejected by the schema
validator. `inet:parse_address/1` silently expands them BSD-style
(`10.0.0` → `10.0.0.0`, `10` → `0.0.0.10`), which would otherwise let
an operator quietly cover a different range than intended.
""".
t_invalid_cidr_is_rejected(_Config) ->
    %% Direct compile path: bad input throws with the offending string;
    %% good input still compiles cleanly (IPv6 `::` shorthand included).
    ?assertThrow(
        {invalid_cidr, <<"10.0.0/24">>},
        emqx_utils_ssrf:compile_cidrs([<<"10.0.0/24">>])
    ),
    ?assertThrow(
        {invalid_cidr, <<"10/8">>},
        emqx_utils_ssrf:compile_cidrs([<<"10/8">>])
    ),
    _ = emqx_utils_ssrf:compile_cidrs(
        [<<"10.0.0.0/24">>, <<"::1/128">>, <<"fe80::/10">>]
    ),

    %% Check validation when the CLI loads the policy.
    Hocon = <<
        "rule_engine.ssrf.enable = true\n"
        "rule_engine.ssrf.deny_cidrs = [\"10.0.0/24\"]\n"
    >>,
    ?assertMatch({error, _}, load_configs_merge(Hocon)),
    ?assertMatch(#{enable := false}, ssrf_cache()),
    ok.

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

ssrf_cache() ->
    persistent_term:get(?CACHE_KEY, #{enable => false}).

load_configs_merge(Hocon) ->
    emqx_conf_cli:load_config(?global_ns, Hocon, #{
        mode => merge, log => none, ignore_readonly => false
    }).
