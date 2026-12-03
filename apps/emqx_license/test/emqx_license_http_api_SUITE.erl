%%--------------------------------------------------------------------
%% Copyright (c) 2022-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_license_http_api_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx_license.hrl").

all() ->
    [{group, legacy}, {group, hardened}].

groups() ->
    Tests = emqx_common_test_helpers:all(?MODULE),
    [{legacy, [], Tests}, {hardened, [], Tests}].

init_per_suite(Config) ->
    emqx_license_test_lib:mock_parser(),
    Config.

end_per_suite(_Config) ->
    emqx_license_test_lib:unmock_parser().

init_per_group(Profile, Config) when Profile =:= legacy; Profile =:= hardened ->
    ok = emqx_common_test_helpers:set_security_profile(Profile),
    Setting = emqx_license_schema:default_setting(),
    Key = emqx_license_test_lib:make_license(#{max_sessions => "100"}),
    LicenseConf = maps:merge(#{key => Key}, Setting),
    Apps = emqx_cth_suite:start(
        [
            emqx,
            emqx_conf,
            {emqx_license, #{
                config => #{
                    license => LicenseConf
                }
            }},
            emqx_management,
            emqx_common_test_http:emqx_dashboard("""
                dashboard {
                    listeners.http { enable = true, bind = 18083 }
                    default_username = "license_admin"
                }
            """)
        ],
        #{work_dir => emqx_cth_suite:work_dir(Profile, Config)}
    ),
    [{suite_apps, Apps}, {security_profile, Profile} | Config].

end_per_group(_Profile, Config) ->
    emqx_cth_suite:stop(?config(suite_apps, Config)),
    emqx_common_test_helpers:clear_security_profile().

init_per_testcase(Case, Config) ->
    ?MODULE:Case({init, Config}).

end_per_testcase(Case, Config) ->
    ?MODULE:Case({'end', Config}),
    ok = reset_license().

%%------------------------------------------------------------------------------
%% Helper fns
%%------------------------------------------------------------------------------

request(Method, Uri, Body) ->
    request(Method, Uri, Body, #{}).

request(Method, Uri, Body, Headers) ->
    emqx_dashboard_api_test_helpers:request(
        <<"license_admin">>, emqx_dashboard_admin:default_password(), Method, Uri, Body, Headers
    ).

uri(Segments) ->
    emqx_dashboard_api_test_helpers:uri(Segments).

get_license() ->
    maps:from_list(emqx_license_checker:dump()).

default_license() ->
    emqx_license_test_lib:make_license(#{max_sessions => "100"}).

reset_license() ->
    {ok, _} = emqx_license:update_key(default_license()),
    Setting = emqx_license_schema:default_setting(),
    Req = maps:from_list([{atom_to_binary(K), V} || {K, V} <- maps:to_list(Setting)]),
    {ok, _} = emqx_license:update_setting(Req),
    ok.

assert_untouched_license() ->
    ?assertMatch(
        #{max_sessions := 100},
        get_license()
    ).

%%------------------------------------------------------------------------------
%% Testcases
%%------------------------------------------------------------------------------

t_license_info({init, Config}) ->
    Config;
t_license_info({'end', _Config}) ->
    ok;
t_license_info(_Config) ->
    Res = request(get, uri(["license"]), []),
    ?assertMatch({ok, 200, _}, Res),
    {ok, 200, Payload} = Res,
    ?assertMatch(
        #{
            <<"customer">> := <<"Foo">>,
            <<"customer_type">> := 11,
            <<"deployment">> := <<"bar-deployment">>,
            <<"email">> := <<"contact@foo.com">>,
            <<"expiry">> := false,
            <<"expiry_at">> := <<"2295-10-27">>,
            <<"max_sessions">> := 100,
            <<"start_at">> := <<"2022-01-11">>,
            <<"type">> := <<"community">>
        },
        emqx_utils_json:decode(Payload)
    ),
    ok.

t_set_default_license({init, Config}) ->
    Config;
t_set_default_license({'end', _Config}) ->
    ok;
t_set_default_license(_Config) ->
    NewKey = <<"default">>,
    Res = request(
        post,
        uri(["license"]),
        #{key => NewKey}
    ),
    ?assertMatch({ok, 200, _}, Res),
    {ok, 200, Payload} = Res,
    %% assert that it's not the string "default" returned
    ?assertMatch(#{<<"customer">> := _}, emqx_utils_json:decode(Payload)),
    ok.

t_set_evaluation_license({init, Config}) ->
    NewKey = <<"evaluation">>,
    Res = request(
        post,
        uri(["license"]),
        #{key => NewKey}
    ),
    ?assertMatch({ok, 200, _}, Res),
    {ok, 200, Payload} = Res,
    ?assertMatch(#{<<"customer">> := _}, emqx_utils_json:decode(Payload)),
    %% mock emqx:cluster_nodes/1 to return 2 nodes to test cluster mode
    meck:new(emqx, [passthrough, no_history]),
    meck:expect(emqx, cluster_nodes, fun(running) -> [node(), node()] end),
    Config;
t_set_evaluation_license({'end', _Config}) ->
    meck:unload(emqx),
    ok;
t_set_evaluation_license(_Config) ->
    %% do not allow setting to "default" license key or any community license key
    Key1 = <<"default">>,
    LType = integer_to_list(?COMMUNITY),
    Key2 = emqx_license_test_lib:make_license(#{max_sessions => "100", license_type => LType}),
    {ok, 400, Message1} = request(post, uri(["license"]), #{key => Key1}),
    {ok, 400, Message2} = request(post, uri(["license"]), #{key => Key2}),
    ?assertEqual(Message1, Message2),
    ?assertEqual(
        #{
            <<"code">> => <<"BAD_REQUEST">>,
            <<"message">> => <<"SINGLE_NODE_LICENSE">>
        },
        emqx_utils_json:decode(Message1)
    ),
    ok.

t_license_upload_key_success({init, Config}) ->
    Config;
t_license_upload_key_success({'end', _Config}) ->
    ok;
t_license_upload_key_success(_Config) ->
    NewKey = emqx_license_test_lib:make_license(#{max_sessions => "999"}),
    Res = request(
        post,
        uri(["license"]),
        #{key => NewKey}
    ),
    ?assertMatch({ok, 200, _}, Res),
    {ok, 200, Payload} = Res,
    ?assertMatch(
        #{
            <<"customer">> := <<"Foo">>,
            <<"customer_type">> := 11,
            <<"deployment">> := <<"bar-deployment">>,
            <<"email">> := <<"contact@foo.com">>,
            <<"expiry">> := false,
            <<"expiry_at">> := <<"2295-10-27">>,
            <<"max_sessions">> := 999,
            <<"start_at">> := <<"2022-01-11">>,
            <<"type">> := <<"community">>
        },
        emqx_utils_json:decode(Payload)
    ),
    ?assertMatch(
        #{max_sessions := 999},
        get_license()
    ),
    ok.

t_license_upload_key_bad_key({init, Config}) ->
    Config;
t_license_upload_key_bad_key({'end', _Config}) ->
    ok;
t_license_upload_key_bad_key(_Config) ->
    BadKey = <<"bad key">>,
    Res = request(
        post,
        uri(["license"]),
        #{key => BadKey}
    ),
    ?assertMatch({ok, 400, _}, Res),
    {ok, 400, Payload} = Res,
    ?assertEqual(
        #{
            <<"code">> => <<"BAD_REQUEST">>,
            <<"message">> => <<"Bad license key, see logs for more details">>
        },
        emqx_utils_json:decode(Payload)
    ),
    assert_untouched_license(),
    ok.

t_license_upload_key_not_json({init, Config}) ->
    Config;
t_license_upload_key_not_json({'end', _Config}) ->
    ok;
t_license_upload_key_not_json(_Config) ->
    Res = request(
        post,
        uri(["license"]),
        <<"">>
    ),
    ?assertMatch({ok, 400, _}, Res),
    {ok, 400, Payload} = Res,
    ?assertEqual(
        #{
            <<"code">> => <<"BAD_REQUEST">>,
            <<"message">> => <<"Invalid request params">>
        },
        emqx_utils_json:decode(Payload)
    ),
    assert_untouched_license(),
    ok.

t_license_setting({init, Config}) ->
    Config;
t_license_setting({'end', _Config}) ->
    ok;
t_license_setting(_Config) ->
    %% get
    GetRes = request(get, uri(["license", "setting"]), []),
    validate_setting(GetRes, <<"75%">>, <<"80%">>),
    %% update
    Low = <<"50%">>,
    High = <<"55%">>,
    UpdateRes = request(put, uri(["license", "setting"]), #{
        <<"connection_low_watermark">> => Low,
        <<"connection_high_watermark">> => High
    }),
    validate_setting(UpdateRes, Low, High),
    ?assertEqual(0.5, emqx_config:get([license, connection_low_watermark])),
    ?assertEqual(0.55, emqx_config:get([license, connection_high_watermark])),

    %% update
    Low1 = <<"50.12%">>,
    High1 = <<"100%">>,
    UpdateRes1 = request(put, uri(["license", "setting"]), #{
        <<"connection_low_watermark">> => Low1,
        <<"connection_high_watermark">> => High1
    }),
    validate_setting(UpdateRes1, Low1, High1),
    ?assertEqual(0.5012, emqx_config:get([license, connection_low_watermark])),
    ?assertEqual(1.0, emqx_config:get([license, connection_high_watermark])),

    %% update bad setting low >= high
    ?assertMatch(
        {ok, 400, _},
        request(put, uri(["license", "setting"]), #{
            <<"connection_low_watermark">> => <<"50%">>,
            <<"connection_high_watermark">> => <<"50%">>
        })
    ),
    ?assertMatch(
        {ok, 400, _},
        request(put, uri(["license", "setting"]), #{
            <<"connection_low_watermark">> => <<"51%">>,
            <<"connection_high_watermark">> => <<"50%">>
        })
    ),
    ok.

t_license_setting_updated_from_cli({init, Config}) ->
    Config;
t_license_setting_updated_from_cli({'end', _Config}) ->
    ok;
t_license_setting_updated_from_cli(_Config) ->
    %% update license from cli
    LicenseValue = binary_to_list(
        emqx_license_test_lib:make_license(#{max_sessions => "201"})
    ),
    _ = emqx_license_cli:license(["update", LicenseValue]),
    ?assertMatch(#{<<"max_sessions">> := 201}, request_dump()),
    ok.

t_license_setting_bc({init, Config}) ->
    Config;
t_license_setting_bc({'end', _Config}) ->
    ok;
t_license_setting_bc(_Config) ->
    %% Create a BC license
    Key = emqx_license_test_lib:make_license(#{
        customer_type => "3",
        max_sessions => "33"
    }),
    Res = request(post, uri(["license"]), #{key => Key}),
    ?assertMatch({ok, 200, _}, Res),
    %% for bc customer, before setting dynamic limit,
    %% the default limit is ?DEFAULT_MAX_SESSIONS_CTYPE3
    ?assertMatch(
        #{
            <<"max_connections">> := ?DEFAULT_MAX_SESSIONS_CTYPE3,
            <<"max_sessions">> := ?DEFAULT_MAX_SESSIONS_CTYPE3
        },
        request_dump()
    ),
    %% get
    GetRes = request(get, uri(["license", "setting"]), []),
    %% also check that the settings return correctly
    validate_setting(GetRes, <<"75%">>, <<"80%">>, 25),
    %% update
    Low = <<"50%">>,
    High = <<"55%">>,
    Settings = #{
        <<"connection_low_watermark">> => Low,
        <<"connection_high_watermark">> => High,
        <<"dynamic_max_connections">> => 26
    },
    UpdateRes = request(put, uri(["license", "setting"]), Settings),
    %% assert it's changed to 26
    validate_setting(UpdateRes, Low, High, 26),
    ?assertMatch(#{<<"max_connections">> := 26}, request_dump()),
    ?assertMatch(#{<<"max_sessions">> := 26}, request_dump()),
    ?assertEqual(26, emqx_config:get([license, dynamic_max_connections])),
    %% Try to set it beyond the limit, it's allowed, but no effect
    Settings2 = Settings#{<<"dynamic_max_connections">> => 99999},
    UpdateRes2 = request(put, uri(["license", "setting"]), Settings2),
    validate_setting(UpdateRes2, Low, High, 99999),
    ?assertMatch(#{<<"max_connections">> := 33}, request_dump()),
    ?assertMatch(#{<<"max_sessions">> := 33}, request_dump()),
    ?assertEqual(99999, emqx_config:get([license, dynamic_max_connections])),
    ok.

request_dump() ->
    {ok, 200, DumpJson} = request(get, uri(["license"]), []),
    emqx_utils_json:decode(DumpJson).

validate_setting(Res, ExpectLow, ExpectHigh) ->
    ?assertMatch({ok, 200, _}, Res),
    {ok, 200, Payload} = Res,
    ?assertMatch(
        #{
            <<"connection_low_watermark">> := ExpectLow,
            <<"connection_high_watermark">> := ExpectHigh
        },
        emqx_utils_json:decode(Payload)
    ).

validate_setting(Res, ExpectLow, ExpectHigh, DynMax) ->
    ?assertMatch({ok, 200, _}, Res),
    {ok, 200, Payload} = Res,
    #{
        <<"connection_low_watermark">> := ExpectLow,
        <<"connection_high_watermark">> := ExpectHigh,
        <<"dynamic_max_connections">> := DynMax
    } =
        emqx_utils_json:decode(Payload).

%%------------------------------------------------------------------------------
%% Session HWM history API tests
%%------------------------------------------------------------------------------

session_hwm_setup(Config) ->
    %% Pin timezone so the period labels are host-independent.
    OrigTz = emqx_config:get([license, high_watermark_timezone], system),
    emqx_config:put([license, high_watermark_timezone], <<"+00:00">>),
    {atomic, ok} = mria:clear_table(emqx_license_session_hwm),
    %% Seed three days across two months so daily and monthly responses differ.
    %% 2026-04-18T00:00:00Z
    ok = emqx_license_session_hwm:observe(1_776_470_400_000, 10),
    ok = emqx_license_session_hwm:sync(),
    %% 2026-04-19T00:00:00Z
    ok = emqx_license_session_hwm:observe(1_776_556_800_000, 20),
    ok = emqx_license_session_hwm:sync(),
    %% 2026-05-01T00:00:00Z
    ok = emqx_license_session_hwm:observe(1_777_593_600_000, 5),
    ok = emqx_license_session_hwm:sync(),
    [{orig_tz, OrigTz} | Config].

session_hwm_teardown(Config) ->
    {atomic, ok} = mria:clear_table(emqx_license_session_hwm),
    emqx_config:put([license, high_watermark_timezone], ?config(orig_tz, Config)),
    ok.

session_hwm_uri(Query) ->
    uri(["license", "session_hwm_history"]) ++ Query.

filter_by_period(Rows, ExpectedPeriods) ->
    [R || R <- Rows, lists:member(maps:get(<<"period">>, R), ExpectedPeriods)].

t_session_hwm_history_default_monthly({init, Config}) ->
    session_hwm_setup(Config);
t_session_hwm_history_default_monthly({'end', Config}) ->
    session_hwm_teardown(Config);
t_session_hwm_history_default_monthly(_Config) ->
    %% No `period` query → defaults to monthly, matching the CLI default.
    {ok, 200, Payload} = request(get, session_hwm_uri(""), []),
    #{<<"period">> := Period, <<"data">> := Rows} = emqx_utils_json:decode(Payload),
    ?assertEqual(<<"monthly">>, Period),
    ?assertMatch(
        [#{<<"period">> := <<"2026-05">>}, #{<<"period">> := <<"2026-04">>}],
        filter_by_period(Rows, [<<"2026-05">>, <<"2026-04">>])
    ).

t_session_hwm_history_monthly({init, Config}) ->
    session_hwm_setup(Config);
t_session_hwm_history_monthly({'end', Config}) ->
    session_hwm_teardown(Config);
t_session_hwm_history_monthly(_Config) ->
    {ok, 200, Payload} = request(get, session_hwm_uri("?period=monthly"), []),
    #{<<"period">> := Period, <<"data">> := Rows} = emqx_utils_json:decode(Payload),
    ?assertEqual(<<"monthly">>, Period),
    ?assertMatch(
        [
            #{<<"period">> := <<"2026-05">>, <<"high_watermark">> := 5},
            #{<<"period">> := <<"2026-04">>, <<"high_watermark">> := 20}
        ],
        filter_by_period(Rows, [<<"2026-05">>, <<"2026-04">>])
    ).

t_session_hwm_history_daily({init, Config}) ->
    session_hwm_setup(Config);
t_session_hwm_history_daily({'end', Config}) ->
    session_hwm_teardown(Config);
t_session_hwm_history_daily(_Config) ->
    {ok, 200, Payload} = request(get, session_hwm_uri("?period=daily"), []),
    #{<<"period">> := Period, <<"data">> := Rows} = emqx_utils_json:decode(Payload),
    ?assertEqual(<<"daily">>, Period),
    ?assertMatch(
        [
            #{<<"period">> := <<"2026-05-01">>, <<"high_watermark">> := 5},
            #{<<"period">> := <<"2026-04-19">>, <<"high_watermark">> := 20},
            #{<<"period">> := <<"2026-04-18">>, <<"high_watermark">> := 10}
        ],
        filter_by_period(Rows, [<<"2026-05-01">>, <<"2026-04-19">>, <<"2026-04-18">>])
    ).

t_session_hwm_history_limit({init, Config}) ->
    session_hwm_setup(Config);
t_session_hwm_history_limit({'end', Config}) ->
    session_hwm_teardown(Config);
t_session_hwm_history_limit(_Config) ->
    {ok, 200, Payload} = request(get, session_hwm_uri("?period=daily&limit=2"), []),
    #{<<"period">> := <<"daily">>, <<"count">> := Count, <<"data">> := Rows} =
        emqx_utils_json:decode(Payload),
    ?assertEqual(2, Count),
    ?assertEqual(2, length(Rows)).

%%------------------------------------------------------------------------------
%% TPS HWM history API tests
%%------------------------------------------------------------------------------

tps_hwm_setup(Config) ->
    %% Pin timezone so the period labels are host-independent.
    OrigTz = emqx_config:get([license, high_watermark_timezone], system),
    emqx_config:put([license, high_watermark_timezone], <<"+00:00">>),
    {atomic, ok} = mria:clear_table(emqx_license_session_hwm),
    %% Seed three days across two months so daily and monthly responses differ.
    %% 2026-04-18T00:00:00Z
    ok = emqx_license_session_hwm:observe(tps, 1_776_470_400_000, 1000),
    ok = emqx_license_session_hwm:sync(),
    %% 2026-04-19T00:00:00Z
    ok = emqx_license_session_hwm:observe(tps, 1_776_556_800_000, 2000),
    ok = emqx_license_session_hwm:sync(),
    %% 2026-05-01T00:00:00Z
    ok = emqx_license_session_hwm:observe(tps, 1_777_593_600_000, 500),
    ok = emqx_license_session_hwm:sync(),
    [{orig_tz, OrigTz} | Config].

tps_hwm_uri(Query) ->
    uri(["license", "tps_hwm_history"]) ++ Query.

-doc "Without a `period` query the TPS history returns monthly peaks.".
t_tps_hwm_history_default_monthly({init, Config}) ->
    tps_hwm_setup(Config);
t_tps_hwm_history_default_monthly({'end', Config}) ->
    session_hwm_teardown(Config);
t_tps_hwm_history_default_monthly(_Config) ->
    {ok, 200, Payload} = request(get, tps_hwm_uri(""), []),
    #{<<"period">> := Period, <<"data">> := Rows} = emqx_utils_json:decode(Payload),
    ?assertEqual(<<"monthly">>, Period),
    ?assertMatch(
        [
            #{<<"period">> := <<"2026-05">>, <<"high_watermark">> := 500},
            #{<<"period">> := <<"2026-04">>, <<"high_watermark">> := 2000}
        ],
        filter_by_period(Rows, [<<"2026-05">>, <<"2026-04">>])
    ).

-doc "`period=daily` returns one TPS row per day, newest first, with the response fields.".
t_tps_hwm_history_daily({init, Config}) ->
    tps_hwm_setup(Config);
t_tps_hwm_history_daily({'end', Config}) ->
    session_hwm_teardown(Config);
t_tps_hwm_history_daily(_Config) ->
    {ok, 200, Payload} = request(get, tps_hwm_uri("?period=daily"), []),
    #{<<"period">> := Period, <<"data">> := Rows} = emqx_utils_json:decode(Payload),
    ?assertEqual(<<"daily">>, Period),
    Seeded = filter_by_period(Rows, [<<"2026-05-01">>, <<"2026-04-19">>, <<"2026-04-18">>]),
    ?assertMatch(
        [
            #{<<"period">> := <<"2026-05-01">>, <<"high_watermark">> := 500},
            #{<<"period">> := <<"2026-04-19">>, <<"high_watermark">> := 2000},
            #{<<"period">> := <<"2026-04-18">>, <<"high_watermark">> := 1000}
        ],
        Seeded
    ),
    ?assertEqual(
        [[<<"high_watermark">>, <<"observed_at">>, <<"period">>]],
        lists:usort([lists:sort(maps:keys(R)) || R <- Seeded])
    ).

-doc "`limit` caps the number of TPS rows.".
t_tps_hwm_history_limit({init, Config}) ->
    tps_hwm_setup(Config);
t_tps_hwm_history_limit({'end', Config}) ->
    session_hwm_teardown(Config);
t_tps_hwm_history_limit(_Config) ->
    {ok, 200, Payload} = request(get, tps_hwm_uri("?period=daily&limit=2"), []),
    #{<<"period">> := <<"daily">>, <<"count">> := Count, <<"data">> := Rows} =
        emqx_utils_json:decode(Payload),
    ?assertEqual(2, Count),
    ?assertEqual(2, length(Rows)).

-doc "An invalid `period` value is rejected with 400.".
t_tps_hwm_history_bad_period({init, Config}) ->
    Config;
t_tps_hwm_history_bad_period({'end', _Config}) ->
    ok;
t_tps_hwm_history_bad_period(_Config) ->
    ?assertMatch({ok, 400, _}, request(get, tps_hwm_uri("?period=yearly"), [])).

-doc "Session and TPS rows share a table, but each endpoint returns only its own rows.".
t_hwm_history_endpoints_independent({init, Config}) ->
    %% Seeds session rows only, on 2026-04-18, 2026-04-19 and 2026-05-01.
    session_hwm_setup(Config);
t_hwm_history_endpoints_independent({'end', Config}) ->
    session_hwm_teardown(Config);
t_hwm_history_endpoints_independent(_Config) ->
    Periods = [<<"2026-05-01">>, <<"2026-04-19">>, <<"2026-04-18">>],
    {ok, 200, TpsPayload} = request(get, tps_hwm_uri("?period=daily"), []),
    #{<<"data">> := TpsRows} = emqx_utils_json:decode(TpsPayload),
    ?assertEqual([], filter_by_period(TpsRows, Periods)),
    {ok, 200, SessionPayload} = request(get, session_hwm_uri("?period=daily"), []),
    #{<<"data">> := SessionRows} = emqx_utils_json:decode(SessionPayload),
    ?assertMatch([_, _, _], filter_by_period(SessionRows, Periods)).
