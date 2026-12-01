%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(emqx_metrics_worker_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

all() ->
    emqx_common_test_helpers:all(?MODULE).

suite() ->
    [{ct_hooks, [cth_surefire]}, {timetrap, {seconds, 30}}].

-define(NAME, ?MODULE).

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(_, Config) ->
    {ok, _} = emqx_metrics_worker:start_link(?NAME),
    Config.

end_per_testcase(_, _Config) ->
    ok = emqx_metrics_worker:stop(?NAME),
    ok.

t_get_metrics(_) ->
    Metrics = [
        {counter, a, [rate]},
        {counter, b},
        {counter, c, []},
        {slide, d},
        {hist, e, [10, 20, 30]},
        {gauge, inflight},
        {gauge, queuing}
    ],
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, Metrics),
    %% all the metrics are set to zero at start
    ?assertEqual(
        #{
            rate => #{
                a => #{current => +0.0, max => +0.0, last5m => +0.0}
            },
            gauges => #{},
            counters => #{
                a => 0,
                b => 0,
                c => 0
            },
            slides => #{
                d => #{n_samples => 0, current => 0, last5m => 0}
            },
            hists => #{
                e => #{
                    bucket_counts => [{10, 0}, {20, 0}, {30, 0}, {infinity, 0}],
                    count => 0,
                    sum => 0
                }
            }
        },
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok = emqx_metrics_worker:inc(?NAME, Id, a),
    ok = emqx_metrics_worker:inc(?NAME, Id, b),
    ok = emqx_metrics_worker:inc(?NAME, Id, c),
    ok = emqx_metrics_worker:inc(?NAME, Id, c),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, inflight, 5),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, inflight, 7),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id2, queuing, 9),
    ok = emqx_metrics_worker:observe(?NAME, Id, d, 10),
    ok = emqx_metrics_worker:observe(?NAME, Id, d, 30),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, e, 10),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, e, 20),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, e, 30),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, e, 40),
    ct:sleep(1500),
    ?LET(
        #{
            rate := Rates = #{
                a := #{current := CurrA, max := MaxA, last5m := _}
            },
            gauges := #{
                inflight := Inflight,
                queuing := Queuing
            },
            counters := #{
                a := 1,
                b := 1,
                c := 2
            } = Counters,
            slides := #{
                d := #{n_samples := 2, last5m := 20, current := _}
            },
            hists := #{
                e := #{
                    bucket_counts := [{10, 1}, {20, 2}, {30, 3}, {infinity, 4}],
                    count := 4,
                    sum := 100
                }
            }
        },
        emqx_metrics_worker:get_metrics(?NAME, Id),
        {
            ?assert(CurrA > 0),
            ?assert(MaxA > 0),
            ?assertEqual([a], maps:keys(Rates)),
            ?assert(Inflight == 12),
            ?assert(Queuing == 9),
            ?assertNot(maps:is_key(d, Counters))
        }
    ),
    ok = emqx_metrics_worker:clear_metrics(?NAME, Id).

t_clear_metrics(_Config) ->
    Metrics = [
        {counter, a, [rate]},
        {counter, b},
        {counter, c, []},
        {hist, e, [10, 20, 30]},
        {gauge, inflight},
        {gauge, queuing}
    ],
    Id = <<"testid">>,
    ?assertEqual(
        #{rate => #{}, counters => #{}, gauges => #{}, slides => #{}, hists => #{}},
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, []),
    ?assertEqual(
        #{rate => #{}, counters => #{}, gauges => #{}, slides => #{}, hists => #{}},
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, Metrics),
    ?assertEqual(
        #{
            rate => #{
                a => #{current => +0.0, max => +0.0, last5m => +0.0}
            },
            gauges => #{},
            slides => #{},
            counters => #{
                a => 0,
                b => 0,
                c => 0
            },
            hists => #{
                e => #{
                    bucket_counts => [{10, 0}, {20, 0}, {30, 0}, {infinity, 0}],
                    count => 0,
                    sum => 0
                }
            }
        },
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok = emqx_metrics_worker:inc(?NAME, Id, a),
    ok = emqx_metrics_worker:inc(?NAME, Id, b),
    ok = emqx_metrics_worker:inc(?NAME, Id, c),
    ok = emqx_metrics_worker:inc(?NAME, Id, c),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, inflight, 5),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, inflight, 7),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id2, queuing, 9),
    ct:sleep(1500),
    ok = emqx_metrics_worker:clear_metrics(?NAME, Id),
    ?assertEqual(
        #{rate => #{}, counters => #{}, gauges => #{}, slides => #{}, hists => #{}},
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok.

t_reset_metrics(_) ->
    Metrics = [
        {counter, a, [rate]},
        {counter, b},
        {counter, c, []},
        {slide, d},
        {hist, e, [10, 20, 30]},
        {gauge, inflight},
        {gauge, queuing}
    ],
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, Metrics),
    ?assertEqual(
        #{
            rate => #{
                a => #{current => +0.0, max => +0.0, last5m => +0.0}
            },
            gauges => #{},
            counters => #{
                a => 0,
                b => 0,
                c => 0
            },
            slides => #{
                d => #{n_samples => 0, last5m => 0, current => 0}
            },
            hists => #{
                e => #{
                    bucket_counts => [{10, 0}, {20, 0}, {30, 0}, {infinity, 0}],
                    count => 0,
                    sum => 0
                }
            }
        },
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok = emqx_metrics_worker:inc(?NAME, Id, a),
    ok = emqx_metrics_worker:inc(?NAME, Id, b),
    ok = emqx_metrics_worker:inc(?NAME, Id, c),
    ok = emqx_metrics_worker:inc(?NAME, Id, c),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, inflight, 5),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, inflight, 7),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id2, queuing, 9),
    ok = emqx_metrics_worker:observe(?NAME, Id, d, 100),
    ok = emqx_metrics_worker:observe(?NAME, Id, d, 200),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, e, 10),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, e, 20),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, e, 30),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, e, 40),
    ct:sleep(1500),
    ?assertMatch(
        #{d := #{n_samples := 2}}, emqx_metrics_worker:get_slides(?NAME, <<"testid">>)
    ),
    ok = emqx_metrics_worker:reset_metrics(?NAME, Id),
    ?assertEqual(
        #{
            rate => #{
                a => #{current => +0.0, max => +0.0, last5m => +0.0}
            },
            gauges => #{},
            counters => #{
                a => 0,
                b => 0,
                c => 0
            },
            slides => #{
                d => #{n_samples => 0, last5m => 0, current => 0}
            },
            hists => #{
                e => #{
                    bucket_counts => [{10, 0}, {20, 0}, {30, 0}, {infinity, 0}],
                    count => 0,
                    sum => 0
                }
            }
        },
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok = emqx_metrics_worker:clear_metrics(?NAME, Id).

t_get_metrics_2(_) ->
    Metrics = [
        {counter, a, [rate]},
        {counter, b},
        {counter, c},
        {slide, d},
        {gauge, inflight},
        {gauge, queuing}
    ],
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, Metrics),
    ok = emqx_metrics_worker:inc(?NAME, Id, a),
    ok = emqx_metrics_worker:inc(?NAME, Id, b),
    ok = emqx_metrics_worker:inc(?NAME, Id, c),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, inflight, 5),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, inflight, 7),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id2, queuing, 9),
    ?assertMatch(
        #{
            rate := Rate = #{
                a := #{current := _, max := _, last5m := _}
            },
            gauges := #{},
            counters := #{
                a := 1,
                b := 1,
                c := 1
            }
        } when map_size(Rate) =:= 1,
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok = emqx_metrics_worker:clear_metrics(?NAME, Id).

-doc "Adding metrics preserves counters, rates, observations and gauges.".
t_add_metrics(_) ->
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [
        {counter, a, [rate]},
        {slide, b},
        {hist, c, [10, 20, 30]},
        {gauge, inflight},
        {gauge, queuing}
    ]),
    ok = emqx_metrics_worker:inc(?NAME, Id, a),
    ok = emqx_metrics_worker:observe(?NAME, Id, b, 10),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, c, 10),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, inflight, 5),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, inflight, 7),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id2, queuing, 9),
    ?assertMatch(
        #{
            rate := R = #{
                a := #{current := _, max := _, last5m := _}
            },
            gauges := #{
                inflight := 12,
                queuing := 9
            },
            counters := C = #{
                a := 1
            },
            slides := #{
                b := #{n_samples := _}
            },
            hists := #{
                c := #{
                    count := 1
                }
            }
        } when map_size(R) == 1 andalso map_size(C) == 1,
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ct:sleep(1500),
    #{a := #{max := 1.0}} = emqx_metrics_worker:get_rates(?NAME, Id),
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [
        {counter, d, [rate]},
        {counter, e, [rate]},
        {slide, f},
        {hist, g, [10, 20, 30, 40]}
    ]),
    %% The original metrics use one counter slot, two slide slots and five histogram slots.
    ?assertEqual(1, emqx_metrics_worker:get(?NAME, Id, 1)),
    ?assertEqual(0, emqx_metrics_worker:get(?NAME, Id, 9)),
    ok = emqx_metrics_worker:inc(?NAME, Id, d),
    ok = emqx_metrics_worker:inc(?NAME, Id, e),
    ok = emqx_metrics_worker:observe(?NAME, Id, f, 10),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, g, 10),
    ?assertMatch(
        #{
            rate := R = #{
                a := #{current := _, max := 1.0, last5m := _},
                d := #{current := _, max := _, last5m := _},
                e := #{current := _, max := _, last5m := _}
            },
            gauges := #{
                inflight := 12,
                queuing := 9
            },
            counters := C = #{
                a := 1, d := 1, e := 1
            },
            slides := #{
                b := #{n_samples := 1},
                f := #{n_samples := _}
            },
            hists := #{
                c := #{count := 1},
                g := #{count := 1}
            }
        } when map_size(R) == 3 andalso map_size(C) == 3,
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok = emqx_metrics_worker:clear_metrics(?NAME, Id).

-doc """
* Named, indexed and bulk reads agree after setting and incrementing counters.
* Unknown metric names and invalid indexes retain their errors.
""".
t_counter_access(_) ->
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [{counter, a}, {counter, b}]),
    ok = emqx_metrics_worker:set(?NAME, Id, a, 42),
    ok = emqx_metrics_worker:inc(?NAME, Id, a, -5),
    ok = emqx_metrics_worker:set(?NAME, Id, b, 11),
    ?assertEqual(37, emqx_metrics_worker:get(?NAME, Id, a)),
    ?assertEqual(37, emqx_metrics_worker:get(?NAME, Id, 1)),
    ?assertEqual(11, emqx_metrics_worker:get(?NAME, Id, 2)),
    ?assertEqual(#{a => 37, b => 11}, emqx_metrics_worker:get_counters(?NAME, Id)),
    ?assertError({badkey, unknown_metric}, emqx_metrics_worker:get(?NAME, Id, unknown_metric)),
    ?assertError(badarg, emqx_metrics_worker:get(?NAME, Id, 0)).

-doc """
Reads return zero or an empty map when the handler or metric ID is absent, including
before metrics are created and after they are cleared.
""".
t_missing_counter_reads(_) ->
    Id = <<"testid">>,
    Check = fun(Name, MissingId) ->
        ?assertEqual(0, emqx_metrics_worker:get(Name, MissingId, a)),
        ?assertEqual(0, emqx_metrics_worker:get(Name, MissingId, 1)),
        ?assertEqual(#{}, emqx_metrics_worker:get_counters(Name, MissingId)),
        ?assertNot(emqx_metrics_worker:has_metrics(Name, MissingId))
    end,
    Check(unknown_name, Id),
    Check(?NAME, Id),
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [{counter, a}]),
    Check(?NAME, <<"missing">>),
    ok = emqx_metrics_worker:clear_metrics(?NAME, Id),
    Check(?NAME, Id).

-doc "Conflicting definitions leave existing metrics and values intact.".
t_conflicting_metrics(_) ->
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [
        {counter, a},
        {hist, h, [10, 5]},
        {gauge, g}
    ]),
    ok = emqx_metrics_worker:set(?NAME, Id, a, 11),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, h, 7),
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [{hist, h, [5, 10]}, {counter, a}]),
    ?assertEqual(
        {error, {conflict, a}},
        emqx_metrics_worker:create_metrics(?NAME, Id, [{counter, new_counter}, {counter, a, [rate]}])
    ),
    ?assertEqual(
        {error, {conflict, h}},
        emqx_metrics_worker:create_metrics(?NAME, Id, [{hist, h, [10]}])
    ),
    ?assertEqual(
        {error, {conflict, g}},
        emqx_metrics_worker:create_metrics(?NAME, Id, [{counter, g}])
    ),
    ?assertEqual(
        {error, {conflict, duplicate}},
        emqx_metrics_worker:create_metrics(?NAME, Id, [
            {counter, duplicate}, {counter, duplicate, [rate]}
        ])
    ),
    ?assertEqual(#{a => 11}, emqx_metrics_worker:get_counters(?NAME, Id)),
    ?assertEqual(
        #{h => #{bucket_counts => [{5, 0}, {10, 1}, {infinity, 1}], count => 1, sum => 7}},
        emqx_metrics_worker:get_hists(?NAME, Id)
    ).

t_inc_matched(_) ->
    Metrics = [{counter, 'rules.matched'}],
    ok = emqx_metrics_worker:create_metrics(?NAME, <<"rule1">>, Metrics),
    ok = emqx_metrics_worker:create_metrics(?NAME, <<"rule2">>, Metrics),
    ok = emqx_metrics_worker:inc(?NAME, <<"rule1">>, 'rules.matched'),
    ok = emqx_metrics_worker:inc(?NAME, <<"rule2">>, 'rules.matched'),
    ok = emqx_metrics_worker:inc(?NAME, <<"rule2">>, 'rules.matched'),
    ?assertEqual(1, emqx_metrics_worker:get(?NAME, <<"rule1">>, 'rules.matched')),
    ?assertEqual(2, emqx_metrics_worker:get(?NAME, <<"rule2">>, 'rules.matched')),
    ?assertEqual(0, emqx_metrics_worker:get(?NAME, <<"rule3">>, 'rules.matched')),
    ok = emqx_metrics_worker:clear_metrics(?NAME, <<"rule1">>),
    ok = emqx_metrics_worker:clear_metrics(?NAME, <<"rule2">>).

t_rate(_) ->
    ok = emqx_metrics_worker:create_metrics(?NAME, <<"rule1">>, [
        {counter, 'rules.matched', [rate]}
    ]),
    ok = emqx_metrics_worker:create_metrics(?NAME, <<"rule:2">>, [
        {counter, 'rules.matched', [rate]}
    ]),
    ok = emqx_metrics_worker:inc(?NAME, <<"rule1">>, 'rules.matched'),
    ok = emqx_metrics_worker:inc(?NAME, <<"rule1">>, 'rules.matched'),
    ok = emqx_metrics_worker:inc(?NAME, <<"rule:2">>, 'rules.matched'),
    ?assertEqual(2, emqx_metrics_worker:get(?NAME, <<"rule1">>, 'rules.matched')),
    %% Rates should be sampled 1 time:
    ct:sleep(1100),
    ?LET(
        #{'rules.matched' := #{max := Max, current := Current, last5m := Last5Min} = Rate},
        emqx_metrics_worker:get_rates(?NAME, <<"rule1">>),
        ?assert(
            (Max == 2.0) andalso (Current == 2.0) andalso (Last5Min == 2.0),
            Rate
        )
    ),
    %% Rates should be sampled 2 more times:
    ct:sleep(2200),
    %% Moving average dips below 1.0:
    ?LET(
        #{'rules.matched' := Rate = #{max := Max, current := Current, last5m := Last5Min}},
        emqx_metrics_worker:get_rates(?NAME, <<"rule1">>),
        ?assert(
            (Max =< 2.0) andalso (Current == 0.0) andalso (Last5Min =< 1.0),
            Rate
        )
    ),
    ok = emqx_metrics_worker:clear_metrics(?NAME, <<"rule1">>),
    ok = emqx_metrics_worker:clear_metrics(?NAME, <<"rule:2">>).

t_get_gauge(_Config) ->
    Metric = 'queueing',
    %% unknown handler name (inexistent table)
    ?assertEqual(0, emqx_metrics_worker:get_gauge(unknown_name, unknown_id, Metric)),
    %% unknown resource id
    ?assertEqual(0, emqx_metrics_worker:get_gauge(?NAME, unknown_id, Metric)),

    Id = <<"some id">>,
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, Metric, 2),
    ?assertEqual(false, emqx_metrics_worker:has_metrics(?NAME, Id)),
    ?assertEqual(0, emqx_metrics_worker:get_gauge(?NAME, Id, Metric)),

    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [{counter, c}]),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, Metric, 2),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, c, 2),
    ?assertEqual(#{}, emqx_metrics_worker:get_gauges(?NAME, Id)),

    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [{gauge, Metric}]),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, Metric, 2),
    ?assertEqual(2, emqx_metrics_worker:get_gauge(?NAME, Id, Metric)),
    ?assertEqual(0, emqx_metrics_worker:get_gauge(?NAME, unknown, Metric)),

    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, Metric, 3),
    ?assertEqual(5, emqx_metrics_worker:get_gauge(?NAME, Id, Metric)),

    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, Metric, 1),
    ?assertEqual(4, emqx_metrics_worker:get_gauge(?NAME, Id, Metric)),

    ?assertEqual(0, emqx_metrics_worker:get_gauge(?NAME, Id, another_metric)),

    ok.

t_get_gauges(_Config) ->
    %% unknown handler name (inexistent table)
    ?assertEqual(#{}, emqx_metrics_worker:get_gauges(unknown_name, unknown_id)),
    %% unknown resource id
    ?assertEqual(#{}, emqx_metrics_worker:get_gauges(?NAME, unknown_id)),

    Metric = 'queuing',
    AnotherMetric = 'inflight',
    Id = <<"some id">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [
        {gauge, Metric},
        {gauge, AnotherMetric}
    ]),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, Metric, 2),

    ?assertEqual(#{queuing => 2}, emqx_metrics_worker:get_gauges(?NAME, Id)),
    ?assertEqual(#{}, emqx_metrics_worker:get_gauges(?NAME, unknown)),

    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, Metric, 3),
    ?assertEqual(#{queuing => 5}, emqx_metrics_worker:get_gauges(?NAME, Id)),

    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, Metric, 1),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, AnotherMetric, 10),
    ?assertEqual(#{queuing => 4, inflight => 10}, emqx_metrics_worker:get_gauges(?NAME, Id)),

    ok.

t_delete_gauge(_Config) ->
    %% unknown handler name (inexistent table)
    ?assertEqual(ok, emqx_metrics_worker:delete_gauges(unknown_name, unknown_id)),
    %% unknown resource id
    ?assertEqual(ok, emqx_metrics_worker:delete_gauges(?NAME, unknown_id)),

    Metric = 'queuing',
    AnotherMetric = 'inflight',
    Id = <<"some id">>,
    AnotherId = <<"another id">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [
        {gauge, Metric},
        {gauge, AnotherMetric}
    ]),
    ok = emqx_metrics_worker:create_metrics(?NAME, AnotherId, [
        {gauge, AnotherMetric}
    ]),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, Metric, 2),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, Metric, 3),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, AnotherMetric, 10),
    ok = emqx_metrics_worker:set_gauge(?NAME, AnotherId, worker_id1, AnotherMetric, 10),
    ?assertEqual(#{queuing => 5, inflight => 10}, emqx_metrics_worker:get_gauges(?NAME, Id)),

    ?assertEqual(ok, emqx_metrics_worker:delete_gauges(?NAME, Id)),

    ?assertEqual(#{}, emqx_metrics_worker:get_gauges(?NAME, Id)),
    ?assertEqual(#{inflight => 10}, emqx_metrics_worker:get_gauges(?NAME, AnotherId)),

    ok.

-doc "Adds missing metrics and accepts equivalent definitions.".
t_create_metrics(_) ->
    Id = <<"id">>,
    ?assertError(function_clause, emqx_metrics_worker:create_metrics(?NAME, Id, [c1])),
    ?assertEqual(
        ok,
        emqx_metrics_worker:create_metrics(?NAME, Id, [
            {counter, c1}, {counter, c2, [rate]}, {slide, s1}, {counter, c1, []}, {hist, h1}
        ])
    ),
    ?assertEqual(
        ok,
        emqx_metrics_worker:create_metrics(?NAME, Id, [
            {counter, c3, [rate]}, {counter, c1}, {hist, h2, [10]}
        ])
    ),
    ?assertEqual(
        ok,
        emqx_metrics_worker:create_metrics(?NAME, Id, [{counter, c1, []}, {hist, h1}])
    ),
    ?assertEqual(ok, emqx_metrics_worker:create_metrics(?NAME, Id, [])),
    ?assertMatch(
        #{
            counters := #{c1 := 0, c2 := 0, c3 := 0},
            rate := #{c2 := _, c3 := _},
            slides := #{s1 := _},
            hists := #{h1 := _, h2 := _}
        },
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok = emqx_metrics_worker:inc(?NAME, Id, c1),
    ok = emqx_metrics_worker:inc(?NAME, Id, c3),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, h2, 5),
    ok = emqx_metrics_worker:reset_metrics(?NAME, Id),
    ?assertEqual(#{c1 => 0, c2 => 0, c3 => 0}, emqx_metrics_worker:get_counters(?NAME, Id)),
    ?assertMatch(#{h2 := #{count := 0}}, emqx_metrics_worker:get_hists(?NAME, Id)).

%% Verifies that we don't crash if name, id or metric cannot be found when increasing or
%% setting metrics.  Instead, we throw an error with more detailed context.
t_unknown_metrics(_TCConfig) ->
    Metrics = [{counter, a}],
    Id0 = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id0, Metrics),
    lists:foreach(
        fun({Name, Id, Metric}) ->
            ct:pal("~p", [#{name => Name, id => Id, metric => Metric}]),
            Reason =
                case Name of
                    ?NAME when Id == Id0 ->
                        metric_not_found;
                    _ ->
                        no_ref
                end,
            ?assertThrow(
                {failed_to_update_counter, #{
                    action := inc,
                    val := 1,
                    reason := Reason,
                    name := Name,
                    id := Id,
                    metric := Metric
                }},
                emqx_metrics_worker:inc(Name, Id, Metric)
            ),
            ?assertThrow(
                {failed_to_update_counter, #{
                    action := set,
                    val := 0,
                    reason := Reason,
                    name := Name,
                    id := Id,
                    metric := Metric
                }},
                emqx_metrics_worker:set(Name, Id, Metric, 0)
            )
        end,
        [
            {Name, Id, Metric}
         || Name <- [?NAME, unknown_name],
            Id <- [Id0, <<"unknown_id">>],
            Metric <- [a, unknown_metric],
            %% Exclude "happy" case where everything is fine
            not (Name == ?NAME andalso Id == Id0 andalso Metric == a)
        ]
    ),
    ok.
