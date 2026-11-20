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
    Metrics = [a, b, c, {slide, d}, {hist, e, [10, 20, 30]}],
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, Metrics),
    %% all the metrics are set to zero at start
    ?assertMatch(
        #{
            rate := #{
                a := #{current := +0.0, max := +0.0, last5m := +0.0},
                b := #{current := +0.0, max := +0.0, last5m := +0.0},
                c := #{current := +0.0, max := +0.0, last5m := +0.0}
            },
            gauges := #{},
            counters := #{
                a := 0,
                b := 0,
                c := 0
            },
            hists := #{
                e := #{
                    bucket_counts := [{10, 0}, {20, 0}, {30, 0}, {infinity, 0}],
                    count := 0,
                    sum := 0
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
            rate := #{
                a := #{current := CurrA, max := MaxA, last5m := _},
                b := #{current := CurrB, max := MaxB, last5m := _},
                c := #{current := CurrC, max := MaxC, last5m := _}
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
            ?assert(CurrB > 0),
            ?assert(CurrC > 0),
            ?assert(MaxA > 0),
            ?assert(MaxB > 0),
            ?assert(MaxC > 0),
            ?assert(Inflight == 12),
            ?assert(Queuing == 9),
            ?assertNot(maps:is_key(d, Counters))
        }
    ),
    ok = emqx_metrics_worker:clear_metrics(?NAME, Id).

t_clear_metrics(_Config) ->
    Metrics = [a, b, c, {hist, e, [10, 20, 30]}],
    Id = <<"testid">>,
    ?assertEqual(#{}, emqx_metrics_worker:get_rates(?NAME, Id)),
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, Metrics, []),
    ?assertEqual(#{}, emqx_metrics_worker:get_rates(?NAME, Id)),
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, Metrics),
    ?assertMatch(
        #{
            rate := #{
                a := #{current := +0.0, max := +0.0, last5m := +0.0},
                b := #{current := +0.0, max := +0.0, last5m := +0.0},
                c := #{current := +0.0, max := +0.0, last5m := +0.0}
            },
            gauges := #{},
            slides := #{},
            counters := #{
                a := 0,
                b := 0,
                c := 0
            },
            hists := #{
                e := #{}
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
        #{
            counters => #{},
            gauges => #{},
            rate => #{},
            slides => #{},
            hists => #{}
        },
        emqx_metrics_worker:get_metrics(?NAME, Id)
    ),
    ok.

t_reset_metrics(_) ->
    Metrics = [a, b, c, {slide, d}, {hist, e, [10, 20, 30]}],
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, Metrics),
    %% all the metrics are set to zero at start
    ?assertMatch(
        #{
            rate := #{
                a := #{current := +0.0, max := +0.0, last5m := +0.0},
                b := #{current := +0.0, max := +0.0, last5m := +0.0},
                c := #{current := +0.0, max := +0.0, last5m := +0.0}
            },
            gauges := #{},
            counters := #{
                a := 0,
                b := 0,
                c := 0
            },
            slides := #{
                d := #{n_samples := 0, last5m := 0, current := 0}
            },
            hists := #{
                e := #{
                    bucket_counts := [{10, 0}, {20, 0}, {30, 0}, {infinity, 0}],
                    count := 0,
                    sum := 0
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
    ?LET(
        #{
            rate := #{
                a := #{current := CurrA, max := MaxA, last5m := _},
                b := #{current := CurrB, max := MaxB, last5m := _},
                c := #{current := CurrC, max := MaxC, last5m := _}
            },
            gauges := Gauges,
            counters := #{
                a := 0,
                b := 0,
                c := 0
            },
            slides := #{
                d := #{n_samples := 0, last5m := 0, current := 0}
            },
            hists := #{
                e := #{
                    bucket_counts := [{10, 0}, {20, 0}, {30, 0}, {infinity, 0}],
                    count := 0,
                    sum := 0
                }
            }
        },
        emqx_metrics_worker:get_metrics(?NAME, Id),
        {
            ?assert(CurrA == 0),
            ?assert(CurrB == 0),
            ?assert(CurrC == 0),
            ?assert(MaxA == 0),
            ?assert(MaxB == 0),
            ?assert(MaxC == 0),
            ?assertEqual(#{}, Gauges)
        }
    ),
    ok = emqx_metrics_worker:clear_metrics(?NAME, Id).

t_get_metrics_2(_) ->
    Metrics = [a, b, c, {slide, d}],
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(
        ?NAME,
        Id,
        Metrics,
        [a]
    ),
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

t_recreate_metrics(_) ->
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [a, {slide, b}, {hist, c, [10, 20, 30]}]),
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
    %% we create the metrics again, to add some counters
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [
        a, {slide, b}, {hist, c, [10, 20, 30]}, d, e, {slide, f}, {hist, g, [10, 20, 30, 40]}
    ]),
    ok = emqx_metrics_worker:inc(?NAME, Id, d),
    ok = emqx_metrics_worker:inc(?NAME, Id, e),
    ok = emqx_metrics_worker:observe(?NAME, Id, f, 10),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, g, 10),
    ?assertMatch(
        #{
            rate := R = #{
                a := #{current := _, max := _, last5m := _},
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
                b := #{n_samples := _},
                f := #{n_samples := _}
            },
            hists := #{
                c := #{count := 0},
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
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [a, b]),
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
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [a]),
    Check(?NAME, <<"missing">>),
    ok = emqx_metrics_worker:clear_metrics(?NAME, Id),
    Check(?NAME, Id).

-doc """
Verifies recreation when metric indexes move and histogram bucket counts change.
* Counter values are preserved by name and restored at their new indexes.
* Slides are reset, accepting the loss of current-interval samples.
* Histograms are reset because their bucket definitions may change, and consumers
  must handle that reset.
Subsequent reads and writes use the new indexes for those metric types.
""".
t_recreate_metrics_reordered(_) ->
    Id = <<"testid">>,
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [a, {slide, s}, {hist, h, [10]}, b]),
    ok = emqx_metrics_worker:set(?NAME, Id, a, 11),
    ok = emqx_metrics_worker:set(?NAME, Id, b, 22),
    ok = emqx_metrics_worker:observe(?NAME, Id, s, 100),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, h, 100),
    %% Move every metric and change histogram size to exercise the replacement indexes.
    ok = emqx_metrics_worker:create_metrics(?NAME, Id, [b, {hist, h, [5, 10]}, {slide, s}, a]),
    ?assertEqual(#{a => 11, b => 22}, emqx_metrics_worker:get_counters(?NAME, Id)),
    ?assertMatch(#{s := #{current := 0}}, emqx_metrics_worker:get_slides(?NAME, Id)),
    ?assertMatch(#{h := #{count := 0, sum := 0}}, emqx_metrics_worker:get_hists(?NAME, Id)),
    ok = emqx_metrics_worker:inc(?NAME, Id, a, 3),
    ok = emqx_metrics_worker:set(?NAME, Id, b, 44),
    ok = emqx_metrics_worker:observe(?NAME, Id, s, 20),
    ok = emqx_metrics_worker:observe_hist(?NAME, Id, h, 7),
    ?assertEqual(14, emqx_metrics_worker:get(?NAME, Id, a)),
    ?assertEqual(44, emqx_metrics_worker:get(?NAME, Id, b)),
    ?assertEqual(#{s => 20}, emqx_metrics_worker:get_slides(?NAME, Id, 5)),
    ?assertEqual(
        #{h => #{bucket_counts => [{5, 0}, {10, 1}, {infinity, 1}], count => 1, sum => 7}},
        emqx_metrics_worker:get_hists(?NAME, Id)
    ).

t_inc_matched(_) ->
    Metrics = ['rules.matched'],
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
    ok = emqx_metrics_worker:create_metrics(?NAME, <<"rule1">>, ['rules.matched']),
    ok = emqx_metrics_worker:create_metrics(?NAME, <<"rule:2">>, ['rules.matched']),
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
    Id = <<"some id">>,
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, Metric, 2),

    ?assertEqual(#{queuing => 2}, emqx_metrics_worker:get_gauges(?NAME, Id)),
    ?assertEqual(#{}, emqx_metrics_worker:get_gauges(?NAME, unknown)),

    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, Metric, 3),
    ?assertEqual(#{queuing => 5}, emqx_metrics_worker:get_gauges(?NAME, Id)),

    AnotherMetric = 'inflight',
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
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, Metric, 2),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id1, Metric, 3),
    ok = emqx_metrics_worker:set_gauge(?NAME, Id, worker_id0, AnotherMetric, 10),
    ok = emqx_metrics_worker:set_gauge(?NAME, AnotherId, worker_id1, AnotherMetric, 10),
    ?assertEqual(#{queuing => 5, inflight => 10}, emqx_metrics_worker:get_gauges(?NAME, Id)),

    ?assertEqual(ok, emqx_metrics_worker:delete_gauges(?NAME, Id)),

    ?assertEqual(#{}, emqx_metrics_worker:get_gauges(?NAME, Id)),
    ?assertEqual(#{inflight => 10}, emqx_metrics_worker:get_gauges(?NAME, AnotherId)),

    ok.

t_shift_gauge(_Config) ->
    Metric = 'queueing',
    Id = <<"some id">>,
    AnotherId = <<"another id">>,

    %% unknown handler name (inexistent table)
    ?assertEqual(
        ok, emqx_metrics_worker:shift_gauge(unknown_name, unknown_id, worker_id0, Metric, 2)
    ),
    ?assertEqual(0, emqx_metrics_worker:get_gauge(unknown_name, unknown_id, Metric)),

    %% empty resource id
    ?assertEqual(ok, emqx_metrics_worker:shift_gauge(?NAME, Id, worker_id0, Metric, 2)),
    ?assertEqual(ok, emqx_metrics_worker:shift_gauge(?NAME, AnotherId, worker_id0, Metric, 2)),
    ?assertEqual(2, emqx_metrics_worker:get_gauge(?NAME, Id, Metric)),
    ?assertEqual(2, emqx_metrics_worker:get_gauge(?NAME, AnotherId, Metric)),

    ?assertEqual(ok, emqx_metrics_worker:shift_gauge(?NAME, Id, worker_id0, Metric, 3)),
    ?assertEqual(5, emqx_metrics_worker:get_gauge(?NAME, Id, Metric)),

    ?assertEqual(ok, emqx_metrics_worker:shift_gauge(?NAME, Id, worker_id1, Metric, 10)),
    ?assertEqual(15, emqx_metrics_worker:get_gauge(?NAME, Id, Metric)),

    ?assertEqual(ok, emqx_metrics_worker:shift_gauge(?NAME, Id, worker_id1, Metric, -4)),
    ?assertEqual(11, emqx_metrics_worker:get_gauge(?NAME, Id, Metric)),

    ?assertEqual(2, emqx_metrics_worker:get_gauge(?NAME, AnotherId, Metric)),

    ok.

%% Tests that check the behavior of `ensure_metrics'.
t_ensure_metrics(_Config) ->
    Id1 = <<"id1">>,
    Metrics1 = [
        c1,
        {counter, c2},
        c3,
        {slide, s1},
        {slide, s2},
        {hist, h1, [10, 20, 30]},
        {hist, h2, [10, 20, 30, 40]}
    ],
    RateMetrics1 = [c2, c3],
    %% Behaves as `create_metrics' if absent
    ?assertEqual(
        {ok, created},
        emqx_metrics_worker:ensure_metrics(?NAME, Id1, Metrics1, RateMetrics1)
    ),
    ?assertMatch(
        #{
            counters := #{c1 := _, c2 := _, c3 := _},
            rate := #{c2 := _, c3 := _},
            gauges := #{},
            slides := #{s1 := _, s2 := _},
            hists := #{h1 := _, h2 := _}
        },
        emqx_metrics_worker:get_metrics(?NAME, Id1)
    ),
    %% Does nothing if everything is in place
    ?assertEqual(
        {ok, already_created},
        emqx_metrics_worker:ensure_metrics(?NAME, Id1, Metrics1, RateMetrics1)
    ),
    ?assertMatch(
        #{
            counters := #{c1 := _, c2 := _, c3 := _},
            rate := #{c2 := _, c3 := _},
            gauges := #{},
            slides := #{s1 := _, s2 := _},
            hists := #{h1 := _, h2 := _}
        },
        emqx_metrics_worker:get_metrics(?NAME, Id1)
    ),

    %% Does nothing if asked to ensure a subset of existing metrics
    Metrics2 = [c1],
    RateMetrics2 = [c3],
    ?assertEqual(
        {ok, already_created},
        emqx_metrics_worker:ensure_metrics(?NAME, Id1, Metrics2, RateMetrics2)
    ),
    ?assertEqual(
        {ok, already_created},
        emqx_metrics_worker:ensure_metrics(?NAME, Id1, [], [])
    ),
    ?assertMatch(
        #{
            counters := #{c1 := _, c2 := _, c3 := _},
            rate := #{c2 := _, c3 := _},
            gauges := #{},
            slides := #{s1 := _, s2 := _},
            hists := #{h1 := _, h2 := _}
        },
        emqx_metrics_worker:get_metrics(?NAME, Id1)
    ),

    %% If we have an initially smaller set of metrics, `ensure_metrics' will behave as
    %% `create_metrics' if one is missing.
    Id2 = <<"id2">>,
    lists:foreach(
        fun(
            #{remove_from_metrics := RemoveFromMetrics, remove_from_rates := RemoveFromRates} = Ctx
        ) ->
            ok = emqx_metrics_worker:clear_metrics(?NAME, Id2),
            Metrics3 = Metrics1 -- RemoveFromMetrics,
            RateMetrics3 = RateMetrics1 -- RemoveFromRates,
            ok = emqx_metrics_worker:create_metrics(?NAME, Id2, Metrics3, RateMetrics3),
            ?assertEqual(
                {ok, created},
                emqx_metrics_worker:ensure_metrics(?NAME, Id2, Metrics1, RateMetrics1),
                Ctx
            ),
            ?assertMatch(
                #{
                    counters := #{c1 := _, c2 := _, c3 := _},
                    rate := #{c2 := _, c3 := _},
                    gauges := #{},
                    slides := #{s1 := _, s2 := _},
                    hists := #{h1 := _, h2 := _}
                },
                emqx_metrics_worker:get_metrics(?NAME, Id2)
            ),
            ok
        end,
        [
            #{
                remove_from_metrics => [c1],
                remove_from_rates => []
            },
            #{
                remove_from_metrics => [{counter, c2}],
                remove_from_rates => [c2]
            },
            #{
                remove_from_metrics => [{slide, s2}],
                remove_from_rates => []
            },
            #{
                remove_from_metrics => [{hist, h2, [10, 20, 30, 40]}],
                remove_from_rates => []
            },
            #{
                remove_from_metrics => [],
                remove_from_rates => RateMetrics1
            }
        ]
    ),
    ok.

%% Verifies that we don't crash if name, id or metric cannot be found when increasing or
%% setting metrics.  Instead, we throw an error with more detailed context.
t_unknown_metrics(_TCConfig) ->
    Metrics = [a],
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
