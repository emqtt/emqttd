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

-module(emqx_metrics_worker).

-moduledoc """
A metrics worker manages metric groups on one node.

Each group is identified by arbitrary ID and its own metric names.
For example, the `rule_metrics` worker has one group per rule, each with its own
`matched` counter.

Metric specs declare four kinds of metrics.

* **Counter** models an integer quantity, such as the number of messages that
  matched a rule. Callers can increment, decrement or set it. Use `rate` option
  to sample its rate of change.
* **Gauge** models a current value contributed by one or more sources, such as
  total queue depth across buffer workers. Each contributor sets its own value,
  and the worker sums their latest values.
* **Slide** models the average of observations within a time window, such as
  the mean operation latency over the last five minutes.
* **Histogram** models the distribution of observed values, such as operation
  latencies. It reports counts at configured bucket boundaries, the total count,
  and the sum of observations.

Metric value writes go directly to storage behind a persistent term managed by
the worker. They raise:
* `{group_not_found, Name, Id}` if the worker or group is absent,
* `{metric_not_found, Name, Id, {Kind, Metric}}` if the metric is undeclared or
   has the wrong kind.

For an absent group, individual counter and gauge reads return zero, and bulk
reads return empty maps. When a group exists but the metrics does not, such
reads raise `{metric_not_found, Name, Id, {Kind, Metric}}`, same as writes.
""".

-elvis([{elvis_style, no_common_caveats_call, disable}]).

-behaviour(gen_server).

-include_lib("stdlib/include/ms_transform.hrl").

%% API functions
-export([
    start_link/1,
    start_link/2,
    stop/1,
    child_spec/1,
    child_spec/2,
    child_spec/3
]).

-export([
    inc/3,
    inc/4,
    observe/4,
    observe_hist/4,
    get/3,
    set/4,
    get_gauge/3,
    set_gauge/5,
    get_gauges/2,
    delete_gauges/2,
    get_rates/2,
    get_slides/2,
    get_slides/3,
    get_hists/2,
    get_counters/2,
    create_metrics/3,
    clear_metrics/2,
    reset_metrics/2,
    has_metrics/2
]).

-export([get_metrics/2]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_info/2,
    handle_cast/2,
    code_change/3,
    terminate/2
]).

-ifndef(TEST).
-define(SECS_5M, 300).
-define(SAMPLING, 10).
-else.
%% Use 5 secs average rate instead of 5 mins in case of testing
-define(SECS_5M, 5).
-define(SAMPLING, 1).
-endif.

%% By default, we suppose that the histograms are used for latency measurement
%% with millisecond precision.
%% We provide the buckets corresponding to the intervals:
%% =<10ms, =<100ms, =<1s, =<5s, =<30s, >30s
-define(DEFAULT_HIST_BUCKETS, [10, 100, 1000, 5000, 30000]).

-export_type([
    worker_name/0,
    metrics/0,
    metric_group/0,
    metric_name/0,
    metric_spec/0,
    gauge_contributor/0
]).

-doc "Locally registered name of the metrics worker that manages the groups.".
-type worker_name() :: atom().

-doc "Identifier of a group within a metrics worker, such as a rule or resource ID.".
-type metric_group() :: binary() | atom().

-doc "Name of one metric within a group.".
-type metric_name() :: atom().

-doc "Caller-supplied key for one contributor to a gauge.".
-type gauge_contributor() :: term().

-type bucket_upper_bound() :: non_neg_integer().
-type hist_bucket_spec() :: [bucket_upper_bound()].
-type counter_spec() :: [rate].

-type metric_full_spec() ::
    {counter, metric_name(), counter_spec()}
    | {gauge, metric_name()}
    | {slide, metric_name()}
    | {hist, metric_name(), hist_bucket_spec()}.

-type metric_spec() ::
    metric_full_spec()
    %% counter w/o rate tracking
    | {counter, metric_name()}
    %% histogram with default buckets
    | {hist, metric_name()}.

-type hist() :: #{
    bucket_counts := [{bucket_upper_bound() | infinity, non_neg_integer()}],
    count := non_neg_integer(),
    sum := non_neg_integer()
}.

-type rate() :: #{
    current := float(),
    max := float(),
    last5m := float()
}.

-type slide_summary() :: #{
    n_samples := non_neg_integer(),
    current := integer(),
    last5m := integer()
}.

-type metrics() :: #{
    counters := #{metric_name() => integer()},
    gauges := #{metric_name() => integer()},
    slides := #{metric_name() => slide_summary()},
    hists := #{metric_name() => hist()},
    rate := #{metric_name() => rate()}
}.

-type init_metrics() :: [{metric_group(), [metric_spec()]}].

-define(PTERM_WORKER(Name), {?MODULE, Name}).

%% How many samples are in the moving average window:
-define(WINSIZE_5M, (?SECS_5M div ?SAMPLING)).
%% Respective ɑ of EWMA approximating simple moving average with this window size:
%% * https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.ewm.html
-define(WINSPAN_5M_EWMA_ALPHA, (2.0 / (1 + ?WINSIZE_5M))).

-record(rate, {
    max = 0 :: number(),
    current = 0 :: number(),
    %% metadata for calculating the avg rate
    tick = 1 :: number(),
    last = 0 :: number(),
    %% 5min moving avg rate, exponentially weighted
    last5m_ewma = 0 :: number()
}).

-record(slide_datapoint, {
    sum :: non_neg_integer(),
    samples :: non_neg_integer(),
    time :: non_neg_integer()
}).

-record(slide, {
    %% Total number of samples through the history
    n_samples = 0 :: non_neg_integer(),
    datapoints = [] :: [#slide_datapoint{}]
}).

-record(group, {
    ref :: counters:counters_ref() | undefined,
    gauge_tab :: ets:tid(),
    nextidx = 1 :: pos_integer(),
    counters = #{} :: #{metric_name() => pos_integer()},
    gauges = #{} :: #{metric_name() => true},
    slides = #{} :: #{metric_name() => pos_integer()},
    hists = #{} :: #{metric_name() => {pos_integer(), hist_bucket_spec()}}
}).

-record(state, {
    name :: worker_name(),
    gauge_tab :: ets:tid(),
    specs = #{} :: #{metric_group() => #{metric_name() => metric_full_spec()}},
    rates = #{} :: #{metric_group() => #{metric_name() => #rate{}}},
    slides = #{} :: #{metric_group() => #{metric_name() => #slide{}}}
}).

%% calls/casts/infos
-record(create_metrics, {id :: metric_group(), metrics :: [metric_full_spec()]}).
-record(delete_metrics, {id :: metric_group()}).
-record(reset_metrics, {id :: metric_group()}).
-record(get_rates, {id :: metric_group()}).
-record(get_slides, {id :: metric_group(), window = undefined :: non_neg_integer() | undefined}).

%%------------------------------------------------------------------------------
%% APIs
%%------------------------------------------------------------------------------

-spec child_spec(worker_name()) -> supervisor:child_spec().
child_spec(Name) ->
    child_spec(emqx_metrics_worker, Name, []).

-spec child_spec(_ChildId :: term(), worker_name()) -> supervisor:child_spec().
child_spec(ChldName, Name) ->
    child_spec(ChldName, Name, []).

-spec child_spec(_ChildId :: term(), worker_name(), init_metrics()) ->
    supervisor:child_spec().
child_spec(ChldName, Name, InitMetrics) ->
    #{
        id => ChldName,
        start => {emqx_metrics_worker, start_link, [Name, InitMetrics]},
        restart => permanent,
        shutdown => 5000,
        type => worker,
        modules => [emqx_metrics_worker]
    }.

-doc """
Create a group or add missing metrics to an existing group.
* Existing metrics keep their indexes and history.
* Existing values are preserved but concurrent writes can be lost if new counters
  are created.
Return `ok` when the requested definitions are installed or already present.
If any name already has a different definition, return a conflict and add nothing.
""".
-spec create_metrics(worker_name(), metric_group(), [metric_spec()]) ->
    ok | {error, {conflict, metric_name()}}.
create_metrics(Name, Id, Metrics) ->
    gen_server:call(Name, #create_metrics{id = Id, metrics = desugar(Metrics)}, infinity).

-doc "Remove the group's metric definitions, values and sampling history.".
-spec clear_metrics(worker_name(), metric_group()) -> ok.
clear_metrics(Name, Id) ->
    gen_server:call(Name, #delete_metrics{id = Id}).

-doc "Clear the group's values and sampling history while keeping its definitions.".
-spec reset_metrics(worker_name(), metric_group()) -> ok.
reset_metrics(Name, Id) ->
    gen_server:call(Name, #reset_metrics{id = Id}).

-spec has_metrics(worker_name(), metric_group()) -> boolean().
has_metrics(Name, Id) ->
    maps:is_key(Id, get_pterm(Name)).

-doc "Read a counter by name or array index.".
-spec get(worker_name(), metric_group(), metric_name() | integer()) -> integer().
get(Name, Id, Metric) ->
    case find_pterm_group(Name, Id) of
        #group{ref = Ref, counters = #{Metric := Index}} when is_atom(Metric) ->
            counters:get(Ref, Index);
        #group{ref = Ref} when is_integer(Metric) ->
            counters:get(Ref, Metric);
        #group{} ->
            error({metric_not_found, Name, Id, {counter, Metric}});
        undefined ->
            0
    end.

-doc """
Return sampled rates for the counters in the group that have rate tracking enabled.
* `current` is the change in the counter divided by the sampling interval in
  seconds.
* `max` is the highest sampled rate since creation or reset, starting at zero.
* `last5m` is an exponentially weighted moving average with a five-minute span,
  initialized from the first sample.

The worker samples every 10 seconds in production and every second in test builds.
""".
-spec get_rates(worker_name(), metric_group()) -> #{metric_name() => rate()}.
get_rates(Name, Id) ->
    gen_server:call(Name, #get_rates{id = Id}).

-doc "Return the values of the declared counters as a map.".
-spec get_counters(worker_name(), metric_group()) -> #{metric_name() => integer()}.
get_counters(Name, Id) ->
    case find_pterm_group(Name, Id) of
        undefined -> #{};
        Group -> read_counters(Group)
    end.

read_counters(#group{ref = Ref, counters = Indexes}) ->
    maps:map(fun(_Metric, Index) -> counters:get(Ref, Index) end, Indexes).

-doc "Return the sampled count and default window averages for each slide.".
-spec get_slides(worker_name(), metric_group()) -> #{metric_name() => slide_summary()}.
get_slides(Name, Id) ->
    gen_server:call(Name, #get_slides{id = Id}).

-doc "Return the average for each slide over a window of the given length in seconds.".
-spec get_slides(worker_name(), metric_group(), non_neg_integer()) -> #{metric_name() => integer()}.
get_slides(Name, Id, Window) ->
    gen_server:call(Name, #get_slides{id = Id, window = Window}).

-doc """
Return the bucket counts, total count, and sum of observations for each histogram
in the group. Return an empty map for a group without histograms.
""".
-spec get_hists(worker_name(), metric_group()) -> #{metric_name() => hist()}.
get_hists(Name, Id) ->
    case find_pterm_group(Name, Id) of
        undefined -> #{};
        Group -> read_hists(Group)
    end.

read_hists(#group{ref = Ref, hists = Indexes}) ->
    maps:map(fun(_Metric, Hist) -> get_hist(Ref, Hist) end, Indexes).

-spec reset_counters(worker_name(), metric_group()) -> ok.
reset_counters(Name, Id) ->
    case get_pterm(Name) of
        #{Id := #group{ref = Ref}} when Ref =/= undefined ->
            #{size := Size} = counters:info(Ref),
            lists:foreach(fun(Idx) -> counters:put(Ref, Idx, 0) end, lists:seq(1, Size));
        #{} ->
            ok
    end.

-spec get_metrics(worker_name(), metric_group()) -> metrics().
get_metrics(Name, Id) ->
    case find_pterm_group(Name, Id) of
        undefined ->
            #{
                rate => #{},
                counters => #{},
                gauges => #{},
                slides => #{},
                hists => #{}
            };
        Group ->
            #{
                rate => get_rates(Name, Id),
                counters => read_counters(Group),
                gauges => read_gauges(Id, Group),
                slides => get_slides(Name, Id),
                hists => read_hists(Group)
            }
    end.

-spec inc(worker_name(), metric_group(), atom()) -> ok.
inc(Name, Id, Metric) ->
    inc(Name, Id, Metric, 1).

-spec inc(worker_name(), metric_group(), metric_name(), integer()) -> ok.
inc(Name, Id, Metric, Val) ->
    case get_pterm_group(Name, Id) of
        #group{ref = CounterRef, counters = #{Metric := Idx}} ->
            counters:add(CounterRef, Idx, Val);
        #group{} ->
            error({metric_not_found, Name, Id, {counter, Metric}})
    end.

%% Set value of counter explicitly, so it can behave as a gauge.
-spec set(worker_name(), metric_group(), metric_name(), integer()) -> ok.
set(Name, Id, Metric, Val) ->
    case get_pterm_group(Name, Id) of
        #group{ref = CounterRef, counters = #{Metric := Idx}} ->
            counters:put(CounterRef, Idx, Val);
        #group{} ->
            error({metric_not_found, Name, Id, {counter, Metric}})
    end.

-doc """
Add a sample to the slide.

A slide is a sliding-window average, which allows to monitor the average of
observed values over time, such as the run time of operations.

```erlang
ok = emqx_metrics_worker:create_metrics(Name, Id, [{slide, a}]),
emqx_metrics_worker:observe(Name, Id, a, 10),
emqx_metrics_worker:observe(Name, Id, a, 30),
#{a := 20} = emqx_metrics_worker:get_slides(Name, Id, _Window = 1).
```

After recording two samples in the current interval, the average is 20.
The worker groups samples by sampling interval and timestamps each group when
it collects it. A read includes the samples collected within the requested
window and any samples still in the current interval. It uses integer division
and returns zero when there are no samples to average.
""".
-spec observe(worker_name(), metric_group(), metric_name(), integer()) -> ok.
observe(Name, Id, Metric, Val) ->
    case get_pterm_group(Name, Id) of
        #group{ref = CRef, slides = #{Metric := Index}} ->
            counters:add(CRef, Index, Val),
            counters:add(CRef, Index + 1, 1);
        #group{} ->
            error({metric_not_found, Name, Id, {slide, Metric}})
    end.

-doc "Record a value in the named histogram.".
-spec observe_hist(worker_name(), metric_group(), metric_name(), integer()) -> ok.
observe_hist(Name, Id, Metric, Val) ->
    case get_pterm_group(Name, Id) of
        #group{ref = CRef, hists = #{Metric := Hist}} ->
            observe_hist(CRef, Hist, Val);
        #group{} ->
            error({metric_not_found, Name, Id, {hist, Metric}})
    end.

observe_hist(CRef, {Index, Buckets}, Val) ->
    %% Update sum:
    counters:add(CRef, Index, Val),
    %% Update bucket counter:
    update_hist_bucket(CRef, Index + 1, Buckets, Val).

update_hist_bucket(CRef, Index, [Bucket | _Rest], Val) when Val =< Bucket ->
    counters:add(CRef, Index, 1);
%% +Inf bucket
update_hist_bucket(CRef, Index, [], _Val) ->
    counters:add(CRef, Index, 1);
update_hist_bucket(CRef, Index, [_Bucket | Rest], Val) ->
    update_hist_bucket(CRef, Index + 1, Rest, Val).

-doc """
Set current value of one contributor for a gauge.
For example, each buffer worker can report its own queue length, and `get_gauge/3`
then sums these values to give the total queue length.
Setting the same contributor's value replaces its previous value.
Metric must be declared as a gauge.
""".
-spec set_gauge(worker_name(), metric_group(), gauge_contributor(), metric_name(), integer()) -> ok.
set_gauge(Name, Id, Contributor, Metric, Val) ->
    case get_pterm_group(Name, Id) of
        #group{gauge_tab = Tab, gauges = #{Metric := true}} ->
            true = ets:insert(Tab, {{Id, Metric, Contributor}, Val}),
            ok;
        #group{} ->
            error({metric_not_found, Name, Id, {gauge, Metric}})
    end.

-doc "Return the sum of the contributed values for a gauge, or zero before any are set.".
-spec get_gauge(worker_name(), metric_group(), metric_name()) -> integer().
get_gauge(Name, Id, Metric) ->
    case find_pterm_group(Name, Id) of
        #group{gauge_tab = Table, gauges = #{Metric := true}} ->
            MatchSpec =
                ets:fun2ms(
                    fun({{Id0, Metric0, _Contributor}, Val}) when Id0 =:= Id, Metric0 =:= Metric ->
                        Val
                    end
                ),
            lists:sum(ets:select(Table, MatchSpec));
        #group{} ->
            error({metric_not_found, Name, Id, {gauge, Metric}});
        undefined ->
            0
    end.

-doc """
Return the sum for each declared gauge, using zero if no values have been set.
Return an empty map for a group without gauges.
""".
-spec get_gauges(worker_name(), metric_group()) -> #{metric_name() => integer()}.
get_gauges(Name, Id) ->
    case find_pterm_group(Name, Id) of
        undefined -> #{};
        Group -> read_gauges(Id, Group)
    end.

read_gauges(Id, #group{gauge_tab = Tab, gauges = Gauges}) when map_size(Gauges) > 0 ->
    MatchSpec =
        ets:fun2ms(
            fun({{Id0, Metric, _Contributor}, Val}) when Id0 =:= Id ->
                {Metric, Val}
            end
        ),
    lists:foldl(
        fun({Metric, Val}, Acc) ->
            case Acc of
                #{Metric := Sum} ->
                    Acc#{Metric := Sum + Val};
                #{} ->
                    Acc
            end
        end,
        maps:map(fun(_Metric, true) -> 0 end, Gauges),
        ets:select(Tab, MatchSpec)
    );
read_gauges(_Id, #group{}) ->
    #{}.

-spec delete_gauges(worker_name(), metric_group()) -> ok.
delete_gauges(Name, Id) ->
    case get_pterm(Name) of
        #{Id := #group{gauge_tab = Table, gauges = Gauges}} when map_size(Gauges) > 0 ->
            delete_gauge_rows(Table, Id);
        #{} ->
            ok
    end.

delete_gauge_rows(Table, Id) ->
    MatchSpec =
        ets:fun2ms(
            fun({{Id0, _Metric, _Contributor}, _Val}) when Id0 =:= Id ->
                true
            end
        ),
    _ = ets:select_delete(Table, MatchSpec),
    ok.

-spec start_link(worker_name()) -> gen_server:start_ret().
start_link(Name) ->
    start_link(Name, []).

-spec start_link(worker_name(), init_metrics()) -> gen_server:start_ret().
start_link(Name, InitMetrics) ->
    Groups = lists:map(fun({Id, Metrics}) -> {Id, desugar(Metrics)} end, InitMetrics),
    gen_server:start_link({local, Name}, ?MODULE, {Name, Groups}, []).

%%------------------------------------------------------------------------------
%% gen_server callbacks
%%------------------------------------------------------------------------------

init({Name, InitMetrics}) ->
    erlang:process_flag(trap_exit, true),
    %% the rate metrics
    erlang:send_after(timer:seconds(?SAMPLING), self(), ticking),
    GaugeTable = ets:new(?MODULE, [ordered_set, public, {write_concurrency, true}]),
    State0 = #state{
        name = Name,
        gauge_tab = GaugeTable
    },
    persistent_term:put(?PTERM_WORKER(Name), #{}),
    case handle_create_initial_metrics(State0, InitMetrics) of
        {ok, State} ->
            {ok, State};
        {error, Reason} ->
            persistent_term:erase(?PTERM_WORKER(Name)),
            {stop, Reason}
    end.

handle_call(#get_rates{id = Id}, _From, State = #state{rates = Rates}) ->
    {reply, format_rates_of_id(maps:get(Id, Rates, #{})), State};
handle_call(#create_metrics{id = Id, metrics = Metrics}, _From, State0) ->
    {Result, State} = handle_create_metrics(State0, Id, Metrics),
    {reply, Result, State};
handle_call(
    #delete_metrics{id = Id},
    _From,
    State = #state{name = Name, gauge_tab = GaugeTab, specs = Specs, rates = Rates, slides = Slides}
) ->
    delete_counters(Name, Id),
    delete_gauge_rows(GaugeTab, Id),
    {reply, ok, State#state{
        specs = maps:remove(Id, Specs),
        rates = maps:remove(Id, Rates),
        slides = maps:remove(Id, Slides)
    }};
handle_call(
    #reset_metrics{id = Id},
    _From,
    State = #state{name = Name, gauge_tab = GaugeTab, specs = Specs, rates = Rates, slides = Slides}
) ->
    Metrics = maps:values(maps:get(Id, Specs, #{})),
    reset_counters(Name, Id),
    delete_gauge_rows(GaugeTab, Id),
    {reply, ok, State#state{
        rates = put_group(Rates, Id, create_rates(Metrics)),
        slides = put_group(Slides, Id, create_slides(Metrics))
    }};
handle_call(
    #get_slides{id = Id, window = undefined}, _From, State = #state{name = Name, slides = Slides}
) ->
    SlidesForID = maps:get(Id, Slides, #{}),
    {reply, maps:map(fun(Metric, Slide) -> do_get_slide(Name, Id, Metric, Slide) end, SlidesForID),
        State};
handle_call(
    #get_slides{id = Id, window = Window}, _From, State = #state{name = Name, slides = Slides}
) ->
    SlidesForID = maps:get(Id, Slides, #{}),
    {reply,
        maps:map(
            fun(Metric, Slide) -> do_get_slide(Name, Window, Id, Metric, Slide) end, SlidesForID
        ),
        State};
handle_call(_Request, _From, State) ->
    {reply, ok, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(ticking, State = #state{name = Name, rates = Rates0, slides = Slides0}) ->
    Rates =
        maps:map(
            fun(Id, RatesPerId) ->
                maps:map(
                    fun(Metric, Rate) ->
                        calculate_rate(get(Name, Id, Metric), Rate)
                    end,
                    RatesPerId
                )
            end,
            Rates0
        ),
    Slides =
        maps:map(
            fun(Id, SlidesPerID) ->
                maps:map(
                    fun(Metric, Slide) ->
                        update_slide(Name, Id, Metric, Slide)
                    end,
                    SlidesPerID
                )
            end,
            Slides0
        ),
    erlang:send_after(timer:seconds(?SAMPLING), self(), ticking),
    {noreply, State#state{rates = Rates, slides = Slides}};
handle_info(_Info, State) ->
    {noreply, State}.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

terminate(_Reason, #state{name = Name}) ->
    persistent_term:erase(?PTERM_WORKER(Name)).

stop(Name) ->
    try
        gen_server:stop(Name, normal, 10000)
    catch
        exit:noproc ->
            ok;
        exit:timeout ->
            %% after timeout, the process killed by gen.erl
            ok
    end.

%%------------------------------------------------------------------------------
%% Internal Functions
%%------------------------------------------------------------------------------

create_metric_indexes(Metrics, Start) ->
    create_metric_indexes(Metrics, Start, [], [], []).

create_metric_indexes([], Size, Counters, Slides, Hists) ->
    {Size, maps:from_list(Counters), maps:from_list(Slides), maps:from_list(Hists)};
create_metric_indexes([{gauge, _} | Rest], Index, Counters, Slides, Hists) ->
    create_metric_indexes(Rest, Index, Counters, Slides, Hists);
create_metric_indexes([{counter, Id, _Options} | Rest], Index, Counters, Slides, Hists) ->
    create_metric_indexes(Rest, Index + 1, [{Id, Index} | Counters], Slides, Hists);
create_metric_indexes([{slide, Id} | Rest], Index, Counters, Slides, Hists) ->
    create_metric_indexes(Rest, Index + 2, Counters, [{Id, Index} | Slides], Hists);
create_metric_indexes([{hist, Id, Buckets} | Rest], Index, Counters, Slides, Hists) ->
    %% For histogram, we need 2 additional indexes:
    %% * one for the +Inf bucket
    %% * one for the total sum of observations
    create_metric_indexes(Rest, Index + length(Buckets) + 2, Counters, Slides, [
        {Id, {Index, Buckets}} | Hists
    ]).

delete_counters(Name, Id) ->
    persistent_term:put(?PTERM_WORKER(Name), maps:remove(Id, get_pterm(Name))).

get_pterm(Name) ->
    persistent_term:get(?PTERM_WORKER(Name), #{}).

get_pterm_group(Name, Id) ->
    case get_pterm(Name) of
        #{Id := Group} ->
            Group;
        #{} ->
            error({group_not_found, Name, Id})
    end.

find_pterm_group(Name, Id) ->
    case persistent_term:get(?PTERM_WORKER(Name), undefined) of
        undefined -> error({worker_not_found, Name});
        Groups -> maps:get(Id, Groups, undefined)
    end.

calculate_rate(CurrVal, #rate{
    max = MaxRate0,
    last = LastVal,
    last5m_ewma = EWMA5Min0,
    tick = Tick
}) ->
    %% calculate the current rate based on the last value of the counter
    CurrRate = (CurrVal - LastVal) / ?SAMPLING,

    %% calculate the max rate since the emqx startup
    MaxRate = max(MaxRate0, CurrRate),

    %% calculate the average rate in last 5 mins
    case Tick of
        1 -> EWMA5Min1 = CurrRate;
        _ -> EWMA5Min1 = EWMA5Min0
    end,

    EWMA5Min = ?WINSPAN_5M_EWMA_ALPHA * CurrRate + (1.0 - ?WINSPAN_5M_EWMA_ALPHA) * EWMA5Min1,

    #rate{
        max = MaxRate,
        current = CurrRate,
        last = CurrVal,
        last5m_ewma = EWMA5Min,
        tick = Tick + 1
    }.

do_get_slide(Name, Id, Metric, S = #slide{n_samples = NSamples}) ->
    #{
        n_samples => NSamples,
        current => do_get_slide(Name, 2, Id, Metric, S),
        last5m => do_get_slide(Name, ?SECS_5M, Id, Metric, S)
    }.

do_get_slide(Name, Window, Id, Metric, #slide{datapoints = DP0}) ->
    Datapoint = get_slide_datapoint(Name, Id, Metric),
    {N, Sum} = get_slide_window(os:system_time(second) - Window, [Datapoint | DP0], 0, 0),
    case N > 0 of
        true -> Sum div N;
        false -> 0
    end.

get_slide_window(_StartTime, [], N, S) ->
    {N, S};
get_slide_window(StartTime, [#slide_datapoint{time = T} | _], N, S) when T < StartTime ->
    {N, S};
get_slide_window(StartTime, [#slide_datapoint{samples = N, sum = S} | Rest], AccN, AccS) ->
    get_slide_window(StartTime, Rest, AccN + N, AccS + S).

get_slide_datapoint(Name, Id, Metric) ->
    #{Id := #group{ref = CRef, slides = #{Metric := Index}}} = get_pterm(Name),
    get_slide_datapoint(CRef, Index).

get_slide_datapoint(CRef, Index) ->
    Total = counters:get(CRef, Index),
    N = counters:get(CRef, Index + 1),
    #slide_datapoint{
        sum = Total,
        samples = N,
        time = os:system_time(second)
    }.

update_slide(Name, Id, Metric, Slide0 = #slide{n_samples = NSamples, datapoints = DPs}) ->
    #{Id := #group{ref = CRef, slides = #{Metric := Index}}} = get_pterm(Name),
    Datapoint = get_slide_datapoint(CRef, Index),
    %% Reset counters:
    counters:put(CRef, Index, 0),
    counters:put(CRef, Index + 1, 0),
    Slide0#slide{
        datapoints = [Datapoint | lists:droplast(DPs)],
        n_samples = Datapoint#slide_datapoint.samples + NSamples
    }.

-spec get_hist(counters:counters_ref(), {pos_integer(), hist_bucket_spec()}) -> hist().
get_hist(CRef, {Index, Buckets}) ->
    Sum = counters:get(CRef, Index),
    {BucketCounts, TotalCount} = get_incremental_bucket_counts(CRef, Index + 1, Buckets, 0, []),
    #{
        bucket_counts => BucketCounts,
        count => TotalCount,
        sum => Sum
    }.

get_incremental_bucket_counts(CRef, Index, [], TotalAcc0, Acc) ->
    TotalAcc = TotalAcc0 + counters:get(CRef, Index),
    BucketCounts = lists:reverse([{infinity, TotalAcc} | Acc]),
    {BucketCounts, TotalAcc};
get_incremental_bucket_counts(CRef, Index, [Bucket | Rest], Total0, Acc) ->
    Total = Total0 + counters:get(CRef, Index),
    get_incremental_bucket_counts(CRef, Index + 1, Rest, Total, [{Bucket, Total} | Acc]).

format_rates_of_id(RatesPerId) ->
    maps:map(
        fun(_Metric, Rates) ->
            format_rate(Rates)
        end,
        RatesPerId
    ).

format_rate(#rate{max = Max, current = Current, last5m_ewma = EWMALast5m}) ->
    make_rate(Current, Max, EWMALast5m).

make_rate(Current, Max, Last5Min) ->
    #{
        current => precision(Current, 2),
        max => precision(Max, 2),
        last5m => precision(Last5Min, 2)
    }.

precision(Float, N) ->
    Base = math:pow(10, N),
    round(Float * Base) / Base.

desugar(Metrics) ->
    lists:map(
        fun
            ({counter, Name}) ->
                {counter, Name, []};
            ({hist, Name}) ->
                {hist, Name, ?DEFAULT_HIST_BUCKETS};
            ({hist, Name, Buckets}) ->
                {hist, Name, lists:sort(Buckets)};
            (Spec = {counter, _, Opts}) when is_list(Opts) ->
                Spec;
            (Spec = {Kind, _}) when Kind =:= gauge; Kind =:= slide ->
                Spec
        end,
        Metrics
    ).

create_rates(Metrics) ->
    maps:from_list([
        {Metric, #rate{}}
     || {counter, Metric, Opts} <- Metrics,
        lists:member(rate, Opts)
    ]).

create_slides(Metrics) ->
    EmptyDatapoints = [
        #slide_datapoint{sum = 0, samples = 0, time = 0}
     || _ <- lists:seq(1, ?SECS_5M div ?SAMPLING)
    ],
    maps:from_list([{K, #slide{datapoints = EmptyDatapoints}} || {slide, K} <- Metrics]).

handle_create_initial_metrics(State, []) ->
    {ok, State};
handle_create_initial_metrics(State0, [{Id, Metrics} | Rest]) ->
    case handle_create_metrics(State0, Id, Metrics) of
        {ok, State} -> handle_create_initial_metrics(State, Rest);
        {Error, _State} -> Error
    end.

handle_create_metrics(State = #state{name = Name, specs = Specs}, Id, Metrics) ->
    case missing_metrics(Metrics, maps:get(Id, Specs, #{}), []) of
        {ok, [], _} ->
            {ok, State};
        {ok, Added, GroupSpecs} ->
            Groups = get_pterm(Name),
            Group = maps:get(Id, Groups, #group{gauge_tab = State#state.gauge_tab}),
            NewGroup = add_metric_storage(Added, Group),
            NewState = add_metric_state(Id, Added, State#state{specs = Specs#{Id => GroupSpecs}}),
            persistent_term:put(?PTERM_WORKER(Name), Groups#{Id => NewGroup}),
            {ok, NewState};
        {error, _} = Error ->
            {Error, State}
    end.

missing_metrics([], Specs, Added) ->
    {ok, lists:reverse(Added), Specs};
missing_metrics([Spec | Rest], Specs, Added) ->
    Metric = element(2, Spec),
    case Specs of
        #{Metric := Spec} ->
            missing_metrics(Rest, Specs, Added);
        #{Metric := _} ->
            {error, {conflict, Metric}};
        #{} ->
            missing_metrics(Rest, Specs#{Metric => Spec}, [Spec | Added])
    end.

add_metric_storage(Metrics, Group = #group{ref = OldRef, nextidx = Start}) ->
    Gauges = maps:from_keys([Metric || {gauge, Metric} <- Metrics], true),
    case create_metric_indexes(Metrics, Start) of
        {Start, _, _, _} ->
            Group#group{gauges = maps:merge(Group#group.gauges, Gauges)};
        {Next, Counters, Slides, Hists} ->
            Ref = counters:new(Next - 1, [write_concurrency]),
            lists:foreach(
                fun(Index) -> counters:put(Ref, Index, counters:get(OldRef, Index)) end,
                lists:seq(1, Start - 1)
            ),
            Group#group{
                ref = Ref,
                nextidx = Next,
                counters = maps:merge(Group#group.counters, Counters),
                slides = maps:merge(Group#group.slides, Slides),
                hists = maps:merge(Group#group.hists, Hists),
                gauges = maps:merge(Group#group.gauges, Gauges)
            }
    end.

add_metric_state(Id, Metrics, State = #state{rates = Rates, slides = Slides}) ->
    State#state{
        rates = merge_group(Rates, Id, create_rates(Metrics)),
        slides = merge_group(Slides, Id, create_slides(Metrics))
    }.

merge_group(Groups, _Id, Added) when map_size(Added) =:= 0 ->
    Groups;
merge_group(Groups, Id, Added) ->
    Groups#{Id => maps:merge(maps:get(Id, Groups, #{}), Added)}.

put_group(Groups, Id, Metrics) when map_size(Metrics) =:= 0 ->
    maps:remove(Id, Groups);
put_group(Groups, Id, Metrics) ->
    Groups#{Id => Metrics}.
