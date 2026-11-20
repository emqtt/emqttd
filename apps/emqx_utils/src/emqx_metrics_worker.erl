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
    shift_gauge/5,
    get_gauges/2,
    delete_gauges/2,
    get_rates/2,
    get_slides/2,
    get_slides/3,
    get_hists/2,
    get_counters/2,
    create_metrics/3,
    create_metrics/4,
    ensure_metrics/4,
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
    worker_id/0
]).

-doc "Locally registered name of the metrics worker that manages the groups.".
-type worker_name() :: atom().

-doc "Identifier of a group within a metrics worker, such as a rule or resource ID.".
-type metric_group() :: binary() | atom().

-doc "Name of one metric within a group.".
-type metric_name() :: atom().

-type worker_id() :: term().

-type bucket_upper_bound() :: non_neg_integer().
-type hist_bucket_spec() :: [bucket_upper_bound()].

-type metric_full_spec() ::
    {counter, metric_name()}
    | {gauge, metric_name()}
    | {slide, metric_name()}
    | {hist, metric_name(), hist_bucket_spec()}.

-type metric_spec() ::
    metric_full_spec()
    %% counter
    | metric_name()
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

-type init_metrics() ::
    [
        {metric_group(), [metric_spec()], [metric_name()]}
        | {metric_group(), [metric_spec()]}
    ].

-define(CntrRef(Name), {?MODULE, Name}).

%% How many samples are in the moving average window:
-define(WINSIZE_5M, (?SECS_5M div ?SAMPLING)).
%% Respective ɑ of EWMA approximating simple moving average with this window size:
%% * https://pandas.pydata.org/docs/reference/api/pandas.DataFrame.ewm.html
-define(WINSPAN_5M_EWMA_ALPHA, (2.0 / (1 + ?WINSIZE_5M))).

-define(GAUGE_TABLE(NAME),
    list_to_atom(atom_to_list(?MODULE) ++ "_" ++ atom_to_list(NAME) ++ "_gauge")
).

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

-record(hist, {
    buckets :: [non_neg_integer()]
}).

-record(state, {
    name :: worker_name(),
    metric_ids = sets:new([{version, 2}]),
    rates :: #{metric_group() => #{metric_name() => #rate{}}} | undefined,
    slides = #{} :: #{metric_group() => #{metric_name() => #slide{}}},
    hists = #{} :: #{metric_group() => #{metric_name() => #hist{}}}
}).

%% calls/casts/infos
-record(ensure_metrics, {
    id :: metric_group(),
    metrics :: [metric_full_spec()],
    rate_metrics :: [metric_name()]
}).
-record(create_metrics, {
    id :: metric_group(),
    metrics :: [metric_full_spec()],
    rate_metrics :: [metric_name()]
}).

-record(delete_metrics, {id :: metric_group()}).
-record(reset_metrics, {id :: metric_group()}).
-record(get_rates, {id :: metric_group()}).
-record(get_slides, {id :: metric_group(), window = undefined :: non_neg_integer() | undefined}).
-record(get_hists, {id :: metric_group()}).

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
child_spec(ChldName, Name, InitMetrics0) ->
    InitMetrics = normalize_initial_metrics(InitMetrics0),
    #{
        id => ChldName,
        start => {emqx_metrics_worker, start_link, [Name, InitMetrics]},
        restart => permanent,
        shutdown => 5000,
        type => worker,
        modules => [emqx_metrics_worker]
    }.

-spec create_metrics(worker_name(), metric_group(), [metric_spec()]) ->
    ok | {error, term()}.
create_metrics(Name, Id, Metrics) ->
    Metrics1 = desugar(Metrics),
    RateMetrics = filter_counters(Metrics1),
    create_metrics(Name, Id, Metrics1, RateMetrics).

-spec create_metrics(worker_name(), metric_group(), [metric_spec()], [metric_name()]) ->
    ok | {error, term()}.
create_metrics(Name, Id, Metrics, RateMetrics) ->
    Metrics1 = desugar(Metrics),
    gen_server:call(
        Name,
        #create_metrics{id = Id, metrics = Metrics1, rate_metrics = RateMetrics}
    ).

-spec ensure_metrics(worker_name(), metric_group(), [metric_spec()], [metric_name()]) ->
    {ok, created | already_created} | {error, term()}.
ensure_metrics(Name, Id, Metrics0, RateMetrics) ->
    Metrics = desugar(Metrics0),
    gen_server:call(
        Name,
        #ensure_metrics{id = Id, metrics = Metrics, rate_metrics = RateMetrics},
        infinity
    ).

-spec clear_metrics(worker_name(), metric_group()) -> ok.
clear_metrics(Name, Id) ->
    gen_server:call(Name, #delete_metrics{id = Id}).

-spec reset_metrics(worker_name(), metric_group()) -> ok.
reset_metrics(Name, Id) ->
    gen_server:call(Name, #reset_metrics{id = Id}).

-spec has_metrics(worker_name(), metric_group()) -> boolean().
has_metrics(Name, Id) ->
    case get_ref(Name, Id) of
        not_found -> false;
        _ -> true
    end.

-spec get(worker_name(), metric_group(), metric_name() | integer()) -> number().
get(Name, Id, Metric) ->
    case get_pterm(Name) of
        #{Id := #{ref := Ref, counter := #{Metric := Index}}} when is_atom(Metric) ->
            counters:get(Ref, Index);
        #{Id := #{counter := Indexes}} when is_atom(Metric) ->
            maps:get(Metric, Indexes);
        #{Id := #{ref := Ref}} when is_integer(Metric) ->
            counters:get(Ref, Metric);
        #{} ->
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

-spec get_counters(worker_name(), metric_group()) -> map().
get_counters(Name, Id) ->
    case get_pterm(Name) of
        #{Id := #{ref := Ref, counter := Indexes}} ->
            maps:map(fun(_Metric, Index) -> counters:get(Ref, Index) end, Indexes);
        #{} ->
            #{}
    end.

-doc "Return the sampled count and default window averages for each slide.".
-spec get_slides(worker_name(), metric_group()) -> #{metric_name() => slide_summary()}.
get_slides(Name, Id) ->
    gen_server:call(Name, #get_slides{id = Id}).

-doc "Return the average for each slide over a window of the given length in seconds.".
-spec get_slides(worker_name(), metric_group(), non_neg_integer()) -> #{metric_name() => integer()}.
get_slides(Name, Id, Window) ->
    gen_server:call(Name, #get_slides{id = Id, window = Window}).

%% Get the incremental counters for each histogram bucket together with the
%% total count and the sum of observations.
-spec get_hists(worker_name(), metric_group()) -> #{metric_name() => hist()}.
get_hists(Name, Id) ->
    gen_server:call(Name, #get_hists{id = Id}).

-spec reset_counters(worker_name(), metric_group()) -> ok.
reset_counters(Name, Id) ->
    case get_ref(Name, Id) of
        not_found ->
            ok;
        Ref ->
            #{size := Size} = counters:info(Ref),
            lists:foreach(fun(Idx) -> counters:put(Ref, Idx, 0) end, lists:seq(1, Size))
    end.

-spec get_metrics(worker_name(), metric_group()) -> metrics().
get_metrics(Name, Id) ->
    #{
        rate => get_rates(Name, Id),
        counters => get_counters(Name, Id),
        gauges => get_gauges(Name, Id),
        slides => get_slides(Name, Id),
        hists => get_hists(Name, Id)
    }.

-spec inc(worker_name(), metric_group(), atom()) -> ok.
inc(Name, Id, Metric) ->
    inc(Name, Id, Metric, 1).

-spec inc(worker_name(), metric_group(), metric_name(), integer()) -> ok.
inc(Name, Id, Metric, Val) ->
    case get_counter_ref_and_idx(Name, Id, Metric) of
        {ok, CounterRef, Idx} ->
            counters:add(CounterRef, Idx, Val);
        {error, Reason} ->
            throw(
                {failed_to_update_counter, #{
                    action => inc,
                    val => Val,
                    reason => Reason,
                    name => Name,
                    id => Id,
                    metric => Metric
                }}
            )
    end.

%% Set value of counter explicitly, so it can behave as a gauge.
-spec set(worker_name(), metric_group(), metric_name(), integer()) -> ok.
set(Name, Id, Metric, Val) ->
    case get_counter_ref_and_idx(Name, Id, Metric) of
        {ok, CounterRef, Idx} ->
            counters:put(CounterRef, Idx, Val);
        {error, Reason} ->
            throw(
                {failed_to_update_counter, #{
                    action => set,
                    val => Val,
                    reason => Reason,
                    name => Name,
                    id => Id,
                    metric => Metric
                }}
            )
    end.

-doc """
Add a sample to the slide.

A slide is a sliding-window average, which allows to monitor the average of
observed values over time, such as the run time of operations.

```erlang
emqx_metrics_worker:create_metrics(Name, Id, [{slide, a}]),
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
-spec observe(worker_name(), metric_group(), atom(), integer()) -> ok.
observe(Name, Id, Metric, Val) ->
    #{Id := #{ref := CRef, slide := #{Metric := Index}}} = get_pterm(Name),
    %% Update sum:
    counters:add(CRef, Index, Val),
    %% Update number of samples:
    counters:add(CRef, Index + 1, 1).

-spec observe_hist(worker_name(), metric_group(), atom(), integer()) -> ok.
observe_hist(Name, Id, Metric, Val) ->
    #{Id := #{ref := CRef, hist := #{Metric := {Index, Buckets}}}} = get_pterm(Name),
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

-spec set_gauge(worker_name(), metric_group(), worker_id(), metric_name(), integer()) -> ok.
set_gauge(Name, Id, WorkerId, Metric, Val) ->
    Table = ?GAUGE_TABLE(Name),
    try
        true = ets:insert(Table, {{Id, Metric, WorkerId}, Val}),
        ok
    catch
        error:badarg ->
            ok
    end.

-spec shift_gauge(worker_name(), metric_group(), worker_id(), metric_name(), integer()) -> ok.
shift_gauge(Name, Id, WorkerId, Metric, Val) ->
    Table = ?GAUGE_TABLE(Name),
    try
        _ = ets:update_counter(
            Table,
            {Id, Metric, WorkerId},
            Val,
            {{Id, Metric, WorkerId}, 0}
        ),
        ok
    catch
        error:badarg ->
            ok
    end.

-spec get_gauge(worker_name(), metric_group(), metric_name()) -> integer().
get_gauge(Name, Id, Metric) ->
    Table = ?GAUGE_TABLE(Name),
    MatchSpec =
        ets:fun2ms(
            fun({{Id0, Metric0, _WorkerId}, Val}) when Id0 =:= Id, Metric0 =:= Metric ->
                Val
            end
        ),
    try
        lists:sum(ets:select(Table, MatchSpec))
    catch
        error:badarg ->
            0
    end.

-spec get_gauges(worker_name(), metric_group()) -> map().
get_gauges(Name, Id) ->
    Table = ?GAUGE_TABLE(Name),
    MatchSpec =
        ets:fun2ms(
            fun({{Id0, Metric, _WorkerId}, Val}) when Id0 =:= Id ->
                {Metric, Val}
            end
        ),
    try
        lists:foldr(
            fun({Metric, Val}, Acc) ->
                maps:update_with(Metric, fun(X) -> X + Val end, Val, Acc)
            end,
            #{},
            ets:select(Table, MatchSpec)
        )
    catch
        error:badarg ->
            #{}
    end.

-spec delete_gauges(worker_name(), metric_group()) -> ok.
delete_gauges(Name, Id) ->
    Table = ?GAUGE_TABLE(Name),
    MatchSpec =
        ets:fun2ms(
            fun({{Id0, _Metric, _WorkerId}, _Val}) when Id0 =:= Id ->
                true
            end
        ),
    try
        _ = ets:select_delete(Table, MatchSpec),
        ok
    catch
        error:badarg ->
            ok
    end.

-spec start_link(worker_name()) -> gen_server:start_ret().
start_link(Name) ->
    start_link(Name, []).

-spec start_link(worker_name(), init_metrics()) -> gen_server:start_ret().
start_link(Name, InitMetrics) ->
    gen_server:start_link({local, Name}, ?MODULE, {Name, InitMetrics}, []).

%%------------------------------------------------------------------------------
%% gen_server callbacks
%%------------------------------------------------------------------------------

init({Name, InitMetrics}) ->
    erlang:process_flag(trap_exit, true),
    %% the rate metrics
    erlang:send_after(timer:seconds(?SAMPLING), self(), ticking),
    persistent_term:put(?CntrRef(Name), #{}),
    _ = ets:new(?GAUGE_TABLE(Name), [named_table, ordered_set, public, {write_concurrency, true}]),
    case handle_create_initial_metrics(#state{name = Name}, InitMetrics) of
        {ok, State} ->
            {ok, State};
        {error, Reason} ->
            {stop, Reason}
    end.

handle_call(#get_rates{id = _Id}, _From, State = #state{rates = undefined}) ->
    {reply, #{}, State};
handle_call(#get_rates{id = Id}, _From, State = #state{rates = Rates}) ->
    {reply, format_rates_of_id(maps:get(Id, Rates, #{})), State};
handle_call(#create_metrics{id = Id, metrics = Metrics, rate_metrics = RateMetrics}, _From, State0) ->
    {Result, State} = handle_create_metrics(State0, Id, Metrics, RateMetrics),
    {reply, Result, State};
handle_call(#ensure_metrics{id = Id, metrics = Metrics, rate_metrics = RateMetrics}, _From, State0) ->
    {Result, State} = handle_ensure_metrics(State0, Id, Metrics, RateMetrics),
    {reply, Result, State};
handle_call(
    #delete_metrics{id = Id},
    _From,
    State = #state{name = Name, metric_ids = MIDs, rates = Rates, slides = Slides, hists = Hists}
) ->
    delete_counters(Name, Id),
    delete_gauges(Name, Id),
    {reply, ok, State#state{
        metric_ids = sets:del_element(Id, MIDs),
        rates =
            case Rates of
                undefined -> undefined;
                _ -> maps:remove(Id, Rates)
            end,
        slides = maps:remove(Id, Slides),
        hists = maps:remove(Id, Hists)
    }};
handle_call(
    #reset_metrics{id = Id},
    _From,
    State = #state{name = Name, rates = Rates, slides = Slides, hists = Hists}
) ->
    delete_gauges(Name, Id),
    NewRates =
        case Rates of
            undefined ->
                undefined;
            _ ->
                ResetRate =
                    maps:map(
                        fun(_Key, _Value) -> #rate{} end,
                        maps:get(Id, Rates, #{})
                    ),
                maps:put(Id, ResetRate, Rates)
        end,
    SlideSpecs = [{slide, I} || I <- maps:keys(maps:get(Id, Slides, #{}))],
    NewSlides = Slides#{Id => create_slides(SlideSpecs)},
    HistsSpecs = [
        {hist, I, Buckets}
     || {I, #hist{buckets = Buckets}} <- maps:to_list(maps:get(Id, Hists, #{}))
    ],
    NewHists = Hists#{Id => create_hists(HistsSpecs)},
    {reply, reset_counters(Name, Id), State#state{
        rates =
            NewRates,
        slides = NewSlides,
        hists = NewHists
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
handle_call(#get_hists{id = Id}, _From, State = #state{name = Name, hists = Hists}) ->
    HistsForID = maps:get(Id, Hists, #{}),
    {reply, maps:map(fun(Metric, Hist) -> do_get_hist(Name, Id, Metric, Hist) end, HistsForID),
        State};
handle_call(_Request, _From, State) ->
    {reply, ok, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(ticking, State = #state{rates = undefined}) ->
    erlang:send_after(timer:seconds(?SAMPLING), self(), ticking),
    {noreply, State};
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

terminate(_Reason, #state{name = Name, metric_ids = MIDs}) ->
    [delete_counters(Name, Id) || Id <- sets:to_list(MIDs)],
    persistent_term:erase(?CntrRef(Name)).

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

create_counters(_Name, _Id, []) ->
    {error, {create_counter_error, must_provide_a_list_of_metrics}};
create_counters(Name, Id, Metrics) ->
    %% backup the old counters
    OlderCounters = maps:with(filter_counters(Metrics), get_counters(Name, Id)),
    %% create the new counter
    {Size, Indexes} = create_metric_indexes(Metrics),
    Counters = get_pterm(Name),
    CntrRef = counters:new(Size, [write_concurrency]),
    persistent_term:put(
        ?CntrRef(Name),
        Counters#{Id => Indexes#{ref => CntrRef}}
    ),
    %% Restore the old counters. Slides/histograms are not restored,
    %% Slides are periodically zeroed anyway. We do lose some samples in the
    %% current interval, but that's acceptable for now.
    %% Histograms may change buckets; also is considered the histogram
    %% consumer's responsibility to handle zeroing (like Prometheus does).
    lists:foreach(
        fun({Metric, N}) ->
            inc(Name, Id, Metric, N)
        end,
        maps:to_list(OlderCounters)
    ).

%% TODO
%% better acc
create_metric_indexes(Metrics) ->
    create_metric_indexes(Metrics, 1, [], [], []).

create_metric_indexes([], Size, Counters, Slides, Hists) ->
    {Size, #{
        counter => maps:from_list(Counters),
        slide => maps:from_list(Slides),
        hist => maps:from_list(Hists)
    }};
create_metric_indexes([{counter, Id} | Rest], Index, Counters, Slides, Hists) ->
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
    persistent_term:put(?CntrRef(Name), maps:remove(Id, get_pterm(Name))).

get_ref(Name, Id) ->
    case get_pterm(Name) of
        #{Id := #{ref := Ref}} -> Ref;
        #{} -> not_found
    end.

get_pterm(Name) ->
    persistent_term:get(?CntrRef(Name), #{}).

calculate_rate(_CurrVal, undefined) ->
    undefined;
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
    #{Id := #{ref := CRef, slide := #{Metric := Index}}} = get_pterm(Name),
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
    #{Id := #{ref := CRef, slide := #{Metric := Index}}} = get_pterm(Name),
    Datapoint = get_slide_datapoint(CRef, Index),
    %% Reset counters:
    counters:put(CRef, Index, 0),
    counters:put(CRef, Index + 1, 0),
    Slide0#slide{
        datapoints = [Datapoint | lists:droplast(DPs)],
        n_samples = Datapoint#slide_datapoint.samples + NSamples
    }.

do_get_hist(Name, Id, Metric, #hist{buckets = Buckets}) ->
    #{Id := #{ref := CRef, hist := #{Metric := {Index, _}}}} = get_pterm(Name),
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
            (Atom) when is_atom(Atom) ->
                {counter, Atom};
            ({hist, Name}) ->
                {hist, Name, ?DEFAULT_HIST_BUCKETS};
            ({hist, Name, Buckets}) ->
                {hist, Name, lists:sort(Buckets)};
            (Spec = {_, _}) ->
                Spec
        end,
        Metrics
    ).

filter_counters(Metrics) ->
    [K || {counter, K} <- Metrics].

normalize_initial_metrics(InitMetrics) ->
    lists:map(
        fun
            ({Id, Metrics0}) ->
                Metrics = desugar(Metrics0),
                RateMetrics = filter_counters(Metrics),
                {Id, Metrics, RateMetrics};
            ({Id, Metrics0, RateMetrics}) ->
                Metrics = desugar(Metrics0),
                {Id, Metrics, RateMetrics}
        end,
        InitMetrics
    ).

create_slides(Metrics) ->
    EmptyDatapoints = [
        #slide_datapoint{sum = 0, samples = 0, time = 0}
     || _ <- lists:seq(1, ?SECS_5M div ?SAMPLING)
    ],
    maps:from_list([{K, #slide{datapoints = EmptyDatapoints}} || {slide, K} <- Metrics]).

create_hists(Metrics) ->
    maps:from_list([
        {K, #hist{buckets = Buckets}}
     || {hist, K, Buckets} <- Metrics
    ]).

is_superset_of(RateMetrics, Metrics) ->
    case RateMetrics -- filter_counters(Metrics) of
        [] ->
            true;
        [_ | _] ->
            false
    end.

handle_create_metrics(#state{name = Name} = State0, Id, Metrics, RateMetrics) ->
    #state{metric_ids = MIDs0, rates = Rates0, slides = Slides0, hists = Hists0} = State0,
    case is_superset_of(RateMetrics, Metrics) of
        true ->
            RatesPerId = maps:from_list([{M, #rate{}} || M <- RateMetrics]),
            Rates =
                case Rates0 of
                    undefined -> #{Id => RatesPerId};
                    _ -> Rates0#{Id => RatesPerId}
                end,
            Slides = Slides0#{Id => create_slides(Metrics)},
            Hists = Hists0#{Id => create_hists(Metrics)},
            MIDs = sets:add_element(Id, MIDs0),
            State = State0#state{
                metric_ids = MIDs,
                rates = Rates,
                slides = Slides,
                hists = Hists
            },
            Result = create_counters(Name, Id, Metrics),
            {Result, State};
        false ->
            {{error, {not_super_set_of, {RateMetrics, Metrics}}}, State0}
    end.

handle_create_initial_metrics(State0, []) ->
    {ok, State0};
handle_create_initial_metrics(State0, [{Id, Metrics, RateMetrics} | Rest]) ->
    case handle_create_metrics(State0, Id, Metrics, RateMetrics) of
        {ok, State1} ->
            handle_create_initial_metrics(State1, Rest);
        {{error, _} = Error, _State} ->
            Error
    end.

handle_ensure_metrics(#state{name = Name} = State0, Id, Metrics, RateMetrics) ->
    #state{metric_ids = MIDs, rates = Rates, slides = Slides, hists = Hists} = State0,
    HasMetricId = sets:is_element(Id, MIDs),
    %% Chech if all counters are present
    CounterKeys = filter_counters(Metrics),
    CurrentCounters = get_counters(Name, Id),
    HasAllCounters = [] =:= (CounterKeys -- maps:keys(CurrentCounters)),
    %% Check if all rates are present
    CurrentRates =
        %% todo: no need to have `undefined' here?
        case Rates of
            #{Id := Rs} -> maps:keys(Rs);
            _ -> []
        end,
    HasRates = [] =:= (RateMetrics -- CurrentRates),
    %% Check if all slides are present
    SlideKeys = [K || {slide, K} <- Metrics],
    CurrentSlides = maps:keys(maps:get(Id, Slides, #{})),
    HasSlides = [] =:= (SlideKeys -- CurrentSlides),
    %% Check if all histograms are present
    HistKeys = [K || {hist, K, _} <- Metrics],
    CurrentHists = maps:keys(maps:get(Id, Hists, #{})),
    HasHists = [] =:= (HistKeys -- CurrentHists),
    case HasMetricId andalso HasAllCounters andalso HasRates andalso HasSlides andalso HasHists of
        true ->
            {{ok, already_created}, State0};
        false ->
            case handle_create_metrics(State0, Id, Metrics, RateMetrics) of
                {ok, State} -> {{ok, created}, State};
                {Result, State} -> {Result, State}
            end
    end.

get_counter_ref_and_idx(Name, Id, Metric) ->
    case get_pterm(Name) of
        #{Id := #{ref := CounterRef, counter := #{Metric := Idx}}} ->
            {ok, CounterRef, Idx};
        #{Id := #{ref := _CounterRef, counter := _Indexes}} ->
            {error, metric_not_found};
        #{} ->
            {error, no_ref}
    end.
