%%--------------------------------------------------------------------
%% Copyright (c) 2022-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_license_session_hwm).

-moduledoc """
Maintains durable daily histories of cluster high-watermarks: the session
count (`sessions`) and the message rate (`tps`).

Each calendar day (in the configured timezone) gets at most one row per metric.
Monthly billing peaks are derived at query time by folding daily rows.

Both metrics share one table. The key of a session row is `{Year, Month, Day}`,
as in releases before 7.0. The key of a TPS row is `{tps, Year, Month, Day}`.
Erlang orders tuples by size first, so all TPS rows sort after all session rows.

A node older than 7.0 reads every row of the table as a session row, and fails
on a TPS row. So a node writes TPS rows only when every node in the cluster
supports `emqx_license` BPAPI version 4 (introduced in 7.0.0).
""".

-behaviour(gen_server).

-include("emqx_license.hrl").
-include_lib("emqx/include/logger.hrl").

-export([
    create_tables/0,
    start_link/0,
    observe/2,
    observe/3,
    sync/0,
    list_history/2,
    list_history/3,
    gc/0
]).

-export([is_tps_supported/0]).

-export_type([metric/0]).

-export([
    init/1,
    handle_continue/2,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2
]).

-define(TAB, emqx_license_session_hwm).

%% The first `emqx_license' BPAPI version of the nodes that read TPS rows correctly.
-define(TPS_BPAPI_VSN, 4).

-type metric() :: sessions | tps.
-type ymd() :: {non_neg_integer(), non_neg_integer(), non_neg_integer()}.

-record(emqx_license_session_hwm, {
    %% The key: `{Year, Month, Day}` for sessions, `{tps, Year, Month, Day}` for TPS.
    %% Sorts naturally in ordered_set.
    period :: ymd() | {tps, non_neg_integer(), non_neg_integer(), non_neg_integer()},
    high_watermark :: non_neg_integer(),
    observed_at :: non_neg_integer()
}).

-doc "Create the MRIA table. Safe to call on repeated application starts.".
create_tables() ->
    ok = mria:create_table(?TAB, [
        {type, ordered_set},
        {storage, disc_copies},
        {rlog_shard, ?LICENSE_SHARD},
        {record_name, emqx_license_session_hwm},
        {attributes, record_info(fields, emqx_license_session_hwm)}
    ]),
    [?TAB].

-doc "Start the recorder worker. Returns `ignore` on replicant nodes.".
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-doc "Feed an observed session total to the recorder. Always returns `ok`.".
observe(Timestamp, Count) ->
    observe(sessions, Timestamp, Count).

-doc "Feed an observed cluster total of `Metric` to the recorder. Always returns `ok`.".
-spec observe(metric(), integer(), non_neg_integer()) -> ok.
observe(Metric, Timestamp, Value) when
    (Metric =:= sessions orelse Metric =:= tps) andalso
        is_integer(Timestamp) andalso is_integer(Value) andalso Value >= 0
->
    case should_observe(Metric, Timestamp, Value) of
        true ->
            gen_server:cast(?MODULE, {observe, Metric, Timestamp, Value});
        false ->
            ok
    end.

-doc """
Return `true` when every node in the cluster reads TPS rows correctly.
A node writes TPS rows only then.
""".
-spec is_tps_supported() -> boolean().
is_tps_supported() ->
    try
        emqx_bpapi:supported_version(emqx_license) >= ?TPS_BPAPI_VSN
    catch
        error:badarg ->
            false
    end.

-doc "Synchronize with the recorder — blocks until all prior casts are processed.".
sync() ->
    gen_server:call(?MODULE, sync, timer:seconds(5)).

-doc "Query session history rows. See `list_history/3`.".
list_history(Period, Limit) ->
    list_history(sessions, Period, Limit).

-doc "Query history rows. `Period` is `daily` or `monthly`; `Limit` caps the result count.".
-spec list_history(metric(), daily | monthly, integer()) -> [map()].
list_history(Metric, Period, Limit) when
    (Period =:= daily orelse Period =:= monthly) andalso is_integer(Limit)
->
    Limit1 = max(1, Limit),
    Rows = read_rows(Metric),
    case Period of
        daily ->
            lists:sublist([format_row(Row) || Row <- Rows], Limit1);
        monthly ->
            lists:sublist(fold_monthly(Rows), Limit1)
    end.

-doc "Remove rows older than the retention window (24 months).".
gc() ->
    gc(erlang:system_time(millisecond)).

init([]) ->
    case mria_rlog:role() of
        replicant ->
            ignore;
        _ ->
            {ok, #{last_gc_period => undefined}, {continue, gc}}
    end.

handle_continue(gc, State) ->
    ok = gc(),
    {noreply, State};
handle_continue(_, State) ->
    {noreply, State}.

handle_call(sync, _From, State) ->
    {reply, ok, State};
handle_call(_Req, _From, State) ->
    {reply, ignored, State}.

handle_cast({observe, Metric, Timestamp, Value}, State) ->
    State1 =
        case maybe_store(Metric, Timestamp, Value) of
            ok ->
                maybe_gc_on_day_change(Timestamp, State);
            {error, Reason} ->
                ?SLOG(
                    error,
                    #{
                        msg => "failed_to_store_license_hwm",
                        metric => Metric,
                        reason => Reason,
                        timestamp => Timestamp,
                        value => Value
                    },
                    #{tag => "LICENSE"}
                ),
                State
        end,
    {noreply, State1};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

maybe_store(Metric, Timestamp, Value) ->
    Key = key(Metric, period(Timestamp)),
    case
        mria:transaction(
            ?LICENSE_SHARD,
            fun() -> maybe_update_in_transaction(Key, Timestamp, Value) end
        )
    of
        {atomic, _Result} ->
            ok;
        {aborted, Reason} ->
            {error, Reason}
    end.

%% Run gc only when the day period changes, to avoid scanning the table on every write.
maybe_gc_on_day_change(Timestamp, #{last_gc_period := LastPeriod} = State) ->
    CurrentPeriod = period(Timestamp),
    case CurrentPeriod of
        LastPeriod ->
            State;
        _ ->
            _ = gc(Timestamp),
            State#{last_gc_period => CurrentPeriod}
    end.

should_observe(Metric, Timestamp, Value) ->
    is_metric_enabled(Metric) andalso is_higher(Metric, Timestamp, Value).

is_metric_enabled(sessions) -> true;
is_metric_enabled(tps) -> is_tps_supported().

is_higher(Metric, Timestamp, Value) ->
    case whereis(?MODULE) of
        undefined ->
            false;
        _Pid ->
            Key = key(Metric, period(Timestamp)),
            try
                case mnesia:dirty_read(?TAB, Key) of
                    [] ->
                        true;
                    [#emqx_license_session_hwm{high_watermark = High}] ->
                        Value > High
                end
            catch
                _:_ ->
                    true
            end
    end.

key(sessions, {_, _, _} = Date) -> Date;
key(tps, {Y, M, D}) -> {tps, Y, M, D}.

%% Return `undefined' for a key of another shape, for example a metric that a
%% later release adds.
date_of({_, _, _} = Date) -> Date;
date_of({_Metric, Y, M, D}) -> {Y, M, D};
date_of(_) -> undefined.

maybe_update_in_transaction(Key, Timestamp, Count) ->
    case mnesia:read(?TAB, Key, write) of
        [] ->
            mnesia:write(?TAB, new_record(Key, Timestamp, Count), write),
            inserted;
        [#emqx_license_session_hwm{high_watermark = High} = Record] when Count > High ->
            mnesia:write(
                ?TAB,
                Record#emqx_license_session_hwm{
                    high_watermark = Count,
                    observed_at = Timestamp
                },
                write
            ),
            updated;
        [#emqx_license_session_hwm{}] ->
            unchanged
    end.

new_record(Key, Timestamp, Count) ->
    #emqx_license_session_hwm{
        period = Key,
        high_watermark = Count,
        observed_at = Timestamp
    }.

%% Select by key shape, so that each metric reads only its own rows.
read_rows(Metric) ->
    KeyPattern =
        case Metric of
            sessions -> {'_', '_', '_'};
            tps -> {tps, '_', '_', '_'}
        end,
    %% A plain tuple: the typed record fields do not accept the '_' wildcard.
    MatchSpec = [{{emqx_license_session_hwm, KeyPattern, '_', '_'}, [], ['$_']}],
    lists:reverse(ets:select(?TAB, MatchSpec)).

format_row(#emqx_license_session_hwm{
    period = Key,
    high_watermark = HighWatermark,
    observed_at = ObservedAt
}) ->
    #{
        period => format_period(date_of(Key)),
        high_watermark => HighWatermark,
        observed_at => format_timestamp(ObservedAt),
        observed_at_ms => ObservedAt
    }.

format_period({Year, Month, Day}) ->
    iolist_to_binary(io_lib:format("~4..0B-~2..0B-~2..0B", [Year, Month, Day])).

fold_monthly(Rows) ->
    Monthly = lists:foldl(
        fun(#emqx_license_session_hwm{period = Key} = Row, Acc) ->
            {Y, M, _} = date_of(Key),
            MonthKey = {Y, M},
            Formatted = format_row(Row),
            Candidate = Formatted#{period => format_month(MonthKey)},
            maps:update_with(
                MonthKey,
                fun(Existing) -> pick_better_monthly(Candidate, Existing) end,
                Candidate,
                Acc
            )
        end,
        #{},
        Rows
    ),
    lists:sort(
        fun(#{period := P1}, #{period := P2}) -> P1 >= P2 end,
        maps:values(Monthly)
    ).

format_month({Year, Month}) ->
    iolist_to_binary(io_lib:format("~4..0B-~2..0B", [Year, Month])).

pick_better_monthly(
    #{high_watermark := High1, observed_at_ms := ObservedAt1} = Candidate,
    #{high_watermark := High2, observed_at_ms := ObservedAt2} = Existing
) ->
    case (High1 > High2) orelse ((High1 =:= High2) andalso (ObservedAt1 > ObservedAt2)) of
        true -> Candidate;
        false -> Existing
    end.

%% The table holds at most one row per metric per day for 24 months, so a
%% scan of all keys once a day is cheap.
gc(Now) ->
    Earliest = earliest_period_to_keep(Now),
    lists:foreach(
        fun(Key) -> maybe_gc_key(Key, Earliest) end,
        mnesia:dirty_all_keys(?TAB)
    ).

maybe_gc_key(Key, Earliest) ->
    case date_of(Key) of
        undefined ->
            ok;
        Date when Date < Earliest ->
            mria:dirty_delete(?TAB, Key);
        _ ->
            ok
    end.

%% Keep 24 months — earliest kept period is the 1st of the same month two years ago.
earliest_period_to_keep(Now) ->
    {Y, M, _} = period(Now),
    {Y - 2, M, 1}.

period(Timestamp) ->
    OffsetSec = timezone_offset_seconds(),
    {Date, _Time} = calendar:system_time_to_universal_time(
        Timestamp div 1000 + OffsetSec, second
    ),
    Date.

timezone_offset_seconds() ->
    case timezone() of
        system -> emqx_utils_calendar:offset_second(local);
        Offset -> emqx_utils_calendar:offset_second(Offset)
    end.

format_timestamp(ObservedAt) ->
    case timezone() of
        system ->
            emqx_utils_calendar:epoch_to_rfc3339(ObservedAt, millisecond);
        Offset ->
            iolist_to_binary(
                emqx_utils_calendar:format(ObservedAt, millisecond, Offset, <<"%Y-%m-%dT%H:%M:%S">>)
            )
    end.

timezone() ->
    emqx_conf:get([license, high_watermark_timezone], system).
