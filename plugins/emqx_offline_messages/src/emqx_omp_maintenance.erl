%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_maintenance).
-moduledoc """
Delete old messages per topic, and delete unused topic rows after their lease ends.
Only the first running node runs the cleanup. During membership changes,
two nodes can run it at the same time. The deletes are idempotent.
The worker uses its own connection, so cleanup never waits behind appends.
""".
-behaviour(gen_server).
-include_lib("emqx/include/logger.hrl").
-export([start_link/1, init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).
-export([cleanup_batch_limit/0]).

-define(NEXT_BATCH_DELAY, 10).
-define(DELETE_BATCH, 1000).

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-doc "Start the cleanup worker.".
-spec start_link(emqx_omp_backend:config()) -> gen_server:start_ret().
start_link(Config) -> gen_server:start_link(?MODULE, Config, []).

-doc "Return how many topics one cleanup batch asks for.".
-spec cleanup_batch_limit() -> pos_integer().
cleanup_batch_limit() -> 100.

init(#{retention := #{interval := Interval}} = Config) ->
    %% A connection failure must not stop the worker.
    process_flag(trap_exit, true),
    _ = erlang:send_after(Interval, self(), cleanup),
    {ok, #{config => Config, conn => undefined, cursor => undefined}}.

handle_call(_Request, _From, State) -> {reply, {error, unsupported}, State}.
handle_cast(_Request, State) -> {noreply, State}.

handle_info(cleanup, #{config := #{retention := #{interval := Interval}}} = State0) ->
    {Delay, State} =
        case is_leader() of
            true -> run(fun cleanup/2, State0, Interval);
            false -> {Interval, State0}
        end,
    _ = erlang:send_after(Delay, self(), cleanup),
    {noreply, State};
handle_info({'EXIT', Conn, _Reason}, #{conn := Conn} = State) ->
    {noreply, State#{conn := undefined}};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #{conn := Conn, config := Config}) ->
    close(Conn, Config).

%%------------------------------------------------------------------------------
%% Private
%%------------------------------------------------------------------------------

is_leader() -> lists:min(emqx:running_nodes()) =:= node().

-doc "Run one cleanup step and reconnect after the configured interval if it fails.".
run(Fun, #{config := Config, conn := Conn0} = State0, Interval) ->
    case connection(Conn0, Config) of
        {ok, Conn} ->
            try
                Fun(Conn, State0#{conn := Conn})
            catch
                Class:Reason ->
                    failed({Class, Reason}),
                    close(Conn, Config),
                    {Interval, State0#{conn := undefined, cursor := undefined}}
            end;
        {error, Reason} ->
            failed(Reason),
            {Interval, State0}
    end.

failed(Reason) ->
    ?SLOG(warning, #{msg => offline_messages_cleanup_failed, reason => Reason}).

-doc "Reuse the current connection or report a failed reconnect without stopping cleanup.".
connection(undefined, Config) ->
    try emqx_omp_store:connect(Config) of
        {ok, Conn} -> {ok, Conn};
        {ok, Conn, #{supervisees := _}} -> {ok, Conn};
        {error, Reason} -> {error, Reason}
    catch
        Class:Reason -> {error, {Class, Reason}}
    end;
connection(Conn, _Config) ->
    {ok, Conn}.

close(undefined, _Config) ->
    ok;
close(Conn, #{backend := Backend}) ->
    _ = catch Backend:close(Conn),
    ok.

-doc "Process one topic batch and schedule the next batch or retention cycle.".
cleanup(Conn, #{config := Config, cursor := Cursor} = State) ->
    #{namespace := Namespace, retention := #{interval := Interval}, backend := Backend} = Config,
    {ok, {Topics, Next}} = Backend:topics(Conn, Namespace, Cursor, ?MODULE:cleanup_batch_limit()),
    lists:foreach(fun(Topic) -> cleanup_topic(Conn, Topic, Config) end, Topics),
    case Next of
        done -> {Interval, State#{cursor := undefined}};
        _ -> {?NEXT_BATCH_DELAY, State#{cursor := Next}}
    end.

-doc "Trim the messages of a topic, then delete the topic row if its lease ended and it is unused.".
cleanup_topic(Conn, {TopicRef, Next, IsExpired}, #{backend := Backend} = Config) ->
    trim(Conn, TopicRef, Next, Config),
    case IsExpired of
        true -> {ok, _} = Backend:drop_topic(Conn, TopicRef);
        false -> ok
    end.

-doc "Combine age, count and consumed offsets to select the prefix eligible for deletion.".
trim(Conn, TopicRef, Next, Config) ->
    #{
        retention := #{max_age := MaxAge, max_messages := MaxMessages},
        new_subscription_start := Start,
        backend := Backend
    } = Config,
    Oldest = erlang:system_time(millisecond) - MaxAge,
    {ok, AgeCutoff} = Backend:age_cutoff(Conn, TopicRef, Next, Oldest),
    %% With `latest`, new subscriptions start at the tip, so acknowledged messages are not needed.
    Cutoffs =
        case Start of
            latest ->
                {ok, Consumed} = Backend:consumed_cutoff(Conn, TopicRef, Next),
                [Consumed];
            earliest ->
                []
        end,
    Cutoff = lists:max([Next - MaxMessages, AgeCutoff | Cutoffs]),
    {ok, _} = Backend:trim(Conn, TopicRef, Cutoff, ?DELETE_BATCH),
    ok.
