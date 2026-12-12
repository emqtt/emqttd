%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_mgmt_cli).

-behaviour(emqx_ctl).

-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_cm.hrl").
-include_lib("emqx/include/emqx_router.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/emqx_channel.hrl").
-include_lib("emqx/include/logger.hrl").

-define(DATA_BACKUP_OPTS, #{print_fun => fun emqx_ctl:print/2}).
-define(EXCLUSIVE_TAB, emqx_exclusive_subscription).
-define(LOG_UPDATE_OPTS, #{rawconf_with_defaults => true, override_to => cluster}).
-define(DUMP_CHUNK_SIZE, 100).

-export([load/0, unload/0]).

-export([
    status/1,
    status_audit_args/1,
    broker/1,
    broker_audit_args/1,
    cluster/1,
    cluster_audit_args/1,
    clients/1,
    clients_audit_args/1,
    'session-top'/1,
    'session-top_audit_args'/1,
    topics/1,
    topics_audit_args/1,
    subscriptions/1,
    subscriptions_audit_args/1,
    listeners/1,
    listeners_audit_args/1,
    vm/1,
    vm_audit_args/1,
    mnesia/1,
    mnesia_audit_args/1,
    trace/1,
    trace_audit_args/1,
    traces/1,
    traces_audit_args/1,
    log/1,
    log_audit_args/1,
    authz/1,
    authz_audit_args/1,
    pem_cache/1,
    pem_cache_audit_args/1,
    olp/1,
    olp_audit_args/1,
    data/1,
    data_audit_args/1,
    ds/1,
    ds_audit_args/1,
    exclusive/1,
    exclusive_audit_args/1,
    node_dump/1,
    node_dump_audit_args/1
]).

-export([
    cluster_info/0
]).

-define(COMMANDS, [
    authz,
    broker,
    clients,
    cluster,
    data,
    ds,
    exclusive,
    listeners,
    log,
    mnesia,
    node_dump,
    olp,
    pem_cache,
    'session-top',
    status,
    subscriptions,
    topics,
    trace,
    traces,
    vm
]).

-spec load() -> ok.
load() ->
    lists:foreach(fun(Cmd) -> emqx_ctl:register_command(Cmd, {?MODULE, Cmd}, []) end, ?COMMANDS).

-spec unload() -> ok.
unload() ->
    lists:foreach(fun emqx_ctl:unregister_command/1, ?COMMANDS).

%%--------------------------------------------------------------------
%% @doc Node status

status([]) ->
    {InternalStatus, _ProvidedStatus} = init:get_status(),
    emqx_ctl:print("Node ~p ~ts is ~p~n", [node(), emqx_app:get_release(), InternalStatus]);
status(_) ->
    emqx_ctl:usage("status", "Show broker status").

status_audit_args(Args) -> Args.

%%--------------------------------------------------------------------
%% @doc Query broker

broker([]) ->
    lists:foreach(
        fun({Name, Value}) -> emqx_ctl:print("~-10s: ~ts~n", [Name, Value]) end,
        [
            {sysdescr, emqx_sys:sysdescr()},
            {version, emqx_sys:version()},
            {datetime, emqx_sys:datetime()}
        ]
    ),
    emqx_ctl:print("~-10s: ~ts~n", [
        uptime, emqx_utils_calendar:human_readable_duration_string(emqx_sys:uptime())
    ]);
broker(["stats"]) ->
    lists:foreach(
        fun({Stat, Val}) -> emqx_ctl:print("~-30s: ~w~n", [Stat, Val]) end,
        lists:sort(emqx_stats:getstats())
    );
broker(["metrics"]) ->
    lists:foreach(
        fun({Metric, Val}) -> emqx_ctl:print("~-30s: ~w~n", [Metric, Val]) end,
        lists:sort(emqx_metrics:all_global())
    );
broker(_) ->
    emqx_ctl:usage([
        {"broker", "Show broker version, uptime and description"},
        {"broker stats", "Show broker statistics of clients, topics, subscribers"},
        {"broker metrics", "Show broker metrics"}
    ]).

broker_audit_args(Args) -> Args.

%%-----------------------------------------------------------------------------
%% @doc Cluster with other nodes

cluster(["join" | Args]) ->
    maybe
        {ok, Node, Intent} ?=
            case Args of
                ["--force", SNode] ->
                    {ok, ekka_node:parse_name(SNode), force_join};
                [SNode] ->
                    {ok, ekka_node:parse_name(SNode), join};
                _ ->
                    cluster([]),
                    error
            end,
        case emqx_cluster:join(Node, Intent) of
            ok ->
                emqx_ctl:print("Joined the cluster successfully.~n"),
                cluster(["status"]),
                ok;
            ignore ->
                emqx_ctl:print("Ignore.~n");
            {error, Reason} = Error ->
                format_cluster_error(
                    "Failed to join the cluster",
                    Reason
                ),
                Error
        end
    end;
cluster(["leave" | Args]) ->
    maybe
        {ok, Intent} ?=
            case Args of
                [] ->
                    {ok, leave};
                ["--force"] ->
                    {ok, force_kick};
                _ ->
                    %% Print usage:
                    cluster([]),
                    error
            end,
        _ = maybe_disable_autocluster(),
        case emqx_cluster:leave(Intent) of
            ok ->
                emqx_ctl:print("Leave the cluster successfully.~n"),
                cluster(["status"]);
            {error, Reason} = Error ->
                format_cluster_error(
                    "Failed to leave the cluster",
                    Reason
                ),
                Error
        end
    end;
cluster(["force-leave" | Args]) ->
    maybe
        {ok, SNode, Intent} ?=
            case Args of
                [N] ->
                    {ok, N, by_remote};
                ["--force", N] ->
                    {ok, N, force_kick};
                _ ->
                    %% Print usage:
                    cluster([]),
                    error
            end,
        Node = ekka_node:parse_name(SNode),
        case emqx_cluster:force_leave(Node, Intent) of
            ok ->
                emqx_ctl:print("Remove the node from cluster successfully.~n"),
                cluster(["status"]);
            ignore ->
                emqx_ctl:print("Ignore.~n");
            {error, Reason} = Error ->
                format_cluster_error(
                    "Failed to remove the node from cluster",
                    Reason
                ),
                Error
        end
    end;
cluster(["status"]) ->
    emqx_ctl:print("Cluster status: ~p~n", [cluster_info()]);
cluster(["status", "--json"]) ->
    Info = sort_map_list_fields(cluster_info()),
    emqx_ctl:print("~ts~n", [emqx_utils_json:best_effort_json(Info)]);
cluster(["discovery", "enable"]) ->
    enable_autocluster();
cluster(["core", "rebalance", "plan"]) ->
    Result = mria_rebalance:start(),
    emqx_ctl:print("~p~n", [Result]);
cluster(["core", "rebalance", "status"]) ->
    Result = mria_rebalance:status(),
    emqx_ctl:print("~p~n", [Result]);
cluster(["core", "rebalance", "confirm"]) ->
    Result = mria_rebalance:confirm(),
    emqx_ctl:print("~p~n", [Result]);
cluster(["core", "rebalance", "abort"]) ->
    Result = mria_rebalance:abort(),
    emqx_ctl:print("~p~n", [Result]);
cluster(_) ->
    emqx_ctl:usage([
        {"cluster join <Node>", "Join the cluster"},
        {"cluster leave [--force]", "Leave the cluster"},
        {"cluster force-leave [--force] <Node>", "Force the node leave from cluster"},
        {"cluster status [--json]", "Cluster status"},
        {"cluster discovery enable", "Enable and run automatic cluster discovery (if configured)"},
        {"cluster core rebalance plan", "Plan rebalancing of replicants against cores"},
        {"cluster core rebalance status", "Check status of replicant rebalance"},
        {"cluster core rebalance confirm", "Execute the planned rebalance"},
        {"cluster core rebalance abort", "Abort the ongoing rebalance"}
    ]).

cluster_audit_args(Args) -> Args.

format_cluster_error(_, nonempty_ds_site) ->
    emqx_ctl:warning(
        "Operation is unsafe: "
        "Node is still responsible for one or more DS shard replicas. "
        "Consult `emqx ctl ds info' for details.~n"
    );
format_cluster_error(Msg, Reason) ->
    emqx_ctl:print("~s: ~0p~n", [Msg, Reason]).

%% sort lists for deterministic output
sort_map_list_fields(Map) when is_map(Map) ->
    lists:foldl(
        fun sort_map_list_field/2,
        Map,
        maps:keys(Map)
    ).

sort_map_list_field(Field, Map) ->
    case maps:get(Field, Map) of
        [_ | _] = L -> Map#{Field := lists:sort(L)};
        _ -> Map
    end.

enable_autocluster() ->
    classy_autocluster:enable(),
    emqx_ctl:print("Automatic cluster discovery enabled.~n").

maybe_disable_autocluster() ->
    classy_autocluster:disable(),
    emqx_ctl:print(
        "Automatic cluster discovery is disabled on this node: ~p to avoid"
        " re-joining the same cluster again, if the node is not stopped soon."
        " To enable it run: 'emqx ctl cluster discovery enable' or restart the node.~n",
        [node()]
    ).

%%--------------------------------------------------------------------
%% @doc Query clients

clients(["list"]) ->
    case ets:info(?CHAN_TAB, size) of
        0 -> emqx_ctl:print("No clients.~n");
        _ -> dump(?CHAN_TAB, client)
    end;
clients(["stats", FilePath | Args]) ->
    maybe
        {ok, Opts} ?= parse_dump_stats_args(Args),
        BatchSize = maps:get(batch_size, Opts, 1000),
        SleepMs = maps:get(sleep_ms, Opts, 10),
        dump_client_stats(FilePath, BatchSize, SleepMs)
    else
        {error, Msg} ->
            emqx_ctl:print("[error] ~s~n", [Msg])
    end;
clients(["show", ClientId]) ->
    if_client(ClientId, fun print/1);
clients(["kick", ClientId]) ->
    ok = emqx_cm:kick_session(bin(ClientId)),
    emqx_ctl:print("ok~n");
clients(_) ->
    emqx_ctl:usage([
        {"clients list", "List all clients"},
        {"clients stats <File> [--batch <Size>] [--sleep <Ms>]\n",
            "Dump statistic data for all clients in csv format to the given file.\n"
            "--batch controls processing speed (default: 1000),\n"
            "--sleep controls delay between batches (default: 10ms).\n"},
        {"clients show <ClientId>", "Show a client"},
        {"clients kick <ClientId>", "Kick out a client"}
    ]).

clients_audit_args(Args) -> Args.

'session-top'(["status"]) ->
    print_session_top_status(emqx_session_top_collector:status());
'session-top'(["cancel"]) ->
    case emqx_session_top_collector:cancel() of
        {ok, cancelled} ->
            emqx_ctl:print("Session top scan cancelled.~n");
        {error, not_running} ->
            emqx_ctl:print("[error] No session-top scan is running.~n")
    end;
'session-top'(Args) ->
    case parse_session_top_args(Args) of
        {ok, Opts} ->
            run_session_top(Opts);
        {error, Msg} ->
            maybe_print_session_top_arg_error(Msg),
            session_top_usage()
    end.

'session-top_audit_args'(Args) -> Args.

maybe_print_session_top_arg_error(Msg) ->
    case iolist_to_binary(Msg) of
        <<"Invalid ", _/binary>> ->
            emqx_ctl:print("[error] ~s~n", [Msg]);
        _ ->
            ok
    end.

session_top_usage() ->
    emqx_ctl:usage([
        {
            "session-top status",
            "Show the running scan or the latest finished scan.\n"
            "The latest finished status is kept until the next scan starts."
        },
        {
            "session-top cancel",
            "Cancel the running session-top scan."
        },
        {
            "session-top --out <File>\n"
            "  [--count <K>]\n"
            "  [--sort <SortBy>]\n"
            "  [--batch <Size>]\n"
            "  [--sleep <Ms>]",
            "Write cluster top sessions to a new CSV file.\n"
            "Result row limit, default: 10, max: 1000.\n"
            "SortBy: mqueue_length | total_payload_bytes.\n"
            "Rows per local scan batch, default: 1000.\n"
            "Delay between batches, default: 1ms."
        }
    ]).

run_session_top(Opts) ->
    OutFile = maps:get(out, Opts),
    case ensure_out_file_absent(OutFile) of
        ok ->
            Completion = fun(Rows) -> complete_session_top(OutFile, Rows) end,
            case emqx_session_top_collector:run(maps:remove(out, Opts), Completion) of
                {ok, _Pid} ->
                    print_session_top_started(Opts);
                {error, busy} ->
                    emqx_ctl:print("[error] A session-top scan is already running.~n");
                {error, {busy, Collector}} ->
                    emqx_ctl:print(
                        "[error] A session-top scan initiated on ~p is already running "
                        "on this node.~n",
                        [Collector]
                    )
            end;
        {error, eexist} ->
            emqx_ctl:print("[error] Output file already exists: ~ts~n", [OutFile]);
        {error, Reason} ->
            emqx_ctl:print("[error] Failed to check output file: ~p~n", [Reason])
    end.

complete_session_top(OutFile, Rows) ->
    case write_session_top_csv(OutFile, Rows) of
        ok ->
            ?SLOG(info, #{
                msg => session_top_written,
                file => OutFile,
                rows => length(Rows)
            }),
            ok;
        {error, Reason} = Error ->
            ?SLOG(error, #{
                msg => session_top_write_failed,
                file => OutFile,
                reason => Reason
            }),
            Error
    end.

write_session_top_csv(OutFile, Rows) ->
    case file:open(OutFile, [write, exclusive, raw, binary]) of
        {ok, IoDev} ->
            try
                write_session_top_csv_chunks(IoDev, [
                    <<"clientid,node,mqueue_length,total_payload_bytes,inflight_count\n">>,
                    session_top_csv_rows(Rows)
                ])
            after
                _ = file:close(IoDev)
            end;
        {error, Reason} ->
            {error, Reason}
    end.

write_session_top_csv_chunks(_IoDev, []) ->
    ok;
write_session_top_csv_chunks(IoDev, [Chunk | More]) ->
    case file:write(IoDev, Chunk) of
        ok -> write_session_top_csv_chunks(IoDev, More);
        {error, Reason} -> {error, Reason}
    end.

session_top_csv_rows(Rows) ->
    [session_top_csv_row(Row) || Row <- Rows].

session_top_csv_row(Row) ->
    [
        session_top_csv_cell(maps:get(clientid, Row)),
        <<",">>,
        session_top_csv_cell(maps:get(node, Row)),
        <<",">>,
        integer_to_binary(maps:get(mqueue_length, Row)),
        <<",">>,
        integer_to_binary(maps:get(total_payload_bytes, Row)),
        <<",">>,
        integer_to_binary(maps:get(inflight_count, Row)),
        $\n
    ].

session_top_csv_cell(Value) when is_binary(Value) ->
    quote_session_top_csv_cell(Value);
session_top_csv_cell(Value) when is_atom(Value) ->
    quote_session_top_csv_cell(atom_to_binary(Value, utf8)).

quote_session_top_csv_cell(Bin) ->
    case
        lists:any(
            fun(Pattern) -> binary:match(Bin, Pattern) =/= nomatch end,
            [<<",">>, <<"\"">>, <<"\n">>, <<"\r">>]
        )
    of
        true -> [$", binary:replace(Bin, <<"\"">>, <<"\"\"">>, [global]), $"];
        false -> Bin
    end.

print_session_top_started(Opts) ->
    emqx_ctl:print(
        "Session top scan started.~n"
        "Status: running~n"
        "Output: ~ts~n"
        "Batch size: ~B~n"
        "Sleep: ~B ms~n"
        "Run 'emqx ctl session-top status' to check progress.~n",
        [
            maps:get(out, Opts),
            maps:get(batch_size, Opts, 1000),
            maps:get(sleep_ms, Opts, 1)
        ]
    ).

print_session_top_status(#{status := idle}) ->
    emqx_ctl:print("Status: idle~nNo session-top scan is running.~n");
print_session_top_status(
    #{
        status := running,
        count := Count,
        sort := Sort,
        batch_size := BatchSize,
        sleep_ms := SleepMs,
        cluster_nodes := ClusterNodes
    } = Status
) ->
    emqx_ctl:print(
        "Status: running~n"
        "Limit: ~B~n"
        "Sort by: ~s~n"
        "Batch size: ~B~n"
        "Sleep: ~B ms~n"
        "Cluster nodes: ~B~n",
        [Count, atom_to_list(Sort), BatchSize, SleepMs, ClusterNodes]
    ),
    maybe_print_session_top_bad_replies(Status);
print_session_top_status(#{
    status := cancelled,
    reason := Reason
}) ->
    emqx_ctl:print(
        "Status: cancelled~n"
        "Reason: ~p~n",
        [Reason]
    );
print_session_top_status(Status = #{status := completed, rows := Rows}) ->
    emqx_ctl:print(
        "Status: completed~n"
        "Result rows: ~B~n",
        [Rows]
    ),
    maybe_print_session_top_bad_replies(Status);
print_session_top_status(Status = #{status := failed, reason := Reason}) ->
    emqx_ctl:print(
        "Status: failed~n"
        "Reason: ~p~n",
        [Reason]
    ),
    maybe_print_session_top_bad_replies(Status).

maybe_print_session_top_bad_replies(#{bad_replies := BadReplies}) ->
    emqx_ctl:print("Bad replies: ~p~n", [BadReplies]);
maybe_print_session_top_bad_replies(_Status) ->
    ok.

%%--------------------------------------------------------------------
%% @private Dump client statistics to CSV file

dump_client_stats(FilePath, BatchSize, SleepMs) ->
    try
        case ets:info(?CHAN_INFO_TAB, size) of
            0 ->
                emqx_ctl:print("No clients found.~n");
            TotalRows ->
                emqx_ctl:print(
                    "Found ~w clients. Starting dump with batch size ~w, sleep ~wms...~n", [
                        TotalRows, BatchSize, SleepMs
                    ]
                ),
                write_client_stats_csv(FilePath, TotalRows, BatchSize, SleepMs)
        end
    catch
        Error:Reason:Stack ->
            emqx_ctl:print("[error] Failed to dump client stats: ~p:~p~n", [Error, Reason]),
            ?SLOG(error, #{
                msg => "dump_client_stats_failed",
                error => Error,
                reason => Reason,
                stacktrace => Stack
            })
    end.

write_client_stats_csv(FilePath, TotalRows, BatchSize, SleepMs) ->
    CsvHeader =
        "timestamp,clientid,recv_oct,recv_cnt,send_oct,send_cnt,"
        "subscriptions_cnt,awaiting_rel_cnt,mqueue_len,mqueue_dropped\n",

    case file:open(FilePath, [write, raw]) of
        {ok, FileHandle} ->
            try
                ok = file:write(FileHandle, CsvHeader),
                Config = #{
                    file_handle => FileHandle,
                    total_rows => TotalRows,
                    batch_size => BatchSize,
                    sleep_ms => SleepMs
                },
                ok = traverse_chain_info(Config),
                emqx_ctl:print("Client statistics dumped to ~s~n", [FilePath])
            after
                file:close(FileHandle)
            end;
        {error, Reason} ->
            emqx_ctl:print("[error] Failed to open file ~s: ~p~n", [FilePath, Reason])
    end.

%% @doc Traverse ETS table using ets:first/ets:next with configurable delays
traverse_chain_info(Config) ->
    traverse_chain_info(Config, 0, 0, ets:first(?CHAN_INFO_TAB)).

traverse_chain_info(Config, ProcessedCount, _BatchCount, '$end_of_table') ->
    #{total_rows := TotalRows} = Config,
    % Print final progress
    emqx_ctl:print("Progress: ~w/~w (100%) - Completed~n", [ProcessedCount, TotalRows]),
    ok;
traverse_chain_info(Config, ProcessedCount, BatchCount, Key) ->
    #{
        file_handle := FileHandle,
        total_rows := TotalRows,
        batch_size := BatchSize,
        sleep_ms := SleepMs
    } = Config,
    %% The table is an ordered_set, so ets:next/2 works even when `Key'
    %% was deleted while this batch slept.
    case ets:lookup(?CHAN_INFO_TAB, Key) of
        [{Key, Info, Stats}] ->
            _ = write_client_stats_row({Key, Info, Stats}, FileHandle),
            NewProcessedCount = ProcessedCount + 1,
            NewBatchCount = BatchCount + 1,
            case NewBatchCount >= BatchSize of
                true ->
                    %% Clients may connect during the dump, so cap the
                    %% progress at 100%.
                    ProgressPercent = min(100, (NewProcessedCount * 100) div TotalRows),
                    emqx_ctl:print("Progress: ~w/~w (~w%)~n", [
                        NewProcessedCount, TotalRows, ProgressPercent
                    ]),
                    %% Sleep between batches to reduce CPU load
                    timer:sleep(SleepMs),
                    NextKey = ets:next(?CHAN_INFO_TAB, Key),
                    traverse_chain_info(Config, NewProcessedCount, 0, NextKey);
                false ->
                    NextKey = ets:next(?CHAN_INFO_TAB, Key),
                    traverse_chain_info(Config, NewProcessedCount, NewBatchCount, NextKey)
            end;
        [] ->
            %% Key not found, skip to next
            NextKey = ets:next(?CHAN_INFO_TAB, Key),
            traverse_chain_info(Config, ProcessedCount, BatchCount, NextKey)
    end.

write_client_stats_row({{ClientId, _Pid}, _Info, StatsRef}, FileHandle) ->
    Timestamp = erlang:system_time(millisecond),

    % Extract stats from the stats array of the channel
    StatsMap = maps:from_list(emqx_chan_stats:to_list(StatsRef)),
    RecvOct = maps:get(recv_oct, StatsMap, 0),
    %% The `recv_cnt` and `send_cnt` columns hold the packet counters.
    RecvCnt = maps:get(recv_pkt, StatsMap, 0),
    SendOct = maps:get(send_oct, StatsMap, 0),
    SendCnt = maps:get(send_pkt, StatsMap, 0),

    % Extract session info from Stats (these are available in the stats)
    SubscriptionsCnt = maps:get(subscriptions_cnt, StatsMap, 0),
    AwaitingRelCnt = maps:get(awaiting_rel_cnt, StatsMap, 0),
    MqueueLen = maps:get(mqueue_len, StatsMap, 0),
    MqueueDropped = maps:get(mqueue_dropped, StatsMap, 0),

    % Escape the clientid for CSV
    EscapedClientId = emqx_utils_csv:escape_field(ClientId),

    % Format CSV row
    CsvRow = io_lib:format("~w,~ts,~w,~w,~w,~w,~w,~w,~w,~w\n", [
        Timestamp,
        EscapedClientId,
        % recv_oct
        RecvOct,
        % recv_cnt
        RecvCnt,
        % send_oct
        SendOct,
        % send_cnt
        SendCnt,
        SubscriptionsCnt,
        AwaitingRelCnt,
        MqueueLen,
        MqueueDropped
    ]),

    _ = file:write(FileHandle, CsvRow),
    FileHandle.

if_client(ClientId, Fun) ->
    case ets:lookup(?CHAN_TAB, (bin(ClientId))) of
        [] -> emqx_ctl:print("Not Found.~n");
        [Channel] -> Fun({client, Channel})
    end.

%%--------------------------------------------------------------------
%% @doc Topics Command

topics(["list"]) ->
    Res =
        emqx_router:foldr_routes(
            fun(Route, Acc) -> [print({emqx_topic, Route}) | Acc] end,
            []
        ),
    case Res of
        [] -> emqx_ctl:print("No topics.~n");
        _ -> ok
    end;
topics(["show", Topic]) ->
    Routes = emqx_router:lookup_routes(bin(Topic)),
    lists:foreach(fun(Route) -> print({emqx_topic, Route}) end, Routes);
topics(_) ->
    emqx_ctl:usage([
        {"topics list", "List all topics"},
        {"topics show <Topic>", "Show a topic"}
    ]).

topics_audit_args(Args) -> Args.

subscriptions(["list"]) ->
    case ets:info(?SUBOPTION, size) of
        0 ->
            emqx_ctl:print("No subscriptions.~n");
        _ ->
            lists:foreach(
                fun(SubOption) ->
                    print({?SUBOPTION, SubOption})
                end,
                ets:tab2list(?SUBOPTION)
            )
    end;
subscriptions(["show", ClientId0]) ->
    ClientId = bin(ClientId0),
    case emqx_broker:subopts_by_clientid(ClientId) of
        [] ->
            emqx_ctl:print("Not Found.~n");
        Subs ->
            lists:foreach(
                fun({Topic, Options}) -> print_subopts(ClientId, Topic, Options) end, Subs
            )
    end;
subscriptions(["add", ClientId, Topic, QoS]) ->
    if_valid_qos(QoS, fun(IntQos) ->
        case ets:lookup(?CHAN_TAB, bin(ClientId)) of
            [] ->
                emqx_ctl:print("Error: Channel not found!");
            [{_, Pid}] ->
                {Topic1, Options} = emqx_topic:parse(bin(Topic)),
                Pid ! {force_subscribe, [{Topic1, Options#{qos => IntQos}}]},
                emqx_ctl:print("ok~n")
        end
    end);
subscriptions(["del", ClientId, Topic]) ->
    case ets:lookup(?CHAN_TAB, bin(ClientId)) of
        [] ->
            emqx_ctl:print("Error: Channel not found!");
        [{_, Pid}] ->
            Pid ! {unsubscribe, [emqx_topic:parse(bin(Topic))]},
            emqx_ctl:print("ok~n")
    end;
subscriptions(_) ->
    emqx_ctl:usage(
        [
            {"subscriptions list", "List all subscriptions"},
            {"subscriptions show <ClientId>", "Show subscriptions of a client"},
            {"subscriptions add <ClientId> <Topic> <QoS>", "Add a static subscription manually"},
            {"subscriptions del <ClientId> <Topic>", "Delete a static subscription manually"}
        ]
    ).

subscriptions_audit_args(Args) -> Args.

if_valid_qos(QoS, Fun) ->
    try list_to_integer(QoS) of
        Int when ?IS_QOS(Int) -> Fun(Int);
        _ -> emqx_ctl:print("QoS should be 0, 1, 2~n")
    catch
        _:_ ->
            emqx_ctl:print("QoS should be 0, 1, 2~n")
    end.

%%--------------------------------------------------------------------
%% @doc vm command

vm([]) ->
    vm(["all"]);
vm(["all"]) ->
    lists:foreach(fun(Name) -> vm([Name]) end, ["load", "memory", "process", "io", "ports"]);
vm(["load"]) ->
    lists:foreach(
        fun({L, V}) -> emqx_ctl:print("cpu/~-20s: ~w~n", [L, V]) end,
        emqx_vm:loads()
    );
vm(["memory"]) ->
    lists:foreach(
        fun({Cat, Val}) -> emqx_ctl:print("memory/~-17s: ~w~n", [Cat, Val]) end,
        erlang:memory()
    );
vm(["process"]) ->
    lists:foreach(
        fun({Name, Key}) ->
            emqx_ctl:print("process/~-16s: ~w~n", [Name, erlang:system_info(Key)])
        end,
        [{limit, process_limit}, {count, process_count}]
    );
vm(["io"]) ->
    IoInfo = lists:usort(lists:flatten(erlang:system_info(check_io))),
    lists:foreach(
        fun(Key) ->
            emqx_ctl:print("io/~-21s: ~w~n", [Key, proplists:get_value(Key, IoInfo)])
        end,
        [max_fds, active_fds]
    );
vm(["ports"]) ->
    lists:foreach(
        fun({Name, Key}) ->
            emqx_ctl:print("ports/~-18s: ~w~n", [Name, erlang:system_info(Key)])
        end,
        [{count, port_count}, {limit, port_limit}]
    );
vm(_) ->
    emqx_ctl:usage([
        {"vm all", "Show info of Erlang VM"},
        {"vm load", "Show load of Erlang VM"},
        {"vm memory", "Show memory of Erlang VM"},
        {"vm process", "Show process of Erlang VM"},
        {"vm io", "Show IO of Erlang VM"},
        {"vm ports", "Show Ports of Erlang VM"}
    ]).

vm_audit_args(Args) -> Args.

%%--------------------------------------------------------------------
%% @doc mnesia Command

mnesia([]) ->
    _ = mnesia:system_info(),
    ok;
mnesia(_) ->
    emqx_ctl:usage([{"mnesia", "Mnesia system info"}]).

mnesia_audit_args(Args) -> Args.

%%--------------------------------------------------------------------
%% @doc Logger Command

log(["set-level", Level]) ->
    case emqx_utils:safe_to_existing_atom(Level) of
        {ok, Level1} ->
            case emqx_logger:set_log_level(Level1) of
                ok -> emqx_ctl:print("~ts~n", [Level]);
                Error -> emqx_ctl:print("[error] set overall log level failed: ~p~n", [Error])
            end;
        _ ->
            emqx_ctl:print("[error] invalid level: ~p~n", [Level])
    end;
log(["primary-level"]) ->
    Level = emqx_logger:get_primary_log_level(),
    emqx_ctl:print("~ts~n", [Level]);
log(["primary-level", Level]) ->
    case emqx_utils:safe_to_existing_atom(Level) of
        {ok, Level1} ->
            _ = emqx_logger:set_primary_log_level(Level1),
            ok;
        _ ->
            emqx_ctl:print("[error] invalid level: ~p~n", [Level])
    end,
    emqx_ctl:print("~ts~n", [emqx_logger:get_primary_log_level()]);
log(["outputs", "list"]) ->
    LogConf = emqx_conf:get_raw([log], #{}),
    lists:foreach(fun print_log_output/1, log_outputs(LogConf)),
    ok;
log(["outputs", "set-level", Name, Level]) ->
    case emqx_utils:safe_to_existing_atom(Level) of
        {ok, _} ->
            case log_output_path(Name, <<"level">>, emqx_conf:get_raw([log], #{})) of
                {ok, Path, OutputName} ->
                    update_log_output_level(Path, unicode:characters_to_binary(Level), OutputName);
                {error, Reason} ->
                    emqx_ctl:print("[error] ~ts~n", [Reason])
            end;
        _ ->
            emqx_ctl:print("[error] invalid level: ~p~n", [Level])
    end;
log(["outputs", "enable", Name]) ->
    case log_output_path(Name, <<"enable">>, emqx_conf:get_raw([log], #{})) of
        {ok, Path, OutputName} ->
            update_log_output(Path, true, OutputName);
        {error, Reason} ->
            emqx_ctl:print("[error] ~ts~n", [Reason])
    end;
log(["outputs", "disable", Name]) ->
    case log_output_path(Name, <<"enable">>, emqx_conf:get_raw([log], #{})) of
        {ok, Path, OutputName} ->
            update_log_output(Path, false, OutputName);
        {error, Reason} ->
            emqx_ctl:print("[error] ~ts~n", [Reason])
    end;
log(["handlers", "list"]) ->
    _ = [
        emqx_ctl:print(
            "LogHandler(id=~ts, level=~ts, destination=~ts, status=~ts)~n",
            [Id, Level, Dst, Status]
        )
     || #{
            id := Id,
            level := Level,
            dst := Dst,
            status := Status
        } <- emqx_logger:get_log_handlers()
    ],
    ok;
log(["handlers", "start", HandlerId]) ->
    case emqx_utils:safe_to_existing_atom(HandlerId) of
        {ok, HandlerId1} ->
            case emqx_logger:start_log_handler(HandlerId1) of
                ok ->
                    emqx_ctl:print("log handler ~ts started~n", [HandlerId]);
                {error, Reason} ->
                    emqx_ctl:print("[error] failed to start log handler ~ts: ~p~n", [
                        HandlerId, Reason
                    ])
            end;
        _ ->
            emqx_ctl:print("[error] invalid handler:~ts~n", [HandlerId])
    end;
log(["handlers", "stop", HandlerId]) ->
    case emqx_utils:safe_to_existing_atom(HandlerId) of
        {ok, HandlerId1} ->
            case emqx_logger:stop_log_handler(HandlerId1) of
                ok ->
                    emqx_ctl:print("log handler ~ts stopped~n", [HandlerId1]);
                {error, Reason} ->
                    emqx_ctl:print("[error] failed to stop log handler ~ts: ~p~n", [
                        HandlerId1, Reason
                    ])
            end;
        _ ->
            emqx_ctl:print("[error] invalid handler:~ts~n", [HandlerId])
    end;
log(["handlers", "set-level", HandlerId, Level]) ->
    case emqx_utils:safe_to_existing_atom(HandlerId) of
        {ok, HandlerId1} ->
            case emqx_utils:safe_to_existing_atom(Level) of
                {ok, Level1} ->
                    case emqx_logger:set_log_handler_level(HandlerId1, Level1) of
                        ok ->
                            #{level := NewLevel} = emqx_logger:get_log_handler(HandlerId1),
                            emqx_ctl:print("~ts~n", [NewLevel]);
                        {error, Error} ->
                            emqx_ctl:print("[error] ~p~n", [Error])
                    end;
                _ ->
                    emqx_ctl:print("[error] invalid level:~p~n", [Level])
            end;
        _ ->
            emqx_ctl:print("[error] invalid handler:~ts~n", [HandlerId])
    end;
log(_) ->
    emqx_ctl:usage(
        [
            {"log set-level <Level>", "Set the overall log level"},
            {"log primary-level", "Show the primary log level now"},
            {"log primary-level <Level>", "Set the primary log level"},
            {"log outputs list", "Show configured log outputs"},
            {"log outputs enable <name>", "Enable console, file, or a file handler name"},
            {"log outputs disable <name>", "Disable console, file, or a file handler name"},
            {"log outputs set-level <name> <Level>",
                "Set log level for console, file, or a file handler name"}
        ]
    ).

log_audit_args(Args) -> Args.

log_outputs(LogConf) ->
    Console = maps:get(<<"console">>, LogConf, #{}),
    Files = maps:get(<<"file">>, LogConf, #{}),
    [
        #{
            name => <<"console">>,
            level => maps:get(<<"level">>, Console, undefined),
            destination => <<"console">>,
            status => output_status(Console)
        }
        | [
            #{
                name => log_file_output_name(Name),
                level => maps:get(<<"level">>, FileConf, undefined),
                destination => maps:get(<<"path">>, FileConf, <<>>),
                status => output_status(FileConf)
            }
         || {Name, FileConf} <- lists:sort(maps:to_list(Files))
        ]
    ].

log_file_output_name(<<"default">>) ->
    <<"file">>;
log_file_output_name(Name) ->
    Name.

output_status(#{<<"enable">> := true}) ->
    <<"enabled">>;
output_status(_) ->
    <<"disabled">>.

print_log_output(#{
    name := Name,
    level := Level,
    destination := Destination,
    status := Status
}) ->
    emqx_ctl:print(
        "LogOutput(name=~ts, level=~ts, destination=~ts, status=~ts)~n",
        [Name, fmt_cli(Level), fmt_cli(Destination), Status]
    ).

log_output_path("console", Field, _LogConf) ->
    {ok, [<<"console">>, Field], <<"console">>};
log_output_path("file", Field, _LogConf) ->
    {ok, [<<"file">>, <<"default">>, Field], <<"file">>};
log_output_path("default", Field, _LogConf) ->
    {ok, [<<"file">>, <<"default">>, Field], <<"file">>};
log_output_path(Name, Field, LogConf) ->
    NameBin = unicode:characters_to_binary(Name),
    Files = maps:get(<<"file">>, LogConf, #{}),
    case maps:is_key(NameBin, Files) of
        true ->
            {ok, [<<"file">>, NameBin, Field], NameBin};
        false ->
            {error, iolist_to_binary(io_lib:format("unknown log output: ~ts", [Name]))}
    end.

update_log_output(Path, Enable, OutputName) ->
    LogConf0 = emqx_conf:get_raw([log], #{}),
    LogConf = emqx_utils_maps:deep_put(Path, LogConf0, Enable),
    case emqx_conf:update([log], LogConf, ?LOG_UPDATE_OPTS) of
        {ok, _} ->
            emqx_ctl:print("log output ~ts ~ts~n", [
                OutputName,
                case Enable of
                    true -> <<"enabled">>;
                    false -> <<"disabled">>
                end
            ]),
            ok;
        {error, Reason} = Error ->
            emqx_ctl:print("[error] failed to update log output ~ts: ~0p~n", [OutputName, Reason]),
            Error
    end.

update_log_output_level(Path, Level, OutputName) ->
    LogConf0 = emqx_conf:get_raw([log], #{}),
    LogConf = emqx_utils_maps:deep_put(Path, LogConf0, Level),
    case emqx_conf:update([log], LogConf, ?LOG_UPDATE_OPTS) of
        {ok, _} ->
            emqx_ctl:print("log output ~ts level set to ~ts~n", [OutputName, Level]),
            ok;
        {error, Reason} = Error ->
            emqx_ctl:print("[error] failed to update log output ~ts level: ~0p~n", [
                OutputName, Reason
            ]),
            Error
    end.

fmt_cli(undefined) ->
    <<"">>;
fmt_cli(Value) when is_binary(Value) ->
    Value;
fmt_cli(Value) when is_atom(Value) ->
    atom_to_binary(Value, utf8);
fmt_cli(Value) ->
    iolist_to_binary(io_lib:format("~0p", [Value])).

%%--------------------------------------------------------------------
%% @doc Trace Command

trace(["list"]) ->
    case emqx_trace_handler:running() of
        [] ->
            emqx_ctl:print("Trace is empty~n", []);
        Traces ->
            lists:foreach(
                fun(#{filter := {Type, Filter}, level := Level, dst := Dst}) ->
                    emqx_ctl:print("Trace(~s=~s, level=~s, destination=~0p)~n", [
                        Type, Filter, Level, Dst
                    ])
                end,
                Traces
            )
    end;
trace(["stop", Operation, Filter0]) ->
    case trace_type(Operation, Filter0, text) of
        {ok, Filter, _} -> trace_off(Filter);
        error -> trace([])
    end;
trace(["start", Operation, ClientId, LogFile]) ->
    trace(["start", Operation, ClientId, LogFile, "all"]);
trace(["start", Operation, Filter0, LogFile, Level]) ->
    trace(["start", Operation, Filter0, LogFile, Level, text]);
trace(["start", Operation, Filter0, LogFile, Level, Formatter0]) ->
    case trace_type(Operation, Filter0, Formatter0) of
        {ok, Filter, Formatter} ->
            trace_on(Filter, list_to_existing_atom(Level), LogFile, Formatter);
        error ->
            trace([])
    end;
trace(_) ->
    emqx_ctl:usage([
        {"trace list", "List all traces started on local node"},
        {"trace start client <ClientId> <File> [<Level>] [<Formatter>]",
            "Traces for a client on local node (Formatter=text|json)"},
        {"trace stop  client <ClientId>", "Stop tracing for a client on local node"},
        {"trace start topic  <Topic>    <File> [<Level>] [<Formatter>]",
            "Traces for a topic on local node (Formatter=text|json)"},
        {"trace stop  topic  <Topic> ", "Stop tracing for a topic on local node"},
        {"trace start ip_address  <IP>    <File> [<Level>] [<Formatter>]",
            "Traces for a client ip on local node (Formatter=text|json)"},
        {"trace stop  ip_address  <IP> ", "Stop tracing for a client ip on local node"},
        {"trace start ruleid  <RuleID>    <File> [<Level>] [<Formatter>]",
            "Traces for a rule ID on local node (Formatter=text|json)"},
        {"trace stop  ruleid  <RuleID> ", "Stop tracing for a rule ID on local node"}
    ]).

trace_audit_args(Args) -> Args.

trace_on(Filter = {Type, Value}, Level, LogFile, Formatter) ->
    Name = trace_name(Filter),
    HandlerId = emqx_trace_handler:fallback_handler_id(?MODULE_STRING, Name),
    case emqx_trace_handler:install(HandlerId, Name, Filter, Level, LogFile, Formatter) of
        ok ->
            emqx_trace:check(),
            emqx_ctl:print("trace ~s ~s successfully~n", [Type, Value]);
        {error, Error} ->
            emqx_ctl:print("[error] trace ~s ~s: ~p~n", [Type, Value, Error])
    end.

trace_off(Filter = {Type, Value}) ->
    Name = trace_name(Filter),
    HandlerId = emqx_trace_handler:fallback_handler_id(?MODULE_STRING, Name),
    ?TRACE("CLI", "trace_stopping", #{Type => Value}),
    case emqx_trace_handler:uninstall(HandlerId) of
        ok ->
            emqx_trace:check(),
            emqx_ctl:print("stop tracing ~s ~s successfully~n", [Type, Value]);
        {error, Error} ->
            emqx_ctl:print("[error] stop tracing ~s ~s: ~p~n", [Type, Value, Error])
    end.

trace_name({_Type, Filter}) ->
    %% NOTE: Asserting the resulting name is valid UTF-8, not expected to fail.
    Name = iolist_to_binary(["CLI-", Filter]),
    Name = unicode:characters_to_binary(Name, utf8).

%%--------------------------------------------------------------------
%% @doc Trace Cluster Command
-define(DEFAULT_TRACE_DURATION, "1800").

traces(["list"]) ->
    %% The CLI runs as global administrator; an empty request map signals
    %% the global namespace to the handler (no auth_meta = global).
    {200, List} = emqx_mgmt_api_trace:trace(get, #{}),
    case List of
        [] ->
            emqx_ctl:print("Cluster Trace is empty~n", []);
        _ ->
            lists:foreach(
                fun(Trace) ->
                    #{
                        type := Type,
                        name := Name,
                        status := Status,
                        log_size := LogSize
                    } = Trace,
                    emqx_ctl:print(
                        "Trace(~s: ~s=~s, ~s, LogSize:~0p)~n",
                        [Name, Type, maps:get(Type, Trace), Status, LogSize]
                    )
                end,
                List
            )
    end;
traces(["stop", Name]) ->
    trace_cluster_off(Name);
traces(["delete", Name]) ->
    trace_cluster_del(Name);
traces(["start", Name, Operation, Filter]) ->
    traces(["start", Name, Operation, Filter, ?DEFAULT_TRACE_DURATION]);
traces(["start", Name, Operation, Filter, DurationS]) ->
    traces(["start", Name, Operation, Filter, DurationS, text]);
traces(["start", Name, Operation, Filter0, DurationS, Formatter0]) ->
    case trace_type(Operation, Filter0, Formatter0) of
        {ok, Filter, Formatter} -> trace_cluster_on(Name, Filter, DurationS, Formatter);
        error -> traces([])
    end;
traces(_) ->
    emqx_ctl:usage([
        {"traces list", "List all cluster traces started"},
        {"traces start <Name> client <ClientId> [<Duration>] [<Formatter>]",
            "Traces for a client in cluster (Formatter=text|json)"},
        {"traces start <Name> topic <Topic> [<Duration>] [<Formatter>]",
            "Traces for a topic in cluster (Formatter=text|json)"},
        {"traces start <Name> ruleid <RuleID> [<Duration>] [<Formatter>]",
            "Traces for a rule ID in cluster (Formatter=text|json)"},
        {"traces start <Name> ip_address <IPAddr> [<Duration>] [<Formatter>]",
            "Traces for a client IP in cluster\n"
            "Trace will start immediately on all nodes, including the core and replicant,\n"
            "and will end after <Duration> seconds. The default value for <Duration> is "
            ?DEFAULT_TRACE_DURATION
            " seconds. (Formatter=text|json)"},
        {"traces stop <Name>", "Stop trace in cluster"},
        {"traces delete <Name>", "Delete trace in cluster"}
    ]).

traces_audit_args(Args) -> Args.

trace_cluster_on(Name, Filter = {Type, Value}, DurationS0, Formatter) ->
    Now = emqx_trace:now_second(),
    DurationS = list_to_integer(DurationS0),
    Trace = #{
        name => bin(Name),
        filter => Filter,
        start_at => Now,
        end_at => Now + DurationS,
        formatter => Formatter
    },
    case emqx_trace:create(Trace) of
        {ok, _} ->
            emqx_ctl:print("cluster_trace ~p ~s ~s successfully~n", [Type, Value, Name]);
        {error, Error} ->
            emqx_ctl:print(
                "[error] cluster_trace ~s ~s=~s ~p~n",
                [Name, Type, Value, Error]
            )
    end.

trace_cluster_del(Name) ->
    case emqx_trace:delete(bin(Name)) of
        ok -> emqx_ctl:print("Del cluster_trace ~s successfully~n", [Name]);
        {error, Error} -> emqx_ctl:print("[error] Del cluster_trace ~s: ~p~n", [Name, Error])
    end.

trace_cluster_off(Name) ->
    case emqx_trace:update(bin(Name), false) of
        ok -> emqx_ctl:print("Stop cluster_trace ~s successfully~n", [Name]);
        {error, Error} -> emqx_ctl:print("[error] Stop cluster_trace ~s: ~p~n", [Name, Error])
    end.

trace_type(Op, Match, "text") -> trace_type(Op, Match, text);
trace_type(Op, Match, "json") -> trace_type(Op, Match, json);
trace_type("client", ClientId, Formatter) -> {ok, {clientid, bin(ClientId)}, Formatter};
trace_type("topic", Topic, Formatter) -> {ok, {topic, bin(Topic)}, Formatter};
trace_type("ip_address", IP, Formatter) -> {ok, {ip_address, bin(IP)}, Formatter};
trace_type("ruleid", RuleId, Formatter) -> {ok, {ruleid, bin(RuleId)}, Formatter};
trace_type(_, _, _) -> error.

%%--------------------------------------------------------------------
%% @doc Listeners Command

listeners([]) ->
    lists:foreach(
        fun({Id, Conf}) ->
            Bind = maps:get(bind, Conf),
            ResolvedAddress = maps:get(resolved_address, Conf),
            ResolvedAddressFrom = maps:get(resolved_address_from, Conf),
            Enable = maps:get(enable, Conf),
            Acceptors = maps:get(acceptors, Conf),
            ProxyProtocol = maps:get(proxy_protocol, Conf, undefined),
            Running = maps:get(running, Conf),
            case Running of
                true ->
                    CurrentConns =
                        case emqx_listeners:current_conns(Id, Bind) of
                            {error, _} -> [];
                            CC -> [{current_conn, CC}]
                        end,
                    MaxConn =
                        case emqx_listeners:max_conns(Id, Bind) of
                            {error, _} -> [];
                            MC -> [{max_conns, MC}]
                        end,
                    ShutdownCount =
                        case emqx_listeners:shutdown_count(Id, Bind) of
                            {error, _} -> [];
                            SC -> [{shutdown_count, {counters, 27, lists:sort(SC)}}]
                        end,
                    AcceptStats =
                        case emqx_listeners:accept_stats(Id, Bind) of
                            {error, _} -> [];
                            AS -> [{accept_stats, {counters, 26, AS}}]
                        end;
                false ->
                    CurrentConns = [],
                    MaxConn = [],
                    ShutdownCount = [],
                    AcceptStats = []
            end,
            %% `running` must stay the 5th line after the listener id: some
            %% scripts (e.g. .ci/docker-compose-file/scripts/run-emqx.sh,
            %% scripts/test/essential-auth-smoke/run.sh) grep a fixed number
            %% of lines after the id to find it. Append new fields after
            %% `running`, never insert them before it.
            Info =
                [
                    {listen_on, {string, emqx_listeners:format_bind(Bind)}},
                    {acceptors, Acceptors},
                    {proxy_protocol, ProxyProtocol},
                    {enable, Enable},
                    {running, Running},
                    {resolved_address, {string, ResolvedAddress}},
                    {resolved_address_from, {string, ResolvedAddressFrom}}
                ] ++ CurrentConns ++ MaxConn ++ ShutdownCount ++ AcceptStats,
            emqx_ctl:print("~ts~n", [Id]),
            lists:foreach(fun indent_print/1, Info)
        end,
        emqx_listeners:list()
    );
listeners(["stop", ListenerId]) ->
    case emqx_utils:safe_to_existing_atom(ListenerId) of
        {ok, ListenerId1} ->
            case emqx_listeners:stop_listener(ListenerId1) of
                ok ->
                    emqx_ctl:print("Stop ~ts listener successfully.~n", [ListenerId]);
                {error, Error} ->
                    emqx_ctl:print("Failed to stop ~ts listener: ~0p~n", [ListenerId, Error])
            end;
        _ ->
            emqx_ctl:print("Invalid listener: ~0p~n", [ListenerId])
    end;
listeners(["start", ListenerId]) ->
    case emqx_utils:safe_to_existing_atom(ListenerId) of
        {ok, ListenerId1} ->
            case emqx_listeners:start_listener(ListenerId1) of
                ok ->
                    emqx_ctl:print("Started ~ts listener successfully.~n", [ListenerId]);
                {error, Error} ->
                    emqx_ctl:print("Failed to start ~ts listener: ~0p~n", [ListenerId, Error])
            end;
        _ ->
            emqx_ctl:print("Invalid listener: ~0p~n", [ListenerId])
    end;
listeners(["restart", ListenerId]) ->
    case emqx_utils:safe_to_existing_atom(ListenerId) of
        {ok, ListenerId1} ->
            case emqx_listeners:restart_listener(ListenerId1) of
                ok ->
                    emqx_ctl:print("Restarted ~ts listener successfully.~n", [ListenerId]);
                {error, Error} ->
                    emqx_ctl:print("Failed to restart ~ts listener: ~0p~n", [ListenerId, Error])
            end;
        _ ->
            emqx_ctl:print("Invalid listener: ~0p~n", [ListenerId])
    end;
listeners(["enable", ListenerId, Enable0]) ->
    maybe
        {ok, Enable, Action} ?=
            case Enable0 of
                "true" ->
                    {ok, true, start};
                "false" ->
                    {ok, false, stop};
                _ ->
                    {error, badarg}
            end,
        {ok, #{type := Type, name := Name}} ?= emqx_listeners:parse_listener_id(ListenerId),
        #{<<"enable">> := OldEnable} ?= RawConf = emqx_conf:get_raw(
            [listeners, Type, Name], {error, not_found}
        ),
        {ok, AtomId} = emqx_utils:safe_to_existing_atom(ListenerId),
        ok ?=
            case Enable of
                OldEnable ->
                    %% `enable` and `running` may lose synchronization due to the start/stop commands
                    case Action of
                        start ->
                            emqx_listeners:start_listener(AtomId);
                        stop ->
                            emqx_listeners:stop_listener(AtomId)
                    end;
                _ ->
                    Conf = RawConf#{<<"enable">> := Enable},
                    case emqx_mgmt_listeners_conf:action(Type, Name, Action, Conf) of
                        {ok, _} ->
                            ok;
                        Error ->
                            Error
                    end
            end,
        emqx_ctl:print("Updated 'enable' to: '~0p' successfully.~n", [Enable])
    else
        {error, badarg} ->
            emqx_ctl:print("Invalid bool argument: ~0p~n", [Enable0]);
        {error, {invalid_listener_id, _Id}} ->
            emqx_ctl:print("Invalid listener: ~0p~n", [ListenerId]);
        {error, not_found} ->
            emqx_ctl:print("Listener not found: ~0p~n", [ListenerId]);
        {error, {already_started, _Pid}} ->
            emqx_ctl:print("Updated 'enable' to: '~0p' successfully.~n", [Enable0]);
        {error, Reason} ->
            emqx_ctl:print("Update listener: ~0p failed, Reason: ~0p~n", [
                ListenerId, Reason
            ])
    end;
listeners(["monitor", ListenerId, Duration | Opts]) ->
    case listeners_monitor(ListenerId, Duration, Opts) of
        {ok, File} ->
            emqx_ctl:print("Wrote ~ts~n", [File]);
        {error, Reason} ->
            print_monitor_error(Reason, ListenerId, Duration, Opts)
    end;
listeners(_) ->
    emqx_ctl:usage([
        {"listeners", "List listeners"},
        {"listeners stop    <Identifier>", "Stop a listener"},
        {"listeners start   <Identifier>", "Start a listener"},
        {"listeners restart <Identifier>", "Restart a listener"},
        {"listeners enable <Identifier> <true/false>", "Enable or disable a listener"},
        {"listeners monitor <Identifier> <Duration> --out <Path> [--top <N>]",
            "Count the connections a TCP or SSL listener on this node accepts or refuses,\n"
            "by client IP, for Duration (1s to 1h, e.g. 30s). Write the top N IPs\n"
            "(default 20) as JSON to a new file on this node. Restarts the listener's\n"
            "acceptors, which resets connections held in its tarpit."}
    ]).

listeners_monitor(ListenerId, Duration, Opts) ->
    maybe
        {ok, DurationMs} ?= parse_monitor_duration(Duration),
        {ok, #{top := Top, out := Out}} ?= parse_monitor_opts(Opts, #{top => 20}),
        File = filename:absname(Out),
        %% Created first: a file that exists or cannot be written fails
        %% before the monitoring time, not after it.
        ok ?= write_monitor_file(File, <<>>, [exclusive]),
        Info = #{listener => bin(ListenerId), node => node(), duration => bin(Duration)},
        Result = emqx_listeners:monitor_access(ListenerId, DurationMs),
        finish_monitor_file(File, Result, Info, Top)
    end.

finish_monitor_file(File, {ok, #{totals := Totals, peers := Peers}}, Info, Top) ->
    Json = emqx_utils_json:encode(
        Info#{
            totals => Totals,
            peer_count => length(Peers),
            top => [monitor_peer_json(Peer) || Peer <- lists:sublist(Peers, Top)]
        },
        [pretty, force_utf8]
    ),
    maybe
        ok ?= write_monitor_file(File, [Json, $\n], []),
        {ok, File}
    end;
finish_monitor_file(File, {error, _} = Error, _Info, _Top) ->
    _ = file:delete(File),
    Error.

write_monitor_file(File, Data, Modes) ->
    case file:write_file(File, Data, Modes) of
        ok -> ok;
        {error, Reason} -> {error, {file, Reason, File}}
    end.

print_monitor_error(invalid_duration, _ListenerId, Duration, _Opts) ->
    emqx_ctl:print("Invalid duration: ~ts, expected 1s to 1h, e.g. 30s~n", [Duration]);
print_monitor_error(invalid_opts, _ListenerId, _Duration, Opts) ->
    Expected = "expected --out <Path> [--top <N>], N > 0",
    emqx_ctl:print("Invalid options: ~ts, ~ts~n", [lists:join(" ", Opts), Expected]);
print_monitor_error({file, eexist, File}, _ListenerId, _Duration, _Opts) ->
    emqx_ctl:print("File already exists: ~ts~n", [File]);
print_monitor_error({file, Reason, File}, _ListenerId, _Duration, _Opts) ->
    emqx_ctl:print("Cannot write ~ts: ~ts~n", [File, file:format_error(Reason)]);
print_monitor_error({invalid_listener_id, _}, ListenerId, _Duration, _Opts) ->
    emqx_ctl:print("Invalid listener: ~0p~n", [ListenerId]);
print_monitor_error(not_found, ListenerId, _Duration, _Opts) ->
    emqx_ctl:print("Listener not found: ~0p~n", [ListenerId]);
print_monitor_error(not_support, ListenerId, _Duration, _Opts) ->
    emqx_ctl:print("Not a TCP or SSL listener: ~0p~n", [ListenerId]);
print_monitor_error(not_running, ListenerId, _Duration, _Opts) ->
    emqx_ctl:print("Listener not running: ~0p~n", [ListenerId]);
print_monitor_error(already_monitoring, ListenerId, _Duration, _Opts) ->
    emqx_ctl:print("Listener already monitored: ~0p~n", [ListenerId]);
print_monitor_error(Reason, ListenerId, _Duration, _Opts) ->
    emqx_ctl:print("Failed to monitor ~ts: ~0p~n", [ListenerId, Reason]).

parse_monitor_duration(Duration) ->
    case emqx_schema:to_duration_ms(Duration) of
        {ok, Ms} when Ms >= 1000, Ms =< 3600_000 -> {ok, Ms};
        _ -> {error, invalid_duration}
    end.

parse_monitor_opts([], #{out := _} = Acc) ->
    {ok, Acc};
parse_monitor_opts(["--out", Out | More], Acc) when Out =/= "" ->
    parse_monitor_opts(More, Acc#{out => Out});
parse_monitor_opts(["--top", N | More], Acc) ->
    case string:to_integer(N) of
        {Top, ""} when Top > 0 -> parse_monitor_opts(More, Acc#{top => Top});
        _ -> {error, invalid_opts}
    end;
parse_monitor_opts(_, _Acc) ->
    {error, invalid_opts}.

monitor_peer_json({IP, Counts}) ->
    Counts#{
        ip => format_monitor_ip(IP),
        total => lists:sum(maps:values(Counts))
    }.

format_monitor_ip(undefined) -> null;
format_monitor_ip(IP) -> bin(inet:ntoa(IP)).

listeners_audit_args(Args) -> Args.

%%--------------------------------------------------------------------
%% @doc authz Command

authz(["cache-clean", "node", Node]) ->
    Msg = io_lib:format("Authorization cache drain started on node ~ts", [Node]),
    with_log(fun() -> for_node(fun emqx_mgmt:clean_authz_cache_all/1, Node) end, Msg);
authz(["cache-clean", "all"]) ->
    Msg = "Authorization cache drain started on all nodes",
    with_log(fun emqx_mgmt:clean_authz_cache_all/0, Msg);
authz(["cache-clean", ClientId]) ->
    Msg = io_lib:format("Drain ~ts authz cache", [ClientId]),
    with_log(fun() -> emqx_mgmt:clean_authz_cache(iolist_to_binary(ClientId)) end, Msg);
authz(_) ->
    emqx_ctl:usage(
        [
            {"authz cache-clean all", "Clears authorization cache on all nodes"},
            {"authz cache-clean node <Node>", "Clears authorization cache on given node"},
            {"authz cache-clean <ClientId>", "Clears authorization cache for given client"}
        ]
    ).

authz_audit_args(Args) -> Args.

pem_cache(["clean", "all"]) ->
    with_log(fun emqx_mgmt:clean_pem_cache_all/0, "PEM cache clean");
pem_cache(["clean", "node", Node]) ->
    Msg = io_lib:format("~ts PEM cache clean", [Node]),
    with_log(fun() -> for_node(fun emqx_mgmt:clean_pem_cache_all/1, Node) end, Msg);
pem_cache(_) ->
    emqx_ctl:usage([
        {"pem_cache clean all", "Clears x509 certificate cache on all nodes"},
        {"pem_cache clean node <Node>", "Clears x509 certificate cache on given node"}
    ]).

pem_cache_audit_args(Args) -> Args.

%%--------------------------------------------------------------------
%% @doc OLP (Overload Protection related)
olp(["status"]) ->
    S =
        case emqx_olp:is_overloaded() of
            true -> "overloaded";
            false -> "not overloaded"
        end,
    emqx_ctl:print("~p is ~s ~n", [node(), S]);
olp(["disable"]) ->
    Res = emqx_olp:disable(),
    emqx_ctl:print("Disable overload protetion ~p : ~p ~n", [node(), Res]);
olp(["enable"]) ->
    Res = emqx_olp:enable(),
    emqx_ctl:print("Enable overload protection ~p : ~p ~n", [node(), Res]);
olp(_) ->
    emqx_ctl:usage([
        {"olp status", "Return OLP status if system is overloaded"},
        {"olp enable", "Enable overload protection"},
        {"olp disable", "Disable overload protection"}
    ]).

olp_audit_args(Args) -> Args.

%%--------------------------------------------------------------------
%% @doc data Command

data(["export" | Args]) ->
    maybe
        {ok, Opts0} ?= parse_data_export_args(Args),
        Opts = maps:merge(?DATA_BACKUP_OPTS, Opts0),
        {ok, #{filename := Filename}} ?= emqx_mgmt_data_backup:export(Opts),
        emqx_ctl:print("Data has been successfully exported to ~s.~n", [Filename])
    else
        {error, {unknown_root_keys, UnknownKeys}} ->
            Msg = iolist_to_binary([
                <<"Invalid root keys: ">>,
                lists:join(<<", ">>, UnknownKeys)
            ]),
            emqx_ctl:print([Msg, $\n]);
        {error, {bad_table_sets, InvalidSetNames}} ->
            Msg = iolist_to_binary([
                <<"Invalid table sets: ">>,
                lists:join(<<", ">>, InvalidSetNames)
            ]),
            emqx_ctl:print([Msg, $\n]);
        {error, Reason} ->
            Reason1 = emqx_mgmt_data_backup:format_error(Reason),
            emqx_ctl:print("[error] Data export failed, reason: ~p.~n", [Reason1])
    end;
data(["import", Filename, "--allow-security-profile-mismatch"]) ->
    Opts = maps:merge(?DATA_BACKUP_OPTS, #{allow_security_profile_mismatch => true}),
    do_import_cli(Filename, Opts);
data(["import", Filename]) ->
    do_import_cli(Filename, ?DATA_BACKUP_OPTS);
data(_) ->
    emqx_ctl:usage([
        {"data import <File> [--allow-security-profile-mismatch]",
            "Import data from the specified tar archive file"},
        {
            "data export \\\n"
            "  [--root-keys key1,key2,key3] \\\n"
            "  [--table-sets set1,set2,set3] \\\n"
            "  [--dir out_dir]",
            "Export data"
        }
    ]).

do_import_cli(Filename, Opts) ->
    case emqx_mgmt_data_backup:import_local(Filename, Opts) of
        {ok, #{db_errors := DbErrs, config_errors := ConfErrs}} when
            map_size(DbErrs) =:= 0, map_size(ConfErrs) =:= 0
        ->
            emqx_ctl:print("Data has been imported successfully.~n");
        {ok, _} ->
            emqx_ctl:print(
                "Data has been imported, but some errors occurred, see the log above.~n"
            );
        {error, Reason} ->
            Reason1 = emqx_mgmt_data_backup:format_error(Reason),
            emqx_ctl:print("[error] Data import failed, reason: ~p.~n", [Reason1])
    end.

data_audit_args(Args) -> Args.

parse_data_export_args(Args) ->
    maybe
        {ok, Collected} ?= collect_data_export_args(Args, #{}),
        ok ?= emqx_mgmt_data_backup:validate_export_root_keys(Collected),
        emqx_mgmt_data_backup:parse_export_request(Collected)
    end.

collect_data_export_args([], Acc) ->
    {ok, Acc};
collect_data_export_args(["--root-keys", RootKeysJoined | Rest], Acc) ->
    RootKeysStr = string:tokens(RootKeysJoined, [$,]),
    RootKeys = lists:map(fun list_to_binary/1, RootKeysStr),
    collect_data_export_args(Rest, Acc#{<<"root_keys">> => RootKeys});
collect_data_export_args(["--table-sets", TableSetsJoined | Rest], Acc) ->
    TableSetsStr = string:tokens(TableSetsJoined, [$,]),
    TableSets = lists:map(fun list_to_binary/1, TableSetsStr),
    collect_data_export_args(Rest, Acc#{<<"table_sets">> => TableSets});
collect_data_export_args(["--dir", OutDir | Rest], Acc) ->
    collect_data_export_args(Rest, Acc#{<<"out_dir">> => OutDir});
collect_data_export_args(Args, _Acc) ->
    {error, io_lib:format("unknown arguments: ~p", [Args])}.

%%--------------------------------------------------------------------
%% @doc Parse dump stats arguments

parse_dump_stats_args(Args) ->
    maybe
        {ok, Collected} ?= collect_dump_stats_args(Args, #{}),
        ok ?= validate_dump_stats_args(Collected),
        {ok, Collected}
    end.

collect_dump_stats_args([], Acc) ->
    {ok, Acc};
collect_dump_stats_args(["--batch", BatchSizeStr | Rest], Acc) ->
    case string:to_integer(BatchSizeStr) of
        {BatchSize, []} when BatchSize > 0 ->
            collect_dump_stats_args(Rest, Acc#{batch_size => BatchSize});
        _ ->
            {error,
                io_lib:format("Invalid batch size: ~s. Must be a positive integer.", [BatchSizeStr])}
    end;
collect_dump_stats_args(["--sleep", SleepStr | Rest], Acc) ->
    case string:to_integer(SleepStr) of
        {SleepMs, []} when SleepMs >= 0 ->
            collect_dump_stats_args(Rest, Acc#{sleep_ms => SleepMs});
        _ ->
            {error,
                io_lib:format("Invalid sleep value: ~s. Must be a non-negative integer.", [SleepStr])}
    end;
collect_dump_stats_args(Args, _Acc) ->
    {error, io_lib:format("unknown arguments: ~p", [Args])}.

validate_dump_stats_args(Opts) ->
    BatchSize = maps:get(batch_size, Opts, 1000),
    SleepMs = maps:get(sleep_ms, Opts, 10),
    case BatchSize > 0 andalso SleepMs >= 0 of
        true ->
            ok;
        false ->
            {error, "Invalid parameters"}
    end.

parse_session_top_args(Args) ->
    maybe
        {ok, Opts} ?=
            collect_session_top_args(Args, #{
                count => 10,
                sort => total_payload_bytes,
                batch_size => 1000,
                sleep_ms => 1
            }),
        ok ?= validate_session_top_args(Opts),
        {ok, Opts}
    end.

collect_session_top_args([], Acc) ->
    {ok, Acc};
collect_session_top_args(["--out", Out | Rest], Acc) ->
    collect_session_top_args(Rest, Acc#{out => Out});
collect_session_top_args(["--count", CountStr | Rest], Acc) ->
    case string:to_integer(CountStr) of
        {Count, []} when Count > 0, Count =< 1000 ->
            collect_session_top_args(Rest, Acc#{count => Count});
        {Count, []} when Count > 1000 ->
            {error, "Invalid count: maximum is 1000."};
        _ ->
            {error, io_lib:format("Invalid count: ~s. Must be a positive integer.", [CountStr])}
    end;
collect_session_top_args(["--sort", SortStr | Rest], Acc) ->
    case parse_session_top_sort(SortStr) of
        {ok, Sort} ->
            collect_session_top_args(Rest, Acc#{sort => Sort});
        error ->
            {error, "Invalid sort key. Supported values are mqueue_length and total_payload_bytes."}
    end;
collect_session_top_args(["--batch", BatchSizeStr | Rest], Acc) ->
    case string:to_integer(BatchSizeStr) of
        {BatchSize, []} when BatchSize > 0 ->
            collect_session_top_args(Rest, Acc#{batch_size => BatchSize});
        _ ->
            {error,
                io_lib:format("Invalid batch size: ~s. Must be a positive integer.", [
                    BatchSizeStr
                ])}
    end;
collect_session_top_args(["--sleep", SleepStr | Rest], Acc) ->
    case string:to_integer(SleepStr) of
        {SleepMs, []} when SleepMs >= 0 ->
            collect_session_top_args(Rest, Acc#{sleep_ms => SleepMs});
        _ ->
            {error,
                io_lib:format("Invalid sleep value: ~s. Must be a non-negative integer.", [
                    SleepStr
                ])}
    end;
collect_session_top_args(Args, _Acc) ->
    {error, io_lib:format("unknown arguments: ~p", [Args])}.

parse_session_top_sort("mqueue_length") ->
    {ok, mqueue_length};
parse_session_top_sort("total_payload_bytes") ->
    {ok, total_payload_bytes};
parse_session_top_sort(_) ->
    error.

validate_session_top_args(#{out := _Out}) ->
    ok;
validate_session_top_args(_Opts) ->
    {error, "--out <File> is required."}.

ensure_out_file_absent(OutFile) ->
    case file:read_file_info(OutFile) of
        {ok, _Info} -> {error, eexist};
        {error, enoent} -> ok;
        {error, Reason} -> {error, Reason}
    end.

%%--------------------------------------------------------------------
%% @doc Durable storage

ds(Cmd) ->
    case emqx_mgmt_api_ds:is_enabled() of
        true ->
            do_ds(Cmd);
        false ->
            emqx_ctl:usage([{"ds", "Durable storage is disabled"}])
    end.

ds_audit_args(Args) -> Args.

do_ds(["info"]) ->
    emqx_ds_builtin_raft_meta:print_status(),
    ok;
do_ds(["set-replicas", DBStr | SitesStr]) ->
    case string_to_ds_dbs(DBStr) of
        [] ->
            emqx_ctl:warning("Unknown durable storage");
        DBs ->
            Sites = lists:map(fun list_to_binary/1, SitesStr),
            lists:foreach(
                fun(DB) ->
                    case emqx_mgmt_api_ds:update_db_sites(DB, Sites, cli) of
                        {ok, _} ->
                            emqx_ctl:print("ok~n");
                        {error, Description} ->
                            emqx_ctl:warning("Unable to update replicas: ~s~n", [Description])
                    end
                end,
                DBs
            )
    end;
do_ds(["set_replicas" | Args]) ->
    do_ds(["set-replicas" | Args]);
do_ds(["join", DBStr, Site]) ->
    case string_to_ds_dbs(DBStr) of
        [] ->
            emqx_ctl:warning("Unknown durable storage~n");
        DBs ->
            lists:foreach(
                fun(DB) ->
                    case emqx_mgmt_api_ds:join(DB, list_to_binary(Site), cli) of
                        {ok, unchanged} ->
                            emqx_ctl:print("unchanged~n");
                        {ok, _} ->
                            emqx_ctl:print("ok~n");
                        {error, Description} ->
                            emqx_ctl:warning("Unable to update replicas: ~s~n", [Description])
                    end
                end,
                DBs
            )
    end;
do_ds(["leave", DBStr, Site]) ->
    case string_to_ds_dbs(DBStr) of
        [] ->
            emqx_ctl:warning("Unknown durable storage~n");
        DBs ->
            lists:foreach(
                fun(DB) ->
                    case emqx_mgmt_api_ds:leave(DB, list_to_binary(Site), cli) of
                        {ok, unchanged} ->
                            emqx_ctl:print("unchanged~n");
                        {ok, _} ->
                            emqx_ctl:print("ok~n");
                        {error, Description} ->
                            emqx_ctl:warning("Unable to update replicas: ~s~n", [Description])
                    end
                end,
                DBs
            )
    end;
do_ds(["forget", Site]) ->
    case emqx_mgmt_api_ds:forget(list_to_binary(Site), cli) of
        ok ->
            emqx_ctl:print("ok~n");
        {error, Description} ->
            emqx_ctl:warning("Unable to forget site: ~s~n", [Description])
    end;
do_ds(_) ->
    emqx_ctl:usage([
        {"ds info", "Show overview of the embedded durable storage state"},
        {"ds set-replicas <storage>|all <site1> <site2> ...",
            "Change the replica set of the durable storage(s)"},
        {"ds join <storage>|all <site>", "Add site to the replica set of the storage(s)"},
        {"ds leave <storage>|all <site>", "Remove site from the replica set of the storage(s)"},
        {"ds forget <site>", "Remove a site from the list of known sites"}
    ]).

string_to_ds_dbs("all") ->
    [DB || {DB, builtin_raft} <- emqx_ds:which_dbs()];
string_to_ds_dbs(DBStr) ->
    case emqx_utils:safe_to_existing_atom(DBStr) of
        {ok, DB} ->
            [DB];
        {error, _} ->
            []
    end.

%%--------------------------------------------------------------------
%% Dump ETS
%%--------------------------------------------------------------------

-doc """
Print every object in `Table`. The walk reads the table in chunks with an
`ets:select/3` continuation, so it does not fail when objects are inserted
or deleted during the walk. Such objects may be printed or skipped.
""".
dump(Table, Tag) ->
    dump_chunk(Tag, ets:select(Table, [{'_', [], ['$_']}], ?DUMP_CHUNK_SIZE)).

dump_chunk(_Tag, '$end_of_table') ->
    ok;
dump_chunk(Tag, {Records, Cont}) ->
    lists:foreach(fun(Record) -> print({Tag, Record}) end, Records),
    dump_chunk(Tag, ets:select(Cont)).

print_client(ClientId, ChanPid, Attrs) ->
    Stats =
        case emqx_cm:get_chan_stats(ClientId, ChanPid) of
            undefined -> #{};
            Stats0 -> maps:from_list(Stats0)
        end,
    ClientInfo = maps:get(clientinfo, Attrs, #{}),
    ConnInfo = maps:get(conninfo, Attrs, #{}),
    Session = maps:get(session, Attrs, #{}),
    Connected =
        case maps:get(conn_state, Attrs) of
            connected -> true;
            _ -> false
        end,
    Info = lists:foldl(
        fun maps:merge/2,
        #{connected => Connected},
        [
            maps:with(
                [
                    subscriptions_cnt,
                    inflight_cnt,
                    awaiting_rel_cnt,
                    mqueue_len,
                    mqueue_dropped,
                    send_msg
                ],
                Stats
            ),
            maps:with([clientid, username], ClientInfo),
            maps:with(
                [
                    peername,
                    clean_start,
                    keepalive,
                    expiry_interval,
                    connected_at,
                    disconnected_at
                ],
                ConnInfo
            ),
            maps:with([created_at], Session)
        ]
    ),
    InfoKeys =
        [
            clientid,
            username,
            peername,
            clean_start,
            keepalive,
            expiry_interval,
            subscriptions_cnt,
            inflight_cnt,
            awaiting_rel_cnt,
            send_msg,
            mqueue_len,
            mqueue_dropped,
            connected,
            created_at,
            connected_at
        ] ++
            case maps:is_key(disconnected_at, Info) of
                true -> [disconnected_at];
                false -> []
            end,
    Info1 = Info#{expiry_interval => maps:get(expiry_interval, Info) div 1000},
    emqx_ctl:print(
        "Client(~ts, username=~ts, peername=~ts, clean_start=~ts, "
        "keepalive=~w, session_expiry_interval=~w, subscriptions=~w, "
        "inflight=~w, awaiting_rel=~w, delivered_msgs=~w, enqueued_msgs=~w, "
        "dropped_msgs=~w, connected=~ts, created_at=~w, connected_at=~w" ++
            case maps:is_key(disconnected_at, Info1) of
                true -> ", disconnected_at=~w)~n";
                false -> ")~n"
            end,
        [format(K, maps:get(K, Info1)) || K <- InfoKeys]
    ).

print({_, []}) ->
    ok;
print({client, {ClientId, ChanPid}}) ->
    %% The channel is gone when it has no info. Print nothing for it.
    case emqx_cm:get_chan_info(ClientId, ChanPid) of
        undefined -> ok;
        Attrs -> print_client(ClientId, ChanPid, Attrs)
    end;
print({emqx_topic, #route{topic = Topic, dest = {_, Node}}}) ->
    emqx_ctl:print("~ts -> ~ts~n", [Topic, Node]);
print({emqx_topic, #route{topic = Topic, dest = Node}}) ->
    emqx_ctl:print("~ts -> ~ts~n", [Topic, Node]);
print({?SUBOPTION, {{Topic, Pid}, Options}}) when is_pid(Pid) ->
    print_subopts(maps:get(subid, Options), Topic, Options);
print({exclusive, {exclusive_subscription, Topic, ClientId}}) ->
    emqx_ctl:print("topic:~ts -> ClientId:~ts~n", [Topic, ClientId]).

print_subopts(SubId, Topic, Options) ->
    QoS = maps:get(qos, Options, 0),
    NL = maps:get(nl, Options, 0),
    RH = maps:get(rh, Options, 0),
    RAP = maps:get(rap, Options, 0),
    emqx_ctl:print("~ts -> topic:~ts qos:~p nl:~p rh:~p rap:~p~n", [
        SubId, emqx_topic:maybe_format_share(Topic), QoS, NL, RH, RAP
    ]).

format(_, undefined) ->
    undefined;
format(peername, {IPAddr, Port}) ->
    IPStr = emqx_mgmt_util:ntoa(IPAddr),
    io_lib:format("~ts:~p", [IPStr, Port]);
format(_, Val) ->
    Val.

bin(S) -> iolist_to_binary(S).

%% The field width must fit the longest key printed through this function
%% (currently `resolved_address_from`, 21 characters) or `~s` silently
%% truncates it instead of just skipping the padding.
indent_print({Key, {string, Val}}) ->
    emqx_ctl:print("  ~-22s: ~ts~n", [Key, Val]);
indent_print({Key, {counters, Width, Counters}}) ->
    emqx_ctl:print("  ~-22s:~n", [Key]),
    lists:foreach(
        fun(Counter) -> indent_print_counter(Width, Counter) end,
        [C || {_, Count} = C <- Counters, Count =/= 0]
    );
indent_print({Key, Val}) ->
    emqx_ctl:print("  ~-22s: ~w~n", [Key, Val]).

%% Nested counters are indented two more spaces than their parent. Zero
%% counters are not printed. Each block has its own key width: 27 fits the
%% longest shutdown reason (`client_identifier_not_valid`), 26 fits the longest
%% accept stat (`closed_rate_limited_tarpit`). A longer key is padded, not truncated.
indent_print_counter(Width, {Key, Count}) ->
    emqx_ctl:print("    ~ts: ~w~n", [string:pad(counter_key(Key), Width), Count]).

counter_key(Key) when is_atom(Key) -> atom_to_list(Key);
counter_key(Key) -> io_lib:format("~0p", [Key]).

for_node(Fun, Node) ->
    try list_to_existing_atom(Node) of
        NodeAtom ->
            Fun(NodeAtom)
    catch
        error:badarg ->
            {error, unknown_node}
    end.

with_log(Fun, Msg) ->
    Res = Fun(),
    case Res of
        ok ->
            emqx_ctl:print("~s OK~n", [Msg]);
        {error, Reason} ->
            emqx_ctl:print("~s FAILED~n~p~n", [Msg, Reason])
    end,
    Res.

cluster_info() ->
    RunningNodes = safe_call_mria(running_nodes, [], []),
    StoppedNodes = safe_call_mria(cluster_nodes, [stopped], []),
    maps:merge(
        #{
            running_nodes => RunningNodes,
            stopped_nodes => StoppedNodes
        },
        maps:filter(
            fun
                (mria_compatible, _) ->
                    false;
                (emqx_same_vsn, _) ->
                    false;
                (K, _) ->
                    is_atom(K)
            end,
            classy:node_sets()
        )
    ).

%% CLI starts before mria, so we should handle errors gracefully:
safe_call_mria(Fun, Args, OnFail) ->
    try
        apply(mria, Fun, Args)
    catch
        EC:Err:Stack ->
            ?SLOG(warning, #{
                msg => "call_to_mria_failed",
                call => {mria, Fun, Args},
                EC => Err,
                stacktrace => Stack
            }),
            OnFail
    end.
%%--------------------------------------------------------------------
%% @doc Exclusive topics
exclusive(["list"]) ->
    case ets:info(?EXCLUSIVE_TAB, size) of
        0 -> emqx_ctl:print("No topics.~n");
        _ -> dump(?EXCLUSIVE_TAB, exclusive)
    end;
exclusive(["delete", Topic0]) ->
    Topic = erlang:iolist_to_binary(Topic0),
    case emqx_exclusive_subscription:dirty_lookup_clientid(Topic) of
        undefined ->
            ok;
        ClientId ->
            case emqx_mgmt:unsubscribe(ClientId, Topic) of
                {unsubscribe, _} ->
                    ok;
                {error, channel_not_found} ->
                    emqx_exclusive_subscription:unsubscribe(Topic, #{is_exclusive => true})
            end
    end,
    emqx_ctl:print("ok~n");
exclusive(_) ->
    emqx_ctl:usage([
        {"exclusive list", "List all exclusive topics"},
        {"exclusive delete <Topic>", "Delete an exclusive topic"}
    ]).

exclusive_audit_args(Args) -> Args.

%%--------------------------------------------------------------------
%% @doc node_dump Command
%%
%% CLI front-end for `bin/node_dump`. `sys_info/0` and `app_env_dump/0`
%% return terms instead of printing, so render them here as `emqx eval`
%% used to via nodetool.

node_dump(["sys_info"]) ->
    emqx_ctl:print("~p~n", [emqx_node_dump:sys_info()]);
node_dump(["app_env"]) ->
    emqx_ctl:print("~p~n", [emqx_node_dump:app_env_dump()]);
node_dump(["conf"]) ->
    emqx_node_dump:print_conf_dump();
node_dump(_) ->
    emqx_ctl:usage([
        {"node_dump sys_info", "Print node release and OTP version"},
        {"node_dump app_env", "Print the application environment (censored)"},
        {"node_dump conf", "Print the raw configuration tree (redacted)"}
    ]).

%% No secrets among the sub-command names; pass them through unredacted.
node_dump_audit_args(Args) -> Args.
