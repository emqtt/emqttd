%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_extsub).

-moduledoc "Ordered QoS 1 delivery of live copies with database recovery.".

-behaviour(emqx_extsub_handler).

-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include("emqx_omp.hrl").

-export([
    handle_subscribe/4, handle_unsubscribe/4, handle_terminate/1, handle_info/3, handle_delivered/4
]).
-export([send_result/3, node_count/0]).

-define(RETRY_INTERVAL, 1000).
-define(REQUEST_TIMEOUT_MARGIN, 5000).

%% Consecutive live copies of a topic from `first` to `first + count - 1`.
-record(batch, {first, count, messages}).

-record(h, {
    config,
    target,
    key,
    topic,
    clientid,
    topic_id,
    subscription_id,
    %% Last offset passed to ExtSub or skipped.
    offset_cursor = 0,
    %% Latest acknowledged offset. A negative acknowledgement or a session drop also counts.
    offset_acked = 0,
    %% Latest acknowledged offset sent to the database as a checkpoint. The write is asynchronous.
    offset_sent_to_commit = 0,
    %% Database catch-up is required.
    dirty = true,
    %% Live batches above `offset_cursor + 1`, by first offset.
    reorder_buffer = #{},
    %% Number of copies in `reorder_buffer`.
    reorder_buffered = 0,
    reorder_timer,
    %% Recent live batch size, decaying towards smaller batches.
    recent_batch = 1,
    %% Running nodes, refreshed by the idle timer. Batches from different nodes can arrive out
    %% of order.
    node_count = 1,
    last_activity = 0,
    %% Keeps reference to the current async read request (at most one may be pending).
    %% `{Ref, initialize | page, Timer}`.
    pending,
    %% Armed only while acknowledgements are unsent.
    flush_timer,
    retry_timer,
    retry_delay,
    idle_timer,
    %% Shortens the first idle poll interval after initialization by a random amount.
    idle_jitter = 0,
    scheduled = false,
    stopped = false
}).

%%------------------------------------------------------------------------------
%% Handler callbacks
%%------------------------------------------------------------------------------

-doc """
Create a reader for an exact managed QoS 1 subscription. Durable sessions do not report
acknowledgements, so their messages count as acknowledged when they are sent to the client.
""".
handle_subscribe(_Type, _Context, _State, #share{}) ->
    ignore;
handle_subscribe(_Type, #{subopts := #{qos := QoS}}, _State, _Topic) when QoS =/= ?QOS_1 ->
    %% Authorization denies these subscriptions. Subscriptions that skip authorization
    %% receive no managed messages.
    ignore;
handle_subscribe(_Type, Context, undefined, Topic) ->
    #{message_target := Target, clientinfo := #{clientid := ClientId}} =
        Context,
    Config = emqx_omp:find(Topic),
    %% A resumed session can hold a subscription that authorization would deny now.
    CanReplay =
        emqx_omp:is_managed(Topic, Config) andalso not emqx_topic:wildcard(Topic) andalso
            emqx_omp:is_client_id_supported(ClientId, Config),
    case CanReplay of
        true ->
            Handler = #h{
                config = Config,
                target = Target,
                key = make_ref(),
                topic = Topic,
                clientid = ClientId,
                node_count = ?MODULE:node_count()
            },
            {ok, nudge(Handler)};
        false ->
            ignore
    end.

-doc "Skip the final checkpoint on explicit unsubscribe.".
handle_unsubscribe(unsubscribe, _Context, Handler, _TopicFilter) ->
    Handler#h{stopped = true};
%% handle_terminate will save progress on disconnect.
handle_unsubscribe(disconnect, _Context, Handler, _TopicFilter) ->
    Handler.

-doc "Cancel the reader timers and save progress unless an unsubscribe stopped the reader.".
handle_terminate(#h{pending = Pending} = Handler) ->
    _ = clear_reorder_buffer(Handler),
    emqx_utils:cancel_timer(Handler#h.flush_timer),
    emqx_utils:cancel_timer(Handler#h.retry_timer),
    emqx_utils:cancel_timer(Handler#h.idle_timer),
    case Pending of
        {_Ref, _Kind, Timer} -> emqx_utils:cancel_timer(Timer);
        undefined -> ok
    end,
    case Handler of
        #h{stopped = false} -> _ = checkpoint(Handler);
        _ -> ok
    end,
    ok.

-doc "Record an acknowledged offset and save progress when enough acknowledgements are unsent.".
handle_delivered(Handler0, _Context, Msg, Ack) ->
    #h{
        config =
            #{namespace := Namespace, backend_id := BackendId, checkpoint := #{max_pending := Max}} =
                Config,
        topic_id = Id
    } =
        Handler0,
    {{BackendId, Namespace}, Id, Offset} = emqx_message:get_header(?OMP_POSITION, Msg),
    register_ack(Ack, Config),
    Handler1 = Handler0#h{offset_acked = max(Handler0#h.offset_acked, Offset)},
    Handler =
        case unsent_ack_count(Handler1) >= Max of
            true -> checkpoint(Handler1);
            false -> ensure_flush_timer(Handler1)
        end,
    {ok, nudge(Handler)}.

-doc "Recreate the reader after a configuration change and ignore events after it stops.".
handle_info(#h{stopped = true} = Handler, _Context, _Info) ->
    {ok, Handler};
handle_info(#h{config = #{instance := Instance, backend_id := BackendId}} = Handler, Context, Info) ->
    case emqx_omp:config(BackendId) of
        #{instance := Instance} -> info(Handler, Context, Info);
        undefined -> {destroy, Handler};
        _ -> {recreate, Handler}
    end.

%%------------------------------------------------------------------------------
%% Private
%%------------------------------------------------------------------------------

-doc "Process live batches, timer events and matching database replies.".
info(
    #h{topic = Topic, topic_id = Id, config = #{namespace := Namespace, backend_id := BackendId}} =
        Handler0,
    Context,
    {generic, #dispatch_info{
        topic = Topic,
        info = #omp_live{
            namespace = {BackendId, Namespace},
            topic_id = Id,
            offset = Offset,
            count = Count,
            messages = Copies
        }
    }}
) when Id =/= undefined ->
    %% A batch that arrives with any ExtSub demand is passed whole. Splitting it at the demand
    %% would drop the rest and read it from the database.
    #{desired_message_count := Demand} = Context,
    Batch = #batch{first = Offset, count = Count, messages = Copies},
    case live_batch(Batch, Demand > 0, Handler0) of
        {Handler, []} -> {ok, nudge(Handler)};
        {Handler, Messages} -> {ok, nudge(Handler), Messages}
    end;
info(Handler, _Context, {generic, _Info}) ->
    {ok, Handler};
info(Handler, Context, tick) ->
    {ok, pump(Handler#h{scheduled = false}, Context)};
info(Handler, Context, retry) ->
    {ok, pump(Handler#h{retry_timer = undefined}, Context)};
info(Handler, _Context, flush) ->
    ?tp(omp_checkpoint_flush, #{clientid => Handler#h.clientid, topic => Handler#h.topic}),
    {ok, flush(Handler#h{flush_timer = undefined})};
info(#h{config = #{read := #{idle_poll_interval := Interval}}} = Handler0, _Context, idle) ->
    #h{dirty = Dirty, last_activity = Last, idle_jitter = Jitter} = Handler0,
    Handler = Handler0#h{
        dirty = Dirty orelse now_ms() - Last >= Interval - Jitter,
        idle_jitter = 0,
        node_count = ?MODULE:node_count()
    },
    {ok, nudge(ensure_idle_timer(Handler))};
info(#h{reorder_timer = {_, Token}} = Handler, _Context, {reorder, Token}) ->
    {ok, nudge(Handler#h{dirty = true, reorder_timer = undefined})};
info(#h{pending = {Ref, Kind, _Timer}} = Handler, _Context, {timeout, Ref}) ->
    {ok, retry(failed(Kind, Handler#h{pending = undefined}))};
info(#h{pending = {Ref, Kind, Timer}} = Handler, _Context, {result, Ref, Result}) ->
    emqx_utils:cancel_timer(Timer),
    result(Handler#h{pending = undefined}, Kind, Result);
info(Handler, _Context, _Info) ->
    {ok, Handler}.

-doc "Apply a database result, release consecutive buffered copies and schedule more reads.".
result(Handler, initialize, {ok, not_found}) ->
    {destroy, Handler};
result(
    Handler,
    initialize,
    {ok, #{subscription_id := SubscriptionId, topic_id := Id, cursor := Cursor}}
) ->
    #h{config = #{read := #{idle_poll_interval := Interval}}} = Handler,
    Init = Handler#h{
        %% Spread the polls of handlers that start together after a mass reconnect.
        idle_jitter = rand:uniform(max(1, Interval div 2)) - 1,
        topic_id = Id,
        subscription_id = SubscriptionId,
        offset_cursor = Cursor,
        offset_acked = Cursor,
        offset_sent_to_commit = Cursor,
        last_activity = now_ms(),
        retry_delay = undefined
    },
    {ok, nudge(ensure_idle_timer(Init))};
result(Handler0, page, {ok, [_ | _] = Rows}) ->
    %% Decode the rows and advance the cursor over them.
    {Handler1, Messages0} = lists:foldl(fun row/2, {Handler0, []}, Rows),
    Tip = ?PAGE_ROW_TIP(hd(Rows)),
    %% A single row without a message means that no stored message follows the cursor.
    Cursor =
        case Rows of
            [Row] when ?IS_EMPTY_PAGE_ROW(Row) -> Tip;
            _ -> Handler1#h.offset_cursor
        end,
    %% Drop the buffered live copies that the page already returned.
    {ReorderBuffer, Buffered} = trim_reorder_buffer(Cursor, Handler1#h.reorder_buffer),
    Handler2 = Handler1#h{
        offset_cursor = Cursor,
        reorder_buffer = ReorderBuffer,
        reorder_buffered = Buffered,
        last_activity = now_ms(),
        retry_delay = undefined
    },
    %% Release consecutive buffered copies and read again while the cursor is below the tip.
    {Handler3, Messages, Released} = drain(Handler2, Messages0, 0),
    #h{config = Config} = Handler3,
    emqx_omp:count(pages_read, 1, Config),
    emqx_omp:count(live_delivered, Released, Config),
    Handler = ensure_reorder_timer(Handler3#h{
        dirty = Handler3#h.dirty orelse Handler3#h.offset_cursor < Tip
    }),
    ?tp(omp_page, #{
        clientid => Handler#h.clientid,
        topic => Handler#h.topic,
        cursor => Handler#h.offset_cursor,
        dirty => Handler#h.dirty
    }),
    {ok, nudge(ensure_idle_timer(Handler)), lists:reverse(Messages)};
result(Handler, Kind, Error) ->
    log_error(Kind, Error),
    {ok, retry(failed(Kind, Handler))}.

failed(initialize, Handler) -> Handler;
failed(page, Handler) -> Handler#h{dirty = true}.

-doc """
Deliver a live batch that follows the cursor, keep an early one in the reorder buffer and
recover the copies from storage when the batch is too far ahead or there is no ExtSub demand.
""".
live_batch(#batch{first = First0, count = Count0} = Batch0, HasDemand, Handler0) ->
    #h{offset_cursor = Cursor, reorder_buffer = ReorderBuffer, config = Config} = Handler0,
    Last = First0 + Count0 - 1,
    Handler1 = Handler0#h{recent_batch = recent_batch(Count0, Handler0)},
    %% Skip the copies at or below the cursor.
    #batch{first = First, count = Count} = Batch1 = skip_to(Cursor + 1, Batch0),
    case Last =< Cursor orelse is_map_key(First, ReorderBuffer) of
        true ->
            {Handler1, []};
        false ->
            IsNext = First =:= Cursor + 1 andalso Handler1#h.pending =:= undefined,
            case {HasDemand, IsNext} of
                {true, true} ->
                    %% The next batch: deliver it and the buffered batches that follow it.
                    #batch{messages = Messages0} = with_headers(Batch1, Handler1),
                    {Handler, Messages, Released} = drain(
                        Handler1#h{offset_cursor = Last, last_activity = now_ms()},
                        lists:reverse(Messages0),
                        0
                    ),
                    emqx_omp:count(live_delivered, Count + Released, Config),
                    {ensure_reorder_timer(Handler), lists:reverse(Messages)};
                {false, _} ->
                    %% No ExtSub demand: drop the batch and recover it from the database.
                    emqx_omp:count(live_dropped, Count, Config),
                    {Handler1#h{dirty = true}, []};
                {true, false} ->
                    case Last - Cursor =< reorder_window(Handler1) of
                        true ->
                            %% A gap or a pending read: keep the batch until the gap is filled.
                            emqx_omp:count(live_buffered, Count, Config),
                            Handler = Handler1#h{
                                reorder_buffer = ReorderBuffer#{
                                    First => with_headers(Batch1, Handler1)
                                },
                                reorder_buffered = Handler1#h.reorder_buffered + Count,
                                last_activity = now_ms()
                            },
                            {ensure_reorder_timer(Handler), []};
                        false ->
                            %% Too far ahead: drop the buffered batches and read from the database.
                            Dropped = Count + Handler1#h.reorder_buffered,
                            emqx_omp:count(live_dropped, Dropped, Config),
                            {clear_reorder_buffer(Handler1#h{dirty = true}), []}
                    end
            end
    end.

-doc "Drop the copies of a batch below `Offset`.".
skip_to(Offset, #batch{first = First, count = Count, messages = Messages} = Batch) when
    First < Offset
->
    Skip = Offset - First,
    Batch#batch{first = Offset, count = Count - Skip, messages = lists:nthtail(Skip, Messages)};
skip_to(_Offset, Batch) ->
    Batch.

-doc """
Return how many offsets ahead of the cursor the reorder buffer accepts. Each running node is a
source of live batches, so the window is sized in recent batches per node: two per node, at
least `reorder_max_distance` and at most `reorder_max_messages` copies.
""".
reorder_window(#h{
    config = #{read := #{reorder_max_distance := Min, reorder_max_messages := Max}},
    node_count = Nodes,
    recent_batch = Batch
}) ->
    min(Max, max(Min, 2 * Nodes * Batch)).

recent_batch(Size, #h{recent_batch = Recent}) ->
    max(Size, Recent * 7 div 8).

-doc "Return the number of running nodes, which bounds how many live batches arrive out of order.".
-spec node_count() -> pos_integer().
node_count() ->
    length(emqx:running_nodes()).

-doc "Set the delivery headers on the copies of a batch.".
with_headers(#batch{first = First, count = Count, messages = Messages} = Batch, Handler) ->
    Batch#batch{
        messages = lists:zipwith(
            fun(Offset, Msg) -> message(Offset, Msg, Handler) end,
            lists:seq(First, First + Count - 1),
            Messages
        )
    }.

message(Offset, Msg, #h{
    config = #{namespace := Namespace, backend_id := BackendId}, topic = Topic, topic_id = Id
}) ->
    Msg1 = emqx_message:set_headers(
        #{sub_topic => Topic, ?OMP_POSITION => {{BackendId, Namespace}, Id, Offset}}, Msg
    ),
    Msg1#message{qos = ?QOS_1}.

-doc """
Release buffered batches while they follow the current cursor without a gap. `Messages` and
the returned messages are in reverse offset order. `Released` counts the released copies.
""".
drain(#h{offset_cursor = Cursor, reorder_buffer = ReorderBuffer0} = Handler, Messages, Released) ->
    case maps:take(Cursor + 1, ReorderBuffer0) of
        {#batch{count = Count, messages = Batch}, ReorderBuffer} ->
            drain(
                Handler#h{
                    offset_cursor = Cursor + Count,
                    reorder_buffer = ReorderBuffer,
                    reorder_buffered = Handler#h.reorder_buffered - Count
                },
                lists:reverse(Batch, Messages),
                Released + Count
            );
        error ->
            {Handler, Messages, Released}
    end.

-doc "Remove the buffered copies at or below the cursor and return the number of copies left.".
trim_reorder_buffer(Cursor, ReorderBuffer) ->
    maps:fold(
        fun(_First, #batch{first = First, count = Count} = Batch, {Acc, Buffered}) ->
            case First + Count - 1 =< Cursor of
                true ->
                    {Acc, Buffered};
                false ->
                    #batch{first = Kept, count = KeptCount} = Trimmed = skip_to(Cursor + 1, Batch),
                    {Acc#{Kept => Trimmed}, Buffered + KeptCount}
            end
        end,
        {#{}, 0},
        ReorderBuffer
    ).

-doc "Start one gap timer while the reorder buffer contains messages.".
ensure_reorder_timer(#h{reorder_buffer = ReorderBuffer} = Handler) when
    map_size(ReorderBuffer) =:= 0
->
    clear_reorder_buffer(Handler);
ensure_reorder_timer(
    #h{
        reorder_timer = undefined,
        config = #{read := #{reorder_timeout := Timeout}},
        target = Target
    } = Handler
) ->
    Token = make_ref(),
    Timer = emqx_extsub_handler:send_after(Timeout, Target, {reorder, Token}),
    Handler#h{reorder_timer = {Timer, Token}};
ensure_reorder_timer(Handler) ->
    Handler.

clear_reorder_buffer(#h{reorder_timer = {Timer, _Token}} = Handler) ->
    emqx_utils:cancel_timer(Timer),
    Handler#h{reorder_buffer = #{}, reorder_buffered = 0, reorder_timer = undefined};
clear_reorder_buffer(Handler) ->
    Handler#h{reorder_buffer = #{}, reorder_buffered = 0, reorder_timer = undefined}.

-doc "Start initialization or recovery only when no request or retry is pending.".
pump(#h{retry_timer = Timer} = Handler, _Context) when Timer =/= undefined -> Handler;
pump(#h{pending = Pending} = Handler, _Context) when Pending =/= undefined -> Handler;
pump(#h{topic_id = undefined} = Handler, _Context) ->
    #h{config = #{namespace := Namespace}, topic = Topic, clientid = ClientId} = Handler,
    request(Handler, initialize, [Namespace, ClientId, Topic]);
pump(#h{dirty = true} = Handler, Context) ->
    read_page(Handler, Context);
pump(Handler, _Context) ->
    Handler.

-doc "Read a page no larger than the ExtSub demand. Without demand, wait for an acknowledgement.".
read_page(#h{config = #{read := #{page_max_messages := PageSize}}} = Handler, Context) ->
    case Context of
        #{desired_message_count := Demand} when Demand > 0 ->
            #h{offset_cursor = Cursor} = Handler,
            request(Handler#h{dirty = false}, page, [Cursor, min(Demand, PageSize)]);
        _ ->
            Handler
    end.

-doc """
Send an asynchronous database request with a timeout for missing pool callbacks.
The pool sends the result to the handler as `{result, Ref, Result}`.
""".
request(#h{target = Target, config = #{request_timeout := Timeout} = Config} = Handler, Kind, Args) ->
    Ref = make_ref(),
    Callback = {?MODULE, send_result, [Target, Ref]},
    ok =
        case Kind of
            initialize ->
                [Namespace, ClientId, Topic] = Args,
                emqx_omp_store:subscription_cursor_async(
                    Namespace, ClientId, Topic, Callback, Config
                );
            page ->
                [Cursor, Count] = Args,
                emqx_omp_store:page_async(
                    Handler#h.key, topic_ref(Handler), Cursor, Count, Callback, Config
                )
        end,
    Timer = emqx_extsub_handler:send_after(
        Timeout + ?REQUEST_TIMEOUT_MARGIN, Target, {timeout, Ref}
    ),
    Handler#h{pending = {Ref, Kind, Timer}}.

-doc "Send the result of a database request to the handler.".
-spec send_result(emqx_extsub_handler:message_target(), reference(), term()) -> ok.
send_result(Target, Ref, Result) ->
    emqx_extsub_handler:send(Target, {result, Ref, Result}).

-doc "Advance over each stored row and return only valid messages that have not expired.".
row(Row, Acc) when ?IS_EMPTY_PAGE_ROW(Row) ->
    Acc;
row(Row, {Handler0, Messages}) ->
    Offset = ?PAGE_ROW_OFFSET(Row),
    Expiry = ?PAGE_ROW_EXPIRES_AT(Row),
    Handler = Handler0#h{offset_cursor = Offset},
    #h{
        config = #{namespace := Namespace, backend_id := BackendId} = Config,
        topic = Topic,
        topic_id = Id
    } = Handler,
    case emqx_omp_store:decode(Topic, {{BackendId, Namespace}, Id}, Row) of
        {ok, Msg} ->
            Expired = Expiry =/= null andalso Expiry =< erlang:system_time(millisecond),
            case Expired of
                true -> {Handler, Messages};
                false -> {Handler, [Msg | Messages]}
            end;
        {error, Reason} ->
            emqx_omp:count(skipped, 1, Config),
            ?SLOG(error, #{
                msg => offline_messages_decode_failed,
                topic => Topic,
                offset => Offset,
                reason => Reason
            }),
            {Handler, Messages}
    end.

-doc "Save unsent acknowledgements. The flush timer is not armed again until a new acknowledgement.".
flush(Handler) ->
    case unsent_ack_count(Handler) > 0 of
        true -> checkpoint(Handler);
        false -> Handler
    end.

-doc "Arm the flush timer while acknowledgements are unsent.".
ensure_flush_timer(
    #h{flush_timer = undefined, config = #{checkpoint := #{interval := Interval}}, target = Target} =
        Handler
) ->
    case unsent_ack_count(Handler) > 0 of
        true -> Handler#h{flush_timer = emqx_extsub_handler:send_after(Interval, Target, flush)};
        false -> Handler
    end;
ensure_flush_timer(Handler) ->
    Handler.

-doc "Schedule the next idle poll from recent activity and the initial reconnect jitter.".
ensure_idle_timer(
    #h{
        config = #{read := #{idle_poll_interval := Interval}},
        target = Target,
        idle_timer = Timer,
        idle_jitter = Jitter
    } = Handler
) ->
    emqx_utils:cancel_timer(Timer),
    Delay =
        case Handler of
            #h{dirty = false, pending = undefined, last_activity = Last} ->
                max(1, Last + Interval - Jitter - now_ms());
            _ ->
                Interval - Jitter
        end,
    Handler#h{idle_timer = emqx_extsub_handler:send_after(Delay, Target, idle)}.

-doc "Send acknowledged progress to the client's database worker without blocking delivery.".
checkpoint(#h{topic_id = undefined} = Handler) ->
    Handler;
checkpoint(
    #h{config = Config, clientid = ClientId, subscription_id = SubscriptionId, offset_acked = Acked} =
        Handler
) ->
    ok = emqx_omp_store:checkpoint(ClientId, topic_ref(Handler), SubscriptionId, Acked, Config),
    Handler#h{offset_sent_to_commit = Acked}.

topic_ref(#h{config = #{namespace := Namespace}, topic = Topic, topic_id = Id}) ->
    {Namespace, Topic, Id}.

unsent_ack_count(#h{offset_acked = Acked, offset_sent_to_commit = Sent}) ->
    Acked - Sent.

nudge(#h{scheduled = true} = Handler) ->
    Handler;
nudge(#h{dirty = true, target = Target} = Handler) ->
    emqx_extsub_handler:send(Target, tick),
    Handler#h{scheduled = true};
nudge(Handler) ->
    Handler.

now_ms() -> erlang:monotonic_time(millisecond).

-doc "Back off exponentially up to the idle poll interval, with jitter of +-50%.".
retry(#h{retry_timer = undefined, target = Target, retry_delay = Previous} = Handler) ->
    #h{config = #{read := #{idle_poll_interval := Interval}}} = Handler,
    Delay =
        case Previous of
            undefined -> min(?RETRY_INTERVAL, Interval);
            _ -> min(2 * Previous, Interval)
        end,
    Jittered = Delay div 2 + rand:uniform(Delay),
    ?tp(omp_retry, #{timeout => Jittered}),
    Handler#h{
        retry_delay = Delay,
        retry_timer = emqx_extsub_handler:send_after(Jittered, Target, retry)
    };
retry(Handler) ->
    Handler.

register_ack(Ack, Config) when is_integer(Ack), Ack >= 16#80 ->
    emqx_omp:count(rejected, 1, Config),
    ?SLOG_THROTTLE(warning, #{msg => offline_messages_rejected, reason_code => Ack});
register_ack(_, _) ->
    ok.

log_error(_Operation, {ok, _}) ->
    ok;
log_error(Operation, Error) ->
    ?SLOG_THROTTLE(error, #{
        msg => offline_messages_query_failed, operation => Operation, reason => Error
    }).
