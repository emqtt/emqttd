%%--------------------------------------------------------------------
%% Copyright (c) 2022-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_resource_metrics).

-include_lib("emqx/include/logger.hrl").
-include("emqx_resource.hrl").

-export([
    events/0,
    install_telemetry_handler/1,
    uninstall_telemetry_handler/1,
    handle_telemetry_event/4
]).

-export([
    create_metrics/1,
    reset_metrics/1,
    clear_metrics/1,
    get_metrics/1
]).

-export([
    inflight_set/3,
    inflight_get/1,
    queuing_set/3,
    queuing_get/1,
    queuing_bytes_set/3,
    queuing_bytes_get/1,
    dropped_inc/1,
    dropped_inc/2,
    dropped_get/1,
    dropped_other_inc/1,
    dropped_other_inc/2,
    dropped_other_get/1,
    dropped_expired_inc/1,
    dropped_expired_inc/2,
    dropped_expired_get/1,
    dropped_queue_full_inc/1,
    dropped_queue_full_inc/2,
    dropped_queue_full_get/1,
    dropped_resource_not_found_inc/1,
    dropped_resource_not_found_inc/2,
    dropped_resource_not_found_get/1,
    dropped_resource_stopped_inc/1,
    dropped_resource_stopped_inc/2,
    dropped_resource_stopped_get/1,
    failed_inc/1,
    failed_inc/2,
    failed_inc/3,
    failed_get/1,
    late_reply_inc/1,
    late_reply_inc/2,
    late_reply_get/1,
    matched_inc/1,
    matched_inc/2,
    matched_get/1,
    received_inc/1,
    received_inc/2,
    received_get/1,
    retried_inc/1,
    retried_inc/2,
    retried_get/1,
    retried_failed_inc/1,
    retried_failed_inc/2,
    retried_failed_inc/3,
    retried_failed_get/1,
    retried_failed_only_inc/1,
    retried_failed_only_inc/2,
    retried_success_inc/1,
    retried_success_inc/2,
    retried_success_inc/3,
    retried_success_get/1,
    retried_success_only_inc/1,
    retried_success_only_inc/2,
    success_inc/1,
    success_inc/2,
    success_inc/3,
    success_get/1,
    aggregated_upload_success_inc/1,
    aggregated_upload_success_inc/2,
    aggregated_upload_success_get/1,
    aggregated_upload_failure_inc/1,
    aggregated_upload_failure_inc/2,
    aggregated_upload_failure_get/1,
    actions_executed_inc/3
]).

-export([mk_delivery_finished_callback_for_action/1, on_delivery_finished/2]).

%% Update `emqx_bridge_v2_api:{format_metrics,empty_metrics}` when adding a new metric.
-define(METRICS, [
    {counter, 'matched', [rate]},
    {counter, 'retried'},
    {counter, 'retried.success'},
    {counter, 'retried.failed'},
    {counter, 'success'},
    {counter, 'late_reply'},
    {counter, 'failed'},
    {counter, 'dropped'},
    {counter, 'dropped.expired'},
    {counter, 'dropped.queue_full'},
    {counter, 'dropped.resource_not_found'},
    {counter, 'dropped.resource_stopped'},
    {counter, 'dropped.other'},
    {counter, 'received'},
    {counter, 'aggregated_upload.success'},
    {counter, 'aggregated_upload.failure'},
    {gauge, inflight},
    {gauge, queuing},
    {gauge, queuing_bytes}
]).

-define(TELEMETRY_PREFIX, emqx, resource).

%%

-spec events() -> [telemetry:event_name()].
events() ->
    [
        [?TELEMETRY_PREFIX, Event]
     || Event <- [
            dropped_other,
            dropped_expired,
            dropped_queue_full,
            dropped_resource_not_found,
            dropped_resource_stopped,
            late_reply,
            failed,
            inflight,
            matched,
            queuing,
            queuing_bytes,
            received,
            retried,
            retried_failed,
            retried_failed_only,
            retried_success,
            retried_success_only,
            success,
            aggregated_upload_success,
            aggregated_upload_failure,
            actions_executed
        ]
    ].

-spec install_telemetry_handler(binary()) -> ok.
install_telemetry_handler(HandlerID) ->
    _ = telemetry:attach_many(
        HandlerID,
        events(),
        fun ?MODULE:handle_telemetry_event/4,
        _HandlerConfig = #{}
    ),
    ok.

-spec uninstall_telemetry_handler(binary()) -> ok.
uninstall_telemetry_handler(HandlerID) ->
    _ = telemetry:detach(HandlerID),
    ok.

handle_telemetry_event(
    [?TELEMETRY_PREFIX, Event],
    _Measurements = #{counter_inc := Val},
    Metadata = #{resource_id := ID},
    _HandlerConfig
) ->
    try
        handle_counter_telemetry_event(Event, ID, Val, Metadata)
    catch
        Kind:Reason:Stacktrace ->
            %% We catch errors to avoid detaching the telemetry handler function.
            %% When restarting a resource while it's under load, there might be transient
            %% failures while the metrics are not yet created.
            ?SLOG_THROTTLE(
                warning,
                ID,
                #{
                    msg => handle_resource_metrics_failed,
                    hint => "transient failures may occur when restarting a resource",
                    kind => Kind,
                    reason => Reason,
                    stacktrace => Stacktrace,
                    resource_id => ID,
                    event => Event
                },
                #{tag => ?TAG}
            ),
            ok
    end;
handle_telemetry_event(
    [?TELEMETRY_PREFIX, Event],
    _Measurements = #{gauge_set := Val},
    _Metadata = #{resource_id := ID, worker_id := WorkerID},
    _HandlerConfig
) ->
    try
        handle_gauge_telemetry_event(Event, ID, WorkerID, Val)
    catch
        Kind:Reason:Stacktrace ->
            %% We catch errors to avoid detaching the telemetry handler function.
            %% When restarting a resource while it's under load, there might be transient
            %% failures while the metrics are not yet created.
            ?SLOG_THROTTLE(
                warning,
                ID,
                #{
                    msg => handle_resource_metrics_failed,
                    hint => "transient failures may occur when restarting a resource",
                    kind => Kind,
                    reason => Reason,
                    stacktrace => Stacktrace,
                    resource_id => ID,
                    event => Event
                },
                #{tag => ?TAG}
            ),
            ok
    end;
handle_telemetry_event(_EventName, _Measurements, _Metadata, _HandlerConfig) ->
    ok.

handle_counter_telemetry_event(Event, ID, Val, Metadata) ->
    case Event of
        dropped_other ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped', Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped.other', Val);
        dropped_expired ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped', Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped.expired', Val);
        dropped_queue_full ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped', Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped.queue_full', Val);
        dropped_resource_not_found ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped', Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped.resource_not_found', Val);
        dropped_resource_stopped ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped', Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'dropped.resource_stopped', Val);
        late_reply ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'late_reply', Val);
        failed ->
            inc_actions_messages(Metadata, Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'failed', Val);
        matched ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'matched', Val);
        received ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'received', Val);
        retried ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'retried', Val);
        retried_failed ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'retried', Val),
            inc_actions_messages(Metadata, Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'failed', Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'retried.failed', Val);
        retried_failed_only ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'retried', Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'retried.failed', Val);
        retried_success ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'retried', Val),
            inc_actions_messages(Metadata, Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'success', Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'retried.success', Val);
        retried_success_only ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'retried', Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'retried.success', Val);
        success ->
            inc_actions_messages(Metadata, Val),
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'success', Val);
        aggregated_upload_success ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'aggregated_upload.success', Val);
        aggregated_upload_failure ->
            emqx_metrics_worker:inc(?RES_METRICS, ID, 'aggregated_upload.failure', Val);
        actions_executed ->
            inc_actions_executed(Metadata, Val);
        _ ->
            ok
    end.

handle_gauge_telemetry_event(Event, ID, WorkerID, Val) ->
    case Event of
        inflight ->
            emqx_metrics_worker:set_gauge(?RES_METRICS, ID, WorkerID, 'inflight', Val);
        queuing ->
            emqx_metrics_worker:set_gauge(?RES_METRICS, ID, WorkerID, 'queuing', Val);
        queuing_bytes ->
            emqx_metrics_worker:set_gauge(?RES_METRICS, ID, WorkerID, 'queuing_bytes', Val);
        _ ->
            ok
    end.

%%

-spec create_metrics(resource_id()) ->
    ok | {error, {conflict, emqx_metrics_worker:metric_name()}}.
create_metrics(ID) ->
    emqx_metrics_worker:create_metrics(?RES_METRICS, ID, ?METRICS).

%% @doc Get the metrics for the specified resource
get_metrics(ID) ->
    emqx_metrics_worker:get_metrics(?RES_METRICS, ID).

%% @doc Reset the metrics for the specified resource
-spec reset_metrics(resource_id()) -> ok.
reset_metrics(ID) ->
    emqx_metrics_worker:reset_metrics(?RES_METRICS, ID).

-spec clear_metrics(resource_id()) -> ok.
clear_metrics(ID) ->
    emqx_metrics_worker:clear_metrics(?RES_METRICS, ID).

%% Gauges (value can go both up and down):
%% --------------------------------------

%% @doc Count of batches of messages that are currently
%% queuing. [Gauge]
queuing_set(ID, WorkerID, Val) ->
    telemetry:execute(
        [?TELEMETRY_PREFIX, queuing],
        #{gauge_set => Val},
        #{resource_id => ID, worker_id => WorkerID}
    ).

queuing_get(ID) ->
    emqx_metrics_worker:get_gauge(?RES_METRICS, ID, 'queuing').

%% @doc Number of bytes currently queued. [Gauge]
queuing_bytes_set(ID, WorkerID, Val) ->
    telemetry:execute(
        [?TELEMETRY_PREFIX, queuing_bytes],
        #{gauge_set => Val},
        #{resource_id => ID, worker_id => WorkerID}
    ).

queuing_bytes_get(ID) ->
    emqx_metrics_worker:get_gauge(?RES_METRICS, ID, 'queuing_bytes').

%% @doc Count of batches of messages that were sent asynchronously but
%% ACKs are not yet received. [Gauge]
inflight_set(ID, WorkerID, Val) ->
    telemetry:execute(
        [?TELEMETRY_PREFIX, inflight],
        #{gauge_set => Val},
        #{resource_id => ID, worker_id => WorkerID}
    ).

inflight_get(ID) ->
    emqx_metrics_worker:get_gauge(?RES_METRICS, ID, 'inflight').

%% Counters (value can only got up):
%% --------------------------------------

%% @doc Count of messages dropped
dropped_inc(ID) ->
    dropped_inc(ID, 1).

dropped_inc(_ID, 0) ->
    ok;
dropped_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, dropped], #{counter_inc => Val}, #{resource_id => ID}).

dropped_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'dropped').

%% @doc Count of messages dropped due to other reasons
dropped_other_inc(ID) ->
    dropped_other_inc(ID, 1).

dropped_other_inc(_ID, 0) ->
    ok;
dropped_other_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, dropped_other], #{counter_inc => Val}, #{
        resource_id => ID
    }).

dropped_other_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'dropped.other').

%% @doc Count of messages dropped due to being expired before being sent.
dropped_expired_inc(ID) ->
    dropped_expired_inc(ID, 1).

dropped_expired_inc(_ID, 0) ->
    ok;
dropped_expired_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, dropped_expired], #{counter_inc => Val}, #{
        resource_id => ID
    }).

dropped_expired_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'dropped.expired').

%% @doc Count of messages that were sent but received a late reply.
late_reply_inc(ID) ->
    late_reply_inc(ID, 1).

late_reply_inc(_ID, 0) ->
    ok;
late_reply_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, late_reply], #{counter_inc => Val}, #{
        resource_id => ID
    }).

late_reply_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'late_reply').

%% @doc Count of messages dropped because the queue was full
dropped_queue_full_inc(ID) ->
    dropped_queue_full_inc(ID, 1).

dropped_queue_full_inc(_ID, 0) ->
    ok;
dropped_queue_full_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, dropped_queue_full], #{counter_inc => Val}, #{
        resource_id => ID
    }).

dropped_queue_full_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'dropped.queue_full').

%% @doc Count of messages dropped because the resource was not found
dropped_resource_not_found_inc(ID) ->
    dropped_resource_not_found_inc(ID, 1).

dropped_resource_not_found_inc(_ID, 0) ->
    ok;
dropped_resource_not_found_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, dropped_resource_not_found], #{counter_inc => Val}, #{
        resource_id => ID
    }).

dropped_resource_not_found_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'dropped.resource_not_found').

%% @doc Count of messages dropped because the resource was stopped
dropped_resource_stopped_inc(ID) ->
    dropped_resource_stopped_inc(ID, 1).

dropped_resource_stopped_inc(_ID, 0) ->
    ok;
dropped_resource_stopped_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, dropped_resource_stopped], #{counter_inc => Val}, #{
        resource_id => ID
    }).

dropped_resource_stopped_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'dropped.resource_stopped').

%% @doc Count of how many times this bridge has been matched and queried
matched_inc(ID) ->
    matched_inc(ID, 1).

matched_inc(_ID, 0) ->
    ok;
matched_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, matched], #{counter_inc => Val}, #{resource_id => ID}).

matched_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'matched').

%% @doc The number of messages that have been received from a bridge
received_inc(ID) ->
    received_inc(ID, 1).

received_inc(_ID, 0) ->
    ok;
received_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, received], #{counter_inc => Val}, #{resource_id => ID}).

received_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'received').

%% @doc The number of times message sends have been retried
retried_inc(ID) ->
    retried_inc(ID, 1).

retried_inc(_ID, 0) ->
    ok;
retried_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, retried], #{counter_inc => Val}, #{resource_id => ID}).

retried_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'retried').

%% @doc Count of message sends that have failed
failed_inc(ID) ->
    failed_inc(ID, 1).

failed_inc(_ID, 0) ->
    ok;
failed_inc(ID, Val) ->
    failed_inc(ID, Val, _ExtraMeta = #{}).

failed_inc(_ID, 0, _ExtraMeta) ->
    ok;
failed_inc(ID, Val, ExtraMeta) ->
    telemetry:execute([?TELEMETRY_PREFIX, failed], #{counter_inc => Val}, ExtraMeta#{
        resource_id => ID
    }).

failed_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'failed').

%%% @doc Count of message sends that have failed after having been retried
retried_failed_inc(ID) ->
    retried_failed_inc(ID, 1).

retried_failed_inc(_ID, 0) ->
    ok;
retried_failed_inc(ID, Val) ->
    retried_failed_inc(ID, Val, _ExtraMeta = #{}).

retried_failed_inc(_ID, 0, _ExtraMeta) ->
    ok;
retried_failed_inc(ID, Val, ExtraMeta) ->
    telemetry:execute([?TELEMETRY_PREFIX, retried_failed], #{counter_inc => Val}, ExtraMeta#{
        resource_id => ID
    }).

retried_failed_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'retried.failed').

%% @doc Like `retried_failed_inc', but does NOT bump `failed'.  Use this when the
%% message's terminal `failed' outcome is already counted elsewhere (e.g. the
%% Kafka async internal buffer ack/reply path), so only `retried' and
%% `retried.failed' need to move to avoid double-counting `failed'.
retried_failed_only_inc(ID) ->
    retried_failed_only_inc(ID, 1).

retried_failed_only_inc(_ID, 0) ->
    ok;
retried_failed_only_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, retried_failed_only], #{counter_inc => Val}, #{
        resource_id => ID
    }).

%% @doc Count messages that were successfully sent after at least one retry
retried_success_inc(ID) ->
    retried_success_inc(ID, 1).

retried_success_inc(_ID, 0) ->
    ok;
retried_success_inc(ID, Val) ->
    retried_success_inc(ID, Val, _ExtraMeta = #{}).

retried_success_inc(_ID, 0, _ExtraMeta) ->
    ok;
retried_success_inc(ID, Val, ExtraMeta) ->
    telemetry:execute([?TELEMETRY_PREFIX, retried_success], #{counter_inc => Val}, ExtraMeta#{
        resource_id => ID
    }).

retried_success_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'retried.success').

%% @doc Like `retried_success_inc', but does NOT bump `success'.  Use this when
%% the message's terminal `success' outcome is already counted elsewhere (e.g.
%% the Kafka async internal buffer ack/reply path), so only `retried' and
%% `retried.success' need to move to avoid double-counting `success'.
retried_success_only_inc(ID) ->
    retried_success_only_inc(ID, 1).

retried_success_only_inc(_ID, 0) ->
    ok;
retried_success_only_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, retried_success_only], #{counter_inc => Val}, #{
        resource_id => ID
    }).

%% @doc Count of messages that have been sent successfully
success_inc(ID) ->
    success_inc(ID, 1).

success_inc(_ID, 0) ->
    ok;
success_inc(ID, Val) ->
    success_inc(ID, Val, _ExtraMeta = #{}).

success_inc(_ID, 0, _ExtraMeta) ->
    ok;
success_inc(ID, Val, ExtraMeta) ->
    telemetry:execute([?TELEMETRY_PREFIX, success], #{counter_inc => Val}, ExtraMeta#{
        resource_id => ID
    }).

success_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'success').

%% @doc Count of aggregated uploads that have been sent successfully
aggregated_upload_success_inc(ID) ->
    aggregated_upload_success_inc(ID, 1).

aggregated_upload_success_inc(_ID, 0) ->
    ok;
aggregated_upload_success_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, aggregated_upload_success], #{counter_inc => Val}, #{
        resource_id => ID
    }).

aggregated_upload_success_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'aggregated_upload.success').

%% @doc Count of aggregated uploads that have failed
aggregated_upload_failure_inc(ID) ->
    aggregated_upload_failure_inc(ID, 1).

aggregated_upload_failure_inc(_ID, 0) ->
    ok;
aggregated_upload_failure_inc(ID, Val) ->
    telemetry:execute([?TELEMETRY_PREFIX, aggregated_upload_failure], #{counter_inc => Val}, #{
        resource_id => ID
    }).

aggregated_upload_failure_get(ID) ->
    emqx_metrics_worker:get(?RES_METRICS, ID, 'aggregated_upload.failure').

%% @doc Count of `on_query'/`on_batch_query' invocations.  Batch size, failures
%% and retries do not affect this count.
actions_executed_inc(_ID, 0, _ExtraMeta) ->
    ok;
actions_executed_inc(ID, Val, ExtraMeta) ->
    telemetry:execute([?TELEMETRY_PREFIX, actions_executed], #{counter_inc => Val}, ExtraMeta#{
        resource_id => ID
    }).

-doc """
Helper for aggregated actions to add a callback to bump their metrics.
""".
mk_delivery_finished_callback_for_action(ActionResId) ->
    {fun ?MODULE:on_delivery_finished/2, [ActionResId]}.

-doc """
Callback handler for aggregated actions to bump their metrics when delivery finishes.
""".
-spec on_delivery_finished(ok | {skipped, _} | {error, _}, emqx_resource:action_resource_id()) ->
    ok.
on_delivery_finished(Result, ActionResId) ->
    case Result of
        ok ->
            emqx_resource_metrics:aggregated_upload_success_inc(ActionResId);
        {skipped, _} ->
            ok;
        {error, _} ->
            emqx_resource_metrics:aggregated_upload_failure_inc(ActionResId)
    end.

inc_actions_messages(#{namespace := Namespace}, Val) ->
    emqx_metrics:inc(Namespace, 'actions.messages', Val);
inc_actions_messages(_Metadata, Val) ->
    emqx_metrics:inc_global('actions.messages', Val).

inc_actions_executed(#{namespace := Namespace}, Val) ->
    emqx_metrics:inc(Namespace, 'actions.executed', Val);
inc_actions_executed(_Metadata, Val) ->
    emqx_metrics:inc_global('actions.executed', Val).
