%%--------------------------------------------------------------------
%% Copyright (c) 2017-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_coap_session).

-include("emqx_coap.hrl").
-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/logger.hrl").

%% API
-export([
    new/0,
    resume/2,
    process_subscribe/4,
    update_subscription/2,
    observe_matches/3
]).

-export([
    info/1,
    info/2,
    stats/1
]).

-export([
    handle_request/3,
    handle_response/2,
    handle_out/2,
    set_reply/3,
    deliver/3,
    deliver/5,
    drain_pending_observe_notifications/2,
    timeout/2
]).

-ifdef(TEST).
-export([map_notify_block2_prepare_result/4]).
-endif.

-export_type([session/0]).

-record(session, {
    transport_manager :: emqx_coap_tm:manager(),
    observe_manager :: emqx_coap_observe_res:manager(),
    observe_inflight = 0 :: non_neg_integer(),
    observe_pending :: queue:queue(),
    observe_pending_len = 0 :: non_neg_integer(),
    observe_pending_dropped = 0 :: non_neg_integer(),
    created_at :: pos_integer()
}).

-type session() :: #session{}.

%% steal from emqx_session
-define(INFO_KEYS, [
    subscriptions,
    upgrade_qos,
    retry_interval,
    await_rel_timeout,
    created_at
]).

-define(STATS_KEYS, [
    subscriptions_cnt,
    subscriptions_max,
    inflight_cnt,
    inflight_max,
    mqueue_len,
    mqueue_max,
    mqueue_dropped,
    next_pkt_id,
    awaiting_rel_cnt,
    awaiting_rel_max
]).

-define(OBSERVE_INFLIGHT_WINDOW, 1).
-define(OBSERVE_NOTIFICATION_QUEUE_MAX_LEN, 100).

-import(emqx_coap_medium, [iter/3]).
-import(emqx_coap_channel, [metrics_inc/2]).

%%%-------------------------------------------------------------------
%%% API
%%%-------------------------------------------------------------------
-spec new() -> session().
new() ->
    _ = emqx_utils:rand_seed(),
    #session{
        transport_manager = emqx_coap_tm:new(),
        observe_manager = emqx_coap_observe_res:new_manager(),
        observe_pending = queue:new(),
        created_at = erlang:system_time(millisecond)
    }.

-spec update_subscription(sub_data(), session()) -> session().
update_subscription(SubData, #session{observe_manager = OM} = Session) ->
    Session#session{
        observe_manager = emqx_coap_observe_res:update_subscription(SubData, OM)
    }.

%% The broker subscriptions of a session belong to the channel process that
%% made them, and they end with that process. The channel that resumes the
%% session subscribes again to each topic of the session. A topic in the
%% session already has the mountpoint.
-spec resume(emqx_types:clientinfo(), session()) -> session().
resume(#{clientid := ClientId}, Session = #session{observe_manager = OM}) ->
    maps:foreach(
        fun(Topic, SubOpts) ->
            ok = emqx_broker:subscribe(Topic, ClientId, SubOpts)
        end,
        emqx_coap_observe_res:subscriptions(OM)
    ),
    Session.

%%--------------------------------------------------------------------
%% Info, Stats
%%--------------------------------------------------------------------
%% @doc Compatible with emqx_session
%% do we need use inflight and mqueue in here?
-spec info(session()) -> emqx_types:infos().
info(Session) ->
    maps:from_list(info(?INFO_KEYS, Session)).

info(Keys, Session) when is_list(Keys) ->
    [{Key, info(Key, Session)} || Key <- Keys];
info(subscriptions, #session{observe_manager = OM}) ->
    emqx_coap_observe_res:subscriptions(OM);
info(subscriptions_cnt, #session{observe_manager = OM}) ->
    maps:size(emqx_coap_observe_res:subscriptions(OM));
info(subscriptions_max, _) ->
    infinity;
info(upgrade_qos, _) ->
    ?QOS_0;
info(inflight, _) ->
    emqx_inflight:new();
info(inflight_cnt, #session{observe_inflight = Inflight}) ->
    Inflight;
info(inflight_max, _) ->
    ?OBSERVE_INFLIGHT_WINDOW;
info(retry_interval, _) ->
    infinity;
info(mqueue, _) ->
    emqx_mqueue:init(#{max_len => 0, store_qos0 => false});
info(mqueue_len, #session{observe_pending_len = Len}) ->
    Len;
info(mqueue_max, _) ->
    ?OBSERVE_NOTIFICATION_QUEUE_MAX_LEN;
info(mqueue_dropped, #session{observe_pending_dropped = Dropped}) ->
    Dropped;
info(next_pkt_id, _) ->
    0;
info(awaiting_rel, _) ->
    #{};
info(awaiting_rel_cnt, _) ->
    0;
info(awaiting_rel_max, _) ->
    infinity;
info(await_rel_timeout, _) ->
    infinity;
info(created_at, #session{created_at = CreatedAt}) ->
    CreatedAt.

%% @doc Get stats of the session.
-spec stats(session()) -> emqx_types:stats().
stats(Session) -> info(?STATS_KEYS, Session).

%%%-------------------------------------------------------------------
%%% Process Message
%%%-------------------------------------------------------------------
%% `Source' identifies the endpoint that sent the request. A retransmission is
%% answered from the cache only when it comes from the same source.
handle_request(Source, Msg, #session{transport_manager = TM} = Session) ->
    process_tm_result(emqx_coap_tm:handle_request(Source, Msg, TM), Session).

handle_response(Msg, Session) ->
    call_transport_manager(fun emqx_coap_tm:handle_response/2, Msg, Session).

handle_out(Msg, Session) ->
    call_transport_manager(fun emqx_coap_tm:handle_out/2, Msg, Session).

set_reply(Source, Msg, #session{transport_manager = TM} = Session) ->
    TM2 = emqx_coap_tm:set_reply(Source, Msg, TM),
    Session#session{transport_manager = TM2}.

deliver(
    Delivers,
    Ctx,
    #session{} = Session
) ->
    do_deliver(Delivers, Ctx, Session, undefined, undefined).

deliver(
    Delivers,
    Ctx,
    #session{} = Session,
    BW0,
    PeerKey
) ->
    do_deliver(Delivers, Ctx, Session, BW0, PeerKey).

do_deliver(
    Delivers,
    Ctx,
    #session{} = Session,
    BW0,
    PeerKey
) ->
    Fun = fun({_, Topic, Message}, Acc) ->
        deliver_one(Topic, Message, Ctx, PeerKey, Acc)
    end,
    {Outs, Session2, BW2} = lists:foldl(Fun, {[], Session, BW0}, lists:reverse(Delivers)),

    BaseResult = #{
        out => lists:flatten(lists:reverse(Outs)),
        session => Session2
    },
    maybe_attach_blockwise_result(BaseResult, BW0, BW2).

deliver_one(
    Topic,
    Message,
    Ctx,
    PeerKey,
    {OutAcc, #session{observe_manager = OMAcc} = SessionAcc, BWAcc} = Acc
) ->
    ObservedTopic = observed_topic(Topic, Message),
    case emqx_coap_observe_res:res_changed(ObservedTopic, OMAcc) of
        undefined ->
            _ = emqx_shared_sub:maybe_nack_dropped(Message),
            metrics_inc('delivery.dropped', Ctx),
            metrics_inc('delivery.dropped.no_subid', Ctx),
            Acc;
        {Token, SeqId, OM2} ->
            Msg0 = mqtt_to_coap(Message, Token, SeqId),
            SessionAcc1 = SessionAcc#session{observe_manager = OM2},
            case
                send_or_queue_observe_notification(
                    ObservedTopic, Msg0, Message, Ctx, SessionAcc1, BWAcc, PeerKey
                )
            of
                {nacked, BW2} ->
                    {OutAcc, SessionAcc, BW2};
                {Out, SessionAcc2, BW2} ->
                    metrics_inc('messages.delivered', Ctx),
                    {[Out | OutAcc], SessionAcc2, BW2}
            end
    end.

observed_topic(
    _Topic,
    #message{headers = #{redispatch_to := ?REDISPATCH_TO(Group, SharedTopic)}}
) ->
    emqx_topic:make_shared_record(Group, SharedTopic);
observed_topic(Topic, _Message) ->
    Topic.

maybe_attach_blockwise_result(BaseResult, BW0, BW2) when is_map(BW0) ->
    BaseResult#{blockwise => BW2};
maybe_attach_blockwise_result(BaseResult, _BW0, _BW2) ->
    BaseResult.

timeout(Timer, Session) ->
    call_transport_manager(fun emqx_coap_tm:timeout/2, Timer, Session).

drain_pending_observe_notifications(#session{} = Session0, BW0) ->
    Result0 =
        case is_map(BW0) of
            true -> #{blockwise => BW0};
            false -> #{}
        end,
    {Result, Session} = drain_observe_notifications(Result0, Session0),
    Result#{session => Session}.

%%%-------------------------------------------------------------------
%%% Internal functions
%%%-------------------------------------------------------------------
call_transport_manager(
    Fun,
    Msg,
    #session{transport_manager = TM} = Session
) ->
    process_tm_result(Fun(Msg, TM), Session).

process_tm_result(Result, Session) ->
    iter(
        [tm, fun process_tm/4, fun process_session/3],
        Result,
        Session
    ).

process_tm(TM, Result, Session, Cursor) ->
    iter(Cursor, Result, Session#session{transport_manager = TM}).

process_session(_, Result, Session0) ->
    {Result1, Session1} = maybe_drain_observe_notifications(Result, Session0),
    Result1#{session => Session1}.

send_or_queue_observe_notification(ObservedTopic, Msg0, MQTT, Ctx, Session, BW0, PeerKey) ->
    TrackInflight = is_confirmable_observe_notification(Msg0),
    NeedsBlockwise = observe_notification_needs_block2(Msg0, BW0),
    DeferBlockwise = should_defer_observe_blockwise(Msg0, Session, BW0, PeerKey),
    case should_queue_observe_notification(Session) orelse DeferBlockwise of
        true ->
            maybe_enqueue_observe_notification(
                Msg0, MQTT, ObservedTopic, undefined, PeerKey, Ctx, NeedsBlockwise, Session, BW0
            );
        false ->
            maybe_send_or_enqueue_observe_notification(
                ObservedTopic, Msg0, MQTT, Ctx, Session, BW0, PeerKey, TrackInflight
            )
    end.

should_queue_observe_notification(#session{
    observe_inflight = Inflight,
    observe_pending_len = PendingLen
}) ->
    Inflight >= ?OBSERVE_INFLIGHT_WINDOW orelse PendingLen > 0.

maybe_send_or_enqueue_observe_notification(
    ObservedTopic,
    Msg0,
    MQTT,
    Ctx,
    Session,
    BW0,
    PeerKey,
    TrackInflight
) ->
    case maybe_split_notify_block2(Msg0, PeerKey, BW0, Ctx, Session) of
        {busy, BW1} ->
            maybe_enqueue_observe_notification(
                Msg0, MQTT, ObservedTopic, undefined, PeerKey, Ctx, true, Session, BW1
            );
        {too_large, BW1} ->
            case emqx_shared_sub:maybe_nack_dropped(MQTT) of
                true -> {nacked, BW1};
                false -> {[], Session, BW1}
            end;
        {Msg, BW1} ->
            case send_observe_notification_now(Msg, TrackInflight, Session) of
                {[], Session1} ->
                    NeedsBlockwise = observe_notification_needs_block2(Msg0, BW0),
                    maybe_enqueue_observe_notification(
                        Msg0,
                        MQTT,
                        ObservedTopic,
                        undefined,
                        PeerKey,
                        Ctx,
                        NeedsBlockwise,
                        Session1,
                        BW0
                    );
                {Out, Session1} ->
                    _ = emqx_shared_sub:maybe_ack(MQTT),
                    maybe_inc_notify_block2_started(Msg, Ctx),
                    {Out, Session1, BW1}
            end
    end.

maybe_enqueue_observe_notification(
    Msg0, MQTT, ObservedTopic, BW, PeerKey, Ctx, ForceBlockwiseKey, Session, BWResult
) ->
    case emqx_shared_sub:maybe_nack_dropped(MQTT) of
        true ->
            {nacked, BWResult};
        false ->
            Session1 = enqueue_observe_notification(
                Msg0, MQTT, ObservedTopic, BW, PeerKey, Ctx, ForceBlockwiseKey, Session
            ),
            {[], Session1, BWResult}
    end.

send_observe_notification_now(Msg, TrackInflight, #session{transport_manager = TM0} = Session) ->
    case emqx_coap_tm:handle_out(Msg, TM0) of
        #{out := Out, tm := TM1} ->
            Session1 = Session#session{transport_manager = TM1},
            {Out, maybe_inc_observe_inflight(TrackInflight, Session1)};
        #{tm := TM1} ->
            {[], Session#session{transport_manager = TM1}};
        Empty when map_size(Empty) =:= 0 ->
            {[], Session}
    end.

maybe_inc_observe_inflight(true, #session{observe_inflight = Inflight} = Session) ->
    Session#session{observe_inflight = Inflight + 1};
maybe_inc_observe_inflight(false, Session) ->
    Session.

enqueue_observe_notification(
    Msg,
    MQTT,
    ObservedTopic,
    BW,
    PeerKey,
    Ctx,
    ForceBlockwiseKey,
    #session{
        observe_pending = Queue0,
        observe_pending_len = Len0,
        observe_pending_dropped = Dropped0
    } = Session
) when Len0 < ?OBSERVE_NOTIFICATION_QUEUE_MAX_LEN ->
    Pending = new_pending_observe_notification(
        Msg, MQTT, ObservedTopic, BW, PeerKey, Ctx, ForceBlockwiseKey
    ),
    Session#session{
        observe_pending = queue:in(Pending, Queue0),
        observe_pending_len = Len0 + 1,
        observe_pending_dropped = Dropped0
    };
enqueue_observe_notification(
    Msg,
    MQTT,
    ObservedTopic,
    BW,
    PeerKey,
    Ctx,
    ForceBlockwiseKey,
    #session{
        observe_pending = Queue0,
        observe_pending_dropped = Dropped0
    } = Session
) ->
    {{value, Dropped}, Queue1} = queue:out(Queue0),
    DroppedMQTT = pending_mqtt(Dropped),
    Pending = new_pending_observe_notification(
        Msg, MQTT, ObservedTopic, BW, PeerKey, Ctx, ForceBlockwiseKey
    ),
    metrics_inc('delivery.dropped', Ctx),
    metrics_inc('delivery.dropped.queue_full', Ctx),
    log_observe_notification_queue_full(DroppedMQTT),
    Session#session{
        observe_pending = queue:in(Pending, Queue1),
        observe_pending_dropped = Dropped0 + 1
    }.

maybe_drain_observe_notifications(Result0, Session0) ->
    Done = maps:get(observe_notification_done, Result0, 0),
    Result1 = maps:remove(observe_notification_done, Result0),
    Session1 = release_observe_inflight(Done, Session0),
    drain_observe_notifications(Result1, Session1).

release_observe_inflight(0, Session) ->
    Session;
release_observe_inflight(Done, #session{observe_inflight = Inflight} = Session) ->
    Session#session{observe_inflight = max(0, Inflight - Done)}.

drain_observe_notifications(
    Result,
    #session{observe_inflight = Inflight} = Session
) when Inflight >= ?OBSERVE_INFLIGHT_WINDOW ->
    {Result, Session};
drain_observe_notifications(Result, #session{observe_pending_len = 0} = Session) ->
    {Result, Session};
drain_observe_notifications(
    Result,
    #session{observe_pending = Queue0, observe_pending_len = Len0} = Session0
) ->
    case queue:out(Queue0) of
        {{value, Pending}, Queue1} ->
            Session1 = Session0#session{
                observe_pending = Queue1,
                observe_pending_len = Len0 - 1
            },
            case pending_blockwise_active(Pending, Result) of
                true ->
                    {Result, Session1#session{
                        observe_pending = queue:in_r(Pending, Queue1),
                        observe_pending_len = Len0
                    }};
                false ->
                    case prepare_pending_observe_notification(Pending, Result, Session1) of
                        wait ->
                            {Result, Session1#session{
                                observe_pending = queue:in_r(Pending, Queue1),
                                observe_pending_len = Len0
                            }};
                        {busy, BW} ->
                            {maybe_attach_pending_blockwise_result(Result, BW), Session1#session{
                                observe_pending = queue:in_r(Pending, Queue1),
                                observe_pending_len = Len0
                            }};
                        {too_large, BW} ->
                            Result1 = maybe_attach_pending_blockwise_result(Result, BW),
                            drain_observe_notifications(Result1, Session1);
                        {Msg, BW} ->
                            do_drain_observe_notification(
                                Msg, BW, Pending, Queue1, Len0, Result, Session1
                            )
                    end
            end;
        {empty, _} ->
            {Result, Session0#session{observe_pending_len = 0}}
    end.

do_drain_observe_notification(Msg, BW, Pending, Queue, Len0, Result, Session0) ->
    TrackInflight = is_confirmable_observe_notification(Msg),
    case send_observe_notification_now(Msg, TrackInflight, Session0) of
        {[], Session} ->
            {Result, Session#session{
                observe_pending = queue:in_r(Pending, Queue),
                observe_pending_len = Len0
            }};
        {Out, Session} ->
            maybe_inc_notify_block2_started(Msg, pending_ctx(Pending)),
            Result1 = add_outs(Out, maybe_attach_pending_blockwise_result(Result, BW)),
            drain_observe_notifications(Result1, Session)
    end.

prepare_pending_observe_notification(Pending, Result, Session) ->
    Msg = pending_msg(Pending),
    case {pending_blockwise(Pending), maps:get(blockwise, Result, undefined)} of
        {BW, CurrentBW} when is_map(BW), is_map(CurrentBW) ->
            case emqx_coap_blockwise:merge_within_limits(CurrentBW, BW) of
                {ok, MergedBW} ->
                    {Msg, MergedBW};
                {error, _Reason} ->
                    {busy, CurrentBW}
            end;
        {BW, _} when is_map(BW) ->
            wait;
        _ ->
            case {pending_blockwise_key(Pending), maps:get(blockwise, Result, undefined)} of
                {undefined, _} ->
                    {Msg, undefined};
                {_BlockwiseKey, BW0} when is_map(BW0) ->
                    maybe_split_notify_block2(
                        Msg,
                        pending_peer_key(Pending),
                        BW0,
                        pending_ctx(Pending),
                        Session
                    );
                {_BlockwiseKey, _} ->
                    wait
            end
    end.

should_defer_observe_blockwise(Msg, Session, BW, PeerKey) ->
    case observe_notification_needs_block2(Msg, BW) of
        false ->
            false;
        true ->
            BlockwiseKey = observe_blockwise_key(Msg, PeerKey),
            blockwise_key_active(BlockwiseKey, BW) orelse
                pending_blockwise_key_exists(BlockwiseKey, Session)
    end.

observe_notification_needs_block2(#coap_message{options = Opts, payload = Payload}, BW) when
    is_map(Opts), is_map(BW)
->
    emqx_coap_blockwise:enabled(BW) andalso
        byte_size(Payload) > emqx_coap_blockwise:blockwise_size(BW) andalso
        not maps:is_key(block2, Opts);
observe_notification_needs_block2(_Msg, _BW) ->
    false.

pending_blockwise_key_exists(undefined, _Session) ->
    false;
pending_blockwise_key_exists(BlockwiseKey, #session{observe_pending = Queue}) ->
    lists:any(
        fun(Pending) -> pending_blockwise_key(Pending) =:= BlockwiseKey end,
        queue:to_list(Queue)
    ).

blockwise_key_active(undefined, _BW) ->
    false;
blockwise_key_active(BlockwiseKey, #{server_tx_block2 := ServerTx}) when is_map(ServerTx) ->
    maps:is_key(BlockwiseKey, ServerTx);
blockwise_key_active(_BlockwiseKey, _BW) ->
    false.

new_pending_observe_notification(Msg, MQTT, ObservedTopic, _BW, PeerKey, Ctx, true) ->
    {Msg, MQTT, ObservedTopic, undefined, observe_blockwise_key(Msg, PeerKey), PeerKey, Ctx};
new_pending_observe_notification(Msg, MQTT, ObservedTopic, _BW, PeerKey, Ctx, false) ->
    {Msg, MQTT, ObservedTopic, undefined, pending_blockwise_key(Msg, PeerKey), PeerKey, Ctx}.

pending_msg({Msg, _MQTT, _ObservedTopic, _BW, _BlockwiseKey, _PeerKey, _Ctx}) ->
    Msg;
pending_msg({Msg, _MQTT, _BW}) ->
    Msg;
pending_msg({Msg, _MQTT, _BW, _BlockwiseKey}) ->
    Msg;
pending_msg({Msg, _MQTT, _BW, _BlockwiseKey, _PeerKey, _Ctx}) ->
    Msg.

pending_mqtt({_Msg, MQTT, _ObservedTopic, _BW, _BlockwiseKey, _PeerKey, _Ctx}) ->
    MQTT;
pending_mqtt({_Msg, MQTT, _BW}) ->
    MQTT;
pending_mqtt({_Msg, MQTT, _BW, _BlockwiseKey}) ->
    MQTT;
pending_mqtt({_Msg, MQTT, _BW, _BlockwiseKey, _PeerKey, _Ctx}) ->
    MQTT.

pending_observed_topic({_Msg, _MQTT, ObservedTopic, _BW, _BlockwiseKey, _PeerKey, _Ctx}) ->
    ObservedTopic;
pending_observed_topic(_Pending) ->
    undefined.

pending_blockwise({_Msg, _MQTT, _ObservedTopic, BW, _BlockwiseKey, _PeerKey, _Ctx}) ->
    BW;
pending_blockwise({_Msg, _MQTT, BW}) ->
    BW;
pending_blockwise({_Msg, _MQTT, BW, _BlockwiseKey}) ->
    BW;
pending_blockwise({_Msg, _MQTT, BW, _BlockwiseKey, _PeerKey, _Ctx}) ->
    BW.

pending_blockwise_key({_Msg, _MQTT, _ObservedTopic, _BW, BlockwiseKey, _PeerKey, _Ctx}) ->
    BlockwiseKey;
pending_blockwise_key({_Msg, _MQTT, _BW}) ->
    undefined;
pending_blockwise_key({_Msg, _MQTT, _BW, BlockwiseKey}) ->
    BlockwiseKey;
pending_blockwise_key({_Msg, _MQTT, _BW, BlockwiseKey, _PeerKey, _Ctx}) ->
    BlockwiseKey.

pending_peer_key({_Msg, _MQTT, _ObservedTopic, _BW, _BlockwiseKey, PeerKey, _Ctx}) ->
    PeerKey;
pending_peer_key({_Msg, _MQTT, _BW, _BlockwiseKey, PeerKey, _Ctx}) ->
    PeerKey;
pending_peer_key(_Pending) ->
    undefined.

pending_ctx({_Msg, _MQTT, _ObservedTopic, _BW, _BlockwiseKey, _PeerKey, Ctx}) ->
    Ctx;
pending_ctx({_Msg, _MQTT, _BW, _BlockwiseKey, _PeerKey, Ctx}) ->
    Ctx;
pending_ctx(_Pending) ->
    undefined.

pending_blockwise_key(#coap_message{token = Token} = Msg, PeerKey) when Token =/= <<>> ->
    case emqx_coap_message:get_option(block2, Msg, undefined) of
        {_, true, _} ->
            observe_blockwise_key_from_token(Token, PeerKey);
        _ ->
            undefined
    end;
pending_blockwise_key(_Msg, _PeerKey) ->
    undefined.

observe_blockwise_key(#coap_message{token = Token}, PeerKey) when Token =/= <<>> ->
    observe_blockwise_key_from_token(Token, PeerKey);
observe_blockwise_key(_Msg, _PeerKey) ->
    undefined.

observe_blockwise_key_from_token(Token, PeerKey) ->
    {server_tx_block2, PeerKey, Token}.

pending_blockwise_active(Pending, Result) ->
    case pending_blockwise_key(Pending) of
        undefined ->
            false;
        BlockwiseKey ->
            case maps:get(blockwise, Result, undefined) of
                #{server_tx_block2 := ServerTx} when is_map(ServerTx) ->
                    maps:is_key(BlockwiseKey, ServerTx);
                _ ->
                    false
            end
    end.

maybe_attach_pending_blockwise_result(Result, BW) when is_map(BW) ->
    Result#{blockwise => BW};
maybe_attach_pending_blockwise_result(Result, _BW) ->
    Result.

add_outs(Outs, Result) ->
    lists:foldl(
        fun emqx_coap_medium:out/2,
        Result,
        Outs
    ).

is_confirmable_observe_notification(#coap_message{type = con, method = {ok, _}} = Msg) ->
    emqx_coap_message:get_option(observe, Msg, undefined) =/= undefined;
is_confirmable_observe_notification(_) ->
    false.

log_observe_notification_queue_full(#message{topic = Topic, payload = Payload}) ->
    ?SLOG_THROTTLE(
        warning,
        #{
            msg => dropped_msg_due_to_mqueue_is_full,
            queue => coap_observe_notification,
            payload => Payload
        },
        #{topic => Topic}
    ).

process_subscribe(
    Sub,
    Msg,
    Result,
    #session{observe_manager = OM} = Session
) ->
    case Sub of
        undefined ->
            Result;
        #{
            topic := Topic
        } = SubData ->
            Context = emqx_coap_blockwise:resource_context(Msg),
            {Result1, Session1} = maybe_replace_observation(
                Topic, SubData, Context, Result, Session
            ),
            {SeqId, OM2} = emqx_coap_observe_res:insert(
                SubData#{resource_context => Context}, OM
            ),
            Replay = emqx_coap_message:piggyback({ok, content}, Msg),
            %% RFC 7641 Section 4.4: Observe option carries 24-bit sequence.
            Replay2 = Replay#coap_message{
                options = #{observe => emqx_coap_observe_res:observe_value(SeqId)}
            },
            Result1#{
                reply => Replay2,
                session => Session1#session{observe_manager = OM2}
            };
        Topic ->
            Token = observe_token(Topic, OM),
            OM2 = emqx_coap_observe_res:remove(Topic, OM),
            Replay = emqx_coap_message:piggyback({ok, nocontent}, Msg),
            {Result1, Session1} = discard_observation(Topic, Token, Result, Session),
            Result1#{
                reply => Replay,
                session => Session1#session{observe_manager = OM2}
            }
    end.

observe_matches(_Topic, _Msg, undefined) ->
    true;
observe_matches(Topic, #coap_message{token = Token} = Msg, #session{observe_manager = OM}) ->
    case maps:get(Topic, OM, undefined) of
        #{token := Token} = Res ->
            Context = maps:get(resource_context, Res, undefined),
            Context =:= undefined orelse Context =:= emqx_coap_blockwise:resource_context(Msg);
        undefined ->
            true;
        _ ->
            false
    end.

maybe_replace_observation(
    Topic, #{token := Token}, Context, Result, #session{observe_manager = OM} = Session
) ->
    case maps:get(Topic, OM, undefined) of
        undefined ->
            {Result, Session};
        #{token := Token, resource_context := Context} ->
            {Result, Session};
        #{token := OldToken} ->
            discard_observation(Topic, OldToken, Result, Session)
    end.

discard_observation(_Topic, undefined, Result, Session) ->
    {Result, Session};
discard_observation(Topic, Token, Result, #session{transport_manager = TM} = Session) ->
    {Released, TM1} = emqx_coap_tm:discard_observe_notifications(Token, TM),
    Session1 = purge_pending_observe_notifications(Topic, Token, Session),
    Session2 = release_observe_inflight(Released, Session1#session{transport_manager = TM1}),
    Tokens = maps:get(observe_cleared_tokens, Result, []),
    {Result#{observe_cleared_tokens => [Token | Tokens]}, Session2}.

observe_token(Topic, OM) ->
    case maps:get(Topic, OM, undefined) of
        #{token := Token} ->
            Token;
        _ ->
            undefined
    end.

purge_pending_observe_notifications(
    Topic,
    Token,
    #session{observe_pending = Queue0, observe_pending_len = Len0} = Session
) ->
    Pending0 = queue:to_list(Queue0),
    Pending = [
        Entry
     || Entry <- Pending0, not is_pending_observe_notification(Topic, Token, Entry)
    ],
    case length(Pending) of
        Len0 ->
            Session;
        Len ->
            Session#session{
                observe_pending = queue:from_list(Pending),
                observe_pending_len = Len
            }
    end.

is_pending_observe_notification(Topic, Token, Pending) ->
    pending_token(Pending) =:= Token andalso
        case pending_observed_topic(Pending) of
            Topic ->
                true;
            undefined ->
                pending_message_topic(Pending) =:= Topic;
            _ ->
                false
        end.

pending_token(Pending) ->
    case pending_msg(Pending) of
        #coap_message{token = Token} ->
            Token;
        _ ->
            undefined
    end.

pending_message_topic(Pending) ->
    case pending_mqtt(Pending) of
        #message{topic = Topic} ->
            Topic;
        _ ->
            undefined
    end.

mqtt_to_coap(MQTT, Token, SeqId) ->
    #message{payload = Payload} = MQTT,
    #coap_message{
        type = get_notify_type(MQTT),
        method = {ok, content},
        token = Token,
        payload = Payload,
        %% RFC 7641 Section 4.4: Observe option carries 24-bit sequence.
        options = #{observe => emqx_coap_observe_res:observe_value(SeqId)}
    }.

get_notify_type(#message{qos = Qos}) ->
    case emqx_conf:get([gateway, coap, notify_type], qos) of
        qos ->
            case Qos of
                ?QOS_0 ->
                    non;
                _ ->
                    con
            end;
        Other ->
            Other
    end.

maybe_split_notify_block2(Msg, _PeerKey, undefined, _Ctx, _Session) ->
    {Msg, undefined};
maybe_split_notify_block2(Msg, PeerKey, BW0, Ctx, #session{observe_manager = OM}) ->
    ResourceContext =
        case observe_notification_needs_block2(Msg, BW0) of
            true -> emqx_coap_observe_res:resource_context(Msg#coap_message.token, OM);
            false -> undefined
        end,
    map_notify_block2_prepare_result(
        emqx_coap_blockwise:server_prepare_out_notification(ResourceContext, Msg, PeerKey, BW0),
        Msg,
        PeerKey,
        Ctx
    ).

map_notify_block2_prepare_result({single, Msg1, BW1}, _Msg, _PeerKey, _Ctx) ->
    {Msg1, BW1};
map_notify_block2_prepare_result({chunked, Msg1, BW1}, _Msg, _PeerKey, _Ctx) ->
    {Msg1, BW1};
map_notify_block2_prepare_result({busy, _Reason, BW1}, _Msg, _PeerKey, _Ctx) ->
    {busy, BW1};
map_notify_block2_prepare_result({too_large, BW1}, _Msg, PeerKey, Ctx) ->
    ?SLOG(warning, #{msg => "coap_notify_block2_too_large", peer_key => PeerKey}),
    metrics_inc('delivery.dropped', Ctx),
    metrics_inc('blockwise.tx_block2.failed', Ctx),
    {too_large, BW1};
map_notify_block2_prepare_result({error, _ErrorReply, BW1}, _Msg, PeerKey, Ctx) ->
    ?SLOG(warning, #{
        msg => "coap_notify_block2_prepare_failed",
        peer_key => PeerKey
    }),
    metrics_inc('delivery.dropped', Ctx),
    metrics_inc('blockwise.tx_block2.failed', Ctx),
    {too_large, BW1}.

maybe_inc_notify_block2_started(Msg, Ctx) when is_map(Ctx) ->
    case emqx_coap_message:get_option(block2, Msg, undefined) of
        {0, true, _} -> metrics_inc('blockwise.tx_block2.started', Ctx);
        _ -> ok
    end;
maybe_inc_notify_block2_started(_Msg, _Ctx) ->
    ok.
