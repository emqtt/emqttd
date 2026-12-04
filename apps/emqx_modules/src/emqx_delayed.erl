%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_delayed).

-behaviour(gen_server).
-behaviour(emqx_config_handler).

-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/types.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx/include/emqx_access_control.hrl").

-export([
    create_tables/0,
    start_link/0,
    on_message_ingress/2,
    on_message_publish/1
]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

%% API
-export([
    load/0,
    unload/0,
    load_or_unload/1,
    get_conf/1,
    update_config/1,
    delayed_count/0,
    list/1,
    get_delayed_message/1,
    get_delayed_message/2,
    delete_delayed_message/1,
    delete_delayed_message/2,
    delete_delayed_messages_by_topic_name/1,
    clear_all/0,
    %% rpc target
    clear_all_local/0,
    cluster_list/1
]).

%% exports for internal rpc
-export([
    do_delete_delayed_messages_by_topic_name/1
]).

%% exports for query
-export([
    qs2ms/2,
    format_delayed/1,
    format_delayed/2
]).

-export([
    post_config_update/5
]).

%% exported for `emqx_telemetry'
-export([get_basic_usage_info/0]).

-record(delayed_message, {key, delayed, msg}).
-type delayed_message() :: #delayed_message{}.
-type with_id_return() :: ok | {error, not_found}.
-type with_id_return(T) :: {ok, T} | {error, not_found}.

-export_type([with_id_return/0, with_id_return/1]).

-type state() :: #{
    publish_timer := option(reference()),
    publish_at := non_neg_integer(),
    stats_timer := option(reference()),
    stats_fun := option(fun((pos_integer()) -> ok))
}.

%% sync ms with record change
-define(QUERY_MS(Id), [{{delayed_message, {'_', Id}, '_', '_'}, [], ['$_']}]).
-define(DELETE_MS(Id), [{{delayed_message, {'$1', Id}, '_', '_'}, [], ['$1']}]).
-define(DELETE_BY_TOPIC_MS(Topic), [
    {
        {delayed_message, '$1', '_', {message, '_', '_', '_', '_', '_', Topic, '_', '_', '_'}},
        [],
        ['$1']
    }
]).

-define(TAB, ?MODULE).
-define(SERVER, ?MODULE).
%% 42949670s (about 497 days) is 10x the maximum interval for Erlang timer.
%% If the number is greater than this, it is considered to be a timestamp
%% at which the message is scheduled for publish, but the timestamp cannot
%% be 42949670 seconds earlier or later than the current system time.
-define(MAX_INTERVAL, 42949670).
-define(FORMAT_FUN, {?MODULE, format_delayed}).
-define(DELAYED_HEADER, delayed).
-define(DELAYED_HTTP_PUBLISH, '$delayed_http_publish').
-define(NOW, erlang:system_time(milli_seconds)).

-ifndef(TEST).
%% Force the timer to expire at least once a day.
%% So to allow the next message publish interval to be greater
%% than 4294967 (Erlang's timer interval limit).
-define(MIN_TIMER_INTERVAL, timer:seconds(86400)).
-else.
%% During test, expire every 2 seconds.
-define(MIN_TIMER_INTERVAL, timer:seconds(2)).
-endif.

%%------------------------------------------------------------------------------
%% Mnesia bootstrap
%%------------------------------------------------------------------------------

create_tables() ->
    ok = mria:create_table(?TAB, [
        {type, ordered_set},
        {storage, disc_copies},
        {local_content, true},
        {record_name, delayed_message},
        {attributes, record_info(fields, delayed_message)}
    ]),
    [?TAB].

%%------------------------------------------------------------------------------
%% Hooks
%%------------------------------------------------------------------------------
on_message_ingress(
    #{authz_ctx := AuthzContext},
    Msg = #message{topic = <<"$delayed/", Data/binary>>}
) ->
    case parse_delayed_topic(Data) of
        {ok, Delay, Topic} ->
            Delayed = #{
                delay => Delay,
                original_topic => Msg#message.topic,
                authz_context => emqx_authz_context:make_persist(AuthzContext)
            },
            NMsg = emqx_message:set_header(?DELAYED_HEADER, Delayed, Msg#message{topic = Topic}),
            {ok, NMsg};
        {error, Reason} ->
            {stop, {error, Reason}}
    end;
on_message_ingress(_Ctx, Msg) ->
    {ok, Msg}.

on_message_publish(
    Msg0 = #message{
        topic = <<"$delayed/", Data/binary>>,
        headers = #{?DELAYED_HTTP_PUBLISH := true}
    }
) ->
    Msg = emqx_message:remove_header(?DELAYED_HTTP_PUBLISH, Msg0),
    case parse_delayed_topic(Data) of
        {ok, Delay, Topic} ->
            Delayed = #{
                delay => Delay,
                original_topic => Msg#message.topic,
                trusted_http_publish => true
            },
            on_message_publish(
                emqx_message:set_header(?DELAYED_HEADER, Delayed, Msg#message{topic = Topic})
            );
        {error, invalid_topic_name} ->
            {stop,
                emqx_message:set_headers(
                    #{allow_publish => false, delayed_invalid_topic => true}, Msg
                )}
    end;
on_message_publish(
    Msg = #message{headers = #{?DELAYED_HEADER := _, allow_publish := false}}
) ->
    reject_delayed_publish(Msg);
on_message_publish(
    Msg = #message{
        id = Id,
        headers = #{?DELAYED_HEADER := #{delay := Delay}},
        timestamp = Ts
    }
) ->
    case is_blocked_retained_clear(Msg) of
        true ->
            reject_delayed_publish(Msg);
        false ->
            Result =
                case delayed_publish_at(Delay, Ts) of
                    {ok, PubAt, Delayed} ->
                        case
                            store(#delayed_message{key = {PubAt, Id}, delayed = Delayed, msg = Msg})
                        of
                            ok ->
                                delayed_publish_accepted;
                            {error, Error} ->
                                ?SLOG(error, #{msg => "store_delayed_message_fail", error => Error}),
                                delayed_publish_rejected
                        end;
                    error ->
                        ?SLOG(error, #{msg => "invalid_delayed_message_metadata"}),
                        delayed_publish_rejected
                end,
            {stop, emqx_message:set_headers(#{allow_publish => false, Result => true}, Msg)}
    end;
on_message_publish(Msg = #message{headers = #{?DELAYED_HEADER := _Invalid}}) ->
    ?SLOG(error, #{msg => "invalid_delayed_message_metadata"}),
    {stop,
        emqx_message:set_headers(
            #{allow_publish => false, delayed_publish_rejected => true}, Msg
        )};
on_message_publish(Msg) ->
    {ok, Msg}.

is_blocked_retained_clear(#message{flags = #{retain := true}, payload = <<>>}) ->
    emqx:get_config([retainer, enable], false) andalso
        emqx:get_config([retainer, stop_publish_clear_msg], false);
is_blocked_retained_clear(_) ->
    false.

reject_delayed_publish(Msg = #message{topic = Topic, from = From, headers = Headers}) ->
    OriginalTopic =
        case maps:get(?DELAYED_HEADER, Headers, undefined) of
            Delayed when is_map(Delayed) -> maps:get(original_topic, Delayed, Topic);
            _ -> Topic
        end,
    ?SLOG(info, #{
        msg => "delayed_publish_rejected",
        reason =>
            "A publish hook blocked this message before the broker could queue it for delayed delivery.",
        topic => OriginalTopic,
        from => From
    }),
    {stop,
        emqx_message:set_headers(
            #{allow_publish => false, delayed_publish_rejected => true}, Msg
        )}.

parse_delayed_topic(Data) ->
    case binary:split(Data, <<"/">>) of
        [DelayBin, Topic] when Topic =/= <<>> ->
            case parse_delay(DelayBin) of
                {ok, Delay} -> {ok, Delay, Topic};
                error -> {error, invalid_topic_name}
            end;
        _ ->
            {error, invalid_topic_name}
    end.

parse_delay(DelayBin) ->
    try binary_to_integer(DelayBin) of
        Interval when Interval >= 0, Interval < ?MAX_INTERVAL ->
            {ok, {interval, Interval}};
        Timestamp when Timestamp >= ?MAX_INTERVAL ->
            Now = erlang:system_time(second),
            case abs(Timestamp - Now) =< ?MAX_INTERVAL of
                true -> {ok, {absolute, Timestamp}};
                false -> error
            end;
        _ ->
            error
    catch
        error:badarg -> error
    end.

delayed_publish_at({interval, Interval}, Timestamp) when
    is_integer(Interval), Interval >= 0, Interval < ?MAX_INTERVAL
->
    {ok, Interval * 1000 + Timestamp, Interval};
delayed_publish_at({absolute, PublishAt}, Timestamp) when is_integer(PublishAt) ->
    {ok, PublishAt * 1000, PublishAt - erlang:round(Timestamp / 1000)};
delayed_publish_at(_Invalid, _Timestamp) ->
    error.

%%------------------------------------------------------------------------------
%% Start delayed publish server
%%------------------------------------------------------------------------------

-spec start_link() -> emqx_types:startlink_ret().
start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

-spec store(delayed_message()) -> ok | {error, atom()}.
store(DelayedMsg) ->
    gen_server:call(?SERVER, {store, DelayedMsg}, infinity).

get_conf(Key) ->
    emqx_conf:get([delayed, Key]).

load() ->
    load_or_unload(true).

unload() ->
    load_or_unload(false).

load_or_unload(Bool) ->
    gen_server:call(?SERVER, {do_load_or_unload, Bool}).

-spec delayed_count() -> non_neg_integer().
delayed_count() -> mnesia:table_info(?TAB, size).

list(Params) ->
    emqx_mgmt_api:paginate(?TAB, Params, ?FORMAT_FUN).

cluster_list(Params) ->
    emqx_mgmt_api:cluster_query(
        ?TAB,
        Params,
        [],
        fun ?MODULE:qs2ms/2,
        fun ?MODULE:format_delayed/2
    ).

-spec qs2ms(atom(), {list(), list()}) -> emqx_mgmt_api:match_spec_and_filter().
qs2ms(_Table, {_Qs, _Fuzzy}) ->
    #{
        match_spec => [{'$1', [], ['$1']}],
        fuzzy_fun => undefined
    }.

format_delayed(Delayed) ->
    format_delayed(node(), Delayed).

format_delayed(WhichNode, Delayed) ->
    format_delayed(WhichNode, Delayed, false).

format_delayed(
    WhichNode,
    #delayed_message{
        key = {ExpectTimeStamp, Id},
        delayed = Delayed,
        msg = #message{
            topic = Topic,
            from = From,
            headers = Headers,
            qos = Qos,
            timestamp = PublishTimeStamp,
            payload = Payload
        }
    },
    WithPayload
) ->
    PublishTime = emqx_utils_calendar:epoch_to_rfc3339(PublishTimeStamp),
    ExpectTime = emqx_utils_calendar:epoch_to_rfc3339(ExpectTimeStamp),
    RemainingTime = ExpectTimeStamp - ?NOW,
    Result = #{
        msgid => emqx_guid:to_hexstr(Id),
        node => WhichNode,
        publish_at => PublishTime,
        delayed_interval => Delayed,
        delayed_remaining => RemainingTime div 1000,
        expected_at => ExpectTime,
        topic => Topic,
        qos => Qos,
        from_clientid => From,
        from_username => maps:get(username, Headers, undefined)
    },
    case WithPayload of
        true ->
            Result#{payload => Payload};
        _ ->
            Result
    end.

-spec get_delayed_message(binary()) -> with_id_return(map()).
get_delayed_message(Id) ->
    case ets:select(?TAB, ?QUERY_MS(Id)) of
        [] ->
            {error, not_found};
        Rows ->
            Message = hd(Rows),
            {ok, format_delayed(node(), Message, true)}
    end.

get_delayed_message(Node, Id) when Node =:= node() ->
    get_delayed_message(Id);
get_delayed_message(Node, Id) ->
    emqx_delayed_proto_v3:get_delayed_message(Node, Id).

-spec delete_delayed_message(binary()) -> with_id_return().
delete_delayed_message(Id) ->
    case ets:select(?TAB, ?DELETE_MS(Id)) of
        [] ->
            {error, not_found};
        Rows ->
            Timestamp = hd(Rows),
            mria:dirty_delete(?TAB, {Timestamp, Id})
    end.

delete_delayed_message(Node, Id) when Node =:= node() ->
    delete_delayed_message(Id);
delete_delayed_message(Node, Id) ->
    emqx_delayed_proto_v3:delete_delayed_message(Node, Id).

-spec delete_delayed_messages_by_topic_name(binary()) -> with_id_return().
delete_delayed_messages_by_topic_name(TopicName) when is_binary(TopicName) ->
    Nodes = emqx:running_nodes(),
    Result = emqx_delayed_proto_v3:delete_delayed_messages_by_topic_name(Nodes, TopicName),
    case
        lists:any(
            fun
                ({ok, ok}) -> true;
                (_) -> false
            end,
            Result
        )
    of
        true ->
            ok;
        false ->
            Errors = lists:filter(
                fun
                    ({ok, {error, not_found}}) -> false;
                    (_) -> true
                end,
                Result
            ),
            case Errors of
                [] ->
                    {error, not_found};
                [Exception | _] ->
                    {error, Exception}
            end
    end.

-spec do_delete_delayed_messages_by_topic_name(binary()) -> with_id_return().
do_delete_delayed_messages_by_topic_name(TopicName) when is_binary(TopicName) ->
    case ets:select(?TAB, ?DELETE_BY_TOPIC_MS(TopicName)) of
        [] ->
            {error, not_found};
        Rows ->
            lists:foreach(fun(Key) -> mria:dirty_delete(?TAB, Key) end, Rows)
    end.

-spec clear_all() -> ok.
clear_all() ->
    Nodes = emqx:running_nodes(),
    _ = emqx_delayed_proto_v3:clear_all(Nodes),
    ok.

%% rpc target
-spec clear_all_local() -> ok.
clear_all_local() ->
    _ = mria:clear_table(?TAB),
    ok.

update_config(Config) ->
    emqx_conf:update([delayed], Config, #{rawconf_with_defaults => true, override_to => cluster}).

post_config_update(_KeyPath, _ConfigReq, NewConf, _OldConf, _AppEnvs) ->
    Enable = maps:get(enable, NewConf, undefined),
    load_or_unload(Enable).

%%------------------------------------------------------------------------------
%% gen_server callback
%%------------------------------------------------------------------------------

init([]) ->
    ok = mria:wait_for_tables([?TAB]),
    erlang:process_flag(trap_exit, true),
    emqx_conf:add_handler([delayed], ?MODULE),
    State =
        ensure_stats_event(
            ensure_publish_timer(#{
                publish_timer => undefined,
                publish_at => 0,
                stats_timer => undefined,
                stats_fun => undefined
            })
        ),
    {ok, do_load_or_unload(emqx:get_config([delayed, enable]), State)}.

handle_call({store, DelayedMsg = #delayed_message{key = Key}}, _From, State) ->
    Size = mnesia:table_info(?TAB, size),
    case get_conf(max_delayed_messages) of
        0 ->
            ok = mria:dirty_write(?TAB, DelayedMsg),
            emqx_metrics:inc_global('messages.delayed'),
            {reply, ok, ensure_publish_timer(Key, State)};
        Max when Size >= Max ->
            {reply, {error, max_delayed_messages_full}, State};
        Max when Size < Max ->
            ok = mria:dirty_write(?TAB, DelayedMsg),
            emqx_metrics:inc_global('messages.delayed'),
            {reply, ok, ensure_publish_timer(Key, State)}
    end;
handle_call({do_load_or_unload, Bool}, _From, State0) ->
    State = do_load_or_unload(Bool, State0),
    {reply, ok, State};
handle_call(Req, _From, State) ->
    ?tp(error, emqx_delayed_unexpected_call, #{call => Req}),
    {reply, ignored, State}.

handle_cast(Msg, State) ->
    ?tp(error, emqx_delayed_unexpected_cast, #{cast => Msg}),
    {noreply, State}.

%% Do Publish...
handle_info({timeout, TRef, do_publish}, State = #{publish_timer := TRef}) ->
    DeletedKeys = do_publish(mnesia:dirty_first(?TAB), ?NOW),
    lists:foreach(fun(Key) -> mria:dirty_delete(?TAB, Key) end, DeletedKeys),
    {noreply, ensure_publish_timer(State#{publish_timer := undefined, publish_at := 0})};
handle_info(stats, State = #{stats_fun := StatsFun}) ->
    StatsTimer = erlang:send_after(timer:seconds(1), self(), stats),
    StatsFun(delayed_count()),
    {noreply, State#{stats_timer := StatsTimer}, hibernate};
handle_info(Info, State) ->
    ?tp(error, emqx_delayed_unexpected_info, #{info => Info}),
    {noreply, State}.

terminate(_Reason, #{stats_timer := StatsTimer} = State) ->
    emqx_conf:remove_handler([delayed]),
    emqx_utils:cancel_timer(StatsTimer),
    do_load_or_unload(false, State).

code_change(_Vsn, State, _Extra) ->
    {ok, State}.

%%------------------------------------------------------------------------------
%% Telemetry
%%------------------------------------------------------------------------------

-spec get_basic_usage_info() -> #{delayed_message_count => non_neg_integer()}.
get_basic_usage_info() ->
    DelayedCount =
        case ets:info(?TAB, size) of
            undefined -> 0;
            Num -> Num
        end,
    #{delayed_message_count => DelayedCount}.

%%------------------------------------------------------------------------------
%% Internal functions
%%------------------------------------------------------------------------------

%% Ensure the stats
-spec ensure_stats_event(state()) -> state().
ensure_stats_event(State) ->
    StatsFun = emqx_stats:statsfun('delayed.count', 'delayed.max'),
    StatsTimer = erlang:send_after(timer:seconds(1), self(), stats),
    State#{stats_fun := StatsFun, stats_timer := StatsTimer}.

%% Ensure publish timer
-spec ensure_publish_timer(state()) -> state().
ensure_publish_timer(State) ->
    ensure_publish_timer(mnesia:dirty_first(?TAB), State).

ensure_publish_timer('$end_of_table', State) ->
    State#{publish_timer := undefined, publish_at := 0};
ensure_publish_timer({Ts, _Id}, State = #{publish_timer := undefined}) ->
    ensure_publish_timer(Ts, ?NOW, State);
ensure_publish_timer({Ts, _Id}, State = #{publish_timer := TRef, publish_at := PubAt}) when
    Ts < PubAt
->
    ok = emqx_utils:cancel_timer(TRef),
    ensure_publish_timer(Ts, ?NOW, State);
ensure_publish_timer(_Key, State) ->
    State.

ensure_publish_timer(Ts, Now, State) ->
    Interval = min(?MIN_TIMER_INTERVAL, max(1, Ts - Now)),
    TRef = emqx_utils:start_timer(Interval, do_publish),
    State#{publish_timer := TRef, publish_at := Now + Interval}.

do_publish(Key, Now) ->
    do_publish(Key, Now, []).

%% Do publish
do_publish('$end_of_table', _Now, Acc) ->
    Acc;
do_publish({Ts, _Id}, Now, Acc) when Ts > Now ->
    Acc;
do_publish(Key = {Ts, _Id}, Now, Acc) when Ts =< Now ->
    case mnesia:dirty_read(?TAB, Key) of
        [] ->
            ok;
        [#delayed_message{msg = Msg}] ->
            emqx_pool:async_submit(fun publish_delayed_message/1, [Msg#message{timestamp = Now}])
    end,
    do_publish(mnesia:dirty_next(?TAB, Key), Now, [Key | Acc]).

%% HTTP API publishes have already passed API authentication and scope checks;
%% they have no MQTT client whose authorization or ban status can be rechecked.
publish_delayed_message(
    Msg = #message{headers = #{?DELAYED_HEADER := #{trusted_http_publish := true}}}
) ->
    emqx:publish(remove_delayed_header(Msg));
publish_delayed_message(Msg = #message{from = ClientId, topic = Topic, qos = Qos}) ->
    case emqx_security_profile:policy(delayed_publish_reauthorization) of
        false ->
            publish_delayed_message_legacy(Msg, ClientId, Topic);
        true ->
            publish_delayed_message_hardened(Msg, ClientId, Topic, Qos)
    end.

publish_delayed_message_legacy(Msg, ClientId, Topic) ->
    case emqx_banned:check_clientid(ClientId) of
        false -> emqx:publish(remove_delayed_header(Msg));
        true -> ignore_delayed_message_publish("client is banned", ClientId, Topic)
    end.

publish_delayed_message_hardened(Msg, ClientId, Topic, Qos) ->
    case emqx_message:get_header(?DELAYED_HEADER, Msg, undefined) of
        #{authz_context := AuthzContext} ->
            Mountpoint = maps:get(mountpoint, AuthzContext, undefined),
            AuthzTopic = emqx_mountpoint:unmount(Mountpoint, Topic),
            maybe_publish_hardened(AuthzContext, AuthzTopic, Msg, ClientId, Topic, Qos);
        _ ->
            ignore_delayed_message_publish("authorization context missing", ClientId, Topic)
    end.

maybe_publish_hardened(AuthzContext, AuthzTopic, Msg, ClientId, Topic, Qos) ->
    case emqx_banned:check(AuthzContext) of
        true ->
            ignore_delayed_message_publish("client is banned", ClientId, Topic);
        false ->
            maybe_publish_authorized(AuthzContext, AuthzTopic, Msg, ClientId, Topic, Qos)
    end.
maybe_publish_authorized(AuthzContext, AuthzTopic, Msg, ClientId, Topic, Qos) ->
    Retain = emqx_message:get_flag(retain, Msg),
    Action = ?AUTHZ_PUBLISH(Qos, Retain),
    case emqx_access_control:authorize(AuthzContext, Action, AuthzTopic, #{cache => false}) of
        allow ->
            case emqx_banned:check(AuthzContext) of
                false -> emqx:publish(remove_delayed_header(Msg));
                true -> ignore_delayed_message_publish("client is banned", ClientId, Topic)
            end;
        deny ->
            ignore_delayed_message_publish("authorization denied", ClientId, Topic)
    end.

-compile({inline, [ignore_delayed_message_publish/3]}).
ignore_delayed_message_publish(Reason, ClientId, Topic) ->
    ?tp(warning, ignore_delayed_message_publish, #{
        reason => Reason,
        clientid => ClientId,
        topic => Topic
    }),
    ok.

remove_delayed_header(Msg) ->
    emqx_message:remove_header(?DELAYED_HEADER, Msg).

do_load_or_unload(true, State) ->
    emqx_hooks:put(
        'message.ingress', {?MODULE, on_message_ingress, []}, ?HP_DELAY_PUB
    ),
    emqx_hooks:put('message.publish', {?MODULE, on_message_publish, []}, ?HP_DELAY_PUB),
    State;
do_load_or_unload(false, #{publish_timer := PubTimer} = State) ->
    emqx_hooks:del('message.ingress', {?MODULE, on_message_ingress}),
    emqx_hooks:del('message.publish', {?MODULE, on_message_publish}),
    emqx_utils:cancel_timer(PubTimer),
    ets:delete_all_objects(?TAB),
    State#{publish_timer := undefined, publish_at := 0};
do_load_or_unload(_, State) ->
    State.
