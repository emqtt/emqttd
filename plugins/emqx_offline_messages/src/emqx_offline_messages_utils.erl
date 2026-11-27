%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_offline_messages_utils).

-include_lib("emqx/include/logger.hrl").

-export([
    fix_ssl_config/1,
    make_resource_opts/1,
    check_config/2,
    deliver_messages/2,
    induce_subscriptions/1,
    mark_restored_subscriptions/1,
    consume_restored_subscription/1,
    need_persist_message/2,
    topic_filters/1,
    resource_health_status/2
]).

-define(RESTORED_SUBSCRIPTIONS, {?MODULE, restored_subscriptions}).

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-doc "Drop empty TLS file settings and disable TLS when it is not configured.".
-spec fix_ssl_config(map()) -> map().
fix_ssl_config(#{<<"ssl">> := SslConfig0} = RawConfig) ->
    SslConfig = maps:filter(
        fun
            (_K, <<>>) ->
                false;
            (_K, _V) ->
                true
        end,
        SslConfig0
    ),
    RawConfig#{<<"ssl">> => SslConfig};
fix_ssl_config(RawConfig) ->
    RawConfig#{<<"ssl">> => #{<<"enable">> => false}}.

-doc "Build the resource options of the Redis connector from the raw configuration.".
-spec make_resource_opts(map()) -> map().
make_resource_opts(RawConfig) ->
    #{
        start_after_created => true,
        batch_size => maps:get(<<"batch_size">>, RawConfig, 1),
        batch_time => maps:get(<<"batch_time">>, RawConfig, 100),
        %% NOTE
        %% There seems to be no point in supporting async query mode
        %% (althought it is supported in v4).
        %%
        %% If we use async, then we save messages with a delay, but a client
        %% acks messages immediately. On ack, an offline message is removed but there is
        %% nothing to remove yet.
        %% After some time, the message will be persisted in the database, and the client
        %% will receive it once more on reconnect.
        query_mode => sync,
        owner_id => <<"omp">>
    }.

-doc "Check a raw configuration against a schema module. Fail on an invalid configuration.".
-spec check_config(module(), map()) -> map().
check_config(Schema, ConfigRaw) ->
    case
        emqx_hocon:check(
            Schema,
            #{<<"config">> => ConfigRaw},
            #{atom_key => true}
        )
    of
        {ok, #{config := Config}} ->
            Config;
        {error, Reason} ->
            error({invalid_config, Reason})
    end.

-doc "Send stored messages to the calling channel for delivery on `Topic`.".
-spec deliver_messages(emqx_types:topic(), [emqx_types:message()]) -> ok.
deliver_messages(Topic, Messages) ->
    lists:foreach(
        fun(Message) ->
            erlang:send(self(), {deliver, Topic, Message})
        end,
        Messages
    ).

-doc "Ask the calling channel to subscribe to the restored topics.".
-spec induce_subscriptions([{emqx_types:topic(), emqx_types:subopts()}]) -> ok.
induce_subscriptions([]) ->
    ok;
induce_subscriptions(Subscriptions) ->
    erlang:send(self(), {subscribe, Subscriptions}),
    ok.

-doc "Remember restored topics so that their subscribe hook replays stored messages.".
-spec mark_restored_subscriptions([{emqx_types:topic(), emqx_types:subopts()}]) -> ok.
mark_restored_subscriptions(Subscriptions) ->
    Topics = maps:from_list([{Topic, true} || {Topic, _SubOpts} <- Subscriptions]),
    case map_size(Topics) of
        0 ->
            ok;
        _ ->
            Existing = erlang:get(?RESTORED_SUBSCRIPTIONS),
            erlang:put(?RESTORED_SUBSCRIPTIONS, maps:merge(to_map(Existing), Topics)),
            ok
    end.

-doc "Forget a restored topic and tell whether it was restored.".
-spec consume_restored_subscription(emqx_types:topic()) -> boolean().
consume_restored_subscription(Topic) ->
    Restored = to_map(erlang:get(?RESTORED_SUBSCRIPTIONS)),
    case maps:take(Topic, Restored) of
        {true, Restored1} ->
            store_restored_subscriptions(Restored1),
            true;
        error ->
            false
    end.

-doc "Return the configured topic filters as word lists.".
-spec topic_filters(map()) -> [emqx_types:words()].
topic_filters(ConfigRaw) ->
    TopicFiltersRaw = maps:get(<<"topics">>, ConfigRaw, []),
    [emqx_topic:words(TopicFilterRaw) || TopicFilterRaw <- TopicFiltersRaw].

-doc "Tell whether a QoS 1/2 message matches one of the topic filters.".
-spec need_persist_message(emqx_types:message(), [emqx_types:words()]) -> boolean().
need_persist_message(Message, TopicFilters) ->
    ?SLOG(debug, #{
        msg => offline_messages_utils_need_persist_message,
        message => emqx_message:to_map(Message),
        topic_filters => TopicFilters,
        topic => emqx_message:topic(Message)
    }),
    is_message_qos_nonzero(Message) andalso is_message_topic_matched(Message, TopicFilters).

-doc "Return `ok` when the resource is connected, or an error text for the health check.".
-spec resource_health_status(binary(), binary()) -> ok | {error, binary()}.
resource_health_status(Name, ResourceId) ->
    case emqx_resource:health_check(ResourceId) of
        {ok, connected} ->
            ok;
        {ok, OtherStatus} ->
            {error,
                iolist_to_binary(
                    io_lib:format("Resource ~s is not connected, status: ~p", [Name, OtherStatus])
                )};
        {error, Reason} ->
            {error,
                iolist_to_binary(
                    io_lib:format("Resource ~s health check failed: ~p", [Name, Reason])
                )}
    end.

%%------------------------------------------------------------------------------
%% Private
%%------------------------------------------------------------------------------

to_map(Map) when is_map(Map) ->
    Map;
to_map(_Other) ->
    #{}.

store_restored_subscriptions(Restored) when map_size(Restored) =:= 0 ->
    erlang:erase(?RESTORED_SUBSCRIPTIONS),
    ok;
store_restored_subscriptions(Restored) ->
    erlang:put(?RESTORED_SUBSCRIPTIONS, Restored),
    ok.

is_message_qos_nonzero(Message) ->
    emqx_message:qos(Message) =/= 0.

is_message_topic_matched(Message, TopicFilters) ->
    Topic = emqx_message:topic(Message),
    lists:any(fun(Filter) -> emqx_topic:match(Topic, Filter) end, TopicFilters).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

fix_ssl_config_removes_empty_files_test() ->
    Config0 = #{
        <<"ssl">> => #{
            <<"enable">> => true,
            <<"cacertfile">> => <<>>,
            <<"certfile">> => <<"/tmp/client.crt">>
        }
    },
    ?assertEqual(
        #{
            <<"ssl">> => #{
                <<"enable">> => true,
                <<"certfile">> => <<"/tmp/client.crt">>
            }
        },
        fix_ssl_config(Config0)
    ),
    ?assertEqual(
        #{<<"ssl">> => #{<<"enable">> => false}},
        fix_ssl_config(#{})
    ).

make_resource_opts_uses_sync_mode_test() ->
    Opts = make_resource_opts(#{
        <<"batch_size">> => 10,
        <<"batch_time">> => 250
    }),
    ?assertMatch(
        #{
            start_after_created := true,
            batch_size := 10,
            batch_time := 250,
            query_mode := sync,
            owner_id := <<"omp">>
        },
        Opts
    ).

need_persist_message_requires_qos_and_topic_match_test() ->
    Filters = topic_filters(#{<<"topics">> => [<<"devices/+/events">>]}),
    Matching = emqx_message:make(<<"client-a">>, 1, <<"devices/d1/events">>, <<"payload">>),
    Qos0 = emqx_message:make(<<"client-a">>, 0, <<"devices/d1/events">>, <<"payload">>),
    OtherTopic = emqx_message:make(<<"client-a">>, 1, <<"devices/d1/state">>, <<"payload">>),
    ?assert(need_persist_message(Matching, Filters)),
    ?assertNot(need_persist_message(Qos0, Filters)),
    ?assertNot(need_persist_message(OtherTopic, Filters)).

resource_health_status_formats_results_test() ->
    ok = meck:new(emqx_resource, [non_strict]),
    try
        ok = meck:expect(emqx_resource, health_check, fun
            (<<"redis">>) -> {ok, connected};
            (<<"mysql">>) -> {ok, disconnected};
            (<<"broken">>) -> {error, timeout}
        end),
        ?assertEqual(ok, resource_health_status(<<"Redis">>, <<"redis">>)),
        ?assertMatch(
            {error, <<"Resource MySQL is not connected", _/binary>>},
            resource_health_status(<<"MySQL">>, <<"mysql">>)
        ),
        ?assertMatch(
            {error, <<"Resource Backend health check failed", _/binary>>},
            resource_health_status(<<"Backend">>, <<"broken">>)
        )
    after
        meck:unload(emqx_resource)
    end.

-endif.
