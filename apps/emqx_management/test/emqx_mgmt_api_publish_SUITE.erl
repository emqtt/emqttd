%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_mgmt_api_publish_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-define(TOPIC1, <<"api_topic1">>).
-define(TOPIC2, <<"api_topic2">>).

-define(OFFLINE_TOPIC, <<"offline_api_topic">>).

all() ->
    [
        {group, persistence_enabled},
        {group, persistence_disabled},
        {group, delayed}
    ].

groups() ->
    Delayed = [
        t_delayed_publish,
        t_transformed_delayed_publish,
        t_transformed_delayed_publish_hardened,
        t_delayed_hardened_delivery,
        t_transformed_mqtt_delayed_publish
    ],
    Tcs = emqx_common_test_helpers:all(?MODULE) -- Delayed,
    [
        {persistence_enabled, Tcs},
        {persistence_disabled, Tcs},
        {delayed, Delayed}
    ].

init_per_group(delayed, Config) ->
    Apps = emqx_cth_suite:start(
        [
            emqx_conf,
            emqx_message_transformation,
            {emqx_modules, #{config => "delayed.max_delayed_messages = 2"}},
            {emqx_retainer, #{config => "retainer.stop_publish_clear_msg = true"}},
            emqx_management,
            emqx_mgmt_api_test_util:emqx_dashboard()
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config];
init_per_group(persistence_disabled, Config) ->
    Apps = emqx_cth_suite:start(
        [
            emqx,
            emqx_setopts,
            emqx_management,
            emqx_mgmt_api_test_util:emqx_dashboard()
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps} | Config];
init_per_group(persistence_enabled, Config) ->
    DurableSessionsOpts = #{
        <<"enable">> => true,
        <<"checkpoint_interval">> => <<"100ms">>
    },
    Opts = #{durable_sessions_opts => DurableSessionsOpts},
    ExtraApps = [emqx_setopts, emqx_management, emqx_mgmt_api_test_util:emqx_dashboard()],
    emqx_common_test_helpers:start_apps_ds(Config, ExtraApps, Opts).

end_per_group(persistence_enabled, Config) ->
    emqx_common_test_helpers:run_cleanups(Config);
end_per_group(_, Config) ->
    ok = emqx_cth_suite:stop(?config(apps, Config)).

init_per_testcase(Case, Config) ->
    ?MODULE:Case({init, Config}).

end_per_testcase(Case, Config) ->
    ?MODULE:Case({'end', Config}).

t_publish_api({init, Config}) ->
    {ok, Client} = emqtt:start_link(
        #{
            username => <<"api_username">>,
            clientid => <<"api_clientid">>,
            proto_ver => v5
        }
    ),
    {ok, _} = emqtt:connect(Client),
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(Client, ?TOPIC1, ?QOS_1),
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(Client, ?TOPIC2, ?QOS_1),
    [{client, Client} | Config];
t_publish_api({'end', Config}) ->
    Client = ?config(client, Config),
    emqtt:stop(Client),
    ok;
t_publish_api(_) ->
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    UserProperties = #{<<"foo">> => <<"bar">>},
    Properties =
        #{
            <<"payload_format_indicator">> => 0,
            <<"message_expiry_interval">> => 1000,
            <<"response_topic">> => ?TOPIC2,
            <<"correlation_data">> => <<"some_correlation_id">>,
            <<"user_properties">> => UserProperties,
            <<"content_type">> => <<"application/json">>
        },
    Body = #{topic => ?TOPIC1, payload => Payload, properties => Properties},
    {ok, Response} = emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body),
    ResponseMap = decode_json(Response),
    ?assertEqual([<<"id">>], lists:sort(maps:keys(ResponseMap))),
    {ok, Message} = receive_assert(?TOPIC1, 0, Payload),
    RecvProperties = maps:get(properties, Message),
    UserPropertiesList = maps:to_list(UserProperties),
    #{
        'Payload-Format-Indicator' := 0,
        'Message-Expiry-Interval' := RecvMessageExpiry,
        'Correlation-Data' := <<"some_correlation_id">>,
        'User-Property' := UserPropertiesList,
        'Content-Type' := <<"application/json">>
    } = RecvProperties,
    ?assert(RecvMessageExpiry =< 1000),
    %% note: without props this time
    Body2 = #{topic => ?TOPIC2, payload => Payload},
    {ok, Response2} = emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body2),
    ResponseMap2 = decode_json(Response2),
    ?assertEqual([<<"id">>], lists:sort(maps:keys(ResponseMap2))),
    ?assertEqual(ok, element(1, receive_assert(?TOPIC2, 0, Payload))).

t_publish_api_keepalive_single({init, Config}) ->
    Config;
t_publish_api_keepalive_single({'end', _Config}) ->
    ok;
t_publish_api_keepalive_single(_) ->
    Path = emqx_mgmt_api_test_util:api_path(["publish"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Topic = <<"$SETOPTS/mqtt/keepalive">>,
    Body = #{topic => Topic, payload => <<"10">>},
    ?check_trace(
        begin
            {ok, Response} = emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body),
            ResponseMap = decode_json(Response),
            ?assertMatch(#{<<"message">> := <<"no_matching_subscribers">>}, ResponseMap),
            {ok, _} = ?block_until(
                #{?snk_kind := keepalive_update_single_forbidden},
                1000
            )
        end,
        []
    ).

t_message_persisted({init, Config}) ->
    ok = emqx_hooks:add('message.publish', {?MODULE, mark_message_persisted, [self()]}, ?HP_LOWEST),
    Config;
t_message_persisted({'end', _Config}) ->
    emqx_hooks:del('message.publish', {?MODULE, mark_message_persisted});
t_message_persisted(_) ->
    Path = emqx_mgmt_api_test_util:api_path(["publish"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = #{topic => <<"t_message_persisted">>, payload => <<"offline">>, qos => 1},
    {ok, {Status, _Headers, Response}} = emqx_mgmt_api_test_util:request_api(
        post, Path, "", Auth, Body, #{return_all => true}
    ),
    ?assertMatch({_, 200, _}, Status),
    receive
        {persisted_message_id, Id} ->
            ?assertEqual(#{<<"id">> => emqx_guid:to_hexstr(Id)}, decode_json(Response))
    after 1000 ->
        ct:fail(publish_hook_not_called)
    end.

mark_message_persisted(Message, TestPid) ->
    TestPid ! {persisted_message_id, emqx_message:id(Message)},
    {ok, emqx_message:set_header(message_persisted, true, Message)}.

t_publish_no_subscriber({init, Config}) ->
    Config;
t_publish_no_subscriber({'end', _Config}) ->
    ok;
t_publish_no_subscriber(_) ->
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = #{topic => ?TOPIC1, payload => Payload},
    {ok, Response} = emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body),
    ResponseMap = decode_json(Response),
    ?assertEqual([<<"message">>, <<"reason_code">>], lists:sort(maps:keys(ResponseMap))),
    ?assertMatch(#{<<"reason_code">> := ?RC_NO_MATCHING_SUBSCRIBERS}, ResponseMap),
    ok.

t_publish_bad_topic({init, Config}) ->
    Config;
t_publish_bad_topic({'end', _Config}) ->
    ok;
t_publish_bad_topic(_) ->
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = #{topic => <<"not/a+/valid/topic">>, payload => Payload},
    ?assertMatch(
        {error, {_, 400, _}}, emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body)
    ).

t_publish_bad_base64({init, Config}) ->
    Config;
t_publish_bad_base64({'end', _Config}) ->
    ok;
t_publish_bad_base64(_) ->
    %% not a valid base64
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = #{
        topic => <<"not/a+/valid/topic">>, payload => Payload, payload_encoding => <<"base64">>
    },
    ?assertMatch(
        {error, {_, 400, _}}, emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body)
    ).

t_publish_too_large({init, Config}) ->
    MaxPacketSize = 100,
    meck:new(emqx_config, [no_link, passthrough, no_history]),
    meck:expect(emqx_config, get, fun
        ([mqtt, max_packet_size]) ->
            MaxPacketSize;
        (Other) ->
            meck:passthrough(Other)
    end),
    [{max_packet_size, MaxPacketSize} | Config];
t_publish_too_large({'end', _Config}) ->
    meck:unload(emqx_config),
    ok;
t_publish_too_large(Config) ->
    MaxPacketSize = proplists:get_value(max_packet_size, Config),
    Payload = lists:duplicate(MaxPacketSize, $0),
    Path = emqx_mgmt_api_test_util:api_path(["publish"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = #{topic => <<"random/topic">>, payload => Payload},
    {error, {Summary, _Headers, ResponseBody}} =
        emqx_mgmt_api_test_util:request_api(
            post,
            Path,
            "",
            Auth,
            Body,
            #{return_all => true}
        ),
    ?assertMatch({_, 400, _}, Summary),
    ?assertMatch(
        #{
            <<"reason_code">> := ?RC_QUOTA_EXCEEDED,
            <<"message">> := <<"packet_too_large">>
        },
        decode_json(ResponseBody)
    ),
    ok.

t_publish_bad_topic_bulk({init, Config}) ->
    Config;
t_publish_bad_topic_bulk({'end', _Config}) ->
    ok;
t_publish_bad_topic_bulk(_Config) ->
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish", "bulk"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = [
        #{topic => <<"not/a+/valid/topic">>, payload => Payload},
        #{topic => <<"good/topic">>, payload => Payload}
    ],
    ?assertMatch(
        {error, {_, 400, _}}, emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body)
    ).

t_publish_bulk_api({init, Config}) ->
    {ok, Client} = emqtt:start_link(#{
        username => <<"api_username">>, clientid => <<"api_clientid">>
    }),
    {ok, _} = emqtt:connect(Client),
    {ok, _, [0]} = emqtt:subscribe(Client, ?TOPIC1),
    {ok, _, [0]} = emqtt:subscribe(Client, ?TOPIC2),
    [{client, Client} | Config];
t_publish_bulk_api({'end', Config}) ->
    Client = ?config(client, Config),
    emqtt:stop(Client),
    ok;
t_publish_bulk_api(_) ->
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish", "bulk"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = [
        #{
            topic => ?TOPIC1,
            payload => Payload,
            payload_encoding => plain
        },
        #{
            topic => ?TOPIC2,
            payload => base64:encode(Payload),
            payload_encoding => base64
        }
    ],
    {ok, Response} = emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body),
    ResponseList = decode_json(Response),
    ?assertEqual(2, erlang:length(ResponseList)),
    lists:foreach(
        fun(ResponseMap) ->
            ?assertMatch(
                [<<"id">>], lists:sort(maps:keys(ResponseMap))
            )
        end,
        ResponseList
    ),
    ?assertEqual(ok, element(1, receive_assert(?TOPIC1, 0, Payload))),
    ?assertEqual(ok, element(1, receive_assert(?TOPIC2, 0, Payload))).

t_publish_bulk_api_keepalive({init, Config}) ->
    Config;
t_publish_bulk_api_keepalive({'end', _Config}) ->
    ok;
t_publish_bulk_api_keepalive(_) ->
    ClientId1 = <<"api_keepalive_bulk_1">>,
    ClientId2 = <<"api_keepalive_bulk_2">>,
    {ok, C1} = emqtt:start_link([{keepalive, 5}, {clientid, binary_to_list(ClientId1)}]),
    {ok, C2} = emqtt:start_link([{keepalive, 5}, {clientid, binary_to_list(ClientId2)}]),
    {ok, _} = emqtt:connect(C1),
    {ok, _} = emqtt:connect(C2),
    Path = emqx_mgmt_api_test_util:api_path(["publish", "bulk"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = [
        #{
            topic => <<"$SETOPTS/mqtt/keepalive">>,
            payload => <<"7">>
        },
        #{
            topic => <<"$SETOPTS/mqtt/keepalive">>,
            payload => <<"9">>
        }
    ],
    {ok, Response} = emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body),
    ResponseList = decode_json(Response),
    ?assertEqual(2, erlang:length(ResponseList)),
    lists:foreach(
        fun(ResponseMap) ->
            ?assertMatch(#{<<"message">> := <<"no_matching_subscribers">>}, ResponseMap)
        end,
        ResponseList
    ),
    ?assertMatch(#{conninfo := #{keepalive := 5}}, wait_for_keepalive(ClientId1, 5, 2000)),
    ?assertMatch(#{conninfo := #{keepalive := 5}}, wait_for_keepalive(ClientId2, 5, 2000)),
    ok = emqtt:stop(C1),
    ok = emqtt:stop(C2).

t_publish_no_subscriber_bulk({init, Config}) ->
    Config;
t_publish_no_subscriber_bulk({'end', _Config}) ->
    ok;
t_publish_no_subscriber_bulk(_) ->
    {ok, Client} = emqtt:start_link(#{
        username => <<"api_username">>, clientid => <<"api_clientid">>
    }),
    {ok, _} = emqtt:connect(Client),
    {ok, _, [0]} = emqtt:subscribe(Client, ?TOPIC1),
    {ok, _, [0]} = emqtt:subscribe(Client, ?TOPIC2),
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish", "bulk"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = [
        #{topic => ?TOPIC1, payload => Payload},
        #{topic => ?TOPIC2, payload => Payload},
        #{topic => <<"no/subscrbier/topic">>, payload => Payload}
    ],
    {ok, Response} = emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body),
    ResponseList = decode_json(Response),
    ?assertMatch(
        [
            #{<<"id">> := _},
            #{<<"id">> := _},
            #{<<"message">> := <<"no_matching_subscribers">>}
        ],
        ResponseList
    ),
    ?assertEqual(ok, element(1, receive_assert(?TOPIC1, 0, Payload))),
    ?assertEqual(ok, element(1, receive_assert(?TOPIC2, 0, Payload))),
    emqtt:stop(Client).

t_publish_bulk_dispatch_one_message_invalid_topic({init, Config}) ->
    Config;
t_publish_bulk_dispatch_one_message_invalid_topic({'end', _Config}) ->
    ok;
t_publish_bulk_dispatch_one_message_invalid_topic(Config) when is_list(Config) ->
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish", "bulk"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = [
        #{topic => ?TOPIC1, payload => Payload},
        #{topic => ?TOPIC2, payload => Payload},
        #{topic => <<"bad/#/topic">>, payload => Payload}
    ],
    {error, {Summary, _Headers, ResponseBody}} =
        emqx_mgmt_api_test_util:request_api(
            post,
            Path,
            "",
            Auth,
            Body,
            #{return_all => true}
        ),
    ?assertMatch({_, 400, _}, Summary),
    ?assertMatch(
        #{<<"reason_code">> := ?RC_TOPIC_NAME_INVALID},
        decode_json(ResponseBody)
    ).

t_publish_bulk_dispatch_failure({init, Config}) ->
    meck:new(emqx, [no_link, passthrough, no_history]),
    meck:expect(emqx, is_running, fun() -> false end),
    {ok, Client} = emqtt:start_link(#{
        username => <<"api_username">>, clientid => <<"api_clientid">>
    }),
    {ok, _} = emqtt:connect(Client),
    {ok, _, [0]} = emqtt:subscribe(Client, ?TOPIC1),
    {ok, _, [0]} = emqtt:subscribe(Client, ?TOPIC2),
    [{client, Client} | Config];
t_publish_bulk_dispatch_failure({'end', Config}) ->
    meck:unload(emqx),
    Client = ?config(client, Config),
    emqtt:stop(Client),
    ok;
t_publish_bulk_dispatch_failure(Config) when is_list(Config) ->
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish", "bulk"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    Body = [
        #{topic => ?TOPIC1, payload => Payload},
        #{topic => ?TOPIC2, payload => Payload},
        #{topic => <<"no/subscrbier/topic">>, payload => Payload}
    ],
    {error, {Summary, _Headers, ResponseBody}} =
        emqx_mgmt_api_test_util:request_api(
            post,
            Path,
            "",
            Auth,
            Body,
            #{return_all => true}
        ),
    ?assertMatch({_, 503, _}, Summary),
    ?assertMatch(
        [
            #{<<"reason_code">> := ?RC_IMPLEMENTATION_SPECIFIC_ERROR},
            #{<<"reason_code">> := ?RC_IMPLEMENTATION_SPECIFIC_ERROR},
            #{<<"reason_code">> := ?RC_NO_MATCHING_SUBSCRIBERS}
        ],
        decode_json(ResponseBody)
    ).

t_publish_offline_api({init, Config}) ->
    {ok, Client} = emqtt:start_link(
        #{
            username => <<"api_username">>,
            clientid => <<"api_clientid">>,
            proto_ver => v5,
            clean_start => false,
            properties => #{'Session-Expiry-Interval' => 60}
        }
    ),
    {ok, _} = emqtt:connect(Client),
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(Client, ?OFFLINE_TOPIC, ?QOS_1),
    _ = emqtt:stop(Client),
    Config;
t_publish_offline_api({'end', _Config}) ->
    ok;
t_publish_offline_api(_) ->
    Payload = <<"hello">>,
    Path = emqx_mgmt_api_test_util:api_path(["publish"]),
    Auth = emqx_mgmt_api_test_util:auth_header_(),
    UserProperties = #{<<"foo">> => <<"bar">>},
    Properties =
        #{
            <<"payload_format_indicator">> => 0,
            <<"message_expiry_interval">> => 1000,
            <<"correlation_data">> => <<"some_correlation_id">>,
            <<"user_properties">> => UserProperties,
            <<"content_type">> => <<"application/json">>
        },
    Body = #{topic => ?OFFLINE_TOPIC, payload => Payload, properties => Properties},
    {ok, Response} = emqx_mgmt_api_test_util:request_api(post, Path, "", Auth, Body),
    ResponseMap = decode_json(Response),
    ?assertEqual([<<"id">>], lists:sort(maps:keys(ResponseMap))).

-doc "Single and bulk HTTP replies report which delayed messages the broker queued.".
t_delayed_publish({init, Config}) ->
    Config;
t_delayed_publish({'end', _Config}) ->
    Delayed = emqx_mgmt_api_test_util:api_path(["mqtt", "delayed"]),
    {200, _} = emqx_mgmt_api_test_util:simple_request(put, Delayed, #{enable => true}),
    ok = emqx_delayed:clear_all();
t_delayed_publish(Config) when is_list(Config) ->
    Publish = emqx_mgmt_api_test_util:api_path(["publish"]),
    Bulk = emqx_mgmt_api_test_util:api_path(["publish", "bulk"]),
    Request = #{topic => <<"$delayed/60/test">>, payload => <<"queued">>},
    Clear = Request#{retain => true, payload => <<>>},
    Error = delayed_rejection(),
    ?assertMatch(
        {400, #{<<"reason_code">> := ?RC_TOPIC_NAME_INVALID}},
        emqx_mgmt_api_test_util:simple_request(post, Publish, Request#{
            topic => <<"$delayed/no/test">>
        })
    ),
    ?assertEqual({406, Error}, emqx_mgmt_api_test_util:simple_request(post, Publish, Clear)),
    ?assertMatch(
        {200, #{<<"id">> := _}},
        emqx_mgmt_api_test_util:simple_request(post, Publish, Request)
    ),
    ?assertMatch(
        {406, [Error, #{<<"id">> := _}]},
        emqx_mgmt_api_test_util:simple_request(post, Bulk, [Clear, Request])
    ),
    ?assertEqual(2, emqx_delayed:delayed_count()),
    ?assertEqual({406, Error}, emqx_mgmt_api_test_util:simple_request(post, Publish, Request)),
    Delayed = emqx_mgmt_api_test_util:api_path(["mqtt", "delayed"]),
    {200, _} = emqx_mgmt_api_test_util:simple_request(put, Delayed, #{enable => false}),
    ?assertMatch(
        {202, #{<<"reason_code">> := ?RC_NO_MATCHING_SUBSCRIBERS}},
        emqx_mgmt_api_test_util:simple_request(post, Publish, Request)
    ).

-doc "A transformation to a delayed topic does not schedule a message in 6.3.".
t_transformed_delayed_publish({init, Config}) ->
    Config;
t_transformed_delayed_publish({'end', _Config}) ->
    {ok, _} = emqx_message_transformation:delete(<<"to_delayed">>),
    ok = emqx_delayed:clear_all();
t_transformed_delayed_publish(Config) when is_list(Config) ->
    Publish = emqx_mgmt_api_test_util:api_path(["publish"]),
    Transform = emqx_mgmt_api_test_util:api_path(["message_transformations"]),
    Input = <<"api/delayed/input">>,
    {201, _} = emqx_mgmt_api_test_util:simple_request(post, Transform, #{
        name => <<"to_delayed">>,
        topics => [Input],
        failure_action => drop,
        operations => [#{key => <<"topic">>, value => <<"'$delayed/60/api/delayed/target'">>}]
    }),
    ?assertMatch(
        {202, #{<<"reason_code">> := ?RC_NO_MATCHING_SUBSCRIBERS}},
        emqx_mgmt_api_test_util:simple_request(post, Publish, #{
            topic => Input, payload => <<"payload">>
        })
    ),
    ?assertEqual(0, emqx_delayed:delayed_count()).

t_transformed_delayed_publish_hardened({init, Config}) ->
    emqx_common_test_helpers:set_security_profile("hardened"),
    Config;
t_transformed_delayed_publish_hardened({'end', Config}) ->
    try
        t_transformed_delayed_publish({'end', Config})
    after
        emqx_common_test_helpers:clear_security_profile()
    end;
t_transformed_delayed_publish_hardened(Config) when is_list(Config) ->
    t_transformed_delayed_publish(Config).

t_delayed_hardened_delivery({init, Config}) ->
    Config;
t_delayed_hardened_delivery({'end', _Config}) ->
    emqx_common_test_helpers:clear_security_profile(),
    ok = emqx_hooks:del('client.authorize', {?MODULE, deny_publish_authorization}),
    ok = emqx_hooks:del('message.ingress', {?MODULE, reject_ingress}),
    ok = emqx_delayed:clear_all();
t_delayed_hardened_delivery(Config) when is_list(Config) ->
    Target = <<"http/delayed/hardened/target">>,
    {ok, Client} = emqtt:start_link(#{clientid => <<"hardened-http-subscriber">>}),
    try
        {ok, _} = emqtt:connect(Client),
        {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(Client, Target, 1),
        emqx_common_test_helpers:set_security_profile("hardened"),
        ok = emqx_hooks:put(
            'client.authorize', {?MODULE, deny_publish_authorization, []}, ?HP_HIGHEST
        ),
        ok = emqx_hooks:put('message.ingress', {?MODULE, reject_ingress, []}, ?HP_HIGHEST),
        Publish = emqx_mgmt_api_test_util:api_path(["publish"]),
        lists:foreach(
            fun(Topic) ->
                ?assertMatch(
                    {200, #{<<"id">> := _}},
                    emqx_mgmt_api_test_util:simple_request(post, Publish, #{
                        topic => Topic, payload => <<"payload">>, qos => 1
                    })
                ),
                receive
                    {publish, #{topic := Target, payload := <<"payload">>}} -> ok
                after 5000 ->
                    ct:fail(hardened_http_message_not_delivered)
                end
            end,
            [Target, <<"$delayed/0/", Target/binary>>]
        )
    after
        emqtt:stop(Client)
    end.

deny_publish_authorization(_Client, _Action, _Topic, _Result) ->
    {stop, #{result => deny, from => test}}.

reject_ingress(_Context, _Message) ->
    {stop, {error, ingress_should_not_run}}.

t_transformed_mqtt_delayed_publish({init, Config}) ->
    Config;
t_transformed_mqtt_delayed_publish({'end', _Config}) ->
    emqx_common_test_helpers:clear_security_profile(),
    {ok, _} = emqx_message_transformation:delete(<<"mqtt_to_delayed">>),
    ok = emqx_delayed:clear_all();
t_transformed_mqtt_delayed_publish(Config) when is_list(Config) ->
    Input = <<"mqtt/delayed/input">>,
    Transform = emqx_mgmt_api_test_util:api_path(["message_transformations"]),
    {201, _} = emqx_mgmt_api_test_util:simple_request(post, Transform, #{
        name => <<"mqtt_to_delayed">>,
        topics => [Input],
        failure_action => drop,
        operations => [#{key => <<"topic">>, value => <<"'$delayed/60/mqtt/delayed/target'">>}]
    }),
    emqx_common_test_helpers:set_security_profile("legacy"),
    {ok, Client} = emqtt:start_link(#{clientid => <<"transformed-delay-client">>}),
    try
        {ok, _} = emqtt:connect(Client),
        {ok, _} = emqtt:publish(Client, Input, <<"payload">>, 1),
        ?assertEqual(0, emqx_delayed:delayed_count()),
        emqx_common_test_helpers:set_security_profile("hardened"),
        {ok, _} = emqtt:publish(Client, Input, <<"payload">>, 1),
        ?assertEqual(0, emqx_delayed:delayed_count())
    after
        emqtt:stop(Client)
    end.

delayed_rejection() ->
    #{
        <<"reason_code">> => ?RC_IMPLEMENTATION_SPECIFIC_ERROR,
        <<"message">> => <<"delayed_publish_rejected">>
    }.

receive_assert(Topic, Qos, Payload) ->
    receive
        {publish, Message} ->
            ReceiveTopic = maps:get(topic, Message),
            ReceiveQos = maps:get(qos, Message),
            ReceivePayload = maps:get(payload, Message),
            ?assertEqual(Topic, ReceiveTopic),
            ?assertEqual(Qos, ReceiveQos),
            ?assertEqual(Payload, ReceivePayload),
            {ok, Message}
    after 5000 ->
        {error, timeout}
    end.

decode_json(In) ->
    emqx_utils_json:decode(In).

wait_for_keepalive(ClientId, Expected, TimeoutMs) ->
    Info = emqx_cm:get_chan_info(ClientId),
    case Info of
        #{conninfo := #{keepalive := Expected}} ->
            Info;
        _ when TimeoutMs > 0 ->
            ct:sleep(50),
            wait_for_keepalive(ClientId, Expected, TimeoutMs - 50);
        _ ->
            Info
    end.
