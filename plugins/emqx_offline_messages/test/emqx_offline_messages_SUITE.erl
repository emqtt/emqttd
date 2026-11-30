%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_offline_messages_SUITE).
-compile(export_all).
-compile(nowarn_export_all).
-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include("emqx_offline_messages.hrl").
-include("emqx_omp.hrl").

all() ->
    [{group, postgresql}, {group, mysql}, {group, mariadb}, {group, redis}, {group, redis_cluster}].

groups() ->
    Cases = emqx_common_test_helpers:all(?MODULE),
    %% Redis has no row locks and no topic leases.
    SQLOnly = [
        t_append_serialization, t_ack_after_commit, t_async_ack_before_commit, t_topic_lease
    ],
    %% Commands without keys, such as SCRIPT FLUSH, need a single Redis server.
    RedisSingleOnly = [t_redis_script_cache],
    [{Id, [], Cases -- RedisSingleOnly} || Id <- [postgresql, mysql, mariadb]] ++
        [{redis, [], Cases -- SQLOnly}, {redis_cluster, [], Cases -- (SQLOnly ++ RedisSingleOnly)}].

init_per_group(Id, Config) ->
    init_sql_group(Id, Config).

end_per_group(_Id, Config) ->
    emqx_cth_suite:stop(?config(apps, Config)).

init_sql_group(Id, Config) ->
    [{sql_fixture, Id} | start_broker(Config)].

init_per_testcase(Case, Config) ->
    init_sql_case(Case, ?config(sql_fixture, Config), Config).

init_sql_case(Case, Id, Config) ->
    Suffix = integer_to_binary(erlang:system_time(microsecond)),
    Namespace = <<(atom_to_binary(Case))/binary, "-", Suffix/binary>>,
    Raw = raw(Id, Namespace),
    Parsed = parse(Id, Raw),
    #{backend := Backend} = Parsed,
    ok = Backend:install(Parsed),
    Conn = connect(Parsed),
    ok = emqx_omp:start(Parsed),
    ok = snabbkaffe:start_trace(),
    [
        {namespace, Namespace},
        {raw, Raw},
        {parsed, Parsed},
        {backend, Backend},
        {db, Conn}
        | Config
    ].

end_per_testcase(_Case, Config) ->
    end_sql_case(Config).

end_sql_case(Config) ->
    emqx_common_test_helpers:call_janitor(),
    meck:unload(),
    snabbkaffe:stop(),
    ok = emqx_omp:stop(mysql),
    ok = emqx_omp:stop(postgresql),
    ok = emqx_omp:stop(redis),
    Backend = ?config(backend, Config),
    Backend:close(?config(db, Config)).

backend_id(Config) ->
    #{backend_id := Id} = ?config(parsed, Config),
    Id.

other_backend(Config) ->
    case backend_id(Config) of
        postgresql -> mysql;
        mysql -> postgresql;
        redis -> postgresql
    end.

config_module(Config) ->
    case backend_id(Config) of
        postgresql -> emqx_omp_pg_config;
        mysql -> emqx_omp_mysql_config;
        redis -> emqx_omp_redis_config
    end.

bad_endpoint(Config, Raw) ->
    case backend_id(Config) of
        postgresql -> Raw#{<<"port">> => 1};
        mysql -> Raw#{<<"port">> => 1};
        redis -> Raw#{<<"servers">> => <<"redis:1">>, <<"redis_type">> => <<"single">>}
    end.

-doc "Open a test connection that does not depend on the backend runtime.".
connect(#{backend := Backend} = Parsed) ->
    case Backend:connect(Parsed) of
        {ok, Conn} -> Conn;
        {ok, Conn, #{supervisees := _}} -> Conn
    end.

-doc "Return a topic key of the Redis backend, built the same way as the backend builds it.".
redis_key(Config, Topic, Suffix) ->
    Namespace = ?config(namespace, Config),
    %% A namespace has 64 slabs in Redis Cluster and one slab otherwise.
    Slab =
        case ?config(db, Config) of
            {cluster, _} -> erlang:crc32([Namespace, 0, Topic]) rem 64;
            _ -> 0
        end,
    Tag = [emqx_base62:encode(Namespace), $., integer_to_binary(Slab)],
    iolist_to_binary([<<"omp:{">>, Tag, <<"}:">>, Suffix, $:, Topic]).

-doc "Return all topics of a namespace, following the cursor of `topics/4` to the end.".
all_topics(Config, Namespace) ->
    all_topics(Config, Namespace, undefined, []).

all_topics(Config, Namespace, Cursor, Acc) ->
    Backend = ?config(backend, Config),
    {ok, {Topics, Next}} = Backend:topics(?config(db, Config), Namespace, Cursor, 100),
    case Next of
        done -> lists:append(lists:reverse([Topics | Acc]));
        _ -> all_topics(Config, Namespace, Next, [Topics | Acc])
    end.

redis(Config, Command) ->
    {ok, Result} = emqx_omp_redis_backend:query(?config(db, Config), Command),
    Result.

messages(Config, Topic) ->
    case ?config(backend, Config) of
        emqx_omp_redis_backend -> redis_messages(Config, Topic);
        _ -> sql_messages(Config, Topic)
    end.

redis_messages(Config, Topic) ->
    Entries = redis(Config, [<<"XRANGE">>, redis_key(Config, Topic, <<"log">>), <<"-">>, <<"+">>]),
    [
        {binary_to_integer(hd(binary:split(Id, <<"-">>))), Payload}
     || [Id, Fields] <- Entries,
        {<<"pay">>, Payload} <- pairs(Fields)
    ].

sql_messages(Config, Topic) ->
    SQL = """
    SELECT m.msg_offset, m.payload FROM mqtt_omp_message m JOIN mqtt_omp_topic t USING (topic_id)
    WHERE t.namespace = $1 AND t.topic = $2 ORDER BY m.msg_offset
    """,
    sql(Config, ?config(db, Config), SQL, [?config(namespace, Config), Topic]).

stored(Config, Topic) -> messages(Config, Topic).

offsets(Config, Topic) ->
    [Offset || {Offset, _} <- messages(Config, Topic)].

cursor(Config, ClientId, Topic) ->
    Backend = ?config(backend, Config),
    Result = Backend:subscription_cursor(
        ?config(db, Config), ?config(namespace, Config), ClientId, Topic
    ),
    case Result of
        {ok, #{cursor := Cursor}} -> Cursor;
        {ok, not_found} -> undefined
    end.

-doc "Delete the subscriptions of clients `a` and `b` to `Topic`.".
delete_subscriptions(Config, Topic) ->
    Backend = ?config(backend, Config),
    lists:foreach(
        fun(ClientId) ->
            {ok, _} = Backend:unsubscribe(
                ?config(db, Config), ?config(namespace, Config), ClientId, Topic
            )
        end,
        [<<"a">>, <<"b">>]
    ).

-doc "Delete one stored message, leaving a gap in the offsets.".
delete_message(Config, Topic, Offset) ->
    case ?config(backend, Config) of
        emqx_omp_redis_backend ->
            Id = <<(integer_to_binary(Offset))/binary, "-0">>,
            Key = redis_key(Config, Topic, <<"log">>),
            <<"1">> = redis(Config, [<<"XDEL">>, Key, Id]),
            ok;
        _ ->
            delete_sql_message(Config, Topic, Offset)
    end.

delete_sql_message(Config, Topic, Offset) ->
    SQL = """
    DELETE FROM mqtt_omp_message WHERE msg_offset = $1 AND topic_id IN (
      SELECT topic_id FROM mqtt_omp_topic WHERE namespace = $2 AND topic = $3
    )
    """,
    sql(Config, ?config(db, Config), SQL, [Offset, ?config(namespace, Config), Topic]),
    ok.

pairs([Key, Value | Rest]) -> [{Key, Value} | pairs(Rest)];
pairs([]) -> [].

-doc "Return how often Redis ran EVAL and EVALSHA since the last CONFIG RESETSTAT.".
script_calls(Config) ->
    Info = redis(Config, [<<"INFO">>, <<"commandstats">>]),
    maps:from_list([
        {Command, Calls}
     || Command <- [eval, evalsha],
        Calls <- [command_calls(Info, Command)]
    ]).

command_calls(Info, Command) ->
    Pattern = <<"cmdstat_", (atom_to_binary(Command))/binary, ":calls=([0-9]+)">>,
    case re:run(Info, Pattern, [{capture, all_but_first, binary}]) of
        {match, [Calls]} -> binary_to_integer(Calls);
        nomatch -> 0
    end.

sql(Config, Conn, PostgreSQL, Params) ->
    Backend = ?config(backend, Config),
    SQL =
        case Backend of
            emqx_omp_pg_backend ->
                PostgreSQL;
            emqx_omp_mysql_backend ->
                %% The test SQL uses parameters in ascending order with no repeats.
                Renamed = binary:replace(
                    iolist_to_binary(PostgreSQL), <<"mqtt_omp_">>, <<"mqtt_omp_">>, [global]
                ),
                re:replace(Renamed, "\\$[1-9][0-9]*", "?", [global, {return, binary}])
        end,
    {ok, Result} = Backend:query(Conn, SQL, Params),
    Result.

start_broker(Config) ->
    Port = emqx_common_test_helpers:select_free_port(tcp),
    Apps = emqx_cth_suite:start(
        [
            {emqx_conf, #{
                config => #{
                    authorization => #{no_match => allow},
                    listeners => #{
                        tcp => #{default => #{bind => Port}},
                        ssl => #{default => #{bind => 0}},
                        ws => #{default => #{bind => 0}},
                        wss => #{default => #{bind => 0}}
                    }
                }
            }},
            {emqx, #{config => false}},
            emqx_extsub,
            emqx_offline_messages
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{apps, Apps}, {port, Port} | Config].

-doc "Check page boundaries, binary fields, rollback and monotonic subscriber progress on both backends.".
t_storage_contract(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    #{namespace := Namespace} = ?config(parsed, Config),
    Topic = <<"contract/storage">>,
    {ok, #{subscription_id := SubA, topic_id := Id, cursor := 0}} = Backend:subscribe(
        Conn, Namespace, <<"a">>, Topic, #{qos => 1}, earliest
    ),
    ?assertMatch(
        {ok, [{0, null, null, null, null, null, null, null, null, null}]},
        Backend:page(Conn, {Namespace, Topic, Id}, 0, 2)
    ),
    Props = #{
        'Correlation-Data' => <<0, 255>>,
        'User-Property' => [{<<"k">>, <<"1">>}, {<<"k">>, <<"2">>}]
    },
    Msg0 = emqx_message:set_header(
        properties, Props, emqx_message:make(<<"p">>, 2, Topic, <<0, 255>>)
    ),
    Msg = Msg0#message{flags = #{retain => true}},
    Encoded = emqx_omp_store:encode(Msg),
    ?assertException(error, _, Backend:append(Conn, Namespace, Topic, [Encoded#{qos := 3}])),
    {ok, {Id, 1}} = Backend:append(Conn, Namespace, Topic, [Encoded, Encoded, Encoded]),
    {ok, Rows0} = Backend:page(Conn, {Namespace, Topic, Id}, 0, 2),
    ?assertEqual([1, 2], [?PAGE_ROW_OFFSET(Row) || Row <- Rows0]),
    ?assertEqual([3, 3], [?PAGE_ROW_TIP(Row) || Row <- Rows0]),
    {ok, Decoded} = emqx_omp_store:decode(Topic, {{mysql, Namespace}, Id}, hd(Rows0)),
    ?assertEqual(<<0, 255>>, Decoded#message.payload),
    ?assertEqual(#{retain => true}, Decoded#message.flags),
    ?assertEqual(Props, emqx_message:get_header(properties, Decoded)),
    {ok, [Row1]} = Backend:page(Conn, {Namespace, Topic, Id}, 2, 2),
    ?assertEqual(3, ?PAGE_ROW_OFFSET(Row1)),
    {ok, #{cursor := 3}} = Backend:subscribe(Conn, Namespace, <<"b">>, Topic, #{qos => 1}, latest),
    {ok, _} = Backend:checkpoint(Conn, {Namespace, Topic, Id}, SubA, 2),
    {ok, _} = Backend:checkpoint(Conn, {Namespace, Topic, Id}, SubA, 1),
    {ok, #{cursor := 2}} = Backend:subscribe(Conn, Namespace, <<"a">>, Topic, #{qos => 1}, latest),
    ?assertEqual({ok, 3}, Backend:consumed_cutoff(Conn, {Namespace, Topic, Id}, 4)),
    {ok, [{Topic, _}]} = Backend:restore(Conn, Namespace, <<"a">>),
    {ok, 1} = Backend:unsubscribe(Conn, Namespace, <<"a">>, Topic),
    ?assertEqual({ok, []}, Backend:restore(Conn, Namespace, <<"a">>)),
    %% Topics and namespaces use byte-exact identity, including case and trailing spaces.
    {ok, {OtherId, 1}} = Backend:append(Conn, Namespace, <<"contract/Storage ">>, [Encoded]),
    ?assertNotEqual(Id, OtherId),
    {ok, {OtherNamespaceId, 1}} = Backend:append(Conn, <<Namespace/binary, " ">>, Topic, [Encoded]),
    ?assertNotEqual(Id, OtherNamespaceId).

-doc "Keep topics, namespaces and client IDs apart when they contain braces, colons, dots or UTF-8.".
t_special_names(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    Topic = <<"contract/{tag}:x.y/\303\244"/utf8>>,
    ClientId = <<"c{1}:2.3">>,
    Msg = emqx_omp_store:encode(emqx_message:make(<<"p">>, 1, Topic, <<"data">>)),
    {ok, #{topic_id := Id}} = Backend:subscribe(
        Conn, Namespace, ClientId, Topic, #{qos => 1}, earliest
    ),
    {ok, {Id, 1}} = Backend:append(Conn, Namespace, Topic, [Msg]),
    ?assertMatch({ok, [{Topic, _}]}, Backend:restore(Conn, Namespace, ClientId)),
    {ok, [Row]} = Backend:page(Conn, {Namespace, Topic, Id}, 0, 10),
    ?assertEqual(<<"data">>, ?PAGE_ROW_PAYLOAD(Row)),
    %% Pairs whose namespace and topic join to the same bytes are different topics.
    {ok, {Id1, 1}} = Backend:append(Conn, <<Namespace/binary, "a">>, <<"contract/b">>, [Msg]),
    {ok, {Id2, 1}} = Backend:append(Conn, Namespace, <<"acontract/b">>, [Msg]),
    ?assertNotEqual(Id1, Id2).

-doc "Run Redis scripts by hash, and send a script again after Redis lost its script cache.".
t_redis_script_cache(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    Topic = <<"contract/scripts">>,
    Msg = emqx_omp_store:encode(emqx_message:make(<<"p">>, 1, Topic, <<"data">>)),
    {ok, {Id, 1}} = Backend:append(Conn, Namespace, Topic, [Msg]),
    %% After Redis loses its script cache, the next append sends the script again.
    <<"OK">> = redis(Config, [<<"SCRIPT">>, <<"FLUSH">>]),
    {ok, {Id, 2}} = Backend:append(Conn, Namespace, Topic, [Msg]),
    %% Then appends run the cached script by hash.
    <<"OK">> = redis(Config, [<<"CONFIG">>, <<"RESETSTAT">>]),
    {ok, {Id, 3}} = Backend:append(Conn, Namespace, Topic, [Msg]),
    ?assertEqual(#{eval => 0, evalsha => 1}, script_calls(Config)).

-doc "Ignore a late checkpoint of a removed subscription after the client subscribes again.".
t_stale_checkpoint(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    Topic = <<"contract/stale-checkpoint">>,
    {ok, {Id, 1}} = Backend:append(Conn, Namespace, Topic, encoded(Topic, [1, 2, 3])),
    %% Subscribe, unsubscribe and subscribe again from the start.
    {ok, #{subscription_id := Sub0}} = Backend:subscribe(
        Conn, Namespace, <<"a">>, Topic, #{qos => 1}, earliest
    ),
    {ok, 1} = Backend:unsubscribe(Conn, Namespace, <<"a">>, Topic),
    {ok, #{cursor := 0}} = Backend:subscribe(
        Conn, Namespace, <<"a">>, Topic, #{qos => 1}, earliest
    ),
    %% The checkpoint of the removed subscription arrives late and changes nothing.
    {ok, _} = Backend:checkpoint(Conn, {Namespace, Topic, Id}, Sub0, 3),
    ?assertEqual(0, cursor(Config, <<"a">>, Topic)).

-doc "Round-trip a maximum-length MQTT correlation value through encoded properties.".
t_large_properties(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    #{namespace := Namespace, backend_id := BackendId} = ?config(parsed, Config),
    Topic = <<"contract/large-properties">>,
    Props = #{'Correlation-Data' => binary:copy(<<0, 255, 1>>, 21845)},
    Msg = emqx_message:set_header(properties, Props, emqx_message:make(<<"p">>, 1, Topic, <<>>)),
    {ok, {Id, 1}} = Backend:append(Conn, Namespace, Topic, [emqx_omp_store:encode(Msg)]),
    {ok, [Row]} = Backend:page(Conn, {Namespace, Topic, Id}, 0, 1),
    {ok, Decoded} = emqx_omp_store:decode(Topic, {{BackendId, Namespace}, Id}, Row),
    ?assertEqual(Props, emqx_message:get_header(properties, Decoded)).

-doc "Store a 100-message batch in one append in order at consecutive offsets.".
t_batch_append(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    #{namespace := Namespace} = ?config(parsed, Config),
    Topic = <<"contract/batch">>,
    Payloads = [<<N:32, 0, 255>> || N <- lists:seq(1, 100)],
    Encoded = [
        emqx_omp_store:encode(emqx_message:make(<<"p">>, 1, Topic, Payload))
     || Payload <- Payloads
    ],
    {ok, {Id, 1}} = Backend:append(Conn, Namespace, Topic, Encoded),
    {ok, Rows} = Backend:page(Conn, {Namespace, Topic, Id}, 0, 200),
    ?assertEqual(lists:seq(1, 100), [?PAGE_ROW_OFFSET(Row) || Row <- Rows]),
    ?assertEqual(Payloads, [?PAGE_ROW_PAYLOAD(Row) || Row <- Rows]),
    ?assertEqual({ok, {Id, 101}}, Backend:append(Conn, Namespace, Topic, [hd(Encoded)])).

-doc "Deny MySQL-managed subscriptions for client IDs longer than 2048 bytes.".
t_long_client_id(Config) ->
    #{backend_id := BackendId} = ?config(parsed, Config),
    Topic = <<"contract/long-client-id">>,
    lists:foreach(
        fun(#{length := Length, expected := Expected}) ->
            ClientInfo = #{clientid => binary:copy(<<"c">>, Length), protocol => mqtt},
            ok = emqx_omp:on_session(ClientInfo, #{impl => emqx_session_mem}),
            Context = #{
                message_target => make_ref(), clientinfo => ClientInfo, subopts => #{qos => 1}
            },
            Authorize = emqx_omp:on_authorize(
                ClientInfo, #{action_type => subscribe, qos => 1}, Topic, #{result => allow}
            ),
            case maps:get(BackendId, Expected) of
                allow ->
                    ?assertEqual({ok, #{result => allow}}, Authorize);
                deny ->
                    ?assertMatch({stop, #{result := deny}}, Authorize),
                    ?assertEqual(
                        ignore,
                        emqx_omp_extsub:handle_subscribe(subscribe, Context, undefined, Topic)
                    )
            end
        end,
        [
            #{length => 2048, expected => #{mysql => allow, postgresql => allow, redis => allow}},
            #{length => 2049, expected => #{mysql => deny, postgresql => allow, redis => allow}}
        ]
    ).

-doc "Block a competing append until the topic lock is released and preserve consecutive offsets.".
t_append_serialization(Config) ->
    Backend = ?config(backend, Config),
    Conn0 = ?config(db, Config),
    Parsed = ?config(parsed, Config),
    #{namespace := Namespace, backend_id := Id} = Parsed,
    {ok, Conn1} = Backend:connect(Parsed),
    emqx_common_test_helpers:on_exit(fun() -> Backend:close(Conn1) end),
    Topic = <<"contract/locked">>,
    Encoded = emqx_omp_store:encode(emqx_message:make(<<"p">>, 1, Topic, <<"data">>)),
    {ok, {TopicId, 1}} = Backend:append(Conn0, Namespace, Topic, [Encoded]),
    {ok, _} = Backend:query(Conn0, "BEGIN", []),
    {Table, Parameter} =
        case Id of
            postgresql -> {"mqtt_omp_topic", "$1"};
            mysql -> {"mqtt_omp_topic", "?"}
        end,
    {ok, _} = Backend:query(
        Conn0,
        ["SELECT next_offset FROM ", Table, " WHERE topic_id = ", Parameter, " FOR UPDATE"],
        [TopicId]
    ),
    Parent = self(),
    spawn_link(fun() ->
        Parent ! {appended, Backend:append(Conn1, Namespace, Topic, [Encoded, Encoded])}
    end),
    ?assertNotReceive({appended, _}, 100),
    {ok, _} = Backend:query(Conn0, "ROLLBACK", []),
    ?assertReceive({appended, {ok, {TopicId, 2}}}, 5000),
    {ok, Rows} = Backend:page(Conn0, {Namespace, Topic, TopicId}, 0, 10),
    ?assertEqual([1, 2, 3], [?PAGE_ROW_OFFSET(Row) || Row <- Rows]).

-doc "Repeat provisioning without removing messages and check schema health.".
t_provision(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    #{namespace := Namespace} = Parsed = ?config(parsed, Config),
    Msg = emqx_omp_store:encode(
        emqx_message:make(<<"p">>, 1, <<"contract/schema">>, <<"retained">>)
    ),
    {ok, {Id, 1}} = Backend:append(Conn, Namespace, <<"contract/schema">>, [Msg]),
    ok = Backend:install(Parsed),
    ok = Backend:install(Parsed),
    Parent = self(),
    lists:foreach(
        fun(_) ->
            spawn_link(fun() ->
                ok = Backend:install(Parsed),
                Parent ! installed
            end)
        end,
        [1, 2]
    ),
    ?assertReceive(installed, 5000),
    ?assertReceive(installed, 5000),
    ?assertEqual(ok, Backend:health(Conn)),
    ?assertMatch(
        {ok, [{1, 1, _, _, _, _, <<"retained">>, _, _, _}]},
        Backend:page(Conn, {Namespace, <<"contract/schema">>, Id}, 0, 10)
    ).

-doc "Replay independently to two clients and resume a clean-start client after its checkpoint.".
t_mqtt_progress(Config) ->
    Topic = <<"contract/progress">>,
    Pub = client(Config, <<"contract-pub">>, []),
    {ok, _} = emqtt:publish(Pub, Topic, <<"one">>, 1),
    {ok, _} = emqtt:publish(Pub, Topic, <<"two">>, 2),
    Slow = client(Config, <<"contract-slow">>, [{auto_ack, false}]),
    {ok, _, [1]} = emqtt:subscribe(Slow, Topic, 1),
    ?assertEqual([<<"one">>, <<"two">>], payloads(receive_messages(2))),
    Fast0 = client(Config, <<"contract-fast">>, []),
    {ok, _, [1]} = emqtt:subscribe(Fast0, Topic, 1),
    ?assertEqual([<<"one">>, <<"two">>], payloads(receive_messages(2))),
    ?retry(20, 100, ?assertEqual(2, cursor(Config, <<"contract-fast">>, Topic))),
    ?assertEqual(0, cursor(Config, <<"contract-slow">>, Topic)),
    ok = emqtt:disconnect(Fast0),
    ?retry(20, 100, ?assertEqual([], emqx_cm_registry:lookup_all_channels(<<"contract-fast">>))),
    {ok, _} = emqtt:publish(Pub, Topic, <<"three">>, 1),
    [_] = receive_messages(1),
    Fast1 = client(Config, <<"contract-fast">>, [{clean_start, true}]),
    ?assertEqual([<<"three">>], payloads(receive_messages(1))),
    ok = emqtt:disconnect(Slow),
    ok = emqtt:disconnect(Fast1),
    ok = emqtt:disconnect(Pub).

-doc "Fail managed publishes and health checks when the backend pools are unavailable.".
t_failure(Config) ->
    #{backend_id := Id} = ?config(parsed, Config),
    ok = emqx_omp_sup:stop(Id),
    ?assertMatch({error, _}, emqx_omp:on_health_check(Id, ?config(raw, Config))),
    ?assertMatch(
        {error, blocked, _},
        emqx_broker:publish2(
            emqx_message:make(<<"p">>, 1, <<"contract/failure">>, <<"not-routed">>),
            #{hook_prohibition_as_error => true}
        )
    ).

-doc "Trim consumed and old prefixes without reusing offsets or crossing namespaces.".
t_retention(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    #{namespace := Namespace} = ?config(parsed, Config),
    Topic = <<"contract/retention">>,
    Msg = emqx_omp_store:encode(emqx_message:make(<<"p">>, 1, Topic, <<"data">>)),
    Now = erlang:system_time(millisecond),
    {ok, {Id, 1}} = Backend:append(Conn, Namespace, Topic, [
        Msg#{published_at := Now - 10000}, Msg, Msg
    ]),
    {ok, {OtherId, 1}} = Backend:append(Conn, <<Namespace/binary, "-other">>, Topic, [Msg]),
    Ref = {Namespace, Topic, Id},
    ?assertEqual({ok, 2}, Backend:age_cutoff(Conn, Ref, 4, Now - 5000)),
    {ok, #{subscription_id := Sub}} = Backend:subscribe(
        Conn, Namespace, <<"a">>, Topic, #{qos => 1}, earliest
    ),
    {ok, _} = Backend:checkpoint(Conn, Ref, Sub, 2),
    ?assertEqual({ok, 3}, Backend:consumed_cutoff(Conn, Ref, 4)),
    ?assertEqual({ok, 2}, Backend:trim(Conn, Ref, 3, 1)),
    {ok, [Row]} = Backend:page(Conn, Ref, 0, 10),
    ?assertEqual({3, 3}, {?PAGE_ROW_TIP(Row), ?PAGE_ROW_OFFSET(Row)}),
    {ok, [OtherRow]} = Backend:page(Conn, {<<Namespace/binary, "-other">>, Topic, OtherId}, 0, 10),
    ?assertEqual({1, 1}, {?PAGE_ROW_TIP(OtherRow), ?PAGE_ROW_OFFSET(OtherRow)}),
    ?assertEqual({ok, 1}, Backend:trim(Conn, Ref, 4, 1)),
    ?assertEqual({ok, {Id, 4}}, Backend:append(Conn, Namespace, Topic, [Msg])).

-doc "Delete only expired topic rows without messages and subscriptions, and renew leases on lookup.".
t_topic_lease(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    Msg = emqx_omp_store:encode(emqx_message:make(<<"p">>, 1, <<"offline/lease">>, <<"data">>)),
    %% Create an unused topic, a topic with a message, a subscribed topic and a leased topic.
    {ok, {Unused, 1}} = Backend:append(Conn, Namespace, <<"offline/unused">>, [Msg]),
    UnusedRef = {Namespace, <<"offline/unused">>, Unused},
    {ok, 1} = Backend:trim(Conn, UnusedRef, 2, 10),
    {ok, {WithMessage, 1}} = Backend:append(Conn, Namespace, <<"offline/message">>, [Msg]),
    {ok, #{topic_id := Subscribed}} = Backend:subscribe(
        Conn, Namespace, <<"c">>, <<"offline/subscribed">>, #{qos => 1}, earliest
    ),
    {ok, {Leased, 1}} = Backend:append(Conn, Namespace, <<"offline/leased">>, [Msg]),
    LeasedRef = {Namespace, <<"offline/leased">>, Leased},
    {ok, 1} = Backend:trim(Conn, LeasedRef, 2, 10),
    expire_topics(Config, [<<"offline/unused">>, <<"offline/message">>, <<"offline/subscribed">>]),
    Topics0 = all_topics(Config, Namespace),
    ?assertEqual(
        [{Unused, true}, {WithMessage, true}, {Subscribed, true}, {Leased, false}],
        [{Id, IsExpired} || {{_, _, Id}, _Next, IsExpired} <- Topics0]
    ),
    %% Delete only the expired topic without messages and subscriptions.
    ?assertEqual(
        [{ok, 1}, {ok, 0}, {ok, 0}, {ok, 0}],
        [Backend:drop_topic(Conn, Ref) || {Ref, _Next, _IsExpired} <- Topics0]
    ),
    %% A deleted topic used again gets a new topic ID and starts at offset 1.
    {ok, {Recreated, 1}} = Backend:append(Conn, Namespace, <<"offline/unused">>, [Msg]),
    ?assertNotEqual(Unused, Recreated),
    %% A subscribe and a publish renew an expired lease and keep the topic ID.
    {ok, #{topic_id := Subscribed}} = Backend:subscribe(
        Conn, Namespace, <<"c">>, <<"offline/subscribed">>, #{qos => 1}, earliest
    ),
    {ok, {WithMessage, 2}} = Backend:append(Conn, Namespace, <<"offline/message">>, [Msg]),
    Topics1 = all_topics(Config, Namespace),
    ?assertEqual(
        [{WithMessage, false}, {Subscribed, false}],
        [
            {Id, IsExpired}
         || {{_, _, Id}, _, IsExpired} <- Topics1, lists:member(Id, [WithMessage, Subscribed])
        ]
    ).

-doc "Check that the cleanup job deletes an unused topic row after its lease ends.".
t_topic_cleanup(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    Topic = <<"offline/cleanup">>,
    %% Leave a topic row without messages and subscriptions, and end its lease.
    {ok, _} = Backend:subscribe(Conn, Namespace, <<"c">>, Topic, #{qos => 1}, earliest),
    {ok, 1} = Backend:unsubscribe(Conn, Namespace, <<"c">>, Topic),
    expire_topics(Config, [Topic]),
    %% Run the cleanup job often and wait until it deletes the row.
    restart_with(Config, #{<<"retention">> => #{<<"interval">> => 100}}),
    ?retry(100, 50, ?assertEqual([], all_topics(Config, Namespace))).

-doc "End the topic leases by moving their deadlines to the past.".
expire_topics(Config, Topics) ->
    case ?config(backend, Config) of
        emqx_omp_redis_backend -> ok;
        _ -> expire_sql_topics(Config, Topics)
    end.

expire_sql_topics(Config, Topics) ->
    lists:foreach(
        fun(Topic) ->
            sql(
                Config,
                ?config(db, Config),
                "UPDATE mqtt_omp_topic SET deadline = 0 WHERE namespace = $1 AND topic = $2",
                [?config(namespace, Config), Topic]
            )
        end,
        Topics
    ).

-doc "Deliver live copies once per wildcard subscription with its QoS, and never from storage.".
t_wildcard_live(Config) ->
    Pub = client(Config, <<"wildcard-pub">>, []),
    %% A message published before the subscriptions is stored but not delivered to wildcards.
    {ok, _} = emqtt:publish(Pub, <<"contract/live/a">>, <<"before">>, 1),
    Monitor = client(Config, <<"wildcard-monitor">>, []),
    {ok, _, [0, 1, 1]} = emqtt:subscribe(Monitor, [
        {<<"contract/live/+">>, 0}, {<<"contract/live/#">>, 1}, {<<"contract/live/a">>, 1}
    ]),
    %% Only the exact subscription replays the stored message.
    ?assertEqual([{1, <<"before">>}], qos_payloads(receive_messages(1))),
    no_messages(),
    %% Each subscription delivers one copy with its own QoS, although the channel receives
    %% the live copy once for each of its three matching routes.
    {ok, _} = emqtt:publish(Pub, <<"contract/live/a">>, <<"live">>, 1),
    ?assertEqual(
        [{0, <<"live">>}, {1, <<"live">>}, {1, <<"live">>}], qos_payloads(receive_messages(3))
    ),
    no_messages(),
    %% A filter over managed and unmanaged topics receives both kinds of messages.
    All = client(Config, <<"wildcard-all">>, []),
    {ok, _, [1]} = emqtt:subscribe(All, <<"#">>, 1),
    {ok, _} = emqtt:publish(Pub, <<"contract/other">>, <<"managed">>, 1),
    {ok, _} = emqtt:publish(Pub, <<"unmanaged/topic">>, <<"unmanaged">>, 1),
    ?assertEqual([<<"managed">>, <<"unmanaged">>], lists:sort(payloads(receive_messages(2)))),
    no_messages(),
    ok = emqtt:disconnect(All),
    ok = emqtt:disconnect(Monitor),
    ok = emqtt:disconnect(Pub).

-doc "Restore a wildcard subscription after reconnect without delivering messages published offline.".
t_wildcard_restore(Config) ->
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    #{namespace := Namespace} = ?config(parsed, Config),
    ClientId = <<"wildcard-restore">>,
    Filter = <<"contract/restore/#">>,
    %% Store the wildcard subscription.
    Monitor0 = client(Config, ClientId, []),
    {ok, _, [1]} = emqtt:subscribe(Monitor0, Filter, 1),
    ?retry(50, 100, ?assertMatch({ok, [{Filter, _}]}, Backend:restore(Conn, Namespace, ClientId))),
    ok = emqtt:disconnect(Monitor0),
    ?retry(20, 100, ?assertEqual([], emqx_cm_registry:lookup_all_channels(ClientId))),
    %% A message published while the client is offline is not kept for the wildcard.
    Pub = client(Config, <<"wildcard-restore-pub">>, []),
    {ok, _} = emqtt:publish(Pub, <<"contract/restore/a">>, <<"offline">>, 1),
    %% A new in-memory session gets the stored subscription back and receives live messages.
    Monitor1 = client(Config, ClientId, [{clean_start, true}]),
    ?retry(50, 100, ?assert(is_subscribed(ClientId, Filter))),
    {ok, _} = emqtt:publish(Pub, <<"contract/restore/a">>, <<"online">>, 1),
    ?assertEqual([<<"online">>], payloads(receive_messages(1))),
    no_messages(),
    %% Unsubscribe removes the stored subscription.
    {ok, _, _} = emqtt:unsubscribe(Monitor1, Filter),
    ?retry(20, 100, ?assertEqual({ok, []}, Backend:restore(Conn, Namespace, ClientId))),
    ok = emqtt:disconnect(Monitor1),
    ok = emqtt:disconnect(Pub).

-doc "Queue an entire committed wildcard batch while the receive window allows one message.".
t_wildcard_batch(Config) ->
    Sub = client(Config, <<"wildcard-batch">>, [{properties, #{'Receive-Maximum' => 1}}]),
    Filter = <<"contract/batch/+">>,
    Topic = <<"contract/batch/a">>,
    {ok, _, [1]} = emqtt:subscribe(Sub, Filter, 1),
    #{namespace := Namespace, backend_id := BackendId} = ?config(parsed, Config),
    Messages = [
        emqx_message:make(<<"p">>, 1, Topic, integer_to_binary(N))
     || N <- lists:seq(1, 200)
    ],
    {ok, {Id, Offset}} = emqx_omp_store:append_batch(
        Namespace, Topic, [emqx_omp_store:encode(M) || M <- Messages], ?config(parsed, Config)
    ),
    ok = emqx_omp_store:dispatch(Messages, {{BackendId, Namespace}, Id}, Offset),
    ?assertEqual([M#message.payload || M <- Messages], payloads(receive_messages(200))),
    no_messages(),
    ok = emqtt:disconnect(Sub).

-doc "Save and delete wildcard subscriptions in the current namespace on explicit requests.".
t_wildcard_config_change(Config) ->
    ClientId = <<"wildcard-config">>,
    Filter = <<"contract/config/#">>,
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    #{namespace := Namespace, backend_id := BackendId} = ?config(parsed, Config),
    Raw0 = ?config(raw, Config),
    Sub = client(Config, ClientId, []),
    {ok, _, [1]} = emqtt:subscribe(Sub, Filter, 1),
    ?assertMatch({ok, [{Filter, _}]}, Backend:restore(Conn, Namespace, ClientId)),
    NewNamespace = <<Namespace/binary, "-replacement">>,
    ok = emqx_omp:start(parse(BackendId, Raw0#{<<"namespace">> := NewNamespace})),
    ?assertEqual({ok, []}, Backend:restore(Conn, NewNamespace, ClientId)),
    {ok, _, [1]} = emqtt:subscribe(Sub, Filter, 1),
    ?assertMatch({ok, [{Filter, _}]}, Backend:restore(Conn, NewNamespace, ClientId)),
    {ok, _, _} = emqtt:unsubscribe(Sub, Filter),
    ?assertEqual({ok, []}, Backend:restore(Conn, NewNamespace, ClientId)),
    ok = emqtt:disconnect(Sub).

-doc "Run the checkpoint flush timer only after an acknowledgement, not for an idle subscription.".
t_idle_flush(Config) ->
    Raw = ?config(raw, Config),
    #{backend_id := Id} = ?config(parsed, Config),
    Checkpoint = #{<<"interval">> => 50, <<"max_pending">> => 10},
    ok = emqx_omp:start(parse(Id, Raw#{<<"checkpoint">> => Checkpoint})),
    Topic = <<"contract/idle">>,
    ClientId = <<"idle-sub">>,
    Sub = client(Config, ClientId, []),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, 1),
    %% An idle subscription runs no flush timer.
    timer:sleep(300),
    ?assertEqual(0, flush_count(ClientId)),
    %% One acknowledgement arms the timer once, and its flush saves the progress.
    Pub = client(Config, <<"idle-pub">>, []),
    {ok, _} = emqtt:publish(Pub, Topic, <<"one">>, 1),
    ?assertEqual([<<"one">>], payloads(receive_messages(1))),
    ?retry(20, 100, ?assertEqual(1, cursor(Config, ClientId, Topic))),
    timer:sleep(300),
    ?assertEqual(1, flush_count(ClientId)),
    ok = emqtt:disconnect(Sub),
    ok = emqtt:disconnect(Pub).

-doc "Check that cleanup keeps acknowledged history with `earliest` and removes it with `latest`.".
t_consumed_cleanup(Config) ->
    %% Give two subscriptions different acknowledged offsets in the same topic.
    Backend = ?config(backend, Config),
    Conn = ?config(db, Config),
    Raw = ?config(raw, Config),
    #{backend_id := Id, namespace := Namespace} = ?config(parsed, Config),
    Topic = <<"contract/consumed">>,
    {ok, {TopicId, 1}} = Backend:append(Conn, Namespace, Topic, encoded(Topic, [1, 2, 3])),
    {ok, #{subscription_id := SubA}} = Backend:subscribe(
        Conn, Namespace, <<"a">>, Topic, #{qos => 1}, earliest
    ),
    {ok, #{subscription_id := SubB}} = Backend:subscribe(
        Conn, Namespace, <<"b">>, Topic, #{qos => 1}, earliest
    ),
    Ref = {Namespace, Topic, TopicId},
    {ok, _} = Backend:checkpoint(Conn, Ref, SubA, 3),
    {ok, _} = Backend:checkpoint(Conn, Ref, SubB, 1),
    Retention = #{<<"interval">> => 100},
    %% With `earliest`, acknowledged messages within retention stay readable.
    ok = emqx_omp:start(parse(Id, Raw#{<<"retention">> => Retention})),
    timer:sleep(500),
    ?assertEqual([1, 2, 3], offsets(Config, Topic)),
    %% With `latest`, messages acknowledged by every subscriber are removed.
    Latest = Raw#{<<"retention">> => Retention, <<"new_subscription_start">> => <<"latest">>},
    ok = emqx_omp:start(parse(Id, Latest)),
    ?retry(50, 100, ?assertEqual([2, 3], offsets(Config, Topic))),
    %% A topic without subscriptions keeps no messages with `latest`.
    delete_subscriptions(Config, Topic),
    ?retry(50, 100, ?assertEqual([], offsets(Config, Topic))),
    ?assertEqual({ok, 4}, Backend:consumed_cutoff(Conn, Ref, 4)).

-doc "Check that count and byte thresholds flush async batches and dispatch each as one term.".
t_async_thresholds(Config) ->
    Raw = ?config(raw, Config),
    #{backend_id := Id} = ?config(parsed, Config),
    lists:foreach(
        fun(#{name := Name, count := Count, bytes := Bytes}) ->
            %% Keep timers beyond the test deadline so only the size threshold can flush.
            Writer = #{
                <<"pool_size">> => 1,
                <<"min_flush_timeout">> => 10000,
                <<"max_flush_timeout">> => 10000,
                <<"flush_max_messages">> => Count,
                <<"flush_max_bytes">> => Bytes
            },
            ok = emqx_omp:start(
                parse(Id, Raw#{<<"async_batched">> => true, <<"writer">> => Writer})
            ),
            Pub = client(Config, Name, []),
            Topic = <<"contract/", Name/binary>>,
            ok = emqx:subscribe(Topic),
            %% Acknowledge both publish QoS levels before dispatching their single topic batch.
            {ok, _} = emqtt:publish(Pub, Topic, <<"abc">>, 1),
            ?assertEqual([], stored(Config, Topic)),
            {ok, _} = emqtt:publish(Pub, Topic, <<"def">>, 2),
            ?retry(
                20, 100, ?assertEqual([{1, <<"abc">>}, {2, <<"def">>}], stored(Config, Topic))
            ),
            ?assertReceive(
                #dispatch_info{
                    topic = Topic,
                    info = #omp_live{
                        offset = 1,
                        messages = [
                            #message{payload = <<"abc">>}, #message{payload = <<"def">>}
                        ]
                    }
                }
            ),
            ?assertNotReceive(#dispatch_info{info = #omp_live{}}),
            ok = emqx:unsubscribe(Topic),
            ok = emqtt:disconnect(Pub)
        end,
        [
            #{name => <<"count">>, count => 2, bytes => 10000},
            #{name => <<"bytes">>, count => 100, bytes => 6}
        ]
    ).

-doc "Check that live delivery needs no page reads and idle polling recovers a lost final copy.".
t_live_recovery(Config) ->
    %% Wait for initial catch-up with idle polling outside the live-delivery test interval.
    Raw = ?config(raw, Config),
    #{backend_id := Id} = ?config(parsed, Config),
    Read = #{<<"page_max_messages">> => 2, <<"idle_poll_interval">> => 1000},
    ok = emqx_omp:start(parse(Id, Raw#{<<"read">> => Read})),
    Topic = <<"contract/live-recovery">>,
    Sub = client(Config, <<"live-recovery">>, []),
    ?assertWaitEvent(
        emqtt:subscribe(Sub, Topic, 1),
        #{?snk_kind := omp_page, clientid := <<"live-recovery">>, dirty := false},
        5000
    ),
    %% Record database reads after the initial snapshot finishes.
    _ = snabbkaffe:collect_trace(),
    Pub = client(Config, <<"live-recovery-pub">>, []),
    lists:foreach(
        fun(N) ->
            {ok, _} = emqtt:publish(Pub, Topic, integer_to_binary(N), 1),
            ?assertEqual([integer_to_binary(N)], payloads(receive_messages(1)))
        end,
        lists:seq(1, 10)
    ),
    ?assertEqual([], ?of_kind(omp_read_page, snabbkaffe:collect_trace())),
    %% Lose the live copy of a committed message and recover it from the database.
    ok = meck:new(emqx_omp_store, [passthrough, no_link]),
    ok = meck:expect(emqx_omp_store, dispatch, fun(_Msg, _Identity, _Offset) -> ok end),
    {ok, _} = emqtt:publish(Pub, Topic, <<"lost-copy">>, 1),
    ok = meck:delete(emqx_omp_store, dispatch, 3),
    ?assertEqual([<<"lost-copy">>], payloads(receive_messages(1))),
    ?retry(20, 100, ?assertEqual(11, cursor(Config, <<"live-recovery">>, Topic))),
    ok = emqtt:disconnect(Sub),
    ok = emqtt:disconnect(Pub).

-doc "Check cross-node live dispatch and ordered delivery with publishers on two nodes.".
t_cluster_routing(Config) ->
    %% Start two broker nodes with the same namespace and live-delivery hooks.
    Apps = [
        {emqx_conf, #{config => #{authorization => #{no_match => allow}}}},
        emqx,
        emqx_extsub,
        emqx_offline_messages
    ],
    Nodes =
        [Node0, Node1] = emqx_cth_cluster:start(
            [{omp_backend_0, #{apps => Apps}}, {omp_backend_1, #{apps => Apps}}],
            #{work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, Config)}
        ),
    emqx_common_test_helpers:on_exit(fun() -> emqx_cth_cluster:stop(Nodes) end),
    Raw = ?config(raw, Config),
    #{backend_id := Id} = ?config(parsed, Config),
    Read = #{<<"page_max_messages">> => 2, <<"idle_poll_interval">> => 60000},
    lists:foreach(
        fun(Node) ->
            ok = rpc:call(Node, emqx_omp, start, [parse(Id, Raw#{<<"read">> => Read})]),
            ok = rpc:call(
                Node,
                emqx_hooks,
                put,
                ['message.delivered', {?MODULE, cluster_delivered, [self()]}, 0]
            )
        end,
        Nodes
    ),
    Config0 = [{port, emqx_cth_cluster:get_tcp_mqtt_port(Node0)} | Config],
    %% Subscribe on the second node and check a remote publish without recovery reads.
    Config1 = [{port, emqx_cth_cluster:get_tcp_mqtt_port(Node1)} | Config],
    Topic = <<"contract/cluster">>,
    Sub = client(Config1, <<"cluster-sub">>, []),
    ?assertWaitEvent(
        emqtt:subscribe(Sub, Topic, 1),
        #{?snk_kind := omp_page, clientid := <<"cluster-sub">>, dirty := false},
        5000
    ),
    ok = emqx_cth_cluster:sync_routes(Nodes),
    _ = snabbkaffe:collect_trace(),
    Pub0 = client(Config0, <<"cluster-pub0">>, []),
    Pub1 = client(Config1, <<"cluster-pub1">>, []),
    {ok, _} = emqtt:publish(Pub0, Topic, <<"remote">>, 1),
    ?assertEqual([<<"remote">>], payloads(receive_messages(1))),
    ?assertReceive({cluster_delivered, {_, _, 1}}, 5000),
    ?assertEqual([], ?of_kind(omp_read_page, snabbkaffe:collect_trace())),
    %% Publish concurrently on both nodes and compare delivery order with database offsets.
    Parent = self(),
    lists:foreach(
        fun({Pub, Prefix}) ->
            spawn_link(fun() ->
                lists:foreach(
                    fun(N) ->
                        {ok, _} = emqtt:publish(
                            Pub, Topic, <<Prefix/binary, (integer_to_binary(N))/binary>>, 1
                        )
                    end,
                    lists:seq(1, 20)
                ),
                Parent ! {publisher_done, Pub}
            end)
        end,
        [{Pub0, <<"a">>}, {Pub1, <<"b">>}]
    ),
    Received = payloads(receive_messages(40)),
    ?assertReceive({publisher_done, Pub0}, 5000),
    ?assertReceive({publisher_done, Pub1}, 5000),
    ?assertEqual(
        [Payload || {Offset, Payload} <- stored(Config, Topic), Offset > 1], Received
    ),
    Delivered = [
        receive
            {cluster_delivered, {_, _, Offset}} -> Offset
        after 5000 -> ct:fail(missing_cluster_delivery)
        end
     || _ <- lists:seq(1, 40)
    ],
    ?assertEqual(lists:seq(2, 41), Delivered),
    ok = emqtt:disconnect(Sub),
    ok = emqtt:disconnect(Pub0),
    ok = emqtt:disconnect(Pub1).

cluster_delivered(#{clientid := <<"cluster-sub">>}, Msg, Parent) ->
    Parent ! {cluster_delivered, emqx_message:get_header(?OMP_POSITION, Msg)},
    ok;
cluster_delivered(_ClientInfo, _Msg, _Parent) ->
    ok.

raw(Id, Namespace) ->
    Common = #{
        <<"enable">> => true,
        <<"namespace">> => Namespace,
        <<"topics">> => [<<"contract/#">>, <<"offline/#">>],
        <<"init_default_schema">> => true,
        <<"message_publish_pool_size">> => 2,
        <<"message_read_pool_size">> => 2,
        <<"subscription_meta_pool_size">> => 2,
        <<"read">> => #{<<"page_max_messages">> => 2, <<"idle_poll_interval">> => 100},
        <<"checkpoint">> => #{<<"interval">> => 50, <<"max_pending">> => 2}
    },
    case Id of
        postgresql ->
            Common#{<<"host">> => <<"pgsql">>};
        mysql ->
            Common#{<<"host">> => <<"mysql">>};
        mariadb ->
            Common#{<<"host">> => <<"mariadb">>};
        redis ->
            Common#{<<"servers">> => <<"redis:6379">>, <<"password">> => <<"public">>};
        redis_cluster ->
            Common#{
                <<"redis_type">> => <<"cluster">>,
                <<"servers">> =>
                    <<"redis-cluster-1:6379,redis-cluster-2:6379,redis-cluster-3:6379">>,
                <<"password">> => <<"public">>
            }
    end.

parse(postgresql, Raw) -> emqx_omp_pg_config:parse(Raw);
parse(Id, Raw) when Id =:= mysql; Id =:= mariadb -> emqx_omp_mysql_config:parse(Raw);
parse(Id, Raw) when Id =:= redis; Id =:= redis_cluster -> emqx_omp_redis_config:parse(Raw).

encoded(Topic, Payloads) ->
    [
        emqx_omp_store:encode(emqx_message:make(<<"p">>, 1, Topic, integer_to_binary(Payload)))
     || Payload <- Payloads
    ].

flush_count(ClientId) ->
    length([
        Event
     || #{clientid := EventClientId} = Event <- ?of_kind(
            omp_checkpoint_flush, snabbkaffe:collect_trace(0)
        ),
        EventClientId =:= ClientId
    ]).

qos_payloads(Messages) ->
    lists:sort([{QoS, Payload} || #{qos := QoS, payload := Payload} <- Messages]).

is_subscribed(ClientId, Filter) ->
    lists:any(
        fun(Pid) -> emqx_broker:subscribed(Pid, Filter) end, emqx_cm:lookup_channels(ClientId)
    ).

-doc "Check that stored QoS 1/2 publishes are acknowledged and sent as one live term after commit.".
t_publish_success(Config) ->
    %% Subscribe to live terms and publish at both supported persistence QoS levels.
    Topic = <<"offline/success">>,
    BackendId = backend_id(Config),
    Namespace = ?config(namespace, Config),
    ok = emqx:subscribe(Topic),
    Pub = client(Config, <<"publisher">>, []),
    {ok, #{reason_code := 0}} = emqtt:publish(Pub, Topic, <<"one">>, 1),
    {ok, #{reason_code := 0}} = emqtt:publish(Pub, Topic, <<"two">>, 2),
    ?assertEqual([{1, <<"one">>}, {2, <<"two">>}], messages(Config, Topic)),
    ?assertReceive(#dispatch_info{
        topic = Topic,
        info = #omp_live{
            namespace = {BackendId, Namespace},
            offset = 1,
            messages = [#message{payload = <<"one">>}]
        }
    }),
    ?assertReceive(#dispatch_info{
        topic = Topic,
        info = #omp_live{
            namespace = {BackendId, Namespace},
            offset = 2,
            messages = [#message{payload = <<"two">>}]
        }
    }),
    %% The broker does not route the original message to subscribers.
    ?assertNotReceive({deliver, Topic, _}),
    ok = emqx:unsubscribe(Topic),
    ok = emqtt:disconnect(Pub).

-doc "Check that QoS 0 uses regular dispatch, keeps hook changes and creates no PostgreSQL rows.".
t_qos0_publish(Config) ->
    %% Observe the transformed publish and its regular broker delivery.
    Topic = <<"offline/continuation">>,
    Action = {?MODULE, transform_publish, []},
    ok = emqx_hooks:add('message.publish', Action, 0),
    emqx_common_test_helpers:on_exit(fun() -> emqx_hooks:del('message.publish', Action) end),
    ok = emqx:subscribe(Topic),
    emqx_common_test_helpers:on_exit(fun() -> emqx:unsubscribe(Topic) end),
    Before = emqx_metrics:val_global('messages.publish'),
    {ok, _, _} = emqx_broker:publish2(emqx_message:make(<<"p">>, 0, Topic, <<"original">>), #{}),
    %% Check that persistence neither intercepts nor duplicates the message.
    ?assertReceive({deliver, Topic, #message{qos = 0, payload = <<"transformed">>}}),
    ?assertNotReceive(#dispatch_info{info = #omp_live{}}),
    ?assertEqual([], messages(Config, Topic)),
    ?assertEqual(Before + 1, emqx_metrics:val_global('messages.publish')),
    ?assertMatch(
        [#{topic := Topic}],
        [
            Event
         || #{topic := EventTopic} = Event <-
                ?of_kind(emqx_trace_publish, snabbkaffe:collect_trace()),
            EventTopic =:= Topic
        ]
    ).

-doc "Check that publishes rejected or disconnected by earlier hooks are not stored at any QoS.".
t_rejected_publish_not_stored(Config) ->
    %% Reject messages before the persistence hook at every publish QoS.
    Topic = <<"offline/rejected">>,
    ok = emqx:subscribe(Topic),
    emqx_common_test_helpers:on_exit(fun() -> emqx:unsubscribe(Topic) end),
    lists:foreach(
        fun(QoS) ->
            Msg = emqx_message:make(<<"p">>, QoS, Topic, <<"rejected">>),
            ?assertMatch(
                {ok, [], _},
                emqx_broker:publish2(emqx_message:set_header(allow_publish, false, Msg))
            ),
            ?assertMatch(
                {error, disconnect, _},
                emqx_broker:publish2(emqx_message:set_header(should_disconnect, true, Msg))
            )
        end,
        [0, 1, 2]
    ),
    %% Accept a later QoS 1 publish and check that it receives the first stored offset.
    {ok, [persisted], _} = emqx_broker:publish2(
        emqx_message:make(<<"p">>, 1, Topic, <<"accepted">>)
    ),
    ?assertReceive(#dispatch_info{
        topic = Topic, info = #omp_live{offset = 1, messages = [#message{payload = <<"accepted">>}]}
    }),
    ?assertEqual([{1, <<"accepted">>}], messages(Config, Topic)).

transform_publish(Msg) ->
    {ok, Msg#message{payload = <<"transformed">>}}.

-doc "QoS 0 bypasses the asynchronous writer even when the SQL runtime is stopped.".
t_qos0_without_runtime(Config) ->
    %% Enable batching and stop only the runtime so the publish hook remains active.
    Raw = ?config(raw, Config),
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config),
            module = config_module(Config),
            old = Raw,
            new = Raw#{<<"async_batched">> => true}
        }
    ]),
    ok = emqx_omp_sup:stop(backend_id(Config)),
    Topic = <<"offline/qos0-without-runtime">>,
    ok = emqx:subscribe(Topic),
    emqx_common_test_helpers:on_exit(fun() -> emqx:unsubscribe(Topic) end),
    %% Check regular delivery without a storage write or live batch.
    {ok, _, _} = emqx_broker:publish2(emqx_message:make(<<"p">>, 0, Topic, <<"ordinary">>)),
    ?assertReceive({deliver, Topic, #message{qos = 0, payload = <<"ordinary">>}}),
    ?assertNotReceive(#dispatch_info{info = #omp_live{}}),
    ?assertEqual([], messages(Config, Topic)).

-doc "Check ordered pagination and that each client's cursor follows its own acknowledgements.".
t_independent_progress(Config) ->
    %% Store more messages than the slow client's receive maximum and connect both subscribers.
    Topic = <<"offline/progress">>,
    append(Config, Topic, [integer_to_binary(N) || N <- lists:seq(1, 6)]),
    Slow = client(Config, <<"slow">>, [
        {auto_ack, false}, {properties, #{'Receive-Maximum' => 4}}
    ]),
    Fast = client(Config, <<"fast">>, []),
    {ok, _, [1]} = emqtt:subscribe(Slow, Topic, 1),
    SlowMessages = receive_messages(4),
    ?assertEqual([<<"1">>, <<"2">>, <<"3">>, <<"4">>], payloads(SlowMessages)),
    {ok, _, [1]} = emqtt:subscribe(Fast, Topic, 1),
    ?assertEqual([integer_to_binary(N) || N <- lists:seq(1, 6)], payloads(receive_messages(6))),
    ?retry(50, 100, ?assertEqual(6, cursor(Config, <<"fast">>, Topic))),
    ?assertEqual(0, cursor(Config, <<"slow">>, Topic)),
    %% Acknowledge the slow client's inflight messages and check that its cursor moves independently.
    [First | Later] = SlowMessages,
    emqtt:puback(Slow, maps:get(packet_id, First)),
    ?retry(50, 100, ?assertEqual(1, cursor(Config, <<"slow">>, Topic))),
    lists:foreach(fun(#{packet_id := Id}) -> emqtt:puback(Slow, Id) end, Later),
    Last = receive_messages(2),
    ?assertEqual([<<"5">>, <<"6">>], payloads(Last)),
    lists:foreach(fun(#{packet_id := Id}) -> emqtt:puback(Slow, Id) end, Last),
    ?retry(50, 100, ?assertEqual(6, cursor(Config, <<"slow">>, Topic))),
    ?assertEqual(6, length(messages(Config, Topic))),
    ok = emqtt:disconnect(Slow),
    ok = emqtt:disconnect(Fast).

-doc "Check clean-start restoration, repeated subscribe and removal by explicit unsubscribe.".
t_restore_and_unsubscribe(Config) ->
    %% Acknowledge one message and repeat SUBSCRIBE without replaying it.
    Topic = <<"offline/restore">>,
    Sub0 = client(Config, <<"restored">>, []),
    {ok, _, [1]} = emqtt:subscribe(Sub0, Topic, 1),
    append(Config, Topic, [<<"first">>]),
    ?assertEqual([<<"first">>], payloads(receive_messages(1))),
    ?retry(50, 100, ?assertEqual(1, cursor(Config, <<"restored">>, Topic))),
    {ok, _, [1]} = emqtt:subscribe(Sub0, Topic, 1),
    no_messages(),
    ok = emqtt:disconnect(Sub0),
    %% Reconnect with clean start and recover the message published while disconnected.
    append(Config, Topic, [<<"second">>]),
    Sub1 = client(Config, <<"restored">>, [{clean_start, true}]),
    ?assertEqual([<<"second">>], payloads(receive_messages(1))),
    %% Unsubscribe explicitly and verify that the next connection restores nothing.
    {ok, _, _} = emqtt:unsubscribe(Sub1, Topic),
    ?retry(50, 100, ?assertEqual(undefined, cursor(Config, <<"restored">>, Topic))),
    ok = emqtt:disconnect(Sub1),
    Sub2 = client(Config, <<"restored">>, []),
    no_messages(),
    ok = emqtt:disconnect(Sub2).

-doc "Check that a failed or empty append rolls back the counter and message rows.".
t_append_failure(Config) ->
    Backend = ?config(backend, Config),
    %% Fail appends with invalid QoS and an empty batch.
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    Topic = <<"offline/invalid">>,
    Message = emqx_omp_store:encode(emqx_message:make(<<"p">>, 1, Topic, <<"data">>)),
    ?assertException(
        error, _, Backend:append(Conn, Namespace, Topic, [Message#{qos := 3}])
    ),
    ?assertException(error, _, Backend:append(Conn, Namespace, Topic, [])),
    %% Check that rollback leaves the first offset available for a valid append.
    ?assertEqual([], messages(Config, Topic)),
    ?assertMatch({ok, {_, 1}}, store_append(Conn, Config, Topic, [<<"valid">>])).

-doc "Check that QoS 1/2 share a stored sequence while QoS 0 uses regular dispatch.".
t_mixed_qos(Config) ->
    %% Subscribe without automatic acknowledgements to observe stored progress.
    Topic = <<"offline/mixed">>,
    Sub = client(Config, <<"mixed">>, [{auto_ack, false}]),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, 1),
    Pub = client(Config, <<"mixed-pub">>, []),
    {ok, _} = emqtt:publish(Pub, Topic, <<"one">>, 1),
    [#{packet_id := First, qos := 1, payload := <<"one">>}] = receive_messages(1),
    ok = emqtt:publish(Pub, Topic, <<"zero">>, 0),
    [#{qos := 0, payload := <<"zero">>}] = receive_messages(1),
    {ok, _} = emqtt:publish(Pub, Topic, <<"two">>, 2),
    [#{packet_id := Second, qos := 1, payload := <<"two">>}] = receive_messages(1),
    %% Only QoS 1/2 consume offsets.
    ?assertEqual([{1, <<"one">>}, {2, <<"two">>}], messages(Config, Topic)),
    %% The checkpoint waits for the in-order acknowledgements.
    ?assertEqual(0, cursor(Config, <<"mixed">>, Topic)),
    lists:foreach(fun(PacketId) -> emqtt:puback(Sub, PacketId) end, [First, Second]),
    ?retry(50, 100, ?assertEqual(2, cursor(Config, <<"mixed">>, Topic))),
    ok = emqtt:disconnect(Sub),
    ok = emqtt:disconnect(Pub).

-doc "Check that managed topics accept only QoS 1 subscriptions and keep QoS 1 with `upgrade_qos`.".
t_delivery_qos(Config) ->
    %% Reject subscriptions at QoS 0 and QoS 2.
    Topic = <<"offline/qos">>,
    Sub0 = client(Config, <<"qos-denied">>, []),
    ?assertMatch({ok, _, [16#87]}, emqtt:subscribe(Sub0, Topic, 0)),
    ?assertMatch({ok, _, [16#87]}, emqtt:subscribe(Sub0, Topic, 2)),
    ok = emqtt:disconnect(Sub0),
    %% Enable QoS upgrade and verify that stored delivery remains QoS 1.
    Mqtt = emqx_config:get_zone_conf(default, [mqtt]),
    ok = emqx_config:put_zone_conf(default, [mqtt], Mqtt#{upgrade_qos := true}),
    emqx_common_test_helpers:on_exit(fun() ->
        emqx_config:put_zone_conf(default, [mqtt], Mqtt)
    end),
    Pub = client(Config, <<"qos-pub">>, []),
    {ok, _} = emqtt:publish(Pub, Topic, <<"one">>, 1),
    ?assertEqual([{1, <<"one">>}], messages(Config, Topic)),
    Sub1 = client(Config, <<"qos-sub">>, []),
    {ok, _, [1]} = emqtt:subscribe(Sub1, Topic, 1),
    ?assertMatch([#{qos := 1, payload := <<"one">>}], receive_messages(1)),
    {ok, _} = emqtt:publish(Pub, Topic, <<"two">>, 2),
    ?assertMatch([#{qos := 1, payload := <<"two">>}], receive_messages(1)),
    ok = emqtt:disconnect(Sub1),
    ok = emqtt:disconnect(Pub).

-doc "Check that no-local, expired, malformed and rejected messages do not block later deliveries.".
t_settlement(Config) ->
    Backend = ?config(backend, Config),
    %% Store no-local, expired, malformed and deliverable messages in one sequence.
    Topic = <<"offline/settlement">>,
    Conn = ?config(db, Config),
    Now = erlang:system_time(millisecond),
    Own = emqx_message:make(<<"settler">>, 1, Topic, <<"own">>),
    Expired = Own#message{
        from = <<"publisher">>,
        timestamp = Now - 5000,
        headers = #{properties => #{'Message-Expiry-Interval' => 1}}
    },
    {ok, {_, 1}} = Backend:append(Conn, ?config(namespace, Config), Topic, [
        emqx_omp_store:encode(Msg)
     || Msg <- [Own, Expired]
    ]),
    [Invalid | Rest] = [
        emqx_omp_store:encode(emqx_message:make(<<"publisher">>, 1, Topic, Payload))
     || Payload <- [<<"invalid">>, <<"rejected">>, <<"valid">>]
    ],
    %% Properties without a version cannot be decoded.
    {ok, {_, 3}} = Backend:append(
        Conn, ?config(namespace, Config), Topic, [Invalid#{properties := #{}} | Rest]
    ),
    %% Reject one delivery and acknowledge the next to acknowledge every preceding offset.
    Sub = client(Config, <<"settler">>, [{auto_ack, false}]),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, [{qos, 1}, {nl, true}]),
    [#{packet_id := Rejected}] = receive_messages(1),
    emqtt:puback(Sub, Rejected, 16#80, #{}),
    [#{packet_id := Valid, payload := <<"valid">>}] = receive_messages(1),
    emqtt:puback(Sub, Valid),
    ?retry(50, 100, ?assertEqual(5, cursor(Config, <<"settler">>, Topic))),
    %% A live copy that no-local drops also advances the checkpoint.
    {ok, _} = emqtt:publish(Sub, Topic, <<"own-live">>, 1),
    ?retry(50, 100, ?assertEqual(6, cursor(Config, <<"settler">>, Topic))),
    ok = emqtt:disconnect(Sub).

-doc "Check that replay skips rows deleted by count retention or by hand.".
t_retention_and_gaps(Config) ->
    Backend = ?config(backend, Config),
    %% Create stored history and remove rows through retention and a manual deletion.
    Topic = <<"offline/gaps">>,
    Conn = ?config(db, Config),
    {ok, _} = Backend:subscribe(
        Conn, ?config(namespace, Config), <<"gaps">>, Topic, #{qos => 1}, earliest
    ),
    {ok, {Id, 1}} = store_append(
        Conn, Config, Topic, [integer_to_binary(N) || N <- lists:seq(1, 5)]
    ),
    ?assertEqual({ok, 2}, Backend:trim(Conn, {?config(namespace, Config), Topic, Id}, 3, 1000)),
    ?assertEqual([{3, <<"3">>}, {4, <<"4">>}, {5, <<"5">>}], messages(Config, Topic)),
    ok = delete_message(Config, Topic, 4),
    %% Restore the subscription and verify that replay skips the deleted offsets.
    Sub = client(Config, <<"gaps">>, []),
    ?assertEqual([<<"3">>, <<"5">>], payloads(receive_messages(2))),
    ?retry(50, 100, ?assertEqual(5, cursor(Config, <<"gaps">>, Topic))),
    ok = emqtt:disconnect(Sub).

-doc "Check that a `latest` subscription skips history and receives only later messages.".
t_latest_start(Config) ->
    Backend = ?config(backend, Config),
    %% Create a latest subscription after an existing message.
    Topic = <<"offline/latest">>,
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    append(Config, Topic, [<<"old">>]),
    {ok, #{cursor := 1}} =
        Backend:subscribe(
            Conn, Namespace, <<"latest">>, Topic, #{qos => 1}, latest
        ),
    Sub = client(Config, <<"latest">>, []),
    %% Deliver only the message appended after the subscription's starting position.
    append(Config, Topic, [<<"new">>]),
    ?assertEqual([<<"new">>], payloads(receive_messages(1))),
    ok = emqtt:disconnect(Sub).

-doc """
Check that unsupported managed subscriptions are denied, wildcard filters are accepted at any
QoS, and shared ones receive nothing.
""".
t_subscription_rejections(Config) ->
    %% Reject unsupported managed filters while allowing an unrelated QoS 0 subscription.
    Sub = client(Config, <<"denied">>, []),
    lists:foreach(
        fun({Topic, QoS}) ->
            ?assertMatch({ok, _, [16#87]}, emqtt:subscribe(Sub, Topic, QoS))
        end,
        [
            {<<"offline/", (binary:copy(<<"x">>, 1024))/binary>>, 1},
            {<<"offline/exact">>, 0},
            {<<"offline/exact">>, 2}
        ]
    ),
    ?assertMatch({ok, _, [0]}, emqtt:subscribe(Sub, <<"ordinary/topic">>, 0)),
    ?assertMatch({ok, _, [1]}, emqtt:subscribe(Sub, <<"offline/exact">>, 1)),
    %% Accept wildcard filters over managed topics for live delivery.
    ?assertMatch({ok, _, [1]}, emqtt:subscribe(Sub, <<"offline/#">>, 1)),
    ?assertMatch({ok, _, [0]}, emqtt:subscribe(Sub, <<"#">>, 0)),
    ok = emqtt:disconnect(Sub),
    %% Authorization cannot see the share prefix. The subscription succeeds and gets no messages.
    Shared = client(Config, <<"shared">>, []),
    ?assertMatch({ok, _, [1]}, emqtt:subscribe(Shared, <<"$share/group/offline/shared">>, 1)),
    append(Config, <<"offline/shared">>, [<<"history">>]),
    Pub = client(Config, <<"shared-pub">>, []),
    {ok, _} = emqtt:publish(Pub, <<"offline/shared">>, <<"live">>, 1),
    no_messages(),
    ok = emqtt:disconnect(Shared),
    ok = emqtt:disconnect(Pub).

-doc "Check that binary correlation data and duplicate user properties survive SQL encoding.".
t_properties(Config) ->
    Backend = ?config(backend, Config),
    %% Store binary payload data and MQTT properties through the SQL encoding.
    Topic = <<"offline/properties">>,
    Props = #{
        'Correlation-Data' => <<0, 255, 128>>,
        'Content-Type' => <<"application/octet-stream">>,
        'User-Property' => [{<<"a">>, <<"1">>}, {<<"a">>, <<"2">>}]
    },
    Msg = emqx_message:set_header(
        properties, Props, emqx_message:make(<<"p">>, 1, Topic, <<0, 255>>)
    ),
    {ok, {_, 1}} = Backend:append(
        ?config(db, Config), ?config(namespace, Config), Topic, [
            emqx_omp_store:encode(Msg)
        ]
    ),
    Sub = client(Config, <<"properties">>, []),
    %% Replay the stored message and compare the decoded properties.
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, 1),
    [#{payload := Payload, properties := Received}] = receive_messages(1),
    ?assertEqual(<<0, 255>>, Payload),
    ?assertEqual(Props, maps:with(maps:keys(Props), Received)),
    ok = emqtt:disconnect(Sub).

-doc "Check that PUBACK waits while another transaction holds the topic counter lock.".
t_ack_after_commit(Config) ->
    %% Lock the topic counter before the MQTT publisher tries to append.
    Topic = <<"offline/commit">>,
    append(Config, Topic, [<<"initial">>]),
    Pub = client(Config, <<"commit-publisher">>, []),
    Conn = ?config(db, Config),
    sql(Config, Conn, "BEGIN", []),
    sql(
        Config,
        Conn,
        "SELECT topic_id FROM mqtt_omp_topic WHERE namespace = $1 AND topic = $2 FOR UPDATE",
        [?config(namespace, Config), Topic]
    ),
    Parent = self(),
    spawn_link(fun() -> Parent ! {published, emqtt:publish(Pub, Topic, <<"committed">>, 1)} end),
    receive
        {published, _} -> ct:fail(ack_before_commit)
    after 100 -> ok
    end,
    ?assertEqual([{1, <<"initial">>}], messages(Config, Topic)),
    %% Release the lock and check that the acknowledgement follows the stored row.
    sql(Config, Conn, "COMMIT", []),
    receive
        {published, Result} -> ?assertMatch({ok, #{reason_code := 0}}, Result)
    after 5000 -> ct:fail(no_ack)
    end,
    ?assertEqual([{1, <<"initial">>}, {2, <<"committed">>}], messages(Config, Topic)),
    ok = emqtt:disconnect(Pub).

-doc "Check that `async_batched` acknowledges before commit and dispatches one batch after commit.".
t_async_ack_before_commit(Config) ->
    %% Buffer two messages in one batch while a separate transaction holds the topic lock.
    Raw = ?config(raw, Config),
    Writer = #{
        <<"pool_size">> => 1,
        <<"min_flush_timeout">> => 60000,
        <<"max_flush_timeout">> => 60000,
        <<"flush_max_messages">> => 2
    },
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config),
            module = config_module(Config),
            old = Raw,
            new = Raw#{<<"async_batched">> => true, <<"writer">> => Writer}
        }
    ]),
    Topic = <<"offline/async-commit">>,
    append(Config, Topic, [<<"initial">>]),
    ok = emqx:subscribe(Topic),
    emqx_common_test_helpers:on_exit(fun() -> emqx:unsubscribe(Topic) end),
    Pub = client(Config, <<"async-publisher">>, []),
    Conn = ?config(db, Config),
    sql(Config, Conn, "BEGIN", []),
    sql(
        Config,
        Conn,
        "SELECT topic_id FROM mqtt_omp_topic WHERE namespace = $1 AND topic = $2 FOR UPDATE",
        [?config(namespace, Config), Topic]
    ),
    %% Both MQTT handshakes finish before the lock is released.
    ?assertMatch({ok, #{reason_code := 0}}, emqtt:publish(Pub, Topic, <<"one">>, 1)),
    ?assertMatch({ok, #{reason_code := 0}}, emqtt:publish(Pub, Topic, <<"two">>, 2)),
    ?assertEqual([{1, <<"initial">>}], messages(Config, Topic)),
    ?assertNotReceive(#dispatch_info{info = #omp_live{}}),
    %% Commit the lock transaction and verify one dispatch for the committed batch.
    sql(Config, Conn, "COMMIT", []),
    ?assertReceive(
        #dispatch_info{
            topic = Topic,
            info = #omp_live{
                offset = 2,
                messages = [
                    #message{payload = <<"one">>}, #message{payload = <<"two">>}
                ]
            }
        }
    ),
    ?assertEqual([{1, <<"initial">>}, {2, <<"one">>}, {3, <<"two">>}], messages(Config, Topic)),
    ?assertNotReceive(#dispatch_info{info = #omp_live{}}),
    ok = emqtt:disconnect(Pub).

-doc "Check that authorization mounts the topic once with and without `include_mountpoint`.".
t_authorize_include_mountpoint(Config) ->
    %% Manage a mounted topic filter and prepare an unsupported QoS 0 subscribe action.
    Raw = ?config(raw, Config),
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config),
            module = config_module(Config),
            old = Raw,
            new = Raw#{<<"topics">> => [<<"tenant/offline/#">>]}
        }
    ]),
    ClientInfo = #{protocol => mqtt, mountpoint => <<"tenant/">>},
    Subscribe = #{action_type => subscribe, qos => 0},
    Authorize = fun(Topic) ->
        emqx_omp:on_authorize(ClientInfo, Subscribe, Topic, #{result => allow})
    end,
    Authz = emqx_config:get([authorization]),
    emqx_common_test_helpers:on_exit(fun() -> emqx_config:put([authorization], Authz) end),
    %% Without the option, the plugin adds the mountpoint to the client topic.
    emqx_config:put([authorization], Authz#{include_mountpoint => false}),
    ?assertMatch({stop, #{result := deny}}, Authorize(<<"offline/a">>)),
    %% With the option, the broker has already added the mountpoint.
    emqx_config:put([authorization], Authz#{include_mountpoint => true}),
    ?assertMatch({stop, #{result := deny}}, Authorize(<<"tenant/offline/a">>)).

-doc "Check that a failed start keeps the hooks and rejects managed QoS 1 publishes.".
t_start_failure(Config) ->
    %% Keep the hooks active while starting against an unreachable database port.
    Raw = ?config(raw, Config),
    Bad = bad_endpoint(Config, Raw#{<<"init_default_schema">> => false}),
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config), module = config_module(Config), old = Raw, new = Bad
        }
    ]),
    ?assertMatch({error, _}, emqx_omp:on_health_check(backend_id(Config), Bad)),
    %% Check that a failed publish neither disconnects nor routes the message.
    Topic = <<"offline/start-failure">>,
    ok = emqx:subscribe(Topic),
    emqx_common_test_helpers:on_exit(fun() -> emqx:unsubscribe(Topic) end),
    Pub = client(Config, <<"start-failure">>, []),
    ?assertMatch(
        {ok, #{reason_code := ?RC_IMPLEMENTATION_SPECIFIC_ERROR}},
        emqtt:publish(Pub, Topic, <<"lost">>, 1)
    ),
    ?assertEqual(pong, emqtt:ping(Pub)),
    ok = emqtt:disconnect(Pub),
    ?assertNotReceive({deliver, Topic, _}),
    ?assertNotReceive(#dispatch_info{info = #omp_live{}}),
    %% A later config change starts the backend.
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config), module = config_module(Config), old = Bad, new = Raw
        }
    ]),
    ?assertEqual(ok, emqx_omp:on_health_check(backend_id(Config), Raw)),
    ?assertEqual([], messages(Config, Topic)).

-doc "Check that stopping the backend stores and dispatches buffered messages once.".
t_writer_shutdown(Config) ->
    %% Buffer a message with flush timers beyond the test deadline.
    Raw = ?config(raw, Config),
    Writer = #{
        <<"pool_size">> => 1, <<"min_flush_timeout">> => 60000, <<"max_flush_timeout">> => 60000
    },
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config),
            module = config_module(Config),
            old = #{},
            new = Raw#{<<"async_batched">> => true, <<"writer">> => Writer}
        }
    ]),
    Topic = <<"offline/shutdown">>,
    ok = emqx:subscribe(Topic),
    emqx_common_test_helpers:on_exit(fun() -> emqx:unsubscribe(Topic) end),
    {ok, [persisted], _} = emqx_broker:publish2(
        emqx_message:make(<<"p">>, 1, Topic, <<"buffered">>)
    ),
    ?assertEqual([], messages(Config, Topic)),
    %% Stop the backend and verify one committed dispatch.
    ok = emqx_omp:stop(backend_id(Config)),
    ?assertEqual([{1, <<"buffered">>}], messages(Config, Topic)),
    ?assertReceive(#dispatch_info{
        topic = Topic, info = #omp_live{offset = 1, messages = [#message{payload = <<"buffered">>}]}
    }),
    ?assertNotReceive(#dispatch_info{info = #omp_live{}}).

-doc "Check that a writer crash counts buffered messages as failed and stores no batch twice.".
t_writer_crash(Config) ->
    %% Configure one writer to flush after two messages.
    Raw = ?config(raw, Config),
    Writer = #{
        <<"pool_size">> => 1,
        <<"min_flush_timeout">> => 60000,
        <<"max_flush_timeout">> => 60000,
        <<"flush_max_messages">> => 2
    },
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config),
            module = config_module(Config),
            old = #{},
            new = Raw#{<<"async_batched">> => true, <<"writer">> => Writer}
        }
    ]),
    %% The second append of the flush crashes the writer after the first one committed.
    Appends = counters:new(1, []),
    ok = meck:new(emqx_omp_store, [passthrough, no_link]),
    ok = meck:expect(emqx_omp_store, append_batch, fun(Namespace, Topic, Messages, PgConfig) ->
        counters:add(Appends, 1, 1),
        case counters:get(Appends, 1) of
            2 -> error(test_crash);
            _ -> meck:passthrough([Namespace, Topic, Messages, PgConfig])
        end
    end),
    Failed = write_failed(Config),
    %% Fill two topic batches and verify that the crash does not append either batch twice.
    {ok, [persisted], _} = emqx_broker:publish2(
        emqx_message:make(<<"p">>, 1, <<"offline/crash-a">>, <<"a">>)
    ),
    {ok, [persisted], _} = emqx_broker:publish2(
        emqx_message:make(<<"p">>, 2, <<"offline/crash-b">>, <<"b">>)
    ),
    ?retry(20, 100, ?assertEqual(Failed + 2, write_failed(Config))),
    Stored = messages(Config, <<"offline/crash-a">>) ++ messages(Config, <<"offline/crash-b">>),
    ?assertMatch([{1, _}], Stored).

-doc "Return how much each delivery counter grew since `Metrics0`.".
delivery_delta(Config, Metrics0) ->
    maps:map(fun(Name, Value) -> Value - maps:get(Name, Metrics0) end, delivery_metrics(Config)).

delivery_metrics(Config) ->
    maps:from_list([
        {Name, emqx_metrics_worker:get(?METRICS_WORKER, backend_id(Config), Name)}
     || Name <- [live_delivered, live_buffered, live_dropped, pages_read]
    ]).

write_failed(Config) ->
    emqx_metrics_worker:get(?METRICS_WORKER, backend_id(Config), write_failed).

-doc "Check that a takeover handler resumes from durable progress and keeps later delivery.".
t_takeover(Config) ->
    %% Leave two delivered messages unacknowledged in a persistent MQTT session.
    Topic = <<"offline/takeover">>,
    Session = [{clean_start, false}, {properties, #{'Session-Expiry-Interval' => 60}}],
    Sub0 = client(Config, <<"takeover">>, [{auto_ack, false} | Session]),
    unlink(Sub0),
    {ok, _, [1]} = emqtt:subscribe(Sub0, Topic, 1),
    append(Config, Topic, [<<"first">>, <<"second">>]),
    ?assertEqual([<<"first">>, <<"second">>], payloads(receive_messages(2))),
    %% Take over the session and acknowledge both replayed offsets before later delivery.
    Sub1 = client(Config, <<"takeover">>, Session),
    Replayed = payloads(receive_messages(4)),
    ?assertEqual([<<"first">>, <<"first">>, <<"second">>, <<"second">>], lists:sort(Replayed)),
    ?retry(50, 100, ?assertEqual(2, cursor(Config, <<"takeover">>, Topic))),
    append(Config, Topic, [<<"third">>]),
    ?assertEqual([<<"third">>], payloads(receive_messages(1))),
    ok = emqtt:disconnect(Sub1).

-doc "Check that live copies sent during takeover reach the client and acknowledge every offset.".
t_takeover_live(Config) ->
    %% Start a persistent subscriber and publish concurrently with its replacement connection.
    Topic = <<"offline/takeover-live">>,
    Session = [{clean_start, false}, {properties, #{'Session-Expiry-Interval' => 60}}],
    Sub0 = client(Config, <<"takeover-live">>, Session),
    unlink(Sub0),
    {ok, _, [1]} = emqtt:subscribe(Sub0, Topic, 1),
    Pub = client(Config, <<"takeover-pub">>, []),
    Parent = self(),
    spawn_link(fun() ->
        lists:foreach(
            fun(N) -> {ok, _} = emqtt:publish(Pub, Topic, integer_to_binary(N), 1) end,
            lists:seq(1, 30)
        ),
        Parent ! published
    end),
    Sub1 = client(Config, <<"takeover-live">>, Session),
    %% Wait for publishing and verify that takeover preserves every committed offset.
    receive
        published -> ok
    after 10000 -> ct:fail(publisher_timeout)
    end,
    ?retry(50, 100, ?assertEqual(30, cursor(Config, <<"takeover-live">>, Topic))),
    Received = [binary_to_integer(P) || P <- payloads(drain_messages())],
    %% Every offset reaches one of the clients, and the new handler acknowledges all of them.
    ?assertEqual(lists:seq(1, 30), lists:usort(Received)),
    ok = emqtt:disconnect(Sub1),
    ok = emqtt:disconnect(Pub).

-doc "Check that a request to a missing pool fails at once so the handler can retry.".
t_async_missing_pool(Config) ->
    %% Stop the pools, send a page read and check its immediate error callback.
    ok = emqx_omp:stop(backend_id(Config)),
    Callback = {erlang, send, [self()]},
    Ref = {?config(namespace, Config), <<"offline/missing">>, 1},
    ok = emqx_omp_store:page_async(key, Ref, 0, 1, Callback, ?config(parsed, Config)),
    ?assertReceive({error, no_such_pool}).

-doc "Check that a configuration reload keeps durable progress and resumes live delivery.".
t_reload(Config) ->
    %% Acknowledge one message before replacing the database pools.
    Topic = <<"offline/reload">>,
    Sub = client(Config, <<"reload">>, []),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, 1),
    append(Config, Topic, [<<"before">>]),
    ?assertEqual([<<"before">>], payloads(receive_messages(1))),
    ?retry(50, 100, ?assertEqual(1, cursor(Config, <<"reload">>, Topic))),
    %% Reload configuration and verify continued delivery through the recreated reader.
    Raw = ?config(raw, Config),
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config),
            module = config_module(Config),
            old = Raw,
            new = Raw#{<<"message_read_pool_size">> => 2}
        }
    ]),
    append(Config, Topic, [<<"after">>]),
    ?assertEqual([<<"after">>], payloads(receive_messages(1))),
    ?assertEqual(ok, emqx_omp:on_health_check(backend_id(Config), Raw)),
    ok = emqtt:disconnect(Sub).

-doc "Fail the plugin health check within the time limit when both SQL databases stall.".
t_health_check_timeout(Config) ->
    Raw = ?config(raw, Config),
    ok = meck:new(emqx_omp_store, [passthrough, no_link]),
    ok = meck:expect(emqx_omp_store, health, fun(_) -> timer:sleep(infinity) end),
    {Time, Result} = timer:tc(
        fun() ->
            emqx_offline_messages:health_check(#{<<"mysql">> => Raw, <<"postgresql">> => Raw})
        end,
        millisecond
    ),
    ?assertEqual(
        {error, <<"mysql health check timed out,postgresql health check timed out">>}, Result
    ),
    %% The checks run in parallel, so the time does not add up.
    ?assert(Time < 7000, Time).

-doc "Check that the HTTP publish handler reports a committed message as persisted.".
t_http_publish(Config) ->
    %% Publish through the HTTP handler and check the committed database row.
    Topic = <<"offline/http">>,
    ?assertMatch(
        {200, _},
        emqx_mgmt_api_publish:publish(
            post,
            #{body => #{<<"topic">> => Topic, <<"payload">> => <<"http">>, <<"qos">> => 1}}
        )
    ),
    ?assertEqual([{1, <<"http">>}], messages(Config, Topic)).

-doc "Check that managed subscriptions from durable sessions are denied.".
t_durable_session_policy(_Config) ->
    %% Reject a durable session's managed-topic subscription.
    ClientInfo = #{clientid => <<"durable">>, protocol => mqtt},
    ok = emqx_omp:on_session(ClientInfo, #{impl => emqx_persistent_session_ds}),
    ?assertMatch(
        {stop, #{result := deny}},
        emqx_omp:on_authorize(
            ClientInfo,
            #{action_type => subscribe, qos => 1},
            <<"offline/durable">>,
            #{result => allow}
        )
    ),
    ok = emqx_omp:on_session(ClientInfo, #{impl => emqx_session_mem}),
    %% Allow the same subscription after selecting an in-memory session.
    ?assertMatch(
        {ok, #{result := allow}},
        emqx_omp:on_authorize(
            ClientInfo,
            #{action_type => subscribe, qos => 1},
            <<"offline/durable">>,
            #{result => allow}
        )
    ).

-doc "Check that managed subscriptions from gateways are denied without caching the denial.".
t_gateway_policy(_Config) ->
    %% Reject each gateway protocol even when the session implementation is in memory.
    ok = emqx_omp:on_session(#{}, #{impl => emqx_session_mem}),
    lists:foreach(
        fun(Protocol) ->
            ?assertMatch(
                {stop, #{result := deny, is_cacheable := false}},
                emqx_omp:on_authorize(
                    #{protocol => Protocol},
                    #{action_type => subscribe, qos => 1},
                    <<"offline/gateway">>,
                    #{result => allow}
                )
            )
        end,
        [stomp, mqttsn, coap, nats]
    ).

-doc "Check that one retention run removes an expired prefix larger than one SQL batch.".
t_retention_batches(Config) ->
    %% Store more than two cleanup batches and retain only the last two messages.
    Topic = <<"offline/retention-batches">>,
    append(Config, Topic, lists:duplicate(2100, <<"payload">>)),
    Raw = ?config(raw, Config),
    Retention = #{<<"max_messages">> => 2, <<"interval">> => 100},
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config),
            module = config_module(Config),
            old = Raw,
            new = Raw#{<<"retention">> => Retention}
        }
    ]),
    ?retry(50, 100, ?assertEqual([2099, 2100], [N || {N, _} <- messages(Config, Topic)])).

-doc "Check that one cleanup cycle trims every topic when the topics take several batches.".
t_cleanup_batches(Config) ->
    %% Store two messages in each of five topics, and ask for two topics per cleanup batch.
    Topics = [<<"offline/batch/", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 5)],
    lists:foreach(fun(Topic) -> append(Config, Topic, [<<"old">>, <<"new">>]) end, Topics),
    ok = meck:new(emqx_omp_maintenance, [passthrough, no_link]),
    ok = meck:expect(emqx_omp_maintenance, cleanup_batch_limit, fun() -> 2 end),
    %% Keep one message per topic and run the cleanup often.
    restart_with(Config, #{<<"retention">> => #{<<"max_messages">> => 1, <<"interval">> => 100}}),
    lists:foreach(
        fun(Topic) ->
            ?retry(100, 50, ?assertEqual([{2, <<"new">>}], messages(Config, Topic)))
        end,
        Topics
    ).

-doc "Check that age retention removes the expired prefix and stops at the first recent row.".
t_age_retention(Config) ->
    Backend = ?config(backend, Config),
    %% Store recent and expired rows with publish times out of offset order.
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    Topic = <<"offline/age">>,
    Now = erlang:system_time(millisecond),
    Messages = [
        emqx_omp_store:encode(
            published_at(emqx_message:make(<<"p">>, 1, Topic, integer_to_binary(N)), T)
        )
     || {N, T} <- [{1, Now - 10000}, {2, Now}, {3, Now - 10000}, {4, Now}]
    ],
    {ok, {Id, 1}} = Backend:append(Conn, Namespace, Topic, Messages),
    %% Remove only the expired prefix and stop at the first recent row.
    Ref = {Namespace, Topic, Id},
    {ok, Cutoff} = Backend:age_cutoff(Conn, Ref, 5, Now - 5000),
    ?assertEqual(2, Cutoff),
    {ok, 1} = Backend:trim(Conn, Ref, Cutoff, 1000),
    ?assertEqual([2, 3, 4], [N || {N, _} <- messages(Config, Topic)]),
    ?assertEqual({ok, 5}, Backend:age_cutoff(Conn, Ref, 5, Now + 5000)).

published_at(Msg, Timestamp) ->
    Msg#message{timestamp = Timestamp}.

-doc "Check that replay keeps offset order under an MQTT receive maximum of one.".
t_inflight_backpressure(Config) ->
    %% Set receive maximum one and append three messages for replay.
    Topic = <<"offline/inflight">>,
    Sub = client(Config, <<"inflight">>, [
        {auto_ack, false}, {properties, #{'Receive-Maximum' => 1}}
    ]),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, 1),
    append(Config, Topic, [<<"first">>, <<"second">>, <<"third">>]),
    receive_acked(Sub, [<<"first">>, <<"second">>, <<"third">>]),
    %% Live copies without demand are dropped and read from the database after each ack.
    Pub = client(Config, <<"inflight-pub">>, []),
    {ok, _} = emqtt:publish(Pub, Topic, <<"fourth">>, 1),
    {ok, _} = emqtt:publish(Pub, Topic, <<"fifth">>, 1),
    receive_acked(Sub, [<<"fourth">>, <<"fifth">>]),
    ?retry(50, 100, ?assertEqual(5, cursor(Config, <<"inflight">>, Topic))),
    ok = emqtt:disconnect(Sub).

-doc "Check that the delivery rate limit cannot advance the cursor past unsent messages.".
t_rate_backpressure(Config) ->
    %% Limit the listener to one delivery so later replay rows remain unsettled.
    {ok, _} = emqx:update_config(
        [listeners, tcp, default],
        {update, #{<<"delivery_messages_rate">> => <<"1/1h">>}}
    ),
    emqx_common_test_helpers:on_exit(fun() ->
        emqx:update_config(
            [listeners, tcp, default],
            {update, #{<<"delivery_messages_rate">> => <<"infinity">>}}
        )
    end),
    Topic = <<"offline/rate">>,
    Sub = client(Config, <<"rate">>, []),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, 1),
    append(Config, Topic, [<<"first">>, <<"second">>, <<"third">>]),
    ?assertEqual([<<"first">>], payloads(receive_messages(1))),
    no_messages(),
    ?retry(50, 100, ?assertEqual(1, cursor(Config, <<"rate">>, Topic))),
    ok = emqtt:disconnect(Sub),
    {ok, _} = emqx:update_config(
        [listeners, tcp, default],
        {update, #{<<"delivery_messages_rate">> => <<"infinity">>}}
    ),
    %% Reconnect without the rate limit and replay the messages left unsettled.
    Resumed = client(Config, <<"rate">>, []),
    ?assertEqual([<<"second">>, <<"third">>], payloads(receive_messages(2))),
    ok = emqtt:disconnect(Resumed).

-doc "Check that cleanup does not remove another namespace's messages or subscriptions.".
t_retention_namespace(Config) ->
    Backend = ?config(backend, Config),
    %% Store independent history and a subscription in another namespace.
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    Topic = <<"offline/namespaces">>,
    OtherNamespace = <<Namespace/binary, "-other">>,
    OtherConfig = [{namespace, OtherNamespace} | Config],
    append(Config, Topic, [<<"one">>, <<"two">>]),
    append(OtherConfig, Topic, [<<"other-one">>, <<"other-two">>]),
    {ok, _} = Backend:subscribe(
        Conn, OtherNamespace, <<"other">>, Topic, #{qos => 1}, earliest
    ),
    %% Clean the current namespace and check that the other namespace is unaffected.
    [{{Namespace, Topic, _} = Ref, 3, _IsExpired}] = all_topics(Config, Namespace),
    {ok, 1} = Backend:trim(Conn, Ref, 2, 1000),
    ?assertEqual([{2, <<"two">>}], messages(Config, Topic)),
    ?assertEqual([{1, <<"other-one">>}, {2, <<"other-two">>}], messages(OtherConfig, Topic)),
    ?assertEqual(0, cursor(OtherConfig, <<"other">>, Topic)).

cluster_delivered_apply_changes(#{clientid := <<"cluster-sub">>}, Msg, Parent) ->
    Parent ! {cluster_delivered, emqx_message:get_header(omp_position, Msg)},
    ok;
cluster_delivered_apply_changes(_ClientInfo, _Msg, _Parent) ->
    ok.

-doc "Check that the mailbox limit still shuts down a stalled managed-topic subscriber.".
t_mailbox_overload(Config) ->
    %% Suspend a caught-up channel with a low mailbox shutdown limit.
    Topic = <<"offline/overload">>,
    Policy = emqx_config:get_zone_conf(default, [force_shutdown]),
    ok = emqx_config:put_zone_conf(default, [force_shutdown], Policy#{max_mailbox_size := 20}),
    emqx_common_test_helpers:on_exit(fun() ->
        emqx_config:put_zone_conf(default, [force_shutdown], Policy)
    end),
    Sub = client(Config, <<"overload">>, []),
    unlink(Sub),
    ?assertWaitEvent(
        emqtt:subscribe(Sub, Topic, 1),
        #{?snk_kind := omp_page, clientid := <<"overload">>, dirty := false},
        5000
    ),
    [Channel] = emqx_cm:lookup_channels(<<"overload">>),
    Monitor = monitor(process, Channel),
    ok = sys:suspend(Channel),
    emqx_common_test_helpers:on_exit(fun() -> catch sys:resume(Channel) end),
    %% The passive-socket boundary checks overload before the queued copies run.
    Channel ! {tcp_passive, undefined},
    lists:foreach(
        fun(_) ->
            {ok, [persisted], _} = emqx_broker:publish2(
                emqx_message:make(<<"p">>, 1, Topic, <<"queued">>)
            )
        end,
        lists:seq(1, 100)
    ),
    {message_queue_len, QueueLength} = process_info(Channel, message_queue_len),
    ?assert(QueueLength >= 100),
    ?assertWaitEvent(
        sys:resume(Channel),
        #{?snk_kind := check_oom_shutdown, shutdown := #{reason := mailbox_overflow}},
        5000
    ),
    receive
        {'DOWN', Monitor, process, Channel, _} -> ok
    after 5000 -> ct:fail(channel_still_running)
    end,
    ?assertEqual(100, length(messages(Config, Topic))).

-doc "Deliver live copies that arrive out of order in offset order without a database read.".
t_live_reorder(Config) ->
    restart_with(Config, #{
        <<"read">> => #{<<"reorder_timeout">> => 5000, <<"idle_poll_interval">> => 60000}
    }),
    Topic = <<"offline/reorder">>,
    Sub = client(Config, <<"reorder">>, []),
    subscribe_caught_up(Sub, <<"reorder">>, Topic),
    _ = snabbkaffe:collect_trace(),
    Metrics0 = delivery_metrics(Config),
    %% Hold the live copy of offset 1 until the copy of offset 2 has been sent.
    ?force_ordering(
        #{?snk_kind := omp_dispatch, offset := 2, ?snk_span := {complete, _}},
        #{?snk_kind := omp_dispatch, offset := 1, ?snk_span := start}
    ),
    Pub1 = client(Config, <<"reorder-pub1">>, []),
    Pub2 = client(Config, <<"reorder-pub2">>, []),
    ok = emqtt:publish_async(Pub1, Topic, <<"1">>, 1, {fun(_) -> ok end, []}),
    ?retry(20, 100, ?assertMatch([_], messages(Config, Topic))),
    {ok, _} = emqtt:publish(Pub2, Topic, <<"2">>, 1),
    ?assertEqual([<<"1">>, <<"2">>], payloads(receive_messages(2))),
    ?assertEqual([], ?of_kind(omp_read_page, snabbkaffe:collect_trace())),
    %% The copy of offset 2 waited in the buffer, and both copies were delivered live.
    ?assertEqual(
        #{live_delivered => 2, live_buffered => 1, live_dropped => 0, pages_read => 0},
        delivery_delta(Config, Metrics0)
    ).

-doc "Read a lost live copy from the database after the reorder timeout.".
t_live_gap(Config) ->
    restart_with(Config, #{<<"read">> => #{<<"idle_poll_interval">> => 60000}}),
    Topic = <<"offline/gap">>,
    Sub = client(Config, <<"gap">>, []),
    subscribe_caught_up(Sub, <<"gap">>, Topic),
    Metrics0 = delivery_metrics(Config),
    Pub = client(Config, <<"gap-pub">>, []),
    ok = meck:new(emqx_omp_store, [passthrough, no_link]),
    ok = meck:expect(emqx_omp_store, dispatch, fun(_Msg, _Identity, _Offset) -> ok end),
    {ok, _} = emqtt:publish(Pub, Topic, <<"1">>, 1),
    ok = meck:delete(emqx_omp_store, dispatch, 3),
    {ok, _} = emqtt:publish(Pub, Topic, <<"2">>, 1),
    ?assertEqual([<<"1">>, <<"2">>], payloads(receive_messages(2))),
    %% The copy of offset 2 waited in the buffer, and one page read returned both messages.
    ?assertEqual(
        #{live_delivered => 0, live_buffered => 1, live_dropped => 0, pages_read => 1},
        delivery_delta(Config, Metrics0)
    ).

-doc "Drop a live copy too far ahead of the cursor and read the missing messages from the database.".
t_live_gap_dropped(Config) ->
    restart_with(Config, #{
        <<"read">> => #{<<"reorder_max_distance">> => 1, <<"idle_poll_interval">> => 60000}
    }),
    Topic = <<"offline/gap-dropped">>,
    Sub = client(Config, <<"gap-dropped">>, []),
    subscribe_caught_up(Sub, <<"gap-dropped">>, Topic),
    Metrics0 = delivery_metrics(Config),
    %% Lose the live copies of offsets 1 and 2. On one node with single-message batches the
    %% window is two offsets, so offset 3 is beyond it.
    Pub = client(Config, <<"gap-dropped-pub">>, []),
    ok = meck:new(emqx_omp_store, [passthrough, no_link]),
    ok = meck:expect(emqx_omp_store, dispatch, fun(_Msg, _Identity, _Offset) -> ok end),
    {ok, _} = emqtt:publish(Pub, Topic, <<"1">>, 1),
    {ok, _} = emqtt:publish(Pub, Topic, <<"2">>, 1),
    ok = meck:delete(emqx_omp_store, dispatch, 3),
    {ok, _} = emqtt:publish(Pub, Topic, <<"3">>, 1),
    ?assertEqual([<<"1">>, <<"2">>, <<"3">>], payloads(receive_messages(3))),
    %% The copy of offset 3 was dropped, and one page read returned all three messages.
    ?assertEqual(
        #{live_delivered => 0, live_buffered => 0, live_dropped => 1, pages_read => 1},
        delivery_delta(Config, Metrics0)
    ).

-doc "Keep a live copy that arrives during a page read and deliver it after the page.".
t_read_overlap(Config) ->
    restart_with(Config, #{
        <<"read">> => #{
            <<"page_max_messages">> => 2,
            <<"reorder_timeout">> => 5000,
            <<"idle_poll_interval">> => 60000
        }
    }),
    Topic = <<"offline/overlap">>,
    subscribe_earliest(Config, <<"overlap">>, Topic),
    append(Config, Topic, [<<"1">>, <<"2">>]),
    %% Hold the page read until the live copy of offset 3 has been sent.
    ?force_ordering(
        #{?snk_kind := omp_dispatch, offset := 3, ?snk_span := {complete, _}},
        #{?snk_kind := omp_statement, statement := page}
    ),
    _Sub = client(Config, <<"overlap">>, []),
    {ok, _} = ?block_until(#{?snk_kind := omp_read_page}),
    Pub = client(Config, <<"overlap-pub">>, []),
    {ok, _} = emqtt:publish(Pub, Topic, <<"3">>, 1),
    ?assertEqual([<<"1">>, <<"2">>, <<"3">>], payloads(receive_messages(3))),
    no_messages(),
    %% The page ends at offset 2 and the buffered copy delivers offset 3 without another read.
    ?assertMatch([_], ?of_kind(omp_read_page, snabbkaffe:collect_trace())).

-doc "Retry failed page reads with a delay that doubles up to the idle poll interval.".
t_read_retry(Config) ->
    restart_with(Config, #{<<"read">> => #{<<"idle_poll_interval">> => 2000}}),
    Topic = <<"offline/retry">>,
    subscribe_earliest(Config, <<"retry">>, Topic),
    append(Config, Topic, [<<"1">>]),
    ?inject_crash(
        #{?snk_kind := omp_statement, statement := page},
        snabbkaffe_nemesis:recover_after(3)
    ),
    _Sub = client(Config, <<"retry">>, []),
    ?assertEqual([<<"1">>], payloads(receive_messages(1))),
    Delays = [Delay || #{timeout := Delay} <- ?of_kind(omp_retry, snabbkaffe:collect_trace())],
    %% Each delay has jitter of +-50%.
    ?assertEqual(3, length(Delays)),
    lists:foreach(
        fun({Delay, Base}) -> ?assert(Delay >= Base div 2 andalso Delay =< Base * 3 div 2) end,
        lists:zip(Delays, [1000, 2000, 2000])
    ).

-doc "Deliver an async batch larger than the receive maximum in order and exactly once.".
t_live_batch_demand(Config) ->
    restart_with(Config, #{
        <<"async_batched">> => true,
        <<"writer">> => #{
            <<"pool_size">> => 1,
            <<"min_flush_timeout">> => 10000,
            <<"max_flush_timeout">> => 10000,
            <<"flush_max_messages">> => 5
        },
        %% No idle polls, so that every database read is a recovery.
        <<"read">> => #{<<"idle_poll_interval">> => 60000}
    }),
    Topic = <<"offline/batch-demand">>,
    Sub = client(Config, <<"batch-demand">>, [
        {auto_ack, false}, {properties, #{'Receive-Maximum' => 1}}
    ]),
    subscribe_caught_up(Sub, <<"batch-demand">>, Topic),
    Metrics0 = delivery_metrics(Config),
    Pub = client(Config, <<"batch-demand-pub">>, []),
    Payloads = [integer_to_binary(N) || N <- lists:seq(1, 5)],
    lists:foreach(fun(Payload) -> {ok, _} = emqtt:publish(Pub, Topic, Payload, 1) end, Payloads),
    receive_acked(Sub, Payloads),
    %% The whole batch was delivered live, although the client takes one message at a time.
    ?assertEqual(
        #{live_delivered => 5, live_buffered => 0, live_dropped => 0, pages_read => 0},
        delivery_delta(Config, Metrics0)
    ).

-doc "Deliver an async batch larger than the ExtSub demand live, without dropping copies.".
t_live_batch_over_demand(Config) ->
    %% Commit 150 messages as one batch, more than the ExtSub demand of 100 messages.
    restart_with(Config, #{
        <<"async_batched">> => true,
        <<"writer">> => #{
            <<"pool_size">> => 1,
            <<"min_flush_timeout">> => 10000,
            <<"max_flush_timeout">> => 10000,
            <<"flush_max_messages">> => 150
        },
        %% No idle polls, so that every database read is a recovery.
        <<"read">> => #{<<"idle_poll_interval">> => 60000}
    }),
    Topic = <<"offline/batch-over-demand">>,
    Sub = client(Config, <<"batch-over-demand">>, []),
    subscribe_caught_up(Sub, <<"batch-over-demand">>, Topic),
    Metrics0 = delivery_metrics(Config),
    Pub = client(Config, <<"batch-over-demand-pub">>, []),
    Payloads = [integer_to_binary(N) || N <- lists:seq(1, 150)],
    lists:foreach(fun(Payload) -> {ok, _} = emqtt:publish(Pub, Topic, Payload, 1) end, Payloads),
    ?assertEqual(Payloads, payloads(receive_messages(150))),
    %% Every copy of the batch was delivered live.
    ?assertEqual(
        #{live_delivered => 150, live_buffered => 0, live_dropped => 0, pages_read => 0},
        delivery_delta(Config, Metrics0)
    ).

-doc "Keep a live batch from another node that arrives early and deliver both batches live.".
t_live_batch_reorder(Config) ->
    %% A window of three batches, as on three nodes.
    ok = meck:new(emqx_omp_extsub, [passthrough, no_link]),
    ok = meck:expect(emqx_omp_extsub, node_count, fun() -> 3 end),
    restart_with(Config, #{
        <<"read">> => #{<<"reorder_timeout">> => 5000, <<"idle_poll_interval">> => 60000}
    }),
    Topic = <<"offline/batch-reorder">>,
    Sub = client(Config, <<"batch-reorder">>, []),
    subscribe_caught_up(Sub, <<"batch-reorder">>, Topic),
    _ = snabbkaffe:collect_trace(),
    Metrics0 = delivery_metrics(Config),
    %% Store two batches of 40 messages and send their live copies in reverse order.
    {Batch1, Batch2} = lists:split(40, [integer_to_binary(N) || N <- lists:seq(1, 80)]),
    {Identity, 1} = store_batch(Config, Topic, Batch1),
    {Identity, 41} = store_batch(Config, Topic, Batch2),
    ok = emqx_omp_store:dispatch(live_messages(Topic, Batch2), Identity, 41),
    ok = emqx_omp_store:dispatch(live_messages(Topic, Batch1), Identity, 1),
    ?assertEqual(Batch1 ++ Batch2, payloads(receive_messages(80))),
    ?assertEqual([], ?of_kind(omp_read_page, snabbkaffe:collect_trace())),
    %% The second batch waited in the buffer.
    ?assertEqual(
        #{live_delivered => 80, live_buffered => 40, live_dropped => 0, pages_read => 0},
        delivery_delta(Config, Metrics0)
    ).

-doc "Read from the database when an early live batch ends beyond the reorder window.".
t_live_batch_beyond_window(Config) ->
    %% On one node the window covers two batches of 40 messages.
    restart_with(Config, #{
        <<"read">> => #{<<"reorder_timeout">> => 5000, <<"idle_poll_interval">> => 60000}
    }),
    Topic = <<"offline/batch-beyond-window">>,
    Sub = client(Config, <<"batch-beyond-window">>, []),
    subscribe_caught_up(Sub, <<"batch-beyond-window">>, Topic),
    Metrics0 = delivery_metrics(Config),
    %% Store three batches and send only the live copies of the third one.
    Payloads = [integer_to_binary(N) || N <- lists:seq(1, 120)],
    {Batch1, Rest} = lists:split(40, Payloads),
    {Batch2, Batch3} = lists:split(40, Rest),
    {Identity, 1} = store_batch(Config, Topic, Batch1),
    {Identity, 41} = store_batch(Config, Topic, Batch2),
    {Identity, 81} = store_batch(Config, Topic, Batch3),
    ok = emqx_omp_store:dispatch(live_messages(Topic, Batch3), Identity, 81),
    ?assertEqual(Payloads, payloads(receive_messages(120))),
    %% The early batch was dropped, and two pages of 100 messages returned all of them.
    ?assertEqual(
        #{live_delivered => 0, live_buffered => 0, live_dropped => 40, pages_read => 2},
        delivery_delta(Config, Metrics0)
    ).

-doc """
Switch a slow subscriber to database reads on each publish burst and back to live delivery
after it catches up, six times in a row.
""".
t_slow_client_bursts(Config) ->
    %% Asynchronous writes, so that a burst is faster than the client on every backend, in
    %% batches of 20. No idle polls, so that every database read is a recovery.
    restart_with(Config, #{
        <<"async_batched">> => true,
        <<"writer">> => #{<<"pool_size">> => 1, <<"flush_max_messages">> => 20},
        <<"read">> => #{<<"page_max_messages">> => 100, <<"idle_poll_interval">> => 60000}
    }),
    Topic = <<"offline/slow-bursts">>,
    Sub = client(Config, <<"slow-bursts">>, [{auto_ack, false}]),
    subscribe_caught_up(Sub, <<"slow-bursts">>, Topic),
    Pub = client(Config, <<"slow-bursts-pub">>, []),
    lists:foreach(
        fun(Cycle) ->
            Base = (Cycle - 1) * 310,
            %% A burst faster than the client: the reader drops live copies and reads the
            %% messages from the database while the client acknowledges.
            Burst = [integer_to_binary(N) || N <- lists:seq(Base + 1, Base + 300)],
            Metrics0 = delivery_metrics(Config),
            Parent = self(),
            spawn_link(fun() ->
                lists:foreach(fun(P) -> {ok, _} = emqtt:publish(Pub, Topic, P, 1) end, Burst),
                Parent ! {burst_published, Cycle}
            end),
            ?assertEqual(Burst, receive_slowly(Sub, 300)),
            ?assertReceive({burst_published, Cycle}, 5000),
            #{live_dropped := Dropped, pages_read := Pages} = delivery_delta(Config, Metrics0),
            ?assert(Dropped > 0, #{cycle => Cycle}),
            ?assert(Pages > 0, #{cycle => Cycle}),
            %% A trickle slower than the client after the catch-up is delivered live.
            Trickle = [integer_to_binary(N) || N <- lists:seq(Base + 301, Base + 310)],
            Metrics1 = delivery_metrics(Config),
            lists:foreach(
                fun(P) ->
                    {ok, _} = emqtt:publish(Pub, Topic, P, 1),
                    ?assertEqual([P], receive_slowly(Sub, 1)),
                    timer:sleep(100)
                end,
                Trickle
            ),
            ?assertEqual(
                #{live_delivered => 10, live_buffered => 0, live_dropped => 0, pages_read => 0},
                delivery_delta(Config, Metrics1),
                #{cycle => Cycle}
            )
        end,
        lists:seq(1, 6)
    ).

-doc "Reject overlapping backend ownership without restarting the running PostgreSQL backend.".
t_backend_overlap(Config) ->
    Raw = ?config(raw, Config),
    Id = backend_id(Config),
    Key = atom_to_binary(Id),
    OtherKey = atom_to_binary(other_backend(Config)),
    Before = emqx_omp:config(Id),
    lists:foreach(
        fun(Filter) ->
            ?assertMatch(
                {error, {overlapping_backend_topics, [_ | _]}},
                emqx_offline_messages:on_config_changed(#{Key => Raw}, #{
                    Key => Raw,
                    OtherKey => #{<<"enable">> => true, <<"topics">> => [Filter]}
                })
            ),
            ?assertEqual(Before, emqx_omp:config(Id))
        end,
        [<<"offline/#">>, <<"offline/+">>, <<"offline/exact">>, <<"#">>]
    ).

-doc "Keep backend-scoped pools, writers and readers independent when one runtime stops.".
t_backend_runtime_isolation(Config) ->
    %% Use the same SQL adapter for both identities to isolate runtime behavior from SQL dialects.
    Parsed = ?config(parsed, Config),
    OtherId = other_backend(Config),
    Other = Parsed#{
        backend_id := OtherId,
        topics := [<<"other/#">>],
        instance := make_ref(),
        async_batched := true
    },
    ok = emqx_omp:start(Other),
    emqx_common_test_helpers:on_exit(fun() -> emqx_omp:stop(OtherId) end),
    ?assertNotEqual(
        emqx_omp_store:pool(message_read, Parsed), emqx_omp_store:pool(message_read, Other)
    ),
    Sub = client(Config, <<"isolated-sub">>, []),
    {ok, _, [1]} = emqtt:subscribe(Sub, <<"other/topic">>, 1),
    Pub = client(Config, <<"isolated-pub">>, []),
    {ok, _} = emqtt:publish(Pub, <<"other/topic">>, <<"before">>, 1),
    ?assertEqual([<<"before">>], payloads(receive_messages(1))),
    ok = emqx_omp:stop(backend_id(Config)),
    ?assertEqual(Other, emqx_omp:config(OtherId)),
    {ok, _} = emqtt:publish(Pub, <<"other/topic">>, <<"after">>, 1),
    ?assertEqual([<<"after">>], payloads(receive_messages(1))),
    ok = emqtt:disconnect(Sub),
    ok = emqtt:disconnect(Pub).

client(Config, Id, Options) ->
    {ok, Client} = emqtt:start_link(
        proplists:delete(proto_ver, Options) ++
            [
                {clientid, Id},
                {host, "127.0.0.1"},
                {port, ?config(port, Config)},
                {proto_ver, proplists:get_value(proto_ver, Options, v5)}
            ]
    ),
    {ok, _} = emqtt:connect(Client),
    emqx_common_test_helpers:on_exit(fun() -> catch emqtt:stop(Client) end),
    Client.

append(Config, Topic, Payloads) ->
    {ok, _} = store_append(?config(db, Config), Config, Topic, Payloads),
    ok.

-doc "Store a batch without live copies and return its live identity and first offset.".
store_batch(Config, Topic, Payloads) ->
    {ok, {Id, Offset}} = store_append(?config(db, Config), Config, Topic, Payloads),
    {{{backend_id(Config), ?config(namespace, Config)}, Id}, Offset}.

live_messages(Topic, Payloads) ->
    [emqx_message:make(<<"publisher">>, 1, Topic, Payload) || Payload <- Payloads].

store_append(Conn, Config, Topic, Payloads) ->
    Backend = ?config(backend, Config),
    Messages = [
        emqx_omp_store:encode(emqx_message:make(<<"publisher">>, 1, Topic, Payload))
     || Payload <- Payloads
    ],
    Backend:append(Conn, ?config(namespace, Config), Topic, Messages).

receive_messages(0) ->
    [];
receive_messages(N) ->
    receive
        {publish, Message} -> [Message | receive_messages(N - 1)]
    after 10000 -> ct:fail({missing_messages, N})
    end.

drain_messages() ->
    receive
        {publish, Message} -> [Message | drain_messages()]
    after 500 -> []
    end.

payloads(Messages) -> [Payload || #{payload := Payload} <- Messages].

-doc "Restart the backend of the test case with changed raw configuration fields.".
restart_with(Config, Changes) ->
    ok = emqx_omp:start(parse(backend_id(Config), maps:merge(?config(raw, Config), Changes))).

-doc "Subscribe and wait until the reader has read up to the end of the topic.".
subscribe_caught_up(Client, ClientId, Topic) ->
    ?assertWaitEvent(
        emqtt:subscribe(Client, Topic, 1),
        #{?snk_kind := omp_page, clientid := ClientId, dirty := false},
        5000
    ).

-doc "Store a subscription from the earliest offset, which the client restores on connect.".
subscribe_earliest(Config, ClientId, Topic) ->
    Backend = ?config(backend, Config),
    {ok, _} = Backend:subscribe(
        ?config(db, Config), ?config(namespace, Config), ClientId, Topic, #{qos => 1}, earliest
    ),
    ok.

-doc "Receive `N` messages and acknowledge each 10 ms after it arrives, like a slow client.".
receive_slowly(_Sub, 0) ->
    [];
receive_slowly(Sub, N) ->
    receive
        {publish, #{payload := Payload, packet_id := PacketId}} ->
            timer:sleep(10),
            ok = emqtt:puback(Sub, PacketId),
            [Payload | receive_slowly(Sub, N - 1)]
    after 10000 -> ct:fail({missing_messages, N})
    end.

-doc "Receive the payloads one at a time and acknowledge each before the next can arrive.".
receive_acked(Sub, Payloads) ->
    lists:foreach(
        fun(Payload) ->
            [#{payload := Received, packet_id := PacketId}] = receive_messages(1),
            ?assertEqual(Payload, Received),
            no_messages(),
            emqtt:puback(Sub, PacketId)
        end,
        Payloads
    ).

no_messages() ->
    receive
        {publish, Msg} -> ct:fail({unexpected_publish, Msg})
    after 150 -> ok
    end.

-doc "Check that count and byte thresholds flush async batches and dispatch each as one term.".
t_async_threshold_payloads(Config) ->
    lists:foreach(
        fun(#{name := Name, count := Count, bytes := Bytes}) ->
            %% Keep timers beyond the test deadline so only the size threshold can flush.
            Raw = ?config(raw, Config),
            Writer = #{
                <<"pool_size">> => 1,
                <<"min_flush_timeout">> => 10000,
                <<"max_flush_timeout">> => 10000,
                <<"flush_max_messages">> => Count,
                <<"flush_max_bytes">> => Bytes
            },
            ok = emqx_omp:apply_changes([
                #config_change{
                    id = backend_id(Config),
                    module = config_module(Config),
                    old = #{},
                    new = Raw#{<<"async_batched">> => true, <<"writer">> => Writer}
                }
            ]),
            Pub = client(Config, Name, []),
            Topic = <<"offline/", Name/binary>>,
            ok = emqx:subscribe(Topic),
            %% Acknowledge both publish QoS levels before dispatching their single topic batch.
            {ok, _} = emqtt:publish(Pub, Topic, <<"abc">>, 1),
            ?assertEqual([], messages(Config, Topic)),
            {ok, _} = emqtt:publish(Pub, Topic, <<"def">>, 2),
            ?retry(
                20, 100, ?assertEqual([{1, <<"abc">>}, {2, <<"def">>}], messages(Config, Topic))
            ),
            ?assertReceive(
                #dispatch_info{
                    topic = Topic,
                    info = #omp_live{
                        offset = 1,
                        messages = [
                            #message{payload = <<"abc">>}, #message{payload = <<"def">>}
                        ]
                    }
                }
            ),
            ?assertNotReceive(#dispatch_info{info = #omp_live{}}),
            ok = emqx:unsubscribe(Topic),
            ok = emqtt:disconnect(Pub)
        end,
        [
            #{name => <<"count">>, count => 2, bytes => 10000},
            #{name => <<"bytes">>, count => 100, bytes => 6}
        ]
    ).

-doc "Check cross-node live dispatch and ordered delivery with publishers on two nodes.".
t_cluster_apply_changes(Config) ->
    %% Start two broker nodes with the same SQL namespace and live-delivery hooks.
    Apps = [
        {emqx_conf, #{config => #{authorization => #{no_match => allow}}}},
        emqx,
        emqx_extsub,
        emqx_offline_messages
    ],
    Nodes =
        [Node0, Node1] = emqx_cth_cluster:start(
            [{omp_pg_0, #{apps => Apps}}, {omp_pg_1, #{apps => Apps}}],
            #{work_dir => emqx_cth_suite:work_dir(?FUNCTION_NAME, Config)}
        ),
    emqx_common_test_helpers:on_exit(fun() -> emqx_cth_cluster:stop(Nodes) end),
    Raw = ?config(raw, Config),
    Read = #{<<"page_max_messages">> => 2, <<"idle_poll_interval">> => 60000},
    lists:foreach(
        fun(Node) ->
            ok = rpc:call(Node, emqx_omp, apply_changes, [
                [
                    #config_change{
                        id = backend_id(Config),
                        module = config_module(Config),
                        old = #{},
                        new = Raw#{<<"read">> => Read}
                    }
                ]
            ]),
            ok = rpc:call(
                Node,
                emqx_hooks,
                put,
                ['message.delivered', {?MODULE, cluster_delivered_apply_changes, [self()]}, 0]
            )
        end,
        Nodes
    ),
    Config0 = [{port, emqx_cth_cluster:get_tcp_mqtt_port(Node0)} | Config],
    %% Subscribe on the second node and check a remote publish without recovery reads.
    Config1 = [{port, emqx_cth_cluster:get_tcp_mqtt_port(Node1)} | Config],
    Topic = <<"offline/cluster">>,
    Sub = client(Config1, <<"cluster-sub">>, []),
    ?assertWaitEvent(
        emqtt:subscribe(Sub, Topic, 1),
        #{?snk_kind := omp_page, clientid := <<"cluster-sub">>, dirty := false},
        5000
    ),
    ok = emqx_cth_cluster:sync_routes(Nodes),
    _ = snabbkaffe:collect_trace(),
    Pub0 = client(Config0, <<"cluster-pub0">>, []),
    Pub1 = client(Config1, <<"cluster-pub1">>, []),
    {ok, _} = emqtt:publish(Pub0, Topic, <<"remote">>, 1),
    ?assertEqual([<<"remote">>], payloads(receive_messages(1))),
    receive
        {cluster_delivered, {_, _, 1}} -> ok
    after 5000 -> ct:fail(missing_remote_position)
    end,
    ?assertEqual([], ?of_kind(omp_read_page, snabbkaffe:collect_trace())),
    %% Publish concurrently on both nodes and compare delivery order with database offsets.
    Parent = self(),
    lists:foreach(
        fun({Pub, Prefix}) ->
            spawn_link(fun() ->
                lists:foreach(
                    fun(N) ->
                        {ok, _} = emqtt:publish(
                            Pub, Topic, <<Prefix/binary, (integer_to_binary(N))/binary>>, 1
                        )
                    end,
                    lists:seq(1, 20)
                ),
                Parent ! {publisher_done, Pub}
            end)
        end,
        [{Pub0, <<"a">>}, {Pub1, <<"b">>}]
    ),
    Received = payloads(receive_messages(40)),
    lists:foreach(
        fun(Pub) ->
            receive
                {publisher_done, Pub} -> ok
            after 5000 -> ct:fail(publisher_timeout)
            end
        end,
        [Pub0, Pub1]
    ),
    ?assertEqual([Payload || {Offset, Payload} <- messages(Config, Topic), Offset > 1], Received),
    Delivered = [
        receive
            {cluster_delivered, {_, _, Offset}} -> Offset
        after 5000 -> ct:fail(missing_cluster_delivery)
        end
     || _ <- lists:seq(1, 40)
    ],
    ?assertEqual(lists:seq(2, 41), Delivered),
    ok = emqtt:disconnect(Sub),
    ok = emqtt:disconnect(Pub0),
    ok = emqtt:disconnect(Pub1).

-doc "Check that cleanup keeps acknowledged history with `earliest` and removes it with `latest`.".
t_consumed_cleanup_reload(Config) ->
    Backend = ?config(backend, Config),
    %% Give two subscriptions different acknowledged offsets in the same topic.
    Conn = ?config(db, Config),
    Namespace = ?config(namespace, Config),
    Topic = <<"offline/consumed">>,
    {ok, {Id, 1}} = store_append(Conn, Config, Topic, [<<"1">>, <<"2">>, <<"3">>]),
    {ok, #{subscription_id := SubA}} = Backend:subscribe(
        Conn, Namespace, <<"a">>, Topic, #{qos => 1}, earliest
    ),
    {ok, #{subscription_id := SubB}} = Backend:subscribe(
        Conn, Namespace, <<"b">>, Topic, #{qos => 1}, earliest
    ),
    Ref = {Namespace, Topic, Id},
    {ok, _} = Backend:checkpoint(Conn, Ref, SubA, 3),
    {ok, _} = Backend:checkpoint(Conn, Ref, SubB, 1),
    Raw = ?config(raw, Config),
    Retention = #{<<"interval">> => 100},
    %% With `earliest`, acknowledged messages within retention stay readable.
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config),
            module = config_module(Config),
            old = Raw,
            new = Raw#{<<"retention">> => Retention}
        }
    ]),
    timer:sleep(500),
    ?assertEqual([1, 2, 3], [N || {N, _} <- messages(Config, Topic)]),
    %% With `latest`, messages acknowledged by every subscriber are removed.
    Latest = Raw#{<<"retention">> => Retention, <<"new_subscription_start">> => <<"latest">>},
    ok = emqx_omp:apply_changes([
        #config_change{
            id = backend_id(Config), module = config_module(Config), old = Raw, new = Latest
        }
    ]),
    ?retry(50, 100, ?assertEqual([2, 3], [N || {N, _} <- messages(Config, Topic)])),
    %% A topic without subscriptions keeps no messages with `latest`.
    delete_subscriptions(Config, Topic),
    ?retry(50, 100, ?assertEqual([], messages(Config, Topic))),
    ?assertEqual({ok, 4}, Backend:consumed_cutoff(Conn, Ref, 4)).
