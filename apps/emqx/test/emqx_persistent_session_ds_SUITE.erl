%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_persistent_session_ds_SUITE).

-feature(maybe_expr, enable).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("proper/include/proper.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx_utils/include/emqx_message.hrl").
-include("../src/emqx_persistent_session_ds/session_internals.hrl").
-include_lib("emqx_durable_storage/include/emqx_ds.hrl").

-include("emqx_persistent_message.hrl").

-define(ON(NODE, BODY), erpc:call(NODE, fun() -> BODY end)).

-define(SETUP_MOD, ?MODULE).

-define(PROP_SUBID, 'Subscription-Identifier').

%%------------------------------------------------------------------------------
%% CT boilerplate
%%------------------------------------------------------------------------------

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    case emqx_common_test_helpers:is_standalone_test() of
        false ->
            Config;
        true ->
            {skip, standalone_not_supported}
    end.

end_per_suite(_Config) ->
    ok.

init_per_testcase(TestCase, Config) ->
    ?MODULE:TestCase(init, Config).

end_per_testcase(TestCase, Config) ->
    snabbkaffe:stop(),
    _ = [Fun() || {cleanup, Fun} <- Config],
    emqx_common_test_helpers:call_janitor(60_000),
    emqx_cth_suite:clean_work_dir(emqx_cth_suite:work_dir(TestCase, Config)),
    ok.

%%------------------------------------------------------------------------------
%% Setup module callbacks
%%------------------------------------------------------------------------------

%% These callbacks are implemented in other repos by different modules.  Please do not
%% "refactor" and remove these nor change their API.
init_mock_transient_failure() ->
    ok = emqx_ds_test_helpers:mock_rpc().

mock_transient_failure() ->
    ok = emqx_ds_test_helpers:mock_rpc_result(
        fun
            (_Node, emqx_ds_builtin_raft, _Function, [messages, Shard | _]) ->
                case erlang:phash2(Shard) rem 2 of
                    0 -> unavailable;
                    1 -> passthrough
                end;
            (_Node, _Module, _Function, _Args) ->
                passthrough
        end
    ).

unmock_transient_failure() ->
    emqx_ds_test_helpers:unmock_rpc().

%%------------------------------------------------------------------------------
%% Helper functions
%%------------------------------------------------------------------------------

cluster(#{n := N} = Opts) ->
    MkRole = fun(M) ->
        case maps:get(roles, Opts, undefined) of
            undefined ->
                core;
            Roles ->
                lists:nth(M, Roles)
        end
    end,
    %% emqx is already started by test helper function
    MkSpec = fun(M) -> #{role => MkRole(M), apps => _ExtraApps = []} end,
    lists:map(
        fun(M) ->
            Name = list_to_atom("ds_SUITE" ++ integer_to_list(M)),
            {Name, MkSpec(M)}
        end,
        lists:seq(1, N)
    ).

get_mqtt_port(Node, Type) ->
    {_IP, Port} = erpc:call(Node, emqx_config, get, [[listeners, Type, default, bind]]),
    Port.

wait_nodeup(Node) ->
    ?retry(
        _Sleep0 = 500,
        _Attempts0 = 50,
        pong = net_adm:ping(Node)
    ).

start_client(Opts0 = #{}) ->
    Defaults = #{
        port => 1883,
        proto_ver => v5,
        properties => #{'Session-Expiry-Interval' => 300}
    },
    Opts = emqx_utils_maps:deep_merge(Defaults, Opts0),
    ?tp(notice, "starting client", Opts),
    {ok, Client} = emqtt:start_link(maps:to_list(Opts)),
    unlink(Client),
    emqx_common_test_helpers:on_exit(fun() -> catch emqtt:stop(Client) end),
    Client.

start_connect_client(Opts = #{}) ->
    %% For unexpected failures
    RetryKey = '_retry',
    Attempts =
        case get(RetryKey) of
            undefined -> 1;
            Attempts0 -> Attempts0
        end,
    Pid = start_client(Opts),
    case emqtt_connect(Pid) of
        {ok, _ConnAck} ->
            erase(RetryKey),
            Pid;
        {error, {server_busy, _ConnAckProps}} ->
            timer:sleep(10),
            ClientId = maps:get(clientid, Opts),
            ct:pal("~s reconnect after delay", [ClientId]),
            start_connect_client(Opts);
        {error, Reason} when Attempts > 100 ->
            erase(RetryKey),
            error(Reason);
        {error, Reason} ->
            timer:sleep(100),
            inc(RetryKey),
            ClientId = maps:get(clientid, Opts),
            ct:pal("~s reconnect after delay; unexpected error:\n  ~p", [ClientId, Reason]),
            start_connect_client(Opts)
    end.

inc(Key) ->
    case get(Key) of
        undefined ->
            N = 1,
            put(Key, N + 1),
            ok;
        N ->
            put(Key, N + 1),
            ok
    end.

emqtt_connect(ClientPid) ->
    unlink(ClientPid),
    case emqtt:connect(ClientPid) of
        {ok, ConnAck} ->
            {ok, ConnAck};
        {error, Reason} ->
            %% ensure failed client is killed
            exit(ClientPid, kill),
            {error, Reason}
    end.

mk_clientid(Prefix, ID) ->
    iolist_to_binary(io_lib:format("~p/~p", [Prefix, ID])).

restart_node(Node, NodeSpec) ->
    ?tp(will_restart_node, #{}),
    emqx_common_test_helpers:restart_node_ds(Node, NodeSpec),
    ?tp(restarted_node, #{}),
    ok.

is_persistent_connect_opts(#{properties := #{'Session-Expiry-Interval' := EI}}) ->
    EI > 0.

list_all_sessions(Node) ->
    erpc:call(Node, emqx_persistent_session_ds_state, list_sessions, []).

list_all_subscriptions(Node) ->
    Sessions = list_all_sessions(Node),
    lists:flatmap(
        fun(ClientId) ->
            #{s := #{subscriptions := Subs}} = erpc:call(
                Node, emqx_persistent_session_ds, print_session, [ClientId]
            ),
            maps:to_list(Subs)
        end,
        Sessions
    ).

list_all_pubranges(Node) ->
    erpc:call(Node, emqx_persistent_session_ds, list_all_pubranges, []).

session_open(Node, ClientId) ->
    ClientInfo = #{clientid => ClientId},
    ConnInfo = #{peername => {undefined, undefined}, proto_name => <<"MQTT">>, proto_ver => 5},
    WillMsg = undefined,
    Conf = #{
        max_subscriptions => infinity,
        max_awaiting_rel => infinity,
        upgrade_qos => false,
        retry_interval => 10,
        await_rel_timeout => infinity
    },
    {_, Sess, _} = erpc:call(
        Node,
        emqx_persistent_session_ds,
        open,
        [ClientInfo, ConnInfo, WillMsg, Conf]
    ),
    Sess.

stop_and_commit(Client) ->
    {ok, {ok, _}} =
        ?wait_async_action(
            emqtt:stop(Client),
            #{?snk_kind := ?sessds_terminate}
        ),
    ok.

%%------------------------------------------------------------------------------
%% Testcases
%%------------------------------------------------------------------------------

%% This testcase verifies that a durable session can publish messages
%% to other sessions:
t_smoke_publish(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_smoke_publish(_Config) ->
    ?check_trace(
        #{timetrap => 30_000},
        begin
            %% Start memory session:
            Mem = start_client(#{
                clientid => <<"t_smoke_publish_mem">>,
                clean_start => true,
                properties => #{'Session-Expiry-Interval' => 0},
                proto_ver => v5
            }),
            {ok, _} = emqtt:connect(Mem),
            %% Start durable session:
            Durable = start_client(#{
                clientid => <<"t_smoke_publish_durable">>,
                clean_start => true,
                properties => #{'Session-Expiry-Interval' => 30},
                proto_ver => v5
            }),
            {ok, _} = emqtt:connect(Durable),
            %% Subscribe both clients to a topic:
            {ok, _, _} = emqtt:subscribe(Mem, <<"t/#">>, qos2),
            {ok, _, _} = emqtt:subscribe(Durable, <<"t/#">>, qos2),
            %% Publish a message via durable client:
            emqtt:publish(Durable, <<"t/1">>, <<"hello">>),
            %% Both clients should receive the message:
            ?assertMatch(
                [
                    #{client_pid := Mem, payload := <<"hello">>, topic := <<"t/1">>},
                    #{client_pid := Durable, payload := <<"hello">>, topic := <<"t/1">>}
                ],
                emqx_common_test_helpers:wait_publishes(2, 5_000)
            )
        end,
        []
    ).

%% This testcase verifies session's behavior related to generation
%% rotation in the message storage.
%%
%% This testcase verifies (on the surface level) that session handles
%% `end_of_stream' and doesn't violate the ordering of messages that
%% are split into different generations.
t_storage_generations(init, Config) ->
    start_cluster(?FUNCTION_NAME, Config, #{n => 1}).
t_storage_generations(Config) ->
    [Node1] = ?config(cluster_nodes, Config),
    Port = get_mqtt_port(Node1, tcp),
    TopicFilter = <<"t/+">>,
    ClientId = mk_clientid(?FUNCTION_NAME, sub),
    ?check_trace(
        #{timetrap => 30_000},
        begin
            %% Start subscriber:
            Sub = start_connect_client(#{port => Port, clientid => ClientId, auto_ack => never}),
            {ok, _, _} = emqtt:subscribe(Sub, TopicFilter, qos2),
            %% Start publisher:
            Pub = start_connect_client(#{port => Port, clientid => mk_clientid(?FUNCTION_NAME, pub)}),
            %% Publish 3 messages. Subscriber receives them, but
            %% doesn't ack them initially.
            ?tp(notice, "test: Publish first batch", #{}),
            {ok, _} = emqtt:publish(Pub, <<"t/1">>, <<"1">>, ?QOS_1),
            [
                #{packet_id := PI1, payload := <<"1">>}
            ] = emqx_common_test_helpers:wait_publishes(1, 5_000),
            {ok, _} = emqtt:publish(Pub, <<"t/2">>, <<"2">>, ?QOS_1),
            {ok, _} = emqtt:publish(Pub, <<"t/2">>, <<"3">>, ?QOS_1),
            [
                #{packet_id := PI2, payload := <<"2">>},
                #{packet_id := PI3, payload := <<"3">>}
            ] = emqx_common_test_helpers:wait_publishes(2, 5_000),
            %% Ack the first message. It transfers "t/1" stream into
            %% ready state.
            ?tp(notice, "test: PUBACK", #{packet_id => PI1}),
            ok = emqtt:puback(Sub, PI1),
            %% Create a new generation and publish messages to the new
            %% generation:
            ?tp(notice, "test: Add generation", #{}),
            ok = ?ON(Node1, emqx_ds:add_generation(?PERSISTENT_MESSAGE_DB)),
            ?tp(notice, "test: Publish second batch", #{}),
            {ok, _} = emqtt:publish(Pub, <<"t/1">>, <<"4">>, ?QOS_1),
            {ok, _} = emqtt:publish(Pub, <<"t/2">>, <<"5">>, ?QOS_1),
            %% Since there is one unacked stream for t/2 in the first
            %% generation, session should NOT advance generation just
            %% yet, and we should not see the new publishes:
            ?assertMatch([], emqx_common_test_helpers:wait_publishes(1, 1_000)),
            %% Now ack the rest of the messages. It should unblock the
            %% second stream and advance the generation:
            ?tp(notice, "test: PUBACK", #{packet_id => PI2}),
            ok = emqtt:puback(Sub, PI2),
            ?tp(notice, "test: PUBACK", #{packet_id => PI3}),
            ok = emqtt:puback(Sub, PI3),
            [
                #{topic := <<"t/1">>, payload := <<"4">>},
                #{topic := <<"t/2">>, payload := <<"5">>}
            ] = emqx_ds_test_helpers:group_maps_by(
                topic,
                emqx_common_test_helpers:wait_publishes(2, 5_000)
            )
        end,
        [fun check_stream_state_transitions/1]
    ),
    ok.

t_session_subscription_idempotency(init, Config) ->
    start_cluster(?FUNCTION_NAME, Config, #{n => 1}).
t_session_subscription_idempotency(Config) ->
    [Node1Spec | _] = ?config(node_specs, Config),
    [Node1] = ?config(cluster_nodes, Config),
    Port = get_mqtt_port(Node1, tcp),
    SubTopicFilter = <<"t/+">>,
    ClientId = <<"myclientid">>,
    ?check_trace(
        #{timetrap => 30_000},
        begin
            ?force_ordering(
                #{?snk_kind := persistent_session_ds_subscription_added},
                _NEvents0 = 1,
                #{?snk_kind := will_restart_node},
                _Guard0 = true
            ),

            spawn_link(fun() -> restart_node(Node1, Node1Spec) end),

            ?tp(notice, "starting 1", #{}),
            Client0 = start_connect_client(#{port => Port, clientid => ClientId}),
            ?tp(notice, "subscribing 1", #{}),
            process_flag(trap_exit, true),
            catch emqtt:subscribe(Client0, SubTopicFilter, qos2),
            receive
                {'EXIT', {shutdown, _}} ->
                    ok
            after 100 -> ok
            end,
            process_flag(trap_exit, false),

            {ok, _} = ?block_until(#{?snk_kind := restarted_node}, 15_000),
            ?tp(notice, "starting 2", #{}),
            Client1 = start_connect_client(#{port => Port, clientid => ClientId}),
            ?tp(notice, "subscribing 2", #{}),
            {ok, _, [2]} = emqtt:subscribe(Client1, SubTopicFilter, qos2),
            ok = stop_and_commit(Client1)
        end,
        [
            fun(_Trace) ->
                Session = session_open(Node1, ClientId),
                ?assertMatch(
                    #{SubTopicFilter := #{}},
                    emqx_session:info(subscriptions, Session)
                )
            end,
            fun check_stream_state_transitions/1
        ]
    ),
    ok.

%% Check that we close the iterators before deleting the iterator id entry.
t_session_unsubscription_idempotency(init, Config) ->
    start_cluster(?FUNCTION_NAME, Config, #{n => 1}).
t_session_unsubscription_idempotency(Config) ->
    [Node1Spec | _] = ?config(node_specs, Config),
    [Node1] = ?config(cluster_nodes, Config),
    Port = get_mqtt_port(Node1, tcp),
    SubTopicFilter = <<"t/+">>,
    ClientId = <<"myclientid">>,
    ?check_trace(
        #{timetrap => 30_000},
        begin
            ?force_ordering(
                #{
                    ?snk_kind := persistent_session_ds_subscription_delete
                },
                _NEvents0 = 1,
                #{?snk_kind := will_restart_node},
                _Guard0 = true
            ),

            spawn_link(fun() -> restart_node(Node1, Node1Spec) end),

            ?tp(notice, "starting 1", #{}),
            Client0 = start_connect_client(#{port => Port, clientid => ClientId}),
            ?tp(notice, "subscribing 1", #{}),
            {ok, _, [?RC_GRANTED_QOS_2]} = emqtt:subscribe(Client0, SubTopicFilter, qos2),
            ?tp(notice, "unsubscribing 1", #{}),
            process_flag(trap_exit, true),
            catch emqtt:unsubscribe(Client0, SubTopicFilter),
            receive
                {'EXIT', {shutdown, _}} ->
                    ok
            after 100 -> ok
            end,
            process_flag(trap_exit, false),

            {ok, _} = ?block_until(#{?snk_kind := restarted_node}, 15_000),
            ?tp(notice, "starting 2", #{}),
            Client1 = start_connect_client(#{port => Port, clientid => ClientId}),
            ?tp(notice, "subscribing 2", #{}),
            {ok, _, [?RC_GRANTED_QOS_2]} = emqtt:subscribe(Client1, SubTopicFilter, qos2),
            ?tp(notice, "unsubscribing 2", #{}),
            {ok, _, [?RC_SUCCESS]} = emqtt:unsubscribe(Client1, SubTopicFilter),
            ok = stop_and_commit(Client1)
        end,
        [
            fun(_Trace) ->
                Session = session_open(Node1, ClientId),
                ?assertEqual(
                    #{},
                    emqx_session:info(subscriptions, Session)
                ),
                ok
            end,
            fun check_stream_state_transitions/1
        ]
    ),
    ok.

%% This testcase verifies that the session handles update of the
%% subscription settings by the client correctly.
t_subscription_state_change(init, Config) ->
    start_cluster(?FUNCTION_NAME, Config, #{n => 1}).
t_subscription_state_change(Config) ->
    [Node1] = ?config(cluster_nodes, Config),
    Port = get_mqtt_port(Node1, tcp),
    TopicFilter = <<"t/+">>,
    ClientId = mk_clientid(?FUNCTION_NAME, sub),
    %% Helper function that forces session to perform garbage
    %% collection. In the current implementation it happens before
    %% session state is synced to the DB:
    WaitGC = fun() ->
        erpc:call(Node1, emqx_persistent_session_ds, sync, [ClientId])
    end,
    %% Helper function that gets runtime state of the session:
    GetS = fun() ->
        maps:get(s, erpc:call(Node1, emqx_persistent_session_ds, print_session, [ClientId]))
    end,
    ?check_trace(
        #{timetrap => 30_000},
        begin
            %% Init:
            Sub = start_connect_client(#{port => Port, clientid => ClientId, auto_ack => never}),
            Pub = start_connect_client(#{port => Port, clientid => mk_clientid(?FUNCTION_NAME, pub)}),
            %% Subscribe to the topic using QoS1 initially:
            {ok, _, _} = emqtt:subscribe(Sub, TopicFilter, ?QOS_1),
            #{subscriptions := Subs1} = GetS(),
            #{TopicFilter := #{current_state := SSID1}} = Subs1,
            %% Fill the storage with some data to create the streams:
            {ok, _} = emqtt:publish(Pub, <<"t/1">>, <<"1">>, ?QOS_2),
            [#{packet_id := PI1, qos := ?QOS_1, topic := <<"t/1">>, payload := <<"1">>}] =
                emqx_common_test_helpers:wait_publishes(1, 5_000),
            %% Upgrade subscription to QoS2 and wait for the session GC
            %% to happen. At which point the session should keep 2
            %% subscription states, one being marked as obsolete:
            {ok, _, _} = emqtt:subscribe(Sub, TopicFilter, ?QOS_2),
            ok = WaitGC(),
            #{subscriptions := Subs2, subscription_states := SStates2} = GetS(),
            #{TopicFilter := #{current_state := SSID2}} = Subs2,
            ?assertNotEqual(SSID1, SSID2),
            ?assertMatch(
                #{
                    SSID1 := #{subopts := #{qos := ?QOS_1}, superseded_by := SSID2},
                    SSID2 := #{subopts := #{qos := ?QOS_2}}
                },
                SStates2
            ),
            %% Now ack the packet and trigger garbage collection. This
            %% should release the reference to the old subscription
            %% state, and let GC delete old subscription state:
            ok = emqtt:puback(Sub, PI1),
            {ok, _} = emqtt:publish(Pub, <<"t/1">>, <<"2">>, ?QOS_2),
            %% Verify that QoS of subscription has been updated:
            [#{packet_id := _PI2, qos := ?QOS_2, topic := <<"t/1">>, payload := <<"2">>}] =
                emqx_common_test_helpers:wait_publishes(1, 5_000),
            ok = WaitGC(),
            #{subscriptions := Subs3, subscription_states := SStates3, streams := Streams3} = GetS(),
            ?assertEqual(Subs3, Subs2),
            %% Verify that the old substate (SSID1) was deleted:
            ?assertMatch(
                [{SSID2, _}],
                maps:to_list(SStates3),
                #{
                    subs => Subs3,
                    streams => Streams3,
                    ssid1 => SSID1,
                    ssid2 => SSID2,
                    sub_states => SStates3
                }
            )
        end,
        [fun check_stream_state_transitions/1]
    ).

%% Smoke test QoS0 and QoS1/2 subscriptions coexisting in a durable session.
%% Verifies that such subscriptions follow relevant MQTT Spec requirements and provide
%% message ordering guarantees corresponding to the mechanism they operate through:
%% publishing order for "direct" QoS0 subsctipions and per-topic publishing order for
%% DS-based QoS1/2 subscriptions.
t_mixed_qos_subscriptions(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_mixed_qos_subscriptions(_Config) ->
    CPub = start_connect_client(#{clientid => <<"mixed_qos_subscriptions:pub">>}),
    CSub = start_connect_client(#{clientid => <<"mixed_qos_subscriptions:sub">>}),
    %% Subscribe to overlapping topics using different QoS levels:
    %% This should turn into durable mode subscription:
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(CSub, #{?PROP_SUBID => 1}, <<"t/+">>, qos1),
    %% This should turn into simpler, direct mode subscription:
    {ok, _, [?RC_GRANTED_QOS_0]} = emqtt:subscribe(CSub, #{?PROP_SUBID => 2}, <<"t/#">>, qos0),
    %% Verify that respective routes end up in different tables:
    ?assertEqual([<<"t/+">>], emqx_persistent_session_ds_router:topics()),
    ?assertEqual([<<"t/#">>], emqx_router:topics()),
    %% Publish a bunch of messages:
    Messages = [
        {<<"t/level/1">>, <<"0">>, 2},
        {<<"t/1">>, <<"1">>, 2},
        {<<"t/level/2">>, <<"2">>, 1},
        {<<"/t">>, <<"XXX">>, 0},
        {<<"t/2">>, <<"3">>, 0},
        {<<"t/level/1">>, <<"4">>, 0},
        {<<"t/1">>, <<"5">>, 0}
    ],
    [emqtt:publish(CPub, Topic, Payload, Qos) || {Topic, Payload, Qos} <- Messages],
    %% We expect 9 messages, 3 for Subscription 1 and 6 for Subscription 2.
    NExpected = 9,
    Received = emqx_common_test_helpers:wait_publishes(NExpected, 5_000),
    %% QoS 0 messages preserve relative publishing order.
    ?assertMatch(
        [
            #{topic := <<"t/level/1">>, payload := <<"0">>},
            #{topic := <<"t/1">>, payload := <<"1">>},
            #{topic := <<"t/level/2">>, payload := <<"2">>},
            #{topic := <<"t/2">>, payload := <<"3">>},
            #{topic := <<"t/level/1">>, payload := <<"4">>},
            #{topic := <<"t/1">>, payload := <<"5">>}
        ],
        [M || M = #{properties := #{?PROP_SUBID := SID}} <- Received, SID == 2],
        Received
    ),
    %% QoS 1/2 messages preserve only per-topic publishing order.
    ?assertMatch(
        [
            #{qos := 1, topic := <<"t/1">>, payload := <<"1">>},
            #{qos := 0, topic := <<"t/1">>, payload := <<"5">>},
            #{qos := 0, topic := <<"t/2">>, payload := <<"3">>}
        ],
        emqx_ds_test_helpers:group_maps_by(
            topic,
            [M || M = #{properties := #{?PROP_SUBID := SID}} <- Received, SID == 1]
        ),
        Received
    ),
    ?assertNotReceive(_),
    %% Only messages matching subscription Subscription 1 should have ended up in DS.
    ?assertMatch(
        [
            #message{qos = 2, topic = <<"t/1">>, payload = <<"1">>},
            #message{qos = 0, topic = <<"t/2">>, payload = <<"3">>},
            #message{qos = 0, topic = <<"t/1">>, payload = <<"5">>}
        ],
        lists:keysort(
            #message.payload,
            emqx_ds_test_helpers:consume(?PERSISTENT_MESSAGE_DB, ['#'])
        )
    ).

%% Verify that QoS0 "direct" subscriptions can be turned into QoS1/2 DS-based
%% subscriptions in a durable session and vice versa, and subscriptions survive
%% client reconnects regardless of the mechanism.
t_mixed_qos_subscription_mode_switch(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_mixed_qos_subscription_mode_switch(_Config) ->
    CIDSub = <<"mixed_qos_subscription_mode_switch:sub">>,
    CPub = start_connect_client(#{clientid => <<"mixed_qos_subscription_mode_switch:pub">>}),
    CSub1 = start_connect_client(#{clientid => CIDSub, clean_start => true}),
    %% This should turn into durable mode subscription.
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(CSub1, #{?PROP_SUBID => 1}, <<"t/+">>, qos1),
    %% This should turn into direct mode subscription.
    {ok, _, [?RC_GRANTED_QOS_0]} = emqtt:subscribe(CSub1, #{?PROP_SUBID => 2}, <<"t/#">>, qos0),
    %% Publish a bunch of messages:
    [
        emqtt:publish(CPub, Topic, Payload, Qos)
     || {Topic, Payload, Qos} <- [
            {<<"t/level/1">>, <<"0">>, 2},
            {<<"t/1">>, <<"1">>, 2},
            {<<"t/level/1">>, <<"2">>, 1},
            {<<"t/1">>, <<"3">>, 0}
        ]
    ],
    %% Receive them back:
    Received0 = emqx_common_test_helpers:wait_publishes(2 + 4, 5_000),
    ?assertNotReceive(_),
    %% Switch QoS1 subscription to QoS0:
    {ok, _, [?RC_GRANTED_QOS_0]} = emqtt:subscribe(CSub1, #{?PROP_SUBID => 1}, <<"t/+">>, qos0),
    %% Switch QoS0 subscription to QoS1:
    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(CSub1, #{?PROP_SUBID => 2}, <<"t/#">>, qos1),
    %% Simulate subscriber going offline for some time:
    ok = emqtt:disconnect(CSub1),
    %% Publish a bunch of messages:
    [
        emqtt:publish(CPub, Topic, Payload, Qos)
     || {Topic, Payload, Qos} <- [
            {<<"t/level/1">>, <<"4">>, 2},
            {<<"t/1">>, <<"5">>, 1},
            {<<"t/level/1">>, <<"6">>, 0},
            {<<"t/1">>, <<"7">>, 0}
        ]
    ],
    %% Reconnect and see what we got:
    CSub2 = start_connect_client(#{clientid => CIDSub, clean_start => false}),
    Received1 = emqx_common_test_helpers:wait_publishes(4, 5_000),
    Received = Received0 ++ Received1,
    %% Verify that there are no duplicate messages:
    ?assertNotReceive(_, 300, #{
        sess => emqx_persistent_session_ds_state:print_session(CIDSub), recv => Received
    }),
    ReceivedS1 = [M || M = #{properties := #{?PROP_SUBID := 1}} <- Received],
    ReceivedS2 = [M || M = #{properties := #{?PROP_SUBID := 2}} <- Received],
    %% Subscription 1's messages preserve per-topic publishing order.
    %% We expect not to receive any messages after downgrade.
    ?assertMatch(
        [
            #{client_pid := CSub1, qos := 1, topic := <<"t/1">>, payload := <<"1">>},
            #{client_pid := CSub1, qos := 0, topic := <<"t/1">>, payload := <<"3">>}
        ],
        ReceivedS1,
        Received
    ),
    %% Subscription 2's messages preserve publishing order before upgrade,
    %% per-topic publishing order after upgrade.
    ?assertMatch(
        [
            #{qos := 0, topic := <<"t/level/1">>, payload := <<"0">>},
            #{qos := 0, topic := <<"t/1">>, payload := <<"1">>},
            #{qos := 0, topic := <<"t/level/1">>, payload := <<"2">>},
            #{qos := 0, topic := <<"t/1">>, payload := <<"3">>}
        ],
        [M || M = #{client_pid := C} <- ReceivedS2, C == CSub1],
        Received
    ),
    ?assertMatch(
        [
            #{topic := <<"t/1">>, payload := <<"5">>},
            #{topic := <<"t/1">>, payload := <<"7">>},
            #{topic := <<"t/level/1">>, payload := <<"4">>},
            #{topic := <<"t/level/1">>, payload := <<"6">>}
        ],
        emqx_ds_test_helpers:group_maps_by(
            topic,
            [M || M = #{client_pid := C} <- ReceivedS2, C == CSub2]
        ),
        Received
    ),
    %% Verify that respective routes switched places:
    ?assertEqual([<<"t/+">>], emqx_router:topics()),
    ?assertEqual([<<"t/#">>], emqx_persistent_session_ds_router:topics()),
    ok = emqtt:disconnect(CSub2).

%% This testcase verifies the lifetimes of session's subscriptions to
%% new stream events.
t_new_stream_notifications(init, Config) ->
    start_cluster(?FUNCTION_NAME, Config, #{n => 1}).
t_new_stream_notifications(Config) ->
    [Node1] = ?config(cluster_nodes, Config),
    Port = get_mqtt_port(Node1, tcp),
    ClientId = mk_clientid(?FUNCTION_NAME, sub),
    ?check_trace(
        #{timetrap => 30_000},
        begin
            %% Init:
            Sub0 = start_connect_client(#{port => Port, clientid => ClientId}),
            %% 1. Sessions should start watching streams when they
            %% subscribe to the topics:
            ?wait_async_action(
                {ok, _, _} = emqtt:subscribe(Sub0, <<"foo/+">>, ?QOS_1),
                #{?snk_kind := ?sessds_sched_watch_streams, topic_filter := [<<"foo">>, '+']}
            ),
            ?wait_async_action(
                {ok, _, _} = emqtt:subscribe(Sub0, <<"bar">>, ?QOS_1),
                #{?snk_kind := ?sessds_sched_watch_streams, topic_filter := [<<"bar">>]}
            ),
            %% 2. Sessions should re-subscribe to the events after
            %% reconnect:
            emqtt:disconnect(Sub0),
            {ok, SNKsub} = snabbkaffe:subscribe(
                ?match_event(#{?snk_kind := ?sessds_sched_watch_streams}),
                2,
                timer:seconds(10)
            ),
            Sub1 = start_connect_client(#{port => Port, clientid => ClientId, clean_start => false}),
            %% Verify that both subscriptions have been renewed:
            {ok, EventsAfterRestart} = snabbkaffe:receive_events(SNKsub),
            ?assertMatch(
                [[<<"bar">>], [<<"foo">>, '+']],
                lists:sort(?projection(topic_filter, EventsAfterRestart))
            ),
            %% Verify that stream notifications are handled:
            ?wait_async_action(
                emqx_ds_new_streams:notify_new_stream(?PERSISTENT_MESSAGE_DB, [<<"bar">>]),
                #{?snk_kind := ?sessds_sched_renew_streams, topic_filter := [<<"bar">>]}
            ),
            ?wait_async_action(
                emqx_ds_new_streams:notify_new_stream(?PERSISTENT_MESSAGE_DB, [<<"foo">>, <<"1">>]),
                #{?snk_kind := ?sessds_sched_renew_streams, topic_filter := [<<"foo">>, '+']}
            ),
            %% Verify that new stream subscriptions are removed when
            %% session unsubscribes from a topic:
            ?wait_async_action(
                emqtt:unsubscribe(Sub1, <<"bar">>),
                #{?snk_kind := ?sessds_sched_unwatch_streams, topic_filter := [<<"bar">>]}
            ),
            %% But the rest of subscriptions are still active:
            ?wait_async_action(
                emqx_ds_new_streams:set_dirty(?PERSISTENT_MESSAGE_DB),
                #{?snk_kind := ?sessds_sched_renew_streams, topic_filter := [<<"foo">>, '+']}
            )
        end,
        [
            fun(Trace) ->
                ?assertMatch(
                    [], ?of_kind(?sessds_unexpected_stream_notification, Trace)
                )
            end,
            fun check_stream_state_transitions/1
        ]
    ).

%% This testcase verifies that session handles removal of generations
%% pending for replay gracefully.
t_replay_deleted_generation(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_replay_deleted_generation(_Config) ->
    ClientId = mk_clientid(?FUNCTION_NAME, sub),
    TopicFilter = <<"t/#">>,
    ?check_trace(
        #{timetrap => 30_000},
        begin
            %% Start subscriber for the first time:
            Sub0 = start_client(#{clientid => ClientId, auto_ack => never}),
            {ok, _} = emqtt:connect(Sub0),
            {ok, _, _} = emqtt:subscribe(Sub0, TopicFilter, qos2),
            %% Start publisher:
            Pub = start_client(#{clientid => mk_clientid(?FUNCTION_NAME, pub)}),
            {ok, _} = emqtt:connect(Pub),
            %% Publish some messages, client receives them but doesn't ack:
            {ok, _} = emqtt:publish(Pub, <<"t/1">>, <<"1">>, ?QOS_1),
            {ok, _} = emqtt:publish(Pub, <<"t/2">>, <<"2">>, ?QOS_2),
            [
                #{packet_id := PI1, payload := <<"1">>, topic := <<"t/1">>},
                #{packet_id := PI2, payload := <<"2">>, topic := <<"t/2">>}
            ] = lists:sort(emqx_common_test_helpers:wait_publishes(2, 5_000)),
            %% Disconnect the subscriber and rotate the generations:
            ok = emqtt:stop(Sub0),
            ?assertMatch(ok, emqx_ds:add_generation(?PERSISTENT_MESSAGE_DB)),
            _ = [
                ok = emqx_ds:drop_slab(?PERSISTENT_MESSAGE_DB, GenId)
             || {GenId, #{until := Until}} <- maps:to_list(
                    emqx_ds:list_slabs(?PERSISTENT_MESSAGE_DB)
                ),
                is_integer(Until)
            ],
            %% Reconnect the client:
            Sub1 = start_client(#{clientid => ClientId, auto_ack => never, clean_start => false}),
            {ok, SnkSub} = snabbkaffe:subscribe(
                ?match_event(#{?snk_kind := ?sessds_replay_unrecoverable_error}), 2, infinity
            ),
            {ok, _} = emqtt:connect(Sub1),
            {ok, _} = snabbkaffe:receive_events(SnkSub),
            %% Verify that it receives new messages from the topic:
            {ok, _} = emqtt:publish(Pub, <<"t/1">>, <<"3">>, ?QOS_1),
            {ok, _} = emqtt:publish(Pub, <<"t/2">>, <<"4">>, ?QOS_2),
            [
                #{packet_id := PI3, payload := <<"3">>, topic := <<"t/1">>},
                #{packet_id := PI4, payload := <<"4">>, topic := <<"t/2">>}
            ] = lists:sort(emqx_common_test_helpers:wait_publishes(2, 5_000)),
            ?assertNotEqual(PI1, PI3),
            ?assertNotEqual(PI2, PI4)
        end,
        []
    ).

-doc """
Verify that a connected durable session receives new messages after the
broker adds a generation, when the topic matches a wildcard that the LTS
trie learned in the previous generation. The new generation copies the
learned wildcard, so a publish to such a topic makes no new LTS operation.
""".
t_new_generation_learned_wildcard(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_new_generation_learned_wildcard(_Config) ->
    NTopics = 30,
    ?check_trace(
        #{timetrap => 30_000},
        begin
            Sub = start_client(#{clientid => mk_clientid(?FUNCTION_NAME, sub)}),
            {ok, _} = emqtt:connect(Sub),
            {ok, _, _} = emqtt:subscribe(Sub, cmd_topic(1), ?QOS_1),
            %% This session makes the broker keep the messages of every
            %% "d/+/cmd" topic:
            Wild = start_client(#{clientid => mk_clientid(?FUNCTION_NAME, wild)}),
            {ok, _} = emqtt:connect(Wild),
            {ok, _, _} = emqtt:subscribe(Wild, <<"d/+/cmd">>, ?QOS_1),
            Pub = start_client(#{clientid => mk_clientid(?FUNCTION_NAME, pub)}),
            {ok, _} = emqtt:connect(Pub),
            %% Publish to many topics, so that the LTS trie learns "d/+/cmd":
            [
                {ok, _} = emqtt:publish(Pub, cmd_topic(I), <<"learn">>, ?QOS_1)
             || I <- lists:seq(1, NTopics)
            ],
            ?assertEqual(
                NTopics + 1, length(emqx_common_test_helpers:wait_publishes(NTopics + 1, 5_000))
            ),
            %% The new generation sends the new stream events when its trie
            %% is restored, before the generation is committed. Delay the
            %% commit, so that the sessions look for the streams before the
            %% new generation is visible:
            delay_after_restore_trie(100),
            %% Add generations as the message GC does, and verify delivery
            %% after each one:
            lists:foreach(
                fun(I) -> verify_delivery_after_new_generation(Pub, Sub, I) end,
                lists:seq(1, 3)
            )
        end,
        []
    ).

cmd_topic(I) ->
    <<"d/", (integer_to_binary(I))/binary, "/cmd">>.

delay_after_restore_trie(DelayMs) ->
    ok = meck:new(emqx_ds_gen_skipstream_lts, [passthrough, no_history, no_link]),
    emqx_common_test_helpers:on_exit(fun() -> meck:unload(emqx_ds_gen_skipstream_lts) end),
    ok = meck:expect(
        emqx_ds_gen_skipstream_lts,
        restore_trie,
        fun(Shard, StaticIdxBytes, DB, CF) ->
            Trie = meck:passthrough([Shard, StaticIdxBytes, DB, CF]),
            timer:sleep(DelayMs),
            Trie
        end
    ).

verify_delivery_after_new_generation(Pub, Sub, I) ->
    ok = add_generation_drop_old(),
    Payload = integer_to_binary(I),
    {ok, _} = emqtt:publish(Pub, cmd_topic(1), Payload, ?QOS_1),
    Received = emqx_common_test_helpers:wait_publishes(2, 5_000),
    ?assertMatch(
        [#{payload := Payload}],
        [M || M = #{client_pid := C} <- Received, C =:= Sub]
    ).

%% Add a generation, then drop all generations before the previous one.
add_generation_drop_old() ->
    ok = emqx_ds:add_generation(?PERSISTENT_MESSAGE_DB),
    Slabs = maps:keys(emqx_ds:list_slabs(?PERSISTENT_MESSAGE_DB)),
    Newest = lists:max([Gen || {_Shard, Gen} <- Slabs]),
    lists:foreach(
        fun(Slab) -> ok = emqx_ds:drop_slab(?PERSISTENT_MESSAGE_DB, Slab) end,
        [Slab || Slab = {_Shard, Gen} <- Slabs, Gen < Newest - 1]
    ).

%% @doc This stateful property-based testcase verifies consistency of
%% commiting and restoring the session state. It creates a chain of
%% random state changes (writes and deletes), as well as commit and
%% restore actions and verifies that the session state is consistent
%% with the model.
t_state_fuzz(init, Config) ->
    meck:new(emqx_ds, [passthrough, no_history]),
    meck:expect(emqx_ds, stream_to_binary, fun(_, A) -> {ok, term_to_binary(A)} end),
    meck:expect(emqx_ds, binary_to_stream, fun(_, A) -> {ok, binary_to_term(A)} end),
    meck:expect(emqx_ds, iterator_to_binary, fun(_, A) -> {ok, term_to_binary(A)} end),
    meck:expect(emqx_ds, binary_to_iterator, fun(_, A) -> {ok, binary_to_term(A)} end),
    meck:expect(emqx_ds, make_multi_iterator, fun(_, _) -> '$end_of_table' end),
    Cleanup = fun() ->
        meck:unload(emqx_ds)
    end,
    start_local(?FUNCTION_NAME, [{cleanup, Cleanup} | Config]).
t_state_fuzz(_Config) ->
    NTests = ct:get_config({fuzzer, n_tests}, 50),
    MaxSize = ct:get_config({fuzzer, max_size}, 100),
    NCommandsFactor = ct:get_config({fuzzer, command_multiplier}, 5),
    Mod = emqx_persistent_session_ds_state_fuzzer,
    ?run_prop(
        #{
            proper => #{
                timeout => 3_000_000,
                numtests => NTests,
                max_size => MaxSize,
                start_size => MaxSize,
                max_shrinks => 0
            }
        },
        ?forall_trace(
            Cmds,
            proper_statem:more_commands(
                NCommandsFactor,
                commands(Mod)
            ),
            #{timetrap => 5_000 * length(Cmds) + 10_000},
            try
                %% Initialize the system and run commands:
                Mod:init(self()),
                {_History, State, Result} = run_commands(
                    emqx_persistent_session_ds_state_fuzzer, Cmds
                ),
                %% Print debug information:
                ct:pal("*** Result:~n~p", [Result]),
                case Result of
                    ok ->
                        ok;
                    _ ->
                        ct:pal("*** Model state:~n~p", [State]),
                        ct:pal("*** SUT cache:~n~p", [Mod:sut_state()]),
                        ct:pal("*** DB state:~n~p", [emqx_ds:dirty_read(sessions, ['#'])]),
                        error(Result)
                end
            after
                Mod:clean()
            end,
            []
        )
    ).

%% @doc This testcase verifies that in a situation where multiple
%% actors compete for the state of the same client ID. Only one actor
%% can sucessfully commit the session.
%%
%% Note: commiting a session that hasn't changed any data with
%% `lifetime => up' is a NOP, so the actors have to occasionally make
%% some changes to get kicked out after being taken over.
t_state_commit_conflict(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_state_commit_conflict(_Config) ->
    ?check_trace(
        begin
            Id = <<"clientid">>,
            %% 1. Start from the empty state simultaneously:
            A1 = emqx_persistent_session_ds_state:create_new(Id),
            _B1 = emqx_persistent_session_ds_state:create_new(Id),
            %%   Commit the A (should succeed):
            {ok, A2} = emqx_persistent_session_ds_state:commit(A1, #{lifetime => new, sync => true}),
            %% %%   Now B should not be able to commit:
            %% ?assertError(
            %%     {failed_to_commit_session, _},
            %%     emqx_persistent_session_ds_state:commit(B1, #{lifetime => new, sync => true})
            %% ),
            %%   A is still the owner:
            {0, A3} = emqx_persistent_session_ds_state:new_id(A2),
            {ok, A4} = emqx_persistent_session_ds_state:commit(A3, #{lifetime => up, sync => true}),
            %% 2. Now C takes over the session. It should invalidate A's
            %% claim.
            {ok, C1} = emqx_persistent_session_ds_state:open(Id),
            {ok, C2} = emqx_persistent_session_ds_state:commit(C1, #{
                lifetime => takeover, sync => true
            }),
            %%   A loses:
            {1, A5} = emqx_persistent_session_ds_state:new_id(A4),
            ?assertMatch(
                ?err_unrec(_),
                emqx_persistent_session_ds_state:commit(A5, #{lifetime => up, sync => true})
            ),
            %% 3. Now we emulate the situation where C went down gracefully,
            %% and D and E take over simulataneously:
            {1, C3} = emqx_persistent_session_ds_state:new_id(C2),
            {ok, _} = emqx_persistent_session_ds_state:commit(C3, #{
                lifetime => terminate, sync => true
            }),
            {ok, D1} = emqx_persistent_session_ds_state:open(Id),
            {ok, E1} = emqx_persistent_session_ds_state:open(Id),
            %%   E commits first:
            {2, E2} = emqx_persistent_session_ds_state:new_id(E1),
            {ok, E3} = emqx_persistent_session_ds_state:commit(E2, #{
                lifetime => takeover, sync => true
            }),
            %%   D loses:
            ?assertMatch(
                ?err_unrec(_),
                emqx_persistent_session_ds_state:commit(D1, #{lifetime => takeover, sync => true})
            ),
            %% 4. Verify that commit with `lifetime => terminate'
            %% doesn't crash even when inconsistency is detected.
            %%
            %%   F takes over:
            {ok, F1} = emqx_persistent_session_ds_state:open(Id),
            {ok, _F2} = emqx_persistent_session_ds_state:commit(F1, #{
                lifetime => takeover, sync => true
            }),
            %%   E tries to commit, it fails:
            {3, E4} = emqx_persistent_session_ds_state:new_id(E3),
            ?assertMatch(
                ?err_unrec(_),
                emqx_persistent_session_ds_state:commit(E4, #{lifetime => terminate, sync => true})
            ),
            ok
        end,
        []
    ).

%% This testcase verifies what happens when session teardown is
%% interrupted in the middle.
%%
%% Expected behavior: next connection continues to tear down the old
%% session, then starts from scratch.
t_restore_half_closed(init, Config) ->
    start_cluster(?FUNCTION_NAME, Config, #{n => 1}).
t_restore_half_closed(Config) ->
    [Node1] = ?config(cluster_nodes, Config),
    Port = get_mqtt_port(Node1, tcp),
    ClientId = mk_clientid(?FUNCTION_NAME, sub),
    ?check_trace(
        begin
            %% Inject an error that will leave session in half-closed state:
            ?inject_crash(
                #{?snk_kind := ?sessds_teardown_session},
                snabbkaffe_nemesis:recover_after(1)
            ),
            %% 1. Start first incarnation of the client:
            Cli1 = start_connect_client(#{
                port => Port,
                clientid => ClientId
            }),
            {ok, _, _} = emqtt:subscribe(Cli1, <<"foo/+">>, ?QOS_1),
            ok = ?ON(Node1, emqx_persistent_session_ds:sync(ClientId)),
            %% Verify that routes exist:
            ?assertMatch(
                [_],
                ?ON(Node1, emqx_persistent_session_ds_router:topics())
            ),
            %% Disconnect session, while setting expiry interval to 0.
            %% This should trigger immediate session destruction:
            RCSuccess = 0,
            ok = emqtt:disconnect(Cli1, RCSuccess, #{'Session-Expiry-Interval' => 0}),
            %% Session should end up as offline and half-closed:
            %%
            %% NOTE: `hc := 0' means will message timer (if exists)
            %% should not be disarmed:
            ?retry(
                100,
                10,
                ?assertMatch(
                    #{s := #{metadata := #{hc := 0}}, '_alive' := false},
                    ?ON(Node1, emqx_persistent_session_ds:print_session(ClientId))
                )
            ),
            %% Routes still linger (however, in reality their state
            %% would be undefined):
            ?assertMatch(
                [_],
                ?ON(Node1, emqx_persistent_session_ds_router:topics())
            ),
            %% 2. Reconnect session. It should finish cleanups for the
            %% previous incarnation and start from scratch:
            {_Cli2, {ok, _}} = ?wait_async_action(
                start_connect_client(#{
                    port => Port,
                    clientid => ClientId,
                    clean_start => false
                }),
                #{?snk_kind := ?sessds_teardown_session}
            ),
            %% Old routes are gone:
            ?assertMatch(
                [],
                ?ON(Node1, emqx_persistent_session_ds_router:topics())
            ),
            %% Session state is clean:
            ok = ?ON(Node1, emqx_persistent_session_ds:sync(ClientId)),
            #{s := #{subscriptions := Subs, metadata := Meta}, '_alive' := {true, _}} = ?ON(
                Node1, emqx_persistent_session_ds:print_session(ClientId)
            ),
            ?assertNot(maps:is_key(hc, Meta)),
            ?assertEqual(0, maps:size(Subs))
        end,
        []
    ).

%% This testcase focuses on the synchronization between the channel
%% processes channels during the takeover. In particular, it verifies
%% that the new channel waits until the old one commits and releases
%% the session state, before claiming it. To rule out "lucky" timings,
%% this testcase injects sufficiently long delays into the old
%% channel's terminate callback.
t_takeover(init, Config) ->
    start_cluster(?FUNCTION_NAME, Config, #{n => 2}).
t_takeover(Config) ->
    [Node1, Node2] = ?config(cluster_nodes, Config),
    ClientId = mk_clientid(?FUNCTION_NAME, sub),
    Connect = fun(Node, CleanStart) ->
        Port = get_mqtt_port(Node, tcp),
        start_connect_client(#{
            port => Port,
            clientid => ClientId,
            clean_start => CleanStart
        })
    end,
    %% Block saving of the state by the old channel:
    Delay = 1000,
    InjectDelay = fun(N) ->
        ?force_ordering(
            #{?snk_kind := test_begin_terminate, n := N},
            #{?snk_kind := K} when
                K =:= sessds_begin_terminate orelse
                    K =:= ?sessds_drop
        ),
        proc_lib:spawn_link(
            fun() ->
                %% Delay before unblocking the old client client:
                ct:sleep(Delay),
                ?tp(notice, test_begin_terminate, #{n => N})
            end
        )
    end,
    ?check_trace(
        begin
            ?tp(notice, test_stage, #{}),
            Cli1 = Connect(Node1, false),
            %% 1. Takeover on the same node:
            ?tp(notice, test_stage, #{}),
            {ok, _, _} = emqtt:subscribe(Cli1, <<"foo">>, ?QOS_1),
            InjectDelay(1),
            Cli2 = Connect(Node1, false),
            {ok, _, _} = emqtt:subscribe(Cli2, <<"bar">>, ?QOS_1),
            %% 2. Takeover on another node:
            ?tp(notice, test_stage, #{}),
            InjectDelay(2),
            _ = Connect(Node2, false),
            ok = ?ON(Node2, emqx_persistent_session_ds:sync(ClientId)),
            ?assertMatch(
                #{
                    s := #{subscriptions := #{<<"foo">> := _, <<"bar">> := _}},
                    '_alive' := {true, _}
                },
                ?ON(Node2, emqx_persistent_session_ds:print_session(ClientId))
            ),
            %% 3. Takeover with clean start = true
            ?tp(notice, test_stage, #{}),
            InjectDelay(3),
            _ = Connect(Node1, true),
            ?assertMatch(
                #{
                    s := #{subscriptions := Subs},
                    '_alive' := {true, _}
                } when map_size(Subs) =:= 0,
                ?ON(Node1, emqx_persistent_session_ds:print_session(ClientId))
            )
        end,
        fun(Trace) ->
            Events = ?of_kind(
                [
                    test_begin_terminate,
                    sessds_begin_terminate,
                    ?sessds_terminate,
                    ?sessds_takeover,
                    ?sessds_open_state,
                    ?sessds_ensure_new,
                    test_stage
                ],
                Trace
            ),
            [Stage1, Stage2, Stage3, Stage4] = snabbkaffe:splitr(
                fun(#{?snk_kind := K}) ->
                    K =/= test_stage
                end,
                Events
            ),
            ?assertMatch(
                [
                    #{?snk_kind := test_stage},
                    #{?snk_kind := ?sessds_takeover, ?snk_span := start},
                    #{?snk_kind := ?sessds_takeover, ?snk_span := {complete, _}},
                    #{?snk_kind := ?sessds_ensure_new}
                ],
                Stage1
            ),
            ?assertMatch(
                [
                    #{?snk_kind := test_stage},
                    #{
                        ?snk_kind := ?sessds_takeover,
                        ?snk_span := start,
                        ?snk_meta := #{time := T1}
                    },
                    #{?snk_kind := test_begin_terminate, n := 1},
                    #{
                        ?snk_kind := sessds_begin_terminate,
                        ?snk_meta := #{time := T2},
                        reason := takenover
                    },
                    #{?snk_kind := ?sessds_terminate},
                    #{?snk_kind := ?sessds_takeover, ?snk_span := {complete, _}},
                    #{?snk_kind := ?sessds_open_state}
                ] when T2 - T1 >= Delay,
                Stage2
            ),
            ?assertMatch(
                [
                    #{?snk_kind := test_stage},
                    #{
                        ?snk_kind := ?sessds_takeover,
                        ?snk_span := start,
                        ?snk_meta := #{time := T1}
                    },
                    #{?snk_kind := test_begin_terminate, n := 2},
                    #{
                        ?snk_kind := sessds_begin_terminate,
                        ?snk_meta := #{time := T2},
                        reason := takenover
                    },
                    #{?snk_kind := ?sessds_terminate},
                    #{?snk_kind := ?sessds_takeover, ?snk_span := {complete, _}},
                    #{?snk_kind := ?sessds_open_state}
                ] when T2 - T1 >= Delay,
                Stage3
            ),
            %% NOTE: when the session is taken over with clean start =
            %% true, the channel logic omits `emqx_session:open',
            %% instead doing explicit `emqx_session:destroy' followed
            %% by `create'. Hence `sessds_takeover' events are
            %% missing:
            ?assertMatch(
                [
                    #{?snk_kind := test_stage, ?snk_meta := #{time := T1}},
                    #{?snk_kind := test_begin_terminate, n := 3},
                    #{
                        ?snk_kind := sessds_begin_terminate,
                        reason := discarded,
                        ?snk_meta := #{time := T2}
                    },
                    #{?snk_kind := ?sessds_terminate},
                    #{?snk_kind := ?sessds_ensure_new}
                ] when T2 - T1 >= Delay,
                Stage4
            )
        end
    ).

t_fuzz(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_fuzz(_Config) ->
    %% NOTE: we set timeout at the lowest level to capture the trace
    %% and have a nicer error message.
    %%
    %% By default the number of tests and max_size are set to low
    %% values to avoid blowing up CI. Hence it's recommended to
    %% increase the max_size and numtests when doing local
    %% development using "apps/emqx/test/sessds.cfg"
    NTests = ct:get_config({fuzzer, n_tests}, 10),
    MaxSize = ct:get_config({fuzzer, max_size}, 100),
    NCommandsFactor = ct:get_config({fuzzer, command_multiplier}, 1),
    ?run_prop(
        #{
            proper => #{
                timeout => 3_000_000,
                numtests => NTests,
                max_size => MaxSize,
                start_size => MaxSize,
                max_shrinks => 0
            }
        },
        ?forall_trace(
            Cmds,
            proper_statem:more_commands(
                NCommandsFactor,
                proper_statem:commands(
                    emqx_persistent_session_ds_fuzzer,
                    emqx_persistent_session_ds_fuzzer:initial_state(#{})
                )
            ),
            #{timetrap => 5_000 * length(Cmds) + 30_000},
            try
                %% Print information about the run:
                %% Initialize the system:
                ct:pal("*** Pre-test cleanup", []),
                emqx_persistent_session_ds_fuzzer:cleanup(),
                emqx_common_test_helpers:drop_all_ds_messages(),
                %% Run test:
                ct:pal("*** Commands:~n~s~n", [
                    emqx_persistent_session_ds_fuzzer:print_cmds(Cmds)
                ]),
                {_History, State, Result} = proper_statem:run_commands(
                    emqx_persistent_session_ds_fuzzer, Cmds
                ),
                ct:log(info, "*** Model state:~n  ~p~n", [State]),
                ct:log(info, "*** Session state:~n  ~p~n", [
                    emqx_persistent_session_ds_fuzzer:sut_state()
                ]),
                ct:log(debug, "*** Persistent session DB:~n  ~p~n", [
                    emqx_ds:dirty_read(sessions, ['#'])
                ]),
                ct:log("*** Result:~n  ~p~n", [Result]),
                Result =:= ok orelse error(Result)
            after
                ct:pal("*** Post-test cleanup", []),
                ok = emqx_persistent_session_ds_fuzzer:cleanup()
            end,
            [
                fun emqx_persistent_session_ds_fuzzer:tprop_packet_id_history/1,
                fun emqx_persistent_session_ds_fuzzer:tprop_qos12_delivery/1,
                fun no_abnormal_session_terminate/1,
                fun check_stream_state_transitions/1,
                fun no_abnormal_worker_terminate/1
                | emqx_persistent_session_ds:trace_specs()
            ]
        )
    ),
    snabbkaffe:stop().

t_session_discard_persistent_to_non_persistent(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_session_discard_persistent_to_non_persistent(_Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Params = #{
        client_id => ClientId,
        reconnect_opts =>
            #{
                clean_start => true,
                %% we set it to zero so that a new session is not created.
                properties => #{'Session-Expiry-Interval' => 0},
                proto_ver => v5
            }
    },
    do_t_session_discard(Params).

t_session_discard_persistent_to_persistent(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_session_discard_persistent_to_persistent(_Config) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Params = #{
        client_id => ClientId,
        reconnect_opts =>
            #{
                clean_start => true,
                properties => #{'Session-Expiry-Interval' => 30},
                proto_ver => v5
            }
    },
    do_t_session_discard(Params).

do_t_session_discard(Params) ->
    #{
        client_id := ClientId,
        reconnect_opts := ReconnectOpts0
    } = Params,
    ReconnectOpts = ReconnectOpts0#{clientid => ClientId},
    SubTopicFilter = <<"t/+">>,
    ?check_trace(
        #{timetrap => 30_000},
        begin
            ?tp(notice, "starting", #{}),
            Client0 = start_connect_client(#{
                clientid => ClientId,
                clean_start => true,
                properties => #{'Session-Expiry-Interval' => 30},
                proto_ver => v5
            }),
            ?tp(notice, "subscribing", #{}),
            {ok, _, [?RC_GRANTED_QOS_2]} = emqtt:subscribe(Client0, SubTopicFilter, qos2),
            %% Store some matching messages so that streams and iterators are created.
            ok = emqtt:publish(Client0, <<"t/1">>, <<"1">>),
            ok = emqtt:publish(Client0, <<"t/2">>, <<"2">>),
            ?retry(
                _Sleep0 = 100,
                _Attempts0 = 50,
                #{} = emqx_persistent_session_ds_state:print_session(ClientId)
            ),
            ok = emqtt:stop(Client0),
            ?tp(notice, "disconnected", #{}),

            ?tp(notice, "reconnecting", #{}),
            %% we still have the session:
            ?assertMatch(#{}, emqx_persistent_session_ds_state:print_session(ClientId)),
            Client1 = start_connect_client(ReconnectOpts),
            ?assertEqual([], emqtt:subscriptions(Client1)),
            case is_persistent_connect_opts(ReconnectOpts) of
                true ->
                    ?assertMatch(#{}, emqx_persistent_session_ds_state:print_session(ClientId));
                false ->
                    ?assertEqual(
                        undefined, emqx_persistent_session_ds_state:print_session(ClientId)
                    )
            end,
            ?assertEqual([], emqx_persistent_session_ds_router:topics()),
            ok = emqtt:stop(Client1),
            ?tp(notice, "disconnected", #{}),

            ok
        end,
        [fun check_stream_state_transitions/1]
    ),
    ok.

t_session_expiration1(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_session_expiration1(_Config) ->
    %% This testcase verifies that the properties passed in the
    %% CONNECT packet are respected by the GC process:
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Opts = #{
        clientid => ClientId,
        sequence => [
            {#{clean_start => false, properties => #{'Session-Expiry-Interval' => 30}}, #{}},
            {#{clean_start => false, properties => #{'Session-Expiry-Interval' => 1}}, #{}},
            {#{clean_start => false, properties => #{'Session-Expiry-Interval' => 30}}, #{}}
        ]
    },
    do_t_session_expiration(Opts).

t_session_expiration2(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_session_expiration2(_Config) ->
    %% This testcase updates the expiry interval for the session in
    %% the _DISCONNECT_ packet. This setting should be respected by GC
    %% process:
    ClientId = atom_to_binary(?FUNCTION_NAME),
    Opts = #{
        clientid => ClientId,
        sequence => [
            {#{clean_start => false, properties => #{'Session-Expiry-Interval' => 30}}, #{}},
            {#{clean_start => false, properties => #{'Session-Expiry-Interval' => 30}}, #{
                'Session-Expiry-Interval' => 1
            }},
            {#{clean_start => false, properties => #{'Session-Expiry-Interval' => 30}}, #{}}
        ]
    },
    do_t_session_expiration(Opts).

do_t_session_expiration(Opts) ->
    %% Sequence is a list of pairs of properties passed through the
    %% CONNECT and for the DISCONNECT for each session:
    #{
        clientid := ClientId,
        sequence := [
            {FirstConn, FirstDisconn},
            {SecondConn, SecondDisconn},
            {ThirdConn, ThirdDisconn}
        ]
    } = Opts,
    CommonParams = #{proto_ver => v5, clientid => ClientId},
    ?check_trace(
        #{timetrap => 30_000},
        begin
            Topic = <<"some/topic">>,
            Params0 = maps:merge(CommonParams, FirstConn),
            Client0 = start_connect_client(Params0),
            {ok, _, [?RC_GRANTED_QOS_2]} = emqtt:subscribe(Client0, Topic, ?QOS_2),
            #{s := #{subscriptions := Subs0}} = emqx_persistent_session_ds:print_session(ClientId),
            ?assertEqual(1, map_size(Subs0), #{subs => Subs0}),
            Info0 = maps:from_list(emqtt:info(Client0)),
            ?assertEqual(0, maps:get(session_present, Info0), #{info => Info0}),
            emqtt:disconnect(Client0, ?RC_NORMAL_DISCONNECTION, FirstDisconn),

            Params1 = maps:merge(CommonParams, SecondConn),
            Client1 = start_connect_client(Params1),
            Info1 = maps:from_list(emqtt:info(Client1)),
            ?assertEqual(1, maps:get(session_present, Info1), #{info => Info1}),
            Subs1 = emqtt:subscriptions(Client1),
            ?assertEqual([], Subs1),
            emqtt:disconnect(Client1, ?RC_NORMAL_DISCONNECTION, SecondDisconn),

            ct:sleep(2_500),

            Params2 = maps:merge(CommonParams, ThirdConn),
            Client2 = start_connect_client(Params2),
            Info2 = maps:from_list(emqtt:info(Client2)),
            ?assertEqual(0, maps:get(session_present, Info2), #{info => Info2}),
            Subs2 = emqtt:subscriptions(Client2),
            ?assertEqual([], Subs2),
            emqtt:publish(Client2, Topic, <<"payload">>),
            ?assertNotReceive({publish, #{topic := Topic}}),
            %% ensure subscriptions are absent from table.
            #{s := #{subscriptions := Subs3}} = emqx_persistent_session_ds:print_session(ClientId),
            ?assertEqual([], maps:to_list(Subs3)),
            emqtt:disconnect(Client2, ?RC_NORMAL_DISCONNECTION, ThirdDisconn),
            ok
        end,
        [fun check_stream_state_transitions/1]
    ),
    ok.

t_session_gc(init, Config) ->
    start_cluster(?FUNCTION_NAME, Config, #{n => 3}).
t_session_gc(Config) ->
    [Node1, _Node2, _Node3] = Nodes = ?config(cluster_nodes, Config),
    [
        Port1,
        Port2,
        Port3
    ] = lists:map(fun(N) -> get_mqtt_port(N, tcp) end, Nodes),
    ct:pal("Ports: ~p", [[Port1, Port2, Port3]]),
    CommonParams = #{
        clean_start => false,
        proto_ver => v5
    },
    StartClient = fun(ClientId, Port, ExpiryInterval) ->
        Params = maps:merge(CommonParams, #{
            clientid => ClientId,
            port => Port,
            properties => #{'Session-Expiry-Interval' => ExpiryInterval}
        }),
        start_connect_client(Params)
    end,

    ?check_trace(
        #{timetrap => 30_000},
        begin
            ClientId1 = <<"session_gc1">>,
            Client1 = ?retry(100, 10, StartClient(ClientId1, Port1, 30)),

            ClientId2 = <<"session_gc2">>,
            Client2 = ?retry(100, 10, StartClient(ClientId2, Port2, 1)),

            ClientId3 = <<"session_gc3">>,
            Client3 = ?retry(100, 10, StartClient(ClientId3, Port3, 1)),

            lists:foreach(
                fun(Client) ->
                    Topic = <<"some/topic">>,
                    Payload = <<"hi">>,
                    {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(Client, Topic, ?QOS_1),
                    {ok, _} = emqtt:publish(Client, Topic, Payload, ?QOS_1),
                    ok
                end,
                [Client1, Client2, Client3]
            ),

            %% Clients are alive:
            ?assertMatch([_, _, _], list_all_sessions(Node1), sessions),
            ?assertMatch([_, _, _], list_all_subscriptions(Node1), subscriptions),

            %% Now we disconnect 2 of them; only those should be GC'ed.

            ?tp(notice, "disconnecting client1", #{}),
            ?assertMatch(
                {ok, {ok, _}},
                ?wait_async_action(
                    emqtt:stop(Client2),
                    #{?snk_kind := ?sessds_terminate}
                )
            ),
            ?tp(notice, "disconnected client1", #{}),
            ?assertMatch(
                {ok, {ok, _}},
                ?wait_async_action(
                    emqtt:stop(Client3),
                    #{?snk_kind := ?sessds_terminate}
                )
            ),
            ?tp(notice, "disconnected client2", #{}),
            ?assertMatch(
                {ok, _},
                ?block_until(
                    #{
                        ?snk_kind := ?sessds_expired,
                        id := ClientId2
                    }
                )
            ),
            ?assertMatch(
                {ok, _},
                ?block_until(
                    #{
                        ?snk_kind := ?sessds_expired,
                        id := ClientId3
                    }
                )
            ),
            ?retry(50, 3, [ClientId1] = list_all_sessions(Node1)),
            ?assertMatch([_], list_all_subscriptions(Node1), subscriptions),
            ok
        end,
        [fun check_stream_state_transitions/1]
    ),
    ok.

t_crashed_node_session_gc(init, Config) ->
    start_cluster(?FUNCTION_NAME, Config, #{n => 3}).
t_crashed_node_session_gc(Config) ->
    [Node1, Node2 | _] = ?config(cluster_nodes, Config),
    Port = get_mqtt_port(Node1, tcp),
    ct:pal("Port: ~p", [Port]),

    ?check_trace(
        #{timetrap => 30_000},
        begin
            ClientId = <<"session_on_crashed_node">>,
            _ = start_connect_client(#{
                clientid => ClientId,
                port => Port,
                properties => #{'Session-Expiry-Interval' => 1},
                clean_start => false,
                proto_ver => v5
            }),
            ct:sleep(1500),
            emqx_cth_peer:kill(Node1),

            %% Much time has passed since the session last reported its alive time (on start).
            %% Last alive time was not persisted on connection shutdown since we brutally killed the node.
            %% However, the session should not be expired,
            %% because session's last alive time should be bumped by the node's last_alive_at, and
            %% the node only recently crashed.
            ?block_until(#{?snk_kind := ?sessds_expired, id := ClientId}),
            %%% Wait for possible async dirty session delete
            ?retry(
                100,
                10,
                ?assertMatch([], list_all_sessions(Node2), sessions)
            )
        end,
        [fun check_stream_state_transitions/1]
    ),
    ok.

%% FIXME: This testcase relies too much on the implementation details.
%% There should be a standard mechanism for emulating partial failures
%% that doesn't rely on mocking.
%%
%% %% Verify that the session recovers smoothly from transient errors during
%% %% replay.
%% t_session_replay_retry(init, Config) ->
%%     start_local(?FUNCTION_NAME, Config).
%% t_session_replay_retry(_Config) ->
%%     ?check_trace(
%%         begin
%%             ?SETUP_MOD:init_mock_transient_failure(),
%%             ClientId = mk_clientid(?FUNCTION_NAME, sub),
%%             NClients = 10,
%%             ClientSubOpts = #{
%%                 clientid => ClientId,
%%                 auto_ack => never
%%             },
%%             ClientSub = start_connect_client(ClientSubOpts),
%%             ?assertMatch(
%%                 {ok, _, [?RC_GRANTED_QOS_1]},
%%                 emqtt:subscribe(ClientSub, <<"t/#">>, ?QOS_1)
%%             ),
%%
%%             ClientsPub = [
%%                 start_connect_client(#{
%%                     clientid => mk_clientid(?FUNCTION_NAME, I),
%%                     properties => #{'Session-Expiry-Interval' => 0}
%%                 })
%%              || I <- lists:seq(1, NClients)
%%             ],
%%             lists:foreach(
%%                 fun(Client) ->
%%                     Index = integer_to_binary(rand:uniform(NClients)),
%%                     Topic = <<"t/", Index/binary>>,
%%                     ?assertMatch({ok, #{}}, emqtt:publish(Client, Topic, Index, 1))
%%                 end,
%%                 ClientsPub
%%             ),
%%
%%             Pubs0 = emqx_common_test_helpers:wait_publishes(NClients, 5_000),
%%             NPubs = length(Pubs0),
%%             ?assertEqual(NClients, NPubs, ?drainMailbox(2_500)),
%%
%%             ok = emqtt:stop(ClientSub),
%%
%%             %% Make `emqx_ds` believe that roughly half of the shards are unavailable.
%%             ?SETUP_MOD:mock_transient_failure(),
%%
%%             _ClientSub = start_connect_client(ClientSubOpts#{clean_start => false}),
%%
%%             Pubs1 = emqx_common_test_helpers:wait_publishes(NPubs, 5_000),
%%             ?assert(length(Pubs1) < length(Pubs0), #{
%%                 num_pubs1 => length(Pubs1),
%%                 num_pubs0 => length(Pubs0),
%%                 pubs1 => Pubs1,
%%                 pubs0 => Pubs0
%%             }),
%%
%%             %% "Recover" the shards.
%%             ?SETUP_MOD:unmock_transient_failure(),
%%
%%             Pubs2 = emqx_common_test_helpers:wait_publishes(NPubs - length(Pubs1), 5_000),
%%             snabbkaffe_diff:assert_lists_eq(
%%                 [maps:with([topic, payload, qos], P) || P <- Pubs0],
%%                 [maps:with([topic, payload, qos], P) || P <- Pubs1 ++ Pubs2],
%%                 #{comment => emqx_persistent_session_ds:print_session(ClientId)}
%%             )
%%         end,
%%         []
%%     ).

%% Check that we send will messages when performing GC without relying on timers set by
%% the channel process.
t_delayed_will_message(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_delayed_will_message(_Config) ->
    ?check_trace(
        #{timetrap => 15_000},
        begin
            WillTopic = <<"will/t">>,
            ok = emqx:subscribe(WillTopic, #{qos => 2}),
            ClientId = <<"will_msg_client">>,
            Client = start_connect_client(#{
                clientid => ClientId,
                will_topic => WillTopic,
                will_payload => <<"will payload">>,
                will_qos => 0,
                will_props => #{'Will-Delay-Interval' => 5}
            }),
            %% Use reason code =/= `?RC_SUCCESS' to allow will message
            {ok, {ok, _}} =
                ?wait_async_action(
                    emqtt:disconnect(Client, ?RC_UNSPECIFIED_ERROR),
                    #{?snk_kind := emqx_cm_clean_down}
                ),
            ?assertReceive({deliver, WillTopic, _}, 10_000)
        end,
        [fun check_stream_state_transitions/1]
    ),
    ok.

%% Verify that session handles restart of the shard (or the entire DB)
%% smoothly:
t_ds_resubscribe(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_ds_resubscribe(_Config) ->
    ClientId = mk_clientid(?FUNCTION_NAME, sub),
    TopicFilter = <<"t/+">>,
    ?check_trace(
        #{timetrap => 20_000},
        begin
            %% Spawn clients:
            Pub = start_client(#{clientid => mk_clientid(?FUNCTION_NAME, pub)}),
            {ok, _} = emqtt:connect(Pub),
            Sub = start_client(#{clientid => ClientId}),
            {ok, _} = emqtt:connect(Sub),
            %% Monitor the session to make sure it doesn't crash during the test:
            #{'_alive' := {true, SessPid}} = emqx_persistent_session_ds:print_session(ClientId),
            MRef = monitor(process, SessPid),
            %% Subscribe to the topic:
            {ok, _, _} = emqtt:subscribe(Sub, TopicFilter, ?QOS_1),
            %% Publish some messages and wait for the sub to create
            %% the subscription:
            ?wait_async_action(
                {ok, _} = emqtt:publish(Pub, <<"t/1">>, <<"1">>, ?QOS_1),
                #{?snk_kind := ?sessds_sched_subscribe}
            ),
            %% Collect messages:
            [#{payload := <<"1">>}] = emqx_common_test_helpers:wait_publishes(1, 5_000),
            %% Verify that the session noticed failure of the DB and
            %% tried to re-subscribe, unsuccessfully at first:
            ?tp(notice, "test: Stopping the DB", #{}),
            ?wait_async_action(
                ?wait_async_action(
                    ok = emqx_ds:close_db(?PERSISTENT_MESSAGE_DB),
                    #{?snk_kind := ?sessds_sub_down}
                ),
                #{?snk_kind := ?sessds_sched_subscribe_fail}
            ),
            %% Bring the DB back up and verify that session
            %% successfully resubscribed:
            ?tp(notice, "test: Restarting the DB", #{}),
            {ok, EvtSub} = snabbkaffe:subscribe(
                ?match_event(#{?snk_kind := ?sessds_sched_subscribe})
            ),
            ok = emqx_ds:open_db(?PERSISTENT_MESSAGE_DB, emqx_persistent_message:get_db_config()),
            ok = emqx_ds:wait_db(?PERSISTENT_MESSAGE_DB, all, infinity),
            %% Publish a message to verify that session resubscribed
            %% from the correct point:
            {ok, _} = emqtt:publish(Pub, <<"t/1">>, <<"2">>, ?QOS_1),
            ?assertMatch({ok, [_]}, snabbkaffe:receive_events(EvtSub)),
            [#{payload := <<"2">>}] = emqx_common_test_helpers:wait_publishes(1, 5_000),
            %% Check that the session survived through the entire
            %% ordeal without crashing:
            receive
                {'DOWN', MRef, process, _, Reason} ->
                    error(#{reason => Reason, msg => session_crashed})
            after 1000 ->
                ok
            end
        end,
        []
    ).

%% Verify graceful handling of recoverable errors during async commit:
%% The session should survive transient DB timeouts (emulated by
%% suspending the workers) and eventually commit successfully when the
%% DB recovers.
t_recoverable_commit_error(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_recoverable_commit_error(_Config) ->
    ClientId = mk_clientid(?FUNCTION_NAME, sub),
    SubTopic = <<"t/+">>,
    PubTopic = <<"t/1">>,
    ?check_trace(
        #{timetrap => 30_000},
        begin
            %% Start publisher and subscriber clients:
            Pub = start_client(#{clientid => mk_clientid(?FUNCTION_NAME, pub)}),
            {ok, _} = emqtt:connect(Pub),
            Sub = start_client(#{clientid => ClientId}),
            {ok, _} = emqtt:connect(Sub),
            %% Get the session process pid:
            #{'_alive' := {true, SessPid}} =
                emqx_persistent_session_ds:print_session(ClientId),
            %% Subscribe:
            {ok, _, [?RC_GRANTED_QOS_1]} = emqtt:subscribe(Sub, SubTopic, ?QOS_1),
            %% Suspend all emqx_ds_optimistic_tx processes for the
            %% session DB. This simulates a DB overload:
            OtxPids = [
                begin
                    Pid = emqx_ds_optimistic_tx:where(sessions, Shard),
                    ok = sys:suspend(Pid),
                    Pid
                end
             || Shard <- emqx_ds:list_shards(sessions)
            ],
            %% Publish some messages so that session state is dirty:
            ?wait_async_action(
                {ok, _} = emqtt:publish(Pub, PubTopic, <<"1">>, ?QOS_1),
                #{?snk_kind := ?sessds_sched_subscribe}
            ),
            %% Trigger async commit. The DS workers are suspended, so
            %% the commit will time out and the session layer
            %% translates the timeout to a recoverable error.
            SessPid ! {timeout, fake, {emqx_session, timer_commit}},
            %% Verify commit failure is reported as recoverable:
            ?block_until(
                #{?snk_kind := ?sessds_commit_failure, recoverable := true}
            ),
            %% Session should survive - still alive after recoverable
            %% commit failure and dirty flag is set:
            ?assertMatch(
                #{'_alive' := {true, SessPid}, s := #{collection_dirty := true}},
                emqx_persistent_session_ds:print_session(ClientId)
            ),
            %% Resume the DS processes - DB recovers:
            [sys:resume(I) || I <- OtxPids],
            %% Wait for the session to eventually commit:
            SessPid ! {timeout, fake, {emqx_session, timer_commit}},
            ct:sleep(3_000),
            %% Session is alive and dirty flag is cleared:
            ?assertMatch(
                #{'_alive' := {true, SessPid}, s := #{collection_dirty := false}},
                emqx_persistent_session_ds:print_session(ClientId)
            ),
            %% Disconnect subscriber, it should terminate gracefully:
            ?assertMatch(ok, emqtt:disconnect(Sub))
        end,
        fun(Trace) ->
            ?assertMatch(
                [],
                ?of_kind(unclean_terminate, Trace)
            )
        end
    ).

%% https://github.com/emqx/emqx/issues/19568
%% Verify graceful handling of unrecoverable errors during async checkpoint:
t_unrecoverable_commit_error(init, Config) ->
    start_local(?FUNCTION_NAME, Config).
t_unrecoverable_commit_error(_Config) ->
    ClientId = mk_clientid(?FUNCTION_NAME, sub),
    TopicFilter = <<"t/+">>,
    WillTopic = <<"will">>,
    ?check_trace(
        #{timetrap => 30_000},
        begin
            %% Prepare:
            Pub = start_client(#{clientid => mk_clientid(?FUNCTION_NAME, pub)}),
            {ok, _} = emqtt:connect(Pub),
            Sub = start_client(#{
                clientid => ClientId,
                will_topic => WillTopic,
                will_payload => <<"will payload">>
            }),
            {ok, _} = emqtt:connect(Sub),
            {ok, _, _} = emqtt:subscribe(Pub, WillTopic, ?QOS_1),
            %% Get pid of the session:
            #{'_alive' := {true, SessPid}} = emqx_persistent_session_ds:print_session(ClientId),
            MRef = monitor(process, SessPid),
            %% Subscribe test client to a topic:
            {ok, _, _} = emqtt:subscribe(Sub, TopicFilter, ?QOS_1),
            %% Hijack the session state, it should cause subsequent
            %% commits by the original session to fail:
            {ok, SessState} = emqx_persistent_session_ds_state:open(ClientId),
            {ok, _} = emqx_persistent_session_ds_state:commit(SessState, #{
                lifetime => takeover, sync => true
            }),
            ?tp(notice, test_session_corrupted, #{}),
            %% Make the original session's state dirty by publishing
            %% some messages:
            ?wait_async_action(
                {ok, _} = emqtt:publish(Pub, <<"t/1">>, <<"1">>, ?QOS_1),
                #{?snk_kind := ?sessds_sched_subscribe}
            ),
            %% Trigger async commit, it should fail shortly:
            SessPid ! {timeout, fake, {emqx_session, timer_commit}},
            ?block_until(#{?snk_kind := ?sessds_commit_failure}),
            %% Will message should be sent:
            ?assertReceive({publish, #{topic := WillTopic}}, 1_000),
            %% Session should terminate with "unspecified error"
            %% reason code:
            ?assertReceive({disconnected, ?RC_UNSPECIFIED_ERROR, _}, 1_000),
            %% Check that the session process terminated:
            ?assertReceive({'DOWN', MRef, process, _, _}, 1_000)
        end,
        fun(Trace) ->
            ?assertMatch(
                [],
                ?of_kind(unclean_terminate, Trace)
            )
        end
    ).

%% Trace specifications:

%% @doc Verify that sessions didn't terminate abnormally. Note: it's
%% not part of emqx_persistent_session_ds:trace_props because,
%% strictly speaking, in the real world session may be terminated for
%% many reasons.
no_abnormal_session_terminate(Trace) ->
    lists:foreach(
        fun
            (#{?snk_kind := ?sessds_terminate} = E) ->
                case E of
                    #{reason := takenover} -> ok;
                    #{reason := kicked} -> ok;
                    #{reason := {shutdown, tcp_closed}} -> ok;
                    #{reason := {shutdown, closed}} -> ok
                end;
            (_) ->
                ok
        end,
        Trace
    ).

no_abnormal_worker_terminate(Trace) ->
    ?assertMatch([], ?of_kind(emqx_ds_abnormal_process_terminate, Trace)).

check_stream_state_transitions(Trace) ->
    %% Check sequence of state transitions for each stream replay
    %% state:
    Groups = maps:groups_from_list(
        fun(#{key := Key, ?snk_meta := #{clientid := ClientId}}) -> {ClientId, Key} end,
        fun(#{to := To}) -> To end,
        ?of_kind(sessds_stream_state_trans, Trace)
    ),
    ct:pal("~p: Verified state transitions of ~p streams.", [?FUNCTION_NAME, maps:size(Groups)]),
    maps:foreach(
        fun(StreamId, Transitions) ->
            ct:pal("Stream: ~p~n  ~p", [StreamId, Transitions]),
            check_stream_state_transitions(StreamId, Transitions, void)
        end,
        Groups
    ).

%% erlfmt-ignore
check_stream_state_transitions(_StreamId, [], _) ->
    true;
check_stream_state_transitions(StreamId = {ClientId, Key}, ['$restore', To | Rest], State) ->
    %% This clause verifies that restored session re-calculates states
    %% of the streams exactly as they were before.
    case To of
        State ->
            check_stream_state_transitions(StreamId, Rest, State);
        _ ->
            error(#{
                kind => inconsistent_stream_state_after_session_restore,
                from => State,
                to => To,
                clientid => ClientId,
                key => Key
            })
    end;
check_stream_state_transitions(StreamId = {ClientId, Key}, [To | Rest], State) ->
    %% See FSM in emqx_persistent_session_ds_stream_scheduler.erl:
    case {State, To} of
        {void, r} -> ok;
        {void, p} -> ok;
        %% P
        {p, r} -> ok;
        {p, u} -> ok;
        %% This is allowed since list of pending streams is rebuilt
        %% from scratch every time:
        {p, p} -> ok;
        %% R
        {r, bq1} -> ok;
        {r, bq2} -> ok;
        {r, bq12} -> ok;
        {r, u} -> ok;
        {r, r} -> ok;
        %% BQ1
        {bq1, u} -> ok;
        {bq1, r} -> ok;
        %% BQ2
        {bq2, u} -> ok;
        {bq2, r} -> ok;
        %% BQ12
        {bq12, bq1} -> ok;
        {bq12, bq2} -> ok;
        %% U
        {u, u} -> ok;
        _ ->
            error(#{
                kind => invalid_state_transition,
                from => State,
                to => To,
                clientid => ClientId,
                key => Key
            })
    end,
    check_stream_state_transitions(StreamId, Rest, To).

%% Init/cleanup

start_cluster(TestCase, Config0, ClusterOpts) ->
    %% N.B.: some of the tests start a single-node cluster, so it's fine to test them with the
    %% `builtin_local' backend.
    DurableSessionsOpts = #{
        <<"checkpoint_interval">> => <<"500ms">>
    },
    Opts = emqx_utils_maps:deep_merge(ClusterOpts, #{
        durable_sessions_opts => DurableSessionsOpts,
        wait_readiness_timeout => 30_000,
        work_dir => emqx_cth_suite:work_dir(TestCase, Config0)
    }),
    ClusterSpec = cluster(Opts),
    Config = emqx_common_test_helpers:start_cluster_ds(Config0, ClusterSpec, Opts),
    Cleanup =
        fun() ->
            emqx_common_test_helpers:stop_cluster_ds(Config)
        end,
    [{cleanup, Cleanup} | Config].

start_local(TestCase, Config0) ->
    DurableSessionsOpts = #{
        <<"enable">> => true
    },
    Opts = #{
        durable_storage_opts =>
            #{
                <<"messages">> =>
                    #{
                        <<"backend">> => builtin_local,
                        <<"transaction">> => #{<<"idle_flush_interval">> => 0}
                    },
                <<"sessions">> =>
                    #{
                        <<"backend">> => builtin_local,
                        <<"transaction">> => #{<<"idle_flush_interval">> => 0}
                    },
                <<"timers">> => #{<<"backend">> => builtin_local}
            },
        durable_sessions_opts => DurableSessionsOpts,
        start_emqx_conf => false,
        work_dir => emqx_cth_suite:work_dir(TestCase, Config0)
    },
    Config = emqx_common_test_helpers:start_apps_ds(Config0, _ExtraApps = [], Opts),
    Cleanup =
        fun() ->
            ct:pal("Stopping apps ~p", [Config]),
            emqx_common_test_helpers:stop_apps_ds(Config)
        end,
    ok = emqx_persistent_message:wait_readiness(5_000),
    [{cleanup, Cleanup} | Config].
