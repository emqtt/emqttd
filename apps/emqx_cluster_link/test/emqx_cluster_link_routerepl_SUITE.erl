%%--------------------------------------------------------------------
%% Copyright (c) 2024-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_cluster_link_routerepl_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/asserts.hrl").

-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx_utils/include/emqx_message.hrl").
-include_lib("emqx_cluster_link/include/emqx_cluster_link.hrl").
-include_lib("emqx/include/emqx_config.hrl").
-include_lib("emqx/include/emqx_managed_certs.hrl").

-compile(export_all).
-compile(nowarn_export_all).

%%

suite() ->
    [{timetrap, {seconds, 30}}].

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    TLSConfig = emqx_common_test_helpers:listener_test_certs("listeners.ssl.default"),
    Apps = emqx_cth_suite:start(
        [
            {emqx, TLSConfig},
            {emqx_conf, TLSConfig},
            {emqx_cluster_link, #{override_env => [{routerepl_actor_reconnect_timeout, 1000}]}}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    ok = emqx_config:put([cluster, name], rrtest),
    [{suite_apps, Apps} | Config].

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(suite_apps, Config)).

init_per_testcase(TCName, Config) ->
    emqx_common_test_helpers:init_per_testcase(?MODULE, TCName, Config).

end_per_testcase(TCName, Config) ->
    emqx_common_test_helpers:end_per_testcase(?MODULE, TCName, Config).

%%

t_protocol_error_logging('init', Config) ->
    Config;
t_protocol_error_logging('end', _Config) ->
    snabbkaffe:stop().

t_protocol_error_logging(_Config) ->
    Invalid = #{'$op' => <<"route">>, 10 => <<"actor">>, 11 => 1, 12 => [invalid]},
    Unknown = #{'$op' => <<"future_operation">>, payload => <<"private-data">>},
    ?check_trace(
        begin
            lists:foreach(
                fun(Operation) ->
                    Msg = emqx_message:make(
                        undefined, 0, ?ROUTE_TOPIC(<<"remote">>), term_to_binary(Operation)
                    ),
                    {stop, OutMsg} = emqx_cluster_link:on_message_publish(Msg),
                    ?assertEqual(true, emqx_message:get_header(should_disconnect, OutMsg))
                end,
                [Invalid, Unknown]
            )
        end,
        fun(Trace) ->
            [InvalidEvent, UnknownEvent] = ?of_kind("cluster_link_routerepl_protocol_error", Trace),
            ?assertMatch(#{reason := invalid_route_op}, InvalidEvent),
            ?assertNot(maps:is_key(stacktrace, InvalidEvent)),
            ?assertMatch(#{operation := <<"future_operation">>}, UnknownEvent),
            ?assertNot(maps:is_key(payload, UnknownEvent))
        end
    ).

-doc "A client publishing an invalid route operation is disconnected for every QoS.".
t_invalid_route_op_disconnects_client(_Config) ->
    Invalid = #{'$op' => <<"route">>, 10 => <<"actor">>, 11 => 1, 12 => [invalid]},
    lists:foreach(
        fun(QoS) ->
            ClientId = <<"invalid-route-op-", (integer_to_binary(QoS))/binary>>,
            {ok, Client} = emqtt:start_link([
                {clientid, ClientId}, {proto_ver, v5}, {reconnect, 0}
            ]),
            true = unlink(Client),
            Ref = monitor(process, Client),
            {ok, _} = emqtt:connect(Client),
            _ =
                catch emqtt:publish(
                    Client, ?ROUTE_TOPIC(<<"remote">>), term_to_binary(Invalid), QoS
                ),
            ?assertReceive(
                {'DOWN', Ref, process, Client,
                    {shutdown, {disconnected, ?RC_IMPLEMENTATION_SPECIFIC_ERROR, _}}},
                5_000
            )
        end,
        [0, 1, 2]
    ).

%% If an exception occurs while handling a route op message, we disconnect the upstream
%% actor client so it restarts.
t_disconnect_on_errors('init', Config) ->
    Config;
t_disconnect_on_errors('end', _Config) ->
    snabbkaffe:stop().

t_disconnect_on_errors(_Config) ->
    Actor = ?FUNCTION_NAME,
    ActorIn = atom_to_binary(Actor),
    TargetCluster = <<"disconnerr">>,
    ActorMF = fun
        (incarnation) -> erlang:system_time(millisecond);
        (marker) -> TargetCluster
    end,
    Link = mk_self_link(TargetCluster, [<<"#">>]),
    ?check_trace(
        #{timetrap => 5_000},
        begin
            %% Make the remote connection side crash on receiving actor init:
            ?inject_crash(
                #{?snk_kind := "cluster_link_routerepl_in_actor_init", actor := ActorIn},
                snabbkaffe_nemesis:recover_after(1)
            ),
            %% Start route replication and wait until it is online:
            %% Remote side should see a random crash, interpret it as a protocol error,
            %% and disconnect.
            {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
            ?block_until(#{?snk_kind := "cluster_link_routerepl_connected", actor := Actor}),
            ?block_until(#{?snk_kind := "cluster_link_routerepl_connection_down", actor := Actor}),
            %% Stop the route replication:
            true = erlang:unlink(RouteRepl),
            ok = gen:stop(RouteRepl, shutdown, infinity)
        end,
        fun(Trace) ->
            ?strict_causality(
                #{?snk_kind := snabbkaffe_crash},
                #{?snk_kind := "cluster_link_routerepl_protocol_error"},
                Trace
            )
        end
    ).

-doc """
Checks that route replication over TLS with `verify_peer` uses the CA of a referenced
managed certificate bundle.
""".
t_managed_certs('init', Config) ->
    Config;
t_managed_certs('end', _Config) ->
    ok = emqx_managed_certs:delete_bundle(?global_ns, <<"listener_ca">>),
    snabbkaffe:stop().

t_managed_certs(_Config) ->
    Actor = ?FUNCTION_NAME,
    TargetCluster = <<"managedcerts">>,
    BundleName = <<"listener_ca">>,
    #{cacertfile := CAFile, certfile := CertFile, keyfile := KeyFile} =
        emqx_config:get([listeners, ssl, default, ssl_options]),
    Files = maps:map(
        fun(_Kind, Path) -> read_file(Path) end,
        #{?FILE_KIND_CA => CAFile, ?FILE_KIND_CHAIN => CertFile, ?FILE_KIND_KEY => KeyFile}
    ),
    ok = emqx_managed_certs:add_managed_files(?global_ns, BundleName, Files),
    ActorMF = mk_actor_mf(TargetCluster),
    Link = mk_self_tls_link(TargetCluster, BundleName),
    ?check_trace(
        #{timetrap => 10_000},
        begin
            {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
            ?block_until(#{?snk_kind := "cluster_link_routerepl_connected", actor := Actor}),
            true = erlang:unlink(RouteRepl),
            ok = gen:stop(RouteRepl, shutdown, infinity)
        end,
        fun(Trace) ->
            ?assertEqual([], ?of_kind("cluster_link_routerepl_connection_failed", Trace))
        end
    ).

t_default_ciphers_chacha20(init, Config) ->
    Config;
t_default_ciphers_chacha20('end', _Config) ->
    snabbkaffe:stop().

-doc """
Route replication and message forwarding share the same MQTT option builder.
Connecting to a TLS 1.2 ChaCha20-only peer checks that the builder uses the emqtt
converter. The general TLS client converter excludes this cipher by default.
""".
t_default_ciphers_chacha20(_Config) ->
    Actor = ?FUNCTION_NAME,
    TargetCluster = <<"chacha20">>,
    ActorMF = mk_actor_mf(TargetCluster),
    emqx_cth_listener:with_tls12_chacha20_listener(Actor, fun(Port) ->
        Link = mk_self_tls_link(TargetCluster, Port, #{<<"enable">> => true}),
        ?check_trace(
            #{timetrap => 10_000},
            begin
                {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
                try
                    {ok, _} = ?block_until(
                        #{?snk_kind := "cluster_link_routerepl_connected", actor := Actor}, 5_000
                    )
                after
                    unlink(RouteRepl),
                    gen:stop(RouteRepl, shutdown, infinity)
                end
            end,
            fun(Trace) ->
                ?assertEqual([], ?of_kind("cluster_link_routerepl_connection_failed", Trace))
            end
        )
    end).

-doc """
Checks that route replication reports a connection failure and keeps running when the
referenced managed certificate bundle does not exist.
""".
t_managed_certs_missing_bundle('init', Config) ->
    Config;
t_managed_certs_missing_bundle('end', _Config) ->
    snabbkaffe:stop().

t_managed_certs_missing_bundle(_Config) ->
    Actor = ?FUNCTION_NAME,
    TargetCluster = <<"nobundle">>,
    ActorMF = mk_actor_mf(TargetCluster),
    Link = mk_self_tls_link(TargetCluster, <<"no_such_bundle">>),
    ?check_trace(
        #{timetrap => 10_000},
        begin
            {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
            {ok, #{reason := Reason}} = ?block_until(
                #{?snk_kind := "cluster_link_routerepl_connection_failed", actor := Actor}
            ),
            ?assertMatch(#{error := <<"failed_to_resolve_managed_certs">>}, Reason),
            ?assert(is_process_alive(RouteRepl)),
            true = erlang:unlink(RouteRepl),
            ok = gen:stop(RouteRepl, shutdown, infinity)
        end,
        []
    ).

%% If a timeout occurs during actor state initialization, we close the (potentially
%% unhealthy) connection and start anew.
t_restart_connection_on_actor_init_timeout('init', Config) ->
    HSt = mk_hookst(),
    ok = emqx_hooks:add(
        'message.publish',
        {?MODULE, h_restart_connection_on_actor_init_timeout, [HSt]},
        ?HP_HIGHEST
    ),
    [{hook_state, HSt} | Config];
t_restart_connection_on_actor_init_timeout('end', _Config) ->
    ok = emqx_hooks:del(
        'message.publish',
        {?MODULE, h_restart_connection_on_actor_init_timeout}
    ),
    snabbkaffe:stop().

t_restart_connection_on_actor_init_timeout(Config) ->
    Actor = ?FUNCTION_NAME,
    TargetCluster = <<"actorinit">>,
    ActorMF = fun
        (incarnation) -> erlang:system_time(millisecond);
        (marker) -> TargetCluster
    end,
    Link = mk_self_link(TargetCluster, [<<"#">>]),
    %% Make hook initially drop actor init handshakes messages:
    HSt = ?config(hook_state, Config),
    hookst_put(ignore_init, true, HSt),
    ?check_trace(
        #{timetrap => 10_000},
        begin
            %% Start route replication and wait until it is connected:
            {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
            ?block_until(#{?snk_kind := "cluster_link_routerepl_connected", actor := Actor}),
            %% Since `h_restart_connection_on_actor_init_timeout` stops cluster link from
            %% seeing handshakes, routerepl should eventually timeout:
            ?block_until(#{?snk_kind := "cluster_link_routerepl_handshake_timeout", actor := Actor}),
            %% Fix the hook:
            %% Route replication should eventually reconnect and rebootstrap.
            hookst_put(ignore_init, false, HSt),
            ?block_until(#{?snk_kind := "cluster_link_routerepl_bootstrap_complete", actor := Actor}),
            %% Stop the route replication:
            true = erlang:unlink(RouteRepl),
            ok = gen:stop(RouteRepl, shutdown, infinity)
        end,
        [
            {"There were 2 separate connection attempts", fun(Trace) ->
                ?assertMatch(
                    [_Conn1, _Conn2],
                    ?of_kind("cluster_link_routerepl_connected", Trace)
                )
            end},
            {"Handshake timeout caused route replication to abandon existing connection", fun(
                Trace
            ) ->
                ?assert(
                    ?strict_causality(
                        #{?snk_kind := "cluster_link_routerepl_handshake_timeout"},
                        #{?snk_kind := "cluster_link_routerepl_stop_client"},
                        Trace
                    )
                )
            end}
        ]
    ).

t_invalid_actor_init_ack_keeps_timeout('init', Config) ->
    t_restart_connection_on_actor_init_timeout('init', Config);
t_invalid_actor_init_ack_keeps_timeout('end', Config) ->
    t_restart_connection_on_actor_init_timeout('end', Config).

t_invalid_actor_init_ack_keeps_timeout(Config) ->
    Actor = ?FUNCTION_NAME,
    TargetCluster = <<"invalid-actor-init">>,
    ActorMF = fun
        (incarnation) -> erlang:system_time(millisecond);
        (marker) -> TargetCluster
    end,
    Link = mk_self_link(TargetCluster, [<<"#">>]),
    HSt = ?config(hook_state, Config),
    hookst_put(ignore_init, invalid, HSt),
    ?check_trace(
        #{timetrap => 10_000},
        begin
            {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
            ?block_until(#{
                ?snk_kind := "cluster_link_routerepl_handshake_invalid_ack", actor := Actor
            }),
            ?block_until(#{?snk_kind := "cluster_link_routerepl_handshake_timeout", actor := Actor}),
            hookst_put(ignore_init, false, HSt),
            ?block_until(#{?snk_kind := "cluster_link_routerepl_bootstrap_complete", actor := Actor}),
            true = erlang:unlink(RouteRepl),
            ok = gen:stop(RouteRepl, shutdown, infinity)
        end,
        fun(Trace) ->
            ?assert(
                ?strict_causality(
                    #{?snk_kind := "cluster_link_routerepl_handshake_invalid_ack"},
                    #{?snk_kind := "cluster_link_routerepl_handshake_timeout"},
                    Trace
                )
            )
        end
    ).

t_invalid_actor_init_ack_then_valid('init', Config) ->
    t_restart_connection_on_actor_init_timeout('init', Config);
t_invalid_actor_init_ack_then_valid('end', Config) ->
    t_restart_connection_on_actor_init_timeout('end', Config).

t_invalid_actor_init_ack_then_valid(Config) ->
    Actor = ?FUNCTION_NAME,
    TargetCluster = <<"invalid-then-valid-ack">>,
    ActorMF = fun
        (incarnation) -> erlang:system_time(millisecond);
        (marker) -> TargetCluster
    end,
    Link = mk_self_link(TargetCluster, [<<"#">>]),
    HSt = ?config(hook_state, Config),
    hookst_put(ignore_init, invalid_then_valid, HSt),
    ?check_trace(
        #{timetrap => 10_000},
        begin
            {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
            ?block_until(#{
                ?snk_kind := "cluster_link_routerepl_handshake_invalid_ack", actor := Actor
            }),
            ?block_until(#{?snk_kind := "cluster_link_routerepl_bootstrap_complete", actor := Actor}),
            true = erlang:unlink(RouteRepl),
            ok = gen:stop(RouteRepl, shutdown, infinity)
        end,
        fun(Trace) ->
            ?assertEqual(1, length(?of_kind("cluster_link_routerepl_connected", Trace))),
            ?assertEqual([], ?of_kind("cluster_link_routerepl_handshake_timeout", Trace))
        end
    ).

h_restart_connection_on_actor_init_timeout(
    Msg = #message{
        topic = Topic = <<?ROUTE_TOPIC_PREFIX, Cluster/binary>>,
        payload = Payload
    },
    HSt
) ->
    ?assertEqual(<<"rrtest">>, Cluster),
    RouteOp = emqx_cluster_link_mqtt:decode_route_op(Payload),
    ct:pal("~p: ~s <- ~p", [?FUNCTION_NAME, Topic, RouteOp]),
    case RouteOp of
        {actor_init, #{actor := Actor}, _Info} ->
            case hookst_get(ignore_init, HSt) of
                true ->
                    %% Ignore the handshake:
                    {stop, Msg};
                Mode when Mode =:= invalid; Mode =:= invalid_then_valid ->
                    MsgResp = emqx_cluster_link_mqtt:mk_actor_init_ack(Actor, true, Msg),
                    emqx_broker:publish(
                        MsgResp#message{payload = term_to_binary(#{'$op' => <<"actor_init_ack">>})}
                    ),
                    case Mode of
                        invalid -> ok;
                        invalid_then_valid -> emqx_broker:publish(MsgResp)
                    end,
                    {stop, Msg};
                _ ->
                    %% Accept the handshake:
                    MsgResp = emqx_cluster_link_mqtt:mk_actor_init_ack(Actor, true, Msg),
                    emqx_broker:publish2(MsgResp),
                    {stop, Msg}
            end;
        {route_updates, _ActorInfo, _Ops} ->
            {stop, Msg};
        {heartbeat, _ActorInfo} ->
            {stop, Msg}
    end;
h_restart_connection_on_actor_init_timeout(_Msg, _HSt) ->
    ok.

%% Connect / subscribe errors during routerepl actor initialization are handled gracefully.
t_graceful_retry_on_actor_error('init', Config) ->
    ok = emqx_hooks:add(
        'message.publish',
        {?MODULE, h_graceful_retry_on_actor_error, []},
        ?HP_HIGHEST
    ),
    ok = emqx_listeners:stop_listener('tcp:default'),
    Config;
t_graceful_retry_on_actor_error('end', _Config) ->
    _ = emqx_listeners:start_listener('tcp:default'),
    ok = emqx_hooks:del(
        'message.publish',
        {?MODULE, h_graceful_retry_on_actor_error}
    ),
    snabbkaffe:stop().

t_graceful_retry_on_actor_error(_Config) ->
    Actor = ?FUNCTION_NAME,
    TargetCluster = <<"gracefulretry">>,
    ActorMF = fun
        (incarnation) -> erlang:system_time(millisecond);
        (marker) -> TargetCluster
    end,
    Link = mk_self_link(TargetCluster, [<<"#">>]),
    ?check_trace(
        #{timetrap => 15_000},
        begin
            %% Start route replication:
            %% Connection failure should be tolerated.
            {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
            ?block_until(#{
                ?snk_kind := "cluster_link_routerepl_connection_failed",
                actor := Actor
            }),
            %% Make sure that connection is forcefully disconnected on authz failures:
            ok = emqx_authz_test_lib:reset_authorizers(deny, disconnect, false, []),
            %% Start listener back:
            ok = emqx_listeners:start_listener('tcp:default'),
            %% Disconnect during SUBSCRIBE should be tolerated:
            ?block_until(#{
                ?snk_kind := "cluster_link_routerepl_connection_failed",
                actor := Actor,
                reason := {{shutdown, {disconnected, ?RC_NOT_AUTHORIZED, _}}, _}
            }),
            %% Restore lax authorization rules:
            %% Route replication should eventually be restored.
            ok = emqx_authz_test_lib:restore_authorizers(),
            ?block_until(#{
                ?snk_kind := "cluster_link_routerepl_bootstrap_complete",
                actor := Actor
            }),
            %% Stop the route replication:
            true = erlang:unlink(RouteRepl),
            ok = gen:stop(RouteRepl, shutdown, infinity)
        end,
        [
            {"No actor should have restarted", fun(Trace) ->
                ?assertMatch(
                    [_],
                    ?of_kind("cluster_link_routerepl_init", Trace)
                )
            end}
        ]
    ).

h_graceful_retry_on_actor_error(
    Msg = #message{
        topic = Topic = <<?ROUTE_TOPIC_PREFIX, Cluster/binary>>,
        payload = Payload
    }
) ->
    ?assertEqual(<<"rrtest">>, Cluster),
    RouteOp = emqx_cluster_link_mqtt:decode_route_op(Payload),
    ct:pal("~p: ~s <- ~p", [?FUNCTION_NAME, Topic, RouteOp]),
    case RouteOp of
        {actor_init, #{actor := Actor}, _Info} ->
            %% Accept the handshake:
            MsgResp = emqx_cluster_link_mqtt:mk_actor_init_ack(Actor, true, Msg),
            emqx_broker:publish2(MsgResp),
            {stop, Msg};
        {route_updates, _ActorInfo, _Ops} ->
            {stop, Msg};
        {heartbeat, _ActorInfo} ->
            {stop, Msg}
    end;
h_graceful_retry_on_actor_error(_Msg) ->
    ok.

%% Stopping route replication should not wait for a stuck MQTT CONNECT attempt.
t_unresponsive_endpoint('init', Config) ->
    HSt = mk_hookst(),
    ok = emqx_hooks:put(
        'client.connect',
        {?MODULE, h_stall_client_connect, [HSt]},
        ?HP_HIGHEST
    ),
    hookst_put(test_runner_pid, self(), HSt),
    [{hook_state, HSt} | Config];
t_unresponsive_endpoint('end', _Config) ->
    emqx_hooks:del('client.connect', {?MODULE, h_stall_client_connect}),
    snabbkaffe:stop().

t_unresponsive_endpoint(_Config) ->
    Actor = ?FUNCTION_NAME,
    TargetCluster = <<"blackhole">>,
    ActorMF = fun
        (incarnation) -> erlang:system_time(millisecond);
        (marker) -> TargetCluster
    end,
    Link = mk_self_link(TargetCluster, [<<"#">>]),
    {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
    ?assertMatch(
        {_, _ConnPid, #{clientid := <<"rrtest:blackhole:", _/bytes>>}},
        ?assertReceive({client_connect_stalled, _ConnPid, _ConnInfo})
    ),
    T0 = erlang:monotonic_time(millisecond),
    true = erlang:unlink(RouteRepl),
    ok = gen:stop(RouteRepl, shutdown, infinity),
    T1 = erlang:monotonic_time(millisecond),
    ?assertMatch(
        {_, Elapsed} when Elapsed < 1000,
        {stop_routerepl_took, T1 - T0}
    ).

h_stall_client_connect(ConnInfo, ConnProps, HSt) ->
    ConnPid = self(),
    TestRunner = hookst_get(test_runner_pid, HSt),
    TestRunner ! {client_connect_stalled, ConnPid, ConnInfo},
    timer:sleep(10_000),
    {ok, ConnProps}.

%% Network issues do not result in route replication inconsistencies.
t_consistency_under_unstable_connectivity('init', Config) ->
    HSt = mk_hookst(),
    ok = emqx_hooks:add(
        'message.publish',
        {?MODULE, h_consistency_under_unstable_connectivity, [HSt]},
        ?HP_HIGHEST
    ),
    [{hook_st, HSt} | Config];
t_consistency_under_unstable_connectivity('end', _Config) ->
    ok = emqx_hooks:del(
        'message.publish',
        {?MODULE, h_consistency_under_unstable_connectivity}
    ),
    snabbkaffe:stop().

t_consistency_under_unstable_connectivity(Config) ->
    Actor = ?FUNCTION_NAME,
    ActorIn = atom_to_binary(Actor),
    TargetCluster = <<"connunstable">>,
    ActorMF = fun
        (incarnation) -> erlang:system_time(millisecond);
        (marker) -> TargetCluster
    end,
    Link = mk_self_link(TargetCluster, [<<"#">>]),
    HSt = ?config(hook_st, Config),
    ?check_trace(
        #{timetrap => 20_000},
        begin
            %% Start route replication:
            {ok, RouteRepl} = emqx_cluster_link_routerepl:start_link(Actor, ActorMF, Link),
            ?block_until(#{?snk_kind := "cluster_link_routerepl_online", actor := Actor}),
            %% Start test workers filling up routing tables:
            ok = emqx_cluster_link_routerepl:push(TargetCluster, Actor, add, <<"#">>, <<"tc">>),
            ok = emqx_cluster_link_routerepl:push(TargetCluster, Actor, delete, <<"#">>, <<"tc">>),
            Workers = [
                spawn_link(fun() -> route_worker_init(TargetCluster, Actor, Scenario) end)
             || Scenario <- [
                    {fixed, <<"t0/#">>},
                    {seq, <<"t1/sub">>, 1, 3},
                    {seq, <<"t1/sub">>, 2, 5}
                ]
            ],
            %% Simulate several abrupt routerepl connection failures:
            lists:foreach(
                fun(Interval) ->
                    ok = timer:sleep(Interval),
                    [{_Actor, ConnPid}] = hookst_all(HSt),
                    erlang:exit(ConnPid, kill),
                    ?block_until(
                        #{?snk_kind := test_actor_init_ack, actor := ActorIn},
                        infinity,
                        0
                    )
                end,
                _Intervals = [1_000, 1, 2_000]
            ),
            %% Stop workers, receive their view of replication progress:
            lists:foreach(fun(Pid) -> Pid ! {stop, self()} end, Workers),
            WorkerStates = [
                WorkerSt
             || _Pid <- Workers,
                {_Done, WorkerSt} <- [?assertReceive({routing_worker_done, _})]
            ],
            %% Wait replication is idle:
            ok = timer:sleep(1_000),
            %% Stop the route replication:
            true = erlang:unlink(RouteRepl),
            ok = gen:stop(RouteRepl, shutdown, infinity),
            %% Feed reported state into the check stage:
            squash_worker_states(WorkerStates)
        end,
        [
            {"Replicated routing state is consistent", fun(WorkerSt, Trace) ->
                Updates = ?of_kind(test_actor_route_updates, Trace),
                ?assertEqual(
                    #{},
                    state_diff(WorkerSt, squash_route_updates(Updates))
                )
            end}
        ]
    ).

squash_worker_states(States) ->
    maps:map(
        fun(_, RouteIDs) -> mk_list(RouteIDs) end,
        lists:foldl(fun squash_worker_state/2, #{}, States)
    ).

squash_worker_state(WorkerSt, AccIn) ->
    maps:merge_with(
        fun(_Topic, RouteID, Acc) -> ordsets:add_element(RouteID, mk_list(Acc)) end,
        WorkerSt,
        AccIn
    ).

squash_route_updates(Updates) ->
    St = lists:foldl(fun apply_route_update/2, #{}, Updates),
    maps:filter(fun(_, RouteIDs) -> RouteIDs =/= [] end, St).

apply_route_update(#{ops := Ops}, Acc) ->
    lists:foldl(fun apply_route_op/2, Acc, Ops).

apply_route_op({Op, {Topic, RouteID}}, Acc) ->
    RouteIDs = maps:get(Topic, Acc, []),
    SetF = maps:get(Op, #{add => fun ordsets:add_element/2, delete => fun ordsets:del_element/2}),
    maps:put(Topic, SetF(RouteID, RouteIDs), Acc).

route_worker_init(Target, Actor, Scenario) ->
    route_worker_loop(
        Scenario,
        fun(Op, Topic, RouteID) ->
            emqx_cluster_link_routerepl:push(Target, Actor, Op, Topic, RouteID)
        end,
        1,
        #{}
    ).

route_worker_loop({fixed, Topic} = Scenario, PushF, N, St) ->
    case maps:get(Topic, St, none) of
        none ->
            Op = add,
            RouteID = term_to_binary({self(), N}),
            NSt = maps:put(Topic, RouteID, St);
        RouteID ->
            Op = delete,
            NSt = maps:remove(Topic, St)
    end,
    ok = PushF(Op, Topic, RouteID),
    routing_worker_next(Scenario, PushF, N, NSt);
route_worker_loop({seq, Prefix, AddEach, DeleteEach} = Scenario, PushF, N, St0) ->
    St1 = route_worker_seq_add(Prefix, AddEach, PushF, N, St0),
    St2 = route_worker_seq_del(Prefix, DeleteEach, PushF, N, St1),
    routing_worker_next(Scenario, PushF, N, St2).

route_worker_seq_add(Prefix, AddEach, PushF, N, St) when N rem AddEach =:= 0 ->
    Topic = emqx_topic:join([Prefix, integer_to_binary(N div AddEach)]),
    RouteID = term_to_binary({self(), N}),
    false = maps:is_key(Topic, St),
    ok = PushF(add, Topic, RouteID),
    maps:put(Topic, RouteID, St);
route_worker_seq_add(_Prefix, _AddEach, _PushF, _, St) ->
    St.

route_worker_seq_del(Prefix, DeleteEach, PushF, N, St) when N rem DeleteEach =:= 0 ->
    Topic = emqx_topic:join([Prefix, integer_to_binary(N div DeleteEach)]),
    case maps:find(Topic, St) of
        {ok, RouteID} ->
            ok = PushF(delete, Topic, RouteID),
            maps:remove(Topic, St);
        error ->
            St
    end;
route_worker_seq_del(_Prefix, _DeleteEach, _PushF, _, St) ->
    St.

routing_worker_next(Scenario, PushF, N, St) ->
    receive
        {stop, TCPid} ->
            TCPid ! {routing_worker_done, St}
    after _Interval = 10 ->
        route_worker_loop(Scenario, PushF, N + 1, St)
    end.

h_consistency_under_unstable_connectivity(
    Msg = #message{
        topic = <<?ROUTE_TOPIC_PREFIX, Cluster/binary>>,
        payload = Payload
    },
    HSt
) ->
    ?assertEqual(<<"rrtest">>, Cluster),
    RouteOp = emqx_cluster_link_mqtt:decode_route_op(Payload),
    case RouteOp of
        {actor_init, #{actor := Actor} = ActorInfo, _Info} ->
            ?tp(test_actor_init, ActorInfo),
            %% Accept the handshake:
            PidPrev = hookst_get(ActorInfo, HSt),
            MsgResp = emqx_cluster_link_mqtt:mk_actor_init_ack(Actor, not is_pid(PidPrev), Msg),
            emqx_broker:publish2(MsgResp),
            hookst_put(ActorInfo, self(), HSt),
            ?tp(test_actor_init_ack, ActorInfo),
            {stop, Msg};
        {route_updates, ActorInfo, Ops} ->
            ?tp(test_actor_route_updates, ActorInfo#{ops => Ops}),
            {stop, Msg};
        {heartbeat, ActorInfo} ->
            ?tp(test_actor_heartbeat, ActorInfo),
            {stop, Msg}
    end;
h_consistency_under_unstable_connectivity(_Msg, _HSt) ->
    ok.

%%

mk_self_link(TargetCluster, Topics) ->
    #{
        name => TargetCluster,
        server => "127.0.0.1",
        ssl => #{enable => false},
        topics => Topics
    }.

mk_self_tls_link(TargetCluster, BundleName) ->
    Bind = emqx_config:get([listeners, ssl, default, bind]),
    Port = emqx_common_test_helpers:listener_port(Bind),
    RawSsl = #{
        <<"enable">> => true,
        <<"verify">> => <<"verify_peer">>,
        <<"managed_certs">> => #{<<"bundle_name">> => BundleName}
    },
    mk_self_tls_link(TargetCluster, Port, RawSsl).

mk_self_tls_link(TargetCluster, Port, RawSsl) ->
    Schema = #{roots => [{ssl, hoconsc:ref(emqx_schema, "ssl_client_opts")}]},
    #{ssl := Ssl} = hocon_tconf:check_plain(
        Schema, #{<<"ssl">> => RawSsl}, #{atom_key => true}
    ),
    #{
        name => TargetCluster,
        server => "127.0.0.1:" ++ integer_to_list(Port),
        ssl => Ssl,
        topics => [<<"#">>]
    }.

mk_actor_mf(Marker) ->
    fun
        (incarnation) -> erlang:system_time(millisecond);
        (marker) -> Marker
    end.

read_file(Path) ->
    {ok, Bin} = file:read_file(emqx_schema:naive_env_interpolation(Path)),
    Bin.

mk_hookst() ->
    ets:new(?MODULE, [set, public]).

hookst_get(K, HSt) ->
    ets:lookup_element(HSt, K, 2, undefined).

hookst_put(K, V, HSt) ->
    ets:insert(HSt, {K, V}).

hookst_all(HSt) ->
    ets:tab2list(HSt).

mk_list(X) when is_list(X) -> X;
mk_list(X) -> [X].

state_diff(St1, St2) ->
    maps:filter(
        fun(_, DS) -> DS =/= [] end,
        maps:merge_with(
            fun(_, S1, S2) ->
                [DS || DS = {_, [_ | _]} <- [{'+', S1 -- S2}, {'-', S2 -- S1}]]
            end,
            St1,
            St2
        )
    ).
