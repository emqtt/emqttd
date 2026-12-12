%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_rpc_SUITE).

-moduledoc """
`emqx_rpc` in each `node.rpc_transport` mode, between the nodes of a cluster,
and the rolling switch of a running cluster from gen_rpc to Erlang distribution.
""".

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("snabbkaffe/include/test_macros.hrl").

-define(BAD_NODE, 'emqx_rpc_SUITE_nonexistent@127.0.0.1').
-define(N_CASTS, 2000).
-define(N_KEYS, 8).

all() ->
    [{group, gen_rpc}, {group, dist}, {group, dist_only}, t_rolling_switch].

groups() ->
    Cases = transport_cases(),
    [{gen_rpc, [], Cases}, {dist, [], Cases}, {dist_only, [], Cases}].

transport_cases() ->
    [
        t_call,
        t_call_timeout,
        t_call_down_node,
        t_multicall,
        t_cast,
        t_cast_ordered,
        t_forward_async,
        t_forward_sync,
        t_gen_rpc_clients,
        t_gen_rpc_listener
    ].

suite() ->
    [{timetrap, {minutes, 5}}].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_group(Transport, Config) ->
    Specs = node_specs(Config, Transport, [Transport, Transport]),
    Nodes = emqx_cth_cluster:start(Specs),
    [{transport, Transport}, {nodes, Nodes}, {specs, Specs} | Config].

end_per_group(_Group, Config) ->
    ok = emqx_cth_cluster:stop(?config(nodes, Config)).

init_per_testcase(_Case, Config) ->
    Config.

end_per_testcase(_Case, Config) ->
    case ?config(nodes, Config) of
        [N1 | _] -> erpc:call(N1, emqx_config, put, [[rpc, mode], async]);
        _ -> ok
    end,
    ok.

%%--------------------------------------------------------------------
%% Cases in each transport group
%%--------------------------------------------------------------------

-doc """
`call/4,5,6` returns the value, a thrown value, or `{badrpc, {'EXIT', _}}` for
an error or an exit, in each transport.
""".
t_call(Config) ->
    [N1, N2] = ?config(nodes, Config),
    ?assertEqual(N2, rpc(N1, call, [N2, erlang, node, []])),
    ?assertEqual(N2, rpc(N1, call, [key, N2, erlang, node, []])),
    ?assertEqual(N2, rpc(N1, call, [key, N2, erlang, node, [], 1000])),
    ?assertEqual(foo, rpc(N1, call, [N2, erlang, throw, [foo]])),
    ?assertMatch({badrpc, {'EXIT', {foo, [_ | _]}}}, rpc(N1, call, [N2, erlang, error, [foo]])),
    ?assertEqual({badrpc, {'EXIT', foo}}, rpc(N1, call, [N2, erlang, exit, [foo]])).

-doc "`call/6` returns `{badrpc, timeout}` when the reply does not come in time.".
t_call_timeout(Config) ->
    [N1, N2] = ?config(nodes, Config),
    ?assertEqual({badrpc, timeout}, rpc(N1, call, [key, N2, timer, sleep, [1000], 100])).

-doc "`call/4,5` returns `{badrpc, _}` for a node that does not exist.".
t_call_down_node(Config) ->
    [N1, _] = ?config(nodes, Config),
    ?assertMatch({badrpc, _}, rpc(N1, call, [?BAD_NODE, erlang, node, []])),
    ?assertMatch({badrpc, _}, rpc(N1, call, [key, ?BAD_NODE, erlang, node, []])).

-doc "`multicall/4,5` returns the good results and the bad nodes, in node order.".
t_multicall(Config) ->
    [N1, N2] = ?config(nodes, Config),
    Nodes = [N1, N2, ?BAD_NODE],
    {Good4, Bad4} = rpc(N1, multicall, [Nodes, erlang, node, []]),
    ?assertEqual({[N1, N2], [?BAD_NODE]}, {Good4, bad_node_names(Bad4)}),
    {Good5, Bad5} = rpc(N1, multicall, [key, Nodes, erlang, node, []]),
    ?assertEqual({[N1, N2], [?BAD_NODE]}, {Good5, bad_node_names(Bad5)}),
    {Thrown, BadThrow} = rpc(N1, multicall, [[N1, N2], erlang, throw, [foo]]),
    ?assertEqual({[foo, foo], []}, {Thrown, BadThrow}),
    {Errors, BadError} = rpc(N1, multicall, [[N1, N2], erlang, error, [foo]]),
    ?assertEqual({[], [N1, N2]}, {Errors, bad_node_names(BadError)}).

-doc "`cast/4` applies the function on the remote node.".
t_cast(Config) ->
    [N1, N2] = ?config(nodes, Config),
    Ref = make_ref(),
    ?assertEqual(true, rpc(N1, cast, [N2, erlang, send, [self(), {Ref, node}]])),
    ?assertReceive({Ref, node}).

-doc """
`cast/5` keeps the order of the casts that one process sends with the same key,
in both directions.
""".
t_cast_ordered(Config) ->
    [N1, N2] = ?config(nodes, Config),
    ok = check_cast_order(N1, N2),
    ok = check_cast_order(N2, N1).

-doc "A message published on one node reaches a subscriber on the other node.".
t_forward_async(Config) ->
    [N1, N2] = ?config(nodes, Config),
    ok = check_forward(N1, N2),
    ok = check_forward(N2, N1).

-doc "As `t_forward_async`, with `rpc.mode = sync` on the publishing node.".
t_forward_sync(Config) ->
    [N1, N2] = ?config(nodes, Config),
    ok = erpc:call(N1, emqx_config, put, [[rpc, mode], sync]),
    ok = check_forward(N1, N2).

-doc """
With `dist` or `dist_only`, the RPCs do not start a gen_rpc client. With
`gen_rpc`, they do.
""".
t_gen_rpc_clients(Config) ->
    [N1, N2] = ?config(nodes, Config),
    N2 = rpc(N1, call, [N2, erlang, node, []]),
    _ = rpc(N1, multicall, [[N2], erlang, node, []]),
    true = rpc(N1, cast, [key, N2, erlang, node, []]),
    ok = check_forward(N1, N2),
    Clients = erpc:call(N1, supervisor, which_children, [gen_rpc_client_sup]),
    case ?config(transport, Config) of
        gen_rpc -> ?assertNotEqual([], Clients);
        _ -> ?assertEqual([], Clients)
    end.

-doc "gen_rpc listens unless the transport is `dist_only`.".
t_gen_rpc_listener(Config) ->
    [N1, N2] = ?config(nodes, Config),
    Expected = ?config(transport, Config) =/= dist_only,
    ?assertEqual(Expected, is_gen_rpc_listening(N1)),
    ?assertEqual(Expected, is_gen_rpc_listening(N2)).

%%--------------------------------------------------------------------
%% Rolling switch
%%--------------------------------------------------------------------

-doc """
A running cluster changes from `gen_rpc` to `dist_only` without a stop of the
cluster: restart each node with `dist`, then restart each node with
`dist_only`. Messages flow in both directions after each restart.
""".
t_rolling_switch(Config) ->
    Steps = [
        [gen_rpc, gen_rpc],
        [dist, gen_rpc],
        [dist, dist],
        [dist_only, dist],
        [dist_only, dist_only]
    ],
    [First | Rest] = Steps,
    Nodes = emqx_cth_cluster:start(node_specs(Config, rolling, First)),
    try
        ok = check_both_ways(Nodes),
        lists:foldl(
            fun(Step, Prev) ->
                ct:pal("rolling switch: ~p -> ~p", [Prev, Step]),
                Specs = node_specs(Config, rolling, Step),
                [
                    emqx_cth_cluster:restart(Spec)
                 || {Spec, T, T0} <- lists:zip3(Specs, Step, Prev), T =/= T0
                ],
                ok = check_both_ways(Nodes),
                Step
            end,
            First,
            Rest
        ),
        [N1, N2] = Nodes,
        ?assertNot(is_gen_rpc_listening(N1)),
        ?assertNot(is_gen_rpc_listening(N2))
    after
        emqx_cth_cluster:stop(Nodes)
    end.

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

node_specs(Config, Group, Transports) ->
    Names = [
        list_to_atom(lists:concat([emqx_rpc_SUITE_, Group, I]))
     || I <- lists:seq(1, length(Transports))
    ],
    emqx_cth_cluster:mk_nodespecs(
        [{Name, #{apps => apps(T)}} || {Name, T} <- lists:zip(Names, Transports)],
        #{work_dir => emqx_cth_suite:work_dir(Group, Config)}
    ).

%% In a release, the config translation turns gen_rpc's server port off for
%% `dist_only'. In a test cluster gen_rpc starts before emqx_conf, so the test
%% sets the same env directly.
apps(Transport) ->
    GenRpcEnv =
        case Transport of
            dist_only -> [{tcp_server_port, false}, {ssl_server_port, false}];
            _ -> []
        end,
    [
        {gen_rpc, #{override_env => GenRpcEnv}},
        {emqx_conf, #{config => #{node => #{rpc_transport => Transport}}}},
        emqx
    ].

rpc(Node, Fun, Args) ->
    erpc:call(Node, emqx_rpc, Fun, Args).

bad_node_names(BadNodes) ->
    [
        case B of
            {Node, _ClientIndex} -> Node;
            Node -> Node
        end
     || B <- BadNodes
    ].

is_gen_rpc_listening(Node) ->
    Port = erpc:call(Node, application, get_env, [gen_rpc, tcp_server_port, false]),
    is_pid(erpc:call(Node, erlang, whereis, [gen_rpc_server_tcp])) andalso
        is_integer(Port) andalso
        is_port_open(Port).

is_port_open(Port) ->
    case gen_tcp:connect({127, 0, 0, 1}, Port, [], 1000) of
        {ok, Sock} ->
            gen_tcp:close(Sock),
            true;
        {error, _} ->
            false
    end.

%% `From' sends `?N_CASTS' casts to `To', on `?N_KEYS' keys in turn. Each cast
%% sends its sequence number back to this process. Check the order per key.
check_cast_order(From, To) ->
    Self = self(),
    Ref = make_ref(),
    ok = erpc:call(From, ?MODULE, send_casts, [To, Self, Ref]),
    Received = receive_casts(Ref, ?N_CASTS, #{}),
    lists:foreach(
        fun(Key) ->
            Expected = [I || I <- lists:seq(1, ?N_CASTS), I rem ?N_KEYS =:= Key],
            ?assertEqual(Expected, lists:reverse(maps:get(Key, Received, [])), #{key => Key})
        end,
        lists:seq(0, ?N_KEYS - 1)
    ).

send_casts(To, Pid, Ref) ->
    lists:foreach(
        fun(I) ->
            Key = I rem ?N_KEYS,
            true = emqx_rpc:cast({key, Key}, To, erlang, send, [Pid, {Ref, Key, I}])
        end,
        lists:seq(1, ?N_CASTS)
    ).

receive_casts(_Ref, 0, Acc) ->
    Acc;
receive_casts(Ref, N, Acc) ->
    receive
        {Ref, Key, I} ->
            receive_casts(Ref, N - 1, maps:update_with(Key, fun(L) -> [I | L] end, [I], Acc))
    after 10_000 ->
        ct:fail(#{msg => missing_casts, remaining => N, received => Acc})
    end.

check_both_ways([N1, N2]) ->
    ok = check_forward(N1, N2),
    ok = check_forward(N2, N1),
    ok = check_cast_order(N1, N2),
    ok = check_cast_order(N2, N1).

%% Subscribe on `SubNode', publish on `PubNode', and check that the message
%% arrives.
check_forward(PubNode, SubNode) ->
    Topic = iolist_to_binary(io_lib:format("t/~s/~b", [PubNode, rand:uniform(1 bsl 30)])),
    {ok, Sub} = emqtt:start_link([{port, emqx_cth_cluster:get_tcp_mqtt_port(SubNode)}]),
    {ok, _} = emqtt:connect(Sub),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, 1),
    {ok, Pub} = emqtt:start_link([{port, emqx_cth_cluster:get_tcp_mqtt_port(PubNode)}]),
    {ok, _} = emqtt:connect(Pub),
    try
        %% The route reaches the publishing node asynchronously.
        ?retry(
            100,
            50,
            ?assertMatch([_ | _], erpc:call(PubNode, emqx_router, match_routes, [Topic]))
        ),
        {ok, _} = emqtt:publish(Pub, Topic, <<"hello">>, 1),
        ?assertReceive({publish, #{topic := Topic, payload := <<"hello">>}}, 5000),
        ok
    after
        ok = emqtt:stop(Pub),
        ok = emqtt:stop(Sub)
    end.
