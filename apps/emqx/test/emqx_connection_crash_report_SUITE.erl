%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_connection_crash_report_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-define(TOPIC, <<"t/crash_report">>).
-define(WILL_PAYLOAD, <<"will-payload-5a1f6b0c">>).
-define(PAYLOAD_1, <<"first-payload-93c2d7e4">>).
-define(PAYLOAD_2, <<"second-payload-1b8e4f60">>).
-define(PAYLOADS, [?WILL_PAYLOAD, ?PAYLOAD_1, ?PAYLOAD_2]).

%% One group per connection module:
%% `tcp` is `emqx_connection`, `socket` is `emqx_socket_connection`
%% and `ws` is `emqx_ws_connection`.
all() ->
    [{group, tcp}, {group, socket}, {group, ws}].

groups() ->
    TCs = [t_crash_report_keeps_no_payload],
    [{tcp, [], TCs}, {socket, [], TCs}, {ws, [], TCs}].

%% `emqx_machine` adds this filter when a node boots.
init_per_suite(Config) ->
    Filter = {fun emqx_utils_scrub:crash_report_filter/2, []},
    ok = logger:add_primary_filter(?MODULE, Filter),
    Config.

end_per_suite(_Config) ->
    ok = logger:remove_primary_filter(?MODULE).

init_per_group(Group, Config) ->
    Apps = emqx_cth_suite:start(
        [{emqx, listener_conf(Group)}],
        #{work_dir => emqx_cth_suite:work_dir(Group, Config)}
    ),
    [{apps, Apps}, {transport, Group} | Config].

end_per_group(_Group, Config) ->
    emqx_cth_suite:stop(?config(apps, Config)).

listener_conf(tcp) -> "listeners.tcp.default.tcp_backend = gen_tcp";
listener_conf(socket) -> "listeners.tcp.default.tcp_backend = socket";
listener_conf(ws) -> "".

init_per_testcase(_TestCase, Config) ->
    ok = meck:new(emqx_channel, [passthrough, no_history, no_link]),
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok = meck:unload(emqx_channel).

-doc """
A connection process that fails while it handles a delivery ends with an
exception. It writes a crash report, and the process that started it writes a
report about the exit too.

The exception reason and the stacktrace arguments hold the delivered message
and the channel, which holds the will message. One more delivery waits in the
mailbox at the time of the failure, and the process dictionary holds payloads
too. No log event holds one of the three payloads. The crash report still
shows the shape of the reason and of the pending messages.
""".
t_crash_report_keeps_no_payload(Config) ->
    TestPid = self(),
    Ref = make_ref(),
    ok = meck:expect(emqx_channel, handle_deliver, fun(Delivers, Channel) ->
        _ = erlang:put({?MODULE, ?PAYLOAD_1}, ?WILL_PAYLOAD),
        TestPid ! {Ref, delivering, self()},
        receive
            {Ref, crash} ->
                erlang:error({test_crash, Delivers, Channel}, [Delivers, Channel])
        end
    end),
    Client = connect(Config, [{will_topic, <<"t/will">>}, {will_payload, ?WILL_PAYLOAD}]),
    {ok, _, [0]} = emqtt:subscribe(Client, ?TOPIC, 0),
    {ConnPid, Events} = capture_log_events(fun() ->
        _ = emqx:publish(emqx_message:make(?TOPIC, ?PAYLOAD_1)),
        Pid =
            receive
                {Ref, delivering, Pid0} -> Pid0
            after 5000 -> ct:fail(no_delivery)
            end,
        MRef = monitor(process, Pid),
        _ = emqx:publish(emqx_message:make(?TOPIC, ?PAYLOAD_2)),
        ok = wait_for_pending_delivery(Pid, 50),
        Pid ! {Ref, crash},
        receive
            {'DOWN', MRef, process, Pid, _} -> Pid
        after 5000 -> ct:fail(connection_did_not_stop)
        end
    end),
    %% The crash report of the connection process is there,
    %% and it shows the shape of the reason.
    CrashEvents = [
        Event
     || #{msg := {report, #{label := {proc_lib, crash}, report := [Info | _]}}} = Event <- Events,
        proplists:get_value(pid, Info) =:= ConnPid
    ],
    ?assertMatch([_], CrashEvents),
    [#{msg := {report, #{report := [CrashReport | _]} = Report}, meta := Meta}] = CrashEvents,
    ?assertMatch(
        {error, {test_crash, [_ | _], _}, [_ | _]},
        proplists:get_value(error_info, CrashReport)
    ),
    Messages = proplists:get_value(messages, CrashReport),
    ?assertMatch([{deliver, <<"...(14 bytes)">>, _}], [M || {deliver, _, _} = M <- Messages]),
    ?assert(proplists:get_value(message_queue_len, CrashReport) >= 1),
    %% The report callback of `proc_lib` accepts the changed report.
    #{report_cb := ReportCb} = Meta,
    Printed = unicode:characters_to_binary(
        ReportCb(Report, #{depth => unlimited, chars_limit => unlimited, single_line => true})
    ),
    ct:pal("crash report:~n~ts", [Printed]),
    ?assertMatch({match, _}, re:run(Printed, <<"messages: \\[.*\\{deliver,">>), Printed),
    ?assertEqual(nomatch, binary:match(Printed, ?PAYLOADS), Printed),
    %% The process that started the connection reports the exit as well.
    ?assert(length([E || E <- Events, mentions(E, ConnPid)]) >= 2, Events),
    lists:foreach(fun assert_no_payload/1, Events).

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

connect(Config, Opts) ->
    Transport = ?config(transport, Config),
    {ok, Client} = emqtt:start_link(
        [{clientid, atom_to_binary(Transport)}, {proto_ver, v5}, {port, port(Transport)} | Opts]
    ),
    %% The client exits when the connection fails.
    true = unlink(Client),
    {ok, _} =
        case Transport of
            ws -> emqtt:ws_connect(Client);
            _ -> emqtt:connect(Client)
        end,
    Client.

port(ws) -> 8083;
port(_) -> 1883.

wait_for_pending_delivery(_Pid, 0) ->
    ct:fail(no_pending_delivery);
wait_for_pending_delivery(Pid, Retries) ->
    {messages, Messages} = process_info(Pid, messages),
    case [M || {deliver, _, _} = M <- Messages] of
        [_ | _] ->
            ok;
        [] ->
            ok = timer:sleep(100),
            wait_for_pending_delivery(Pid, Retries - 1)
    end.

%% Collect every log event at the `info` level and above, in any form: a
%% report, a format string or a string.
capture_log_events(Fun) ->
    ok = logger:add_handler(?MODULE, ?MODULE, #{
        level => info,
        config => #{test_pid => self()},
        filter_default => log,
        filters => []
    }),
    PrevLevel = emqx_logger:get_primary_log_level(),
    ok = emqx_logger:set_primary_log_level(info),
    try
        Result = Fun(),
        {Result, collect_log_events([])}
    after
        ok = emqx_logger:set_primary_log_level(PrevLevel),
        ok = logger:remove_handler(?MODULE)
    end.

%% logger handler callback
log(Event, #{config := #{test_pid := Pid}}) ->
    Pid ! {log_event, Event},
    ok.

collect_log_events(Acc) ->
    receive
        {log_event, Event} -> collect_log_events([Event | Acc])
    after 1000 -> lists:reverse(Acc)
    end.

mentions(Event, Pid) ->
    binary:match(print(Event), print(Pid)) =/= nomatch.

assert_no_payload(Event) ->
    Printed = print(Event),
    ?assertEqual(nomatch, binary:match(Printed, ?PAYLOADS), Printed).

print(Term) ->
    unicode:characters_to_binary(io_lib:format("~0p", [Term])).
