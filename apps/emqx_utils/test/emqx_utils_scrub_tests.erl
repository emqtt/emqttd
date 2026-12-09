%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_utils_scrub_tests).

-include_lib("eunit/include/eunit.hrl").

-define(SECRET, <<"s3cr3t-payload">>).

scalars_test() ->
    Pid = self(),
    Ref = make_ref(),
    Fun = fun() -> ok end,
    ?assertEqual(
        {ok, 1, 1.5, Pid, Ref, Fun},
        emqx_utils_scrub:term({ok, 1, 1.5, Pid, Ref, Fun})
    ).

binary_test() ->
    ?assertEqual(<<"...(14 bytes)">>, emqx_utils_scrub:term(?SECRET)),
    ?assertEqual(<<"...(0 bytes)">>, emqx_utils_scrub:term(<<>>)),
    ?assertEqual(<<"...(1 bytes)">>, emqx_utils_scrub:term(<<1:3>>)).

string_test() ->
    ?assertEqual("...(6 chars)", emqx_utils_scrub:term("secret")),
    ?assertEqual([], emqx_utils_scrub:term([])),
    %% Not a printable string: a list of numbers stays.
    ?assertEqual([1, 2, 3], emqx_utils_scrub:term([1, 2, 3])).

nested_test() ->
    Term = {state, #{clientid => ?SECRET, ?SECRET => [{message, ?SECRET}]}},
    ?assertEqual(
        {state, #{
            clientid => <<"...(14 bytes)">>,
            <<"...(14 bytes)">> => [{message, <<"...(14 bytes)">>}]
        }},
        emqx_utils_scrub:term(Term)
    ),
    assert_no_secret(emqx_utils_scrub:term(Term)).

depth_test() ->
    ?assertEqual(
        {1, {2, {3, {4, '...'}}}},
        emqx_utils_scrub:term({1, {2, {3, {4, {5, ?SECRET}}}}})
    ),
    ?assertEqual(
        [[[[a, '...']]]],
        emqx_utils_scrub:term([[[[a, [?SECRET]]]]])
    ),
    ?assertEqual(
        #{a => #{b => #{c => #{d => '...'}}}},
        emqx_utils_scrub:term(#{a => #{b => #{c => #{d => #{e => ?SECRET}}}}})
    ).

width_test() ->
    Seq = lists:seq(2000001, 2000020),
    Kept = lists:seq(2000001, 2000016),
    %% The last element tells how many elements are left out.
    ?assertEqual(Kept ++ ["...4"], emqx_utils_scrub:term(Seq)),
    ?assertEqual(
        list_to_tuple(Kept ++ ["...4"]),
        emqx_utils_scrub:term(list_to_tuple(Seq))
    ),
    ?assertEqual(Kept, emqx_utils_scrub:term(Kept)),
    ?assertEqual(
        (maps:from_keys(Kept, true))#{'...' => '...'},
        emqx_utils_scrub:term(maps:from_keys(Seq, true))
    ).

improper_list_test() ->
    ?assertEqual([a | <<"...(14 bytes)">>], emqx_utils_scrub:term([a | ?SECRET])),
    %% The improper tail counts as one element.
    Kept = lists:seq(2000001, 2000016),
    ?assertEqual(Kept ++ ["...1"], emqx_utils_scrub:term(Kept ++ ?SECRET)),
    ?assertEqual(Kept ++ ["...3"], emqx_utils_scrub:term(Kept ++ [a, b | ?SECRET])).

stacktrace_test() ->
    Stacktrace = [
        {mod_a, fun_a, [#{payload => ?SECRET}, 1], [
            {file, "mod_a.erl"}, {line, 10}, {error_info, #{cause => ?SECRET}}
        ]},
        %% The runtime puts arguments only in the top frame,
        %% but `erlang:raise/3` accepts them in any frame.
        {mod_b, fun_b, [?SECRET, 2], [{file, "mod_b.erl"}, {line, 20}]},
        {mod_c, fun_c, 0, []}
    ],
    Scrubbed = emqx_utils_scrub:stacktrace(Stacktrace),
    ?assertEqual(
        [
            {mod_a, fun_a, [#{payload => <<"...(14 bytes)">>}, 1], [
                {file, "mod_a.erl"}, {line, 10}
            ]},
            {mod_b, fun_b, [<<"...(14 bytes)">>, 2], [{file, "mod_b.erl"}, {line, 20}]},
            {mod_c, fun_c, 0, []}
        ],
        Scrubbed
    ),
    assert_no_secret(Scrubbed).

not_a_stacktrace_test() ->
    ?assertEqual(<<"...(14 bytes)">>, emqx_utils_scrub:stacktrace(?SECRET)),
    ?assertEqual([{a, <<"...(14 bytes)">>}], emqx_utils_scrub:stacktrace([{a, ?SECRET}])).

real_exception_test() ->
    try
        lists:nth(1, {not_a_list, ?SECRET})
    catch
        error:Reason:Stacktrace ->
            Scrubbed = {
                emqx_utils_scrub:term(Reason), emqx_utils_scrub:stacktrace(Stacktrace)
            },
            ?assertMatch(
                {function_clause, [{lists, nth, [1, {not_a_list, <<"...(14 bytes)">>}], _} | _]},
                Scrubbed
            ),
            assert_no_secret(Scrubbed)
    end.

crash_report_filter_test() ->
    Ref = make_ref(),
    Filtered = emqx_utils_scrub:crash_report_filter(
        crash_event([
            {pid, self()},
            {error_info, {error, {badmatch, ?SECRET}, []}},
            {message_queue_len, 5},
            {messages, [
                {deliver, <<"t">>, {message, #{payload => ?SECRET}}},
                {timeout, Ref, keepalive},
                stop,
                {<<"not an atom">>, ?SECRET},
                ?SECRET
            ]},
            {links, []},
            {dictionary, [{{cache, ?SECRET}, allow}, {will, #{payload => ?SECRET}}, {count, 3}]},
            {trap_exit, false}
        ]),
        []
    ),
    ?assertEqual(
        crash_event([
            {pid, self()},
            %% The exception is not the business of the filter.
            {error_info, {error, {badmatch, ?SECRET}, []}},
            {message_queue_len, 5},
            {messages, [
                {deliver, <<"...(1 bytes)">>, {message, #{payload => <<"...(14 bytes)">>}}},
                {timeout, Ref, keepalive},
                stop,
                {<<"...(11 bytes)">>, <<"...(14 bytes)">>},
                <<"...(14 bytes)">>
            ]},
            {links, []},
            {dictionary, [
                {{cache, <<"...(14 bytes)">>}, allow},
                {will, #{payload => <<"...(14 bytes)">>}},
                {count, 3}
            ]},
            {trap_exit, false}
        ]),
        Filtered
    ),
    %% The report callback of `proc_lib` accepts the changed report.
    #{msg := {report, Report}} = Filtered,
    Print = fun(Config) -> unicode:characters_to_binary(proc_lib:report_cb(Report, Config)) end,
    Unlimited = #{depth => unlimited, chars_limit => unlimited},
    lists:foreach(
        fun(Config) ->
            Printed = Print(Config),
            ?assertNotEqual(nomatch, binary:match(Printed, <<"messages: [{deliver,">>), Printed),
            ?assertNotEqual(nomatch, binary:match(Printed, <<"message_queue_len: 5">>), Printed)
        end,
        [Unlimited#{single_line => true}, Unlimited#{single_line => false}]
    ),
    ?assertMatch(<<_/binary>>, Print(#{depth => 10, chars_limit => 200, single_line => true})).

%% A long mailbox and a long dictionary keep 16 elements each,
%% and the number of the elements after them.
crash_report_filter_long_list_test() ->
    Messages = [{deliver, <<"t">>, {N, ?SECRET}} || N <- lists:seq(1, 1000)],
    Dictionary = [{{key, N}, ?SECRET} || N <- lists:seq(1, 20)],
    #{msg := {report, #{report := [Crasher, _]}}} =
        emqx_utils_scrub:crash_report_filter(
            crash_event([
                {message_queue_len, 1000}, {messages, Messages}, {dictionary, Dictionary}
            ]),
            []
        ),
    ?assertEqual(
        [{deliver, <<"...(1 bytes)">>, {N, <<"...(14 bytes)">>}} || N <- lists:seq(1, 16)] ++
            ["...984"],
        proplists:get_value(messages, Crasher)
    ),
    ?assertEqual(
        [{{key, N}, <<"...(14 bytes)">>} || N <- lists:seq(1, 16)] ++ ["...4"],
        proplists:get_value(dictionary, Crasher)
    ),
    ?assertEqual(1000, proplists:get_value(message_queue_len, Crasher)),
    assert_no_secret(Crasher).

crash_report_filter_other_event_test() ->
    Filter = fun(Msg) ->
        emqx_utils_scrub:crash_report_filter(#{level => error, msg => Msg, meta => #{}}, [])
    end,
    ?assertEqual(ignore, Filter({report, #{msg => hello, payload => ?SECRET}})),
    ?assertEqual(ignore, Filter({report, [{reason, ?SECRET}]})),
    ?assertEqual(ignore, Filter({"~p", [?SECRET]})),
    ?assertEqual(ignore, Filter({string, "hello"})).

%% `logger` removes a filter that fails.
crash_report_filter_odd_report_test() ->
    Event = fun(Report) ->
        #{
            level => error,
            msg => {report, #{label => {proc_lib, crash}, report => Report}},
            meta => #{}
        }
    end,
    Filter = fun(Report) -> emqx_utils_scrub:crash_report_filter(Event(Report), []) end,
    ?assertEqual(ignore, Filter(not_a_list)),
    ?assertEqual(ignore, Filter([])),
    ?assertEqual(Event([not_a_list]), Filter([not_a_list])),
    ?assertEqual(
        Event([[{messages, not_a_list}, {dictionary, 1} | tail]]),
        Filter([[{messages, not_a_list}, {dictionary, 1} | tail]])
    ),
    ?assertEqual(
        Event([[{messages, [a, <<"...(1 bytes)">> | c]}]]),
        Filter([[{messages, [a, <<"b">> | c]}]])
    ).

crash_event(Crasher) ->
    Report = #{label => {proc_lib, crash}, report => [Crasher, [{neighbour, [{pid, self()}]}]]},
    #{level => error, msg => {report, Report}, meta => #{pid => self()}}.

assert_no_secret(Term) ->
    Printed = iolist_to_binary(io_lib:format("~0p", [Term])),
    ?assertEqual(nomatch, binary:match(Printed, ?SECRET)).
