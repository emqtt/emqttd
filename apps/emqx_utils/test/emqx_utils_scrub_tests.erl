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
    ?assertEqual(Kept ++ ['...'], emqx_utils_scrub:term(Seq)),
    ?assertEqual(
        list_to_tuple(Kept ++ ['...']),
        emqx_utils_scrub:term(list_to_tuple(Seq))
    ),
    ?assertEqual(
        (maps:from_keys(Kept, true))#{'...' => '...'},
        emqx_utils_scrub:term(maps:from_keys(Seq, true))
    ).

improper_list_test() ->
    ?assertEqual([a | <<"...(14 bytes)">>], emqx_utils_scrub:term([a | ?SECRET])).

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

mailbox_test() ->
    self() ! {deliver, <<"t">>, ?SECRET},
    self() ! {timeout, make_ref(), keepalive},
    self() ! {deliver, <<"t">>, ?SECRET},
    self() ! stop,
    self() ! {<<"not an atom">>, ?SECRET},
    self() ! {},
    self() ! ?SECRET,
    ?assertEqual(ok, emqx_utils_scrub:mailbox()),
    ?assertEqual(
        {messages, [{dropped_messages, #{deliver => 2, timeout => 1, stop => 1, other => 3}}]},
        process_info(self(), messages)
    ),
    receive
        {dropped_messages, _} -> ok
    end.

empty_mailbox_test() ->
    ?assertEqual(ok, emqx_utils_scrub:mailbox()),
    ?assertEqual({messages, []}, process_info(self(), messages)).

assert_no_secret(Term) ->
    Printed = iolist_to_binary(io_lib:format("~0p", [Term])),
    ?assertEqual(nomatch, binary:match(Printed, ?SECRET)).
