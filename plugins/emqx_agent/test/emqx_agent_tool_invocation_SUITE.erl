%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_agent_tool_invocation_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/emqx.hrl").

-define(TOOL_TYPE, <<"message__publish">>).
-define(TOOL_ID, <<"test-invoke-1">>).
-define(MOCK_TOOL_TYPE, <<"agent__query_tools">>).
-define(MOCK_TOOL_ID, <<"test-crashing-tool">>).

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start([emqx, emqx_conf, emqx_resource, emqx_agent], #{
        work_dir => emqx_cth_suite:work_dir(Config)
    }),
    [{apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(?config(apps, Config)).

init_per_testcase(_TestCase, Config) ->
    ok = emqx_agent_plugin_config_fixture:setup(#{<<"enable_builder_tools">> => true}),
    ok = emqx_agent_config:create_tool(#{
        <<"type">> => ?TOOL_TYPE,
        <<"id">> => ?TOOL_ID,
        <<"desc">> => <<"Test tool for invocation worker">>,
        <<"topic_prefix">> => <<"test/">>
    }),
    Config.

end_per_testcase(_TestCase, _Config) ->
    _ = emqx_agent_config:delete_tool(?MOCK_TOOL_TYPE, ?MOCK_TOOL_ID),
    ok = emqx_agent_plugin_config_fixture:teardown().

%% A basic invoke replies with status=ok and echoes the args.
t_successful_invoke(_Config) ->
    ReqId = <<"req-success-1">>,
    ReplyTopic = reply_topic(ReqId),
    ok = emqx:subscribe(ReplyTopic),

    direct_invoke(#{<<"topic">> => <<"hello">>}, ReqId, 5_000),

    Reply = decode_reply(await_deliver(ReplyTopic)),
    Response = emqx_agent_tool_helpers:cap_response(Reply),
    ?assertMatch(#{<<"status">> := <<"ok">>}, Response),
    ?assertMatch(#{<<"result">> := #{<<"topic">> := <<"hello">>}}, Response),
    ?assertMatch(#{<<"req_id">> := ReqId}, Reply),

    ok = emqx:unsubscribe(ReplyTopic).

%% When the tool exceeds timeout_ms the worker kills it and replies with error/timeout.
t_timeout(_Config) ->
    ReqId = <<"req-timeout-1">>,
    ReplyTopic = reply_topic(ReqId),
    ok = emqx:subscribe(ReplyTopic),

    direct_invoke(
        #{<<"action">> => <<"sleep">>, <<"duration">> => 5_000},
        ReqId,
        100
    ),

    Reply = decode_reply(await_deliver(ReplyTopic)),
    Response = emqx_agent_tool_helpers:cap_response(Reply),
    ?assertMatch(#{<<"status">> := <<"error">>}, Response),
    ?assertMatch(#{<<"reason">> := <<"timeout">>}, Response),
    ?assertMatch(#{<<"req_id">> := ReqId}, Reply),

    ok = emqx:unsubscribe(ReplyTopic).

%% When the tool crashes the worker replies with error and a formatted reason.
t_crash(_Config) ->
    ReqId = <<"req-crash-1">>,
    ReplyTopic = reply_topic(ReqId),
    ok = emqx:subscribe(ReplyTopic),

    direct_invoke(#{<<"action">> => <<"crash">>}, ReqId, 5_000),

    Reply = decode_reply(await_deliver(ReplyTopic)),
    Response = emqx_agent_tool_helpers:cap_response(Reply),
    ?assertMatch(#{<<"status">> := <<"error">>}, Response),
    ?assert(is_binary(maps:get(<<"reason">>, Response))),
    ?assertMatch(#{<<"req_id">> := ReqId}, Reply),

    ok = emqx:unsubscribe(ReplyTopic).

%% A registered mock tool crash is converted into an error reply on the normal topic path.
t_registered_tool_crash(_Config) ->
    ok = register_mock_tool(),
    ReqId = <<"req-registered-crash-1">>,
    ReplyTopic = reply_topic(?MOCK_TOOL_TYPE, ?MOCK_TOOL_ID, ReqId),
    ok = emqx:subscribe(ReplyTopic),

    invoke_with_tool(?MOCK_TOOL_TYPE, ?MOCK_TOOL_ID, #{<<"action">> => <<"crash">>}, ReqId),

    Reply = decode_reply(await_deliver(ReplyTopic)),
    Response = emqx_agent_tool_helpers:cap_response(Reply),
    ?assertMatch(#{<<"status">> := <<"error">>}, Response),
    ?assert(is_binary(maps:get(<<"reason">>, Response))),
    ?assertMatch(#{<<"req_id">> := ReqId}, Reply),

    ok = emqx:unsubscribe(ReplyTopic).

%% A registered mock tool timeout is converted into an error reply on the normal topic path.
t_registered_tool_timeout(_Config) ->
    ok = register_mock_tool(),
    ReqId = <<"req-registered-timeout-1">>,
    ReplyTopic = reply_topic(?MOCK_TOOL_TYPE, ?MOCK_TOOL_ID, ReqId),
    ok = emqx:subscribe(ReplyTopic),

    invoke_with_tool(
        ?MOCK_TOOL_TYPE,
        ?MOCK_TOOL_ID,
        #{<<"action">> => <<"sleep">>, <<"duration">> => 5_000},
        ReqId,
        #{<<"timeout_ms">> => 100}
    ),

    Reply = decode_reply(await_deliver(ReplyTopic)),
    Response = emqx_agent_tool_helpers:cap_response(Reply),
    ?assertMatch(#{<<"status">> := <<"error">>, <<"reason">> := <<"timeout">>}, Response),
    ?assertMatch(#{<<"req_id">> := ReqId}, Reply),

    ok = emqx:unsubscribe(ReplyTopic).

%% Dispatching to an unregistered tool publishes an error reply.
t_tool_not_found(_Config) ->
    ReqId = <<"req-not-found-1">>,
    ok = emqx_agent_config:delete_tool(?TOOL_TYPE, ?TOOL_ID),
    ReplyTopic = reply_topic(ReqId),
    ok = emqx:subscribe(ReplyTopic),

    invoke(#{<<"topic">> => <<"hello">>}, ReqId),

    Reply = decode_reply(await_deliver(ReplyTopic)),
    Response = emqx_agent_tool_helpers:cap_response(Reply),
    ?assertMatch(#{<<"status">> := <<"error">>}, Response),
    ?assertMatch(#{<<"reason">> := <<"tool_not_found">>}, Response),
    ?assertMatch(#{<<"req_id">> := ReqId}, Reply),

    ok = emqx:unsubscribe(ReplyTopic).

%% A non-map JSON payload triggers an error reply.
t_payload_not_a_map(_Config) ->
    ReqId = <<"req-not-map-1">>,
    ReplyTopic = reply_topic(ReqId),
    ok = emqx:subscribe(ReplyTopic),

    invoke_raw(?TOOL_TYPE, ?TOOL_ID, ReqId, <<"\"just a string\"">>),

    Reply = decode_reply(await_deliver(ReplyTopic)),
    Response = emqx_agent_tool_helpers:cap_response(Reply),
    ?assertMatch(#{<<"status">> := <<"error">>}, Response),
    ?assertMatch(#{<<"reason">> := <<"payload_not_a_map">>}, Response),
    ?assertMatch(#{<<"req_id">> := ReqId}, Reply),

    ok = emqx:unsubscribe(ReplyTopic).

%% Malformed JSON payload triggers an error reply.
t_invalid_payload(_Config) ->
    ReqId = <<"req-invalid-json-1">>,
    ReplyTopic = reply_topic(ReqId),
    ok = emqx:subscribe(ReplyTopic),

    invoke_raw(?TOOL_TYPE, ?TOOL_ID, ReqId, <<"{broken">>),

    Reply = decode_reply(await_deliver(ReplyTopic)),
    Response = emqx_agent_tool_helpers:cap_response(Reply),
    ?assertMatch(#{<<"status">> := <<"error">>}, Response),
    Reason = maps:get(<<"reason">>, Response),
    ?assert(is_binary(Reason)),
    ?assertNotEqual(nomatch, binary:match(Reason, <<"invalid_payload">>)),
    ?assertMatch(#{<<"req_id">> := ReqId}, Reply),

    ok = emqx:unsubscribe(ReplyTopic).

%% When start_invocation fails, an error reply is published.
t_start_invocation_failure(_Config) ->
    ReqId = <<"req-start-fail-1">>,
    ReplyTopic = reply_topic(ReqId),
    ok = emqx:subscribe(ReplyTopic),

    %% Negative timeout makes erlang:send_after/3 crash in init,
    %% causing start_link to return {error, badarg}.
    invoke(#{<<"topic">> => <<"hello">>}, ReqId, #{<<"timeout_ms">> => -1}),

    Reply = decode_reply(await_deliver(ReplyTopic)),
    Response = emqx_agent_tool_helpers:cap_response(Reply),
    ?assertMatch(#{<<"status">> := <<"error">>}, Response),
    ?assert(is_binary(maps:get(<<"reason">>, Response))),
    ?assertMatch(#{<<"req_id">> := ReqId}, Reply),

    ok = emqx:unsubscribe(ReplyTopic).

reply_topic(ReqId) ->
    reply_topic(?TOOL_TYPE, ?TOOL_ID, ReqId).

reply_topic(Type, ToolId, ReqId) ->
    <<"$cap/", Type/binary, "/", ToolId/binary, "/response/", ReqId/binary>>.

invoke(Args, ReqId) ->
    invoke(Args, ReqId, #{}).

direct_invoke(Args, ReqId, Timeout) ->
    Request = #{
        <<"req_id">> => ReqId,
        <<"trace_id">> => null,
        <<"iid">> => null,
        <<"sid">> => null,
        <<"args">> => Args
    },
    {ok, _Pid} = emqx_agent_tool_invocation_sup:start_invocation(
        ?TOOL_TYPE, ?TOOL_ID, emqx_agent_tool_test_invoke, #{}, Request, Timeout
    ),
    ok.

invoke(Args, ReqId, Extra) ->
    invoke_with_tool(?TOOL_TYPE, ?TOOL_ID, Args, ReqId, Extra).

invoke_with_tool(Type, ToolId, Args, ReqId) ->
    invoke_with_tool(Type, ToolId, Args, ReqId, #{}).

invoke_with_tool(Type, ToolId, Args, ReqId, Extra) ->
    Topic = <<"$cap/", Type/binary, "/", ToolId/binary, "/request/", ReqId/binary>>,
    Payload = emqx_utils_json:encode(
        maps:merge(
            #{
                <<"trace_id">> => null,
                <<"iid">> => null,
                <<"sid">> => null,
                <<"args">> => Args
            },
            Extra
        )
    ),
    _ = emqx_broker:publish2(emqx_message:make(ToolId, 0, Topic, Payload)),
    ok.

invoke_raw(Type, ToolId, ReqId, Payload) ->
    Topic = <<"$cap/", Type/binary, "/", ToolId/binary, "/request/", ReqId/binary>>,
    _ = emqx_broker:publish2(emqx_message:make(ToolId, 0, Topic, Payload)),
    ok.

register_mock_tool() ->
    ok = emqx_agent_tool_test_invoke:init(),
    ok = emqx_agent_config:create_tool(#{
        <<"type">> => ?MOCK_TOOL_TYPE,
        <<"id">> => ?MOCK_TOOL_ID
    }),
    emqx_agent_tool_registry:reconcile().

await_deliver(Topic) ->
    receive
        #deliver{topic = Topic} = D -> D
    after 3_000 ->
        ct:fail("no message on ~s within 3 s", [Topic])
    end.

decode_reply(#deliver{message = #message{payload = P}}) ->
    emqx_utils_json:decode(P).
