%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% Integration tests for the pipeline engine.
%%
%% These tests are fully deterministic — no LLM required.
%%
%% Strategy
%%   - Register minimal pipeline definitions directly via the registry.
%%   - Publish trigger events through the broker (fires the hook).
%%   - Use emqx:subscribe to observe pipe/.../events and cap/... topics.
%%   - For call_tool tests the emqx_agent_tool_publish tool is used
%%     (it executes immediately and replies with cap/<type>/<id>/response/<req_id>).

-module(emqx_agent_pipeline_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/emqx.hrl").
-include("emqx_agent_pipeline.hrl").

-define(SHORT_TIMEOUT, 5_000).
-define(PIPE_EVENTS_FILTER, <<"$pipe/+/inst/+/events">>).

%%--------------------------------------------------------------------
%% CT callbacks
%%--------------------------------------------------------------------

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    Apps = emqx_cth_suite:start(
        [
            emqx,
            emqx_conf,
            emqx_resource,
            {emqx_ai_completion, "ai {}"},
            emqx_agent
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    [{suite_apps, Apps} | Config].

end_per_suite(Config) ->
    emqx_cth_suite:stop(?config(suite_apps, Config)).

init_per_testcase(TestCase, Config) ->
    PipelineId = atom_to_binary(TestCase, utf8),
    ok = emqx_agent_plugin_config_fixture:setup(),
    emqx:subscribe(?PIPE_EVENTS_FILTER),
    maybe_deinit_session_hook(TestCase),
    [{pipeline_id, PipelineId} | Config].

end_per_testcase(TestCase, _Config) ->
    maybe_restore_session_hook(TestCase),
    emqx:unsubscribe(?PIPE_EVENTS_FILTER),
    _ = emqx_ai_completion_config:update_providers_raw({delete, <<"test-provider">>}),
    ok = emqx_agent_plugin_config_fixture:teardown(),
    ok.

maybe_deinit_session_hook(TestCase) when
    TestCase =:= t_set_result_writes_to_context;
    TestCase =:= t_llm_loop_final_without_set_result_fails;
    TestCase =:= t_persistent_llm_loop_ignores_other_iid_frames;
    TestCase =:= t_llm_loop_custom_key_expression;
    TestCase =:= t_llm_loop_key_expression_can_share_across_pipelines;
    TestCase =:= t_llm_loop_key_expression_can_isolate_by_pipeline_and_step;
    TestCase =:= t_llm_tool_call_selects_exact_tool_id;
    TestCase =:= t_nonpersistent_sid_namespace
->
    ok = emqx_agent_session:deinit();
maybe_deinit_session_hook(_TestCase) ->
    ok.

maybe_restore_session_hook(TestCase) when
    TestCase =:= t_set_result_writes_to_context;
    TestCase =:= t_llm_loop_final_without_set_result_fails;
    TestCase =:= t_persistent_llm_loop_ignores_other_iid_frames;
    TestCase =:= t_llm_loop_custom_key_expression;
    TestCase =:= t_llm_loop_key_expression_can_share_across_pipelines;
    TestCase =:= t_llm_loop_key_expression_can_isolate_by_pipeline_and_step;
    TestCase =:= t_llm_tool_call_selects_exact_tool_id;
    TestCase =:= t_nonpersistent_sid_namespace
->
    ok = emqx_agent_session:init();
maybe_restore_session_hook(_TestCase) ->
    ok.

%%--------------------------------------------------------------------
%% Test cases
%%--------------------------------------------------------------------

%% A trigger event on the registered topic must start a pipeline instance
%% and emit a pipeline_started event.
t_trigger_starts_pipeline(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    register_pipeline(PipelineId, <<"$evt/test/", PipelineId/binary>>, []),
    publish_evt(<<"$evt/test/", PipelineId/binary>>, #{<<"x">> => 1}),
    Started = recv_pipe_event(PipelineId),
    ?assertEqual(<<"pipeline_started">>, maps:get(<<"type">>, Started)).

%% A pipeline with a single call_tool step should invoke the tool and
%% then complete.
t_call_tool_completes(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    ToolId = PipelineId,
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Step = #{
        <<"id">> => <<"notify">>,
        <<"type">> => <<"call_tool">>,
        <<"tool">> => <<"message__publish@", ToolId/binary>>,
        <<"args">> => #{
            <<"topic">> => <<"output">>,
            <<"payload">> => <<"hello">>
        },
        <<"result_path">> => <<"$.notify_result">>
    },
    setup_publish_tool(ToolId),
    register_pipeline(PipelineId, TrigTopic, [Step]),
    publish_evt(TrigTopic, #{<<"id">> => <<"e1">>}),
    %% pipeline_started
    Started = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_started">>}, Started),
    %% pipeline_completed
    Completed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, Completed),
    %% The notify_result should be in context
    Ctx = maps:get(<<"context">>, Completed),
    ?assertMatch(
        #{<<"status">> := <<"ok">>},
        maps:get(<<"notify_result">>, Ctx, #{})
    ).

-doc "Check that instance and tool request IDs carry 128 random bits.".
t_correlation_ids_are_random(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    setup_publish_tool(PipelineId),
    RequestFilter = <<"$cap/message__publish/", PipelineId/binary, "/request/+">>,
    ok = emqx:subscribe(RequestFilter),
    Step = #{
        <<"id">> => <<"notify">>,
        <<"type">> => <<"call_tool">>,
        <<"tool">> => <<"message__publish@", PipelineId/binary>>,
        <<"args">> => #{<<"topic">> => <<"output">>, <<"payload">> => <<"hello">>}
    },
    register_pipeline(PipelineId, TrigTopic, [Step]),
    publish_evt(TrigTopic, #{<<"id">> => <<"e1">>}),
    #{<<"iid">> := Iid} = recv_pipe_event(PipelineId),
    ?assert(is_random_hex(Iid, <<"inst-">>)),
    receive
        #deliver{topic = RequestFilter, message = #message{topic = RequestTopic}} ->
            {ok, _, _, ReqId} = emqx_agent_topics:parse_cap_request_topic(RequestTopic),
            ?assert(is_random_hex(ReqId, <<"preq-">>), ReqId)
    after ?SHORT_TIMEOUT ->
        ct:fail("no tool request")
    end,
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, recv_pipe_event(PipelineId)).

-doc "Check that a nonpersistent LLM step uses a session ID outside the persistent namespace.".
t_nonpersistent_sid_namespace(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    ok = emqx:subscribe(<<"$sess/in/+">>),
    Step = persistent_llm_step(<<"llm">>, #{<<"persistent">> => false, <<"timeout_ms">> => 500}),
    register_pipeline(PipelineId, TrigTopic, [Step]),
    publish_evt(TrigTopic, #{<<"id">> => <<"e1">>}),
    receive
        #deliver{message = #message{topic = <<"$sess/in/", Sid/binary>>}} ->
            ?assertMatch(<<"pipe-run-", _/binary>>, Sid)
    after ?SHORT_TIMEOUT ->
        ct:fail("no session request")
    end,
    ok = emqx:unsubscribe(<<"$sess/in/+">>).

-doc "Check that a stored LLM step whose tools share an LLM tool name fails without a session.".
t_stored_duplicate_llm_tool_names_fail(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    setup_publish_tool(<<"a/b">>),
    setup_publish_tool(<<"a_b">>),
    Step = persistent_llm_step(<<"llm">>, #{<<"tools">> => [<<"message__publish@a/b">>]}),
    register_pipeline(PipelineId, TrigTopic, [Step]),
    %% Add a colliding tool reference to the loaded config, bypassing validation,
    %% as a config stored before validation existed would be loaded.
    Parsed = emqx_agent_config:parsed_config(),
    persistent_term:put(
        {emqx_agent_config, parsed_config},
        add_llm_tool_ref(Parsed, <<"message__publish@a_b">>)
    ),
    ok = emqx:subscribe(<<"$sess/in/+">>),

    publish_evt(TrigTopic, #{<<"id">> => <<"e1">>}),
    ?assertMatch(#{<<"type">> := <<"pipeline_started">>}, recv_pipe_event(PipelineId)),
    Failed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_failed">>}, Failed),
    ?assertNotEqual(
        nomatch, binary:match(maps:get(<<"reason">>, Failed), <<"duplicate_llm_tool_names">>)
    ),
    receive
        #deliver{message = #message{topic = <<"$sess/in/", _/binary>>}} ->
            ct:fail("a session request was sent")
    after 300 ->
        ok
    end,
    ok = emqx:unsubscribe(<<"$sess/in/+">>).

-doc "Check that a call_tool step runs the exact tool ID it names.".
t_call_tool_selects_exact_tool_id(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    LongId = <<PipelineId/binary, "/request">>,
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    setup_publish_tool(PipelineId, <<"short/">>),
    setup_publish_tool(LongId, <<"long/">>),
    ok = emqx:subscribe(<<"short/output">>),
    Step = #{
        <<"id">> => <<"notify">>,
        <<"type">> => <<"call_tool">>,
        <<"tool">> => <<"message__publish@", LongId/binary>>,
        <<"args">> => #{<<"topic">> => <<"output">>, <<"payload">> => <<"hello">>},
        <<"result_path">> => <<"$.notify_result">>,
        <<"timeout_ms">> => 2_000
    },
    register_pipeline(PipelineId, TrigTopic, [Step]),
    publish_evt(TrigTopic, #{<<"id">> => <<"e1">>}),

    %% The pipeline completes with the long tool's result.
    ?assertMatch(#{<<"type">> := <<"pipeline_started">>}, recv_pipe_event(PipelineId)),
    Completed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, Completed),
    ?assertMatch(
        #{<<"notify_result">> := #{<<"result">> := #{<<"topic">> := <<"long/output">>}}},
        maps:get(<<"context">>, Completed)
    ),
    assert_no_publish(<<"short/output">>).

-doc "Check that an LLM tool call runs the exact tool ID listed in the step.".
t_llm_tool_call_selects_exact_tool_id(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    LongId = <<PipelineId/binary, "/request">>,
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    StepId = <<"llm">>,
    Sid = persistent_sid(PipelineId, StepId, TrigTopic),
    SessInTopic = emqx_agent_topics:sess_in_topic(Sid),
    setup_publish_tool(PipelineId, <<"short/">>),
    setup_publish_tool(LongId, <<"long/">>),
    ok = emqx:subscribe(<<"short/output">>),
    ok = emqx:subscribe(SessInTopic),
    Step = persistent_llm_step(StepId, #{
        <<"tools">> => [<<"message__publish@", LongId/binary>>],
        <<"timeout_ms">> => 2_000
    }),
    register_pipeline(PipelineId, TrigTopic, [Step]),
    publish_evt(TrigTopic, #{<<"id">> => <<"e1">>}),
    Started = recv_pipe_event(PipelineId),
    Iid = maps:get(<<"iid">>, Started),
    _Request = recv_sess_request(Sid),

    %% The session asks for the listed tool by its sanitized name.
    SessOutTopic = emqx_agent_topics:sess_out_topic(Sid),
    publish_frame(SessOutTopic, #{
        <<"type">> => <<"tool_request">>,
        <<"iid">> => Iid,
        <<"call_id">> => <<"c-1">>,
        <<"tool">> => <<"message__publish_", PipelineId/binary, "_request">>,
        <<"args">> => #{<<"topic">> => <<"output">>, <<"payload">> => <<"hello">>}
    }),
    ?assertMatch(
        #{
            <<"type">> := <<"tool_result">>,
            <<"call_id">> := <<"c-1">>,
            <<"response">> := #{<<"result">> := #{<<"topic">> := <<"long/output">>}}
        },
        recv_sess_request(Sid)
    ),
    assert_no_publish(<<"short/output">>),
    ok = emqx:unsubscribe(SessInTopic),
    complete_llm_step(SessOutTopic, Iid, <<"done">>),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, recv_pipe_event(PipelineId)).

%% A two-step pipeline: call_tool → call_tool.
%% Both steps must complete and the final context must carry both results.
t_multi_step_pipeline(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    ToolId = PipelineId,
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Steps = [
        #{
            <<"id">> => <<"step1">>,
            <<"type">> => <<"call_tool">>,
            <<"tool">> => <<"message__publish@", ToolId/binary>>,
            <<"args">> => #{<<"topic">> => <<"s1">>, <<"payload">> => <<"p1">>},
            <<"result_path">> => <<"$.step1">>
        },
        #{
            <<"id">> => <<"step2">>,
            <<"type">> => <<"call_tool">>,
            <<"tool">> => <<"message__publish@", ToolId/binary>>,
            <<"args">> => #{<<"topic">> => <<"s2">>, <<"payload">> => <<"p2">>},
            <<"result_path">> => <<"$.step2">>
        }
    ],
    setup_publish_tool(ToolId),
    register_pipeline(PipelineId, TrigTopic, Steps),
    publish_evt(TrigTopic, #{<<"id">> => <<"e2">>}),
    _Started = recv_pipe_event(PipelineId),
    Completed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, Completed),
    Ctx = maps:get(<<"context">>, Completed),
    ?assertMatch(#{<<"status">> := <<"ok">>}, maps:get(<<"step1">>, Ctx, #{})),
    ?assertMatch(#{<<"status">> := <<"ok">>}, maps:get(<<"step2">>, Ctx, #{})).

%% The triggering event must be accessible as $.event inside the pipeline
%% context and reachable for arg resolution in subsequent steps.
t_context_propagation(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    ToolId = PipelineId,
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Steps = [
        #{
            <<"id">> => <<"echo">>,
            <<"type">> => <<"call_tool">>,
            <<"tool">> => <<"message__publish@", ToolId/binary>>,
            %% Resolve $.event (a map) — it becomes the args value.
            %% Only the <<"topic">> and <<"payload">> keys are used by the tool;
            %% we supply them as literals here.
            <<"args">> => #{
                <<"topic">> => <<"ctx_test">>,
                <<"payload">> => <<"ctx_payload">>
            },
            <<"result_path">> => <<"$.echo">>
        }
    ],
    setup_publish_tool(ToolId),
    register_pipeline(PipelineId, TrigTopic, Steps),
    publish_evt(TrigTopic, #{<<"id">> => <<"ctx-evt">>, <<"data">> => #{<<"v">> => 7}}),
    _Started = recv_pipe_event(PipelineId),
    Completed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, Completed),
    %% $.event must be in the final context
    Ctx = maps:get(<<"context">>, Completed),
    ?assertMatch(
        #{<<"id">> := <<"ctx-evt">>},
        maps:get(<<"event">>, Ctx, #{})
    ).

%% A break step must finish the pipeline when the selected context value is true.
t_break_stops_pipeline_when_true(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    ToolId = PipelineId,
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Steps = [
        #{
            <<"id">> => <<"break1">>,
            <<"type">> => <<"break">>,
            <<"path">> => <<"$.event.data.stop">>
        },
        #{
            <<"id">> => <<"should_not_run">>,
            <<"type">> => <<"call_tool">>,
            <<"tool">> => <<"message__publish@", ToolId/binary>>,
            <<"args">> => #{<<"topic">> => <<"post-break">>, <<"payload">> => <<"x">>},
            <<"result_path">> => <<"$.post">>
        }
    ],
    setup_publish_tool(ToolId),
    register_pipeline(PipelineId, TrigTopic, Steps),
    publish_evt(TrigTopic, #{<<"id">> => <<"e-break-1">>, <<"data">> => #{<<"stop">> => true}}),
    _Started = recv_pipe_event(PipelineId),
    Completed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, Completed),
    Ctx = maps:get(<<"context">>, Completed),
    ?assertEqual(undefined, maps:get(<<"post">>, Ctx, undefined)).

%% With not=true, break must finish when the selected value is not true.
t_break_with_not_stops_pipeline_when_not_true(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    ToolId = PipelineId,
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Steps = [
        #{
            <<"id">> => <<"break1">>,
            <<"type">> => <<"break">>,
            <<"path">> => <<"$.event.data.keep_going">>,
            <<"not">> => true
        },
        #{
            <<"id">> => <<"should_not_run">>,
            <<"type">> => <<"call_tool">>,
            <<"tool">> => <<"message__publish@", ToolId/binary>>,
            <<"args">> => #{<<"topic">> => <<"post-break-not">>, <<"payload">> => <<"x">>},
            <<"result_path">> => <<"$.post">>
        }
    ],
    setup_publish_tool(ToolId),
    register_pipeline(PipelineId, TrigTopic, Steps),
    publish_evt(TrigTopic, #{
        <<"id">> => <<"e-break-2">>, <<"data">> => #{<<"keep_going">> => false}
    }),
    _Started = recv_pipe_event(PipelineId),
    Completed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, Completed),
    Ctx = maps:get(<<"context">>, Completed),
    ?assertEqual(undefined, maps:get(<<"post">>, Ctx, undefined)).

%% A one-off pipeline terminates after publishing completion.
t_one_off_pipeline_stops_on_completion(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    {ok, Pid} = start_pipeline_direct(PipelineId, TrigTopic, [], #{<<"id">> => <<"e5">>}),
    Ref = monitor(process, Pid),
    Started = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_started">>}, Started),
    Completed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, Completed),
    receive
        {'DOWN', Ref, process, Pid, Reason} when Reason =:= normal; Reason =:= noproc -> ok
    after ?SHORT_TIMEOUT ->
        ct:fail("pipeline did not stop after completion")
    end,
    Ctx = maps:get(<<"context">>, Completed),
    ?assertNot(maps:is_key(<<"key">>, Ctx)),
    ?assertNot(maps:is_key(<<"key_base62">>, Ctx)).

%% Step 1 writes its result to $.lookup.  Step 2 reads $.lookup.topic
%% out of context and uses it as the `topic` arg for the tool call.
%% This verifies that result_path + arg resolution actually chain across steps.
t_context_flows_between_steps(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    ToolId = PipelineId,
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Steps = [
        %% Step 1 — publishes to "first" and stores the tool reply at $.lookup.
        %% The reply from message__publish is #{status => ok, topic => "test/first"}.
        #{
            <<"id">> => <<"step1">>,
            <<"type">> => <<"call_tool">>,
            <<"tool">> => <<"message__publish@", ToolId/binary>>,
            <<"args">> => #{
                <<"topic">> => <<"first">>,
                <<"payload">> => <<"ping">>
            },
            <<"result_path">> => <<"$.lookup">>
        },
        %% Step 2 — uses $.lookup.result.topic (= "test/first") as the payload, proving
        %% that the previous step's result is visible to the next step's args.
        #{
            <<"id">> => <<"step2">>,
            <<"type">> => <<"call_tool">>,
            <<"tool">> => <<"message__publish@", ToolId/binary>>,
            <<"args">> => #{
                <<"topic">> => <<"second">>,
                <<"payload">> => <<"$.lookup.result.topic">>
            },
            <<"result_path">> => <<"$.echo">>
        }
    ],
    setup_publish_tool(ToolId),
    register_pipeline(PipelineId, TrigTopic, Steps),

    %% Subscribe to the raw publish-tool output so we can inspect what payload
    %% step 2 actually sent.
    emqx:subscribe(<<"test/second">>),

    publish_evt(TrigTopic, #{<<"id">> => <<"chain-1">>}),
    _Started = recv_pipe_event(PipelineId),
    Completed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, Completed),

    %% Context must have both step results.
    Ctx = maps:get(<<"context">>, Completed),
    ?assertMatch(
        #{<<"status">> := <<"ok">>, <<"result">> := #{<<"topic">> := <<"test/first">>}},
        maps:get(<<"lookup">>, Ctx, #{})
    ),
    ?assertMatch(#{<<"status">> := <<"ok">>}, maps:get(<<"echo">>, Ctx, #{})),

    %% The message published by step 2 must carry the resolved topic string.
    receive
        #deliver{topic = <<"test/second">>, message = #message{payload = P}} ->
            ?assertEqual(<<"test/first">>, P)
    after ?SHORT_TIMEOUT ->
        ct:fail("step 2 never published to test/second")
    end.

%% An llm_loop step that declares a set_result_schema must accept a
%% set_result tool call from the LLM, store the args, and write them to
%% result_path when the session publishes the final frame.
%%
%% Strategy: the session hook is disabled for this test case, so the real
%% session is not started.  The test subscribes to the deterministic persistent
%% session input topic before triggering the pipeline, observes the request on
%% $sess/in/<sid>, then publishes fake $sess/out/<sid> frames via the broker.
t_set_result_writes_to_context(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    StepId = <<"llm">>,
    Sid = persistent_sid(PipelineId, StepId, TrigTopic),
    SessInTopic = emqx_agent_topics:sess_in_topic(Sid),
    ok = emqx:subscribe(SessInTopic),
    Step = #{
        <<"id">> => StepId,
        <<"type">> => <<"llm_loop">>,
        <<"model">> => <<"test-model">>,
        <<"instructions">> => <<"test">>,
        <<"provider_name">> => <<"test-provider">>,
        <<"persistent">> => true,
        <<"tools">> => [],
        <<"input">> => #{<<"box_id">> => <<"b1">>},
        <<"set_result_schema">> => set_result_schema(),
        <<"result_path">> => <<"$.verdict">>
    },
    register_pipeline(PipelineId, TrigTopic, [Step]),
    publish_evt(TrigTopic, #{<<"id">> => <<"sr-1">>}),

    Started = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_started">>}, Started),
    Iid = maps:get(<<"iid">>, Started),
    _Request = recv_sess_request(Sid),
    ok = emqx:unsubscribe(SessInTopic),
    SessOutTopic = emqx_agent_topics:sess_out_topic(Sid),

    %% Simulate the LLM calling set_result via MQTT publish on $sess/out/<Sid>.
    publish_frame(SessOutTopic, #{
        <<"type">> => <<"tool_request">>,
        <<"iid">> => Iid,
        <<"call_id">> => <<"c-sr-1">>,
        <<"tool">> => <<"set_result">>,
        <<"args">> => #{<<"status">> => <<"approved">>}
    }),

    %% Simulate the LLM finishing (set_result has already been stored).
    publish_frame(SessOutTopic, #{
        <<"type">> => <<"final">>,
        <<"iid">> => Iid
    }),

    Completed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>}, Completed),
    Ctx = maps:get(<<"context">>, Completed),
    Verdict = maps:get(<<"verdict">>, Ctx, #{}),
    ?assertEqual(<<"approved">>, maps:get(<<"status">>, Verdict, undefined)).

t_llm_loop_final_without_set_result_fails(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    StepId = <<"llm">>,
    Sid = persistent_sid(PipelineId, StepId, TrigTopic),
    SessInTopic = emqx_agent_topics:sess_in_topic(Sid),
    ok = emqx:subscribe(SessInTopic),
    Step = #{
        <<"id">> => StepId,
        <<"type">> => <<"llm_loop">>,
        <<"model">> => <<"test-model">>,
        <<"instructions">> => <<"test">>,
        <<"provider_name">> => <<"test-provider">>,
        <<"persistent">> => true,
        <<"tools">> => [],
        <<"input">> => #{},
        <<"set_result_schema">> => set_result_schema(),
        <<"result_path">> => <<"$.verdict">>
    },
    register_pipeline(PipelineId, TrigTopic, [Step]),
    publish_evt(TrigTopic, #{<<"id">> => <<"sr-missing">>}),

    Started = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_started">>}, Started),
    Iid = maps:get(<<"iid">>, Started),
    _Request = recv_sess_request(Sid),
    ok = emqx:unsubscribe(SessInTopic),
    SessOutTopic = emqx_agent_topics:sess_out_topic(Sid),

    publish_frame(SessOutTopic, #{
        <<"type">> => <<"final">>,
        <<"iid">> => Iid,
        <<"result">> => #{<<"summary">> => <<"could not complete">>}
    }),

    Failed = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_failed">>}, Failed),
    ?assertEqual(<<"missing_set_result">>, maps:get(<<"reason">>, Failed)).

t_llm_loop_defaults_are_applied(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Step = #{
        <<"id">> => <<"llm">>,
        <<"type">> => <<"llm_loop">>,
        <<"model">> => <<"test-model">>,
        <<"instructions">> => <<"test">>,
        <<"provider_name">> => <<"test-provider">>,
        <<"set_result_schema">> => set_result_schema(),
        <<"result_path">> => <<"$.result">>
    },
    register_pipeline(PipelineId, TrigTopic, [Step]),
    {ok, #{<<"steps">> := [Stored]}} = emqx_agent_config:lookup_pipeline(PipelineId),
    ?assertMatch(#{<<"tools">> := []}, Stored),
    ?assertMatch(#{<<"input">> := #{}}, Stored),
    ?assertMatch(#{<<"persistent">> := false}, Stored),
    ?assertEqual(<<"message.topic">>, maps:get(<<"key_expression">>, Stored)),
    ?assertEqual(2048, maps:get(<<"max_tokens">>, Stored)),
    ?assertEqual(50000, maps:get(<<"max_total_tokens">>, Stored)).

t_persistent_llm_loop_ignores_other_iid_frames(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    StepId = <<"llm">>,
    Sid = persistent_sid(PipelineId, StepId, TrigTopic),
    SessInTopic = emqx_agent_topics:sess_in_topic(Sid),
    ok = emqx:subscribe(SessInTopic),
    Step = #{
        <<"id">> => StepId,
        <<"type">> => <<"llm_loop">>,
        <<"model">> => <<"test-model">>,
        <<"instructions">> => <<"test">>,
        <<"provider_name">> => <<"test-provider">>,
        <<"persistent">> => true,
        <<"tools">> => [],
        <<"input">> => #{},
        <<"set_result_schema">> => set_result_schema(),
        <<"result_path">> => <<"$.result">>
    },
    register_pipeline(PipelineId, TrigTopic, [Step]),

    publish_evt(TrigTopic, #{<<"id">> => <<"first">>}),
    Started1 = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_started">>}, Started1),
    Iid1 = maps:get(<<"iid">>, Started1),
    _Request1 = recv_sess_request(Sid),

    publish_evt(TrigTopic, #{<<"id">> => <<"second">>}),
    Started2 = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_started">>}, Started2),
    Iid2 = maps:get(<<"iid">>, Started2),
    ?assertNotEqual(Iid1, Iid2),
    _Request2 = recv_sess_request(Sid),

    SessOutTopic = emqx_agent_topics:sess_out_topic(Sid),
    publish_frame(SessOutTopic, #{
        <<"type">> => <<"tool_request">>,
        <<"iid">> => Iid1,
        <<"call_id">> => <<"set-result-1">>,
        <<"tool">> => <<"set_result">>,
        <<"args">> => #{<<"status">> => <<"first">>}
    }),
    publish_frame(SessOutTopic, #{
        <<"type">> => <<"final">>,
        <<"iid">> => Iid1
    }),
    Completed1 = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>, <<"iid">> := Iid1}, Completed1),
    ?assertEqual(timeout, recv_pipe_event_or_timeout(PipelineId, 300)),

    publish_frame(SessOutTopic, #{
        <<"type">> => <<"tool_request">>,
        <<"iid">> => Iid2,
        <<"call_id">> => <<"set-result-2">>,
        <<"tool">> => <<"set_result">>,
        <<"args">> => #{<<"status">> => <<"second">>}
    }),
    publish_frame(SessOutTopic, #{
        <<"type">> => <<"final">>,
        <<"iid">> => Iid2
    }),
    Completed2 = recv_pipe_event(PipelineId),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>, <<"iid">> := Iid2}, Completed2),
    ok = emqx:unsubscribe(SessInTopic).

t_llm_loop_requires_set_result_schema(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Step = #{
        <<"id">> => <<"llm">>,
        <<"type">> => <<"llm_loop">>,
        <<"model">> => <<"test-model">>,
        <<"instructions">> => <<"test">>,
        <<"provider_name">> => <<"test-provider">>,
        <<"result_path">> => <<"$.result">>
    },
    ?assertMatch(
        {error, _},
        emqx_agent_service:pipeline_create(#{
            <<"pipeline_id">> => PipelineId,
            <<"active">> => true,
            <<"trigger">> => #{<<"topic">> => TrigTopic},
            <<"steps">> => [Step]
        })
    ).

t_llm_loop_requires_model(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Step = #{
        <<"id">> => <<"llm">>,
        <<"type">> => <<"llm_loop">>,
        <<"instructions">> => <<"test">>,
        <<"provider_name">> => <<"test-provider">>,
        <<"set_result_schema">> => set_result_schema(),
        <<"result_path">> => <<"$.result">>
    },
    ?assertMatch(
        {error, _},
        emqx_agent_service:pipeline_create(#{
            <<"pipeline_id">> => PipelineId,
            <<"active">> => true,
            <<"trigger">> => #{<<"topic">> => TrigTopic},
            <<"steps">> => [Step]
        })
    ).

t_llm_loop_rejects_invalid_key_expression(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    Step = #{
        <<"id">> => <<"llm">>,
        <<"type">> => <<"llm_loop">>,
        <<"model">> => <<"test-model">>,
        <<"instructions">> => <<"test">>,
        <<"provider_name">> => <<"test-provider">>,
        <<"key_expression">> => <<"not existing fun(">>,
        <<"set_result_schema">> => set_result_schema(),
        <<"result_path">> => <<"$.result">>
    },
    ?assertMatch(
        {error, _},
        emqx_agent_service:pipeline_create(#{
            <<"pipeline_id">> => PipelineId,
            <<"active">> => true,
            <<"trigger">> => #{<<"topic">> => TrigTopic},
            <<"steps">> => [Step]
        })
    ).

t_llm_loop_custom_key_expression(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    StepId = <<"llm">>,
    From = atom_to_binary(?MODULE, utf8),
    Sid = persistent_sid(PipelineId, StepId, From),
    SessInTopic = emqx_agent_topics:sess_in_topic(Sid),
    ok = emqx:subscribe(SessInTopic),
    Step = #{
        <<"id">> => StepId,
        <<"type">> => <<"llm_loop">>,
        <<"model">> => <<"test-model">>,
        <<"instructions">> => <<"test">>,
        <<"provider_name">> => <<"test-provider">>,
        <<"persistent">> => true,
        <<"key_expression">> => <<"message.from">>,
        <<"input">> => #{},
        <<"set_result_schema">> => set_result_schema(),
        <<"result_path">> => <<"$.result">>
    },
    register_pipeline(PipelineId, TrigTopic, [Step]),
    publish_evt(TrigTopic, #{<<"id">> => <<"key-1">>}),
    Started = recv_pipe_event(PipelineId),
    Iid = maps:get(<<"iid">>, Started),
    _Request = recv_sess_request(Sid),
    ok = emqx:unsubscribe(SessInTopic),
    SessOutTopic = emqx_agent_topics:sess_out_topic(Sid),
    publish_frame(SessOutTopic, #{
        <<"type">> => <<"tool_request">>,
        <<"iid">> => Iid,
        <<"call_id">> => <<"set-result-key">>,
        <<"tool">> => <<"set_result">>,
        <<"args">> => #{<<"status">> => <<"ok">>}
    }),
    publish_frame(emqx_agent_topics:sess_out_topic(Sid), #{
        <<"type">> => <<"final">>,
        <<"iid">> => Iid
    }),
    Completed = recv_pipe_event(PipelineId),
    Ctx = maps:get(<<"context">>, Completed),
    ?assertEqual(#{<<"status">> => <<"ok">>}, maps:get(<<"result">>, Ctx)).

t_llm_loop_key_expression_can_share_across_pipelines(Config) ->
    PipelineId1 = ?config(pipeline_id, Config),
    PipelineId2 = <<PipelineId1/binary, "-other">>,
    TrigTopic1 = <<"$evt/test/", PipelineId1/binary>>,
    TrigTopic2 = <<"$evt/test/", PipelineId2/binary>>,
    StepId = <<"llm">>,
    From = atom_to_binary(?MODULE, utf8),
    Sid = persistent_sid(PipelineId1, StepId, From),
    SessInTopic = emqx_agent_topics:sess_in_topic(Sid),
    ok = emqx:subscribe(SessInTopic),
    Step = persistent_llm_step(StepId, #{<<"key_expression">> => <<"message.from">>}),
    register_pipeline(PipelineId1, TrigTopic1, [Step]),
    register_pipeline(PipelineId2, TrigTopic2, [Step]),

    publish_evt(TrigTopic1, #{<<"id">> => <<"shared-1">>}),
    Started1 = recv_pipe_event(PipelineId1),
    Iid1 = maps:get(<<"iid">>, Started1),
    _Request1 = recv_sess_request(Sid),

    publish_evt(TrigTopic2, #{<<"id">> => <<"shared-2">>}),
    Started2 = recv_pipe_event(PipelineId2),
    Iid2 = maps:get(<<"iid">>, Started2),
    _Request2 = recv_sess_request(Sid),
    ok = emqx:unsubscribe(SessInTopic),

    SessOutTopic = emqx_agent_topics:sess_out_topic(Sid),
    complete_llm_step(SessOutTopic, Iid1, <<"shared-1">>),
    Completed1 = recv_pipe_event(PipelineId1),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>, <<"iid">> := Iid1}, Completed1),
    complete_llm_step(SessOutTopic, Iid2, <<"shared-2">>),
    Completed2 = recv_pipe_event(PipelineId2),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>, <<"iid">> := Iid2}, Completed2).

t_llm_loop_key_expression_can_isolate_by_pipeline_and_step(Config) ->
    PipelineId1 = ?config(pipeline_id, Config),
    PipelineId2 = <<PipelineId1/binary, "-other">>,
    TrigTopic1 = <<"$evt/test/", PipelineId1/binary>>,
    TrigTopic2 = <<"$evt/test/", PipelineId2/binary>>,
    StepId = <<"llm">>,
    From = atom_to_binary(?MODULE, utf8),
    KeyExpression = <<"concat([pipeline.id, step.id, message.from])">>,
    Sid1 = persistent_sid(PipelineId1, StepId, <<PipelineId1/binary, StepId/binary, From/binary>>),
    Sid2 = persistent_sid(PipelineId2, StepId, <<PipelineId2/binary, StepId/binary, From/binary>>),
    ?assertNotEqual(Sid1, Sid2),
    SessInTopic1 = emqx_agent_topics:sess_in_topic(Sid1),
    SessInTopic2 = emqx_agent_topics:sess_in_topic(Sid2),
    ok = emqx:subscribe(SessInTopic1),
    ok = emqx:subscribe(SessInTopic2),
    Step = persistent_llm_step(StepId, #{<<"key_expression">> => KeyExpression}),
    register_pipeline(PipelineId1, TrigTopic1, [Step]),
    register_pipeline(PipelineId2, TrigTopic2, [Step]),

    publish_evt(TrigTopic1, #{<<"id">> => <<"isolated-1">>}),
    Started1 = recv_pipe_event(PipelineId1),
    Iid1 = maps:get(<<"iid">>, Started1),
    _Request1 = recv_sess_request(Sid1),

    publish_evt(TrigTopic2, #{<<"id">> => <<"isolated-2">>}),
    Started2 = recv_pipe_event(PipelineId2),
    Iid2 = maps:get(<<"iid">>, Started2),
    _Request2 = recv_sess_request(Sid2),
    ok = emqx:unsubscribe(SessInTopic1),
    ok = emqx:unsubscribe(SessInTopic2),

    complete_llm_step(emqx_agent_topics:sess_out_topic(Sid1), Iid1, <<"isolated-1">>),
    Completed1 = recv_pipe_event(PipelineId1),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>, <<"iid">> := Iid1}, Completed1),
    complete_llm_step(emqx_agent_topics:sess_out_topic(Sid2), Iid2, <<"isolated-2">>),
    Completed2 = recv_pipe_event(PipelineId2),
    ?assertMatch(#{<<"type">> := <<"pipeline_completed">>, <<"iid">> := Iid2}, Completed2).

%% Unregistered pipeline definitions must not trigger new instances.
t_unregistered_pipeline_not_triggered(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    %% Register then immediately unregister.
    register_pipeline(PipelineId, TrigTopic, []),
    ok = emqx_agent_config:delete_pipeline(PipelineId),
    publish_evt(TrigTopic, #{<<"id">> => <<"e7">>}),
    ?assertEqual(timeout, recv_pipe_event_or_timeout(PipelineId, 500)).

t_pipeline_reply_timeout_fails_and_stops(Config) ->
    PipelineId = ?config(pipeline_id, Config),
    TrigTopic = <<"$evt/test/", PipelineId/binary>>,
    ProviderName = <<PipelineId/binary, "-provider">>,
    {Port, Sock} = listen_on_random_port(),
    Acceptor = spawn(fun() -> accept_and_hold(Sock) end),
    try
        ok = emqx_ai_completion_config:update_providers_raw(
            {add, #{
                <<"name">> => ProviderName,
                <<"type">> => <<"openai">>,
                <<"api_key">> => <<"test-key">>,
                <<"base_url">> => iolist_to_binary(io_lib:format("http://127.0.0.1:~b", [Port]))
            }}
        ),
        Step = #{
            <<"id">> => <<"llm_timeout">>,
            <<"type">> => <<"llm_loop">>,
            <<"model">> => <<"test-model">>,
            <<"instructions">> => <<"test">>,
            <<"provider_name">> => ProviderName,
            <<"tools">> => [],
            <<"input">> => #{},
            <<"set_result_schema">> => set_result_schema(),
            <<"timeout_ms">> => 100,
            <<"result_path">> => <<"$.result">>
        },
        register_pipeline(PipelineId, TrigTopic, [Step]),
        publish_evt(TrigTopic, #{<<"id">> => <<"timeout-1">>}),

        Started = recv_pipe_event(PipelineId),
        ?assertMatch(#{<<"type">> := <<"pipeline_started">>}, Started),

        Failed = recv_pipe_event(PipelineId),
        ?assertMatch(#{<<"type">> := <<"pipeline_failed">>}, Failed),
        ?assertEqual(<<"llm_reply_timeout">>, maps:get(<<"reason">>, Failed))
    after
        _ = emqx_ai_completion_config:update_providers_raw({delete, ProviderName}),
        exit(Acceptor, kill),
        gen_tcp:close(Sock)
    end.

t_rejects_non_dollar_evt_trigger(_Config) ->
    {error, {invalid_trigger_topic, Topic}} = emqx_agent_service:pipeline_create(
        #{
            <<"pipeline_id">> => <<"bad-trigger">>,
            <<"trigger">> => #{<<"topic">> => <<"evt/legacy">>},
            <<"steps">> => []
        }
    ),
    ?assertEqual(<<"evt/legacy">>, Topic).

t_rejects_non_dollar_evt_trigger_update(_Config) ->
    PipelineId = <<"bad-trigger-update">>,
    ok = emqx_agent_config:create_pipeline(#{
        <<"pipeline_id">> => PipelineId,
        <<"trigger">> => #{<<"topic">> => <<"$evt/ok">>},
        <<"steps">> => []
    }),
    {error, {invalid_trigger_topic, Topic}} = emqx_agent_config:update_pipeline(
        PipelineId,
        #{
            <<"pipeline_id">> => PipelineId,
            <<"trigger">> => #{<<"topic">> => <<"evt/bad">>},
            <<"steps">> => []
        }
    ),
    ?assertEqual(<<"evt/bad">>, Topic),
    ok = emqx_agent_config:delete_pipeline(PipelineId).

%%--------------------------------------------------------------------
%% Helpers
%%--------------------------------------------------------------------

register_pipeline(PipelineId, TrigTopic, Steps) ->
    Def = #{
        <<"pipeline_id">> => PipelineId,
        <<"active">> => true,
        <<"trigger">> => #{<<"topic">> => TrigTopic},
        <<"steps">> => Steps
    },
    ok = emqx_agent_service:pipeline_create(Def).

start_pipeline_direct(PipelineId, TrigTopic, Steps, Event) ->
    Def = #{
        <<"pipeline_id">> => PipelineId,
        <<"active">> => true,
        <<"trigger">> => #{<<"topic">> => TrigTopic},
        <<"steps">> => Steps
    },
    emqx_agent_pipeline_sup:start_pipeline(Def, #{
        event => Event, message => trigger_message(TrigTopic, Event)
    }).

trigger_message(Topic, Event) ->
    emqx_message:make(?MODULE, 0, Topic, emqx_utils_json:encode(Event)).

persistent_sid(_PipelineId, _StepId, Key) ->
    <<"pipe-", (emqx_base62:encode(Key))/binary>>.

persistent_llm_step(StepId, Overrides) ->
    maps:merge(
        #{
            <<"id">> => StepId,
            <<"type">> => <<"llm_loop">>,
            <<"model">> => <<"test-model">>,
            <<"instructions">> => <<"test">>,
            <<"provider_name">> => <<"test-provider">>,
            <<"persistent">> => true,
            <<"tools">> => [],
            <<"input">> => #{},
            <<"set_result_schema">> => set_result_schema(),
            <<"result_path">> => <<"$.result">>
        },
        Overrides
    ).

complete_llm_step(SessOutTopic, Iid, Status) ->
    publish_frame(SessOutTopic, #{
        <<"type">> => <<"tool_request">>,
        <<"iid">> => Iid,
        <<"call_id">> => <<"set-result-", Status/binary>>,
        <<"tool">> => <<"set_result">>,
        <<"args">> => #{<<"status">> => Status}
    }),
    publish_frame(SessOutTopic, #{
        <<"type">> => <<"final">>,
        <<"iid">> => Iid
    }).

setup_publish_tool(ToolId) ->
    setup_publish_tool(ToolId, <<"test/">>).

setup_publish_tool(ToolId, TopicPrefix) ->
    ok = emqx_agent_service:tool_create(#{
        <<"type">> => <<"message__publish">>,
        <<"id">> => ToolId,
        <<"desc">> => <<"test">>,
        <<"topic_prefix">> => TopicPrefix,
        <<"payload_schema">> => emqx_utils_json:encode(#{<<"type">> => <<"string">>})
    }).

add_llm_tool_ref(#{<<"pipelines">> := [Pipeline]} = Stored, Ref) ->
    AddRef = fun(#{<<"tools">> := Tools} = Step) -> Step#{<<"tools">> := Tools ++ [Ref]} end,
    UpdateSteps = fun(#{<<"steps">> := [Step]} = P) ->
        P#{<<"steps">> := [update_union(AddRef, Step)]}
    end,
    Stored#{<<"pipelines">> := [update_union(UpdateSteps, Pipeline)]}.

update_union(Fun, Value) ->
    case emqx_agent_config:unwrap_union(Value) of
        Value ->
            Fun(Value);
        Body ->
            [Record] = maps:keys(Value),
            #{Record => Fun(Body)}
    end.

is_random_hex(Id, Prefix) ->
    case Id of
        <<Prefix:(byte_size(Prefix))/binary, Hex:32/binary>> ->
            lists:all(fun(C) -> lists:member(C, "0123456789abcdef") end, binary_to_list(Hex));
        _ ->
            false
    end.

assert_no_publish(Topic) ->
    receive
        #deliver{topic = Topic} -> ct:fail("unexpected publish to ~s", [Topic])
    after 500 ->
        ok
    end.

set_result_schema() ->
    #{
        <<"type">> => <<"object">>,
        <<"properties">> => #{<<"status">> => #{<<"type">> => <<"string">>}},
        <<"required">> => [<<"status">>],
        <<"additionalProperties">> => false
    }.

publish_evt(Topic, Event) ->
    emqx_broker:publish(trigger_message(Topic, Event)).

publish_frame(Topic, PayloadMap) ->
    _ = emqx_broker:publish(
        emqx_message:make(?MODULE, 0, Topic, emqx_utils_json:encode(PayloadMap))
    ),
    ok.

recv_sess_request(Sid) ->
    Topic = emqx_agent_topics:sess_in_topic(Sid),
    receive
        #deliver{topic = Topic, message = #message{payload = P}} ->
            emqx_utils_json:decode(P)
    after ?SHORT_TIMEOUT ->
        ct:fail("no session request for ~s within ~b ms", [Sid, ?SHORT_TIMEOUT])
    end.

recv_pipe_event(PipelineId) ->
    recv_pipe_event(PipelineId, ?SHORT_TIMEOUT).

recv_pipe_event(PipelineId, Timeout) ->
    receive
        #deliver{
            topic = <<"$pipe/", _/binary>>,
            message = #message{payload = P}
        } ->
            Frame = emqx_utils_json:decode(P),
            case maps:get(<<"pipeline_id">>, Frame, undefined) of
                PipelineId ->
                    Frame;
                _Other ->
                    %% From a different pipeline (e.g. parallel test) — re-try.
                    recv_pipe_event(PipelineId, Timeout)
            end
    after Timeout ->
        ct:fail("no pipe event for pipeline ~s within ~b ms", [PipelineId, Timeout])
    end.

recv_pipe_event_or_timeout(PipelineId, Timeout) ->
    receive
        #deliver{
            topic = <<"$pipe/", _/binary>>,
            message = #message{payload = P}
        } ->
            Frame = emqx_utils_json:decode(P),
            case maps:get(<<"pipeline_id">>, Frame, undefined) of
                PipelineId -> Frame;
                _Other -> recv_pipe_event_or_timeout(PipelineId, Timeout)
            end
    after Timeout ->
        timeout
    end.

listen_on_random_port() ->
    SockOpts = [binary, {active, false}, {packet, raw}, {reuseaddr, true}, {backlog, 1000}],
    {ok, Sock} = gen_tcp:listen(0, SockOpts),
    {ok, Port} = inet:port(Sock),
    {Port, Sock}.

accept_and_hold(Sock) ->
    case gen_tcp:accept(Sock) of
        {ok, Client} -> hold_socket(Client);
        {error, closed} -> ok
    end.

hold_socket(Client) ->
    receive
        stop -> gen_tcp:close(Client)
    after 30_000 ->
        gen_tcp:close(Client)
    end.
