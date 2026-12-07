%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_agent_topics_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").

all() -> emqx_common_test_helpers:all(?MODULE).

-doc "Check that request and response topics preserve each field independently.".
t_cap_topics(_Config) ->
    lists:foreach(
        fun(#{type := Type, id := Id, req := Req, wire := RequestTopic}) ->
            ?assertEqual(RequestTopic, emqx_agent_topics:cap_request_topic(Type, Id, Req)),
            ?assertEqual(
                {ok, Type, Id, Req},
                emqx_agent_topics:parse_cap_request_topic(RequestTopic)
            ),
            ResponseTopic = emqx_agent_topics:cap_response_topic(Type, Id, Req),
            ?assertEqual(Req, emqx_agent_topics:req_id_from_cap_response_topic(ResponseTopic)),
            ?assertEqual(error, emqx_agent_topics:parse_cap_request_topic(ResponseTopic)),
            ?assertEqual(undefined, emqx_agent_topics:req_id_from_cap_response_topic(RequestTopic))
        end,
        [
            #{
                type => <<"echo">>,
                id => <<"a/b">>,
                req => <<"a">>,
                wire => <<"$cap/echo/a%2Fb/request/a">>
            },
            #{
                type => <<"echo">>,
                id => <<"one">>,
                req => <<"a">>,
                wire => <<"$cap/echo/one/request/a">>
            },
            #{
                type => <<"response">>,
                id => <<"request">>,
                req => <<"response">>,
                wire => <<"$cap/response/request/request/response">>
            },
            #{
                type => <<"echo">>,
                id => <<"a%2Fb">>,
                req => <<"a">>,
                wire => <<"$cap/echo/a%252Fb/request/a">>
            },
            #{
                type => <<"echo/v1">>,
                id => <<"a%2Fb">>,
                req => <<"a/+#">>,
                wire => <<"$cap/echo%2Fv1/a%252Fb/request/a%2F%2B%23">>
            },
            #{
                type => <<"echo">>,
                id => <<"a b">>,
                req => <<"é"/utf8>>,
                wire => <<"$cap/echo/a%20b/request/%C3%A9">>
            }
        ]
    ).

-doc "Reject requests with extra levels or a noncanonical encoded form.".
t_invalid_cap_topics(_Config) ->
    lists:foreach(
        fun(Topic) -> ?assertEqual(error, emqx_agent_topics:parse_cap_request_topic(Topic)) end,
        [
            <<"$cap/echo/one/request/a/b">>,
            <<"$cap/echo/one/request/request/a">>,
            <<"$cap/echo/a%2fb/request/a">>,
            <<"$cap/echo/a%XX/request/a">>,
            <<"$cap/echo/a%/request/a">>,
            <<"$cap/echo/a/request/%FF">>,
            <<"$cap/%65cho/a/request/a">>,
            <<"$cap/echo/a+b/request/a">>
        ]
    ).
