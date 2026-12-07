%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_agent_topics).

-include("emqx_agent_pipeline.hrl").

-export([
    evt_topic/1,
    sess_in_topic/1,
    sess_out_topic/1,
    cap_request_topic/3,
    parse_cap_request_topic/1,
    cap_response_topic/3,
    cap_tmp_response_prefix/0,
    pipe_events_topic/2,
    req_id_from_cap_response_topic/1
]).

evt_topic(Suffix) ->
    <<?AGENT_EVT_PREFIX/binary, Suffix/binary>>.

sess_in_topic(Sid) ->
    <<?AGENT_SESS_IN_PREFIX/binary, Sid/binary>>.

sess_out_topic(Sid) ->
    <<?AGENT_SESS_OUT_PREFIX/binary, Sid/binary>>.

cap_request_topic(Type, ToolId, ReqId) ->
    cap_topic(<<"request">>, Type, ToolId, ReqId).

cap_response_topic(Type, ToolId, ReqId) ->
    cap_topic(<<"response">>, Type, ToolId, ReqId).

-doc "Return the original type, tool ID, and request ID from a canonical request topic.".
-spec parse_cap_request_topic(binary()) -> {ok, binary(), binary(), binary()} | error.
parse_cap_request_topic(Topic) ->
    parse_cap_topic(<<"request">>, Topic).

cap_tmp_response_prefix() ->
    <<?AGENT_CAP_PREFIX/binary, "tmp/response/">>.

pipe_events_topic(PipelineId, Iid) ->
    <<?AGENT_PIPE_PREFIX/binary, PipelineId/binary, "/inst/", Iid/binary, "/events">>.

req_id_from_cap_response_topic(Topic) ->
    case parse_cap_topic(<<"response">>, Topic) of
        {ok, _, _, ReqId} -> ReqId;
        _ -> undefined
    end.

cap_topic(Direction, Type, ToolId, ReqId) ->
    iolist_to_binary([
        ?AGENT_CAP_PREFIX,
        uri_string:quote(Type),
        "/",
        uri_string:quote(ToolId),
        "/",
        Direction,
        "/",
        uri_string:quote(ReqId)
    ]).

parse_cap_topic(Direction, Topic) ->
    case binary:split(Topic, <<"/">>, [global]) of
        [<<"$cap">>, TypeLevel, IdLevel, Direction, ReqLevel] ->
            try
                Type = uri_string:unquote(TypeLevel),
                ToolId = uri_string:unquote(IdLevel),
                ReqId = uri_string:unquote(ReqLevel),
                case cap_topic(Direction, Type, ToolId, ReqId) of
                    Topic -> {ok, Type, ToolId, ReqId};
                    _ -> error
                end
            catch
                throw:{error, _, _} -> error
            end;
        _ ->
            error
    end.
