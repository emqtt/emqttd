%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_agent_tool).

-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx/include/emqx.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

%% Behaviour definition
-callback init() -> ok.
-callback deinit() -> ok.
-callback validate(Context :: map()) -> ok | {error, term()}.
-callback create(Context :: map()) -> {ok, map()} | {error, term()}.
-callback destroy(Tool :: map()) -> ok.
-callback to_map(Tool :: map()) -> map().
-callback handle_invoke(Context :: map(), Request :: map()) ->
    ok | {ok, map()} | {ok, map(), [map()]} | {error, term()}.

-optional_callbacks([validate/1]).

-export([init/0, deinit/0, on_message_publish/1]).
-export([discover_tool_modules/0, is_enabled/1]).

-define(DEFAULT_INVOKE_TIMEOUT_MS, 30_000).

-spec init() -> ok.
init() ->
    lists:foreach(fun(Mod) -> Mod:init() end, discover_tool_modules()),
    ok = emqx_agent_tool_registry:reconcile(),
    _ = emqx_hooks:add('message.publish', {?MODULE, on_message_publish, []}, ?HP_LOWEST),
    ok.

-spec deinit() -> ok.
deinit() ->
    emqx_hooks:del('message.publish', {?MODULE, on_message_publish}),
    lists:foreach(fun(Mod) -> Mod:deinit() end, discover_tool_modules()),
    ok.

-spec discover_tool_modules() -> [module()].
discover_tool_modules() ->
    AllModules = lists:usort(app_modules() ++ [M || {M, _} <- code:all_loaded()]),
    [M || M <- AllModules, is_tool_module(M)].

%% Builder tool types stay registered, so that stored builder tool
%% definitions pass config validation. The registry creates their runtime
%% instances only when the plugin configuration enables builder tools.
-spec is_enabled(binary()) -> boolean().
is_enabled(Type) ->
    not is_builder_type(Type) orelse builder_tools_enabled().

%% Builder tools read and modify the Agent configuration. Their types use
%% the `agent__` prefix.
-spec is_builder_type(binary()) -> boolean().
is_builder_type(<<"agent__", _/binary>>) -> true;
is_builder_type(_) -> false.

builder_tools_enabled() ->
    emqx_agent_config:parsed_config([enable_builder_tools], false) =:= true.

app_modules() ->
    case application:get_key(emqx_agent, modules) of
        {ok, Modules} ->
            [M || M <- Modules, code:ensure_loaded(M) =:= {module, M}];
        undefined ->
            []
    end.

is_tool_module(Module) ->
    case erlang:function_exported(Module, module_info, 1) of
        true ->
            Attrs = Module:module_info(attributes),
            Behaviours = lists:flatten(
                proplists:get_all_values(behavior, Attrs) ++
                    proplists:get_all_values(behaviour, Attrs)
            ),
            lists:member(?MODULE, Behaviours);
        false ->
            false
    end.

%% Replies to message__request share the $cap/ root but never carry tool requests.
on_message_publish(#message{topic = <<"$cap/mqtt_response/", _/binary>>} = Msg) ->
    {ok, Msg};
on_message_publish(#message{topic = <<"$cap/", _/binary>> = Topic, payload = Payload} = Msg) ->
    case emqx_agent_topics:parse_cap_request_topic(Topic) of
        {ok, Type, ToolId, ReqId} ->
            dispatch(Type, ToolId, ReqId, Payload);
        error ->
            ?tp(debug, agent_tool_request_topic_ignored, #{topic => Topic})
    end,
    {ok, Msg};
on_message_publish(Msg) ->
    {ok, Msg}.

dispatch(Type, ToolId, ReqId, Payload) ->
    DispatchResult =
        case emqx_agent_tool_registry:lookup(Type, ToolId) of
            {ok, #{module := Module} = Tool} ->
                Context = maps:get(context, Tool, #{}),
                case parse_payload(Payload, ReqId) of
                    {ok, Request} ->
                        Timeout = maps:get(<<"timeout_ms">>, Request, ?DEFAULT_INVOKE_TIMEOUT_MS),
                        case
                            emqx_agent_tool_invocation_sup:start_invocation(
                                Type, ToolId, Module, Context, Request, Timeout
                            )
                        of
                            {ok, _Pid} -> ok;
                            {error, _Reason} = Error -> Error
                        end;
                    {error, _Reason} = Error ->
                        Error
                end;
            {error, not_found} ->
                {error, tool_not_found}
        end,
    case DispatchResult of
        ok ->
            ok;
        {error, Reason} ->
            emqx_agent_tool_helpers:publish_reply(
                Type,
                ToolId,
                #{<<"req_id">> => ReqId},
                emqx_agent_tool_helpers:error_response(Reason)
            )
    end.

parse_payload(Payload, ReqId) ->
    try emqx_utils_json:decode(Payload) of
        Decoded when is_map(Decoded) ->
            {ok, Decoded#{<<"req_id">> => ReqId}};
        _ ->
            {error, payload_not_a_map}
    catch
        _:Reason -> {error, {invalid_payload, Reason}}
    end.
