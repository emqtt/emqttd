%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_agent_config).

-moduledoc """
Owns the plugin configuration boundary for emqx_agent.

Public CRUD functions work with the raw plugin config shape: binary-keyed maps
as received from the plugin API and as rendered back to the UI. They perform a
read-update-write cycle over the whole plugin config: fetch the raw config with
emqx_plugins:get_config/2, update only the relevant part, and persist it with
emqx_mgmt_api_plugins:put_plugin_config/2. Avro validation is performed by the
plugin subsystem when persisting the config.

put_plugin_config/2 is the propagation point. It distributes the raw config
update through the plugin config machinery and eventually calls the plugin's
on_config_changed callback on each node. That callback calls update_config/2,
which normalizes the propagated Avro JSON config for runtime use and stores the
normalized binary-keyed config in persistent_term.

Runtime code should read parsed_config/0,1,2 instead of re-reading raw plugin
config. API code should use the raw CRUD functions so responses preserve the
same external shape that was submitted by users.
""".

-include_lib("emqx/include/logger.hrl").

-export([
    init_config/0,
    update_config/2,
    config_schema/0,
    clear_config_schema/0,
    parsed_config/0,
    parsed_config/1,
    parsed_config/2
]).

-export([
    create_tool/1,
    list_tools/0,
    lookup_tool/2,
    update_tool/3,
    delete_tool/2
]).

-export([
    create_connection/1,
    list_connections/0,
    lookup_connection/1,
    update_connection/2,
    delete_connection/1
]).

-export([
    create_pipeline/1,
    list_pipelines/0,
    lookup_pipeline/1,
    update_pipeline/2,
    delete_pipeline/1
]).

-ifdef(TEST).
-export([avro_config_with_defaults/2, unwrap_union/1, validate_config/1]).
-endif.

-define(CONFIG_KEY, {?MODULE, parsed_config}).
-define(CONFIG_SCHEMA_KEY, {?MODULE, config_schema}).
-define(TOOLS, <<"tools">>).
-define(TOOL_TYPE, <<"type">>).
-define(TOOL_ID, <<"id">>).
-define(CONNECTIONS, <<"connections">>).
-define(CONNECTION_ID, <<"id">>).
-define(PIPELINES, <<"pipelines">>).
-define(PIPELINE_ID, <<"pipeline_id">>).
-define(ID_SECTIONS, [
    {?TOOLS, duplicate_tools},
    {?CONNECTIONS, duplicate_connections},
    {?PIPELINES, duplicate_pipelines}
]).
-define(DEFAULT_PIPELINE_KEY_EXPRESSION, <<"message.topic">>).
-define(HEADERS, <<"headers">>).
-define(HEADER_NAME, <<"name">>).
-define(HEADER_VALUE, <<"value">>).

-type tool_type() :: binary().
-type tool_id() :: binary().
-type connection_id() :: binary().
-type raw_config() :: map().
-type raw_tool() :: map().
-type raw_connection() :: map().
-type pipeline_id() :: binary().
-type raw_pipeline() :: map().

%%--------------------------------------------------------------------
%% Config lifecycle
%%--------------------------------------------------------------------

-spec init_config() -> ok | {error, term()}.
init_config() ->
    case parse_config(current_config()) of
        {ok, Parsed} ->
            cache_config(Parsed);
        {error, _} = Error ->
            Error
    end.

-spec update_config(raw_config(), raw_config()) -> ok | {error, term()}.
update_config(_OldConfig, NewConfig) ->
    Config = plain_config(NewConfig),
    maybe
        ok ?= validate_unique_ids(Config),
        ok ?= validate_llm_tool_names(Config),
        {ok, Parsed} ?= parse_config(Config),
        cache_config(Parsed)
    end.

-spec parsed_config() -> map().
parsed_config() ->
    persistent_term:get(?CONFIG_KEY, #{}).

-spec parsed_config([term()]) -> term().
parsed_config(Path) ->
    parsed_config(Path, undefined).

-spec parsed_config([term()], term()) -> term().
parsed_config(Path, Default) ->
    emqx_utils_maps:deep_get([path_key(Key) || Key <- Path], parsed_config(), Default).

-spec config_schema() -> map().
config_schema() ->
    case persistent_term:get(?CONFIG_SCHEMA_KEY, undefined) of
        undefined ->
            Schema = read_config_schema(),
            persistent_term:put(?CONFIG_SCHEMA_KEY, Schema),
            Schema;
        Schema ->
            Schema
    end.

-spec clear_config_schema() -> ok.
clear_config_schema() ->
    _ = persistent_term:erase(?CONFIG_SCHEMA_KEY),
    ok.

%%--------------------------------------------------------------------
%% Tool CRUD
%%--------------------------------------------------------------------

-spec create_tool(raw_tool()) -> ok | {error, term()}.
create_tool(Body) when is_map(Body) ->
    case required_tool_key(Body) of
        {ok, Type, ToolId} ->
            case wrap_tool(Body) of
                {ok, Tool} ->
                    update_raw_config(fun(Config0) ->
                        Tools0 = entries(Config0, ?TOOLS),
                        Pred = tool_pred(Type, ToolId),
                        case find_entry(Pred, Tools0) of
                            {ok, _} ->
                                {error, already_exists};
                            {error, not_found} ->
                                {ok, Config0#{?TOOLS => Tools0 ++ [Tool]}}
                        end
                    end);
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end;
create_tool(_) ->
    {error, invalid_tool}.

-spec list_tools() -> [raw_tool()].
list_tools() ->
    normalize_entries(entries(current_config(), ?TOOLS)).

-spec lookup_tool(tool_type(), tool_id()) -> {ok, raw_tool()} | {error, not_found}.
lookup_tool(Type, ToolId) ->
    find_entry(tool_pred(Type, ToolId), list_tools()).

-spec update_tool(tool_type(), tool_id(), raw_tool()) ->
    {ok, raw_tool()} | {error, term()}.
update_tool(Type, ToolId, Body) when is_map(Body) ->
    Entry = put_entry_fields(Body, [{?TOOL_TYPE, Type}, {?TOOL_ID, ToolId}]),
    case wrap_tool(Entry) of
        {ok, Tool} ->
            case update_config_entry(?TOOLS, tool_pred(Type, ToolId), Tool) of
                ok -> lookup_tool(Type, ToolId);
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end;
update_tool(_, _, _) ->
    {error, invalid_tool}.

-spec delete_tool(tool_type(), tool_id()) -> ok | {error, term()}.
delete_tool(Type, ToolId) ->
    update_raw_config(fun(Config0) ->
        Tools0 = entries(Config0, ?TOOLS),
        case remove_entry(tool_pred(Type, ToolId), Tools0) of
            {ok, Tools} -> {ok, Config0#{?TOOLS => Tools}};
            {error, _} = Error -> Error
        end
    end).

%%--------------------------------------------------------------------
%% Connection CRUD
%%--------------------------------------------------------------------

-spec create_connection(raw_connection()) -> ok | {error, term()}.
create_connection(Body) when is_map(Body) ->
    case required_id(Body) of
        {ok, ConnectionId} ->
            Conn = wrap_connection(Body),
            update_raw_config(fun(Config0) ->
                Connections0 = entries(Config0, ?CONNECTIONS),
                case find_entry(id_pred(ConnectionId), Connections0) of
                    {ok, _} ->
                        {error, already_exists};
                    {error, not_found} ->
                        {ok, Config0#{?CONNECTIONS => Connections0 ++ [Conn]}}
                end
            end);
        {error, _} = Error ->
            Error
    end;
create_connection(_) ->
    {error, invalid_connection}.

-spec list_connections() -> [raw_connection()].
list_connections() ->
    normalize_entries(entries(current_config(), ?CONNECTIONS)).

-spec lookup_connection(connection_id()) -> {ok, raw_connection()} | {error, not_found}.
lookup_connection(ConnectionId) ->
    find_entry(id_pred(ConnectionId), list_connections()).

-spec update_connection(connection_id(), raw_connection()) ->
    {ok, raw_connection()} | {error, term()}.
update_connection(ConnectionId, Body) when is_map(Body) ->
    Conn = wrap_connection(put_entry_fields(Body, [{?CONNECTION_ID, ConnectionId}])),
    case update_config_entry(?CONNECTIONS, id_pred(ConnectionId), Conn) of
        ok -> lookup_connection(ConnectionId);
        {error, _} = Error -> Error
    end;
update_connection(_, _) ->
    {error, invalid_connection}.

-spec delete_connection(connection_id()) -> ok | {error, term()}.
delete_connection(ConnectionId) ->
    update_raw_config(fun(Config0) ->
        Connections0 = entries(Config0, ?CONNECTIONS),
        case remove_entry(id_pred(ConnectionId), Connections0) of
            {ok, Connections} -> {ok, Config0#{?CONNECTIONS => Connections}};
            {error, _} = Error -> Error
        end
    end).

%%--------------------------------------------------------------------
%% Pipeline CRUD
%%--------------------------------------------------------------------

-spec create_pipeline(raw_pipeline()) -> ok | {error, term()}.
create_pipeline(Body) when is_map(Body) ->
    case required_pipeline_id(Body) of
        {ok, PipelineId} ->
            case wrap_pipeline(Body) of
                {ok, Pipeline} ->
                    update_raw_config(fun(Config0) ->
                        Pipelines0 = entries(Config0, ?PIPELINES),
                        case replace_entry(pipeline_pred(PipelineId), Pipeline, Pipelines0) of
                            {ok, Pipelines} ->
                                {ok, Config0#{?PIPELINES => Pipelines}};
                            {error, not_found} ->
                                {ok, Config0#{?PIPELINES => Pipelines0 ++ [Pipeline]}}
                        end
                    end);
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end;
create_pipeline(_) ->
    {error, invalid_pipeline}.

-spec list_pipelines() -> [raw_pipeline()].
list_pipelines() ->
    normalize_pipelines(entries(current_config(), ?PIPELINES)).

-spec lookup_pipeline(pipeline_id()) -> {ok, raw_pipeline()} | {error, not_found}.
lookup_pipeline(PipelineId) ->
    find_entry(pipeline_pred(PipelineId), list_pipelines()).

-spec update_pipeline(pipeline_id(), raw_pipeline()) ->
    {ok, raw_pipeline()} | {error, term()}.
update_pipeline(PipelineId, Body) when is_map(Body) ->
    case wrap_pipeline(put_entry_fields(Body, [{?PIPELINE_ID, PipelineId}])) of
        {ok, Pipeline} ->
            case
                update_raw_config(fun(Config0) ->
                    Pipelines0 = entries(Config0, ?PIPELINES),
                    case replace_entry(pipeline_pred(PipelineId), Pipeline, Pipelines0) of
                        {ok, Pipelines} -> {ok, Config0#{?PIPELINES => Pipelines}};
                        {error, _} = Error -> Error
                    end
                end)
            of
                ok -> lookup_pipeline(PipelineId);
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end;
update_pipeline(_, _) ->
    {error, invalid_pipeline}.

-spec delete_pipeline(pipeline_id()) -> ok | {error, term()}.
delete_pipeline(PipelineId) ->
    update_raw_config(fun(Config0) ->
        Pipelines0 = entries(Config0, ?PIPELINES),
        case remove_entry(pipeline_pred(PipelineId), Pipelines0) of
            {ok, Pipelines} -> {ok, Config0#{?PIPELINES => Pipelines}};
            {error, _} = Error -> Error
        end
    end).

%%--------------------------------------------------------------------
%% Internal config operations
%%--------------------------------------------------------------------

current_config() ->
    try emqx_plugins:get_config(name_vsn(), #{}) of
        {avro_value, _Type, _Value} = Config -> prepare_config_for_storage(avro_to_plain(Config));
        Config when is_map(Config) -> Config;
        _ -> #{}
    catch
        _:_ -> #{}
    end.

name_vsn() ->
    {ok, Vsn} = application:get_key(emqx_agent, vsn),
    iolist_to_binary([<<"emqx_agent-">>, Vsn]).

update_raw_config(Fun) ->
    Config0 = current_config(),
    case Fun(Config0) of
        {ok, Config} ->
            case normalize_config_for_storage(Config) of
                {ok, ConfigWithDefaults} ->
                    emqx_mgmt_api_plugins:put_plugin_config(name_vsn(), ConfigWithDefaults);
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

update_config_entry(Section, Pred, Entry) ->
    update_raw_config(fun(Config) ->
        Entries = entries(Config, Section),
        case find_entry(Pred, Entries) of
            {ok, OldEntry} ->
                Restored = restore_config_entry(Entry, unwrap_union(OldEntry)),
                {ok, Updated} = replace_entry(Pred, Restored, Entries),
                {ok, Config#{Section => Updated}};
            {error, _} = Error ->
                Error
        end
    end).

%% Both the submitted and the stored headers are normalized first, so that
%% masked headers are restored by their normalized names.
restore_config_entry(Entry0, OldEntry0) ->
    Entry = normalize_headers(Entry0),
    OldEntry = normalize_headers(OldEntry0),
    case unwrap_union(Entry) of
        Entry ->
            emqx_agent_redact:deobfuscate(Entry, OldEntry);
        Body ->
            [Record] = maps:keys(Entry),
            #{Record => emqx_agent_redact:deobfuscate(Body, OldEntry)}
    end.

%% In every header list, lowercase the header names and keep only the last
%% header with each name.
normalize_headers(Map) when is_map(Map) ->
    maps:map(
        fun
            (?HEADERS, Headers) when is_list(Headers) -> normalize_header_list(Headers);
            (_K, V) -> normalize_headers(V)
        end,
        Map
    );
normalize_headers(List) when is_list(List) ->
    [normalize_headers(X) || X <- List];
normalize_headers(Term) ->
    Term.

normalize_header_list(Headers) ->
    {Normalized, _Seen} = lists:foldr(fun keep_last_header/2, {[], #{}}, Headers),
    Normalized.

keep_last_header(#{?HEADER_NAME := Name0} = Header, {Acc, Seen}) when
    is_binary(Name0), map_size(Header) == 2, is_map_key(?HEADER_VALUE, Header)
->
    Name = string:lowercase(Name0),
    case Seen of
        #{Name := _} -> {Acc, Seen};
        #{} -> {[Header#{?HEADER_NAME := Name} | Acc], Seen#{Name => true}}
    end;
keep_last_header(Other, {Acc, Seen}) ->
    {[Other | Acc], Seen}.

normalize_config_for_storage(Config0) ->
    Config = normalize_headers(Config0),
    %% NOTE
    %% This is frontend issue workaround.
    %% It renders missing values as `null` instead of defaults, and
    %% then complaints about a bad config.
    %% So we prerender defaults.
    case avro_config_with_defaults(Config) of
        {ok, ConfigWithDefaults} ->
            case validate_config(ConfigWithDefaults) of
                ok -> {ok, ConfigWithDefaults};
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end.

validate_config(Config) ->
    maybe
        ok ?= validate_unique_ids(Config),
        ok ?= validate_llm_tool_names(Config),
        ok ?= validate_tools(Config),
        validate_config_schemas_and_refs(Config)
    end.

%% The LLM selects a tool by name, so the tools of one LLM step need distinct names.
validate_llm_tool_names(Config) ->
    Errors = [
        {duplicate_llm_tool_names, PipelineId, StepId, Names}
     || Pipeline <- entries(Config, ?PIPELINES),
        #{?PIPELINE_ID := PipelineId, <<"steps">> := Steps} <- [unwrap_union(Pipeline)],
        Step <- Steps,
        #{?TOOL_TYPE := <<"llm_loop">>, <<"id">> := StepId, <<"tools">> := Tools} <- [
            unwrap_union(Step)
        ],
        Names <- [emqx_agent_pipeline:duplicate_llm_tool_names(Tools)],
        Names =/= []
    ],
    case Errors of
        [] -> ok;
        [Error | _] -> {error, Error}
    end.

%% Every section must have unique entry IDs: the CRUD functions match entries by ID.
validate_unique_ids(Config) ->
    validate_unique_ids(Config, ?ID_SECTIONS).

validate_unique_ids(_Config, []) ->
    ok;
validate_unique_ids(Config, [{Section, Error} | Rest]) ->
    Keys = [entry_key(Section, Entry) || Entry <- entries(Config, Section)],
    case Keys -- lists:usort(Keys) of
        [] -> validate_unique_ids(Config, Rest);
        Duplicates -> {error, {Error, lists:usort(Duplicates)}}
    end.

%% A config stored before IDs were checked can repeat an ID. Keep the first entry
%% with each ID, the entry that the CRUD functions return, and drop the others.
drop_duplicate_entries(Config) ->
    lists:foldl(
        fun({Section, _Error}, Acc) -> drop_duplicate_entries(Section, Acc) end,
        Config,
        ?ID_SECTIONS
    ).

drop_duplicate_entries(Section, Config) ->
    {Kept, _Seen} = lists:foldl(
        fun(Entry, {Acc, Seen}) ->
            Key = entry_key(Section, Entry),
            case Seen of
                #{Key := _} ->
                    ?SLOG(warning, #{
                        msg => "agent_config_duplicate_entry_ignored", section => Section, id => Key
                    }),
                    {Acc, Seen};
                #{} ->
                    {[Entry | Acc], Seen#{Key => true}}
            end
        end,
        {[], #{}},
        entries(Config, Section)
    ),
    Config#{Section => lists:reverse(Kept)}.

entry_key(?TOOLS, Entry) ->
    #{?TOOL_TYPE := Type, ?TOOL_ID := Id} = unwrap_union(Entry),
    <<Type/binary, "@", Id/binary>>;
entry_key(?CONNECTIONS, Entry) ->
    #{?CONNECTION_ID := Id} = unwrap_union(Entry),
    Id;
entry_key(?PIPELINES, Entry) ->
    #{?PIPELINE_ID := Id} = unwrap_union(Entry),
    Id.

plain_config({avro_value, _Type, Value}) ->
    avro_to_plain(Value);
plain_config(Config) ->
    Config.

validate_config_schemas_and_refs(Config) ->
    case validate_oai_schemas(Config) of
        ok -> validate_pipeline_tool_refs(Config);
        {error, _} = Error -> Error
    end.

validate_tools(Config) ->
    validate_tool_entries(maps:get(?TOOLS, Config, [])).

validate_tool_entries([]) ->
    ok;
validate_tool_entries([Tool0 | Rest]) ->
    Tool = unwrap_union(Tool0),
    case validate_tool(Tool) of
        ok -> validate_tool_entries(Rest);
        {error, _} = Error -> Error
    end.

validate_tool(#{?TOOL_TYPE := Type} = Tool) ->
    try emqx_agent_tool_registry:resolve_type(Type) of
        Module ->
            case erlang:function_exported(Module, validate, 1) of
                true -> Module:validate(Tool);
                false -> ok
            end
    catch
        throw:Reason -> {error, Reason}
    end.

avro_config_with_defaults(Config) ->
    avro_config_with_defaults(Config, name_vsn()).

avro_config_with_defaults(Config, Name) ->
    try
        {ok, AvscBin} = read_config_schema_bin(),
        Store0 = avro_schema_store:new([map]),
        Store = avro_schema_store:import_schema_json(Name, AvscBin, Store0),
        Hook = avro_decoder_hooks:materialize_defaults(Store),
        DecodeOpts = avro:make_decoder_options([
            {map_type, map},
            {record_type, map},
            {encoding, avro_json},
            {hook, Hook}
        ]),
        AvroValue = avro_json_decoder:decode_value(
            emqx_utils_json:encode(Config), Name, Store, DecodeOpts
        ),
        EncodedWithDefaults = avro_json_encoder:encode_value(AvroValue),
        {ok, emqx_utils_json:decode(EncodedWithDefaults)}
    catch
        Class:Reason ->
            {error, {bad_agent_config, pretty_error({Class, Reason})}}
    end.

validate_oai_schemas(Config) ->
    Errors = validate_tool_oai_schemas(Config) ++ validate_pipeline_oai_schemas(Config),
    case Errors of
        [] -> ok;
        _ -> {error, {invalid_oai_schema, iolist_to_binary(lists:join("; ", Errors))}}
    end.

validate_tool_oai_schemas(Config) ->
    Tools = maps:get(?TOOLS, Config, []),
    lists:flatmap(
        fun({Index, Tool0}) ->
            Tool = unwrap_union(Tool0),
            case maps:get(?TOOL_TYPE, Tool, undefined) of
                <<"message__publish">> ->
                    validate_schema_string(
                        [?TOOLS, Index, <<"payload_schema">>],
                        maps:get(<<"payload_schema">>, Tool, undefined),
                        field,
                        true
                    );
                <<"message__request">> ->
                    validate_schema_string(
                        [?TOOLS, Index, <<"request_payload_schema">>],
                        maps:get(<<"request_payload_schema">>, Tool, undefined),
                        field,
                        false
                    );
                <<"http">> ->
                    validate_schema_string(
                        [?TOOLS, Index, <<"input_schema">>],
                        maps:get(<<"input_schema">>, Tool, undefined),
                        root,
                        true
                    );
                _ ->
                    []
            end
        end,
        indexed(Tools)
    ).

validate_pipeline_oai_schemas(Config) ->
    Pipelines = maps:get(?PIPELINES, Config, []),
    lists:flatmap(
        fun({PipelineIndex, Pipeline0}) ->
            Pipeline = unwrap_union(Pipeline0),
            Steps = maps:get(<<"steps">>, Pipeline, []),
            lists:flatmap(
                fun({StepIndex, Step0}) ->
                    Step = unwrap_union(Step0),
                    case maps:get(?TOOL_TYPE, Step, undefined) of
                        <<"llm_loop">> ->
                            validate_schema_string(
                                [
                                    ?PIPELINES,
                                    PipelineIndex,
                                    <<"steps">>,
                                    StepIndex,
                                    <<"set_result_schema">>
                                ],
                                maps:get(<<"set_result_schema">>, Step, undefined),
                                root,
                                true
                            );
                        _ ->
                            []
                    end
                end,
                indexed(Steps)
            )
        end,
        indexed(Pipelines)
    ).

validate_schema_string(Path, undefined, _Mode, true) ->
    [schema_error(Path, <<"missing schema">>)];
validate_schema_string(_Path, undefined, _Mode, false) ->
    [];
validate_schema_string(Path, <<>>, _Mode, true) ->
    [schema_error(Path, <<"missing schema">>)];
validate_schema_string(_Path, <<>>, _Mode, false) ->
    [];
validate_schema_string(Path, SchemaString, Mode, _Required) when is_binary(SchemaString) ->
    try emqx_agent_oai_tool_schema:json_schema_from_string(SchemaString, []) of
        Schema ->
            validate_schema(Path, Schema, Mode)
    catch
        Class:Reason ->
            [schema_error(Path, pretty_error({Class, Reason}))]
    end;
validate_schema_string(Path, _SchemaString, _Mode, _Required) ->
    [schema_error(Path, <<"schema must be a JSON string">>)].

validate_schema(Path, Schema, root) ->
    case emqx_agent_oai_tool_schema:validate_oai_schema(Schema) of
        ok -> [];
        {error, Reason} -> [schema_error(Path, Reason)]
    end;
validate_schema(Path, Schema, field) ->
    case emqx_agent_oai_tool_schema:validate_oai_schema_field(Schema) of
        ok -> [];
        {error, Reason} -> [schema_error(Path, Reason)]
    end.

schema_error(Path, Reason) ->
    <<(format_path(Path))/binary, ": ", (to_binary(Reason))/binary>>.

format_path(Path) ->
    iolist_to_binary(lists:join(".", [format_path_part(Part) || Part <- Path])).

format_path_part(Part) when is_integer(Part) ->
    integer_to_binary(Part);
format_path_part(Part) when is_binary(Part) ->
    Part;
format_path_part(Part) when is_atom(Part) ->
    atom_to_binary(Part, utf8).

indexed(List) when is_list(List) ->
    lists:zip(lists:seq(1, length(List)), List).

pretty_error(Term) ->
    to_binary(emqx_utils:readable_error_msg(Term)).

to_binary(Value) when is_binary(Value) ->
    Value;
to_binary(Value) when is_list(Value) ->
    iolist_to_binary(Value);
to_binary(Value) ->
    iolist_to_binary(io_lib:format("~p", [Value])).

parse_config({avro_value, _Type, Value}) ->
    parse_config(avro_to_plain(Value));
parse_config(Config) when is_map(Config) ->
    case validate_pipelines(maps:get(?PIPELINES, Config, [])) of
        ok ->
            case validate_pipeline_tool_refs(Config) of
                ok -> {ok, normalize_config(drop_duplicate_entries(Config))};
                {error, _} = Error -> Error
            end;
        {error, _} = Error ->
            Error
    end.

validate_pipeline_tool_refs(Config) ->
    ExistingRefs = lists:usort(tool_refs(maps:get(?TOOLS, Config, []))),
    ReferencedRefs = lists:usort(pipeline_tool_refs(maps:get(?PIPELINES, Config, []))),
    MissingRefs = ReferencedRefs -- ExistingRefs,
    case MissingRefs of
        [] -> ok;
        _ -> {error, {missing_tools, MissingRefs}}
    end.

tool_refs(Tools) ->
    lists:filtermap(
        fun(Tool0) ->
            Tool = unwrap_union(Tool0),
            case {maps:get(?TOOL_TYPE, Tool, undefined), maps:get(?TOOL_ID, Tool, undefined)} of
                {Type, Id} when is_binary(Type), is_binary(Id) ->
                    {true, <<Type/binary, "@", Id/binary>>};
                _ ->
                    false
            end
        end,
        Tools
    ).

pipeline_tool_refs(Pipelines) ->
    lists:flatmap(
        fun(Pipeline0) ->
            Pipeline = unwrap_union(Pipeline0),
            Steps = maps:get(<<"steps">>, Pipeline, []),
            lists:flatmap(fun step_tool_refs/1, Steps)
        end,
        Pipelines
    ).

step_tool_refs(Step0) ->
    Step = unwrap_union(Step0),
    case maps:get(?TOOL_TYPE, Step, undefined) of
        <<"call_tool">> ->
            tool_ref(maps:get(<<"tool">>, Step, undefined));
        <<"llm_loop">> ->
            lists:flatmap(fun tool_ref/1, maps:get(<<"tools">>, Step, []));
        _ ->
            []
    end.

tool_ref(Ref) when is_binary(Ref), Ref =/= <<>> ->
    [Ref];
tool_ref(_) ->
    [].

cache_config(Parsed) ->
    persistent_term:put(?CONFIG_KEY, Parsed),
    ok.

entries(Config, Section) when is_map(Config) ->
    case maps:get(Section, Config, []) of
        Entries when is_list(Entries) -> Entries;
        _ -> []
    end.

required_id(#{?CONNECTION_ID := Id}) when is_binary(Id), Id =/= <<>> ->
    {ok, Id};
required_id(#{?CONNECTION_ID := _}) ->
    {error, {invalid_field, ?CONNECTION_ID}};
required_id(_) ->
    {error, {missing_field, ?CONNECTION_ID}}.

required_tool_key(#{?TOOL_TYPE := Type, ?TOOL_ID := ToolId}) when
    is_binary(Type), Type =/= <<>>, is_binary(ToolId), ToolId =/= <<>>
->
    {ok, Type, ToolId};
required_tool_key(#{?TOOL_TYPE := Type, ?TOOL_ID := _}) when
    not is_binary(Type); Type =:= <<>>
->
    {error, {invalid_field, ?TOOL_TYPE}};
required_tool_key(#{?TOOL_TYPE := _, ?TOOL_ID := _}) ->
    {error, {invalid_field, ?TOOL_ID}};
required_tool_key(#{?TOOL_ID := _}) ->
    {error, {missing_field, ?TOOL_TYPE}};
required_tool_key(#{?TOOL_TYPE := _}) ->
    {error, {missing_field, ?TOOL_ID}};
required_tool_key(_) ->
    {error, {missing_field, ?TOOL_TYPE}}.

required_pipeline_id(#{?PIPELINE_ID := PipelineId}) when
    is_binary(PipelineId), PipelineId =/= <<>>
->
    {ok, PipelineId};
required_pipeline_id(#{?PIPELINE_ID := _}) ->
    {error, {invalid_field, ?PIPELINE_ID}};
required_pipeline_id(_) ->
    {error, {missing_field, ?PIPELINE_ID}}.

id_pred(Id) ->
    fun(Entry) -> maps:get(?CONNECTION_ID, unwrap_union(Entry), undefined) =:= Id end.

tool_pred(Type, ToolId) ->
    fun(Tool) ->
        Unwrapped = unwrap_union(Tool),
        maps:get(?TOOL_TYPE, Unwrapped, undefined) =:= Type andalso
            maps:get(?TOOL_ID, Unwrapped, undefined) =:= ToolId
    end.

pipeline_pred(PipelineId) ->
    fun(Pipeline) ->
        maps:get(?PIPELINE_ID, unwrap_union(Pipeline), undefined) =:= PipelineId
    end.

normalize_config(Config) ->
    Root = maps:with([<<"enable_builder_tools">>], Config),
    Config1 = maybe_put(Root, ?TOOLS, normalize_entries(maps:get(?TOOLS, Config, []))),
    Config2 = maybe_put(
        Config1, ?CONNECTIONS, normalize_entries(maps:get(?CONNECTIONS, Config, []))
    ),
    maybe_put(Config2, ?PIPELINES, normalize_pipelines(maps:get(?PIPELINES, Config, []))).

prepare_config_for_storage(Config) when is_map(Config) ->
    Root = maps:with([<<"enable_builder_tools">>], Config),
    Config1 = maybe_put(
        Root, ?TOOLS, [wrap_tool_for_storage(Entry) || Entry <- maps:get(?TOOLS, Config, [])]
    ),
    Config2 = maybe_put(
        Config1,
        ?CONNECTIONS,
        [wrap_connection(Entry) || Entry <- maps:get(?CONNECTIONS, Config, [])]
    ),
    maybe_put(
        Config2,
        ?PIPELINES,
        [wrap_pipeline_for_storage(Entry) || Entry <- maps:get(?PIPELINES, Config, [])]
    );
prepare_config_for_storage(_Config) ->
    #{}.

wrap_tool_for_storage(Entry) ->
    case wrap_tool(Entry) of
        {ok, Wrapped} -> Wrapped;
        {error, _} -> Entry
    end.

wrap_pipeline_for_storage(Entry) ->
    case wrap_pipeline(Entry) of
        {ok, Wrapped} -> Wrapped;
        {error, _} -> Entry
    end.

normalize_entries(Entries) when is_list(Entries) ->
    [unwrap_union(Entry) || Entry <- Entries];
normalize_entries(_) ->
    [].

normalize_pipelines(Pipelines) when is_list(Pipelines) ->
    [Pipeline || {ok, Pipeline} <- [normalize_pipeline(Pipeline0) || Pipeline0 <- Pipelines]];
normalize_pipelines(_) ->
    [].

validate_pipelines(Pipelines) when is_list(Pipelines) ->
    validate_pipelines_loop(Pipelines);
validate_pipelines(_) ->
    {error, invalid_pipelines}.

validate_pipelines_loop([]) ->
    ok;
validate_pipelines_loop([Pipeline | Rest]) ->
    case normalize_pipeline(Pipeline) of
        {ok, _} -> validate_pipelines_loop(Rest);
        {error, _} = Error -> Error
    end.

normalize_pipeline(Pipeline0) when is_map(Pipeline0) ->
    Pipeline1 = unwrap_union(Pipeline0),
    case validate_pipeline_trigger(Pipeline1) of
        ok -> normalize_pipeline_steps(Pipeline1);
        {error, _} = Error -> Error
    end;
normalize_pipeline(_) ->
    {error, invalid_pipeline}.

normalize_pipeline_steps(Pipeline) ->
    case Pipeline of
        #{<<"steps">> := Steps} when is_list(Steps) ->
            case normalize_steps(Steps, 1, []) of
                {ok, NormalizedSteps} ->
                    {ok, Pipeline#{<<"steps">> => NormalizedSteps}};
                {error, _} = Error ->
                    Error
            end;
        #{} ->
            {ok, Pipeline}
    end.

validate_pipeline_trigger(Pipeline) ->
    case maps:get(<<"trigger">>, Pipeline, undefined) of
        #{<<"topic">> := Topic} when is_binary(Topic) ->
            case binary:longest_common_prefix([Topic, <<"$evt/">>]) of
                5 -> ok;
                _ -> {error, {invalid_trigger_topic, Topic}}
            end;
        #{<<"topic">> := _} ->
            {error, invalid_trigger_topic_type};
        _ ->
            ok
    end.

validate_key_expression(Expression) ->
    case emqx_variform:compile(Expression) of
        {ok, _Compiled} -> ok;
        {error, Reason} -> {error, {invalid_key_expression, Expression, Reason}}
    end.

normalize_steps([], _Index, Acc) ->
    {ok, lists:reverse(Acc)};
normalize_steps([Step0 | Rest], Index, Acc) when is_map(Step0) ->
    Step1 = unwrap_union(Step0),
    case normalize_step(Step1, Index) of
        {ok, Step} -> normalize_steps(Rest, Index + 1, [Step | Acc]);
        {error, _} = Error -> Error
    end;
normalize_steps([_ | _], Index, _Acc) ->
    {error, {invalid_step, Index}}.

normalize_step(#{<<"type">> := <<"llm_loop">>} = Step0, _Index) ->
    Step1 = name_value_entries_to_map(<<"input">>, Step0),
    Step2 = Step1#{<<"key_expression">> => step_key_expression(Step1)},
    case validate_key_expression(maps:get(<<"key_expression">>, Step2)) of
        ok -> {ok, decode_json_schema_field(<<"set_result_schema">>, Step2)};
        {error, _} = Error -> Error
    end;
normalize_step(#{<<"type">> := <<"break">>} = Step0, _Index) ->
    {ok, normalize_break_step(Step0)};
normalize_step(Step, _Index) ->
    {ok, name_value_entries_to_map(<<"args">>, Step)}.

step_key_expression(Step) ->
    maps:get(<<"key_expression">>, Step, ?DEFAULT_PIPELINE_KEY_EXPRESSION).

normalize_break_step(Step) ->
    Step.

name_value_entries_to_map(Field, Step) ->
    case maps:get(Field, Step, undefined) of
        Entries when is_list(Entries) ->
            Step#{Field => maps:from_list([name_value_entry_to_pair(E) || E <- Entries])};
        _ ->
            Step
    end.

name_value_entry_to_pair(#{<<"name">> := Name, <<"value">> := Value}) ->
    {Name, Value};
name_value_entry_to_pair(#{name := Name, value := Value}) ->
    {Name, Value}.

decode_json_schema_field(Field, Step) ->
    case maps:get(Field, Step, undefined) of
        Value when is_binary(Value) ->
            Step#{Field => emqx_agent_oai_tool_schema:json_schema_from_string(Value, [])};
        _ ->
            Step
    end.

unwrap_union(Map) when is_map(Map), map_size(Map) =:= 1 ->
    case maps:to_list(Map) of
        [{Key, Value}] when is_map(Value) ->
            case is_avro_record_name(Key) of
                true -> Value;
                false -> Map
            end;
        _ ->
            Map
    end;
unwrap_union(Value) ->
    Value.

is_avro_record_name(<<First, Rest/binary>>) when First >= $A, First =< $Z ->
    is_avro_record_name_tail(Rest);
is_avro_record_name(_) ->
    false.

is_avro_record_name_tail(<<>>) ->
    true;
is_avro_record_name_tail(<<Char, Rest/binary>>) when
    (Char >= $A andalso Char =< $Z) orelse
        (Char >= $a andalso Char =< $z) orelse
        (Char >= $0 andalso Char =< $9) orelse
        Char =:= $_
->
    is_avro_record_name_tail(Rest);
is_avro_record_name_tail(_) ->
    false.

avro_to_plain([{Key, _Value} | _] = Fields) when is_binary(Key) ->
    maps:from_list([{K, avro_to_plain(V)} || {K, V} <- Fields]);
avro_to_plain({avro_value, _Type, Value}) ->
    avro_to_plain(Value);
avro_to_plain(Values) when is_list(Values) ->
    [avro_to_plain(Value) || Value <- Values];
avro_to_plain(Value) ->
    Value.

put_entry_fields(Entry, Fields) when is_map(Entry), map_size(Entry) =:= 1 ->
    case maps:to_list(Entry) of
        [{Key, Value}] when is_binary(Key), is_map(Value) ->
            #{Key => put_entry_fields(Value, Fields)};
        _ ->
            put_fields(Entry, Fields)
    end;
put_entry_fields(Entry, Fields) ->
    put_fields(Entry, Fields).

put_fields(Entry, Fields) ->
    lists:foldl(fun({Key, Value}, Acc) -> Acc#{Key => Value} end, Entry, Fields).

wrap_tool(Entry0) ->
    Entry = unwrap_union(Entry0),
    Type = maps:get(?TOOL_TYPE, Entry, undefined),
    RecordName = tool_record_name(Type),
    case tool_record_exists(RecordName) of
        true -> {ok, #{RecordName => Entry}};
        false -> {error, unknown_type}
    end.

tool_record_exists(RecordName) when is_binary(RecordName) ->
    lists:member(RecordName, tool_record_names());
tool_record_exists(_) ->
    false.

tool_record_names() ->
    Schema = config_schema(),
    #{<<"type">> := #{<<"items">> := Items}} = field_schema(?TOOLS, Schema),
    [Name || #{<<"type">> := <<"record">>, <<"name">> := Name} <- Items].

field_schema(Name, #{<<"fields">> := Fields}) ->
    hd([Field || #{<<"name">> := FieldName} = Field <- Fields, FieldName =:= Name]).

read_config_schema() ->
    {ok, Bin} = read_config_schema_bin(),
    emqx_utils_json:decode(Bin).

read_config_schema_bin() ->
    File = filename:join(code:priv_dir(emqx_agent), "config_schema.avsc"),
    file:read_file(File).

tool_record_name(Type) when is_binary(Type) ->
    Parts = binary:split(Type, <<"__">>, [global]),
    iolist_to_binary(lists:join(<<"_">>, [camel_part(Part) || Part <- Parts]));
tool_record_name(Type) ->
    Type.

camel_part(Part) ->
    Words = binary:split(Part, <<"_">>, [global]),
    iolist_to_binary([capitalize_word(Word) || Word <- Words]).

capitalize_word(<<First, Rest/binary>>) ->
    <<(uppercase(First)), Rest/binary>>;
capitalize_word(<<>>) ->
    <<>>.

uppercase(Char) when Char >= $a, Char =< $z ->
    Char - 32;
uppercase(Char) ->
    Char.

wrap_connection(Entry0) ->
    Entry = unwrap_union(Entry0),
    case maps:get(?TOOL_TYPE, Entry, undefined) of
        <<"postgresql">> -> #{<<"ConnectionPostgresql">> => Entry};
        _ -> Entry0
    end.

wrap_pipeline(Entry0) ->
    case normalize_pipeline(Entry0) of
        {ok, Pipeline} -> {ok, prepare_pipeline_for_config(Pipeline)};
        {error, _} = Error -> Error
    end.

prepare_pipeline_for_config(#{<<"steps">> := Steps} = Pipeline) when is_list(Steps) ->
    Pipeline#{<<"steps">> => [wrap_pipeline_step(Step) || Step <- Steps]};
prepare_pipeline_for_config(Pipeline) ->
    Pipeline.

wrap_pipeline_step(Step0) ->
    Step1 = unwrap_union(Step0),
    Step = prepare_step_for_config(Step1),
    case pipeline_step_record_name(maps:get(?TOOL_TYPE, Step, undefined)) of
        RecordName when is_binary(RecordName) -> #{RecordName => Step};
        _ -> Step1
    end.

pipeline_step_record_name(Type) when is_binary(Type) ->
    <<"PipelineStep", (tool_record_name(Type))/binary>>;
pipeline_step_record_name(Type) ->
    Type.

prepare_step_for_config(#{<<"type">> := <<"call_tool">>, <<"args">> := Args} = Step) when
    is_map(Args)
->
    Step#{<<"args">> => map_to_name_value_entries(Args)};
prepare_step_for_config(#{<<"type">> := <<"llm_loop">>} = Step0) ->
    Step1 =
        case maps:get(<<"input">>, Step0, undefined) of
            Input when is_map(Input) -> Step0#{<<"input">> => map_to_name_value_entries(Input)};
            _ -> Step0
        end,
    case maps:get(<<"set_result_schema">>, Step1, undefined) of
        Schema when is_map(Schema) ->
            Step1#{<<"set_result_schema">> => emqx_utils_json:encode(Schema)};
        _ ->
            Step1
    end;
prepare_step_for_config(Step) ->
    Step.

map_to_name_value_entries(Map) ->
    [#{<<"name">> => Name, <<"value">> => Value} || {Name, Value} <- maps:to_list(Map)].

maybe_put(Map, _Key, []) ->
    Map;
maybe_put(Map, Key, Value) ->
    Map#{Key => Value}.

path_key(Key) when is_atom(Key) -> atom_to_binary(Key, utf8);
path_key(Key) -> Key.

find_entry(Pred, Entries) ->
    case lists:filter(Pred, Entries) of
        [Entry | _] -> {ok, Entry};
        [] -> {error, not_found}
    end.

replace_entry(Pred, Entry, Entries) ->
    replace_entry(Pred, Entry, Entries, []).

replace_entry(_Pred, _Entry, [], _Acc) ->
    {error, not_found};
replace_entry(Pred, Entry, [Head | Rest], Acc) ->
    case Pred(Head) of
        true -> {ok, lists:reverse(Acc) ++ [Entry | Rest]};
        false -> replace_entry(Pred, Entry, Rest, [Head | Acc])
    end.

remove_entry(Pred, Entries) ->
    remove_entry(Pred, Entries, []).

remove_entry(_Pred, [], _Acc) ->
    {error, not_found};
remove_entry(Pred, [Head | Rest], Acc) ->
    case Pred(Head) of
        true -> {ok, lists:reverse(Acc) ++ Rest};
        false -> remove_entry(Pred, Rest, [Head | Acc])
    end.
