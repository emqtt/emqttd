%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% @doc Gateway Interface Module for HTTP-APIs
-module(emqx_gateway_http).

-include_lib("emqx_utils/include/emqx_http_api.hrl").
-include("emqx_gateway.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("emqx_auth/include/emqx_authn_chains.hrl").
-include_lib("emqx/include/emqx_config.hrl").

-define(AUTHN, ?EMQX_AUTHENTICATION_CONFIG_ROOT_NAME_ATOM).

-import(emqx_gateway_utils, [listener_id/3]).

%% Mgmt APIs - gateway
-export([gateways/1]).

%% Mgmt APIs
-export([
    add_listener/2,
    remove_listener/1,
    update_listener/2
]).

-export([
    authn/1,
    authn/2,
    add_authn/2,
    add_authn/3,
    update_authn/2,
    update_authn/3,
    remove_authn/1,
    remove_authn/2
]).

%% Mgmt APIs - clients
-export([
    lookup_client/3,
    kickout_client/2,
    list_client_subscriptions/2,
    client_subscribe/4,
    client_unsubscribe/3
]).

%% Utils for http, swagger, etc.
-export([
    return_http_error/2,
    with_gateway/2,
    with_authn/2,
    with_listener_authn/3,
    checks/2,
    reason2resp/1,
    reason2msg/1,
    sum_cluster_connections/1,
    filter/2,
    filter_listener/2
]).

%% RPC
-export([gateway_status/1, cluster_gateway_status/1]).

-type gateway_summary() ::
    #{
        name := binary(),
        status := running | stopped | unloaded,
        created_at => binary(),
        started_at => binary(),
        stopped_at => binary(),
        max_connections => integer(),
        current_connections => integer(),
        listeners => []
    }.

-elvis([
    {elvis_style, god_modules, disable},
    {elvis_style, no_nested_try_catch, disable},
    {elvis_style, invalid_dynamic_call, disable},
    {elvis_style, no_catch_expressions, disable}
]).

-define(DEFAULT_CALL_TIMEOUT, 15000).

%%--------------------------------------------------------------------
%% Mgmt APIs - gateway
%%--------------------------------------------------------------------

-spec gateways(Status :: all | running | stopped | unloaded) ->
    [gateway_summary()].
gateways(Status) ->
    Gateways = lists:map(
        fun({GwName, _}) ->
            case emqx_gateway:lookup(GwName) of
                undefined ->
                    #{name => GwName, status => unloaded};
                GwInfo = #{config := Config} ->
                    GwInfo0 = emqx_gateway_utils:unix_ts_to_rfc3339(
                        [created_at, started_at, stopped_at],
                        GwInfo
                    ),
                    GwInfo1 = maps:with(
                        [
                            name,
                            status,
                            created_at,
                            started_at,
                            stopped_at
                        ],
                        GwInfo0
                    ),
                    NodeStatus = cluster_gateway_status(GwName),
                    {MaxCons, CurrCons} = sum_cluster_connections(NodeStatus),
                    GwInfo1#{
                        max_connections => MaxCons,
                        current_connections => CurrCons,
                        listeners => get_listeners_status(GwName, Config),
                        node_status => NodeStatus
                    }
            end
        end,
        emqx_gateway_registry:list()
    ),
    case Status of
        all -> Gateways;
        _ -> [Gw || Gw = #{status := S} <- Gateways, S == Status]
    end.

gateway_status(GwName) ->
    case emqx_gateway:is_gateway_app_started() andalso emqx_gateway:lookup(GwName) of
        false ->
            #{node => node(), status => unloaded};
        undefined ->
            #{node => node(), status => unloaded};
        #{status := Status, config := Config} ->
            #{
                node => node(),
                status => Status,
                max_connections => max_connections_count(Config),
                current_connections => current_connections_count(GwName)
            }
    end.

cluster_gateway_status(GwName) ->
    Nodes = mria:running_nodes(),
    case emqx_gateway_http_proto_v1:get_cluster_status(Nodes, GwName) of
        {Results, []} ->
            Results;
        {_, _BadNodes} ->
            error(badrpc)
    end.

%% @private
max_connections_count(Config) ->
    MaxConnectionList = [
        maps:get(max_connections, ListenerConfig, 0)
     || {_Type, _Name, ListenerConfig} <- emqx_gateway_utils_conf:listener_configs(Config)
    ],
    MaxConnections = lists:foldl(
        fun(Max, Acc) -> emqx_gateway_utils:add_max_connections(Acc, Max) end,
        0,
        MaxConnectionList
    ),
    MaxConnections.

%% @private
current_connections_count(GwName) ->
    try
        InfoTab = emqx_gateway_cm:tabname(info, GwName),
        ets:info(InfoTab, size)
    catch
        _:_ ->
            0
    end.

%% @private
get_listeners_status(GwName, Config) ->
    lists:map(
        fun(
            #{
                listener_id := ListenerId,
                listener_type := {_, Type}
            } = ListenerRuntimeId
        ) ->
            #{
                id => ListenerId,
                type => Type,
                name => emqx_gateway_utils:listener_name_from_id(ListenerId),
                running => emqx_gateway_utils:is_listener_running(ListenerRuntimeId)
            }
        end,
        emqx_gateway_utils_conf:to_rt_listener_ids(GwName, Config)
    ).

%%--------------------------------------------------------------------
%% Mgmt APIs - listeners
%%--------------------------------------------------------------------

-spec add_listener(atom() | binary(), map()) -> {ok, map()}.
add_listener(ListenerId, NewConf0) ->
    {GwName, Type, Name} = emqx_gateway_utils:parse_listener_id(ListenerId),
    NewConf = maps:without(
        [
            <<"id">>,
            <<"name">>,
            <<"type">>,
            <<"running">>
        ],
        NewConf0
    ),
    confexp(emqx_gateway_conf:add_listener(GwName, {Type, Name}, NewConf)).

-spec update_listener(atom() | binary(), map()) -> {ok, map()}.
update_listener(ListenerId, NewConf0) ->
    {GwName, Type, Name} = emqx_gateway_utils:parse_listener_id(ListenerId),

    NewConf = maps:without(
        [
            <<"id">>,
            <<"name">>,
            <<"type">>,
            <<"running">>
        ],
        NewConf0
    ),
    confexp(emqx_gateway_conf:update_listener(GwName, {Type, Name}, NewConf)).

-spec remove_listener(binary()) -> ok.
remove_listener(ListenerId) ->
    {GwName, Type, Name} = emqx_gateway_utils:parse_listener_id(ListenerId),
    confexp(emqx_gateway_conf:remove_listener(GwName, {Type, Name})).

-spec authn(gateway_name()) -> map().
authn(GwName) ->
    %% XXX: Need append chain-nanme, authenticator-id?
    Path = [gateway, GwName, ?AUTHN],
    ChainName = emqx_gateway_utils:global_chain(GwName),
    wrap_chain_name(
        ChainName,
        emqx_utils:redact(emqx_utils_maps:jsonable_map(emqx:get_raw_config(Path)))
    ).

-spec authn(gateway_name(), binary()) -> map().
authn(GwName, ListenerId) ->
    {_, Type, Name} = emqx_gateway_utils:parse_listener_id(ListenerId),
    Path = [gateway, GwName, listeners, Type, Name, ?AUTHN],
    %% Read the config first: it raises `config_not_found` for a listener that is not configured,
    %% so the chain name below is built only for a configured listener.
    Conf = emqx:get_raw_config(Path),
    ChainName = emqx_gateway_utils:listener_chain(GwName, Type, Name),
    wrap_chain_name(ChainName, emqx_utils:redact(emqx_utils_maps:jsonable_map(Conf))).

wrap_chain_name(ChainName, Conf) ->
    case emqx_authn_chains:list_authenticators(ChainName) of
        {ok, [#{id := Id} | _]} ->
            Conf#{chain_name => ChainName, id => Id};
        _ ->
            Conf
    end.

-spec add_authn(gateway_name(), map()) -> {ok, map()}.
add_authn(GwName, AuthConf) ->
    confexp(emqx_gateway_conf:add_authn(GwName, AuthConf)).

-spec add_authn(gateway_name(), binary(), map()) -> {ok, map()}.
add_authn(GwName, ListenerId, AuthConf) ->
    {_, LType, LName} = emqx_gateway_utils:parse_listener_id(ListenerId),
    confexp(emqx_gateway_conf:add_authn(GwName, {LType, LName}, AuthConf)).

-spec update_authn(gateway_name(), map()) -> {ok, map()}.
update_authn(GwName, AuthConf) ->
    confexp(emqx_gateway_conf:update_authn(GwName, AuthConf)).

-spec update_authn(gateway_name(), binary(), map()) -> {ok, map()}.
update_authn(GwName, ListenerId, AuthConf) ->
    {_, LType, LName} = emqx_gateway_utils:parse_listener_id(ListenerId),
    confexp(emqx_gateway_conf:update_authn(GwName, {LType, LName}, AuthConf)).

-spec remove_authn(gateway_name()) -> ok.
remove_authn(GwName) ->
    confexp(emqx_gateway_conf:remove_authn(GwName)).

-spec remove_authn(gateway_name(), binary()) -> ok.
remove_authn(GwName, ListenerId) ->
    {_, LType, LName} = emqx_gateway_utils:parse_listener_id(ListenerId),
    confexp(emqx_gateway_conf:remove_authn(GwName, {LType, LName})).

confexp(ok) -> ok;
confexp({ok, Res}) -> {ok, Res};
confexp({error, Reason}) -> error(Reason).

%%--------------------------------------------------------------------
%% Mgmt APIs - clients
%%--------------------------------------------------------------------

-spec lookup_client(
    gateway_name(),
    emqx_types:clientid(),
    {module(), atom()}
) -> list().
lookup_client(GwName, ClientId, {M, F}) ->
    [
        begin
            Info = emqx_gateway_cm:get_chan_info(GwName, ClientId, Pid),
            Stats = emqx_gateway_cm:get_chan_stats(GwName, ClientId, Pid),
            erlang:apply(M, F, [{{ClientId, Pid}, Info, Stats}])
        end
     || Pid <- emqx_gateway_cm:lookup_by_clientid(GwName, ClientId)
    ].

-spec kickout_client(gateway_name(), emqx_types:clientid()) ->
    {error, any()}
    | ok.
kickout_client(GwName, ClientId) ->
    Results = [
        emqx_gateway_cm:kick_session(GwName, ClientId, Pid)
     || Pid <- emqx_gateway_cm:lookup_by_clientid(GwName, ClientId)
    ],
    IsOk = lists:any(fun(Item) -> Item =:= ok end, Results),
    case {IsOk, Results} of
        {true, _} -> ok;
        {_, []} -> {error, not_found};
        {false, _} -> lists:last(Results)
    end.

-spec list_client_subscriptions(gateway_name(), emqx_types:clientid()) ->
    {error, any()}
    | {ok, list()}.
list_client_subscriptions(GwName, ClientId) ->
    case client_call(GwName, ClientId, subscriptions) of
        {error, Reason} ->
            {error, Reason};
        {ok, Subs} ->
            {ok,
                lists:map(
                    fun({Topic, SubOpts}) ->
                        Topic1 = emqx_topic:maybe_format_share(Topic),
                        SubOpts#{topic => Topic1}
                    end,
                    Subs
                )}
    end.

-spec client_subscribe(
    gateway_name(),
    emqx_types:clientid(),
    emqx_types:topic(),
    emqx_types:subopts()
) ->
    {error, any()}
    | {ok, {emqx_types:topic(), emqx_types:subopts()}}.
client_subscribe(GwName, ClientId, Topic, SubOpts) ->
    client_call(GwName, ClientId, {subscribe, Topic, SubOpts}).

-spec client_unsubscribe(
    gateway_name(),
    emqx_types:clientid(),
    emqx_types:topic()
) ->
    {error, any()}
    | ok.
client_unsubscribe(GwName, ClientId, Topic) ->
    client_call(GwName, ClientId, {unsubscribe, Topic}).

client_call(GwName, ClientId, Req) ->
    try
        emqx_gateway_cm:call(
            GwName,
            ClientId,
            Req,
            ?DEFAULT_CALL_TIMEOUT
        )
    of
        undefined ->
            {error, not_found};
        ignored ->
            {error, ignored};
        Res ->
            Res
    catch
        throw:noproc ->
            {error, not_found};
        throw:{badrpc, Reason} ->
            {error, {badrpc, Reason}}
    end.

%%--------------------------------------------------------------------
%% Utils
%%--------------------------------------------------------------------

-spec reason2resp({atom(), map()} | any()) -> binary() | any().
reason2resp(R) ->
    case reason2msg(R) of
        error ->
            return_http_error(500, R);
        Msg ->
            return_http_error(400, Msg)
    end.

-spec return_http_error(integer(), any()) -> {integer(), atom(), binary()}.
return_http_error(Code, Msg) ->
    {Code, codestr(Code), emqx_gateway_utils:stringfy(Msg)}.

-spec reason2msg({atom(), map()} | any()) -> error | map() | string().
reason2msg({badconf, #{key := Key, value := Value, reason := Reason}}) ->
    NValue =
        case emqx_utils_json:safe_encode(Value) of
            {ok, Str} -> Str;
            {error, _} -> emqx_gateway_utils:stringfy(Value)
        end,
    fmtstr(
        "Bad config value '~s' for '~s', reason: ~s",
        [NValue, Key, emqx_gateway_utils:stringfy(Reason)]
    );
reason2msg(
    {badres, #{
        resource := gateway,
        gateway := GwName,
        reason := not_found
    }}
) ->
    fmtstr("The ~s gateway is unloaded", [GwName]);
reason2msg(
    {badres, #{
        resource := gateway,
        gateway := GwName,
        reason := already_exist
    }}
) ->
    fmtstr("The ~s gateway already loaded", [GwName]);
reason2msg(
    {badres, #{
        resource := listener,
        listener := {GwName, LType, LName},
        reason := not_found
    }}
) ->
    fmtstr("Listener ~s not found", [listener_id(GwName, LType, LName)]);
reason2msg(
    {badres, #{
        resource := listener,
        listener := {GwName, LType, LName},
        reason := already_exist
    }}
) ->
    fmtstr(
        "The listener ~s of ~s already exist",
        [listener_id(GwName, LType, LName), GwName]
    );
reason2msg(
    {badres, #{
        resource := authn,
        gateway := GwName,
        reason := not_found
    }}
) ->
    fmtstr("The authentication not found on ~s", [GwName]);
reason2msg(
    {badres, #{
        resource := authn,
        gateway := GwName,
        reason := already_exist
    }}
) ->
    fmtstr("The authentication already exist on ~s", [GwName]);
reason2msg(
    {badres, #{
        resource := listener_authn,
        listener := {GwName, LType, LName},
        reason := not_found
    }}
) ->
    fmtstr(
        "The authentication not found on ~s",
        [listener_id(GwName, LType, LName)]
    );
reason2msg(
    {badres, #{
        resource := listener_authn,
        listener := {GwName, LType, LName},
        reason := already_exist
    }}
) ->
    fmtstr(
        "The authentication already exist on ~s",
        [listener_id(GwName, LType, LName)]
    );
reason2msg({bad_ssl_config, Reason}) ->
    fmtstr("Bad TLS configuration: ~0p", [Reason]);
reason2msg({listener_name_invalid_chars, Message}) ->
    Message;
reason2msg({listener_name_too_long, Message}) ->
    Message;
reason2msg(
    {#{roots := [{gateway, _}]}, [_ | _]} = Error
) ->
    Bin = emqx_utils:readable_error_msg(Error),
    <<"Invalid configurations: ", Bin/binary>>;
reason2msg(#{kind := validation_error} = Error) ->
    Error;
reason2msg(_) ->
    error.

codestr(400) -> 'BAD_REQUEST';
codestr(404) -> 'RESOURCE_NOT_FOUND';
codestr(405) -> 'METHOD_NOT_ALLOWED';
codestr(409) -> 'NOT_SUPPORT';
codestr(500) -> 'UNKNOWN_ERROR';
codestr(501) -> 'NOT_IMPLEMENTED'.

fmtstr(Fmt, Args) ->
    lists:flatten(io_lib:format(Fmt, Args)).

-spec with_authn(atom(), function()) -> any().
with_authn(GwName0, Fun) ->
    with_gateway(GwName0, fun(GwName, _GwConf) ->
        Authn = emqx_gateway_http:authn(GwName),
        Fun(GwName, Authn)
    end).

-spec with_listener_authn(atom(), binary(), function()) -> any().
with_listener_authn(GwName0, Id, Fun) ->
    with_gateway(GwName0, fun(GwName, _GwConf) ->
        Authn = emqx_gateway_http:authn(GwName, Id),
        Fun(GwName, Authn)
    end).

-spec with_gateway(atom(), function()) -> any().
with_gateway(GwName, Fun) ->
    try
        case emqx_gateway:lookup(GwName) of
            undefined ->
                return_http_error(404, "Gateway not loaded");
            Gateway ->
                Fun(GwName, Gateway)
        end
    catch
        error:badname ->
            return_http_error(404, "Bad gateway name");
        %% Exceptions from: checks/2
        error:{miss_param, K} ->
            return_http_error(400, [K, " is required"]);
        %% Exceptions from emqx_gateway_utils:parse_listener_id/1
        error:{invalid_listener_id, Id} ->
            return_http_error(404, ["Listener not found: ", Id]);
        %% Exceptions from emqx:get_config/1
        error:{config_not_found, Path0} ->
            Path = lists:concat(
                lists:join(".", lists:map(fun to_list/1, Path0))
            ),
            return_http_error(404, "Resource not found. path: " ++ Path);
        error:{badmatch, {error, einval}} ->
            return_http_error(400, "Invalid bind address");
        error:{badauth, Reason} ->
            Reason1 = emqx_gateway_utils:stringfy(Reason),
            return_http_error(400, ["Bad authentication config: ", Reason1]);
        Class:Reason:Stk ->
            ?SLOG(error, #{
                msg => "uncaught_exception",
                exception => Class,
                reason => Reason,
                stacktrace => Stk
            }),
            reason2resp(Reason)
    end.

-spec checks(list(), map()) -> ok.
checks([], _) ->
    ok;
checks([K | Ks], Map) ->
    case maps:is_key(K, Map) of
        true -> checks(Ks, Map);
        false -> error({miss_param, K})
    end.

to_list(A) when is_atom(A) ->
    atom_to_list(A);
to_list(B) when is_binary(B) ->
    binary_to_list(B).

sum_cluster_connections(List) ->
    sum_cluster_connections(List, 0, 0).

parse_namespace(#{query_string := QueryString} = Req) ->
    ActorNamespace = emqx_dashboard:get_namespace(Req),
    case maps:get(<<"ns">>, QueryString, ActorNamespace) of
        QSNamespace when QSNamespace /= ActorNamespace andalso ActorNamespace /= ?global_ns ->
            {error, not_authorized};
        QSNamespace ->
            {ok, QSNamespace}
    end.

resolve_namespace(Req, _Meta) ->
    case parse_namespace(Req) of
        {ok, Namespace} ->
            {ok, Req#{resolved_ns => Namespace}};
        {error, not_authorized} ->
            ?FORBIDDEN(<<"User not authorized to operate on requested namespace">>)
    end.

%% Uncomment when we decide to support namespaces in gateway
%% validate_managed_namespace(#{resolved_ns := ?global_ns} = Req, _Meta) ->
%%     {ok, Req};
%% validate_managed_namespace(#{resolved_ns := Namespace} = Req, _Meta) ->
%%     Res = emqx_hooks:run_fold('namespace.resource_pre_create', [#{namespace => Namespace}], #{
%%         exists => false
%%     }),
%%     case Res of
%%         #{exists := false} ->
%%             ?BAD_REQUEST(<<"Managed namespace not found">>);
%%         #{exists := true} ->
%%             {ok, Req}
%%     end.

add_gateway_authn(Req, _Meta) ->
    #{bindings := #{name := Name}} = Req,
    with_authn(Name, fun(GwName, Gw) -> {ok, Req#{gateway_name => GwName, gateway => Gw}} end).

add_gateway_listener_authn(Req, _Meta) ->
    #{bindings := #{name := Name, id := Id}} = Req,
    with_listener_authn(Name, Id, fun(GwName, Gw) ->
        {ok, Req#{gateway_name => GwName, gateway => Gw}}
    end).

%% For now, we only support global namespace for gateway.  We may remove this filter once
%% we decide to add support.
validate_global_namespace(Req, _Meta) ->
    case Req of
        #{resolved_ns := ?global_ns} ->
            {ok, Req};
        #{resolved_ns := Namespace} when is_binary(Namespace) ->
            ?FORBIDDEN(<<"User not authorized to operate on requested namespace">>)
    end.

filter(Req0, Meta) ->
    maybe
        {ok, Req1} ?= resolve_namespace(Req0, Meta),
        {ok, Req2} ?= validate_global_namespace(Req1, Meta),
        %% Uncomment when we decide to support namespaces in gateway
        %% {ok, Req3} ?= validate_managed_namespace(Req2, Meta),
        %% add_gateway_authn(Req3, Meta)
        add_gateway_authn(Req2, Meta)
    end.

filter_listener(Req0, Meta) ->
    maybe
        {ok, Req1} ?= resolve_namespace(Req0, Meta),
        {ok, Req2} ?= validate_global_namespace(Req1, Meta),
        %% Uncomment when we decide to support namespaces in gateway
        %% {ok, Req3} ?= validate_managed_namespace(Req2, Meta),
        %% add_gateway_listener_authn(Req3, Meta)
        add_gateway_listener_authn(Req2, Meta)
    end.

%%--------------------------------------------------------------------
%% Internal funcs

sum_cluster_connections(
    [#{max_connections := Max, current_connections := Current} | T], MaxAcc, CurrAcc
) ->
    NMaxAcc = emqx_gateway_utils:add_max_connections(MaxAcc, Max),
    sum_cluster_connections(T, NMaxAcc, Current + CurrAcc);
sum_cluster_connections([_ | T], MaxAcc, CurrAcc) ->
    sum_cluster_connections(T, MaxAcc, CurrAcc);
sum_cluster_connections([], MaxAcc, CurrAcc) ->
    {MaxAcc, CurrAcc}.
