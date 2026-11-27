%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_redis_config).
-moduledoc "Redis connection configuration for the shared offline message runtime.".
-behaviour(hocon_schema).
-include_lib("typerefl/include/types.hrl").
-include_lib("hocon/include/hoconsc.hrl").
-export([namespace/0, roots/0, fields/1, desc/1, parse/1]).

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

namespace() -> omp_redis.
roots() -> [config].
desc(_) -> undefined.

fields(config) ->
    [
        {enable, mk(boolean(), false)},
        {redis_type, mk(hoconsc:enum([single, sentinel, cluster]), single)},
        {servers, mk(binary(), <<"127.0.0.1:6379">>)},
        {sentinel, mk(binary(), <<>>)},
        {sentinel_username, mk(binary(), <<>>)},
        {sentinel_password, hoconsc:mk(binary(), #{default => <<>>, sensitive => true})},
        {database, mk(non_neg_integer(), 0)},
        {username, mk(binary(), <<>>)},
        {password, hoconsc:mk(binary(), #{default => <<>>, sensitive => true})},
        {ssl, hoconsc:mk(hoconsc:ref(emqx_schema, "ssl_client_opts"), #{})}
    ] ++ emqx_omp_config:fields(config).

-doc "Validate the configuration and build the Redis connection options.".
-spec parse(map()) -> emqx_omp_backend:config().
parse(Raw) ->
    Config = emqx_omp_config:parse(?MODULE, Raw),
    #{query_timeout := Timeout} = Config,
    Config#{
        connection => connection(Config),
        request_timeout => Timeout,
        backend => emqx_omp_redis_backend,
        backend_id => redis,
        instance => make_ref()
    }.

%%------------------------------------------------------------------------------
%% Private
%%------------------------------------------------------------------------------

mk(Type, Default) -> hoconsc:mk(Type, #{default => Default}).

-doc "Build the connection options shared by `eredis` and `eredis_cluster`.".
connection(
    #{
        redis_type := Type,
        servers := Servers,
        database := Database,
        username := Username,
        password := Password,
        ssl := SSL0,
        query_timeout := Timeout
    } = Config
) ->
    %% With `auto`, TLS uses the host name of each connection, also for every cluster node.
    SSL =
        case SSL0 of
            #{server_name_indication := "auto"} -> maps:remove(server_name_indication, SSL0);
            _ -> SSL0
        end,
    TLS =
        case SSL of
            #{enable := true} -> [{ssl, true}, {ssl_options, emqx_tls_lib:to_client_opts(SSL)}];
            _ -> [{ssl, false}]
        end,
    Common = #{
        type => Type,
        servers => [
            {Host, Port}
         || #{hostname := Host, port := Port} <- emqx_schema:parse_servers(
                Servers, #{default_port => 6379}
            )
        ],
        username => undefined_if_empty(Username),
        password => Password,
        connect_timeout => Timeout,
        options => TLS
    },
    case Type of
        single ->
            Common#{database => Database};
        cluster ->
            Common;
        sentinel ->
            #{sentinel := Sentinel, sentinel_username := SentinelUser} = Config,
            #{sentinel_password := SentinelPassword} = Config,
            true = Sentinel =/= <<>>,
            Common#{
                database => Database,
                sentinel => binary_to_list(Sentinel),
                sentinel_username => undefined_if_empty(SentinelUser),
                sentinel_password => SentinelPassword
            }
    end.

undefined_if_empty(<<>>) -> undefined;
undefined_if_empty(Value) -> Value.
