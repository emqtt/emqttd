%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_pg_config).
-moduledoc "Validate the PostgreSQL plugin configuration.".
-behaviour(hocon_schema).
-include_lib("typerefl/include/types.hrl").
-include_lib("hocon/include/hoconsc.hrl").
-export([namespace/0, roots/0, fields/1, desc/1, parse/1]).

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

namespace() -> omp_pg.
roots() -> [config].
desc(_) -> undefined.

fields(config) ->
    [
        {enable, mk(boolean(), false)},
        {host, mk(binary(), <<"127.0.0.1">>)},
        {port, mk(range(1, 65535), 5432)},
        {database, mk(binary(), <<"mqtt">>)},
        {username, mk(binary(), <<"root">>)},
        {password, hoconsc:mk(binary(), #{default => <<"public">>, sensitive => true})},
        {ssl, hoconsc:mk(hoconsc:ref(emqx_schema, "ssl_client_opts"), #{})},
        {set_statement_timeout, mk(boolean(), true)}
    ] ++ emqx_omp_config:fields(config).

-doc "Validate limits and build the database connection options with secure TLS defaults.".
-spec parse(map()) -> emqx_omp_backend:config().
parse(Raw) ->
    Config0 = emqx_omp_config:parse(?MODULE, Raw),
    #{
        host := Host,
        port := Port,
        username := Username,
        password := Password,
        database := Database,
        ssl := SSL,
        query_timeout := Timeout
    } = Config0,
    %% Build the epgsql connection options.
    SSLMode =
        case SSL of
            #{enable := true} -> required;
            _ -> false
        end,
    ClientSSL =
        case SSL of
            #{server_name_indication := "auto"} -> SSL#{server_name_indication := Host};
            _ -> SSL
        end,
    Connection = #{
        host => binary_to_list(Host),
        port => Port,
        username => binary_to_list(Username),
        password => binary_to_list(Password),
        database => binary_to_list(Database),
        ssl => SSLMode,
        ssl_opts => emqx_tls_lib:to_client_opts(ClientSSL),
        timeout => Timeout
    },
    Config0#{
        connection => Connection,
        %% The server statement timeout ends slow statements, so the client waits as long.
        request_timeout => Timeout,
        instance => make_ref(),
        backend => emqx_omp_pg_backend,
        backend_id => postgresql
    }.

%%------------------------------------------------------------------------------
%% Private
%%------------------------------------------------------------------------------

mk(Type, Default) -> hoconsc:mk(Type, #{default => Default}).
