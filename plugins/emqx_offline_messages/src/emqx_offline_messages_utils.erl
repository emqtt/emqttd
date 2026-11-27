%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_offline_messages_utils).

-export([
    fix_ssl_config/1,
    check_config/2,
    induce_subscriptions/1
]).

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-doc "Drop empty TLS file settings and disable TLS when it is not configured.".
-spec fix_ssl_config(map()) -> map().
fix_ssl_config(#{<<"ssl">> := SslConfig0} = RawConfig) ->
    SslConfig = maps:filter(
        fun
            (_K, <<>>) ->
                false;
            (_K, _V) ->
                true
        end,
        SslConfig0
    ),
    RawConfig#{<<"ssl">> => SslConfig};
fix_ssl_config(RawConfig) ->
    RawConfig#{<<"ssl">> => #{<<"enable">> => false}}.

-doc "Check a raw configuration against a schema module. Fail on an invalid configuration.".
-spec check_config(module(), map()) -> map().
check_config(Schema, ConfigRaw) ->
    case
        emqx_hocon:check(
            Schema,
            #{<<"config">> => ConfigRaw},
            #{atom_key => true}
        )
    of
        {ok, #{config := Config}} ->
            Config;
        {error, Reason} ->
            error({invalid_config, Reason})
    end.

-doc "Ask the calling channel to subscribe to the restored topics.".
-spec induce_subscriptions([{emqx_types:topic(), emqx_types:subopts()}]) -> ok.
induce_subscriptions([]) ->
    ok;
induce_subscriptions(Subscriptions) ->
    erlang:send(self(), {subscribe, Subscriptions}),
    ok.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

fix_ssl_config_removes_empty_files_test() ->
    Config0 = #{
        <<"ssl">> => #{
            <<"enable">> => true,
            <<"cacertfile">> => <<>>,
            <<"certfile">> => <<"/tmp/client.crt">>
        }
    },
    ?assertEqual(
        #{
            <<"ssl">> => #{
                <<"enable">> => true,
                <<"certfile">> => <<"/tmp/client.crt">>
            }
        },
        fix_ssl_config(Config0)
    ),
    ?assertEqual(
        #{<<"ssl">> => #{<<"enable">> => false}},
        fix_ssl_config(#{})
    ).

-endif.
