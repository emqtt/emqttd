%%--------------------------------------------------------------------
%% Copyright (c) 2024-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_cth_listener).

-export([with_tls12_chacha20_listener/2]).

with_tls12_chacha20_listener(Name, Fun) ->
    Port = emqx_common_test_helpers:select_free_port(ssl),
    Path = [listeners, ssl, Name],
    SSL = emqx:get_raw_config([listeners, ssl, default, <<"ssl_options">>]),
    Conf = #{
        <<"bind">> => iolist_to_binary(["127.0.0.1:", integer_to_list(Port)]),
        <<"ssl_options">> => SSL#{
            <<"versions">> => [<<"tlsv1.2">>],
            <<"ciphers">> => [
                <<"ECDHE-ECDSA-CHACHA20-POLY1305">>,
                <<"ECDHE-RSA-CHACHA20-POLY1305">>
            ]
        }
    },
    {ok, _} = emqx:update_config(Path, {create, Conf}),
    try
        Fun(Port)
    after
        {ok, _} = emqx_conf:tombstone(Path, #{override_to => cluster})
    end.
