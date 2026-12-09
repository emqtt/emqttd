%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_s3_client_http_SUITE).

-moduledoc """
Tests for the S3 HTTP client.

The cases do not use the network.
""".

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

all() ->
    emqx_common_test_helpers:all(?MODULE).

%%--------------------------------------------------------------------
%% Test cases
%%--------------------------------------------------------------------

-doc """
A host that idna rejects makes the request return an error.

hackney converts a non-ASCII host with idna, and idna exits for some names.
The exit must not leave the request function.
""".
t_bad_idn_host(_Config) ->
    Host = unicode:characters_to_binary([$b, 252 | "cher..example.com"]),
    Url = <<"http://", Host/binary, "/bucket/key">>,
    ?assertMatch(
        {error, {bad_label, _}},
        emqx_s3_client_http:request(
            Url, get, [], <<>>, 1000, #{reqopts => [{connect_timeout, 500}]}
        )
    ).
