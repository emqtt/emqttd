%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_s3_client_http_tests).

-include_lib("eunit/include/eunit.hrl").

%% A host that idna rejects makes the request return an error.
%%
%% hackney converts a non-ASCII host with idna, and idna exits for some names.
%% The exit must not leave the request function.
bad_idn_host_test() ->
    Host = unicode:characters_to_binary([$b, 252 | "cher..example.com"]),
    Url = <<"http://", Host/binary, "/bucket/key">>,
    ?assertMatch(
        {error, {bad_label, _}},
        emqx_s3_client_http:request(
            Url, get, [], <<>>, 1000, #{reqopts => [{connect_timeout, 500}]}
        )
    ).
