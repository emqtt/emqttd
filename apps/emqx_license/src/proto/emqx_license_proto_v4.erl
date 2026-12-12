%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_license_proto_v4).

-behaviour(emqx_bpapi).

-include_lib("emqx/include/bpapi.hrl").

-export([introduced_in/0]).

-export([is_tps_supported/1]).

-define(TIMEOUT, 500).

introduced_in() ->
    "7.0.0".

%% Nobody needs to call this function. A node that supports this version reads
%% the TPS rows in the high-watermark table correctly, and the version check in
%% `emqx_license_session_hwm:is_tps_supported/0' is enough.
-spec is_tps_supported(node()) -> boolean().
is_tps_supported(Node) ->
    erpc:call(Node, emqx_license_session_hwm, is_tps_supported, [], ?TIMEOUT).
