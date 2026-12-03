%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_coap_proxy_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include("emqx_coap.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("common_test/include/ct.hrl").

all() ->
    emqx_common_test_helpers:all(?MODULE).

-doc "Frame errors and ignored messages retain the bound peer-scoped proxy ID.".
t_proxy_conn_bound_error_routing(_) ->
    Peer = {{127, 0, 0, 1}, 5683},
    ClientId = <<"client1">>,
    State = #{parse_state => emqx_coap_proxy_conn:initialize([]), cid => ClientId},
    BadOption = #coap_message{type = con, method = get, id = 402, options = #{9 => <<1>>}},
    Packets = [
        <<1:2, 0:2, 9:4, 0:3, 1:5, 400:16>>,
        <<2:2, 0:2, 0:4, 0:3, 1:5, 403:16>>,
        emqx_coap_frame:serialize_pkt(BadOption, emqx_coap_frame:serialize_opts())
    ],
    lists:foreach(
        fun(Packet) ->
            ?assertMatch(
                {ok, {coap_udp_proxy, Peer, ClientId}, [_], _},
                emqx_coap_proxy_conn:get_connection_id(undefined, Peer, State, Packet)
            )
        end,
        Packets
    ).

t_proxy_conn_format_error_con(_) ->
    State = emqx_coap_proxy_conn:initialize([]),
    Packet = <<1:2, 0:2, 9:4, 0:3, 1:5, 400:16>>,
    {ok, {peer, _}, [{coap_format_error, con, 400, _}], _} =
        emqx_coap_proxy_conn:get_connection_id(undefined, {{127, 0, 0, 1}, 5683}, State, Packet),
    ok.

t_proxy_conn_format_error_non(_) ->
    State = emqx_coap_proxy_conn:initialize([]),
    Packet = <<1:2, 1:2, 9:4, 0:3, 1:5, 401:16>>,
    {ok, {peer, _}, [{coap_format_error, non, 401, _}], _} =
        emqx_coap_proxy_conn:get_connection_id(undefined, {{127, 0, 0, 1}, 5683}, State, Packet),
    ok.

t_proxy_conn_request_error(_) ->
    State = emqx_coap_proxy_conn:initialize([]),
    Msg = #coap_message{
        type = con,
        method = get,
        id = 402,
        options = #{9 => <<1>>}
    },
    Packet = emqx_coap_frame:serialize_pkt(Msg, emqx_coap_frame:serialize_opts()),
    {ok, {peer, _}, [{coap_request_error, #coap_message{id = 402}, {error, bad_option}}], _} =
        emqx_coap_proxy_conn:get_connection_id(undefined, {{127, 0, 0, 1}, 5683}, State, Packet),
    ok.

t_proxy_conn_ignore(_) ->
    State = emqx_coap_proxy_conn:initialize([]),
    Packet = <<2:2, 0:2, 0:4, 0:3, 1:5, 403:16>>,
    {ok, {peer, _}, [{coap_ignore, _}], _} =
        emqx_coap_proxy_conn:get_connection_id(undefined, {{127, 0, 0, 1}, 5683}, State, Packet),
    ok.

t_proxy_conn_paths(_) ->
    State = emqx_coap_frame:initial_parse_state(#{}),
    ?assertEqual(invalid, emqx_coap_proxy_conn:get_connection_id(dummy, dummy, State, <<>>)),
    Msg = #coap_message{
        type = con,
        method = post,
        id = 1,
        options = #{uri_path => [<<"mqtt">>, <<"connection">>]}
    },
    Bin = emqx_coap_frame:serialize_pkt(Msg, emqx_coap_frame:serialize_opts()),
    {ok, {peer, _}, [#coap_message{type = con, method = post, id = 1}], _} =
        emqx_coap_proxy_conn:get_connection_id(dummy, dummy, State, Bin),
    ok.

t_proxy_conn_reuse_bound_clientid_when_missing(_) ->
    Peer = {{127, 0, 0, 1}, 5683},
    State0 = emqx_coap_proxy_conn:initialize([]),
    Msg1 = #coap_message{
        type = con,
        method = post,
        id = 11,
        options = #{
            uri_path => [<<"mqtt">>, <<"connection">>],
            uri_query => #{<<"clientid">> => <<"client1">>}
        }
    },
    Bin1 = emqx_coap_frame:serialize_pkt(Msg1, emqx_coap_frame:serialize_opts()),
    {ok, {coap_udp_proxy, Peer, <<"client1">>}, [_], State1} =
        emqx_coap_proxy_conn:get_connection_id(dummy, Peer, State0, Bin1),

    Msg2 = #coap_message{
        type = con,
        method = post,
        id = 12,
        options = #{
            uri_path => [<<"mqtt">>, <<"connection">>],
            uri_query => #{<<"username">> => <<"admin">>}
        }
    },
    Bin2 = emqx_coap_frame:serialize_pkt(Msg2, emqx_coap_frame:serialize_opts()),
    {ok, {coap_udp_proxy, Peer, <<"client1">>}, [_], _State2} =
        emqx_coap_proxy_conn:get_connection_id(dummy, Peer, State1, Bin2),
    ok.

t_proxy_conn_keep_bound_clientid_on_different_clientid(_) ->
    Peer = {{127, 0, 0, 1}, 5683},
    State0 = emqx_coap_proxy_conn:initialize([]),
    Msg1 = #coap_message{
        type = con,
        method = post,
        id = 21,
        options = #{
            uri_path => [<<"mqtt">>, <<"connection">>],
            uri_query => #{<<"clientid">> => <<"client1">>}
        }
    },
    Bin1 = emqx_coap_frame:serialize_pkt(Msg1, emqx_coap_frame:serialize_opts()),
    {ok, {coap_udp_proxy, Peer, <<"client1">>}, [_], State1} =
        emqx_coap_proxy_conn:get_connection_id(dummy, Peer, State0, Bin1),

    Msg2 = #coap_message{
        type = con,
        method = post,
        id = 22,
        options = #{
            uri_path => [<<"mqtt">>, <<"connection">>],
            uri_query => #{<<"clientid">> => <<"client2">>}
        }
    },
    Bin2 = emqx_coap_frame:serialize_pkt(Msg2, emqx_coap_frame:serialize_opts()),
    {ok, {coap_udp_proxy, Peer, <<"client1">>}, [_], _State2} =
        emqx_coap_proxy_conn:get_connection_id(dummy, Peer, State1, Bin2),
    ok.

t_proxy_conn_scopes_clientid_by_peer(_) ->
    Peer1 = {{127, 0, 0, 1}, 10001},
    Peer2 = {{127, 0, 0, 1}, 10002},
    Msg = #coap_message{
        type = con,
        method = post,
        id = 1,
        options = #{
            uri_path => [<<"mqtt">>, <<"connection">>],
            uri_query => #{<<"clientid">> => <<"client1">>}
        }
    },
    Bin = emqx_coap_frame:serialize_pkt(Msg, emqx_coap_frame:serialize_opts()),
    State1 = emqx_coap_proxy_conn:initialize([]),
    State2 = emqx_coap_proxy_conn:initialize([]),
    {ok, ProxyCId1, [_], _} =
        emqx_coap_proxy_conn:get_connection_id(dummy, Peer1, State1, Bin),
    {ok, ProxyCId2, [_], _} =
        emqx_coap_proxy_conn:get_connection_id(dummy, Peer2, State2, Bin),
    ?assertEqual({coap_udp_proxy, Peer1, <<"client1">>}, ProxyCId1),
    ?assertEqual({coap_udp_proxy, Peer2, <<"client1">>}, ProxyCId2),
    ?assertNotEqual(ProxyCId1, ProxyCId2).
