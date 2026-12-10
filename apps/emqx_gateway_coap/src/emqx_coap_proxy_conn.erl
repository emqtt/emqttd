%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(emqx_coap_proxy_conn).

-behaviour(esockd_udp_proxy_connection).

-include("emqx_coap.hrl").

-export([initialize/1, find_or_create/4, get_connection_id/4, dispatch/3, close/2]).

%%--------------------------------------------------------------------
%% Callbacks
%%--------------------------------------------------------------------
initialize(_Opts) ->
    emqx_coap_frame:initial_parse_state(#{}).

find_or_create(ProxyCId, Transport, Peer, Opts) ->
    CId = logical_connection_id(ProxyCId),
    case emqx_gateway_cm_registry:lookup_channels(coap, CId) of
        [Pid] ->
            {ok, Pid};
        [] ->
            emqx_gateway_conn:start_link(Transport, Peer, Opts)
    end.

get_connection_id(_Transport, Peer, State, Data) ->
    {ParseState, BoundCId} = split_state(State),
    case parse_incoming(Data, [], ParseState) of
        {[Msg | _] = Packets, NState} ->
            case Msg of
                #coap_message{} ->
                    {CId, NBoundCId} = choose_cid(Msg, BoundCId, Peer),
                    {ok, proxy_connection_id(CId, Peer), Packets, merge_state(NState, NBoundCId)};
                _ ->
                    CId = route_cid(BoundCId, Peer),
                    {ok, proxy_connection_id(CId, Peer), Packets, merge_state(NState, BoundCId)}
            end;
        _Error ->
            invalid
    end.

peer_id(Peer) ->
    {peer, Peer}.

proxy_connection_id({peer, _} = CId, _Peer) ->
    CId;
proxy_connection_id(CId, Peer) ->
    %% esockd_udp_proxy_db:attach/2 stops the proxy already registered with the
    %% same ID.  Scope candidates by peer until the gateway connection validates
    %% the token and switches its persistent downlink socket.
    {coap_udp_proxy, Peer, CId}.

logical_connection_id({coap_udp_proxy, _Peer, CId}) ->
    CId;
logical_connection_id(CId) ->
    CId.

split_state(#{parse_state := ParseState, cid := BoundCId}) ->
    {ParseState, BoundCId};
split_state(#{parse_state := ParseState}) ->
    {ParseState, undefined};
split_state(ParseState) ->
    {ParseState, undefined}.

merge_state(ParseState, BoundCId) ->
    #{parse_state => ParseState, cid => BoundCId}.

route_cid(undefined, Peer) ->
    peer_id(Peer);
route_cid(BoundCId, _Peer) ->
    BoundCId.

choose_cid(Msg, BoundCId, Peer) ->
    URIQuery = emqx_coap_message:extract_uri_query(Msg),
    ReqClientId = normalize_clientid(extract_clientid(URIQuery)),
    select_cid(ReqClientId, BoundCId, Peer).

extract_clientid(URIQuery) ->
    case maps:find(<<"clientid">>, URIQuery) of
        {ok, ClientId} ->
            ClientId;
        error ->
            maps:get("clientid", URIQuery, undefined)
    end.

normalize_clientid(undefined) ->
    undefined;
normalize_clientid(ClientId) when is_binary(ClientId) ->
    ClientId;
normalize_clientid(ClientId) when is_list(ClientId) ->
    list_to_binary(ClientId);
normalize_clientid(_Other) ->
    undefined.

%% A UDP source stays with the first client ID it names for as long as its
%% proxy lives. esockd attaches the proxy to the channel of the ID returned
%% here and watches that channel, and the channel checks the request only
%% afterwards. So a later request that names another client ID must not move
%% the proxy: it goes to the bound channel, which refuses it.
select_cid(undefined, undefined, Peer) ->
    {peer_id(Peer), undefined};
select_cid(undefined, BoundCId, _Peer) ->
    {BoundCId, BoundCId};
select_cid(ReqClientId, undefined, _Peer) ->
    {ReqClientId, ReqClientId};
select_cid(_ReqClientId, BoundCId, _Peer) ->
    {BoundCId, BoundCId}.

dispatch(Pid, _State, Packet) ->
    erlang:send(Pid, Packet).

%% The proxy calls this from its own process, so `self()` is the proxy ID
%% that the connection holds in its socket. The connection ignores the close
%% of a proxy that is not its current downlink.
close(Pid, _State) ->
    erlang:send(Pid, {udp_proxy_closed, self()}),
    ok.

parse_incoming(<<>>, Packets, State) ->
    {Packets, State};
parse_incoming(Data, Packets, State) ->
    {ok, Packet, Rest, NParseState} = emqx_coap_frame:parse(Data, State),
    parse_incoming(Rest, [Packet | Packets], NParseState).
