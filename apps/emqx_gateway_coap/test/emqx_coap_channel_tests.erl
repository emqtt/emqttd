%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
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

-module(emqx_coap_channel_tests).

-include_lib("eunit/include/eunit.hrl").
-include("emqx_coap.hrl").

sock_closed_cleanup_uses_keepalive_interval_test() ->
    ok = meck:new(emqx_utils, [passthrough]),
    ok = meck:new(emqx_keepalive, [passthrough]),
    try
        meck:expect(emqx_utils, start_timer, fun(Time, Msg) ->
            %% Do not schedule a real timer here: leaked timeout messages can pollute
            %% subsequent EUnit tests that reuse the same worker process.
            {mock_timer_ref, Time, Msg}
        end),
        Keepalive = keepalive_ref,
        Expected = 30000,
        meck:expect(emqx_keepalive, info, fun(check_interval, keepalive_ref) -> Expected end),
        Channel = {channel, #{}, #{}, #{}, undefined, Keepalive, #{}, true, connected, undefined},
        {ok, _Channel2} = emqx_coap_channel:handle_info({sock_closed, closed}, Channel),
        ?assert(meck:called(emqx_utils, start_timer, [Expected, sock_closed_takeover_cleanup]))
    after
        meck:unload(emqx_keepalive),
        meck:unload(emqx_utils)
    end.

-define(LISTENER, <<"coap:dtls:default">>).

%% Client info of a channel that was just created for a new connection.
fresh_clientinfo() ->
    #{
        zone => default,
        listener => ?LISTENER,
        protocol => coap,
        peerhost => {10, 0, 0, 2},
        peername => {{10, 0, 0, 2}, 40002},
        sockport => 5684,
        clientid => <<"random-id">>,
        username => undefined,
        is_bridge => false,
        is_superuser => false,
        enable_authn => true,
        mountpoint => <<>>
    }.

%% Client info that the token check returns for the session to resume.
resume_clientinfo() ->
    #{
        zone => default,
        listener => ?LISTENER,
        protocol => coap,
        peerhost => {10, 0, 0, 1},
        peername => {{10, 0, 0, 1}, 40001},
        sockport => 5684,
        clientid => <<"client1">>,
        username => <<"user1">>,
        is_bridge => false,
        is_superuser => false,
        enable_authn => true,
        mountpoint => <<"mp/user1/">>,
        auth_expire_at => 1000,
        acl => #{rules => #{pub => [<<"t/user1/#">>]}},
        client_attrs => #{<<"group">> => <<"g1">>}
    }.

merge(ClientInfo0, ResumeClientInfo) ->
    emqx_coap_channel:merge_takeover_clientinfo(<<"client1">>, ClientInfo0, ResumeClientInfo).

takeover_in_fresh_channel_test() ->
    Resume = resume_clientinfo(),
    Fresh = fresh_clientinfo(),
    Result = merge(Fresh, Resume),
    ?assertEqual(<<"client1">>, maps:get(clientid, Result)),
    lists:foreach(
        fun(Key) ->
            ?assertEqual({Key, maps:get(Key, Resume)}, {Key, maps:get(Key, Result, missing)})
        end,
        [acl, client_attrs, username, is_superuser, auth_expire_at, mountpoint, enable_authn]
    ),
    lists:foreach(
        fun(Key) ->
            ?assertEqual({Key, maps:get(Key, Fresh)}, {Key, maps:get(Key, Result, missing)})
        end,
        [peerhost, peername, sockport, listener, protocol, zone]
    ).

%% The result does not depend on what the receiving channel holds besides its
%% connection keys.
keys_of_the_receiving_channel_are_not_kept_test() ->
    Other = (fresh_clientinfo())#{
        clientid => <<"client2">>,
        username => <<"user2">>,
        password => <<"secret2">>,
        acl => #{rules => #{pub => [<<"t/user2/#">>]}},
        client_attrs => #{<<"group">> => <<"g2">>}
    },
    Resume = maps:without([acl, client_attrs], resume_clientinfo()),
    Result = merge(Other, Resume),
    ?assertEqual(<<"client1">>, maps:get(clientid, Result)),
    ?assertEqual(<<"user1">>, maps:get(username, Result)),
    ?assertNot(maps:is_key(password, Result)),
    ?assertNot(maps:is_key(acl, Result)),
    ?assertNot(maps:is_key(client_attrs, Result)).

peercert_infos_follow_the_receiving_connection_test() ->
    Resume = (resume_clientinfo())#{dn => <<"CN=client1">>, cn => <<"client1">>},
    Result1 = merge(fresh_clientinfo(), Resume),
    ?assertNot(maps:is_key(dn, Result1)),
    ?assertNot(maps:is_key(cn, Result1)),
    Fresh = (fresh_clientinfo())#{dn => <<"CN=other">>, cn => <<"other">>},
    Result2 = merge(Fresh, Resume),
    ?assertEqual(<<"CN=other">>, maps:get(dn, Result2)),
    ?assertEqual(<<"other">>, maps:get(cn, Result2)).

unknown_authn_result_key_is_kept_test() ->
    Resume = (resume_clientinfo())#{some_authn_output => <<"v1">>},
    Fresh = (fresh_clientinfo())#{other_key => <<"v2">>},
    Result = merge(Fresh, Resume),
    ?assertEqual(<<"v1">>, maps:get(some_authn_output, Result)),
    ?assertNot(maps:is_key(other_key, Result)).

can_resume_with_peercert_test() ->
    Cert1 = <<"der-of-certificate-1">>,
    Cert2 = <<"der-of-certificate-2">>,
    Can = fun emqx_coap_channel:can_resume_with_peercert/2,
    %% A session with a certificate needs the same certificate.
    ?assert(Can(Cert1, Cert1)),
    ?assertNot(Can(Cert1, Cert2)),
    ?assertNot(Can(Cert1, nossl)),
    ?assertNot(Can(Cert1, undefined)),
    %% A session without a certificate has nothing to compare.
    [?assert(Can(Old, New)) || Old <- [nossl, undefined], New <- [Cert1, nossl, undefined]],
    ?assertNot(Can(unexpected, Cert1)).

candidate_connection_request_preserves_session_test() ->
    Msg = emqx_coap_message:request(con, post, <<>>, #{uri_path => [<<"mqtt">>, <<"connection">>]}),
    ok = meck:new(emqx_coap_session, [passthrough]),
    try
        ok = meck:expect(emqx_coap_session, handle_request, fun(_, _) -> #{} end),
        Channel = connected_channel(#{}),
        ?assertMatch(
            {ok, {outgoing, #coap_message{method = {error, unauthorized}}}, Channel},
            emqx_coap_channel:handle_udp_proxy_in(Msg, Channel)
        ),
        ?assertNot(meck:called(emqx_coap_session, handle_request, ['_', '_']))
    after
        meck:unload(emqx_coap_session)
    end.

udp_migration_cancels_close_timer_test() ->
    Cleanup = sock_closed_takeover_cleanup,
    Ref = emqx_utils:start_timer(60000, Cleanup),
    Channel = connected_channel(#{Cleanup => Ref}),
    Query = #{<<"clientid">> => <<"client">>, <<"token">> => <<"token">>},
    Msg = emqx_coap_message:request(con, get, <<>>, #{uri_query => Query}),
    ok = meck:new(emqx_coap_session, [passthrough]),
    try
        ok = meck:expect(emqx_coap_session, handle_request, fun(_, _) -> #{} end),
        {ok, {udp_proxy, commit}, Resumed} = emqx_coap_channel:handle_udp_proxy_in(Msg, Channel),
        ?assertEqual(false, erlang:read_timer(Ref)),
        ?assertEqual({ok, Resumed}, emqx_coap_channel:handle_timeout(Ref, Cleanup, Resumed))
    after
        emqx_utils:cancel_timer(Ref),
        meck:unload(emqx_coap_session)
    end.

connected_channel(Timers) ->
    ClientInfo = #{clientid => <<"client">>},
    Keepalive = emqx_keepalive:init(0),
    {channel, #{}, #{}, ClientInfo, session, Keepalive, Timers#{keepalive => make_ref()}, true,
        connected, <<"token">>}.
