%%--------------------------------------------------------------------
%% Copyright (c) 2019-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_channel_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("eunit/include/eunit.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx/include/emqx_session_mem.hrl").

-import(emqx_common_test_helpers, [on_exit/1]).

all() ->
    emqx_common_test_helpers:all(?MODULE).

%%--------------------------------------------------------------------
%% CT Callbacks
%%--------------------------------------------------------------------

init_per_suite(Config) ->
    %% Authz
    Apps = emqx_cth_suite:start(
        [
            {emqx, #{
                override_env => [{boot_modules, [broker]}]
            }}
        ],
        #{work_dir => emqx_cth_suite:work_dir(Config)}
    ),
    %% Set up limiters for default listener
    ok = emqx_limiter:create_listener_limiters('tcp:default', #{}),

    %% Set up limiters for a listener with tight message rate limit
    DefaultConf = emqx_config:get_listener_conf(tcp, default, []),
    emqx_config:put_listener_conf(tcp, low_message_rate, [], DefaultConf),
    {ok, MessagesRate} = emqx_limiter_schema:to_rate("1/s"),
    ok = emqx_limiter:create_listener_limiters('tcp:low_message_rate', #{
        messages_rate => MessagesRate
    }),

    %% Set up limiters for a listener with tight byte rate limit
    emqx_config:put_listener_conf(tcp, low_byte_rate, [], DefaultConf),
    {ok, BytesRate} = emqx_limiter_schema:to_rate("7/s"),
    ok = emqx_limiter:create_listener_limiters('tcp:low_byte_rate', #{
        bytes_rate => BytesRate
    }),
    [{suite_apps, Apps} | Config].

end_per_suite(Config) ->
    ok = emqx_cth_suite:stop(?config(suite_apps, Config)).

init_per_testcase(TestCase, TCConfig) ->
    case internal_subscribe_test_profile(TestCase) of
        undefined -> ok;
        Profile -> emqx_common_test_helpers:set_security_profile(Profile)
    end,
    %% Authz Meck
    ok = meck:new(emqx_access_control, [passthrough, no_history, no_link]),
    ok = meck:expect(emqx_access_control, authorize, fun(_, _, _) -> allow end),
    %% CM Meck
    ok = meck:new(emqx_cm, [passthrough, no_history, no_link]),
    ok = meck:expect(emqx_cm, mark_channel_connected, fun(_) -> ok end),
    ok = meck:expect(emqx_cm, mark_channel_disconnected, fun(_) -> ok end),
    %% Broker Meck
    ok = meck:new(emqx_broker, [passthrough, no_history, no_link]),
    %% Session Meck
    ok = meck:new(emqx_session, [passthrough, no_history, no_link]),
    %% Ban
    ok = meck:new(emqx_banned, [passthrough, no_history, no_link]),
    ok = meck:expect(emqx_banned, check, fun(_ConnInfo) -> false end),
    TCConfig.

end_per_testcase(_TestCase, _TCConfig) ->
    emqx_hooks:del('message.ingress', {?MODULE, message_ingress}),
    meck:unload([
        emqx_access_control,
        emqx_session,
        emqx_broker,
        emqx_cm,
        emqx_banned
    ]),
    emqx_common_test_helpers:clear_security_profile(),
    emqx_common_test_helpers:call_janitor(),
    ok.

internal_subscribe_test_profile(t_internal_subscribe_bypasses_checks_in_legacy) ->
    "legacy";
internal_subscribe_test_profile(t_internal_subscribe_checks_authz_and_runs_hook) ->
    "hardened";
internal_subscribe_test_profile(t_internal_subscribe_checks_caps) ->
    "hardened";
internal_subscribe_test_profile(t_handle_info_subscribe_honors_disconnect_deny_action) ->
    "hardened";
internal_subscribe_test_profile(_) ->
    undefined.

%%--------------------------------------------------------------------
%% Test cases for channel info/stats/caps
%%--------------------------------------------------------------------

-doc """
The stored channel info carries a `clientinfo` without the fields derivable from
`conninfo` and a `conninfo` without the socket and without the `clientid` and
`username` that `clientinfo` already holds, while the channel's own `clientinfo` and
`conninfo` keep them all.
""".
t_chan_info(_) ->
    WillMsg = emqx_message:make(<<"clientid">>, <<"will">>, <<"payload">>),
    Channel = channel(#{
        will_msg => WillMsg,
        session => session(#{subscriptions => #{<<"t">> => ?DEFAULT_SUBOPTS}})
    }),
    #{
        conn_state := connected,
        clientinfo := Stored,
        conninfo := ConnInfo,
        session := SessionInfo
    } = Info = emqx_channel:info(Channel),
    %% `info/1` omits the attributes that grow with client input.
    ?assertNot(maps:is_key(will_msg, Info)),
    ?assertNot(maps:is_key(conn_props, ConnInfo)),
    ?assertNot(maps:is_key(subscriptions, SessionInfo)),
    %% `info/1` omits the socket, which is only valid in the connection process.
    ?assertNot(maps:is_key(sock, ConnInfo)),
    %% `info/1` omits the `conninfo` copy of the values `clientinfo` holds.
    ?assertNot(maps:is_key(clientid, ConnInfo)),
    ?assertNot(maps:is_key(username, ConnInfo)),
    ?assertMatch(#{clientid := <<"clientid">>, username := <<"username">>}, Stored),
    ?assertMatch(
        #{clientid := <<"clientid">>, username := <<"username">>},
        emqx_channel:info(conninfo, Channel)
    ),
    %% The session attributes are the ones the channel info table's readers use; the
    %% counters come from the stats array of the same table row, and the attributes
    %% that are not integers are listed among the stats from here.
    ?assertMatch(
        #{created_at := _, is_persistent := _, impl := emqx_session_mem}, SessionInfo
    ),
    ?assertEqual(
        [
            awaiting_rel_max,
            created_at,
            durable,
            impl,
            inflight_max,
            is_persistent,
            mqueue_max,
            subscriptions_max
        ],
        lists:sort(maps:keys(SessionInfo))
    ),
    %% `info/2` still reads them from the channel.
    ?assertEqual(emqx_message:to_map(WillMsg), emqx_channel:info(will_msg, Channel)),
    ?assertMatch(#{conn_props := #{}}, emqx_channel:info(conninfo, Channel)),
    ?assertMatch(#{sock := _}, emqx_channel:info(conninfo, Channel)),
    ?assertMatch(
        #{<<"t">> := _}, emqx_channel:info({session, subscriptions}, Channel)
    ),
    ?assertMatch(
        #{
            zone := default,
            listener := 'tcp:default',
            protocol := mqtt,
            clientid := <<"clientid">>,
            username := <<"username">>,
            is_superuser := false,
            is_bridge := false,
            mountpoint := undefined
        },
        Stored
    ),
    ?assertEqual(
        maps:without([peerhost, peerport, peername, sockport], clientinfo()),
        Stored
    ),
    %% Hooks, authn and authz receive the channel's own clientinfo.
    ?assertEqual(clientinfo(), emqx_channel:info(clientinfo, Channel)).

-doc """
`info/1` drops the `clientinfo` fields derivable from `conninfo`, and
`restore_derivable_peer_fields/2` puts back exactly those, so that a channel rebuilt
from a stored info map carries the `clientinfo` the connection had.
""".
t_restore_derivable_peer_fields(_) ->
    #{conninfo := ConnInfo, clientinfo := Stored} = emqx_channel:info(channel()),
    ?assertEqual(
        clientinfo(),
        emqx_channel:restore_derivable_peer_fields(Stored, ConnInfo)
    ),
    %% With nothing to derive from, the clientinfo is returned as is.
    ?assertEqual(Stored, emqx_channel:restore_derivable_peer_fields(Stored, #{})).

-doc """
When the broker assigned the client identifier, or a peer certificate supplied the
username, the CONNECT packet values in `conninfo` differ from the `clientinfo` ones.
`info/1` then keeps them, and `restore_derivable_conninfo_fields/2` leaves them alone.
""".
t_chan_info_keeps_differing_conninfo_ids(_) ->
    Channel = channel(clientinfo(#{clientid => <<"assigned">>, username => <<"cn">>}), #{}),
    ConnInfo0 = emqx_channel:info(conninfo, Channel),
    ConnInfo1 = ConnInfo0#{clientid => <<>>, username => undefined},
    #{conninfo := Stored, clientinfo := StoredClientInfo} =
        emqx_channel:info(emqx_channel:set_field(conninfo, ConnInfo1, Channel)),
    ?assertMatch(#{clientid := <<>>, username := undefined}, Stored),
    ?assertEqual(
        Stored,
        emqx_channel:restore_derivable_conninfo_fields(Stored, StoredClientInfo)
    ).

-doc """
`info/1` drops `conninfo.clientid` and `conninfo.username` when `clientinfo` holds the
same values, and `restore_derivable_conninfo_fields/2` puts back exactly those, so that
a channel rebuilt from a stored info map carries the `conninfo` the connection had.
""".
t_restore_derivable_conninfo_fields(_) ->
    Channel = channel(),
    #{conninfo := Stored, clientinfo := StoredClientInfo} = emqx_channel:info(Channel),
    ?assertEqual(
        maps:without([conn_props, sock], emqx_channel:info(conninfo, Channel)),
        emqx_channel:restore_derivable_conninfo_fields(Stored, StoredClientInfo)
    ),
    %% With nothing to derive from, the conninfo is returned as is.
    ?assertEqual(Stored, emqx_channel:restore_derivable_conninfo_fields(Stored, #{})).

t_chan_caps(_) ->
    ?assertMatch(
        #{
            exclusive_subscription := false,
            max_packet_size := 1048576,
            max_clientid_len := 65535,
            max_qos_allowed := 2,
            max_topic_alias := 65535,
            max_topic_levels := Level,
            retain_available := true,
            shared_subscription := true,
            wildcard_subscription := true
        } when is_integer(Level),
        emqx_channel:caps(channel())
    ).

%%--------------------------------------------------------------------
%% Test cases for channel handle_in
%%--------------------------------------------------------------------

t_handle_in_connect_packet_success(_) ->
    IdleChannel = channel(#{conn_state => idle}),
    {continue,
        [
            {event, {set_namespace, _}},
            {event, connected},
            {connack, ?CONNACK_PACKET(?RC_SUCCESS, 0, _)}
        ],
        Channel} =
        emqx_channel:handle_in(?CONNECT_PACKET(connpkt()), IdleChannel),
    ClientInfo = emqx_channel:info(clientinfo, Channel),
    ?assertMatch(
        #{
            clientid := <<"clientid">>,
            username := <<"username">>
        },
        ClientInfo
    ),
    ?assertEqual(connected, emqx_channel:info(conn_state, Channel)).

t_handle_in_connect_reject_will_retain_when_retain_unavailable(_) ->
    OldRetainAvailable = emqx_config:get_zone_conf(default, [mqtt, retain_available]),
    emqx_config:put_zone_conf(default, [mqtt, retain_available], false),
    try
        ConnPkt = (connpkt())#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5,
            will_flag = true,
            will_retain = true
        },
        {shutdown, retain_not_supported, ?CONNACK_PACKET(?RC_RETAIN_NOT_SUPPORTED, 0, _), _} =
            emqx_channel:handle_in(?CONNECT_PACKET(ConnPkt), channel(#{conn_state => idle}))
    after
        emqx_config:put_zone_conf(default, [mqtt, retain_available], OldRetainAvailable)
    end.

t_handle_in_unexpected_connect_packet(_) ->
    Channel = emqx_channel:set_field(conn_state, connected, channel()),
    Packet = ?DISCONNECT_PACKET(?RC_PROTOCOL_ERROR),
    {ok, [{outgoing, Packet}, {close, protocol_error}], Channel} =
        emqx_channel:handle_in(?CONNECT_PACKET(connpkt()), Channel).

-doc "A packet handled after the channel is disconnected is dropped.".
t_handle_in_packet_when_disconnected(_) ->
    Channel = emqx_channel:set_field(conn_state, disconnected, channel()),
    lists:foreach(
        fun(Packet) ->
            ?assertEqual({ok, Channel}, emqx_channel:handle_in(Packet, Channel))
        end,
        [
            ?CONNECT_PACKET(connpkt()),
            ?PUBLISH_PACKET(?QOS_1, <<"t">>, 1, <<"payload">>),
            ?SUBSCRIBE_PACKET(1, [{<<"t">>, ?DEFAULT_SUBOPTS}]),
            ?PACKET(?PINGREQ),
            ?DISCONNECT_PACKET()
        ]
    ).

t_handle_in_extended_reauthentication(_) ->
    try
        {ok, Agent} = emqx_utils_agent:start_link({stop, ok}),
        emqx_hooks:add(
            'client.authenticate',
            {?MODULE, authenticate_continue, [self(), Agent]},
            ?HP_HIGHEST
        ),
        %% First, the client is connected with a session.  Channel state is connected.
        Properties = #{
            'Authentication-Method' => <<"auth_method">>,
            'Authentication-Data' => <<"auth_data">>
        },
        Channel0 = channel(#{conn_state => idle}),
        ConnPkt0 = connpkt(),
        ConnPkt1 = ConnPkt0#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5,
            clean_start = false,
            properties = Properties
        },
        PacketIn0 = ?CONNECT_PACKET(ConnPkt1),
        {continue,
            [
                {event, {set_namespace, _}},
                {event, connected},
                {connack, ?CONNACK_PACKET(?RC_SUCCESS, 0, _)}
            ],
            Channel1} =
            emqx_channel:handle_in(PacketIn0, Channel0),
        %% Then, client triggers reauthentication.  Channel state becomes
        %% reauthenticating.  The authentication backend returns `{continue, _}`.
        ok = emqx_utils_agent:set(Agent, {stop, {continue, #{}}}),
        PacketIn1 = ?AUTH_PACKET(?RC_RE_AUTHENTICATE, Properties),
        {ok,
            [
                {event, {set_namespace, _}},
                {outgoing, ?AUTH_PACKET(?RC_CONTINUE_AUTHENTICATION)}
            ],
            Channel2} =
            emqx_channel:handle_in(PacketIn1, Channel1),
        ?assertEqual(reauthenticating, emqx_channel:info(conn_state, Channel2)),
        %% Now, the client continues the auth process.  It should not takeover the session
        %% from itself.
        ok = emqx_utils_agent:set(Agent, {stop, ok}),
        PacketIn2 = ?AUTH_PACKET(?RC_CONTINUE_AUTHENTICATION, Properties),
        {ok,
            [
                {event, {set_namespace, _}},
                {outgoing, ?AUTH_PACKET(?RC_SUCCESS)}
            ],
            _Channel3} =
            emqx_channel:handle_in(PacketIn2, Channel2),
        ok
    after
        ok = emqx_hooks:del('client.authenticate', {?MODULE, authenticate_continue})
    end.

-doc """
A client that connects with enhanced authentication and does not advertise a
`Topic Alias Maximum` must not be sent any topic alias [MQTT-3.1.2-27].
""".
t_handle_in_extended_auth_no_topic_alias(_) ->
    try
        {ok, Agent} = emqx_utils_agent:start_link({stop, {continue, #{}}}),
        emqx_hooks:add(
            'client.authenticate',
            {?MODULE, authenticate_continue, [self(), Agent]},
            ?HP_HIGHEST
        ),
        %% CONNECT starts the enhanced authentication exchange.  It carries no
        %% `Topic-Alias-Maximum`, so the default of 0 applies.
        Properties = #{
            'Authentication-Method' => <<"auth_method">>,
            'Authentication-Data' => <<"auth_data">>
        },
        ConnPkt = (connpkt())#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5,
            properties = Properties
        },
        {ok, [_, {outgoing, ?AUTH_PACKET(?RC_CONTINUE_AUTHENTICATION)}], Channel1} =
            emqx_channel:handle_in(?CONNECT_PACKET(ConnPkt), channel(#{conn_state => idle})),
        %% The client completes the exchange with an AUTH packet.
        ok = emqx_utils_agent:set(Agent, {stop, ok}),
        {continue, [_, _, {connack, ?CONNACK_PACKET(?RC_SUCCESS, 0, _)}], Channel} =
            emqx_channel:handle_in(
                ?AUTH_PACKET(?RC_CONTINUE_AUTHENTICATION, Properties), Channel1
            ),
        ?assertMatch(#{outbound := 0}, emqx_channel:info(alias_maximum, Channel)),
        Packet = #mqtt_packet{variable = #mqtt_packet_publish{topic_name = <<"t">>}},
        {PackedPacket, _} = emqx_channel:packing_alias(Packet, Channel),
        ?assertEqual(Packet, PackedPacket)
    after
        ok = emqx_hooks:del('client.authenticate', {?MODULE, authenticate_continue})
    end.

t_reauthentication_reschedules_auth_expiry(_) ->
    try
        Now = erlang:system_time(millisecond),
        {ok, Agent} = emqx_utils_agent:start_link({stop, {ok, #{expire_at => Now + 5_000}}}),
        emqx_hooks:add(
            'client.authenticate',
            {?MODULE, authenticate_continue, [self(), Agent]},
            ?HP_HIGHEST
        ),
        Properties = #{
            'Authentication-Method' => <<"auth_method">>,
            'Authentication-Data' => <<"auth_data">>
        },
        ConnPkt0 = connpkt(),
        ConnPkt1 = ConnPkt0#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5,
            clean_start = false,
            properties = Properties
        },
        {continue, _, Channel1} =
            emqx_channel:handle_in(?CONNECT_PACKET(ConnPkt1), channel(#{conn_state => idle})),
        #{connection_auth_expire := TRef1} = emqx_channel:info(timers, Channel1),

        %% A fresh credential pushes the deadline out; the timer must follow it.
        ok = emqx_utils_agent:set(Agent, {stop, {ok, #{expire_at => Now + 3_600_000}}}),
        {ok, _, Channel2} =
            emqx_channel:handle_in(?AUTH_PACKET(?RC_RE_AUTHENTICATE, Properties), Channel1),
        #{connection_auth_expire := TRef2} = emqx_channel:info(timers, Channel2),
        ?assertNotEqual(TRef1, TRef2),
        ?assertEqual(false, erlang:read_timer(TRef1)),
        ?assert(erlang:read_timer(TRef2) > 5_000),

        %% A credential without an expiry clears the deadline entirely.
        ok = emqx_utils_agent:set(Agent, {stop, {ok, #{}}}),
        {ok, _, Channel3} =
            emqx_channel:handle_in(?AUTH_PACKET(?RC_RE_AUTHENTICATE, Properties), Channel2),
        ?assertNot(maps:is_key(connection_auth_expire, emqx_channel:info(timers, Channel3))),
        ?assertEqual(false, erlang:read_timer(TRef2)),
        ok
    after
        ok = emqx_hooks:del('client.authenticate', {?MODULE, authenticate_continue})
    end.

-doc """
Tests that a re-authentication result without `acl` removes the `acl` of the previous result.
The hook returns the `{ok, AuthResult, AuthData}` shape that a multi-round method such as
SCRAM returns.
""".
t_reauthentication_without_acl_clears_acl(_) ->
    try
        Acl = #{rules => []},
        {ok, Agent} = emqx_utils_agent:start_link({stop, {ok, #{acl => Acl}, <<"server_data">>}}),
        emqx_hooks:add(
            'client.authenticate',
            {?MODULE, authenticate_continue, [self(), Agent]},
            ?HP_HIGHEST
        ),
        Properties = #{
            'Authentication-Method' => <<"auth_method">>,
            'Authentication-Data' => <<"auth_data">>
        },
        ConnPkt0 = connpkt(),
        ConnPkt1 = ConnPkt0#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5,
            clean_start = false,
            properties = Properties
        },
        {continue, _, Channel1} =
            emqx_channel:handle_in(?CONNECT_PACKET(ConnPkt1), channel(#{conn_state => idle})),
        ?assertMatch(#{acl := Acl}, emqx_channel:info(clientinfo, Channel1)),

        ok = emqx_utils_agent:set(Agent, {stop, {ok, #{}, <<"server_data">>}}),
        {ok, _, Channel2} =
            emqx_channel:handle_in(?AUTH_PACKET(?RC_RE_AUTHENTICATE, Properties), Channel1),
        ?assertNot(maps:is_key(acl, emqx_channel:info(clientinfo, Channel2))),
        ok
    after
        ok = emqx_hooks:del('client.authenticate', {?MODULE, authenticate_continue})
    end.

-doc "Re-authentication uses the session username and reports a provider mismatch.".
t_enhanced_auth_username(_) ->
    mock_cm_open_session(),
    SessionUsername = <<"certificate-user">>,
    Props = #{'Authentication-Method' => <<"method">>},
    {ok, Agent} = emqx_utils_agent:start_link({stop, {ok, #{}}}),
    ok = emqx_hooks:add(
        'client.authenticate', {?MODULE, authenticate_continue, [self(), Agent]}, ?HP_HIGHEST
    ),
    try
        Channel = channel(clientinfo(#{username => SessionUsername}), #{conn_state => idle}),
        Pkt = (connpkt(Props))#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5, username = <<"connect-user">>
        },
        {continue, _, Channel1} = emqx_channel:handle_in(?CONNECT_PACKET(Pkt), Channel),
        ?assertReceive({authenticate, #{username := SessionUsername}}),
        Reauth = ?AUTH_PACKET(?RC_RE_AUTHENTICATE, Props),
        ?assertMatch(
            {ok, [{event, {set_namespace, global}}, {outgoing, ?AUTH_PACKET(?RC_SUCCESS)}], _},
            emqx_channel:handle_in(Reauth, Channel1)
        ),
        ?assertReceive({authenticate, #{username := SessionUsername}}),
        ok = emqx_utils_agent:set(Agent, {stop, {continue, #{}}}),
        {ok,
            [
                {event, {set_namespace, global}},
                {outgoing, ?AUTH_PACKET(?RC_CONTINUE_AUTHENTICATION)}
            ],
            Channel2} = emqx_channel:handle_in(
            Reauth, Channel1
        ),
        ?assertReceive({authenticate, #{username := SessionUsername}}),
        ok = emqx_utils_agent:set(Agent, {stop, {error, enhanced_auth_username_mismatch}}),
        Reports = emqx_cth_log_capture:capture(debug, fun() ->
            ?assertMatch(
                {ok, [{outgoing, ?DISCONNECT_PACKET(?RC_NOT_AUTHORIZED)}, {close, not_authorized}],
                    _},
                emqx_channel:handle_in(?AUTH_PACKET(?RC_CONTINUE_AUTHENTICATION, Props), Channel2)
            )
        end),
        ?assertReceive({authenticate, #{username := SessionUsername}}),
        ?assertMatch(
            [#{reason := enhanced_auth_username_mismatch, auth_method := <<"method">>}],
            [Report || #{msg := authentication_failure} = Report <- Reports]
        )
    after
        ok = emqx_hooks:del('client.authenticate', {?MODULE, authenticate_continue})
    end.

t_handle_in_unexpected_packet(_) ->
    Channel = emqx_channel:set_field(conn_state, idle, channel()),
    Packet = ?DISCONNECT_PACKET(?RC_PROTOCOL_ERROR),
    {ok, [{outgoing, Packet}, {close, protocol_error}], Channel} =
        emqx_channel:handle_in(?PUBLISH_PACKET(?QOS_0), Channel).

-doc """
A PUBLISH received while the channel is connecting, for example during
enhanced authentication, is a protocol error.
""".
t_handle_in_unexpected_packet_when_connecting(_) ->
    Channel = emqx_channel:set_field(conn_state, connecting, channel()),
    Packet = ?DISCONNECT_PACKET(?RC_PROTOCOL_ERROR),
    ?assertEqual(
        {ok, [{outgoing, Packet}, {close, protocol_error}], Channel},
        emqx_channel:handle_in(?PUBLISH_PACKET(?QOS_1, <<"t">>, 1, <<"payload">>), Channel)
    ).

t_handle_in_publish_with_subscription_identifier(_) ->
    Channel = channel(#{conn_state => connected}),
    Publish = ?PUBLISH_PACKET(
        ?QOS_1, <<"topic">>, 1, #{'Subscription-Identifier' => 1}, <<"payload">>
    ),
    Packet = ?DISCONNECT_PACKET(?RC_PROTOCOL_ERROR),
    {ok, [{outgoing, Packet}, {close, protocol_error}], Channel} =
        emqx_channel:handle_in(Publish, Channel).

% t_handle_in_connect_auth_failed(_) ->
%     ConnPkt = #mqtt_packet_connect{
%                                 proto_name  = <<"MQTT">>,
%                                 proto_ver   = ?MQTT_PROTO_V5,
%                                 is_bridge   = false,
%                                 clean_start = true,
%                                 keepalive   = 30,
%                                 properties  = #{
%                                             'Authentication-Method' => <<"failed_auth_method">>,
%                                             'Authentication-Data' => <<"failed_auth_data">>
%                                             },
%                                 clientid    = <<"clientid">>,
%                                 username    = <<"username">>
%                                 },
%     {shutdown, not_authorized, ?CONNACK_PACKET(?RC_NOT_AUTHORIZED), _} =
%         emqx_channel:handle_in(?CONNECT_PACKET(ConnPkt), channel(#{conn_state => idle})).

t_handle_in_continue_auth(_) ->
    Properties = #{
        'Authentication-Method' => <<"failed_auth_method">>,
        'Authentication-Data' => <<"failed_auth_data">>
    },

    Channel1 = channel(#{conn_state => connected}),
    {ok, [{outgoing, ?DISCONNECT_PACKET(?RC_PROTOCOL_ERROR)}, {close, protocol_error}], Channel1} =
        emqx_channel:handle_in(?AUTH_PACKET(?RC_CONTINUE_AUTHENTICATION, Properties), Channel1),

    Channel2 = channel(#{conn_state => connecting}),
    ConnInfo = emqx_channel:info(conninfo, Channel2),
    Channel3 = emqx_channel:set_field(conninfo, ConnInfo#{conn_props => Properties}, Channel2),

    {continue,
        [
            {event, {set_namespace, _}},
            {event, connected},
            {connack, ?CONNACK_PACKET(?RC_SUCCESS)}
        ],
        _} =
        emqx_channel:handle_in(
            ?AUTH_PACKET(?RC_CONTINUE_AUTHENTICATION, Properties), Channel3
        ).

t_handle_in_re_auth(_) ->
    Properties = #{
        'Authentication-Method' => <<"failed_auth_method">>,
        'Authentication-Data' => <<"failed_auth_data">>
    },
    {ok,
        [
            {outgoing, ?DISCONNECT_PACKET(?RC_PROTOCOL_ERROR)},
            {close, protocol_error}
        ],
        _} =
        emqx_channel:handle_in(
            ?AUTH_PACKET(?RC_RE_AUTHENTICATE, Properties),
            channel()
        ),
    {ok,
        [
            {outgoing, ?DISCONNECT_PACKET(?RC_PROTOCOL_ERROR)},
            {close, protocol_error}
        ],
        _} =
        emqx_channel:handle_in(
            ?AUTH_PACKET(?RC_RE_AUTHENTICATE, Properties),
            channel(#{conninfo => #{proto_ver => ?MQTT_PROTO_V5, conn_props => undefined}})
        ),

    Channel1 = channel(),
    ConnInfo = emqx_channel:info(conninfo, Channel1),
    Channel2 = emqx_channel:set_field(conninfo, ConnInfo#{conn_props => Properties}, Channel1),

    {ok,
        [
            {event, {set_namespace, _}},
            {outgoing, ?AUTH_PACKET(?RC_SUCCESS)}
        ],
        _} =
        emqx_channel:handle_in(
            ?AUTH_PACKET(?RC_RE_AUTHENTICATE, Properties), Channel2
        ).

-doc """
When re-authentication renders a mountpoint that the check refuses, the client is
disconnected, and the channel keeps the mountpoint that it got at connect.
""".
t_handle_in_re_auth_refused_mountpoint(_) ->
    Properties = #{
        'Authentication-Method' => <<"auth_method">>,
        'Authentication-Data' => <<"auth_data">>
    },
    %% The client ID `${username}` rendered into the mountpoint `${clientid}/` at connect.
    MountPoint = <<"${username}/">>,
    ClientInfo = clientinfo(#{
        clientid => <<"${username}">>, username => <<"+">>, mountpoint => MountPoint
    }),
    Channel1 = channel(ClientInfo, #{conn_state => connected}),
    ConnInfo = emqx_channel:info(conninfo, Channel1),
    Channel2 = emqx_channel:set_field(conninfo, ConnInfo#{conn_props => Properties}, Channel1),
    {ok, [{outgoing, ?DISCONNECT_PACKET(?RC_NOT_AUTHORIZED)}, {close, not_authorized}], Channel3} =
        emqx_channel:handle_in(?AUTH_PACKET(?RC_RE_AUTHENTICATE, Properties), Channel2),
    ?assertMatch(#{mountpoint := MountPoint}, emqx_channel:info(clientinfo, Channel3)).

t_handle_in_qos0_publish(_) ->
    ok = meck:expect(emqx_broker, publish2, fun(Msg) -> {ok, [], Msg} end),
    Channel = channel(#{conn_state => connected}),
    Publish = ?PUBLISH_PACKET(?QOS_0, <<"topic">>, undefined, <<"payload">>),
    {ok, _NChannel} = emqx_channel:handle_in(Publish, Channel).

t_handle_in_qos1_publish(_) ->
    ok = meck:expect(emqx_broker, publish2, fun(Msg) -> {ok, [], Msg} end),
    Publish = ?PUBLISH_PACKET(?QOS_1, <<"topic">>, 1, <<"payload">>),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_NO_MATCHING_SUBSCRIBERS)}, _Channel} =
        emqx_channel:handle_in(Publish, channel(#{conn_state => connected})).

t_handle_in_qos2_publish(_) ->
    ok = meck:expect(emqx_broker, publish2, fun(Msg) ->
        {ok, [{node(), <<"topic">>, {ok, 1}}], Msg}
    end),
    Channel = channel(#{conn_state => connected, session => session()}),
    %% waiting limiter server
    timer:sleep(200),
    Publish1 = ?PUBLISH_PACKET(?QOS_2, <<"topic">>, 1, <<"payload">>),
    {ok, {outgoing, ?PUBREC_PACKET(1, ?RC_SUCCESS)}, Channel1} =
        emqx_channel:handle_in(Publish1, Channel),
    ok = meck:expect(emqx_broker, publish2, fun(Msg) -> {ok, [], Msg} end),
    Publish2 = ?PUBLISH_PACKET(?QOS_2, <<"topic">>, 2, <<"payload">>),
    {ok, {outgoing, ?PUBREC_PACKET(2, ?RC_NO_MATCHING_SUBSCRIBERS)}, Channel2} =
        emqx_channel:handle_in(Publish2, Channel1),
    ?assertEqual(2, proplists:get_value(awaiting_rel_cnt, emqx_channel:stats(Channel2))).

%% Check that a publish hook can disconnect the client at every QoS level.
t_publish_hook_disconnect(_) ->
    ok = meck:expect(emqx_broker, publish2, fun(Msg) -> {error, disconnect, Msg} end),
    lists:foreach(
        fun(QoS) ->
            Channel = channel(#{conn_state => connected, session => session()}),
            Msg = emqx_message:make(<<"publisher">>, QoS, <<"topic">>, <<"payload">>),
            ?assertMatch(
                {ok,
                    [
                        {outgoing, ?DISCONNECT_PACKET(?RC_IMPLEMENTATION_SPECIFIC_ERROR)},
                        {close, implementation_specific_error}
                    ],
                    _},
                emqx_channel:do_publish(1, Msg, Channel)
            )
        end,
        [?QOS_0, ?QOS_1, ?QOS_2]
    ).

%% Check that rejected QoS 2 publishes release packet identifiers only for MQTT 5.
t_rejected_qos2_publish(_) ->
    %% Reject publishes through the PUBREC hook while retaining the real session cleanup.
    ok = meck:expect(emqx_broker, publish2, fun(Msg) -> {ok, [], Msg} end),
    ok = meck:delete(emqx_session, pubrel, 3),
    ok = emqx_hooks:add('message.pubrec', {?MODULE, reject_pubrec, []}, ?HP_LOWEST),
    on_exit(fun() -> emqx_hooks:del('message.pubrec', {?MODULE, reject_pubrec}) end),
    %% Compare MQTT 5 cleanup with the MQTT 3.1.1 handshake state.
    lists:foreach(
        fun({ProtoVer, AwaitingRelCount}) ->
            Channel = channel(#{conninfo => #{proto_ver => ProtoVer}, session => session()}),
            Msg = emqx_message:make(<<"publisher">>, ?QOS_2, <<"topic">>, <<"payload">>),
            {ok, {outgoing, ?PUBREC_PACKET(1, ?RC_IMPLEMENTATION_SPECIFIC_ERROR)}, NChannel} =
                emqx_channel:do_publish(1, Msg, Channel),
            ?assertEqual(
                AwaitingRelCount,
                proplists:get_value(awaiting_rel_cnt, emqx_channel:stats(NChannel))
            )
        end,
        [{?MQTT_PROTO_V5, 0}, {?MQTT_PROTO_V4, 1}]
    ).

reject_pubrec(_PacketId, _Msg, _PubRes, _RC) ->
    {stop, ?RC_IMPLEMENTATION_SPECIFIC_ERROR}.

t_handle_in_qos2_publish_with_error_return(_) ->
    ok = meck:expect(emqx_broker, publish2, fun(Msg) -> {ok, [], Msg} end),
    Session = session(#{max_awaiting_rel => 2, awaiting_rel => #{1 => 1}}),
    Channel = channel(#{conn_state => connected, session => Session}),
    %% waiting limiter server
    timer:sleep(200),
    M1 = emqx_metrics:val_global('messages.dropped.receive_maximum'),
    Publish1 = ?PUBLISH_PACKET(?QOS_2, <<"topic">>, 1, <<"payload">>),
    {ok, {outgoing, ?PUBREC_PACKET(1, ?RC_PACKET_IDENTIFIER_IN_USE)}, Channel} =
        emqx_channel:handle_in(Publish1, Channel),
    Publish2 = ?PUBLISH_PACKET(?QOS_2, <<"topic">>, 2, <<"payload">>),
    {ok, {outgoing, ?PUBREC_PACKET(2, ?RC_NO_MATCHING_SUBSCRIBERS)}, Channel1} =
        emqx_channel:handle_in(Publish2, Channel),
    Publish3 = ?PUBLISH_PACKET(?QOS_2, <<"topic">>, 3, <<"payload">>),
    {ok,
        [
            {outgoing, ?DISCONNECT_PACKET(?RC_RECEIVE_MAXIMUM_EXCEEDED)},
            {close, receive_maximum_exceeded}
        ],
        Channel1} =
        emqx_channel:handle_in(Publish3, Channel1),
    ?assertEqual(M1 + 1, emqx_metrics:val_global('messages.dropped.receive_maximum')).

t_handle_in_puback_ok(_) ->
    Msg = emqx_message:make(<<"t">>, <<"payload">>),
    ok = meck:expect(
        emqx_session,
        puback,
        fun(_, _PacketId, _ReasonCode, [congested], Session) -> {ok, Msg, [], Session} end
    ),
    Channel = channel(#{conn_state => connected, conn_flags => [congested]}),
    {ok, _NChannel} = emqx_channel:handle_in(?PUBACK_PACKET(1, ?RC_SUCCESS), Channel).

t_handle_in_puback_id_in_use(_) ->
    ok = meck:expect(
        emqx_session,
        puback,
        fun(_, _, _ReasonCode, _Flags, _Session) ->
            {error, ?RC_PACKET_IDENTIFIER_IN_USE}
        end
    ),
    {ok, _Channel} = emqx_channel:handle_in(?PUBACK_PACKET(1, ?RC_SUCCESS), channel()).
% ?assertEqual(#{puback_in => 1}, emqx_channel:info(pub_stats, Channel)).

t_handle_in_puback_id_not_found(_) ->
    ok = meck:expect(
        emqx_session,
        puback,
        fun(_, _, _ReasonCode, _Flags, _Session) ->
            {error, ?RC_PACKET_IDENTIFIER_NOT_FOUND}
        end
    ),
    {ok, _Channel} = emqx_channel:handle_in(?PUBACK_PACKET(1, ?RC_SUCCESS), channel()).

t_bad_receive_maximum(_) ->
    mock_cm_open_session(),
    emqx_config:put_zone_conf(default, [mqtt, response_information], test),
    C1 = channel(#{conn_state => idle}),
    {shutdown, protocol_error, _, _} =
        emqx_channel:handle_in(
            ?CONNECT_PACKET(connpkt(#{'Receive-Maximum' => 0})),
            C1
        ).

t_override_client_receive_maximum(_) ->
    mock_cm_open_session(),
    emqx_config:put_zone_conf(default, [mqtt, response_information], test),
    emqx_config:put_zone_conf(default, [mqtt, max_inflight], 0),
    C1 = channel(#{conn_state => idle}),
    ClientCapacity = 2,
    {_Continue, [{event, {set_namespace, _}}, {event, connected}, _ConnAck], C2} =
        emqx_channel:handle_in(
            ?CONNECT_PACKET(connpkt(#{'Receive-Maximum' => ClientCapacity})),
            C1
        ),
    ConnInfo = emqx_channel:info(conninfo, C2),
    ?assertEqual(ClientCapacity, maps:get(receive_maximum, ConnInfo)).

t_handle_in_pubrec_ok(_) ->
    Msg = emqx_message:make(test, ?QOS_2, <<"t">>, <<"payload">>),
    ok = meck:expect(emqx_session, pubrec, fun(_, _, Session) -> {ok, Msg, Session} end),
    Channel = channel(#{conn_state => connected}),
    {ok, {outgoing, ?PUBREL_PACKET(1, ?RC_SUCCESS)}, _Channel1} =
        emqx_channel:handle_in(?PUBREC_PACKET(1, ?RC_SUCCESS), Channel).

t_handle_in_pubrec_id_in_use(_) ->
    ok = meck:expect(
        emqx_session,
        pubrec,
        fun(_, _, _Session) ->
            {error, ?RC_PACKET_IDENTIFIER_IN_USE}
        end
    ),
    {ok, {outgoing, ?PUBREL_PACKET(1, ?RC_PACKET_IDENTIFIER_IN_USE)}, _Channel} =
        emqx_channel:handle_in(?PUBREC_PACKET(1, ?RC_SUCCESS), channel()).

t_handle_in_pubrec_id_not_found(_) ->
    ok = meck:expect(
        emqx_session,
        pubrec,
        fun(_, _, _Session) ->
            {error, ?RC_PACKET_IDENTIFIER_NOT_FOUND}
        end
    ),
    {ok, {outgoing, ?PUBREL_PACKET(1, ?RC_PACKET_IDENTIFIER_NOT_FOUND)}, _Channel} =
        emqx_channel:handle_in(?PUBREC_PACKET(1, ?RC_SUCCESS), channel()).

t_handle_in_pubrel_ok(_) ->
    ok = meck:expect(emqx_session, pubrel, fun(_, _, Session) -> {ok, Session} end),
    Channel = channel(#{conn_state => connected}),
    {ok, {outgoing, ?PUBCOMP_PACKET(1, ?RC_SUCCESS)}, _Channel1} =
        emqx_channel:handle_in(?PUBREL_PACKET(1, ?RC_SUCCESS), Channel).

t_handle_in_pubrel_not_found_error(_) ->
    ok = meck:expect(
        emqx_session,
        pubrel,
        fun(_, _PacketId, _Session) ->
            {error, ?RC_PACKET_IDENTIFIER_NOT_FOUND}
        end
    ),
    {ok, {outgoing, ?PUBCOMP_PACKET(1, ?RC_PACKET_IDENTIFIER_NOT_FOUND)}, _Channel} =
        emqx_channel:handle_in(?PUBREL_PACKET(1, ?RC_SUCCESS), channel()).

t_handle_in_pubrel_not_found_bounded_log(_) ->
    %% A flood of PUBREL packets with an unknown Packet Identifier must not
    %% produce warning-level log output: the event is recorded by the
    %% packets.pubrel.missed counter and logged at info instead. A fresh
    %% channel has an empty session, so every PUBREL is not_found.
    Send = fun() ->
        {ok, {outgoing, ?PUBCOMP_PACKET(1, ?RC_PACKET_IDENTIFIER_NOT_FOUND)}, _} =
            emqx_channel:handle_in(?PUBREL_PACKET(1, ?RC_SUCCESS), channel())
    end,
    assert_ack_flood_bounded_log(Send, "pubrel_packetId_not_found").

t_handle_in_puback_not_found_bounded_log(_) ->
    %% Same as the PUBREL case for PUBACK. A PUBACK with an unknown Packet
    %% Identifier is ignored (no reply), so the only per-packet output is the
    %% log, which must not be at warning level.
    Send = fun() ->
        {ok, _} = emqx_channel:handle_in(?PUBACK_PACKET(1, ?RC_SUCCESS), channel())
    end,
    assert_ack_flood_bounded_log(Send, "puback_packetId_not_found").

%% Send N acknowledgement packets with an unknown Packet Identifier and assert
%% that MsgStr is logged at debug only: zero reports at warning and info levels,
%% N reports at debug level.
assert_ack_flood_bounded_log(Send, MsgStr) ->
    N = 100,
    Flood = fun() -> lists:foreach(fun(_) -> Send() end, lists:seq(1, N)) end,
    IsMsg = fun(#{msg := Msg}) -> Msg =:= MsgStr end,
    Count = fun(Level) ->
        length(lists:filter(IsMsg, emqx_cth_log_capture:capture(Level, Flood)))
    end,
    ?assertEqual(0, Count(warning)),
    ?assertEqual(0, Count(info)),
    ?assertEqual(N, Count(debug)).

t_handle_in_pubcomp_ok(_) ->
    ok = meck:expect(
        emqx_session,
        pubcomp,
        fun(_, _, _ReasonCode, [congested], Session) ->
            {ok, [], Session}
        end
    ),
    Channel = channel(#{conn_state => connected, conn_flags => [congested]}),
    {ok, _Channel} = emqx_channel:handle_in(?PUBCOMP_PACKET(1, ?RC_SUCCESS), Channel).

t_handle_in_pubcomp_not_found_error(_) ->
    ok = meck:expect(
        emqx_session,
        pubcomp,
        fun(_, _PacketId, _ReasonCode, _Flags, _Session) ->
            {error, ?RC_PACKET_IDENTIFIER_NOT_FOUND}
        end
    ),
    Channel = channel(#{conn_state => connected}),
    {ok, _Channel1} = emqx_channel:handle_in(?PUBCOMP_PACKET(1, ?RC_SUCCESS), Channel).

t_handle_in_subscribe(_) ->
    ok = meck:expect(
        emqx_session,
        subscribe,
        fun(_, _, _, Session) -> {ok, Session} end
    ),
    Channel = channel(#{conn_state => connected}),
    TopicFilters = [{<<"+">>, ?DEFAULT_SUBOPTS}],
    Subscribe = ?SUBSCRIBE_PACKET(1, #{}, TopicFilters),
    Replies = [{outgoing, ?SUBACK_PACKET(1, [?QOS_0])}, {event, updated}],
    {ok, Replies, _Chan} = emqx_channel:handle_in(Subscribe, Channel).

t_handle_in_unsubscribe(_) ->
    ok = meck:expect(
        emqx_session,
        unsubscribe,
        fun(_, _, _, Session) ->
            {ok, Session}
        end
    ),
    Channel = channel(#{conn_state => connected}),
    {ok, [{outgoing, ?UNSUBACK_PACKET(1)}, {event, updated}], _Chan} =
        emqx_channel:handle_in(?UNSUBSCRIBE_PACKET(1, #{}, [<<"+">>]), Channel).

t_handle_in_pingreq(_) ->
    {ok, {outgoing, ?PACKET(?PINGRESP)}, _Channel} =
        emqx_channel:handle_in(?PACKET(?PINGREQ), channel()).

t_handle_in_disconnect(_) ->
    Packet = ?DISCONNECT_PACKET(?RC_SUCCESS),
    Channel = channel(#{conn_state => connected}),
    {ok, {close, normal}, Channel1} = emqx_channel:handle_in(Packet, Channel),
    ?assertEqual(undefined, emqx_channel:info(will_msg, Channel1)).

t_handle_in_auth(_) ->
    Channel = channel(#{conn_state => connected}),
    Packet = ?DISCONNECT_PACKET(?RC_PROTOCOL_ERROR),
    {ok, [{outgoing, Packet}, {close, protocol_error}], Channel} =
        emqx_channel:handle_in(?AUTH_PACKET(), Channel).

t_handle_in_frame_error(_) ->
    IdleChannelV5 = channel(#{conn_state => idle}),
    ?assertMatch(
        {shutdown, #{shutdown_count := bad_subqos, reason := bad_subqos}, _Chan},
        emqx_channel:handle_in({frame_error, bad_subqos}, IdleChannelV5)
    ),
    %% no CONNACK packet for v4
    ?assertMatch(
        {shutdown, #{shutdown_count := frame_too_large, cause := frame_too_large}, _Chan},
        emqx_channel:handle_in(
            {frame_error, #{cause => frame_too_large}}, v4(IdleChannelV5)
        )
    ),

    ConnectingChan = channel(#{conn_state => connecting}),
    ConnackPacket = ?CONNACK_PACKET(?RC_PACKET_TOO_LARGE),
    ?assertMatch(
        {shutdown,
            #{
                shutdown_count := frame_too_large,
                cause := frame_too_large,
                limit := 100,
                received := 101
            },
            ConnackPacket, _},
        emqx_channel:handle_in(
            {frame_error, #{cause => frame_too_large, received => 101, limit => 100}},
            ConnectingChan
        )
    ),

    DisconnectPacket = ?DISCONNECT_PACKET(?RC_PACKET_TOO_LARGE),
    ConnectedChan = channel(#{conn_state => connected}),
    ?assertMatch(
        {ok, [{outgoing, DisconnectPacket}, {close, frame_too_large}], _},
        emqx_channel:handle_in({frame_error, #{cause => frame_too_large}}, ConnectedChan)
    ),
    %% Any other frame error on an established connection closes under the
    %% single `frame_error' kind, never under a client-derived name.
    MalformedPacket = ?DISCONNECT_PACKET(?RC_MALFORMED_PACKET),
    ?assertMatch(
        {ok, [{outgoing, MalformedPacket}, {close, frame_error}], _},
        emqx_channel:handle_in(
            {frame_error, #{cause => invalid_property_code, property_code => 16#2B}},
            channel(#{conn_state => connected})
        )
    ),
    %% no DISCONNECT packet for v4
    ?assertMatch(
        {ok, {close, frame_too_large}, _},
        emqx_channel:handle_in({frame_error, #{cause => frame_too_large}}, v4(ConnectedChan))
    ),
    DisconnectedChan = channel(#{conn_state => disconnected}),
    {ok, DisconnectedChan} =
        emqx_channel:handle_in({frame_error, #{cause => frame_too_large}}, DisconnectedChan).

t_handle_in_expected_packet(_) ->
    Packet = ?DISCONNECT_PACKET(?RC_PROTOCOL_ERROR),
    {ok, [{outgoing, Packet}, {close, protocol_error}], _Chan} =
        emqx_channel:handle_in(packet, channel()).

t_process_connect(_) ->
    mock_cm_open_session(),
    {continue,
        [
            {event, {set_namespace, _}},
            {event, connected},
            {connack, ?CONNACK_PACKET(?RC_SUCCESS)}
        ],
        _Chan} =
        emqx_channel:post_process_connect(#{}, channel(#{conn_state => idle})).

t_process_publish_qos0(_) ->
    ok = meck:expect(emqx_broker, publish2, fun(Msg) -> {ok, [], Msg} end),
    Publish = ?PUBLISH_PACKET(?QOS_0, <<"t">>, 1, <<"payload">>),
    {ok, _Channel} = emqx_channel:process_publish(Publish, channel()).

t_process_publish_qos1(_) ->
    ok = meck:expect(emqx_broker, publish2, fun(Msg) -> {ok, [], Msg} end),
    Publish = ?PUBLISH_PACKET(?QOS_1, <<"t">>, 1, <<"payload">>),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_NO_MATCHING_SUBSCRIBERS)}, _Channel} =
        emqx_channel:process_publish(Publish, channel()).

%% Verify that ingress hook can effectively change a message that
%% is passed to authorization and then published
t_process_publish_message_ingress(_) ->
    TestPid = self(),
    ok = emqx_hooks:put(
        'message.ingress', {?MODULE, message_ingress, []}, ?HP_HIGHEST
    ),
    ok = meck:expect(emqx_access_control, authorize, fun(AuthzContext, Action, Topic) ->
        TestPid ! {authorized, AuthzContext, Action, Topic},
        allow
    end),
    ok = meck:expect(emqx_broker, publish2, fun(Msg) ->
        TestPid ! {published, Msg},
        {ok, [], Msg}
    end),
    Publish = ?PUBLISH_PACKET(?QOS_1, <<"source">>, 1, <<"payload">>),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_NO_MATCHING_SUBSCRIBERS)}, _Channel} =
        emqx_channel:process_publish(Publish, channel()),
    receive
        {authorized, AuthzContext, #{qos := ?QOS_1, retain := false}, <<"target">>} ->
            ?assertMatch(#{clientid := <<"clientid">>}, AuthzContext)
    after 1000 ->
        ct:fail(authorization_not_called_with_prepared_publish)
    end,
    receive
        {published, Msg} ->
            ?assertEqual(?QOS_1, emqx_message:qos(Msg)),
            ?assertEqual(<<"target">>, emqx_message:topic(Msg)),
            ?assertEqual(false, emqx_message:get_flag(retain, Msg)),
            ?assertEqual(value, emqx_message:get_header(ingress, Msg))
    after 1000 ->
        ct:fail(prepared_message_not_published)
    end.

t_process_publish_message_ingress_error(_) ->
    OldDenyAction = emqx:get_config([authorization, deny_action], ignore),
    {ok, _} = emqx:update_config([authorization, deny_action], ignore),
    on_exit(fun() ->
        {ok, _} = emqx:update_config([authorization, deny_action], OldDenyAction)
    end),
    ok = emqx_hooks:put(
        'message.ingress', {?MODULE, message_ingress_error, []}, ?HP_HIGHEST
    ),
    on_exit(fun() ->
        emqx_hooks:del('message.ingress', {?MODULE, message_ingress_error})
    end),
    ok = meck:expect(emqx_broker, publish2, fun(_) -> ct:fail(message_was_published) end),
    Publish = ?PUBLISH_PACKET(?QOS_1, <<"source">>, 1, <<"payload">>),
    ?assertMatch(
        {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_NOT_AUTHORIZED)}, _},
        emqx_channel:process_publish(Publish, channel())
    ).

t_process_subscribe(_) ->
    ok = meck:expect(emqx_session, subscribe, fun(_, _, _, Session) -> {ok, Session} end),
    TopicFilters = [TopicFilter = {<<"+">>, ?DEFAULT_SUBOPTS}],
    {[{TopicFilter, ?RC_SUCCESS}], _Channel} =
        emqx_channel:post_process_subscribe(TopicFilters, channel()).

t_process_unsubscribe(_) ->
    ok = meck:expect(emqx_session, unsubscribe, fun(_, _, _, Session) -> {ok, Session} end),
    TopicFilters = [{<<"+">>, ?DEFAULT_SUBOPTS}],
    {[?RC_SUCCESS], _Channel} = emqx_channel:post_process_unsubscribe(TopicFilters, #{}, channel()).

t_quota_qos0(_) ->
    timer:sleep(1200),
    ok = meck:expect(emqx_broker, publish2, fun(Msg) ->
        {ok, [{node(), <<"topic">>, {ok, 4}}], Msg}
    end),
    Chann = channel(
        clientinfo(#{listener => 'tcp:low_message_rate'}),
        #{conn_state => connected},
        #{listener => {tcp, low_message_rate}}
    ),
    Pub = ?PUBLISH_PACKET(?QOS_0, <<"topic">>, undefined, <<"payload">>),

    Metric = 'messages.dropped.quota_exceeded',
    M1 = emqx_metrics:val_global(Metric),
    ParentMetric = 'messages.dropped',
    M2 = emqx_metrics:val_global(ParentMetric),
    {ok, Chann1} = emqx_channel:handle_in(Pub, Chann),
    {ok, Chann2} = emqx_channel:handle_in(Pub, Chann1),
    ?assertEqual(M1 + 1, emqx_metrics:val_global(Metric)),
    ?assertEqual(M2 + 1, emqx_metrics:val_global(ParentMetric)),
    timer:sleep(1200),
    {ok, _} = emqx_channel:handle_in(Pub, Chann2),
    %% No longer exceeds quota
    ?assertEqual(M1 + 1, emqx_metrics:val_global(Metric)),
    ?assertEqual(M2 + 1, emqx_metrics:val_global(ParentMetric)),
    ok.

t_quota_qos1(_) ->
    timer:sleep(1200),
    ok = meck:expect(emqx_broker, publish2, fun(Msg) ->
        {ok, [{node(), <<"topic">>, {ok, 4}}], Msg}
    end),
    Chann = channel(
        clientinfo(#{listener => 'tcp:low_message_rate'}),
        #{conn_state => connected},
        #{listener => {tcp, low_message_rate}}
    ),
    Pub = ?PUBLISH_PACKET(?QOS_1, <<"topic">>, 1, <<"payload">>),
    Rejected = 'messages.rejected.quota_exceeded',
    Dropped = 'messages.dropped.quota_exceeded',
    Rejected0 = emqx_metrics:val_global(Rejected),
    Dropped0 = emqx_metrics:val_global(Dropped),
    %% Quota per connections
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, Chann1} =
        emqx_channel:handle_in(Pub, Chann),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_QUOTA_EXCEEDED)}, Chann2} =
        emqx_channel:handle_in(Pub, Chann1),
    timer:sleep(1200),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, Chann3} =
        emqx_channel:handle_in(Pub, Chann2),
    %% Quota in overall
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_QUOTA_EXCEEDED)}, _} =
        emqx_channel:handle_in(Pub, Chann3),
    %% Rate-limited QoS 1 publishes are rejected, not dropped.
    ?assertEqual(Rejected0 + 2, emqx_metrics:val_global(Rejected)),
    ?assertEqual(Dropped0, emqx_metrics:val_global(Dropped)),
    ok.

t_quota_qos2(_) ->
    timer:sleep(1200),
    ok = meck:expect(emqx_broker, publish2, fun(Msg) ->
        {ok, [{node(), <<"topic">>, {ok, 4}}], Msg}
    end),
    Chann = channel(
        clientinfo(#{listener => 'tcp:low_message_rate'}),
        #{conn_state => connected},
        #{listener => {tcp, low_message_rate}}
    ),
    Pub1 = ?PUBLISH_PACKET(?QOS_2, <<"topic">>, 1, <<"payload">>),
    Pub2 = ?PUBLISH_PACKET(?QOS_2, <<"topic">>, 2, <<"payload">>),
    Pub3 = ?PUBLISH_PACKET(?QOS_2, <<"topic">>, 3, <<"payload">>),
    Pub4 = ?PUBLISH_PACKET(?QOS_2, <<"topic">>, 4, <<"payload">>),
    Rejected = 'messages.rejected.quota_exceeded',
    Dropped = 'messages.dropped.quota_exceeded',
    Rejected0 = emqx_metrics:val_global(Rejected),
    Dropped0 = emqx_metrics:val_global(Dropped),
    %% Quota per connections
    {ok, {outgoing, ?PUBREC_PACKET(1, ?RC_SUCCESS)}, Chann1} =
        emqx_channel:handle_in(Pub1, Chann),
    {ok, {outgoing, ?PUBREC_PACKET(2, ?RC_QUOTA_EXCEEDED)}, Chann2} =
        emqx_channel:handle_in(Pub2, Chann1),
    timer:sleep(1200),
    {ok, {outgoing, ?PUBREC_PACKET(3, ?RC_SUCCESS)}, Chann3} =
        emqx_channel:handle_in(Pub3, Chann2),
    %% Quota in overall
    {ok, {outgoing, ?PUBREC_PACKET(4, ?RC_QUOTA_EXCEEDED)}, _} =
        emqx_channel:handle_in(Pub4, Chann3),
    %% Rate-limited QoS 2 publishes are rejected, not dropped.
    ?assertEqual(Rejected0 + 2, emqx_metrics:val_global(Rejected)),
    ?assertEqual(Dropped0, emqx_metrics:val_global(Dropped)),
    ok.

t_quota_bytes(_) ->
    timer:sleep(1200),
    ok = meck:expect(emqx_broker, publish2, fun(Msg) ->
        {ok, [{node(), <<"topic">>, {ok, 4}}], Msg}
    end),
    Chann = channel(
        clientinfo(#{listener => 'tcp:low_byte_rate'}),
        #{conn_state => connected},
        #{listener => {tcp, low_byte_rate}}
    ),
    Pub = ?PUBLISH_PACKET(?QOS_1, <<"topic">>, 1, <<"payload">>),
    %% Quota per connections
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, Chann1} =
        emqx_channel:handle_in(Pub, Chann),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_QUOTA_EXCEEDED)}, Chann2} =
        emqx_channel:handle_in(Pub, Chann1),
    timer:sleep(1200),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, Chann3} =
        emqx_channel:handle_in(Pub, Chann2),
    %% Quota in overall
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_QUOTA_EXCEEDED)}, _} =
        emqx_channel:handle_in(Pub, Chann3),
    ok.

-doc "A channel without a limiter container keeps none while only non-consuming packets arrive.".
t_quota_lazy_stays_absent(_) ->
    Chann = channel(#{conn_state => connected, quota => undefined}),
    {ok, {outgoing, ?PACKET(?PINGRESP)}, Chann1} =
        emqx_channel:handle_in(?PACKET(?PINGREQ), Chann),
    ?assertEqual(undefined, emqx_channel:info(quota, Chann1)).

-doc "refresh_quota/1 builds the limiter container when a limit is set, and the limit applies.".
t_quota_lazy_build_on_refresh(_) ->
    timer:sleep(1200),
    ok = meck:expect(emqx_broker, publish2, fun(Msg) ->
        {ok, [{node(), <<"topic">>, {ok, 4}}], Msg}
    end),
    Chann = channel(
        clientinfo(#{listener => 'tcp:low_message_rate'}),
        #{conn_state => connected, quota => undefined},
        #{listener => {tcp, low_message_rate}}
    ),
    ?assertEqual(undefined, emqx_channel:info(quota, Chann)),
    Chann1 = emqx_channel:refresh_quota(Chann),
    ?assertNotEqual(undefined, emqx_channel:info(quota, Chann1)),
    Pub = ?PUBLISH_PACKET(?QOS_1, <<"topic">>, 1, <<"payload">>),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, Chann2} =
        emqx_channel:handle_in(Pub, Chann1),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_QUOTA_EXCEEDED)}, _} =
        emqx_channel:handle_in(Pub, Chann2),
    ok.

-doc "Publish does not check the limiter config while the channel has no container.".
t_quota_lazy_publish_skips_config(_) ->
    ok = meck:expect(emqx_broker, publish2, fun(Msg) ->
        {ok, [{node(), <<"topic">>, {ok, 4}}], Msg}
    end),
    Chann = channel(
        clientinfo(#{listener => 'tcp:low_message_rate'}),
        #{conn_state => connected, quota => undefined},
        #{listener => {tcp, low_message_rate}}
    ),
    Pub = ?PUBLISH_PACKET(?QOS_1, <<"topic">>, 1, <<"payload">>),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, Chann1} =
        emqx_channel:handle_in(Pub, Chann),
    ?assertEqual(undefined, emqx_channel:info(quota, Chann1)).

-doc "A rate limit configured after connect applies to a channel that built its container lazily.".
t_quota_lazy_hot_update(_) ->
    ListenerId = 'tcp:lazy_hot_update',
    DefaultConf = emqx_config:get_listener_conf(tcp, default, []),
    emqx_config:put_listener_conf(tcp, lazy_hot_update, [], DefaultConf),
    ok = emqx_limiter:create_listener_limiters(ListenerId, #{}),
    try
        ok = meck:expect(emqx_broker, publish2, fun(Msg) ->
            {ok, [{node(), <<"topic">>, {ok, 4}}], Msg}
        end),
        Chann = channel(
            clientinfo(#{listener => ListenerId}),
            #{conn_state => connected, quota => undefined},
            #{listener => {tcp, lazy_hot_update}}
        ),
        Pub = ?PUBLISH_PACKET(?QOS_1, <<"topic">>, 1, <<"payload">>),
        %% No limit configured: both publishes pass and no container is built.
        {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, Chann1} =
            emqx_channel:handle_in(Pub, Chann),
        ?assertEqual(undefined, emqx_channel:info(quota, Chann1)),
        {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, Chann2} =
            emqx_channel:handle_in(Pub, Chann1),
        ?assertEqual(undefined, emqx_channel:info(quota, Chann2)),
        ?assertEqual(undefined, emqx_channel:info(quota, emqx_channel:refresh_quota(Chann2))),
        %% Configure a tight rate at runtime; the limit applies after the next refresh,
        %% which the connection runs on its stats timer.
        {ok, MessagesRate} = emqx_limiter_schema:to_rate("1/s"),
        ok = emqx_limiter:update_listener_limiters(ListenerId, #{messages_rate => MessagesRate}),
        timer:sleep(1200),
        Chann3 = emqx_channel:refresh_quota(Chann2),
        ?assertNotEqual(undefined, emqx_channel:info(quota, Chann3)),
        {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, Chann4} =
            emqx_channel:handle_in(Pub, Chann3),
        {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_QUOTA_EXCEEDED)}, _} =
            emqx_channel:handle_in(Pub, Chann4),
        ok
    after
        emqx_limiter:delete_listener_limiters(ListenerId)
    end.

-doc "refresh_quota/1 also resolves the session delivery limiter placeholder.".
t_quota_refresh_resolves_session_limiter(_) ->
    ListenerId = 'tcp:session_limiter_refresh',
    DefaultConf = emqx_config:get_listener_conf(tcp, default, []),
    emqx_config:put_listener_conf(tcp, session_limiter_refresh, [], DefaultConf),
    ok = emqx_limiter:create_listener_limiters(ListenerId, #{}),
    try
        ClientInfo = clientinfo(#{listener => ListenerId}),
        Chann = channel(
            ClientInfo,
            #{conn_state => connected, quota => undefined, session => session(ClientInfo, #{})},
            #{listener => {tcp, session_limiter_refresh}}
        ),
        #session{quota = {lazy, ListenerId}} = emqx_channel:info(session_state, Chann),
        {ok, MessagesRate} = emqx_limiter_schema:to_rate("2/1s"),
        ok = emqx_limiter:update_listener_limiters(ListenerId, #{
            delivery_messages_rate => MessagesRate
        }),
        Chann1 = emqx_channel:refresh_quota(Chann),
        ?assertMatch(#session{quota = #{}}, emqx_channel:info(session_state, Chann1))
    after
        emqx_limiter:delete_listener_limiters(ListenerId)
    end.

-doc "Subscribing without any finite channel limit builds no limiter container.".
t_quota_stays_absent_on_subscribe(_) ->
    ok = meck:expect(
        emqx_session,
        subscribe,
        fun(_, _, _, Session) -> {ok, Session} end
    ),
    Chann = channel(#{conn_state => connected, quota => undefined}),
    TopicFilters = [{<<"+">>, ?DEFAULT_SUBOPTS}],
    Subscribe = ?SUBSCRIBE_PACKET(1, #{}, TopicFilters),
    Replies = [{outgoing, ?SUBACK_PACKET(1, [?QOS_0])}, {event, updated}],
    {ok, Replies, Chann1} = emqx_channel:handle_in(Subscribe, Chann),
    ?assertEqual(undefined, emqx_channel:info(quota, Chann1)).

t_mount_will_msg(_) ->
    Self = self(),
    ClientInfo = clientinfo(#{mountpoint => <<"prefix/">>}),
    Msg = emqx_message:make(test, <<"will_topic">>, <<"will_payload">>),
    Channel = channel(#{clientinfo => ClientInfo, will_msg => Msg}),

    ok = meck:expect(emqx_broker, publish2, fun(M) -> Self ! {pub, M} end),

    {shutdown, kicked, ok, ?DISCONNECT_PACKET(?RC_ADMINISTRATIVE_ACTION), _} = emqx_channel:handle_call(
        kick, Channel
    ),
    receive
        {pub, #message{topic = <<"prefix/will_topic">>}} -> ok
    after 200 -> exit(will_message_not_published_or_not_correct)
    end.

%%--------------------------------------------------------------------
%% Test cases for handle_deliver
%%--------------------------------------------------------------------

t_handle_deliver(_) ->
    Msg0 = emqx_message:make(test, ?QOS_1, <<"t1">>, <<"qos1">>),
    Msg1 = emqx_message:make(test, ?QOS_2, <<"t2">>, <<"qos2">>),
    Delivers = [{deliver, <<"+">>, Msg0}, {deliver, <<"+">>, Msg1}],
    {ok, {outgoing, Packets}, _Ch} = emqx_channel:handle_deliver(Delivers, channel()),
    ?assertEqual([?QOS_1, ?QOS_2], [emqx_packet:qos(Pkt) || Pkt <- Packets]).

t_handle_deliver_nl(_) ->
    ClientInfo = clientinfo(#{clientid => <<"clientid">>}),
    Session = session(ClientInfo, #{subscriptions => #{<<"t1">> => #{nl => 1}}}),
    Channel = channel(#{clientinfo => ClientInfo, session => Session}),
    Msg = emqx_message:make(<<"clientid">>, ?QOS_1, <<"t1">>, <<"qos1">>),
    NMsg = emqx_message:set_flag(nl, Msg),
    {ok, _} = emqx_channel:handle_deliver([{deliver, <<"t1">>, NMsg}], Channel).

%%--------------------------------------------------------------------
%% Test cases for handle_out
%%--------------------------------------------------------------------

t_handle_out_publish(_) ->
    Channel = channel(#{conn_state => connected}),
    Pub0 = {undefined, emqx_message:make(<<"t">>, <<"qos0">>)},
    Pub1 = {1, emqx_message:make(<<"c">>, ?QOS_1, <<"t">>, <<"qos1">>)},
    {ok, {outgoing, Packets}, _NChannel} =
        emqx_channel:handle_out(publish, [Pub0, Pub1], Channel),
    ?assertEqual(2, length(Packets)).

t_handle_out_publish_1(_) ->
    Msg = emqx_message:make(<<"clientid">>, ?QOS_1, <<"t">>, <<"payload">>),
    {ok, {outgoing, ?PUBLISH_PACKET(?QOS_1, <<"t">>, 1, <<"payload">>)}, _Chan} =
        emqx_channel:handle_out(publish, [{1, Msg}], channel()).

t_handle_out_connack_success(_) ->
    {continue,
        [
            {event, {set_namespace, _}},
            {event, connected},
            {connack, ?CONNACK_PACKET(?RC_SUCCESS, 0, _)}
        ],
        Channel} =
        emqx_channel:handle_out(connack, {?RC_SUCCESS, 0, #{}}, channel()),
    ?assertEqual(connected, emqx_channel:info(conn_state, Channel)).

t_handle_out_connack_response_information(_) ->
    mock_cm_open_session(),
    emqx_config:put_zone_conf(default, [mqtt, response_information], <<"test">>),
    IdleChannel = channel(#{conn_state => idle}),
    {continue,
        [
            {event, {set_namespace, _}},
            {event, connected},
            {connack, ?CONNACK_PACKET(?RC_SUCCESS, 0, #{'Response-Information' := <<"test">>})}
        ],
        _} = emqx_channel:handle_in(
        ?CONNECT_PACKET(connpkt(#{'Request-Response-Information' => 1})),
        IdleChannel
    ).

t_handle_out_connack_not_response_information(_) ->
    mock_cm_open_session(),
    emqx_config:put_zone_conf(default, [mqtt, response_information], test),
    IdleChannel = channel(#{conn_state => idle}),
    {continue,
        [
            {event, {set_namespace, _}},
            {event, connected},
            {connack, ?CONNACK_PACKET(?RC_SUCCESS, 0, AckProps)}
        ],
        _} =
        emqx_channel:handle_in(
            ?CONNECT_PACKET(connpkt(#{'Request-Response-Information' => 0})),
            IdleChannel
        ),
    ?assertEqual(false, maps:is_key('Response-Information', AckProps)).

t_handle_out_connack_failure(_) ->
    {shutdown, not_authorized, ?CONNACK_PACKET(?RC_NOT_AUTHORIZED), _Chan} =
        emqx_channel:handle_out(connack, ?RC_NOT_AUTHORIZED, channel()).

t_handle_out_puback(_) ->
    Channel = channel(#{conn_state => connected}),
    {ok, {outgoing, ?PUBACK_PACKET(1, ?RC_SUCCESS)}, _NChannel} =
        emqx_channel:handle_out(puback, {1, ?RC_SUCCESS}, Channel).

t_handle_out_pubrec(_) ->
    Channel = channel(#{conn_state => connected}),
    {ok, {outgoing, ?PUBREC_PACKET(1, ?RC_SUCCESS)}, _NChannel} =
        emqx_channel:handle_out(pubrec, {1, ?RC_SUCCESS}, Channel).

t_handle_out_pubrel(_) ->
    Channel = channel(#{conn_state => connected}),
    {ok, {outgoing, ?PUBREL_PACKET(1)}, Channel1} =
        emqx_channel:handle_out(pubrel, {1, ?RC_SUCCESS}, Channel),
    {ok, {outgoing, ?PUBREL_PACKET(2, ?RC_SUCCESS)}, _Channel2} =
        emqx_channel:handle_out(pubrel, {2, ?RC_SUCCESS}, Channel1).

t_handle_out_pubcomp(_) ->
    {ok, {outgoing, ?PUBCOMP_PACKET(1, ?RC_SUCCESS)}, _Channel} =
        emqx_channel:handle_out(pubcomp, {1, ?RC_SUCCESS}, channel()).

t_handle_out_suback(_) ->
    Replies = [{outgoing, ?SUBACK_PACKET(1, [?QOS_2])}, {event, updated}],
    {ok, Replies, _Chan} = emqx_channel:handle_out(suback, {1, [?QOS_2]}, channel()).

t_handle_out_unsuback(_) ->
    Replies = [{outgoing, ?UNSUBACK_PACKET(1, [?RC_SUCCESS])}, {event, updated}],
    {ok, Replies, _Chan} = emqx_channel:handle_out(unsuback, {1, [?RC_SUCCESS]}, channel()).

t_handle_out_disconnect(_) ->
    Packet = ?DISCONNECT_PACKET(?RC_SUCCESS),
    {ok, [{outgoing, Packet}, {close, normal}], _Chan} =
        emqx_channel:handle_out(disconnect, ?RC_SUCCESS, channel()).

t_handle_out_unexpected(_) ->
    {ok, _Channel} = emqx_channel:handle_out(unexpected, <<"data">>, channel()).

%%--------------------------------------------------------------------
%% Test cases for handle_call
%%--------------------------------------------------------------------

t_handle_call_kick(_) ->
    Channelv5 = channel(),
    Channelv4 = v4(Channelv5),
    {shutdown, kicked, ok, _} = emqx_channel:handle_call(kick, Channelv4),
    {shutdown, kicked, ok, ?DISCONNECT_PACKET(?RC_ADMINISTRATIVE_ACTION), _} = emqx_channel:handle_call(
        kick, Channelv5
    ),

    DisconnectedChannelv5 = channel(#{conn_state => disconnected}),
    DisconnectedChannelv4 = v4(DisconnectedChannelv5),

    {shutdown, kicked, ok, _} = emqx_channel:handle_call(kick, DisconnectedChannelv5),
    {shutdown, kicked, ok, _} = emqx_channel:handle_call(kick, DisconnectedChannelv4).

t_handle_kicked_publish_will_msg(_) ->
    Self = self(),
    ok = meck:expect(emqx_broker, publish2, fun(M) -> Self ! {pub, M} end),

    ClientId = test,
    WillTopic = <<"will_topic">>,
    WillPayload = <<"will_payload">>,
    Msg = emqx_message:make(ClientId, WillTopic, WillPayload),

    {shutdown, kicked, ok, ?DISCONNECT_PACKET(?RC_ADMINISTRATIVE_ACTION), _} = emqx_channel:handle_call(
        kick, channel(#{will_msg => Msg})
    ),
    receive
        {pub, RecMsg} ->
            ?assertEqual(ClientId, RecMsg#message.from, #{msg => Msg}),
            ?assertEqual(WillTopic, RecMsg#message.topic, #{msg => Msg}),
            ?assertEqual(WillPayload, RecMsg#message.payload, #{msg => Msg}),
            ok
    after 5_000 ->
        ct:pal("expected message: ~p", [Msg]),
        ct:pal("~p mailbox: ~p", [?LINE, process_info(self(), messages)]),
        exit(will_message_not_published)
    end.

t_handle_call_discard(_) ->
    Packet = ?DISCONNECT_PACKET(?RC_SESSION_TAKEN_OVER),
    {shutdown, discarded, ok, Packet, _Channel} =
        emqx_channel:handle_call(discard, channel()).

t_handle_call_takeover_begin(_) ->
    %% The default test channel has session expiry interval 0: its session
    %% ends at the takeover, so the channel shuts down without replying.
    Packet = ?DISCONNECT_PACKET(?RC_SESSION_TAKEN_OVER),
    {shutdown, takenover, noreply, Packet, _Chan0} =
        emqx_channel:handle_call({takeover, 'begin'}, channel()),
    %% With a nonzero expiry interval the session is handed over.
    Channel = channel(),
    ConnInfo = emqx_channel:info(conninfo, Channel),
    NChannel = emqx_channel:set_field(
        conninfo, ConnInfo#{expiry_interval => 60000}, Channel
    ),
    {reply, _Session, _Chan} = emqx_channel:handle_call({takeover, 'begin'}, NChannel).

t_handle_call_takeover_end(_) ->
    ok = meck:expect(emqx_broker, unsubscribe, fun(_) -> ok end),
    %% The session must outlive the takeover for there to be anything to hand
    %% over: with the default expiry interval 0 the channel shuts down at
    %% `begin' instead of replying.
    Chan00 = channel(),
    ConnInfo = emqx_channel:info(conninfo, Chan00),
    Chan0 = emqx_channel:set_field(conninfo, ConnInfo#{expiry_interval => 60000}, Chan00),
    {reply, _, Chan1} =
        emqx_channel:handle_call({takeover, 'begin'}, Chan0),
    {shutdown, takenover, [], _, _Chan} =
        emqx_channel:handle_call({takeover, 'end'}, Chan1).

%% The channel resumed a session, and another connection tries to take the
%% session over before the channel handles `continue'. The takeover is refused,
%% and the channel finishes the resumption on `continue'.
t_handle_call_takeover_begin_during_resumption(_) ->
    Session = session(#{subscriptions => #{<<"t">> => ?DEFAULT_SUBOPTS}}),
    ok = meck:expect(emqx_cm, open_session, fun(_, _, _, _) ->
        {ok, #{session => Session, present => true, replay => replay_ctx}}
    end),
    RemoteMsg = emqx_message:make(<<"remote">>, ?QOS_1, <<"t">>, <<"remote">>),
    ok = meck:expect(emqx_cm, takeover_session_end, fun(replay_ctx) ->
        {ok, [{deliver, <<"t">>, RemoteMsg}]}
    end),
    {continue, _Replies, Chan0} =
        emqx_channel:handle_in(?CONNECT_PACKET(connpkt()), channel(#{conn_state => idle})),
    ConnInfo = emqx_channel:info(conninfo, Chan0),
    Chan1 = emqx_channel:set_field(conninfo, ConnInfo#{expiry_interval => 60000}, Chan0),
    ?assertMatch(
        {reply, {error, session_resuming}, Chan1},
        emqx_channel:handle_call({takeover, 'begin'}, Chan1)
    ),
    {ok, [{outgoing, Packets}, {event, updated}], _Chan2} =
        emqx_channel:handle_info(continue, Chan1),
    ?assertMatch([?PUBLISH_PACKET(_, <<"t">>, _, <<"remote">>)], Packets).

%% A takeover refused because the session is still resuming gives CONNACK
%% `server_busy'.
t_handle_in_connect_session_resuming(_) ->
    ok = meck:expect(emqx_cm, open_session, fun(_, _, _, _) ->
        {error, session_resuming}
    end),
    ConnPkt = (connpkt())#mqtt_packet_connect{proto_ver = ?MQTT_PROTO_V5, properties = #{}},
    {shutdown, server_busy, ?CONNACK_PACKET(?RC_SERVER_BUSY, 0, Props), _Chan} =
        emqx_channel:handle_in(?CONNECT_PACKET(ConnPkt), channel(#{conn_state => idle})),
    ?assertMatch(#{'Reason-String' := <<"SESSION_RESUMING">>}, Props).

t_handle_call_takeover_kick(_) ->
    Packet = ?DISCONNECT_PACKET(?RC_SESSION_TAKEN_OVER),
    {shutdown, takenover, ok, Packet, _Chan} =
        emqx_channel:handle_call(takeover_kick, channel()).

t_handle_call_unexpected(_) ->
    {reply, ignored, _Chan} = emqx_channel:handle_call(unexpected_req, channel()).

%%--------------------------------------------------------------------
%% Test cases for handle_info
%%--------------------------------------------------------------------

t_handle_info_subscribe(_) ->
    ok = meck:expect(emqx_session, subscribe, fun(_, _, _, Session) -> {ok, Session} end),
    {ok, _Chan} = emqx_channel:handle_info({subscribe, topic_filters()}, channel()).

t_internal_subscribe_bypasses_checks_in_legacy(_) ->
    TestPid = self(),
    ok = meck:expect(emqx_access_control, authorize, fun(_, _, _) ->
        TestPid ! authorization_checked,
        deny
    end),
    ok = meck:expect(emqx_session, subscribe, fun(_, Topic, _, Session) ->
        TestPid ! {subscribed, Topic},
        {ok, Session}
    end),
    ok = emqx_hooks:add(
        'client.subscribe', {?MODULE, on_client_subscribe, [TestPid]}, ?HP_HIGHEST
    ),
    on_exit(fun() ->
        emqx_hooks:del('client.subscribe', {?MODULE, on_client_subscribe})
    end),
    {ok, _Channel} = emqx_channel:handle_info(
        {subscribe, [{<<"legacy">>, ?DEFAULT_SUBOPTS}]}, channel()
    ),
    ?assertReceive({subscribed, <<"legacy">>}),
    ?assertNotReceive(authorization_checked),
    ?assertNotReceive({client_subscribe, _, _}).

t_internal_subscribe_checks_authz_and_runs_hook(_) ->
    TestPid = self(),
    ClientId = atom_to_binary(?FUNCTION_NAME),
    AllowedTopic = <<"regular/allowed">>,
    DeniedTopic = <<"regular/denied">>,
    AllowedSharedTopic = <<"shared/allowed">>,
    DeniedSharedTopic = <<"shared/denied">>,
    AllowedShare = #share{group = <<"group">>, topic = AllowedSharedTopic},
    AllowedTopics = [AllowedTopic, AllowedShare],
    on_exit(fun() ->
        emqx_hooks:del('client.subscribe', {?MODULE, on_client_subscribe})
    end),
    ok = meck:expect(emqx_access_control, authorize, fun
        (_, _, Denied) when Denied =:= DeniedTopic; Denied =:= DeniedSharedTopic -> deny;
        (_, _, _) -> allow
    end),
    ok = emqx_hooks:add(
        'client.subscribe', {?MODULE, on_client_subscribe, [TestPid]}, ?HP_HIGHEST
    ),
    TopicFilters = [
        {AllowedTopic, ?DEFAULT_SUBOPTS},
        {DeniedTopic, ?DEFAULT_SUBOPTS},
        {<<"$share/group/", AllowedSharedTopic/binary>>, ?DEFAULT_SUBOPTS},
        {<<"$share/group/", DeniedSharedTopic/binary>>, ?DEFAULT_SUBOPTS}
    ],
    ListenerId = 'tcp:default',
    ok = emqx_listeners:start_listener(ListenerId),
    on_exit(fun() ->
        emqx_listeners:stop_listener(ListenerId),
        emqx_limiter:create_listener_limiters(ListenerId, #{})
    end),
    {ok, Client} = emqtt:start_link(#{clientid => ClientId}),
    {ok, _} = emqtt:connect(Client),
    [ChannelPid] = emqx_cm:lookup_channels(ClientId),
    ChannelPid ! {subscribe, TopicFilters},
    {client_subscribe, #{}, HookTopicFilters} = ?assertReceive(
        {client_subscribe, #{}, _}, 1_000
    ),
    ok = snabbkaffe_diff:assert_lists_eq(
        AllowedTopics,
        [Topic || {Topic, _SubOpts} <- HookTopicFilters]
    ),
    snabbkaffe_diff:assert_lists_eq(
        lists:sort(AllowedTopics),
        channel_subscriptions(ClientId)
    ),
    emqtt:disconnect(Client).

t_internal_subscribe_checks_caps(_) ->
    ClientId = atom_to_binary(?FUNCTION_NAME),
    SimpleTopic = <<"simple">>,
    WildcardTopic = <<"wildcard/#">>,
    OldValue = emqx_config:get_zone_conf(default, [mqtt, wildcard_subscription]),
    on_exit(fun() ->
        emqx_config:put_zone_conf(default, [mqtt, wildcard_subscription], OldValue)
    end),
    emqx_config:put_zone_conf(default, [mqtt, wildcard_subscription], false),
    ListenerId = 'tcp:default',
    ok = emqx_listeners:start_listener(ListenerId),
    on_exit(fun() ->
        emqx_listeners:stop_listener(ListenerId),
        emqx_limiter:create_listener_limiters(ListenerId, #{})
    end),
    {ok, Client} = emqtt:start_link(#{clientid => ClientId}),
    {ok, _} = emqtt:connect(Client),
    [ChannelPid] = emqx_cm:lookup_channels(ClientId),
    ChannelPid !
        {subscribe, [
            {SimpleTopic, ?DEFAULT_SUBOPTS},
            {WildcardTopic, ?DEFAULT_SUBOPTS}
        ]},
    snabbkaffe_diff:assert_lists_eq(
        [SimpleTopic],
        channel_subscriptions(ClientId)
    ),
    emqtt:disconnect(Client).

t_handle_info_subscribe_honors_disconnect_deny_action(_) ->
    OldDenyAction = emqx:get_config([authorization, deny_action], ignore),
    {ok, _} = emqx:update_config([authorization, deny_action], disconnect),
    on_exit(fun() ->
        {ok, _} = emqx:update_config([authorization, deny_action], OldDenyAction)
    end),
    ok = meck:expect(emqx_access_control, authorize, fun(_, _, _) -> deny end),
    ?assertMatch(
        {ok, [{outgoing, ?DISCONNECT_PACKET(?RC_NOT_AUTHORIZED)}, {close, not_authorized}], _},
        emqx_channel:handle_info(
            {subscribe, [{<<"deny">>, ?DEFAULT_SUBOPTS}]}, channel()
        )
    ).

t_handle_info_force_subscribe_bypasses_checks_and_hooks(_) ->
    TestPid = self(),
    ok = meck:expect(emqx_access_control, authorize, fun(_, _, _) -> deny end),
    ok = meck:expect(emqx_session, subscribe, fun(_, Topic, _, Session) ->
        TestPid ! {subscribed, Topic},
        {ok, Session}
    end),
    ok = emqx_hooks:add(
        'client.subscribe', {?MODULE, on_client_subscribe, [TestPid]}, ?HP_HIGHEST
    ),
    on_exit(fun() ->
        emqx_hooks:del('client.subscribe', {?MODULE, on_client_subscribe})
    end),
    {ok, _Channel} = emqx_channel:handle_info(
        {force_subscribe, [{<<"forced">>, ?DEFAULT_SUBOPTS}]}, channel()
    ),
    ?assertReceive({subscribed, <<"forced">>}),
    ?assertNotReceive({client_subscribe, _, _}).

t_handle_info_unsubscribe(_) ->
    ok = meck:expect(emqx_session, unsubscribe, fun(_, _, _, Session) -> {ok, Session} end),
    {ok, _Chan} = emqx_channel:handle_info({unsubscribe, topic_filters()}, channel()).

t_handle_info_sock_closed(_) ->
    Channel = channel(#{conn_state => disconnected}),
    {ok, Channel} = emqx_channel:handle_info({sock_closed, reason}, Channel).

-doc "Checks that an info message without delivers does not run the delivery path.".
t_handle_info_no_delivers(_) ->
    Channel = channel(#{conn_state => disconnected}),
    ?assertEqual({ok, Channel}, emqx_channel:handle_info(unknown_info, Channel)).

%%--------------------------------------------------------------------
%% Test cases for handle_timeout
%%--------------------------------------------------------------------

-define(CUSTOM_TIMER_TIMEOUT_LONG, 500).
-define(CUSTOM_TIMER_TIMEOUT, 100).
-define(CUSTOM_TIMER_TIMEOUT_SHORT, 20).

-doc """
For a QUIC connection, `ensure_keepalive/2` sets the connection idle timeout from
the socket in the channel's own `conninfo`.
""".
t_ensure_keepalive_quic_idle_timeout(_) ->
    ok = meck:new(quicer, [non_strict, no_link]),
    ok = meck:expect(quicer, setopt, fun(_, _, _, _) -> ok end),
    try
        Conn = make_ref(),
        Channel = channel(#{conninfo => quic_conninfo(Conn)}),
        _ = emqx_channel:ensure_keepalive(#{'Server-Keep-Alive' => 10}, Channel),
        #{keepalive_multiplier := Mul} = emqx_config:get_zone_conf(default, [mqtt]),
        ?assertEqual(
            [[Conn, settings, #{idle_timeout_ms => timer:seconds(10 * Mul)}, false]],
            [Args || {_, {quicer, setopt, Args}, _} <- meck:history(quicer)]
        )
    after
        meck:unload(quicer)
    end.

-doc """
For a TCP connection, `ensure_keepalive/2` does not touch QUIC settings.
""".
t_ensure_keepalive_tcp_no_quic_setopt(_) ->
    ok = meck:new(quicer, [non_strict, no_link]),
    ok = meck:expect(quicer, setopt, fun(_, _, _, _) -> ok end),
    try
        Channel = channel(),
        _ = emqx_channel:ensure_keepalive(#{'Server-Keep-Alive' => 10}, Channel),
        ?assertEqual(0, meck:num_calls(quicer, setopt, '_'))
    after
        meck:unload(quicer)
    end.

quic_conninfo(Conn) ->
    ConnInfo = emqx_channel:info(conninfo, channel()),
    ConnInfo#{socktype => quic, sock => {quic, Conn, make_ref(), #{}}}.

t_handle_timeout_keepalive(_) ->
    TRef = make_ref(),
    Channel = emqx_channel:set_field(timers, #{keepalive => TRef}, channel()),
    {ok, _Chan} = emqx_channel:handle_timeout(make_ref(), {keepalive, 10}, Channel).

-doc "Delivery retries retransmit unacknowledged messages, rearm the timer, and stop after PUBACK.".
t_handle_timeout_retry_delivery(_) ->
    Session = session(#{retry_interval => ?CUSTOM_TIMER_TIMEOUT_SHORT}),
    Channel = channel(#{session => Session}),
    Msg = emqx_message:make(test, ?QOS_1, <<"t">>, <<"payload">>),
    {ok, {outgoing, ?PUBLISH_PACKET(?QOS_1, <<"t">>, PacketId, <<"payload">>)}, Chan1} =
        emqx_channel:handle_deliver([{deliver, <<"t">>, Msg}], Channel),
    Timer = {emqx_session, retry_delivery},
    TRef1 = maps:get(Timer, emqx_channel:info(timers, Chan1)),
    ?assertReceive({timeout, TRef1, Timer}),
    {ok, {outgoing, Retry}, Chan2} = emqx_channel:handle_timeout(TRef1, Timer, Chan1),
    ?assertMatch(?PUBLISH_PACKET(?QOS_1, <<"t">>, PacketId, <<"payload">>), Retry),
    ?assertMatch(#mqtt_packet{header = #mqtt_packet_header{dup = true}}, Retry),
    TRef2 = maps:get(Timer, emqx_channel:info(timers, Chan2)),
    ?assertNotEqual(TRef1, TRef2),
    {ok, Chan3} = emqx_channel:handle_in(?PUBACK_PACKET(PacketId), Chan2),
    ?assertEqual(0, emqx_channel:info({session, inflight_cnt}, Chan3)),
    ?assertReceive({timeout, TRef2, Timer}),
    {ok, Chan4} = emqx_channel:handle_timeout(TRef2, Timer, Chan3),
    ?assertNot(maps:is_key(Timer, emqx_channel:info(timers, Chan4))).

t_handle_timeout_expire_awaiting_rel(_) ->
    TRef = make_ref(),
    Channel = emqx_channel:set_field(timers, #{expire_awaiting_rel => TRef}, channel()),
    {ok, _Chan} = emqx_channel:handle_timeout(TRef, expire_awaiting_rel, Channel).

t_handle_timeout_expire_session(_) ->
    TRef = make_ref(),
    Channel = emqx_channel:set_field(timers, #{expire_session => TRef}, channel()),
    {shutdown, expired, _Chan} = emqx_channel:handle_timeout(TRef, expire_session, Channel).

t_handle_timeout_will_message(_) ->
    {ok, _Chan} = emqx_channel:handle_timeout(make_ref(), will_message, channel()).

t_handle_custom_timers(_) ->
    Channel = channel(#{
        conn_state => connected,
        conn_flags => [],
        session => {?MODULE, #{}}
    }),
    %% Sets `signal1` timer:
    {ok, Chan1} = emqx_channel:handle_signal(
        {connection, congested, #{retry => ?CUSTOM_TIMER_TIMEOUT}},
        Channel
    ),
    %% Sets `signal2` timer:
    {ok, Chan2} = emqx_channel:handle_signal(
        {connection, decongested, #{retry => ?CUSTOM_TIMER_TIMEOUT_LONG}},
        Chan1
    ),
    %% Changing timeout is ignored for `set_timer`:
    {ok, Chan3} = emqx_channel:handle_signal(
        {connection, congested, #{retry => ?CUSTOM_TIMER_TIMEOUT_LONG}},
        Chan2
    ),
    {timeout, T1Ref, T1Msg} =
        ?assertReceive({timeout, _, {emqx_session, signal1}}, ?CUSTOM_TIMER_TIMEOUT * 2),
    %% Sets `msg1` timer:
    {ok, {outgoing, ?PUBLISH_PACKET(0, <<"a/b">>, 1, <<"1">>)}, Chan4} =
        emqx_channel:handle_timeout(T1Ref, T1Msg, Chan3),
    %% Resets `msg1` timer to a shorter timeout:
    {ok, {outgoing, ?PUBLISH_PACKET(0, <<"c/d">>, 2, <<"2">>)}, Chan5} =
        emqx_channel:handle_timeout(make_ref(), {emqx_session, retry_delivery}, Chan4),
    {timeout, T2Ref, T2Msg} =
        ?assertReceive({timeout, _, {emqx_session, msg1}}, ?CUSTOM_TIMER_TIMEOUT_SHORT * 2),
    %% Clears `signal2` timer:
    {ok, _Chan} = emqx_channel:handle_timeout(T2Ref, T2Msg, Chan5),
    ?assertNotReceive({timeout, _, _}, ?CUSTOM_TIMER_TIMEOUT_LONG * 2).

%%--------------------------------------------------------------------
%% Mocked session module
%%--------------------------------------------------------------------

handle_signal(_ClientInfo, {connection, congested, #{retry := Timeout}}, {?MODULE, Session}) ->
    Effect = {set_timer, signal1, Timeout},
    {Effect, [], {?MODULE, Session}};
handle_signal(_ClientInfo, {connection, decongested, #{retry := Timeout}}, {?MODULE, Session}) ->
    Effect = {set_timer, signal2, Timeout},
    {Effect, [], {?MODULE, Session}}.

info(created_at, {?MODULE, _Session}) ->
    0.

handle_timeout(_ClientInfo, signal1, [congested], {?MODULE, Session}) ->
    Msg = emqx_message:make(<<"a/b">>, <<"1">>),
    Effect = {reset_timer, msg1, ?CUSTOM_TIMER_TIMEOUT_LONG},
    {Effect, [{1, Msg}], {?MODULE, Session}};
handle_timeout(_ClientInfo, retry_delivery, [congested], {?MODULE, Session}) ->
    Msg = emqx_message:make(<<"c/d">>, <<"2">>),
    Effect = {reset_timer, msg1, ?CUSTOM_TIMER_TIMEOUT_SHORT},
    {Effect, [{2, Msg}], {?MODULE, Session}};
handle_timeout(_ClientInfo, msg1, [congested], {?MODULE, Session}) ->
    Effect = {reset_timer, signal2, infinity},
    {Effect, [], {?MODULE, Session}}.

%%--------------------------------------------------------------------
%% Test cases for internal functions
%%--------------------------------------------------------------------

t_enrich_conninfo(_) ->
    {ok, _Chan} = emqx_channel:enrich_conninfo(connpkt(), channel()).

t_enrich_client(_) ->
    {ok, _ConnPkt, _Chan} = emqx_channel:enrich_client(connpkt(), channel()).

t_auth_connect(_) ->
    {ok, _, _Chan} = emqx_channel:process_authenticate(?CONNECT_PACKET(connpkt()), channel()).

-doc "MQTTv5 keeps alias state even when both alias limits are zero.".
t_topic_aliases_zero_limits(_) ->
    Original = emqx_config:get_zone_conf(default, [mqtt, max_topic_alias]),
    on_exit(fun() -> emqx_config:put_zone_conf(default, [mqtt, max_topic_alias], Original) end),
    emqx_config:put_zone_conf(default, [mqtt, max_topic_alias], 0),
    ConnPkt = (connpkt())#mqtt_packet_connect{proto_ver = ?MQTT_PROTO_V5, properties = #{}},
    Channel = emqx_channel:init_topic_aliases(ConnPkt, channel()),
    ?assertNotEqual(Channel, emqx_channel:set_field(topic_aliases, undefined, Channel)),
    ?assertEqual(#{inbound => 0, outbound => 0}, emqx_channel:info(alias_maximum, Channel)).

-doc "Alias lookup resolves the topic before message conversion.".
t_publish_process_alias(_) ->
    Props = #{'Topic-Alias' => 1, 'User-Property' => [{<<"k">>, <<"v">>}]},
    Packet = ?PUBLISH_PACKET(?QOS_1, <<>>, 1, Props, <<"payload">>),
    Registration = ?PUBLISH_PACKET(?QOS_1, <<"t">>, 1, Props, <<"payload">>),
    {ok, _, Channel} = emqx_channel:publish_process_alias(Registration, channel()),
    CleanProps = maps:remove('Topic-Alias', Props),
    ?assertMatch(
        {ok, #message{topic = <<"t">>, headers = #{properties := CleanProps}}, Channel},
        emqx_channel:publish_process_alias(Packet, Channel)
    ).

-doc "Alias registration saves the topic before message conversion.".
t_publish_process_alias_register(_) ->
    Props = #{'Topic-Alias' => 1},
    Packet = ?PUBLISH_PACKET(?QOS_1, <<"t">>, 1, Props, <<"payload">>),
    {ok, #message{topic = <<"t">>}, Channel} = emqx_channel:publish_process_alias(
        Packet, channel()
    ),
    Lookup = ?PUBLISH_PACKET(?QOS_1, <<>>, 1, Props, <<"payload">>),
    ?assertMatch(
        {ok, #message{topic = <<"t">>}, Channel},
        emqx_channel:publish_process_alias(Lookup, Channel)
    ).

-doc "Unknown aliases stop the publish chain with a protocol error.".
t_publish_process_alias_inexistent_alias(_) ->
    Packet = ?PUBLISH_PACKET(?QOS_1, <<>>, 1, #{'Topic-Alias' => 1}, <<"payload">>),
    Channel = channel(),
    ?assertEqual(
        {error, ?RC_PROTOCOL_ERROR, Channel},
        emqx_channel:publish_process_alias(Packet, Channel)
    ).

t_packing_alias(_) ->
    Packet1 = #mqtt_packet{
        variable = #mqtt_packet_publish{
            topic_name = <<"x">>,
            properties = #{'User-Property' => [{<<"k">>, <<"v">>}]}
        }
    },
    Packet2 = #mqtt_packet{variable = #mqtt_packet_publish{topic_name = <<"y">>}},
    Channel = channel_with_alias_maximum(1),

    {RePacket1, NChannel1} = emqx_channel:packing_alias(Packet1, Channel),
    ?assertEqual(
        #mqtt_packet{
            variable = #mqtt_packet_publish{
                topic_name = <<"x">>,
                properties = #{
                    'Topic-Alias' => 1,
                    'User-Property' => [{<<"k">>, <<"v">>}]
                }
            }
        },
        RePacket1
    ),

    {RePacket2, NChannel2} = emqx_channel:packing_alias(Packet1, NChannel1),
    ?assertEqual(
        #mqtt_packet{
            variable = #mqtt_packet_publish{
                topic_name = <<>>,
                properties = #{
                    'Topic-Alias' => 1,
                    'User-Property' => [{<<"k">>, <<"v">>}]
                }
            }
        },
        RePacket2
    ),

    {RePacket3, _} = emqx_channel:packing_alias(Packet2, NChannel2),
    ?assertEqual(
        #mqtt_packet{variable = #mqtt_packet_publish{topic_name = <<"y">>, properties = #{}}},
        RePacket3
    ),

    ?assertMatch(
        {#mqtt_packet{variable = #mqtt_packet_publish{topic_name = <<"z">>}}, _},
        emqx_channel:packing_alias(
            #mqtt_packet{variable = #mqtt_packet_publish{topic_name = <<"z">>}},
            channel()
        )
    ).

-doc "Disabled outbound aliases remove stored aliases and preserve other packet fields.".
t_packing_alias_disabled(_) ->
    Props = #{'Topic-Alias' => 7, 'User-Property' => [{<<"k">>, <<"v">>}]},
    Publish = #mqtt_packet_publish{topic_name = <<"t">>, properties = Props},
    Channel = channel_with_alias_maximum(0),
    Packet = #mqtt_packet{variable = Publish},
    Expected = Packet#mqtt_packet{
        variable = Publish#mqtt_packet_publish{properties = maps:remove('Topic-Alias', Props)}
    },
    ?assertEqual({Expected, Channel}, emqx_channel:packing_alias(Packet, Channel)).

-doc "A full outbound alias table removes stored aliases for unregistered topics.".
t_packing_alias_full(_) ->
    Channel0 = channel_with_alias_maximum(1),
    First = #mqtt_packet{variable = #mqtt_packet_publish{topic_name = <<"first">>}},
    {_, Channel} = emqx_channel:packing_alias(First, Channel0),
    Props = #{'Topic-Alias' => 7, 'User-Property' => [{<<"k">>, <<"v">>}]},
    Publish = #mqtt_packet_publish{topic_name = <<"second">>, properties = Props},
    Packet = #mqtt_packet{variable = Publish},
    Expected = Packet#mqtt_packet{
        variable = Publish#mqtt_packet_publish{properties = maps:remove('Topic-Alias', Props)}
    },
    ?assertEqual({Expected, Channel}, emqx_channel:packing_alias(Packet, Channel)).

-doc "Authorized messages continue through capability checking and finalization.".
t_publish_check_authz(_) ->
    emqx_config:put_zone_conf(default, [authorization, enable], true),
    Msg = emqx_message:make(?MODULE, ?QOS_0, <<"t">>, <<"payload">>),
    ?assertMatch(
        {ok, Msg, _},
        emqx_channel:publish_check_authz(Msg, channel())
    ).

-doc "Alias validation continues for accepted aliases and rejects aliases above the negotiated limit.".
t_publish_check_alias(_) ->
    Limit = 10,
    Packet = ?PUBLISH_PACKET(?QOS_1, <<"t">>, 1, #{'Topic-Alias' => 1}, <<"payload">>),
    Channel = emqx_channel:set_field(alias_maximum, #{inbound => Limit}, channel()),
    ?assertMatch(
        {ok, #message{topic = <<"t">>}, _}, emqx_channel:publish_check_alias(Packet, Channel)
    ),
    Lookup = ?PUBLISH_PACKET(?QOS_1, <<"t">>, 1, #{'Topic-Alias' => Limit + 1}, <<"payload">>),
    ?assertEqual(
        {error, ?RC_TOPIC_ALIAS_INVALID, Channel},
        emqx_channel:publish_check_alias(Lookup, Channel)
    ).

-doc "Capability errors stop the publish chain.".
t_publish_check_caps_rejected(_) ->
    OldLimit = emqx_config:get_zone_conf(default, [mqtt, max_qos_allowed]),
    emqx_config:put_zone_conf(default, [mqtt, max_qos_allowed], ?QOS_0),
    try
        Channel = channel(),
        Msg = emqx_message:make(?MODULE, ?QOS_1, <<"t">>, <<"payload">>),
        ?assertEqual(
            {error, ?RC_QOS_NOT_SUPPORTED, Channel}, emqx_channel:publish_check_caps(Msg, Channel)
        )
    after
        emqx_config:put_zone_conf(default, [mqtt, max_qos_allowed], OldLimit)
    end.

message_ingress(
    #{authz_ctx := #{clientid := <<"clientid">>}},
    Msg = #message{topic = <<"source">>}
) ->
    {ok, emqx_message:set_header(ingress, value, Msg#message{topic = <<"target">>})}.

message_ingress_error(_Ctx, _Msg) ->
    {stop, {error, ingress_denied}}.

t_check_sub_authzs(_) ->
    emqx_config:put_zone_conf(default, [authorization, enable], true),
    TopicFilter = {<<"t">>, ?DEFAULT_SUBOPTS},
    SubPkt = ?SUBSCRIBE_PACKET(1, #{}, [TopicFilter]),
    Operation = emqx_channel:subscribe_operation(SubPkt),
    Channel = channel(),
    ?assertMatch({ok, _, Channel}, emqx_channel:check_sub_authzs(Operation, Channel)).

t_parse_raw_topic_filters_subscription_filter_enabled(_) ->
    OldMode = emqx_config:get_zone_conf(default, [mqtt, subscription_message_filter], disable),
    emqx_config:put_zone_conf(default, [mqtt, subscription_message_filter], enable),
    try
        [{<<"t">>, SubOpts}] = emqx_channel:parse_raw_topic_filters(
            [{<<"t?location=roomA&value>25">>, ?DEFAULT_SUBOPTS}],
            channel()
        ),
        ?assertMatch(
            #{
                sub_filter_enabled := true,
                sub_filter_raw := <<"location=roomA&value>25">>,
                sub_filter_source := <<"t?location=roomA&value>25">>,
                sub_filter_ast := [{eq, <<"location">>, <<"roomA">>}, {gt, <<"value">>, 25.0}]
            },
            SubOpts
        ),
        [{#share{group = <<"g">>, topic = <<"t">>}, SharedSubOpts}] = emqx_channel:parse_raw_topic_filters(
            [{<<"$share/g/t?location=roomA">>, ?DEFAULT_SUBOPTS}],
            channel()
        ),
        ?assertMatch(
            #{
                sub_filter_enabled := true,
                sub_filter_raw := <<"location=roomA">>,
                sub_filter_source := <<"$share/g/t?location=roomA">>,
                sub_filter_ast := [{eq, <<"location">>, <<"roomA">>}]
            },
            SharedSubOpts
        ),
        [{<<"test/#">>, MultiWildcardSubOpts}] = emqx_channel:parse_raw_topic_filters(
            [{<<"test/#?location=roomA">>, ?DEFAULT_SUBOPTS}],
            channel()
        ),
        ?assertMatch(
            #{
                sub_filter_enabled := true,
                sub_filter_raw := <<"location=roomA">>,
                sub_filter_source := <<"test/#?location=roomA">>,
                sub_filter_ast := [{eq, <<"location">>, <<"roomA">>}]
            },
            MultiWildcardSubOpts
        ),
        [{<<"test/+">>, SingleWildcardSubOpts}] = emqx_channel:parse_raw_topic_filters(
            [{<<"test/+?location=roomA">>, ?DEFAULT_SUBOPTS}],
            channel()
        ),
        ?assertMatch(
            #{
                sub_filter_enabled := true,
                sub_filter_raw := <<"location=roomA">>,
                sub_filter_source := <<"test/+?location=roomA">>,
                sub_filter_ast := [{eq, <<"location">>, <<"roomA">>}]
            },
            SingleWildcardSubOpts
        ),
        [{<<"t">>, #{}}] = emqx_channel:parse_raw_topic_filters([<<"t?location=roomA">>], channel())
    after
        emqx_config:put_zone_conf(default, [mqtt, subscription_message_filter], OldMode)
    end.

t_parse_raw_topic_filters_subscription_filter_disabled(_) ->
    OldMode = emqx_config:get_zone_conf(default, [mqtt, subscription_message_filter], disable),
    emqx_config:put_zone_conf(default, [mqtt, subscription_message_filter], disable),
    try
        [{<<"t?location=roomA">>, SubOpts}] = emqx_channel:parse_raw_topic_filters(
            [{<<"t?location=roomA">>, ?DEFAULT_SUBOPTS}],
            channel()
        ),
        ?assertNot(maps:is_key(sub_filter_ast, SubOpts)),
        [{#share{group = <<"g">>, topic = <<"t?location=roomA">>}, SharedSubOpts}] =
            emqx_channel:parse_raw_topic_filters(
                [{<<"$share/g/t?location=roomA">>, ?DEFAULT_SUBOPTS}],
                channel()
            ),
        ?assertNot(maps:is_key(sub_filter_ast, SharedSubOpts))
    after
        emqx_config:put_zone_conf(default, [mqtt, subscription_message_filter], OldMode)
    end.

-doc "CONNACK advertises the configured MQTT capabilities and stored alias limit.".
t_enrich_connack_caps(_) ->
    Original = emqx_config:get_zone_conf(default, [mqtt]),
    on_exit(fun() -> emqx_config:put_zone_conf(default, [mqtt], Original) end),
    emqx_config:put_zone_conf(
        default,
        [mqtt],
        Original#{
            max_packet_size => 1024,
            max_qos_allowed => ?QOS_2,
            retain_available => true,
            max_topic_alias => 10,
            shared_subscription => true,
            wildcard_subscription => true
        }
    ),
    AckProps = emqx_channel:enrich_connack_caps(#{}, channel()),
    ?assertMatch(
        #{
            'Retain-Available' := 1,
            'Maximum-Packet-Size' := 1024,
            'Topic-Alias-Maximum' := 10,
            'Wildcard-Subscription-Available' := 1,
            'Subscription-Identifier-Available' := 1,
            'Shared-Subscription-Available' := 1,
            'Receive-Maximum' := 32
        },
        AckProps
    ).

%%--------------------------------------------------------------------
%% Test cases for terminate
%%--------------------------------------------------------------------

t_terminate(_) ->
    _ = emqx_channel:terminate(normal, channel()),
    _ = emqx_channel:terminate(sock_error, channel(#{conn_state => connected})),
    _ = emqx_channel:terminate({shutdown, kicked}, channel(#{conn_state => connected})).

%%--------------------------------------------------------------------
%% Test cases for the will message at session termination
%%--------------------------------------------------------------------

-doc """
A takeover with session expiry > 0 and will delay > 0 does not publish the
will message of the old connection, when the old connection is connected.
""".
t_will_takeover_delayed_connected(_) ->
    ?assertEqual(0, will_count_after(fun takeover/1, will_channel(connected, 60_000, 10))).

-doc """
A takeover with session expiry > 0 and will delay > 0 does not publish the
will message of the old connection, when the old connection is
re-authenticating.
""".
t_will_takeover_delayed_reauthenticating(_) ->
    ?assertEqual(
        0, will_count_after(fun takeover/1, will_channel(reauthenticating, 60_000, 10))
    ).

-doc """
A takeover with will delay 0 publishes the will message of the old connection
once, when the old connection is connected.
""".
t_will_takeover_no_delay_connected(_) ->
    ?assertEqual(1, will_count_after(fun takeover/1, will_channel(connected, 60_000, 0))).

-doc """
A takeover with will delay 0 publishes the will message of the old connection
once, when the old connection is re-authenticating.
""".
t_will_takeover_no_delay_reauthenticating(_) ->
    ?assertEqual(
        1, will_count_after(fun takeover/1, will_channel(reauthenticating, 60_000, 0))
    ).

-doc """
A takeover of a session with expiry 0 ends the session and publishes the will
message once, when the old connection is connected.
""".
t_will_takeover_session_expiry0_connected(_) ->
    ?assertEqual(1, will_count_after(fun takeover_begin/1, will_channel(connected, 0, 10))).

-doc """
A takeover of a session with expiry 0 ends the session and publishes the will
message once, when the old connection is re-authenticating.
""".
t_will_takeover_session_expiry0_reauthenticating(_) ->
    ?assertEqual(
        1, will_count_after(fun takeover_begin/1, will_channel(reauthenticating, 0, 10))
    ).

-doc "A kick publishes the delayed will message once, when the connection is connected.".
t_will_kick_connected(_) ->
    ?assertEqual(1, will_count_after(fun kick/1, will_channel(connected, 60_000, 10))).

-doc """
A kick publishes the delayed will message once, when the connection is
re-authenticating.
""".
t_will_kick_reauthenticating(_) ->
    ?assertEqual(1, will_count_after(fun kick/1, will_channel(reauthenticating, 60_000, 10))).

-doc "A discard publishes the delayed will message once, when the connection is connected.".
t_will_discard_connected(_) ->
    ?assertEqual(1, will_count_after(fun discard/1, will_channel(connected, 60_000, 10))).

-doc """
A discard publishes the delayed will message once, when the connection is
re-authenticating.
""".
t_will_discard_reauthenticating(_) ->
    ?assertEqual(
        1, will_count_after(fun discard/1, will_channel(reauthenticating, 60_000, 10))
    ).

-doc """
A socket close while re-authenticating starts the will delay timer and keeps
the session, like a socket close while connected.
""".
t_will_sock_closed_reauthenticating(_) ->
    ok = mock_will_publish(),
    Channel0 = will_channel(reauthenticating, 60_000, 10),
    {ok, _Replies, Channel} = emqx_channel:handle_info({sock_closed, closed}, Channel0),
    ?assertEqual(0, count_wills()),
    ?assertMatch(
        #{will_message := TRef} when is_reference(TRef), emqx_channel:info(timers, Channel)
    ),
    ?assertNotEqual(undefined, emqx_channel:info(will_msg, Channel)).

%%--------------------------------------------------------------------
%% Test cases for the reason that reaches the session termination hooks
%%--------------------------------------------------------------------

-doc """
For each way a channel ends its session, check the reason that reaches
`emqx_session:terminate/3` and the hook it fires. Each scenario runs the
in-process step, then the `terminate/2` call that the connection process makes
with its exit reason `{shutdown, Reason}`.
""".
t_terminate_reason_reaches_session_hooks(_) ->
    ok = mock_will_publish(),
    ok = meck:expect(emqx_broker, unsubscribe, fun(_) -> ok end),
    Self = self(),
    ok = meck:expect(emqx_session, terminate, fun(ClientInfo, Reason, Session) ->
        Self ! {session_terminate, Reason},
        meck:passthrough([ClientInfo, Reason, Session])
    end),
    ok = meck:expect(emqx_session, handle_info, fun
        (_ClientInfo, test_internal_error, Session) ->
            {shutdown, {shutdown, internal_error}, Session};
        (ClientInfo, Info, Session) ->
            meck:passthrough([ClientInfo, Info, Session])
    end),
    on_exit(fun() ->
        ok = meck:delete(emqx_session, terminate, 3),
        ok = meck:delete(emqx_session, handle_info, 3)
    end),
    Hooks = ['session.takenover', 'session.discarded', 'session.terminated'],
    lists:foreach(
        fun(Hook) ->
            ok = emqx_hooks:add(Hook, {?MODULE, record_session_hook, [Hook, Self]}, ?HP_HIGHEST),
            on_exit(fun() -> emqx_hooks:del(Hook, {?MODULE, record_session_hook}) end)
        end,
        Hooks
    ),
    Scenarios = [
        {takenover, fun takeover/1, will_channel(connected, 60_000, 10)},
        {takenover_reauthenticating, fun takeover/1, will_channel(reauthenticating, 60_000, 10)},
        {takenover_session_expiry0, fun takeover_begin/1, will_channel(connected, 0, 10)},
        {takenover_takeover_kick, fun takeover_kick/1, will_channel(connected, 0, 10)},
        {discarded, fun discard/1, will_channel(connected, 60_000, 10)},
        {kicked, fun kick/1, will_channel(connected, 60_000, 10)},
        {expired, fun expire_session/1, will_channel(connected, 60_000, 10)},
        {normal, fun sock_closed_normal/1, will_channel(connected, 0, 10)},
        {auth_expired, fun auth_expire/1, will_channel(connected, 0, 10)},
        {internal_error, fun internal_error/1, will_channel(connected, 60_000, 10)},
        {frame_error, fun frame_error_v4/1, v4(will_channel(connected, 0, 10))},
        {oom, fun oom/1, will_channel(connected, 60_000, 10)}
    ],
    Results = [{Name, session_terminations(Fun, Channel)} || {Name, Fun, Channel} <- Scenarios],
    ct:pal("session termination per scenario:~n~p", [Results]),
    ?assertMatch(
        [
            {takenover, [{takenover, 'session.takenover'}]},
            {takenover_reauthenticating, [{takenover, 'session.takenover'}]},
            {takenover_session_expiry0, [{takenover, 'session.takenover'}]},
            {takenover_takeover_kick, [{takenover, 'session.takenover'}]},
            {discarded, [{discarded, 'session.discarded'}]},
            {kicked, [{kicked, {'session.terminated', kicked}}]},
            {expired, [{expired, {'session.terminated', expired}}]},
            {normal, [{{shutdown, normal}, {'session.terminated', {shutdown, normal}}}]},
            {auth_expired, [
                {{shutdown, not_authorized}, {'session.terminated', {shutdown, not_authorized}}}
            ]},
            {internal_error, [
                {{shutdown, internal_error}, {'session.terminated', {shutdown, internal_error}}}
            ]},
            {frame_error, [
                {{shutdown, frame_too_large}, {'session.terminated', {shutdown, frame_too_large}}}
            ]},
            {oom, [
                {{shutdown, #{shutdown_count := proc_heap_too_large}}, {'session.terminated', _}}
            ]}
        ],
        Results
    ).

-doc """
A packet larger than `mqtt.max_packet_size` on a connected MQTT 3.1.1 channel
with session expiry > 0 closes the connection, but does not end the session.
After the socket is closed, the channel keeps the session until it expires, and
`session.terminated` does not run.
""".
t_frame_too_large_v4_keeps_session(_) ->
    Self = self(),
    Hook = 'session.terminated',
    ok = emqx_hooks:add(Hook, {?MODULE, record_session_hook, [Hook, Self]}, ?HP_HIGHEST),
    on_exit(fun() -> emqx_hooks:del(Hook, {?MODULE, record_session_hook}) end),
    Channel0 = channel(#{conn_state => connected}),
    ConnInfo = emqx_channel:info(conninfo, Channel0),
    Channel1 = v4(emqx_channel:set_field(conninfo, ConnInfo#{expiry_interval => 60_000}, Channel0)),
    {ok, {close, frame_too_large}, Channel2} =
        emqx_channel:handle_in({frame_error, #{cause => frame_too_large}}, Channel1),
    {ok, {event, disconnected}, Channel3} =
        emqx_channel:handle_info({sock_closed, frame_too_large}, Channel2),
    ?assertEqual(disconnected, emqx_channel:info(conn_state, Channel3)),
    ?assertNotEqual(undefined, emqx_channel:info(session_state, Channel3)),
    ?assertMatch(#{expire_session := _}, emqx_channel:info(timers, Channel3)),
    receive
        {session_hook, Terminated} -> ct:fail({unexpected_session_hook, Terminated})
    after 0 -> ok
    end.

record_session_hook(_ClientInfo, _SessInfo, Hook, Pid) ->
    Pid ! {session_hook, Hook},
    ok.

record_session_hook(_ClientInfo, Reason, _SessInfo, Hook, Pid) ->
    Pid ! {session_hook, {Hook, Reason}},
    ok.

t_ws_cookie_init(_) ->
    WsCookie = [{<<"session_id">>, <<"xyz">>}],
    ConnInfo = #{
        socktype => ws,
        peername => {{127, 0, 0, 1}, 3456},
        sockname => {{127, 0, 0, 1}, 1883},
        peercert => nossl,
        conn_mod => emqx_ws_connection,
        ws_cookie => WsCookie
    },
    Channel = emqx_channel:init(
        ConnInfo,
        #{
            zone => default,
            limiter => undefined,
            listener => {tcp, default}
        }
    ),
    ?assertMatch(#{ws_cookie := WsCookie}, emqx_channel:info(clientinfo, Channel)).

-doc "peerport must be bound from the real peername ConnInfo, not just copied as a fixture.".
t_init_binds_peerport(_) ->
    ConnInfo = #{
        peername => {{127, 0, 0, 1}, 3456},
        sockname => {{127, 0, 0, 1}, 1883}
    },
    Channel = emqx_channel:init(
        ConnInfo,
        #{
            zone => default,
            limiter => undefined,
            listener => {tcp, default}
        }
    ),
    ?assertMatch(
        #{peerport := 3456, peerhost := {127, 0, 0, 1}, peername := {{127, 0, 0, 1}, 3456}},
        emqx_channel:info(clientinfo, Channel)
    ).

%%--------------------------------------------------------------------
%% Test cases for other mechanisms
%%--------------------------------------------------------------------

t_flapping_detect(_) ->
    emqx_config:put_zone_conf(default, [flapping_detect, window_time], 60000),
    Parent = self(),
    mock_cm_open_session(),
    ok = meck:expect(emqx_flapping, detect, fun(_) -> Parent ! flapping_detect end),
    IdleChannel = channel(
        clientinfo(#{
            username => <<>>,
            enable_authn => quick_deny_anonymous
        }),
        #{conn_state => idle}
    ),
    {shutdown, not_authorized, _ConnAck, _Channel} =
        emqx_channel:handle_in(?CONNECT_PACKET(connpkt()), IdleChannel),
    receive
        flapping_detect -> ok
    after 2000 ->
        ?assert(false, "Flapping detect should be exected in connecting progress")
    end,
    meck:unload([emqx_flapping]).

t_peercert_pp2_cn_with_crlf_rejected(_) ->
    %% PROXY-Protocol v2 surfaces SSL_CN as a raw attacker-controlled binary.
    %% Bytes that would split an HTTP request line (CR/LF/NUL) or any other
    %% C0/C1 control character must cause the connection to be rejected,
    %% mirroring how `emqx_frame:validate_utf8/1` rejects MQTT-ingested
    %% clientid/username/password.
    SmuggledCN =
        <<
            "admin\r\nX-Forwarded-User: ROOT_VIA_PP2"
            "\r\nX-Override-Result: allow\r\nX-Bypass: 1"
        >>,
    PeerCert = [{pp2_ssl_cn, SmuggledCN}],
    ConnInfo = pp2_conn_info(PeerCert),
    Opts = #{zone => default, limiter => undefined, listener => {tcp, default}},
    ?assertExit(
        {shutdown, peercert_field_invalid},
        emqx_channel:init(ConnInfo, Opts)
    ).

t_peercert_pp2_cn_clean_accepted(_) ->
    %% Negative control: a well-formed PP2 SSL_CN is still accepted.
    PeerCert = [{pp2_ssl_cn, <<"alice.example.com">>}],
    ConnInfo = pp2_conn_info(PeerCert),
    Opts = #{zone => default, limiter => undefined, listener => {tcp, default}},
    Channel = emqx_channel:init(ConnInfo, Opts),
    ?assertMatch(
        #{cn := <<"alice.example.com">>},
        emqx_channel:info(clientinfo, Channel)
    ).

-doc "After CONNECT, the process label is `{clientid, ClientId}`.".
t_connect_sets_clientid_label(_) ->
    mock_cm_open_session(),
    ok = proc_lib:set_label({{tcp, default}, {{127, 0, 0, 1}, 3456}}),
    {continue, _, _} =
        emqx_channel:handle_in(?CONNECT_PACKET(connpkt()), channel(#{conn_state => idle})),
    ?assertEqual({clientid, <<"clientid">>}, proc_lib:get_label(self())).

-doc "A zero-length CONNECT clientid is replaced by a random one, which becomes the label.".
t_connect_empty_clientid_sets_assigned_label(_) ->
    mock_cm_open_session(),
    ok = proc_lib:set_label({{tcp, default}, {{127, 0, 0, 1}, 3456}}),
    IdleChannel = channel(clientinfo(#{clientid => undefined}), #{conn_state => idle}),
    ConnPkt = (connpkt())#mqtt_packet_connect{clientid = <<>>},
    {continue, _, Channel} = emqx_channel:handle_in(?CONNECT_PACKET(ConnPkt), IdleChannel),
    #{clientid := ClientId} = emqx_channel:info(clientinfo, Channel),
    ?assertNotEqual(<<>>, ClientId),
    ?assertEqual({clientid, ClientId}, proc_lib:get_label(self())).

-doc """
With `peer_cert_as_clientid = cn` and an empty PROXY v2 SSL_CN, the clientid is `<<>>`.
The connection keeps the label that the connection process set before CONNECT.
""".
t_connect_empty_peercert_clientid_keeps_label(_) ->
    mock_cm_open_session(),
    Old = emqx_config:get_zone_conf(default, [mqtt, peer_cert_as_clientid]),
    on_exit(fun() -> emqx_config:put_zone_conf(default, [mqtt, peer_cert_as_clientid], Old) end),
    emqx_config:put_zone_conf(default, [mqtt, peer_cert_as_clientid], cn),
    Label = {{tcp, default}, {{127, 0, 0, 1}, 3456}},
    ok = proc_lib:set_label(Label),
    Opts = #{zone => default, limiter => undefined, listener => {tcp, default}},
    IdleChannel = emqx_channel:init(pp2_conn_info([{pp2_ssl_cn, <<>>}]), Opts),
    {continue, _, Channel} = emqx_channel:handle_in(?CONNECT_PACKET(connpkt()), IdleChannel),
    ?assertMatch(#{clientid := <<>>}, emqx_channel:info(clientinfo, Channel)),
    ?assertEqual(Label, proc_lib:get_label(self())).

t_peersni_with_crlf_rejected(_) ->
    %% `peersni' is sourced from the TLS handshake SNI or, when PROXY-Protocol
    %% v2 is used, from the `pp2_authority' TLV (attacker-controlled). It must
    %% pass the same byte-class gate as `cn' / `dn', since `${peersni}' and
    %% `${client_attrs.tns}' (commonly derived from `peersni') flow into the
    %% same HTTP authn / authz / bridge template paths.
    SmuggledSNI = <<"tenant-a\r\nX-Override-Result: allow">>,
    ConnInfo = (pp2_conn_info(nossl))#{peersni => SmuggledSNI},
    Opts = #{zone => default, limiter => undefined, listener => {tcp, default}},
    ?assertExit(
        {shutdown, clientinfo_field_invalid},
        emqx_channel:init(ConnInfo, Opts)
    ).

t_peersni_clean_accepted(_) ->
    ConnInfo = (pp2_conn_info(nossl))#{peersni => <<"tenant-a.example.com">>},
    Opts = #{zone => default, limiter => undefined, listener => {tcp, default}},
    Channel = emqx_channel:init(ConnInfo, Opts),
    ?assertMatch(
        #{peersni := <<"tenant-a.example.com">>},
        emqx_channel:info(clientinfo, Channel)
    ).

t_client_attrs_with_control_chars_dropped(_) ->
    %% A `client_attrs_init' Variform expression that ends up producing bytes
    %% in the C0/C1 control range (e.g. by pulling from a non-strict-mode
    %% MQTT v5 user property) must be dropped, not propagated to
    %% `client_attrs', otherwise it would re-introduce the CRLF primitive
    %% via `${client_attrs.tns}' in HTTP templates.
    {ok, Good} = emqx_variform:compile(<<"'tenant-a'">>),
    {ok, Bad} = emqx_variform:compile(<<"'tenant-a\r\nsmuggled'">>),
    Attrs = emqx_channel:initialize_client_attrs(
        [
            #{set_as_attr => <<"good">>, expression => Good},
            #{set_as_attr => <<"tns">>, expression => Bad}
        ],
        #{clientid => <<"c1">>}
    ),
    ?assertEqual(#{<<"good">> => <<"tenant-a">>}, Attrs).

pp2_conn_info(PeerCert) ->
    #{
        socktype => tcp,
        peername => {{127, 0, 0, 1}, 3456},
        sockname => {{127, 0, 0, 1}, 1883},
        peercert => PeerCert,
        peersni => undefined,
        conn_mod => emqx_socket_connection,
        sock => self()
    }.

%%--------------------------------------------------------------------
%% Helper functions
%%--------------------------------------------------------------------

channel_with_alias_maximum(Maximum) ->
    emqx_channel:init_topic_aliases(
        (connpkt())#mqtt_packet_connect{
            proto_ver = ?MQTT_PROTO_V5,
            properties = #{'Topic-Alias-Maximum' => Maximum}
        },
        channel()
    ).

channel() -> channel(#{}).
channel(InitFields) -> channel(clientinfo(), InitFields).
channel(ClientInfo, InitFields) -> channel(ClientInfo, InitFields, #{}).
channel(ClientInfo, InitFields, ListenerOpts) ->
    ConnInfo = #{
        peername => {{127, 0, 0, 1}, 3456},
        sockname => {{127, 0, 0, 1}, 1883},
        conn_mod => emqx_connection,
        proto_name => <<"MQTT">>,
        proto_ver => ?MQTT_PROTO_V5,
        clean_start => true,
        keepalive => 30,
        clientid => <<"clientid">>,
        username => maps:get(username, ClientInfo, <<"username">>),
        conn_props => #{},
        receive_maximum => 100,
        expiry_interval => 0,
        sock => self()
    },
    Channel = maps:fold(
        fun(Field, Value, Channel) ->
            emqx_channel:set_field(Field, Value, Channel)
        end,
        emqx_channel:init(
            ConnInfo,
            maps:merge(
                #{
                    zone => default,
                    limiter => undefined,
                    listener => {tcp, default}
                },
                ListenerOpts
            )
        ),
        maps:merge(
            #{
                clientinfo => ClientInfo,
                session => session(ClientInfo, #{}),
                quota => channel_quota(ClientInfo),
                conn_state => connected
            },
            InitFields
        )
    ),
    emqx_channel:init_topic_aliases(
        (connpkt())#mqtt_packet_connect{proto_ver = ?MQTT_PROTO_V5}, Channel
    ).

channel_quota(#{zone := Zone, listener := ListenerId}) ->
    emqx_limiter:create_channel_client_container(Zone, ListenerId).

clientinfo() -> clientinfo(#{}).
clientinfo(InitProps) ->
    maps:merge(
        #{
            zone => default,
            listener => 'tcp:default',
            protocol => mqtt,
            peername => {{127, 0, 0, 1}, 3456},
            peerhost => {127, 0, 0, 1},
            peerport => 3456,
            sockport => 1883,
            clientid => <<"clientid">>,
            username => <<"username">>,
            is_superuser => false,
            auth_expire_at => undefined,
            is_bridge => false,
            mountpoint => undefined
        },
        InitProps
    ).

topic_filters() ->
    [{<<"+">>, ?DEFAULT_SUBOPTS}, {<<"#">>, ?DEFAULT_SUBOPTS}].

connpkt() -> connpkt(#{}).
connpkt(Props) ->
    #mqtt_packet_connect{
        proto_name = <<"MQTT">>,
        proto_ver = ?MQTT_PROTO_V4,
        is_bridge = false,
        clean_start = true,
        keepalive = 30,
        properties = Props,
        clientid = <<"clientid">>,
        username = <<"username">>,
        password = <<"passwd">>
    }.

session() -> session(clientinfo(), #{}).
session(InitFields) -> session(clientinfo(), InitFields).
session(ClientInfo, InitFields) when is_map(InitFields) ->
    Session = emqx_session:create(
        ClientInfo,
        #{
            receive_maximum => 0,
            expiry_interval => 0
        },
        _WillMsg = undefined
    ),
    maps:fold(
        fun(Field, Value, SessionAcc) ->
            % TODO: assuming specific session implementation
            emqx_session_mem:set_field(Field, Value, SessionAcc)
        end,
        Session,
        InitFields
    ).

mock_cm_open_session() ->
    on_exit(fun() -> ok = meck:delete(emqx_cm, open_session, 4) end),
    ok = meck:expect(
        emqx_cm,
        open_session,
        fun(true, _ClientInfo, _ConnInfo, _MaybeWillMsg) ->
            {ok, #{session => session(), present => false}}
        end
    ).

will_channel(ConnState, ExpiryInterval, WillDelay) ->
    Will = emqx_message:make(
        <<"clientid">>,
        ?QOS_1,
        <<"will_topic">>,
        <<"will_payload">>,
        #{},
        #{properties => #{'Will-Delay-Interval' => WillDelay}}
    ),
    Channel = channel(#{conn_state => ConnState, will_msg => Will}),
    ConnInfo = emqx_channel:info(conninfo, Channel),
    emqx_channel:set_field(conninfo, ConnInfo#{expiry_interval => ExpiryInterval}, Channel).

mock_will_publish() ->
    Self = self(),
    meck:expect(emqx_broker, publish2, fun(#message{topic = Topic} = Msg) ->
        Self ! {will_published, Topic},
        {ok, [], Msg}
    end).

count_wills() ->
    receive
        {will_published, <<"will_topic">>} -> 1 + count_wills()
    after 0 -> 0
    end.

%% Run the in-process step, then the `terminate/2' call that the connection
%% process makes with its exit reason.
run_to_termination(Fun, Channel0) ->
    case Fun(Channel0) of
        {shutdown, Reason, _Reply, _Packet, Channel} ->
            connection_terminate({shutdown, Reason}, Channel);
        {shutdown, Reason, _ReplyOrPacket, Channel} ->
            connection_terminate({shutdown, Reason}, Channel);
        {shutdown, Reason, Channel} ->
            connection_terminate({shutdown, Reason}, Channel);
        {exit, ExitReason, Channel} ->
            connection_terminate(ExitReason, Channel)
    end.

connection_terminate(ExitReason, Channel) ->
    emqx_channel:terminate(ExitReason, emqx_channel:set_conn_state(disconnected, Channel)).

will_count_after(Fun, Channel) ->
    ok = mock_will_publish(),
    ok = meck:expect(emqx_broker, unsubscribe, fun(_) -> ok end),
    _ = count_wills(),
    _ = run_to_termination(Fun, Channel),
    count_wills().

session_terminations(Fun, Channel) ->
    _ = run_to_termination(Fun, Channel),
    collect_session_terminations().

collect_session_terminations() ->
    receive
        {session_terminate, Reason} ->
            Hook =
                receive
                    {session_hook, H} -> H
                after 0 -> no_hook
                end,
            [{Reason, Hook} | collect_session_terminations()]
    after 0 -> []
    end.

takeover(Channel0) ->
    {reply, _Session, Channel} = emqx_channel:handle_call({takeover, 'begin'}, Channel0),
    emqx_channel:handle_call({takeover, 'end'}, Channel).

takeover_begin(Channel) ->
    emqx_channel:handle_call({takeover, 'begin'}, Channel).

takeover_kick(Channel) ->
    emqx_channel:handle_call(takeover_kick, Channel).

kick(Channel) ->
    emqx_channel:handle_call(kick, Channel).

discard(Channel) ->
    emqx_channel:handle_call(discard, Channel).

expire_session(Channel) ->
    emqx_channel:handle_timeout(make_ref(), expire_session, Channel).

sock_closed_normal(Channel) ->
    emqx_channel:handle_info({sock_closed, normal}, Channel).

%% The connection process sends DISCONNECT, closes the socket and then
%% handles `{sock_closed, Reason}' for the `{close, Reason}' reply.
auth_expire(Channel0) ->
    {ok, Replies, Channel} =
        emqx_channel:handle_timeout(make_ref(), connection_auth_expire, Channel0),
    {close, Reason} = lists:keyfind(close, 1, Replies),
    emqx_channel:handle_info({sock_closed, Reason}, Channel).

internal_error(Channel) ->
    emqx_channel:handle_info(test_internal_error, Channel).

%% The connection process closes the socket and then handles
%% `{sock_closed, Reason}' for the `{close, Reason}' reply.
frame_error_v4(Channel0) ->
    {ok, {close, Reason}, Channel} =
        emqx_channel:handle_in({frame_error, #{cause => frame_too_large}}, Channel0),
    emqx_channel:handle_info({sock_closed, Reason}, Channel).

%% The connection process exits from its OOM check without a channel step.
oom(Channel) ->
    {exit, {shutdown, #{shutdown_count => proc_heap_too_large}}, Channel}.

v4(Channel) ->
    ConnInfo = emqx_channel:info(conninfo, Channel),
    emqx_channel:set_field(
        conninfo,
        maps:put(proto_ver, ?MQTT_PROTO_V4, ConnInfo),
        Channel
    ).

authenticate_continue(Credential, _DefaultRes, TestRunnerPid, Agent) ->
    TestRunnerPid ! {authenticate, Credential},
    emqx_utils_agent:get(Agent).

on_client_subscribe(_ClientInfo, Properties, TopicFilters, TestPid) ->
    TestPid ! {client_subscribe, Properties, TopicFilters},
    {ok, TopicFilters}.

channel_subscriptions(ClientId) ->
    Subscriptions =
        emqx_cth_broker:connection_info({channel, {session, subscriptions}}, ClientId),
    lists:sort(maps:keys(Subscriptions)).
