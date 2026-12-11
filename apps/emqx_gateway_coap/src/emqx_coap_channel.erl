%%--------------------------------------------------------------------
%% Copyright (c) 2017-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_coap_channel).

-behaviour(emqx_gateway_channel).

-elvis([{elvis_style, no_invalid_dynamic_calls, disable}]).

%% API
-export([
    info/1,
    info/2,
    stats/1,
    validator/4,
    metrics_inc/2,
    run_hooks/3,
    send_request/2
]).

-export([
    init/2,
    handle_in/2,
    handle_udp_proxy_in/3,
    handle_frame_error/2,
    handle_deliver/2,
    handle_timeout/3,
    terminate/2
]).

-export([
    handle_call/3,
    handle_cast/2,
    handle_info/2
]).

-export_type([channel/0]).

-ifdef(TEST).
-export([merge_takeover_clientinfo/3, can_resume_with_peercert/2]).
-endif.

-include("emqx_coap.hrl").
-include_lib("emqx/include/logger.hrl").

-record(channel, {
    %% Context
    ctx :: emqx_gateway_ctx:context(),
    %% Connection Info
    conninfo :: emqx_types:conninfo(),
    %% Client Info
    clientinfo :: emqx_types:clientinfo(),
    %% Session
    session :: emqx_coap_session:session() | undefined,
    %% Keepalive
    keepalive :: emqx_keepalive:keepalive() | undefined,
    %% Configured heartbeat interval in seconds
    heartbeat :: non_neg_integer(),
    %% Timer
    timers :: #{atom() => disable | undefined | reference()},
    %% Connection mode
    connection_required :: boolean(),
    %% Connection State
    conn_state :: conn_state(),
    %% Session token to identity this connection
    token :: binary() | undefined,
    %% CoAP block-wise transfer state
    blockwise :: emqx_coap_blockwise:state(),
    %% The UDP source of the request being handled: the UDP proxy that
    %% delivered it, or `undefined' for a connection without a UDP proxy.
    %% It is `client' while a request with the client's token is handled, see
    %% call_session_as_client/2. Between requests it is the source of the
    %% downlink.
    source = undefined :: emqx_coap_tm:source()
}).

-type channel() :: #channel{}.

-type conn_state() :: idle | connecting | connected | disconnected.

-type reply() ::
    {outgoing, coap_message()}
    | {outgoing, [coap_message()]}
    | {udp_proxy, commit | reject}
    | {event, conn_state() | updated}
    | {close, Reason :: atom()}.

-type replies() :: reply() | [reply()].

-define(TOKEN_MAXIMUM, 4294967295).

-define(INFO_KEYS, [conninfo, conn_state, clientinfo, session]).

-define(DEF_IDLE_SECONDS, 30).
-define(RAND_CLIENTID_BYTES, 16).

-import(emqx_coap_medium, [reply/2, reply/3, reply/4, iter/3]).

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

-spec info(channel()) -> emqx_types:infos().
info(Channel) ->
    maps:from_list(info(?INFO_KEYS, Channel)).

-spec info(list(atom()) | atom(), channel()) -> term().
info(Keys, Channel) when is_list(Keys) ->
    [{Key, info(Key, Channel)} || Key <- Keys];
info(conninfo, #channel{conninfo = ConnInfo}) ->
    ConnInfo;
info(conn_state, #channel{conn_state = ConnState}) ->
    ConnState;
info(clientinfo, #channel{clientinfo = ClientInfo}) ->
    ClientInfo;
info(session, #channel{session = Session}) ->
    emqx_utils:maybe_apply(fun emqx_coap_session:info/1, Session);
info(clientid, #channel{clientinfo = #{clientid := ClientId}}) ->
    ClientId;
info(ctx, #channel{ctx = Ctx}) ->
    Ctx.

-spec stats(channel()) -> emqx_types:stats().
stats(#channel{session = Session}) ->
    emqx_coap_session:stats(Session).

-spec init(map(), map()) -> channel().
init(
    ConnInfo = #{
        peername := {PeerHost, _} = PeerName,
        sockname := {_, SockPort}
    },
    #{ctx := Ctx} = Config
) ->
    Peercert = maps:get(peercert, ConnInfo, undefined),
    Mountpoint = maps:get(mountpoint, Config, <<>>),
    EnableAuthn = maps:get(enable_authn, Config, true),
    ListenerId =
        case maps:get(listener, Config, undefined) of
            undefined -> undefined;
            {GwName, Type, LisName} -> emqx_gateway_utils:listener_id(GwName, Type, LisName)
        end,
    ClientInfo = set_peercert_infos(
        Peercert,
        #{
            zone => default,
            listener => ListenerId,
            protocol => 'coap',
            peerhost => PeerHost,
            peername => PeerName,
            sockport => SockPort,
            clientid => emqx_utils:rand_id(?RAND_CLIENTID_BYTES),
            username => undefined,
            is_bridge => false,
            is_superuser => false,
            enable_authn => EnableAuthn,
            mountpoint => Mountpoint
        }
    ),
    Heartbeat = maps:get(heartbeat, Config, ?DEF_IDLE_SECONDS),
    #channel{
        ctx = Ctx,
        conninfo = ConnInfo,
        clientinfo = ClientInfo,
        timers = #{},
        session = emqx_coap_session:new(),
        keepalive = emqx_keepalive:init(Heartbeat),
        heartbeat = Heartbeat,
        connection_required = maps:get(connection_required, Config, false),
        conn_state = idle,
        blockwise = emqx_coap_blockwise:new(emqx_coap_blockwise:default_opts(coap)),
        source = maps:get(udp_proxy_id, Config, undefined)
    }.

validator(Action, Topic, Ctx, ClientInfo) ->
    emqx_gateway_ctx:authorize(Ctx, ClientInfo, Action, Topic).

-spec send_request(pid(), coap_message()) -> any().
send_request(Channel, Request) ->
    gen_server:send_request(Channel, {?FUNCTION_NAME, Request}).

%%--------------------------------------------------------------------
%% Handle incoming packet
%%--------------------------------------------------------------------

-spec handle_in(coap_message() | {frame_error, any()}, channel()) ->
    {ok, channel()}
    | {ok, replies(), channel()}
    | {shutdown, Reason :: term(), channel()}
    | {shutdown, Reason :: term(), replies(), channel()}.
handle_in(Msg, Channel0) ->
    Channel = ensure_keepalive_timer(Channel0),
    case Msg of
        {coap_ignore, _} ->
            {ok, Channel};
        {coap_format_error, Type, MsgId, _} ->
            %% RFC 7252 Section 4.2: reject CON format errors with Reset, ignore others.
            case Type of
                con ->
                    Reset = emqx_coap_message:reset(#coap_message{type = Type, id = MsgId}),
                    {ok, [{outgoing, Reset}], Channel};
                _ ->
                    {ok, Channel}
            end;
        {coap_request_error, Req, Error} ->
            %% RFC 7252 Section 5.4.1/5.8: reply with a 4.xx error for bad requests.
            Reply = emqx_coap_message:piggyback(Error, Req),
            {ok, [{outgoing, Reply}], Channel};
        _ ->
            case emqx_coap_message:is_request(Msg) of
                true ->
                    check_auth_state(Msg, Channel);
                _ ->
                    call_session(handle_response, Msg, Channel)
            end
    end.

%% A message from a UDP source that is not the current downlink of this channel.
%% Only a request carries the client ID and token that check_auth_state/2 can
%% verify, so other messages are dropped. The source can send them once one of
%% its requests has been accepted and the downlink has moved to it.
%% The session handles the request as one from `ProxyId'. The channel keeps
%% `ProxyId' as its source only when the downlink moves to it.
-spec handle_udp_proxy_in(coap_message() | {frame_error, any()}, pid(), channel()) ->
    {ok, channel()}
    | {ok, replies(), channel()}
    | {shutdown, Reason :: term(), channel()}
    | {shutdown, Reason :: term(), replies(), channel()}.
handle_udp_proxy_in(Msg, ProxyId, Channel = #channel{source = Downlink}) ->
    case emqx_coap_message:is_request(Msg) of
        true ->
            Result = handle_in(Msg, Channel#channel{source = ProxyId}),
            case udp_proxy_decision(Result) of
                commit -> Result;
                reject -> set_result_source(Downlink, Result)
            end;
        false ->
            ?SLOG(debug, #{
                msg => "drop_coap_message_from_non_downlink_udp_source",
                message => emqx_coap_frame:format(Msg)
            }),
            {ok, Channel}
    end.

handle_frame_error(Reason, Channel) ->
    {shutdown, Reason, Channel}.

%%--------------------------------------------------------------------
%% Handle Delivers from broker to client
%%--------------------------------------------------------------------
handle_deliver(
    Delivers,
    #channel{
        session = Session,
        ctx = Ctx,
        blockwise = BW,
        conninfo = ConnInfo
    } = Channel
) ->
    PeerKey = maps:get(peername, ConnInfo, undefined),
    handle_result(emqx_coap_session:deliver(Delivers, Ctx, Session, BW, PeerKey), Channel).

%%--------------------------------------------------------------------
%% Handle timeout
%%--------------------------------------------------------------------

handle_timeout(_, {keepalive, NewVal}, #channel{keepalive = KeepAlive} = Channel) ->
    case emqx_keepalive:check(NewVal, KeepAlive) of
        {ok, NewKeepAlive} ->
            Channel2 = ensure_keepalive_timer(fun make_timer/4, Channel),
            {ok, Channel2#channel{keepalive = NewKeepAlive}};
        {error, timeout} ->
            {shutdown, timeout, ensure_disconnected(keepalive_timeout, Channel)}
    end;
handle_timeout(_, {state_machine, Msg}, Channel) ->
    call_session(timeout, Msg, Channel);
handle_timeout(_, {transport, Msg}, Channel) ->
    call_session(timeout, Msg, Channel);
handle_timeout(Ref, blockwise_expire, #channel{timers = Timers, blockwise = BW0} = Channel) ->
    case maps:get(blockwise_expire, Timers, undefined) of
        Ref ->
            BW = emqx_coap_blockwise:expire(erlang:monotonic_time(millisecond), BW0),
            Channel1 = Channel#channel{
                blockwise = BW, timers = maps:remove(blockwise_expire, Timers)
            },
            case Channel1#channel.session of
                undefined ->
                    {ok, Channel1};
                Session ->
                    Result = emqx_coap_session:drain_pending_observe_notifications(Session, BW),
                    handle_result(Result, Channel1)
            end;
        _ ->
            {ok, Channel}
    end;
handle_timeout(_, disconnect, Channel) ->
    {shutdown, normal, Channel};
handle_timeout(_, connection_expire, Channel) ->
    {shutdown, expired, Channel};
handle_timeout(_, _, Channel) ->
    {ok, Channel}.

%%--------------------------------------------------------------------
%% Handle call
%%--------------------------------------------------------------------

-spec handle_call(Req :: term(), From :: term(), channel()) ->
    {reply, Reply :: term(), channel()}
    | {reply, Reply :: term(), replies(), channel()}
    | {shutdown, Reason :: term(), Reply :: term(), channel()}
    | {shutdown, Reason :: term(), Reply :: term(), coap_message(), channel()}.
handle_call({send_request, Msg}, From, Channel) ->
    Result = call_session(handle_out, {{send_request, From}, Msg}, Channel),
    erlang:setelement(1, Result, noreply);
handle_call(
    {subscribe, Topic, SubOpts},
    _From,
    Channel = #channel{
        ctx = Ctx,
        clientinfo =
            ClientInfo =
                #{
                    clientid := ClientId,
                    mountpoint := Mountpoint
                },
        session = Session
    }
) ->
    Token = maps:get(
        token,
        maps:get(sub_props, SubOpts, #{}),
        <<>>
    ),
    NSubOpts0 = maps:merge(
        emqx_gateway_utils:default_subopts(),
        SubOpts
    ),
    case emqx_coap_pubsub_handler:parse_topic_filter(Topic, NSubOpts0) of
        {ok, {ParsedTopic, NSubOpts}} ->
            MountedTopic = emqx_mountpoint:mount(Mountpoint, ParsedTopic),
            _ = emqx_broker:subscribe(MountedTopic, ClientId, NSubOpts),
            _ = run_hooks(
                Ctx,
                'session.subscribed',
                [ClientInfo, MountedTopic, NSubOpts]
            ),
            %% Keep the mounted topic for notification matching and REST API listing.
            SubReq = #{topic => MountedTopic, token => Token, subopts => NSubOpts},
            NSession = emqx_coap_session:update_subscription(SubReq, Session),
            {reply, {ok, {MountedTopic, NSubOpts}}, [{event, updated}], Channel#channel{
                session = NSession
            }};
        error ->
            {reply, {error, invalid_topic_filter}, Channel}
    end;
handle_call(
    {unsubscribe, Topic},
    _From,
    Channel = #channel{
        ctx = Ctx,
        clientinfo =
            ClientInfo =
                #{mountpoint := Mountpoint},
        session = Session
    }
) ->
    case emqx_coap_pubsub_handler:parse_topic_filter(Topic, #{}) of
        {ok, {ParsedTopic, _}} ->
            MountedTopic = emqx_mountpoint:mount(Mountpoint, ParsedTopic),
            ok = emqx_broker:unsubscribe(MountedTopic),
            _ = run_hooks(
                Ctx,
                'session.unsubscribed',
                [ClientInfo, MountedTopic, #{}]
            ),

            %% modify session state
            UnSubReq = MountedTopic,
            TempMsg = #coap_message{type = non},
            Result = emqx_coap_session:process_subscribe(
                UnSubReq, TempMsg, #{}, Session
            ),
            {NChannel, Replies} = apply_management_observe_update(Result, Channel),
            {reply, ok, Replies, NChannel};
        error ->
            {reply, {error, invalid_topic_filter}, Channel}
    end;
handle_call(subscriptions, _From, Channel = #channel{session = Session}) ->
    Subs = emqx_coap_session:info(subscriptions, Session),
    {reply, {ok, maps:to_list(Subs)}, Channel};
handle_call({check_token, ReqToken}, _From, Channel = #channel{token = Token}) ->
    {reply, ReqToken == Token, Channel};
handle_call({check_token_and_get_clientinfo, ReqToken}, From, Channel) ->
    %% A node that runs an earlier release sends this form. It names no peer
    %% certificate.
    handle_call({check_token_and_get_clientinfo, ReqToken, undefined}, From, Channel);
handle_call(
    {check_token_and_get_clientinfo, ReqToken, ReqPeercert},
    _From,
    Channel = #channel{token = Token, conninfo = ConnInfo, clientinfo = ClientInfo}
) ->
    Peercert = maps:get(peercert, ConnInfo, undefined),
    Reply =
        case ReqToken == Token andalso can_resume_with_peercert(Peercert, ReqPeercert) of
            true ->
                %% Do not propagate sensitive credentials via takeover probing API.
                {ok, maps:remove(password, ClientInfo)};
            false ->
                false
        end,
    {reply, Reply, Channel};
handle_call(kick, _From, Channel) ->
    NChannel = ensure_disconnected(kicked, Channel),
    shutdown_and_reply(kicked, ok, NChannel);
handle_call(discard, _From, Channel) ->
    shutdown_and_reply(discarded, ok, Channel);
handle_call({takeover, 'begin', _Owner, undefined}, From, Channel) ->
    handle_call({takeover, 'begin'}, From, Channel);
handle_call({takeover, 'end', _Owner}, From, Channel) ->
    handle_call({takeover, 'end'}, From, Channel);
handle_call({takeover, 'begin'}, _From, Channel = #channel{session = Session}) ->
    {reply, {ok, #{session => Session}}, Channel};
handle_call({takeover, 'end'}, _From, Channel) ->
    NChannel = ensure_disconnected(takenover, Channel),
    shutdown_and_reply(takenover, [], NChannel);
handle_call(Req, _From, Channel) ->
    ?SLOG(error, #{msg => "unexpected_call", call => Req}),
    {reply, ignored, Channel}.

%%--------------------------------------------------------------------
%% Handle Cast
%%--------------------------------------------------------------------

-spec handle_cast(Req :: term(), channel()) ->
    ok | {ok, channel()} | {shutdown, Reason :: term(), channel()}.
handle_cast(close, Channel) ->
    ?SLOG(info, #{msg => "close_connection"}),
    shutdown(normal, Channel);
handle_cast(Req, Channel) ->
    ?SLOG(error, #{msg => "unexpected_cast", cast => Req}),
    {ok, Channel}.

%%--------------------------------------------------------------------
%% Handle Info
%%--------------------------------------------------------------------

-spec handle_info(Info :: term(), channel()) ->
    ok | {ok, channel()} | {shutdown, Reason :: term(), channel()}.
handle_info({subscribe, _AutoSubs}, Channel) ->
    {ok, Channel};
handle_info(
    {sock_closed, _Reason},
    #channel{connection_required = true, conn_state = connected} = Channel
) ->
    {ok, Channel};
handle_info({sock_closed, Reason}, Channel) ->
    shutdown(Reason, Channel);
handle_info(Info, Channel) ->
    ?SLOG(warning, #{msg => "unexpected_info", info => Info}),
    {ok, Channel}.

%%--------------------------------------------------------------------
%% Terminate
%%--------------------------------------------------------------------
terminate(Reason, #channel{
    clientinfo = ClientInfo,
    ctx = Ctx,
    session = Session
}) ->
    run_hooks(Ctx, 'session.terminated', [ClientInfo, Reason, Session]).

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------
set_peercert_infos(NoSSL, ClientInfo) when
    NoSSL =:= nossl;
    NoSSL =:= undefined
->
    ClientInfo;
set_peercert_infos(Peercert, ClientInfo) ->
    {DN, CN} = {esockd_peercert:subject(Peercert), esockd_peercert:common_name(Peercert)},
    ClientInfo#{dn => DN, cn => CN}.

ensure_timer(Name, Time, Msg, #channel{timers = Timers} = Channel) ->
    case maps:get(Name, Timers, undefined) of
        undefined ->
            make_timer(Name, Time, Msg, Channel);
        _ ->
            Channel
    end.

make_timer(Name, Time, Msg, Channel = #channel{timers = Timers}) ->
    TRef = emqx_utils:start_timer(Time, Msg),
    Channel#channel{timers = Timers#{Name => TRef}}.

ensure_keepalive_timer(Channel) ->
    ensure_keepalive_timer(fun ensure_timer/4, Channel).

ensure_keepalive_timer(Fun, #channel{keepalive = KeepAlive} = Channel) ->
    Heartbeat = emqx_keepalive:info(check_interval, KeepAlive),
    Fun(keepalive, Heartbeat, keepalive, Channel).

check_auth_state(Msg, #channel{connection_required = false} = Channel) ->
    case is_pubsub_request(Msg) of
        true ->
            authenticate_connectionless_pubsub(Msg, Channel);
        false ->
            call_session(handle_request, Msg, Channel)
    end;
check_auth_state(Msg, #channel{connection_required = true} = Channel) ->
    case is_create_connection_request(Msg) of
        true ->
            with_udp_proxy_decision(reject, call_session(handle_request, Msg, Channel));
        false ->
            URIQuery = emqx_coap_message:extract_uri_query(Msg),
            case get_query_value(<<"token">>, URIQuery) of
                undefined ->
                    %% Connection mode policy: reject requests without token/clientid.
                    ?SLOG(debug, #{
                        msg => "token_required_in_conn_mode",
                        message => emqx_coap_frame:redact(Msg)
                    }),
                    with_udp_proxy_decision(reject, missing_token_or_clientid_reply(Msg, Channel));
                _ ->
                    check_token(Msg, Channel)
            end
    end.
is_pubsub_request(Msg) ->
    case emqx_coap_message:get_option(uri_path, Msg, []) of
        [<<"ps">> | _] -> true;
        _ -> false
    end.
is_create_connection_request(#coap_message{method = Method} = Msg) ->
    URIPath = emqx_coap_message:get_option(uri_path, Msg, []),
    URIPath == [<<"mqtt">>, <<"connection">>] andalso Method == post.
is_delete_connection_request(#coap_message{method = Method} = Msg) ->
    URIPath = emqx_coap_message:get_option(uri_path, Msg, []),
    URIPath == [<<"mqtt">>, <<"connection">>] andalso Method == delete.
check_token(Msg, Channel) ->
    #channel{token = Token, clientinfo = ClientInfo} = Channel,
    #{clientid := ClientId} = ClientInfo,
    URIQuery = emqx_coap_message:extract_uri_query(Msg),
    ReqClientId = get_query_value(<<"clientid">>, URIQuery),
    ReqToken = get_query_value(<<"token">>, URIQuery),
    case Token =:= undefined andalso is_delete_connection_request(Msg) of
        true ->
            Reply = emqx_coap_message:piggyback({ok, deleted}, Msg),
            {shutdown, normal, Reply, Channel};
        false ->
            case {ReqClientId, ReqToken} of
                {ClientId, Token} when ReqClientId =/= undefined, ReqToken =/= undefined ->
                    with_udp_proxy_decision(commit, call_session_as_client(Msg, Channel));
                {ClientId, ReqToken1} when
                    ReqClientId =/= undefined, ReqToken1 =/= undefined, ReqToken1 =/= Token
                ->
                    %% Same clientid with mismatched token should be rejected directly.
                    with_udp_proxy_decision(reject, invalid_token_reply(Msg, Channel));
                {ReqClientId1, ReqToken1} when
                    ReqClientId1 =/= undefined,
                    ReqToken1 =/= undefined,
                    ReqClientId1 =/= ClientId
                ->
                    case Token of
                        undefined ->
                            %% No client has connected on this channel yet, so it
                            %% can resume the session of the client that the
                            %% request names.
                            try_takeover_with_token(Msg, ReqClientId1, ReqToken1, Channel);
                        _ ->
                            %% This channel already serves another client. It
                            %% keeps that client, also when the token is valid
                            %% for the client ID in the request.
                            with_udp_proxy_decision(reject, invalid_token_reply(Msg, Channel))
                    end;
                _ ->
                    with_udp_proxy_decision(reject, missing_token_or_clientid_reply(Msg, Channel))
            end
    end.

authenticate_connectionless_pubsub(Msg, Channel = #channel{ctx = Ctx}) ->
    AuthChannel = enrich_connectionless_auth_info(Msg, Channel),
    #channel{conninfo = ConnInfo0, clientinfo = ClientInfo0} = Channel,
    #channel{clientinfo = AuthClientInfo} = AuthChannel,
    case emqx_gateway_ctx:authenticate(Ctx, AuthClientInfo) of
        {ok, NClientInfo} ->
            restore_connectionless_auth_info(
                call_session(handle_request, Msg, AuthChannel#channel{clientinfo = NClientInfo}),
                ConnInfo0,
                ClientInfo0
            );
        {error, Reason} ->
            ?SLOG(warning, #{
                msg => "client_login_failed",
                clientid => maps:get(clientid, AuthClientInfo, undefined),
                username => maps:get(username, AuthClientInfo, undefined),
                reason => Reason
            }),
            connectionless_unauthorized_reply(Msg, Channel)
    end.

enrich_connectionless_auth_info(Msg, Channel) ->
    URIQuery = emqx_coap_message:extract_uri_query(Msg),
    Channel1 = enrich_connectionless_conninfo(URIQuery, Channel),
    {ok, Channel2} = enrich_clientinfo({URIQuery, Msg}, Channel1),
    Channel2.

enrich_connectionless_conninfo(
    URIQuery,
    Channel = #channel{
        heartbeat = Heartbeat,
        conninfo = ConnInfo0,
        clientinfo = ClientInfo
    }
) ->
    ClientId =
        case get_query_value(<<"clientid">>, URIQuery) of
            undefined -> maps:get(clientid, ClientInfo);
            ReqClientId -> ReqClientId
        end,
    NConnInfo = ConnInfo0#{
        clientid => ClientId,
        proto_name => <<"CoAP">>,
        proto_ver => <<"1">>,
        clean_start => true,
        keepalive => Heartbeat,
        expiry_interval => 0
    },
    Channel#channel{conninfo = NConnInfo}.

restore_connectionless_auth_info({ok, NChannel}, ConnInfo, ClientInfo) ->
    {ok, NChannel#channel{conninfo = ConnInfo, clientinfo = ClientInfo}};
restore_connectionless_auth_info({ok, Replies, NChannel}, ConnInfo, ClientInfo) ->
    {ok, Replies, NChannel#channel{conninfo = ConnInfo, clientinfo = ClientInfo}};
restore_connectionless_auth_info({shutdown, Reason, NChannel}, ConnInfo, ClientInfo) ->
    {shutdown, Reason, NChannel#channel{conninfo = ConnInfo, clientinfo = ClientInfo}};
restore_connectionless_auth_info({shutdown, Reason, Replies, NChannel}, ConnInfo, ClientInfo) ->
    {shutdown, Reason, Replies, NChannel#channel{conninfo = ConnInfo, clientinfo = ClientInfo}}.

connectionless_unauthorized_reply(Msg, Channel) ->
    Reply = emqx_coap_message:piggyback({error, unauthorized}, Msg),
    {ok, {outgoing, Reply}, Channel}.

try_takeover_with_token(Msg, ReqClientId, ReqToken, Channel = #channel{conninfo = ConnInfo}) ->
    %% The channel that holds the session checks the token and the peer
    %% certificate of this connection.
    Peercert = maps:get(peercert, ConnInfo, undefined),
    Req = {check_token_and_get_clientinfo, ReqToken, Peercert},
    case emqx_gateway_cm:call(coap, ReqClientId, Req) of
        {ok, ResumeClientInfo} ->
            takeover_and_handle_request(Msg, ReqClientId, ReqToken, ResumeClientInfo, Channel);
        undefined ->
            invalid_token_reply(Msg, Channel);
        false ->
            invalid_token_reply(Msg, Channel);
        _ ->
            invalid_token_reply(Msg, Channel)
    end.

takeover_and_handle_request(Msg, ReqClientId, ReqToken, ResumeClientInfo, Channel) ->
    #channel{ctx = Ctx, conninfo = ConnInfo, clientinfo = ClientInfo0} = Channel,
    NClientInfo = merge_takeover_clientinfo(ReqClientId, ClientInfo0, ResumeClientInfo),
    Mode = {takeover, force},
    CreateSessionFun = fun(_, _) -> emqx_coap_session:new() end,
    SessionMod = emqx_coap_session,
    case
        emqx_gateway_ctx:open_session(
            Ctx, Mode, NClientInfo, ConnInfo, CreateSessionFun, SessionMod
        )
    of
        {ok, #{session := Session, present := true}} ->
            Channel0 = Channel#channel{
                session = Session,
                clientinfo = NClientInfo,
                token = ReqToken
            },
            NChannel = ensure_connected(Channel0),
            %% The channel is connected without a connection request. The
            %% connection process writes the channel info on this event.
            Result = with_connected_event(call_session_as_client(Msg, NChannel)),
            with_udp_proxy_decision(commit, Result);
        {ok, #{present := false}} ->
            ok = maybe_unregister_channel(ReqClientId),
            %% The session can be resumed and then not be handed over. This
            %% channel serves no client, so each subscription it has comes
            %% from that resume.
            ok = unsubscribe_all(),
            with_udp_proxy_decision(reject, invalid_token_reply(Msg, Channel));
        _ ->
            with_udp_proxy_decision(reject, invalid_token_reply(Msg, Channel))
    end.

with_connected_event({ok, Channel}) ->
    {ok, [{event, connected}], Channel};
with_connected_event({ok, Reply, Channel}) when is_tuple(Reply) ->
    {ok, [Reply, {event, connected}], Channel};
with_connected_event({ok, Replies, Channel}) when is_list(Replies) ->
    {ok, Replies ++ [{event, connected}], Channel};
with_connected_event(Shutdown) ->
    Shutdown.

with_udp_proxy_decision(Decision, {ok, Channel}) ->
    {ok, {udp_proxy, Decision}, Channel};
with_udp_proxy_decision(Decision, {ok, Reply, Channel}) when is_tuple(Reply) ->
    {ok, [{udp_proxy, Decision}, Reply], Channel};
with_udp_proxy_decision(Decision, {ok, Replies, Channel}) when is_list(Replies) ->
    {ok, [{udp_proxy, Decision} | Replies], Channel};
with_udp_proxy_decision(_Decision, Shutdown) ->
    Shutdown.

%% The decision that the connection takes from the replies: the last one, or
%% `reject' when there is none.
udp_proxy_decision({ok, {udp_proxy, Decision}, _Channel}) ->
    Decision;
udp_proxy_decision({ok, Replies, _Channel}) when is_list(Replies) ->
    lists:foldl(
        fun
            ({udp_proxy, Decision}, _Acc) -> Decision;
            (_Reply, Acc) -> Acc
        end,
        reject,
        Replies
    );
udp_proxy_decision(_Result) ->
    reject.

%% The channel is the last element of each result.
set_result_source(Source, Result) ->
    N = tuple_size(Result),
    Channel = element(N, Result),
    setelement(N, Result, Channel#channel{source = Source}).

%% A session that was created with a peer certificate can be resumed only by a
%% connection that presents the same certificate.
can_resume_with_peercert(Peercert, ReqPeercert) when is_binary(Peercert) ->
    Peercert =:= ReqPeercert;
can_resume_with_peercert(nossl, _ReqPeercert) ->
    true;
can_resume_with_peercert(undefined, _ReqPeercert) ->
    true;
can_resume_with_peercert(_Peercert, _ReqPeercert) ->
    false.

%% Client info keys that describe the connection which received the request.
%% `dn' and `cn' come from the peer certificate of that connection.
-define(TAKEOVER_CONN_KEYS, [zone, listener, protocol, peerhost, peername, sockport, dn, cn]).

%% Build the client info of the resumed session. All keys come from the resumed
%% client info (the authentication result included), except the connection keys,
%% which come from the channel that received the request.
merge_takeover_clientinfo(ReqClientId, ClientInfo0, ResumeClientInfo) ->
    ResumeInfo = maps:without(?TAKEOVER_CONN_KEYS, ResumeClientInfo),
    ConnFacts = maps:with(?TAKEOVER_CONN_KEYS, ClientInfo0),
    maps:merge(ResumeInfo, ConnFacts#{clientid => ReqClientId}).

invalid_token_reply(Msg, Channel) ->
    ErrMsg = <<"Invalid token or clientid in connection mode">>,
    Reply = emqx_coap_message:piggyback({error, unauthorized}, ErrMsg, Msg),
    {ok, {outgoing, Reply}, Channel}.

missing_token_or_clientid_reply(Msg, Channel) ->
    ErrMsg = <<"Missing token or clientid in connection mode">>,
    Reply = emqx_coap_message:piggyback({error, bad_request}, ErrMsg, Msg),
    {ok, {outgoing, Reply}, Channel}.

unsubscribe_all() ->
    lists:foreach(
        fun({Topic, _SubOpts}) -> ok = emqx_broker:unsubscribe(Topic) end,
        emqx_broker:subscriptions(self())
    ).

maybe_unregister_channel(ReqClientId) ->
    try emqx_gateway_cm:unregister_channel(coap, ReqClientId) of
        ok ->
            ok
    catch
        _:Reason ->
            ?SLOG(warning, #{
                msg => "failed_unregister_takeover_fallback_channel",
                clientid => ReqClientId,
                reason => Reason
            }),
            ok
    end.

get_query_value(Key, URIQuery) ->
    RawValue =
        case maps:find(Key, URIQuery) of
            {ok, Value} ->
                Value;
            error ->
                maps:get(binary_to_list(Key), URIQuery, undefined)
        end,
    normalize_query_value(RawValue).

normalize_query_value(undefined) ->
    undefined;
normalize_query_value(Value) when is_binary(Value) ->
    Value;
normalize_query_value(Value) when is_list(Value) ->
    list_to_binary(Value);
normalize_query_value(Value) when is_integer(Value) ->
    integer_to_binary(Value);
normalize_query_value(Value) ->
    Value.
run_conn_hooks(Input, Channel) ->
    #channel{ctx = Ctx, conninfo = ConnInfo} = Channel,
    ConnProps = #{},
    case run_hooks(Ctx, 'client.connect', [ConnInfo], ConnProps) of
        Error = {error, _Reason} -> Error;
        _NConnProps -> {ok, Input, Channel}
    end.
enrich_conninfo({Queries, _Msg}, Channel) ->
    #channel{heartbeat = Heartbeat, conninfo = ConnInfo} = Channel,
    case Queries of
        #{<<"clientid">> := ClientId} ->
            NConnInfo = ConnInfo#{
                clientid => ClientId,
                proto_name => <<"CoAP">>,
                proto_ver => <<"1">>,
                clean_start => true,
                keepalive => Heartbeat,
                expiry_interval => 0
            },
            {ok, Channel#channel{conninfo = NConnInfo}};
        _ ->
            {error, "clientid is required", Channel}
    end.
enrich_clientinfo({Queries, _Msg}, Channel) ->
    #channel{conninfo = ConnInfo, clientinfo = ClientInfo0} = Channel,
    ClientInfo = ClientInfo0#{
        clientid => maps:get(clientid, ConnInfo),
        username => get_query_value(<<"username">>, Queries),
        password => get_query_value(<<"password">>, Queries)
    },
    {ok, Channel#channel{clientinfo = ClientInfo}}.
set_log_meta(_Input, #channel{clientinfo = #{clientid := ClientId}}) ->
    emqx_logger:set_metadata_clientid(ClientId),
    ok.
auth_connect(_Input, Channel) ->
    #channel{ctx = Ctx, clientinfo = ClientInfo} = Channel,
    #{clientid := ClientId, username := Username} = ClientInfo,
    case emqx_gateway_ctx:authenticate(Ctx, ClientInfo) of
        {ok, NClientInfo} ->
            {ok, Channel#channel{clientinfo = NClientInfo}};
        {error, Reason} ->
            ?SLOG(warning, #{
                msg => "client_login_failed",
                username => Username,
                clientid => ClientId,
                reason => Reason
            }),
            {error, Reason}
    end.
process_connect(Channel, Msg, Result, Iter) ->
    #channel{ctx = Ctx, session = Session, conninfo = ConnInfo, clientinfo = ClientInfo} = Channel,
    SessFun = fun(_, _) -> Session end,
    case
        emqx_gateway_ctx:open_session(Ctx, true, ClientInfo, ConnInfo, SessFun, emqx_coap_session)
    of
        {ok, _Sess} ->
            RandVal = rand:uniform(?TOKEN_MAXIMUM),
            Token = erlang:list_to_binary(erlang:integer_to_list(RandVal)),
            NResult = Result#{events => [{event, connected}]},
            %% The token is a credential: wrap it so that it cannot leak through
            %% the packet debug logs. `emqx_coap_frame:serialize_pkt/2' unwraps it.
            SensitiveToken = emqx_secret:wrap(Token),
            iter(
                Iter,
                reply({ok, created}, SensitiveToken, Msg, NResult),
                Channel#channel{token = Token}
            );
        {error, Reason} ->
            ?SLOG(error, #{
                msg => "failed_open_session",
                clientid => maps:get(clientid, ClientInfo),
                reason => Reason
            }),
            iter(Iter, reply({error, bad_request}, Msg, Result), Channel)
    end.
schedule_connection_expire(Channel = #channel{ctx = Ctx, clientinfo = ClientInfo}) ->
    case emqx_gateway_ctx:connection_expire_interval(Ctx, ClientInfo) of
        undefined -> Channel;
        Interval -> ensure_timer(connection_expire_timer, Interval, connection_expire, Channel)
    end.
run_hooks(Ctx, Name, Args) ->
    emqx_gateway_ctx:metrics_inc(Ctx, Name),
    emqx_hooks:run(Name, Args).
run_hooks(Ctx, Name, Args, Acc) ->
    emqx_gateway_ctx:metrics_inc(Ctx, Name),
    emqx_hooks:run_fold(Name, Args, Acc).
metrics_inc(Name, Ctx) -> emqx_gateway_ctx:metrics_inc(Ctx, Name).

ensure_connected(Channel) ->
    #channel{ctx = Ctx, conninfo = ConnInfo0, clientinfo = ClientInfo} = Channel,
    ConnInfo = ensure_conninfo_required_fields(ClientInfo, ConnInfo0),
    NConnInfo = ConnInfo#{connected_at => erlang:system_time(millisecond)},
    _ = run_hooks(Ctx, 'client.connack', [NConnInfo, connection_accepted, #{}]),
    ok = run_hooks(Ctx, 'client.connected', [ClientInfo, NConnInfo]),
    schedule_connection_expire(Channel#channel{conninfo = NConnInfo, conn_state = connected}).

ensure_conninfo_required_fields(ClientInfo, ConnInfo0) ->
    ClientId = maps:get(clientid, ClientInfo, maps:get(clientid, ConnInfo0, undefined)),
    ConnInfo1 =
        case ClientId of
            undefined -> ConnInfo0;
            _ -> ConnInfo0#{clientid => ClientId}
        end,
    ConnInfo1#{
        proto_name => maps:get(proto_name, ConnInfo1, <<"CoAP">>),
        proto_ver => maps:get(proto_ver, ConnInfo1, <<"1">>)
    }.

ensure_disconnected(Reason, Channel) ->
    #channel{ctx = Ctx, conninfo = ConnInfo, clientinfo = ClientInfo, conn_state = ConnState} =
        Channel,
    NConnInfo = ConnInfo#{disconnected_at => erlang:system_time(millisecond)},
    case ConnState of
        connected -> ok = run_hooks(Ctx, 'client.disconnected', [ClientInfo, Reason, NConnInfo]);
        _ -> ok
    end,
    Channel#channel{conninfo = NConnInfo, conn_state = disconnected}.
shutdown(Reason, Channel) -> {shutdown, Reason, Channel}.
shutdown_and_reply(Reason, Reply, Channel) -> {shutdown, Reason, Reply, Channel}.

call_session(handle_request, Msg, #channel{session = Session, source = Source} = Channel) ->
    Result = emqx_coap_session:handle_request(Source, Msg, Session),
    handle_result(Result, Channel);
call_session(Fun, Msg, #channel{session = Session} = Channel) ->
    Result0 = emqx_coap_session:Fun(Msg, Session),
    {Result, Channel1} = maybe_attach_blockwise_to_session_result(Fun, Msg, Result0, Channel),
    handle_result(Result, Channel1).

maybe_attach_blockwise_to_session_result(
    handle_response,
    #coap_message{type = reset},
    Result,
    Channel0
) ->
    Channel = clear_discarded_observe_blockwise(Result, Channel0),
    {attach_and_drain_channel_blockwise(Result, Channel), Channel};
maybe_attach_blockwise_to_session_result(timeout, _Timer, Result, Channel0) ->
    Channel = clear_discarded_observe_blockwise(Result, Channel0),
    {attach_and_drain_channel_blockwise(Result, Channel), Channel};
maybe_attach_blockwise_to_session_result(handle_response, _Msg, Result, Channel) ->
    {attach_and_drain_channel_blockwise(Result, Channel), Channel};
maybe_attach_blockwise_to_session_result(_Fun, _Msg, Result, Channel) ->
    {Result, Channel}.

attach_and_drain_channel_blockwise(Result0, Channel) ->
    Result = attach_channel_blockwise(Result0, Channel),
    case {maps:get(session, Result, undefined), maps:get(blockwise, Result, undefined)} of
        {Session, BW} when Session =/= undefined, is_map(BW) ->
            DrainResult = emqx_coap_session:drain_pending_observe_notifications(Session, BW),
            merge_session_drain_result(Result, DrainResult);
        _ ->
            Result
    end.

attach_channel_blockwise(#{blockwise := _} = Result, _Channel) ->
    Result;
attach_channel_blockwise(Result, #channel{blockwise = BW}) when is_map(BW) ->
    Result#{blockwise => BW};
attach_channel_blockwise(Result, _Channel) ->
    Result.

clear_discarded_observe_blockwise(Result, Channel) ->
    case is_discarded_observe_notification(Result) of
        true ->
            lists:foldl(
                fun clear_observe_blockwise/2,
                Channel,
                maps:get(observe_notification_done_tokens, Result, [])
            );
        false ->
            Channel
    end.

is_discarded_observe_notification(#{proto := {reset, _}}) ->
    true;
is_discarded_observe_notification(#{proto := {ack_failure, _}}) ->
    true;
is_discarded_observe_notification(_Result) ->
    false.

clear_observe_blockwise(<<>>, Channel) ->
    Channel;
clear_observe_blockwise(
    Token, #channel{blockwise = #{server_tx_block2 := ServerTx0} = BW0} = Channel
) ->
    #channel{conninfo = ConnInfo} = Channel,
    PeerKey = maps:get(peername, ConnInfo, undefined),
    ServerTx = maps:remove({server_tx_block2, PeerKey, Token}, ServerTx0),
    Channel#channel{blockwise = BW0#{server_tx_block2 => ServerTx}};
clear_observe_blockwise(_Token, Channel) ->
    Channel.

%% A request with the client ID and the token of the client. Only the client
%% can send it, and it can send it from any address, also when its address
%% changes between a request and its retransmission. So the exchange is not
%% tied to the source of the request.
call_session_as_client(Msg, #channel{source = Source} = Channel) ->
    Result = call_session(handle_request, Msg, Channel#channel{source = client}),
    set_result_source(Source, Result).

handle_result(Result, Channel) ->
    iter(
        [
            session,
            fun process_session/4,
            blockwise,
            fun process_blockwise/4,
            proto,
            fun process_protocol/4,
            reply,
            fun process_reply/4,
            out,
            fun process_out/4,
            fun process_nothing/3
        ],
        Result,
        Channel
    ).
call_handler(
    request, Msg, Result, #channel{blockwise = BW0, conninfo = ConnInfo, ctx = Ctx} = Channel, Iter
) ->
    PeerKey = maps:get(peername, ConnInfo, undefined),
    case emqx_coap_blockwise:server_incoming(Msg, PeerKey, BW0) of
        {reply, Reply, BW1} ->
            maybe_inc_block2_completed(Reply, Ctx),
            drain_observe_after_blockwise(reply(Reply, Result), BW1, Channel, Iter);
        {error, Reply, BW1} ->
            metrics_inc('blockwise.tx_block2.failed', Ctx),
            drain_observe_after_blockwise(reply(Reply, Result), BW1, Channel, Iter);
        {continue, Reply, BW1} ->
            drain_observe_after_blockwise(reply(Reply, Result), BW1, Channel, Iter);
        {Tag, Msg2, BW1} when Tag =:= pass; Tag =:= complete ->
            do_call_handler_request(Msg2, Result, Channel#channel{blockwise = BW1}, Iter)
    end;
call_handler(response, {{send_request, From}, Response}, Result, Channel, Iter) ->
    gen_server:reply(From, Response),
    iter(Iter, Result, Channel);
call_handler(_, _, Result, Channel, Iter) ->
    iter(Iter, Result, Channel).

do_call_handler_request(Msg, Result, Channel, Iter) ->
    #channel{
        ctx = Ctx,
        clientinfo = ClientInfo,
        connection_required = ConnectionRequired,
        session = Session
    } = Channel,
    Result0 = Result#{request_msg => Msg},
    HandlerResult =
        case emqx_coap_message:get_option(uri_path, Msg) of
            [<<"ps">> | RestPath] ->
                IsConnectionless = not ConnectionRequired,
                emqx_coap_pubsub_handler:handle_request(
                    RestPath, Msg, Ctx, ClientInfo, IsConnectionless, Session
                );
            [<<"mqtt">> | RestPath] ->
                emqx_coap_mqtt_handler:handle_request(RestPath, Msg, Ctx, ClientInfo);
            _ ->
                reply({error, bad_request}, Msg)
        end,
    iter(
        [
            connection,
            fun process_connection/4,
            subscribe,
            fun process_subscribe/4
            | Iter
        ],
        maps:merge(Result0, HandlerResult),
        Channel
    ).

process_session(Session, Result, Channel, Iter) ->
    iter(Iter, Result, Channel#channel{session = Session}).
process_blockwise(BW, Result, Channel, Iter) ->
    iter(Iter, Result, Channel#channel{blockwise = BW}).
process_protocol({Type, Msg}, Result, Channel, Iter) ->
    call_handler(Type, Msg, Result, Channel, Iter).
process_out(Outs, Result, Channel, _) ->
    Outs2 = lists:reverse(Outs),
    Events = maps:get(events, Result, []),
    {ok, [{outgoing, Outs2}] ++ Events, schedule_blockwise_timer(Channel)}.
process_nothing(_, _, Channel) -> {ok, schedule_blockwise_timer(Channel)}.

drain_observe_after_blockwise(
    Result0,
    BW0,
    #channel{session = Session0} = Channel0,
    Iter
) when Session0 =/= undefined ->
    DrainResult = emqx_coap_session:drain_pending_observe_notifications(Session0, BW0),
    Session = maps:get(session, DrainResult, Session0),
    BW = maps:get(blockwise, DrainResult, BW0),
    Result = merge_observe_drain_result(Result0, DrainResult),
    iter(Iter, Result, Channel0#channel{session = Session, blockwise = BW});
drain_observe_after_blockwise(Result, BW, Channel, Iter) ->
    iter(Iter, Result, Channel#channel{blockwise = BW}).

merge_observe_drain_result(Result0, DrainResult) ->
    Result1 = maps:merge(Result0, maps:without([out, session], DrainResult)),
    add_outs(maps:get(out, DrainResult, []), Result1).

merge_session_drain_result(Result0, DrainResult) ->
    Result1 = maps:merge(Result0, maps:without([out], DrainResult)),
    add_outs(maps:get(out, DrainResult, []), Result1).

add_outs(Outs, Result) ->
    lists:foldl(
        fun emqx_coap_medium:out/2,
        Result,
        Outs
    ).

process_connection({open, Req}, Result, Channel = #channel{conn_state = idle}, Iter) ->
    Queries = emqx_coap_message:extract_uri_query(Req),
    Pipeline = [
        fun enrich_conninfo/2,
        fun run_conn_hooks/2,
        fun enrich_clientinfo/2,
        fun set_log_meta/2,
        fun auth_connect/2
    ],
    case emqx_utils:pipeline(Pipeline, {Queries, Req}, Channel) of
        {ok, _Input, NChannel} ->
            process_connect(ensure_connected(NChannel), Req, Result, Iter);
        {error, ReasonCode, NChannel} ->
            Payload = <<"Login Failed: ", (emqx_gateway_utils:reason_text(ReasonCode))/binary>>,
            Reply = emqx_coap_message:piggyback({error, bad_request}, Payload, Req),
            process_shutdown(Reply, Result, NChannel, Iter)
    end;
process_connection(
    {open, Req},
    Result,
    Channel = #channel{conn_state = ConnState, clientinfo = #{clientid := ClientId}},
    Iter
) when ConnState == connected ->
    Queries = emqx_coap_message:extract_uri_query(Req),
    ErrMsg0 =
        case Queries of
            #{<<"clientid">> := ClientId} -> "client has connected";
            #{<<"clientid">> := ReqClientId} -> ["channel has registered by: ", ReqClientId];
            _ -> "invalid queries"
        end,
    ErrMsg = io_lib:format("Bad Request: ~ts", [ErrMsg0]),
    Payload = iolist_to_binary(ErrMsg),
    iter(Iter, reply({error, bad_request}, Payload, Req, Result), Channel);
process_connection({close, Msg}, _, Channel, _) ->
    Queries = emqx_coap_message:extract_uri_query(Msg),
    case maps:get(<<"clientid">>, Queries, undefined) of
        undefined -> ok;
        ClientId -> emqx_gateway_cm:cast(coap, ClientId, close)
    end,
    Reply = emqx_coap_message:piggyback({ok, deleted}, Msg),
    NChannel = ensure_disconnected(normal, Channel),
    {shutdown, normal, Reply, NChannel}.
process_subscribe({Sub, Msg}, Result, #channel{session = Session} = Channel, Iter) ->
    Result2 = emqx_coap_session:process_subscribe(Sub, Msg, Result, Session),
    {Result3, Channel1} = apply_observe_update(Result2, Channel),
    iter(
        [session, fun process_session/4, blockwise, fun process_blockwise/4 | Iter],
        Result3,
        Channel1
    ).

apply_observe_update(Result, Channel) ->
    case maps:get(observe_cleared_tokens, Result, []) of
        [] ->
            {Result, Channel};
        Tokens ->
            Channel1 = lists:foldl(fun clear_observe_blockwise/2, Channel, Tokens),
            Result1 = maps:remove(observe_cleared_tokens, Result),
            {attach_and_drain_channel_blockwise(Result1, Channel1), Channel1}
    end.

apply_management_observe_update(Result, Channel) ->
    {Result1, Channel1} = apply_observe_update(Result, Channel),
    NChannel = Channel1#channel{
        session = maps:get(session, Result1),
        blockwise = maps:get(blockwise, Result1, Channel1#channel.blockwise)
    },
    Outs = lists:reverse(maps:get(out, Result1, [])),
    {NChannel, [{outgoing, Outs}, {event, updated}]}.

process_reply(
    Reply,
    Result,
    #channel{source = Source, session = Session, blockwise = BW0, conninfo = ConnInfo, ctx = Ctx} =
        Channel,
    _
) ->
    Req = maps:get(request_msg, Result, undefined),
    PeerKey = maps:get(peername, ConnInfo, undefined),
    {Reply1, BW1} = maybe_prepare_block2_reply(Req, Reply, PeerKey, Ctx, BW0),
    Session2 = emqx_coap_session:set_reply(Source, Reply1, Session),
    DrainResult = emqx_coap_session:drain_pending_observe_notifications(Session2, BW1),
    Session3 = maps:get(session, DrainResult),
    BW2 = maps:get(blockwise, DrainResult),
    Result1 = merge_observe_drain_result(Result, DrainResult),
    Outs = maps:get(out, Result1, []),
    Outs2 = lists:reverse(Outs),
    Events = maps:get(events, Result, []),
    Channel1 = Channel#channel{session = Session3, blockwise = BW2},
    {ok, [{outgoing, [Reply1 | Outs2]}] ++ Events, schedule_blockwise_timer(Channel1)}.

schedule_blockwise_timer(#channel{timers = Timers, session = Session, blockwise = BW} = Channel) ->
    OldRef = maps:get(blockwise_expire, Timers, undefined),
    ok = emqx_utils:cancel_timer(OldRef),
    Timers1 = maps:remove(blockwise_expire, Timers),
    case Session =/= undefined andalso emqx_coap_session:info(mqueue_len, Session) > 0 of
        false ->
            Channel#channel{timers = Timers1};
        true ->
            case emqx_coap_blockwise:next_expiry(BW) of
                undefined ->
                    Channel#channel{timers = Timers1};
                Expiry ->
                    Delay = max(1, Expiry - erlang:monotonic_time(millisecond)),
                    Ref = emqx_utils:start_timer(Delay, blockwise_expire),
                    Channel#channel{timers = Timers1#{blockwise_expire => Ref}}
            end
    end.

process_shutdown(Reply, _Result, Channel, _) -> {shutdown, normal, Reply, Channel}.

maybe_prepare_block2_reply(Req, Reply, _PeerKey, _Ctx, BW) when
    not is_record(Req, coap_message); not is_record(Reply, coap_message)
->
    {Reply, BW};
maybe_prepare_block2_reply(Req, Reply, PeerKey, Ctx, BW0) ->
    case emqx_coap_blockwise:server_prepare_out_response(Req, Reply, PeerKey, BW0) of
        {single, Reply1, BW1} ->
            {Reply1, BW1};
        {chunked, Reply1, BW1} ->
            metrics_inc('blockwise.tx_block2.started', Ctx),
            maybe_inc_block2_completed(Reply1, Ctx),
            {Reply1, BW1};
        {error, Reply1, BW1} ->
            metrics_inc('blockwise.tx_block2.failed', Ctx),
            {Reply1, BW1};
        {busy, _Reason, BW1} ->
            metrics_inc('blockwise.tx_block2.failed', Ctx),
            BusyReply = emqx_coap_message:set(
                max_age, 1, emqx_coap_message:piggyback({error, service_unavailable}, Req)
            ),
            {BusyReply, BW1};
        {too_large, BW1} ->
            metrics_inc('blockwise.tx_block2.failed', Ctx),
            {emqx_coap_message:piggyback({error, service_unavailable}, Req), BW1}
    end.

maybe_inc_block2_completed(Reply, Ctx) ->
    case emqx_coap_message:get_option(block2, Reply, undefined) of
        {_, false, _} -> metrics_inc('blockwise.tx_block2.completed', Ctx);
        _ -> ok
    end.
