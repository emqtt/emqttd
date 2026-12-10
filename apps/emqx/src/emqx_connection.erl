%%--------------------------------------------------------------------
%% Copyright (c) 2018-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% This module interacts with the transport layer of MQTT
%% Transport:
%%   - TCP connection
%%   - TCP/TLS connection
%%   - QUIC Stream
%%
%% For WebSocket transport, @see `emqx_ws_connection`.
%% For `esockd_socket` transport, @see `emqx_socket_connection`.

%% NOTE
%% When changing this module, please make an effort to port changes to
%% `emqx_socket_connection` module if they make sense there, and vice
%% versa.
-module(emqx_connection).

-include("emqx.hrl").
-include("emqx_mqtt.hrl").
-include("logger.hrl").
-include("types.hrl").
-include("emqx_external_trace.hrl").
-include("emqx_instr.hrl").
-include("emqx_config.hrl").
-include("emqx_connection_conf.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-ifdef(TEST).
-compile(export_all).
-compile(nowarn_export_all).
-endif.

-elvis([{elvis_style, used_ignored_variable, disable}]).
-elvis([{elvis_style, no_invalid_dynamic_calls, #{ignore => [emqx_connection]}}]).
%% Forced GC is this module's job.
-elvis([{elvis_style, no_common_caveats_call, disable}]).

%% API
-export([
    start_link/3,
    stop/1
]).

-export([
    info/1,
    info/2,
    stats/1
]).

%% `emqx_congestion` callbacks:
-export([
    sockstats/2,
    sockopts/2
]).

-export([
    async_set_keepalive/3,
    async_set_keepalive/5,
    async_set_socket_options/2
]).

-export([
    call/2,
    call/3,
    cast/2
]).

%% Callback
-export([init/4]).

%% Sys callbacks
-export([
    system_continue/3,
    system_terminate/4,
    system_code_change/4,
    system_get_state/1
]).

%% Internal callback
-export([wakeup_from_hib/2, recvloop/2, get_state/1]).

%% Export for CT
-export([set_field/3]).

-export_type([
    state/0,
    parser/0
]).

-record(thresholds, {
    gc_packets,
    gc_bytes,
    oom_packets,
    senq_bytes
}).

-record(state, {
    %% TCP/TLS Transport
    transport :: esockd:transport(),
    %% TCP/TLS Socket
    socket :: esockd:socket() | emqx_quic_stream:socket(),
    %% Sock State.
    %% `congested` or the reference of the send queue check timer denotes
    %% send queue congestion. `tarpit` denotes a banned client that is held
    %% until the tarpit timer fires; the socket is not read any more.
    sockstate :: emqx_types:sockstate() | congested | reference() | tarpit,
    %% Packet parser / serializer (undefined before initialization)
    parser :: undefined | parser(),
    serialize :: emqx_frame:serialize_opts(),
    %% Channel State
    channel :: emqx_channel:channel(),
    %% FIXME
    thresholds :: #thresholds{},
    %% Stats Timer
    %% When `disabled` stats are never reported.
    %% Until complete CONNECT packet received acts as idle timer, which shuts
    %% the connection down once triggered.
    stats_timer :: disabled | option(reference()) | {idle, reference()},

    %% Conf tuple, rarely changes:
    conf :: #conf{},

    %% QUIC conn shared state
    quic_conn_ss :: option(map()),

    %% Tenant Namespace
    namespace = ?global_ns :: emqx_config:maybe_namespace(),

    %% Extra field for future hot-upgrade support
    extra = []
}).

-type parser() ::
    %% Special, slightly better optimized "complete-frames" parser.
    %% Expected to be enabled when `{packet, mqtt}` is used for MQTT framing.
    {frame, emqx_frame:parse_state_initial()}
    %% Bytestream parser.
    | _Stream :: emqx_frame:parse_state().

-opaque state() :: #state{}.

%% Interval of the send queue check while the send queue is congested.
%% The interval doubles after each check that finds the queue still congested.
-define(SENDQ_CHECK_MIN, 100).
-define(SENDQ_CHECK_MAX, 1600).

-define(IS_CONGESTED(SockSt), (SockSt =:= congested orelse is_reference(SockSt))).

-define(SOCK_STATS, [
    recv_oct,
    send_oct,
    send_pend
]).

-define(LOG(Level, Data),
    ?SLOG(Level, begin
        Data
    end#{
        tag => "MQTT"
    })
).

-define(IS_NORMAL_SOCKET_ERROR(R),
    % Normal close
    (R =:= closed orelse
        % Socket handle is no longer valid in os
        R =:= einval orelse
        % Some race condition may cause enotconn instead of einval, hard to reproduce
        R =:= enotconn orelse
        % Packet size too large when {packet, mqtt} option is set for gen_tcp
        R =:= emsgsize)
).

-dialyzer({no_match, [info/2]}).
-dialyzer(
    {nowarn_function, [
        init/4,
        do_init/4,
        init_state/3,
        run_loop/2,
        system_terminate/4,
        system_code_change/4
    ]}
).
-dialyzer({no_missing_calls, [handle_msg/2]}).
%% For unknown reasons, dialyzer thinks that these functions are never called...
-compile(
    {nowarn_unused_function, [
        activate_socket_for_connect/1,
        active_n/1,
        pending_transport_error/0,
        set_tcp_keepalive/1
    ]}
).

-ifndef(BUILD_WITHOUT_QUIC).
-spec start_link
    (esockd:transport(), esockd:socket(), emqx_channel:opts()) ->
        {ok, pid()};
    (
        emqx_quic_stream,
        {ConnOwner :: pid(), quicer:connection_handle(), quicer:new_conn_props()},
        emqx_quic_connection:cb_state()
    ) ->
        {ok, pid()}.
-else.
-spec start_link(esockd:transport(), esockd:socket(), emqx_channel:opts()) -> {ok, pid()}.
-endif.

start_link(Transport, Socket, Options) ->
    Args = [self(), Transport, Socket, Options],
    #{listener := Listener, zone := Zone} = Options,
    SpawnOpts = [link | emqx_connection_conf:spawn_opts(Listener, Zone)],
    CPid = proc_lib:spawn_opt(?MODULE, init, Args, SpawnOpts),
    {ok, CPid}.

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

%% @doc Get infos of the connection/channel.
-spec info(pid() | state()) -> emqx_types:infos().
info(CPid) when is_pid(CPid) ->
    call(CPid, info);
info(#state{channel = Channel}) ->
    emqx_channel:info(Channel).

-spec info([atom()] | atom() | tuple(), pid() | state()) -> term().
info(Keys, State) when is_list(Keys) ->
    [{Key, info(Key, State)} || Key <- Keys];
info(socktype, #state{transport = Transport, socket = Socket}) ->
    Transport:type(Socket);
info(peername, #state{channel = Channel}) ->
    emqx_channel:info(peername, Channel);
info(sockname, #state{channel = Channel}) ->
    emqx_channel:info(sockname, Channel);
info(sockstate, #state{sockstate = SockSt}) when is_reference(SockSt) ->
    congested;
info(sockstate, #state{sockstate = SockSt}) ->
    SockSt;
info(stats_timer, #state{stats_timer = StatsTimer}) ->
    StatsTimer;
info(zone, #state{conf = #conf{zone = Zone}}) ->
    Zone;
info(listener, #state{conf = #conf{listener = Listener}}) ->
    Listener;
info({channel, Info}, #state{channel = Channel}) ->
    emqx_channel:info(Info, Channel).

%% @doc Get stats of the connection/channel.
-spec stats(pid() | state()) -> emqx_types:stats().
stats(CPid) when is_pid(CPid) ->
    call(CPid, stats);
stats(State = #state{channel = Channel}) ->
    SockStats = sockstats(?SOCK_STATS, State),
    ChanStats = emqx_channel:stats(Channel),
    ProcStats = emqx_utils:proc_stats(),
    lists:append([SockStats, ChanStats, ProcStats]).

%% @doc Gather socket statistics, for `emqx_congestion` alarms.
-spec sockstats([atom()], state()) -> emqx_types:stats().
sockstats(Keys, #state{socket = Socket, transport = Transport}) ->
    case Transport:getstat(Socket, Keys) of
        {ok, Ss} -> Ss;
        {error, _} -> []
    end.

%% @doc Gather socket options, for `emqx_congestion` alarms.
-spec sockopts([atom()], state()) -> emqx_types:stats().
sockopts(Names, #state{socket = Socket, transport = Transport}) ->
    case Transport:getopts(Socket, Names) of
        {ok, Opts} -> Opts;
        {error, _} -> []
    end.

%% @doc Set TCP keepalive socket options to override system defaults.
%% Idle: The number of seconds a connection needs to be idle before
%%       TCP begins sending out keep-alive probes (Linux default 7200).
%% Interval: The number of seconds between TCP keep-alive probes
%%           (Linux default 75).
%% Probes: The maximum number of TCP keep-alive probes to send before
%%         giving up and killing the connection if no response is
%%         obtained from the other end (Linux default 9).
%%
%% NOTE: This API sets TCP socket options, which has nothing to do with
%%       the MQTT layer's keepalive (PINGREQ and PINGRESP).
async_set_keepalive(Idle, Interval, Probes) ->
    async_set_keepalive(os:type(), self(), Idle, Interval, Probes).

async_set_keepalive(OS, Pid, Idle, Interval, Probes) ->
    case emqx_schema:tcp_keepalive_opts(OS, Idle, Interval, Probes) of
        {ok, Options} ->
            async_set_socket_options(Pid, Options);
        {error, {unsupported_os, OS}} ->
            ?LOG(warning, #{
                msg => "Unsupported operation: set TCP keepalive",
                os => OS
            }),
            ok
    end.

%% @doc Set custom socket options.
%% This API is made async because the call might be originated from
%% a hookpoint callback (otherwise deadlock).
%% If failed to set, the error message is logged.
async_set_socket_options(Pid, Options) ->
    cast(Pid, {async_set_socket_options, Options}).

cast(Pid, Req) ->
    gen_server:cast(Pid, Req).

call(Pid, Req) ->
    call(Pid, Req, infinity).
call(Pid, Req, Timeout) ->
    gen_server:call(Pid, Req, Timeout).

stop(Pid) ->
    gen_server:stop(Pid).

%%--------------------------------------------------------------------
%% callbacks
%%--------------------------------------------------------------------

init(Parent, Transport, RawSocket, Options) ->
    case emqx_node_readiness:check_new_connection() of
        ok ->
            do_init(Parent, Transport, RawSocket, Options);
        {error, too_many_processes} ->
            %% Checked before wait/1, so that a refused TLS connection
            %% does not start the TLS processes.
            %% The exit reason feeds the listener's shutdown counter.
            ok = emqx_node_readiness:log_process_limit_refusal(#{transport => Transport}),
            ok = Transport:fast_close(RawSocket),
            erlang:exit({shutdown, too_many_processes});
        {error, node_not_ready} ->
            %% Refuse to serve before node boot completes: authn/authz
            %% hooks (e.g. from plugins) may not be installed yet.
            %% The exit reason feeds the listener's shutdown counter.
            %% The peername lookup must not crash on the pre-wait QUIC
            %% socket shape, hence the catch-all.
            Peername =
                try Transport:peername(RawSocket) of
                    {ok, Peer} -> esockd:format(Peer);
                    _ -> unknown
                catch
                    _:_ -> unknown
                end,
            ?SLOG(info, #{
                msg => connection_refused_before_boot_complete,
                transport => Transport,
                peername => Peername
            }),
            ok = Transport:fast_close(RawSocket),
            erlang:exit({shutdown, node_not_ready})
    end.

do_init(Parent, Transport, RawSocket, Options) ->
    case Transport:wait(RawSocket) of
        {ok, Socket} ->
            ?tp(connection_started, #{
                socket => Socket,
                listener => maps:get(listener, Options),
                connmod => ?MODULE
            }),
            run_loop(Parent, init_state(Transport, Socket, Options));
        {error, Reason} ->
            ok = Transport:fast_close(RawSocket),
            exit_on_sock_error(Reason)
    end.

init_state(
    Transport,
    Socket,
    #{zone := Zone, listener := {Type, Listener}} = Opts
) ->
    {ok, Peername} = Transport:ensure_ok_or_exit(peername, [Socket]),
    {ok, Sockname} = Transport:ensure_ok_or_exit(sockname, [Socket]),
    Peercert = Transport:ensure_ok_or_exit(peercert, [Socket]),
    PeerSNI = Transport:ensure_ok_or_exit(peersni, [Socket]),
    ConnInfo = #{
        socktype => Transport:type(Socket),
        peername => Peername,
        sockname => Sockname,
        peercert => Peercert,
        peersni => PeerSNI,
        conn_mod => ?MODULE,
        sock => Socket
    },
    Channel = emqx_channel:init(ConnInfo, Opts),
    Conf = emqx_connection_conf:conn_conf({Type, Listener}, Zone),
    State0 = #state{
        transport = Transport,
        socket = Socket,
        sockstate = idle,
        channel = Channel,
        conf = Conf,
        %% for quic streams to inherit
        quic_conn_ss = maps:get(conn_shared_state, Opts, undefined),
        namespace = ?global_ns,
        extra = []
    },
    init_zone_specific_state(Conf, Zone, State0).

run_loop(
    Parent,
    State = #state{
        transport = Transport,
        socket = Socket,
        channel = Channel,
        conf = #conf{listener = Listener, zone = Zone}
    }
) ->
    emqx_connection_util:label_process(Listener, emqx_channel:info(conninfo, Channel)),
    ShutdownPolicy = emqx_config:get_zone_conf(Zone, [force_shutdown]),
    emqx_utils:tune_heap_size(ShutdownPolicy),
    case activate_socket_for_connect(State) of
        {ok, NState} ->
            ok = set_tcp_keepalive(Listener),
            IdleTimeout = emqx_channel:get_mqtt_conf(Zone, idle_timeout),
            IdleTimer = start_timer(IdleTimeout, idle_timeout),
            hibernate(Parent, NState#state{stats_timer = {idle, IdleTimer}});
        {error, Reason} ->
            case pending_transport_error() of
                {ok, ErrorMsg} ->
                    %% The data ssl had buffered did not frame within
                    %% `packet_size': ssl delivered the error and stopped the
                    %% connection, and the activation returned `closed'.
                    %% Handle the error it left in the mailbox, so that an
                    %% oversized first packet is reported and counted as such
                    %% rather than as a plain close.
                    handle_recv(ErrorMsg, Parent, State);
                none ->
                    ok = Transport:fast_close(Socket),
                    exit_on_sock_error(Reason)
            end
    end.

pending_transport_error() ->
    receive
        {Error, _Sock, _Reason} = Msg when Error == tcp_error; Error == ssl_error ->
            {ok, Msg}
    after 0 ->
        none
    end.

-spec exit_on_sock_error(any()) -> no_return().
exit_on_sock_error(Reason) when ?IS_NORMAL_SOCKET_ERROR(Reason) ->
    erlang:exit(normal);
exit_on_sock_error(timeout) ->
    erlang:exit({shutdown, ssl_upgrade_timeout});
exit_on_sock_error(Reason) ->
    erlang:exit({shutdown, emqx_connection_util:sock_error_shutdown(Reason)}).

%%--------------------------------------------------------------------
%% Recv Loop

recvloop(
    Parent,
    State = #state{
        conf = #conf{
            zone = Zone, hibernate_after = HibernateTimeout
        }
    }
) ->
    receive
        Msg ->
            handle_recv(Msg, Parent, State)
    after HibernateTimeout ->
        case emqx_olp:backoff_hibernation(Zone) of
            true ->
                recvloop(Parent, State);
            false ->
                _ = try_set_chan_stats(State),
                hibernate(Parent, cancel_stats_timer(State))
        end
    end.

handle_recv({system, From, Request}, Parent, State) ->
    sys:handle_system_msg(Request, From, Parent, ?MODULE, [], State);
handle_recv(Msg, Parent, State) ->
    case process_msg(Msg, ensure_stats_timer(State)) of
        {ok, NewState = #state{sockstate = tarpit}} ->
            hibernate(Parent, NewState);
        {ok, NewState} ->
            ?MODULE:recvloop(Parent, NewState);
        {stop, Reason, NewState} ->
            terminate(Reason, NewState)
    end.

hibernate(Parent, State = #state{channel = Channel}) ->
    NState = State#state{channel = emqx_channel:hibernate(Channel)},
    proc_lib:hibernate(?MODULE, wakeup_from_hib, [Parent, NState]).

wakeup_from_hib(Parent, State = #state{channel = Channel}) ->
    ?MODULE:recvloop(Parent, State#state{channel = emqx_channel:wakeup(Channel)}).

%%--------------------------------------------------------------------
%% Ensure/cancel stats timer

init_stats_timer(#state{conf = #conf{zone = Zone}}) ->
    case emqx_config:get_zone_conf(Zone, [stats, enable]) of
        true -> undefined;
        false -> disabled
    end.

-compile({inline, [ensure_stats_timer/1]}).
ensure_stats_timer(
    State = #state{stats_timer = undefined, conf = #conf{zone = Zone}}
) ->
    Timeout = emqx_channel:get_mqtt_conf(Zone, stats_emit_interval),
    State#state{stats_timer = start_timer(Timeout, emit_stats)};
ensure_stats_timer(State) ->
    %% Either already active, disabled, or paused.
    State.

-compile({inline, [cancel_stats_timer/1]}).
cancel_stats_timer(State = #state{stats_timer = TRef}) when is_reference(TRef) ->
    ?tp(debug, cancel_stats_timer, #{}),
    ok = emqx_utils:cancel_timer(TRef),
    State#state{stats_timer = undefined};
cancel_stats_timer(State) ->
    State.

cancel_idle_timer(#state{stats_timer = {idle, TRef}}) ->
    emqx_utils:cancel_timer(TRef);
cancel_idle_timer(_State) ->
    ok.

%%--------------------------------------------------------------------
%% Process next Msg

process_msgs([], State) ->
    {ok, State};
process_msgs([Msgs | More], State) when is_list(Msgs) ->
    case process_msgs(Msgs, State) of
        {ok, NState} ->
            process_msgs(More, NState);
        Stop ->
            Stop
    end;
process_msgs([Msg | More], State) ->
    case process_msg(Msg, State) of
        {ok, NState} ->
            process_msgs(More, NState);
        Stop ->
            Stop
    end.

process_msg(Msg, State) ->
    try handle_msg(Msg, State) of
        ok ->
            {ok, State};
        {ok, NState} ->
            {ok, NState};
        {ok, NextMsgs, NState} when is_list(NextMsgs) ->
            process_msgs(NextMsgs, NState);
        {ok, NextMsg, NState} ->
            process_msg(NextMsg, NState);
        {stop, Reason, NState} ->
            {stop, Reason, NState};
        {stop, Reason} ->
            {stop, Reason, State}
    catch
        %% See emqx_channel:notify_discarded/1.
        throw:{emqx_channel, close_discarded, Reason} ->
            process_msg({close, Reason}, State);
        exit:normal ->
            {stop, normal, State};
        exit:shutdown ->
            {stop, shutdown, State};
        exit:{shutdown, _} = Shutdown ->
            {stop, Shutdown, State};
        Exception:Context:Stack ->
            {stop,
                #{
                    exception => Exception,
                    context => Context,
                    stacktrace => Stack
                },
                State}
    end.

%%--------------------------------------------------------------------
%% Handle a Msg

handle_msg({'$gen_call', From, Req}, State) ->
    case handle_call(From, Req, State) of
        {reply, Reply, NState} ->
            gen_server:reply(From, Reply),
            {ok, NState};
        {stop, Reason, noreply, NState} ->
            %% The caller learns about the shutdown from the process exit.
            stop(Reason, NState);
        {stop, Reason, Reply, NState} ->
            gen_server:reply(From, Reply),
            stop(Reason, NState)
    end;
handle_msg(Msg, State = #state{sockstate = tarpit}) ->
    handle_tarpit_msg(Msg, State);
handle_msg({'$gen_cast', Req}, State) ->
    NewState = handle_cast(Req, State),
    {ok, NewState};
handle_msg({Inet, _Sock, Data}, State) when Inet == tcp; Inet == ssl ->
    Oct = iolist_size(Data),
    inc_metrics('bytes.received', State, Oct),
    on_bytes_in(Oct, Data, State);
handle_msg({inet_reply, _Sock, ok, send_async}, _State) ->
    %% The driver queued the data of an asynchronous send, see `send/4'.
    ok;
handle_msg({inet_reply, _Sock, {error, Reason}, send_async}, State) ->
    send_error(Reason, State);
handle_msg({inet_reply, _Sock, ok}, _State) ->
    %% The reply of `esockd_transport:async_send/3' in older esockd versions.
    ok;
handle_msg({inet_reply, _Sock, {error, Reason}}, State) ->
    send_error(Reason, State);
handle_msg({quic, Data, _Stream, #{len := Len}}, State) when is_binary(Data) ->
    ok = inc_metrics('bytes.received', State, Len),
    on_bytes_in(Len, Data, State);
handle_msg({incoming, Packet}, State) ->
    ?TRACE("MQTT", "mqtt_packet_received", #{packet => Packet}),
    handle_incoming(Packet, State);
handle_msg({outgoing, Packets}, State) ->
    case handle_outgoing(Packets, State) of
        {ok, NState} ->
            trigger_sendq_congestion(NState);
        Other ->
            Other
    end;
handle_msg({Error, _Sock, Reason}, State) when
    Error == tcp_error; Error == ssl_error
->
    handle_info({sock_error, Reason}, State);
handle_msg({Closed, _Sock}, State) when
    Closed == tcp_closed; Closed == ssl_closed
->
    handle_info({sock_closed, Closed}, close_socket(State));
handle_msg({Passive, _Sock}, State0) when
    Passive == tcp_passive; Passive == ssl_passive; Passive =:= quic_passive
->
    %% Run GC and Check OOM
    State1 = trigger_gc(State0),
    check_oom(0, 0, State1),
    {Msgs1, State2} = check_sendq_congestion(State1),
    case handle_info(activate_socket, State2) of
        {ok, State} ->
            {ok, Msgs1, State};
        {ok, Msgs2, State} ->
            {ok, append_msgs(Msgs1, Msgs2), State};
        {stop, _Reason, _State} = Stop ->
            %% The socket closed before it could be activated again.
            Stop
    end;
handle_msg(
    Deliver = #deliver{},
    #state{conf = #conf{active_n = ActiveN}} = State
) ->
    ?BROKER_INSTR_MSGLATENCY(begin
        ?BROKER_INSTR_EXTRACT_MARK(Mark, Deliver#deliver.message),
        ?BROKER_INSTR_SETMARK(t0_deliver, {Mark, ?BROKER_INSTR_TS()})
    end),
    Delivers = [Deliver | emqx_utils:drain_deliver(ActiveN)],
    with_channel(handle_deliver, [Delivers], State);
handle_msg({connack, ConnAck}, State) ->
    handle_outgoing(ConnAck, State);
handle_msg({close, Reason}, State) ->
    %% @FIXME here it could be close due to appl error.
    ?TRACE("SOCKET", "socket_force_closed", #{reason => Reason}),
    handle_info({sock_closed, Reason}, close_socket(State));
handle_msg(
    {event, connected},
    State = #state{
        channel = Channel,
        parser = Parser,
        serialize = Serialize,
        quic_conn_ss = QSS
    }
) ->
    QSS =/= undefined andalso
        emqx_quic_connection:activate_data_streams(
            maps:get(conn_pid, QSS),
            {get_parser_state(Parser), Serialize, Channel}
        ),
    ClientId = emqx_channel:info(clientid, Channel),
    ok = set_chan_stats(State),
    emqx_cm:insert_channel_info(ClientId, info(State), emqx_chan_stats:ref()),
    {ok, ensure_stats_timer(State)};
handle_msg({event, disconnected}, State = #state{channel = Channel}) ->
    ClientId = emqx_channel:info(clientid, Channel),
    emqx_cm:set_chan_info(ClientId, info(State)),
    {ok, State};
handle_msg({event, {zone_changed, NewZone}}, State0 = #state{}) ->
    State = init_zone_specific_state(NewZone, State0),
    {ok, State};
handle_msg({event, {set_namespace, Namespace}}, State0 = #state{}) ->
    State = State0#state{namespace = Namespace},
    {ok, State};
handle_msg({event, updated}, State) ->
    ok = set_session_stats(State),
    {ok, State};
handle_msg({timeout, TRef, TMsg}, State) ->
    handle_timeout(TRef, TMsg, State);
handle_msg(Shutdown = {shutdown, _Reason}, State) ->
    stop(Shutdown, State);
handle_msg(Msg, State) ->
    handle_info(Msg, State).

%% A banned client in the tarpit. Data, socket notifications and packets
%% left over from the CONNECT batch are dropped: the client gets nothing
%% before the close. A peer close is seen only when the tarpit timer fires.
handle_tarpit_msg({timeout, _TRef, {tarpit, Reason}}, State) ->
    shutdown(Reason, State);
handle_tarpit_msg(Shutdown = {shutdown, _Reason}, State) ->
    stop(Shutdown, State);
handle_tarpit_msg(_Msg, _State) ->
    ok.

%%--------------------------------------------------------------------
%% Terminate

-spec terminate(any(), state()) -> no_return().
terminate(
    Reason0,
    State = #state{
        channel = Channel
    }
) ->
    Reason = scrub_exception(Reason0),
    try
        Channel1 = emqx_channel:set_conn_state(disconnected, Channel),
        emqx_congestion:cancel_alarms(?MODULE, State),
        _ = emqx_channel:terminate(Reason, Channel1),
        close_socket_ok(State),
        ?TRACE("SOCKET", "emqx_connection_terminated", #{reason => Reason})
    catch
        E:C:S ->
            Exception = scrub_exception(#{exception => E, context => C, stacktrace => S}),
            ?tp(warning, unclean_terminate, Exception)
    end,
    ?tp(terminate_log_level(Reason), terminate, #{reason => Reason}),
    maybe_raise_exception(Reason).

%% close socket, discard new state, always return ok.
close_socket_ok(State) ->
    _ = close_socket(State),
    ok.

terminate_log_level({shutdown, emsgsize}) -> warning;
terminate_log_level(_Reason) -> info.

%% tell truth about the original exception
-spec maybe_raise_exception(any()) -> no_return().
maybe_raise_exception(#{
    exception := Exception,
    context := Context,
    stacktrace := Stacktrace
}) ->
    erlang:raise(Exception, Context, Stacktrace);
maybe_raise_exception({shutdown, normal}) ->
    ok;
maybe_raise_exception(normal) ->
    ok;
maybe_raise_exception(shutdown) ->
    ok;
%% A TLS alert after the handshake arrives here through `{sock_closed, _}'.
maybe_raise_exception({shutdown, {tls_alert, _} = Alert}) ->
    exit({shutdown, emqx_connection_util:sock_error_shutdown(Alert)});
maybe_raise_exception(Reason) ->
    exit(Reason).

%% The reason and the stacktrace arguments of an exception can hold the
%% connection state, and with it client data. Keep their shape only, so that
%% the data reaches neither the logs nor the `session.terminated` hook.
scrub_exception(#{context := Context, stacktrace := Stacktrace} = Reason) ->
    Reason#{
        context := emqx_utils_scrub:term(Context),
        stacktrace := emqx_utils_scrub:stacktrace(Stacktrace)
    };
scrub_exception(Reason) ->
    Reason.

%%--------------------------------------------------------------------
%% Sys callbacks

system_continue(Parent, _Debug, State) ->
    ?MODULE:recvloop(Parent, State).

system_terminate(Reason, _Parent, _Debug, State) ->
    terminate(Reason, State).

system_code_change(State, _Mod, _OldVsn, _Extra) ->
    {ok, State}.

system_get_state(State) -> {ok, State}.

%%--------------------------------------------------------------------
%% Handle call

handle_call(_From, info, State) ->
    {reply, info(State), State};
handle_call(_From, stats, State) ->
    {reply, stats(State), State};
handle_call(_From, Req, State = #state{channel = Channel}) ->
    case emqx_channel:handle_call(Req, Channel) of
        {reply, Reply, NChannel} ->
            {reply, Reply, State#state{channel = NChannel}};
        {shutdown, Reason, Reply, NChannel} ->
            shutdown(Reason, Reply, State#state{channel = NChannel});
        {shutdown, Reason, Reply, OutPacket, NChannel} ->
            NState = State#state{channel = NChannel},
            case handle_outgoing(OutPacket, NState) of
                {ok, NState2} ->
                    NState3 = graceful_shutdown_transport(Reason, NState2),
                    shutdown(Reason, Reply, NState3);
                {ok, {sock_error, _}, NState2} ->
                    %% Ignore send errors during shutdown to avoid crashing.
                    shutdown(Reason, Reply, NState2)
            end
    end.

%%--------------------------------------------------------------------
%% Handle timeout

handle_timeout(_TRef, idle_timeout, State) ->
    shutdown(idle_timeout, State);
handle_timeout(_TRef, emit_stats, State) ->
    {Msgs, NState} = check_sendq_congestion(State),
    ok = set_chan_stats(NState),
    emqx_congestion:maybe_alarm_conn_congestion(?MODULE, NState),
    #state{channel = NChannel} = NState,
    {ok, Msgs, NState#state{
        channel = emqx_channel:refresh_quota(NChannel), stats_timer = undefined
    }};
handle_timeout(TRef, {check_sendq, Interval}, State = #state{sockstate = TRef}) ->
    NextInterval = min(Interval * 2, ?SENDQ_CHECK_MAX),
    {Msgs, NState} = check_sendq_congestion(State#state{sockstate = congested}, NextInterval),
    {ok, Msgs, NState};
handle_timeout(_TRef, {check_sendq, _Interval}, State) ->
    %% The send queue was decongested after this timer started.
    {ok, State};
handle_timeout(TRef, check_sendq, State) ->
    %% Timer message of an earlier version of this module.
    handle_timeout(TRef, {check_sendq, ?SENDQ_CHECK_MIN}, State);
handle_timeout(
    TRef,
    keepalive,
    State = #state{
        channel = Channel
    }
) ->
    case emqx_channel:info(conn_state, Channel) of
        disconnected ->
            {ok, State};
        _ ->
            with_channel(handle_timeout, [TRef, keepalive], State)
    end;
handle_timeout(TRef, Msg, State) ->
    with_channel(handle_timeout, [TRef, Msg], State).

try_set_chan_stats(State = #state{channel = Channel}) ->
    case emqx_channel:info(clientid, Channel) of
        %% ClientID is not yet known, nothing to report.
        undefined -> ok;
        _ClientId -> set_chan_stats(State)
    end.

%% Write the socket and session stats to the stats array of the connection,
%% where the readers of the channel info table find them. The packet and
%% message counters are kept in the array as they happen, and the readers
%% take the process stats from the process.
set_chan_stats(State = #state{channel = Channel}) ->
    Stats = [sockstats(?SOCK_STATS, State), emqx_channel:session_stats(Channel)],
    emqx_chan_stats:report(emqx_channel:info(clientid, Channel), Stats).

%% Write the session stats after the session changed, so that a reader sees
%% the change before the next stats timer.
set_session_stats(#state{channel = Channel}) ->
    ClientId = emqx_channel:info(clientid, Channel),
    emqx_chan_stats:report(ClientId, emqx_channel:session_stats(Channel)).

%%--------------------------------------------------------------------
%% Parse incoming data
-compile({inline, [on_bytes_in/3]}).
on_bytes_in(Oct, Data, State = #state{thresholds = T0, channel = Channel}) ->
    ?LOG(
        debug,
        emqx_packet_data_logger:add_packet_data(
            #{msg => "raw_bin_received", size => Oct}, bin, Data, Channel, hex
        )
    ),
    {N, Packets, NState} = parse_incoming(Data, State),
    Thresholds = T0#thresholds{
        gc_bytes = dec_threshold(T0#thresholds.gc_bytes, Oct),
        gc_packets = dec_threshold(T0#thresholds.gc_packets, N)
    },
    FState = NState#state{thresholds = Thresholds},
    {ok, next_incoming_msgs(Packets), FState}.

%% @doc: return a reversed Msg list
-compile({inline, [next_incoming_msgs/1]}).
next_incoming_msgs([Packet]) ->
    {incoming, Packet};
next_incoming_msgs(Packets) ->
    Fun = fun(Packet, Acc) -> [{incoming, Packet} | Acc] end,
    lists:foldl(Fun, [], Packets).

parse_incoming(Data, State = #state{parser = Parser, channel = Channel}) ->
    try
        run_parser(Data, Parser, State)
    catch
        throw:{?FRAME_PARSE_ERROR, Reason} ->
            NReason = maybe_enrich_first_packet_error(Data, Reason, State),
            ?TRACE(
                "MQTT",
                "frame_parse_error",
                emqx_packet_data_logger:add_packet_data(
                    #{
                        reason => NReason,
                        at_state => describe_parser_state(Parser)
                    },
                    input_bytes,
                    Data,
                    Channel,
                    raw
                )
            ),
            NState = update_state_on_parse_error(NReason, State),
            {0, [{frame_error, NReason}], NState};
        error:Reason:Stacktrace ->
            NReason = maybe_enrich_first_packet_error(Data, Reason, State),
            ?LOG(
                error,
                emqx_packet_data_logger:add_packet_data(
                    #{
                        msg => "frame_parse_failed",
                        at_state => describe_parser_state(Parser),
                        reason => NReason,
                        stacktrace => Stacktrace
                    },
                    input_bytes,
                    Data,
                    Channel,
                    raw
                )
            ),
            {0, [{frame_error, NReason}], State}
    end.

maybe_enrich_first_packet_error(Data, Reason, #state{channel = Channel}) when
    byte_size(Data) > 0
->
    case emqx_channel:info(conn_state, Channel) of
        idle ->
            Hints = emqx_frame:guess_first_packet_protocol(Data),
            enrich_reason(Reason, Hints);
        _ ->
            Reason
    end;
maybe_enrich_first_packet_error(_Data, Reason, _State) ->
    Reason.

enrich_reason(Reason, Hints) when is_map(Reason) ->
    maps:merge(Hints, Reason);
enrich_reason(Reason, Hints) ->
    Hints#{reason => Reason}.

init_parser(Transport, Socket, ParseState) ->
    {ok, SocketOpts} = Transport:getopts(Socket, [packet]),
    case lists:keyfind(packet, 1, SocketOpts) of
        {packet, mqtt} ->
            %% Enable whole-frame packet parser.
            {frame, ParseState};
        _Otherwise ->
            %% Go with regular streaming parser.
            ParseState
    end.

%% A CONNECT that failed to parse still names its protocol version, which the
%% serializer needs for the reply.
update_state_on_parse_error(#{proto_ver := ProtoVer}, State) ->
    State#state{serialize = emqx_frame:serialize_opts(ProtoVer, ?MAX_PACKET_SIZE)};
update_state_on_parse_error(_, State) ->
    State.

run_parser(Data, {frame, Options}, State) ->
    run_frame_parser(Data, Options, State);
run_parser(Data, ParseState, State) ->
    run_stream_parser(Data, [], 0, ParseState, State).

-compile({inline, [run_stream_parser/5]}).
run_stream_parser(<<>>, Acc, N, NParseState, State) ->
    {N, Acc, State#state{parser = NParseState}};
run_stream_parser(Data, Acc, N, ParseState, State) ->
    case emqx_frame:parse(Data, ParseState) of
        {?PACKET(?DISCONNECT) = Packet, _Rest, NParseState} ->
            %% A client must not send more packets after DISCONNECT.
            %% Do not parse the rest of the data.
            {N + 1, [Packet | Acc], State#state{parser = NParseState}};
        {Packet, Rest, NParseState} ->
            run_stream_parser(Rest, [Packet | Acc], N + 1, NParseState, State);
        {_More, NParseState} ->
            {N, Acc, State#state{parser = NParseState}}
    end.

-compile({inline, [run_frame_parser/3]}).
run_frame_parser(Data, Options, State) ->
    case emqx_frame:parse_complete(Data, Options) of
        Packet when is_tuple(Packet) ->
            {1, [Packet], State};
        [Packet, NOptions] ->
            NState = State#state{parser = {frame, NOptions}},
            {1, [Packet], NState}
    end.

describe_parser_state(ParseState) ->
    emqx_frame:describe_state(ParseState).

%% Swap in the zone's shared parse state and serializer options where they are
%% equal to the connection's own.
share_frame_opts(ProtoVer, {frame, Options0}, Serialize0, State) ->
    {Options, Serialize} = share_frame_opts(ProtoVer, Options0, Serialize0, State),
    {{frame, Options}, Serialize};
share_frame_opts(ProtoVer, ParseState, Serialize, #state{
    conf = #conf{zone = Zone}
}) ->
    emqx_connection_conf:post_connect_codec(Zone, ProtoVer, ParseState, Serialize).

get_parser_state({frame, Options}) ->
    Options;
get_parser_state(ParseState) ->
    ParseState.

%%--------------------------------------------------------------------
%% Handle incoming packet

handle_incoming(Packet = ?PACKET(Type), #state{quic_conn_ss = QSS} = State) ->
    QSS =/= undefined andalso
        emqx_quic_connection:step_cnt(
            maps:get(cnts_ref, QSS),
            control_packet,
            1
        ),
    inc_incoming_stats(Packet, State),
    case Type of
        ?CONNECT ->
            %% CONNECT packet is fully received, time to cancel idle timer.
            ok = cancel_idle_timer(State),
            ok = raise_packet_size_limit(State),
            #mqtt_packet{variable = ConnPkt} = Packet,
            {Parser, Serialize} = share_frame_opts(
                ConnPkt#mqtt_packet_connect.proto_ver,
                State#state.parser,
                emqx_frame:serialize_opts(ConnPkt),
                State
            ),
            NState = State#state{
                parser = Parser,
                serialize = Serialize,
                stats_timer = init_stats_timer(State)
            },
            with_channel(handle_in, [Packet], NState);
        _ ->
            with_channel(handle_in, [Packet], State)
    end;
handle_incoming(FrameError, State) ->
    with_channel(handle_in, [FrameError], State).

%%--------------------------------------------------------------------
%% With Channel

with_channel(Fun, Args, State = #state{channel = Channel}) ->
    case erlang:apply(emqx_channel, Fun, Args ++ [Channel]) of
        ok ->
            {ok, State};
        {ok, NChannel} ->
            {ok, State#state{channel = NChannel}};
        {ok, Replies, NChannel} ->
            {ok, Replies, State#state{channel = NChannel}};
        {continue, Replies, NChannel} ->
            %% NOTE: Will later go back to `emqx_channel:handle_info/2`.
            {ok, [Replies, continue], State#state{channel = NChannel}};
        {shutdown, Reason, NChannel} ->
            shutdown(Reason, State#state{channel = NChannel});
        {shutdown, Reason, Packet, NChannel} ->
            NState = State#state{channel = NChannel},
            try handle_outgoing(Packet, NState) of
                {ok, NState2} ->
                    shutdown(Reason, NState2);
                {ok, {sock_error, _}, NState2} ->
                    %% Ignore send errors during shutdown to avoid crashing.
                    shutdown(Reason, NState2)
            catch
                %% See emqx_channel:notify_discarded/1.
                throw:{emqx_channel, close_discarded, _} ->
                    shutdown(Reason, NState)
            end;
        {tarpit, Reason, Delay, NChannel} ->
            enter_tarpit(Reason, Delay, State#state{channel = NChannel})
    end.

%% Stop reading, keep only the tarpit timer, and send nothing. The process
%% hibernates in `handle_recv/3'.
enter_tarpit(Reason, Delay, State = #state{transport = Transport, socket = Socket}) ->
    case Transport:setopts(Socket, [{active, false}]) of
        ok ->
            _ = start_timer(Delay, {tarpit, Reason}),
            NState = cancel_stats_timer(State),
            {ok, NState#state{sockstate = tarpit, stats_timer = disabled}};
        {error, _} ->
            shutdown(Reason, State)
    end.

%%--------------------------------------------------------------------
%% Handle outgoing packets

handle_outgoing(_Packets, State = #state{sockstate = closed}) ->
    {ok, State};
handle_outgoing(Packets, State = #state{channel = _Channel}) ->
    Res = do_handle_outgoing(Packets, State),
    _ = ?EXT_TRACE_OUTGOING_STOP(
        emqx_external_trace:basic_attrs(_Channel),
        Packets
    ),
    Res.

do_handle_outgoing(Packets, State) when is_list(Packets) ->
    %% TODO: research the best value for `MaxBufSize'. Current value of
    %% 1MB is more or less arbitrary.
    MaxBufSize = 16#100_000,
    do_handle_outgoing_loop(MaxBufSize, Packets, State, 0, 0, []);
do_handle_outgoing(Packet, State) ->
    IOList = serialize_and_inc_stats(State, Packet),
    send(1, iolist_size(IOList), IOList, State).

-spec do_handle_outgoing_loop(
    pos_integer(), [emqx_types:packet()], state(), non_neg_integer(), non_neg_integer(), iolist()
) -> {ok, state()} | {ok, {sock_error, _}, state()}.
do_handle_outgoing_loop(_, [], State, N, BufOctets, Buf) ->
    send(N, BufOctets, lists:reverse(Buf), State);
do_handle_outgoing_loop(MaxBufFize, [Packet | Rest], State, N, BufOctets, Buf0) when
    BufOctets =< MaxBufFize
->
    NewData = serialize_and_inc_stats(State, Packet),
    Buf = [NewData | Buf0],
    do_handle_outgoing_loop(
        MaxBufFize,
        Rest,
        State,
        N + 1,
        BufOctets + iolist_size(NewData),
        Buf
    );
do_handle_outgoing_loop(MaxBufSize, Rest, State0, N, BufOctets, Buf) ->
    case send(N, BufOctets, lists:reverse(Buf), State0) of
        {ok, State} ->
            do_handle_outgoing_loop(MaxBufSize, Rest, State, 0, 0, []);
        Err ->
            Err
    end.

serialize_and_inc_stats(#state{serialize = Serialize} = State, Packet) ->
    try emqx_frame:serialize_pkt(Packet, Serialize) of
        <<>> ->
            ?LOG(warning, #{
                msg => "packet_is_discarded",
                reason => "frame_is_too_large",
                packet => emqx_packet:format(Packet, hidden)
            }),
            emqx_metrics:inc_global('delivery.dropped.too_large'),
            emqx_metrics:inc_global('delivery.dropped'),
            inc_dropped_stats(),
            ok = emqx_channel:notify_discarded(Packet),
            <<>>;
        Data ->
            ?TRACE("MQTT", "mqtt_packet_sent", #{packet => Packet}),
            emqx_metrics:inc_sent(Packet, State#state.namespace),
            inc_outgoing_stats(Packet),
            Data
    catch
        %% Maybe Never happen.
        throw:{?FRAME_SERIALIZE_ERROR, Reason} ->
            ?LOG(info, #{
                reason => Reason,
                input_packet => Packet
            }),
            erlang:error({?FRAME_SERIALIZE_ERROR, Reason});
        error:Reason:Stacktrace ->
            ?LOG(error, #{
                input_packet => Packet,
                exception => Reason,
                stacktrace => Stacktrace
            }),
            erlang:error(?FRAME_SERIALIZE_ERROR)
    end.

%%--------------------------------------------------------------------
%% Send data

-spec send(non_neg_integer(), non_neg_integer(), iodata(), state()) ->
    {ok, state()} | {ok, {sock_error, _}, state()}.
send(
    Num,
    Oct,
    IoData,
    #state{transport = Transport, socket = Socket} = State
) ->
    inc_metrics('bytes.sent', State, Oct),
    case do_send(Transport, Socket, IoData) of
        ok ->
            %% NOTE: for Transport=emqx_quic_stream and for an asynchronous
            %% send, the data is only queued at this point. sent/1 should
            %% technically be called when the send completes, but it is
            %% handled early for simplicity.
            Ok = sent(Num, Oct, State),
            ?BROKER_INSTR_MSGLATENCY(
                ?BROKER_INSTR_WMARK(
                    t0_deliver,
                    {?BROKER_INSTR_MARK(T0, TDisp), TDeliver},
                    begin
                        TSent = ?BROKER_INSTR_TS(),
                        ?BROKER_INSTR_OBSERVE_INTVL(connection, deliver_delay_us, TDisp, TDeliver),
                        ?BROKER_INSTR_OBSERVE_INTVL(connection, deliver_total_lat_us, TDisp, TSent),
                        ?BROKER_INSTR_OBSERVE_INTVL(connection, brokerage_delay_us, T0, TDeliver),
                        ?BROKER_INSTR_OBSERVE_INTVL(connection, brokerage_latency_us, T0, TSent)
                    end
                )
            ),
            Ok;
        {error, Reason} ->
            send_error(Reason, State)
    end.

%% A TCP port (inet backend) is sent to with `async_send/3', which calls
%% `prim_inet:send_async/3'. It returns when the driver has the data. The
%% driver replies later with `{inet_reply, Socket, Status, send_async}',
%% which `handle_msg/2' handles. `{error, busy}' means the driver queue is
%% above its high watermark: send that packet synchronously, so that the
%% caller waits for the queue to drain.
do_send(Transport, Socket, IoData) when is_port(Socket) ->
    case Transport:async_send(Socket, IoData, [nosuspend]) of
        {error, busy} ->
            Transport:send(Socket, IoData);
        Result ->
            Result
    end;
do_send(Transport, Socket, IoData) ->
    Transport:send(Socket, IoData).

send_error(timeout, State) ->
    %% Defer error handling
    %% so it's handled the same as tcp_closed or ssl_closed
    {ok, {sock_error, send_timeout}, State};
send_error(Reason, State) when Reason =:= closed; Reason =:= einval; Reason =:= enotconn ->
    {ok, close_socket(State)};
send_error(Reason, State) ->
    {ok, {sock_error, Reason}, State}.

%% Some bytes sent
-spec sent(non_neg_integer(), non_neg_integer(), state()) ->
    {ok, state()}.
sent(Num, Oct, State = #state{thresholds = T0}) ->
    %% Run GC and check OOM after certain amount of messages or bytes sent.
    Thresholds = T0#thresholds{
        gc_bytes = dec_threshold(T0#thresholds.gc_bytes, Oct),
        gc_packets = dec_threshold(T0#thresholds.gc_packets, Num),
        oom_packets = dec_threshold(T0#thresholds.oom_packets, Num),
        senq_bytes = dec_threshold(T0#thresholds.senq_bytes, Oct)
    },
    NState = State#state{thresholds = Thresholds},
    {ok, trigger_oom(trigger_gc(NState))}.

%%--------------------------------------------------------------------
%% Thresholds

trigger_sendq_congestion(
    #state{
        thresholds = #thresholds{senq_bytes = Bytes} = Thresholds,
        conf = Conf
    } = State
) ->
    case Bytes of
        undefined ->
            {ok, State};
        N when N > 0 ->
            {ok, State};
        _ ->
            {Msgs, NState} = probe_sendq_congestion(State),
            {ok, Msgs, NState#state{
                thresholds = reset_sendq_threshold(Conf, Thresholds)
            }}
    end.

trigger_gc(
    #state{
        thresholds = #thresholds{gc_bytes = Bytes, gc_packets = Packets} = Thresholds,
        conf = Conf
    } = State
) ->
    case Bytes of
        undefined ->
            State;
        N when N > 0 andalso Packets > 0 ->
            State;
        _ ->
            run_gc(State),
            State#state{
                thresholds = reset_gc_threshold(Conf, Thresholds)
            }
    end.

trigger_oom(
    #state{
        thresholds = #thresholds{oom_packets = Packets} = Thresholds,
        conf = Conf
    } = State
) ->
    case Packets of
        undefined ->
            State;
        N when N > 0 ->
            State;
        _ ->
            check_oom(0, 0, State),
            State#state{
                thresholds = reset_oom_threshold(Conf, Thresholds)
            }
    end.

reset_thresholds(Conf, Thresholds) ->
    reset_sendq_threshold(Conf, reset_oom_threshold(Conf, reset_gc_threshold(Conf, Thresholds))).

reset_gc_threshold(#conf{force_gc = {Count, Bytes}}, Thresholds) ->
    Thresholds#thresholds{gc_packets = Count, gc_bytes = Bytes};
reset_gc_threshold(#conf{force_gc = false}, Thresholds) ->
    Thresholds.

reset_oom_threshold(#conf{active_n = ActiveN}, Thresholds) ->
    Thresholds#thresholds{oom_packets = ActiveN}.

reset_sendq_threshold(#conf{sendq_watermark = HWM}, Thresholds) when HWM > 0 ->
    Thresholds#thresholds{senq_bytes = HWM div 4};
reset_sendq_threshold(#conf{sendq_watermark = 0}, Thresholds) ->
    Thresholds.

dec_threshold(undefined, _) ->
    undefined;
dec_threshold(T, N) ->
    T - N.

run_gc(#state{conf = #conf{zone = Zone}}) ->
    case emqx_olp:backoff_gc(Zone) of
        false -> erlang:garbage_collect();
        true -> ok
    end.

probe_sendq_congestion(State = #state{sockstate = SockSt}) when ?IS_CONGESTED(SockSt) ->
    check_sendq_congestion(State);
probe_sendq_congestion(State = #state{conf = #conf{sendq_watermark = 0}}) ->
    {[], State};
probe_sendq_congestion(
    State = #state{
        sockstate = running,
        conf = #conf{sendq_watermark = Watermark}
    }
) ->
    SQSize = get_sendq_size(State),
    case SQSize > Watermark div 2 of
        true ->
            NState = ensure_sendq_timer(State#state{sockstate = congested}, ?SENDQ_CHECK_MIN),
            signal_channel_congestion(congested, SQSize, NState);
        false ->
            {[], State}
    end;
probe_sendq_congestion(State) ->
    {[], State}.

check_sendq_congestion(State) ->
    check_sendq_congestion(State, ?SENDQ_CHECK_MIN).

check_sendq_congestion(
    State = #state{
        sockstate = SockSt,
        conf = #conf{sendq_watermark = Watermark}
    },
    NextInterval
) when ?IS_CONGESTED(SockSt) ->
    SQSize = get_sendq_size(State),
    case SQSize < Watermark div 4 of
        true ->
            NState = State#state{sockstate = running},
            signal_channel_congestion(decongested, SQSize, NState);
        false ->
            {[], ensure_sendq_timer(State, NextInterval)}
    end;
check_sendq_congestion(State, _NextInterval) ->
    {[], State}.

%% Replace `congested` with the reference of a new send queue check timer.
ensure_sendq_timer(State = #state{sockstate = congested}, Interval) ->
    State#state{sockstate = start_timer(Interval, {check_sendq, Interval})};
ensure_sendq_timer(State, _Interval) ->
    State.

get_sendq_size(State) ->
    case sockstats([send_pend], State) of
        [{send_pend, SendPend}] -> SendPend;
        _ -> 0
    end.

signal_channel_congestion(Status, SQSize, State = #state{channel = Channel}) ->
    Signal = {connection, Status, #{sendq_size => SQSize}},
    case emqx_channel:handle_signal(Signal, Channel) of
        {ok, NChannel} ->
            {[], State#state{channel = NChannel}};
        {ok, Replies, NChannel} ->
            {Replies, State#state{channel = NChannel}}
    end.

check_oom(Pubs, Bytes, #state{conf = #conf{force_shutdown = ShutdownPolicy}}) ->
    case emqx_connection_util:check_oom(ShutdownPolicy) of
        {shutdown, Reason} ->
            %% triggers terminate/2 callback immediately
            ?tp(warning, check_oom_shutdown, #{
                policy => ShutdownPolicy,
                %% FIXME
                incoming_pubs => Pubs,
                incoming_bytes => Bytes,
                shutdown => Reason
            }),
            erlang:exit({shutdown, Reason});
        Result ->
            ?tp(debug, check_oom_ok, #{
                policy => ShutdownPolicy,
                %% FIXME
                incoming_pubs => Pubs,
                incoming_bytes => Bytes,
                result => Result
            })
    end.

%%--------------------------------------------------------------------
%% Handle Info

handle_info(activate_socket, State) ->
    case activate_socket(State) of
        {ok, NState} ->
            {ok, NState};
        {error, Reason} ->
            handle_info({sock_error, Reason}, State)
    end;
handle_info({sock_error, Reason}, State) ->
    case transport_too_large_error(Reason, State) of
        {true, FrameError} ->
            %% The transport has already closed the socket with the error:
            %% gen_tcp closes the port after `tcp_error', ssl stops the
            %% connection after `invalid_packet'. There is nothing to close,
            %% and `ssl:close/1' on a stopping connection would block for
            %% esockd's close timeout.
            handle_incoming(FrameError, State#state{sockstate = closed});
        false ->
            handle_sock_error(Reason, State)
    end;
%% handle QUIC control stream events
handle_info({quic, Event, Handle, Prop}, State) when is_atom(Event) ->
    case emqx_quic_stream:Event(Handle, Prop, State) of
        {{continue, Msgs}, NewState} ->
            {ok, Msgs, NewState};
        Other ->
            Other
    end;
handle_info(Info, State) ->
    with_channel(handle_info, [Info], State).

handle_sock_error(Reason, State) ->
    %% Do not log warning for econnreset
    maybe_log_first_packet_non_mqtt(Reason, State),
    case ?IS_NORMAL_SOCKET_ERROR(Reason) orelse Reason =:= econnreset of
        true ->
            ok;
        false ->
            ?SLOG(warning, #{msg => "socket_error", reason => Reason})
    end,
    handle_info({sock_closed, Reason}, close_socket(State)).

%% The first activation of a whole-frame transport.
%%
%% The listener accepts with `packet_size' set from the CONNECT limit
%% (`emqx_listeners:choose_packet_opts/1', `emqx_frame:transport_packet_size/1'), which bounds what the transport
%% buffers for a client that has not connected yet. It is set again here
%% because `ssl' does not carry `packet_size' over from the TCP socket when it
%% upgrades the connection (`ssl:emulated_options/4' merges the socket's
%% options into the defaults with `lists:ukeymerge/3' on lists that are not
%% key-sorted; `packet' survives, `packet_size' comes out as 0).
%%
%% While the CONNECT limit is below `max_packet_size', ask for one packet
%% only. The transport then delivers CONNECT and goes passive with whatever
%% follows still unparsed, so a packet the client pipelined behind CONNECT
%% (allowed before CONNACK) is framed against `max_packet_size' once
%% `raise_packet_size_limit/1' has run on the CONNECT, rather than refused
%% against the CONNECT limit. The regular `{active, N}' takes over on the
%% passive notification.
activate_socket_for_connect(
    #state{
        parser = {frame, _},
        transport = Transport,
        socket = Socket,
        conf = #conf{zone = Zone}
    } = State
) ->
    {Limit, MaxSize} = connect_packet_size_limits(Zone),
    Active =
        case Limit < MaxSize of
            true -> 1;
            false -> active_n(State)
        end,
    PacketSize = emqx_frame:transport_packet_size(Limit),
    case Transport:setopts(Socket, [{packet_size, PacketSize}, {active, Active}]) of
        ok -> {ok, State#state{sockstate = running}};
        Error -> Error
    end;
activate_socket_for_connect(State) ->
    activate_socket(State).

%% CONNECT has been received: raise `packet_size' to match `max_packet_size'
%% so the packets that follow are not held to the CONNECT limit.
raise_packet_size_limit(#state{
    parser = {frame, _},
    transport = Transport,
    socket = Socket,
    conf = #conf{zone = Zone}
}) ->
    case connect_packet_size_limits(Zone) of
        {Limit, MaxSize} when Limit < MaxSize ->
            _ = Transport:setopts(Socket, [
                {packet_size, emqx_frame:transport_packet_size(MaxSize)}
            ]),
            ok;
        _ ->
            ok
    end;
raise_packet_size_limit(_State) ->
    ok.

%% `{ConnectLimit, MaxSize}', with the CONNECT limit never above `MaxSize'.
connect_packet_size_limits(Zone) ->
    MaxSize = emqx_config:get_zone_conf(Zone, [mqtt, max_packet_size]),
    Limit = min(MaxSize, emqx_config:get_zone_conf(Zone, [mqtt, max_connect_packet_size])),
    {Limit, MaxSize}.

active_n(#state{conf = #conf{active_n = ActiveN}}) ->
    ActiveN.

-doc """
Recognise a frame the transport refused for being over `packet_size'.

The whole-frame transports reject an oversized packet before the parser sees a
byte of it. `gen_tcp' reports `emsgsize'; `ssl' reports `{invalid_packet,
Data}', carrying the client's bytes. Report both the way the stream parser
reports the same packet, so the shutdown counter and the reply to the client do
not depend on the transport, and the client's bytes stay out of the log and the
exit reason.

Before CONNECT, `packet_size' follows `max_connect_packet_size', and the error is
`connect_packet_too_large'. Only the error tag is kept: whether the refused
frame really was a CONNECT is not knowable here, and neither is it in the
stream parser's case. After CONNECT, `packet_size' follows `max_packet_size',
and the error is `frame_too_large'.

After DISCONNECT the error is left to the socket error path, which closes the
connection.
""".
transport_too_large_error(Reason, #state{
    parser = {frame, _}, channel = Channel, conf = #conf{zone = Zone}
}) ->
    case transport_frame_too_large(Reason) andalso emqx_channel:info(conn_state, Channel) of
        false ->
            false;
        disconnected ->
            false;
        idle ->
            Limit = emqx_config:get_zone_conf(Zone, [mqtt, max_connect_packet_size]),
            {true, transport_frame_error(connect_packet_too_large, Limit, Reason)};
        _Connected ->
            Limit = emqx_config:get_zone_conf(Zone, [mqtt, max_packet_size]),
            {true, transport_frame_error(frame_too_large, Limit, Reason)}
    end;
transport_too_large_error(_Reason, _State) ->
    false.

transport_frame_error(Cause, Limit, Reason) ->
    {frame_error, #{
        cause => Cause,
        limit => Limit,
        transport_error => transport_error_tag(Reason)
    }}.

transport_frame_too_large(emsgsize) -> true;
transport_frame_too_large({invalid_packet, _Data}) -> true;
transport_frame_too_large(_) -> false.

transport_error_tag({invalid_packet, _Data}) -> invalid_packet;
transport_error_tag(Reason) -> Reason.

maybe_log_first_packet_non_mqtt(emsgsize, #state{channel = Channel}) ->
    case emqx_channel:info(conn_state, Channel) of
        idle ->
            ?SLOG(info, #{
                msg => "first_packet_probably_not_mqtt",
                reason => emsgsize
            });
        _ ->
            ok
    end;
maybe_log_first_packet_non_mqtt(_Reason, _State) ->
    ok.

%%--------------------------------------------------------------------
%% Handle Info

handle_cast(
    {async_set_socket_options, Opts},
    State = #state{
        transport = Transport,
        socket = Socket
    }
) ->
    case Transport:setopts(Socket, Opts) of
        ok ->
            ?tp(debug, "custom_socket_options_successfully", #{opts => Opts});
        {error, einval} ->
            %% socket is already closed, ignore this error
            ?tp(debug, "socket already closed", #{reason => socket_already_closed}),
            ok;
        Err ->
            %% other errors
            ?tp(error, "failed_to_set_custom_socket_option", #{reason => Err})
    end,
    State;
handle_cast({keepalive, _Interval} = Req, State = #state{channel = Channel}) ->
    NChannel = emqx_channel:handle_cast(Req, Channel),
    State#state{channel = NChannel};
handle_cast(Req, State) ->
    ?tp(error, "received_unknown_cast", #{cast => Req}),
    State.

%%--------------------------------------------------------------------
%% Activate Socket
%% TODO: maybe we could keep socket passive for receiving socket closed event.
-compile({inline, [activate_socket/1]}).
activate_socket(
    #state{
        transport = Transport,
        sockstate = SockState,
        socket = Socket,
        conf = #conf{active_n = ActiveN}
    } = State
) when
    SockState =/= closed
->
    case Transport:setopts(Socket, [{active, ActiveN}]) of
        ok -> {ok, State#state{sockstate = activate_sockstate(SockState)}};
        Error -> Error
    end;
activate_socket(State) ->
    {ok, State}.

activate_sockstate(SockSt) when ?IS_CONGESTED(SockSt) ->
    SockSt;
activate_sockstate(_SockState) ->
    running.

%%--------------------------------------------------------------------
%% Close Socket

close_socket(State = #state{sockstate = closed}) ->
    State;
close_socket(State = #state{transport = emqx_quic_stream, sockstate = read_aborted}) ->
    wait_for_quic_stream_close(State);
close_socket(State = #state{transport = Transport, socket = Socket}) ->
    ok = Transport:fast_close(Socket),
    State#state{sockstate = closed}.

%%--------------------------------------------------------------------
%% Inc incoming/outgoing stats

-compile({inline, [inc_incoming_stats/2]}).
inc_incoming_stats(Packet = ?PACKET(Type), State) ->
    inc_counter(recv_pkt, 1),
    case Type of
        ?PUBLISH ->
            inc_counter(recv_msg, 1),
            inc_qos_stats(recv_msg, Packet);
        _ ->
            ok
    end,
    emqx_metrics:inc_recv(Packet, State#state.namespace).

-compile({inline, [inc_dropped_stats/0]}).
inc_dropped_stats() ->
    inc_counter('send_msg.dropped', 1),
    inc_counter('send_msg.dropped.too_large', 1).

-compile({inline, [inc_outgoing_stats/1]}).
inc_outgoing_stats(Packet = ?PACKET(Type)) ->
    inc_counter(send_pkt, 1),
    case Type of
        ?PUBLISH ->
            inc_counter(send_msg, 1),
            inc_qos_stats(send_msg, Packet);
        _ ->
            ok
    end.

-compile({inline, [inc_qos_stats/2]}).
inc_qos_stats(Type, Packet) ->
    case emqx_packet:qos(Packet) of
        ?QOS_0 when Type =:= send_msg -> inc_counter('send_msg.qos0', 1);
        ?QOS_1 when Type =:= send_msg -> inc_counter('send_msg.qos1', 1);
        ?QOS_2 when Type =:= send_msg -> inc_counter('send_msg.qos2', 1);
        ?QOS_0 when Type =:= recv_msg -> inc_counter('recv_msg.qos0', 1);
        ?QOS_1 when Type =:= recv_msg -> inc_counter('recv_msg.qos1', 1);
        ?QOS_2 when Type =:= recv_msg -> inc_counter('recv_msg.qos2', 1);
        %% for bad qos
        _ -> ok
    end.

inc_metrics(Name, State, Val) ->
    case State#state.namespace of
        ?global_ns ->
            emqx_metrics:inc(?global_ns, Name, Val);
        Namespace ->
            emqx_metrics:inc(?global_ns, Name, Val),
            _ = emqx_metrics:inc_safe(Namespace, Name, Val),
            ok
    end.

%%--------------------------------------------------------------------
%% Helper functions

-compile({inline, append_msgs/2}).
append_msgs([], Msgs) ->
    Msgs;
append_msgs(Msgs, []) ->
    Msgs;
append_msgs(Msgs1, Msgs2) ->
    [Msgs1, Msgs2].

-compile({inline, [shutdown/2, shutdown/3]}).
shutdown(Reason, State) ->
    stop({shutdown, Reason}, State).

shutdown(Reason, Reply, State) ->
    stop({shutdown, Reason}, Reply, State).

-compile({inline, [stop/2, stop/3]}).
stop(Reason, State) ->
    {stop, Reason, State}.

stop(Reason, Reply, State) ->
    {stop, Reason, Reply, State}.

inc_counter(Key, Inc) ->
    emqx_chan_stats:inc(Key, Inc).

set_tcp_keepalive({quic, _Listener}) ->
    ok;
set_tcp_keepalive({Type, Id}) ->
    Conf = emqx_config:get_listener_conf(Type, Id, [tcp_options, keepalive], "none"),
    case Conf of
        "none" ->
            ok;
        Value ->
            %% the value is already validated by schema, so we do not validate it again.
            {Idle, Interval, Probes} = emqx_schema:parse_tcp_keepalive(Value),
            async_set_keepalive(Idle, Interval, Probes)
    end.

-spec graceful_shutdown_transport(atom(), state()) -> state().
graceful_shutdown_transport(
    Reason,
    S = #state{
        transport = emqx_quic_stream,
        socket = Socket
    }
) when Reason =:= takenover; Reason =:= kicked; Reason =:= discarded ->
    _ = emqx_quic_stream:abort_read(Socket, Reason),
    S#state{sockstate = read_aborted};
graceful_shutdown_transport(_Reason, S = #state{transport = Transport, socket = Socket}) ->
    _ = Transport:shutdown(Socket, read_write),
    S#state{sockstate = closed}.

%% @doc wait for stream close or stream read shutdown complete
%%      this also ensures write shutdown are completed.
%%      see emqx_quic_stream:abort_read/2
%% @end
-spec wait_for_quic_stream_close(state()) -> state().
wait_for_quic_stream_close(
    State = #state{
        transport = emqx_quic_stream,
        socket = {quic, _Conn, Stream, _},
        sockstate = read_aborted
    }
) ->
    ok = emqx_quic_stream:wait_for_close(Stream),
    State#state{sockstate = closed}.

start_timer(Time, Msg) ->
    emqx_utils:start_timer(Time, Msg).

%% A zone change on a live connection.
init_zone_specific_state(Zone, #state{conf = Conf0} = State0) ->
    init_zone_specific_state(
        emqx_connection_conf:conn_conf(Conf0#conf.listener, Zone), Zone, State0
    ).

init_zone_specific_state(NConf, Zone, State0) ->
    {Parser, Serialize} =
        case State0#state.parser of
            undefined ->
                init_parser_and_serializer(Zone, State0);
            Parser1 ->
                %% N.B.: when the listener's `parse_unit = frame`, `max_packet_size` from the new
                %% zone will **not** take effect after the override.
                FrameOpts = emqx_connection_conf:frame_opts(Zone),
                {ok, Parser2, Serialize2} = emqx_frame:update_opts(Parser1, FrameOpts),
                {Parser2, Serialize2}
        end,
    State0#state{
        parser = Parser,
        serialize = Serialize,
        thresholds = reset_thresholds(NConf, #thresholds{}),
        conf = NConf
    }.

init_parser_and_serializer(Zone, State0) ->
    #state{
        transport = Transport,
        socket = Socket
    } = State0,
    #{initial_parse_state := ParseState, serialize_opts := Serialize} = emqx_connection_conf:pre_connect_codec(
        Zone
    ),
    {init_parser(Transport, Socket, ParseState), Serialize}.

%%--------------------------------------------------------------------
%% For CT tests
%%--------------------------------------------------------------------

set_field(Name, Value, State) ->
    Pos = emqx_utils:index_of(Name, record_info(fields, state)),
    setelement(Pos + 1, State, Value).

get_state(Pid) ->
    State = sys:get_state(Pid),
    maps:from_list(
        lists:zip(
            record_info(fields, state),
            tl(tuple_to_list(State))
        )
    ).
