%%--------------------------------------------------------------------
%% Copyright (c) 2018-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% This module interacts with the transport layer of MQTT
%% Transport: esockd_socket.
%%
%% NOTE
%% When changing this module, please make an effort to port changes to
%% `emqx_connection` module if they make sense there, and vice versa.
-module(emqx_socket_connection).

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
%% Forced GC is this module's job.
-elvis([{elvis_style, no_common_caveats_call, disable}]).
%% process_msg/2 and process_msg/3 share a shape on purpose: both are the
%% tail-recursive message dispatch, one with and one without a queue.
-elvis([{elvis_style, dont_repeat_yourself, disable}]).

-define(MAX_RECV_SIZE, 16 * 1024 * 1024).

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
    async_set_keepalive/4,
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
-export([wakeup_from_hib/2, recvloop/2, drain_loop/3, get_state/1]).

%% Export for CT
-export([set_field/3]).

-export_type([
    state/0,
    parser/0
]).

-record(thresholds, {
    gc_packets,
    gc_bytes,
    oom_packets
}).

-record(state, {
    %% TCP/TLS Socket
    socket :: socket:socket(),
    %% Sock State
    %% `tarpit` denotes a banned client that is held until the tarpit timer
    %% fires; the socket is not read any more.
    sockstate :: idle | closed | congested() | tarpit,
    %% Packet parser / serializer (undefined before initialization)
    parser :: undefined | parser(),
    serialize :: undefined | emqx_frame:serialize_opts(),
    %% Channel State
    channel :: emqx_channel:channel(),
    %% GC and OOM thresholds
    thresholds :: #thresholds{},
    %% Stats Timer
    %% When `disabled` stats are never reported.
    %% Until complete CONNECT packet received acts as idle timer, which shuts
    %% the connection down once triggered.
    stats_timer :: disabled | option(reference()) | {idle, reference()},

    %% Conf tuple, rarely changes:
    conf :: #conf{},

    %% Tenant Namespace
    namespace = ?global_ns :: emqx_config:maybe_namespace(),

    %% Extra field for future hot-upgrade support
    extra = []
}).

-record(congested, {
    handle :: reference(),
    deadline :: _TimestampMs :: integer() | infinity,
    sendq :: [erlang:iodata()],
    queued :: non_neg_integer(),
    watermark :: {high | low, pos_integer()}
}).

-type congested() :: #congested{}.

-type parser() ::
    %% Bytestream parser.
    _Stream :: emqx_frame:parse_state().

-opaque state() :: #state{}.

-define(SOCK_STATS, [
    recv_oct,
    send_oct,
    send_pend
]).

-define(LOG(Level, Data), ?SLOG(Level, (Data)#{tag => "MQTT"})).

-define(IS_NORMAL_SOCKET_ERROR(R),
    % Normal close
    (R =:= closed orelse
        % Socket handle is no longer valid in os
        R =:= einval orelse
        % Some race condition may cause enotconn instead of einval, hard to reproduce
        R =:= enotconn)
).

-spec start_link(esockd_socket, socket:socket(), emqx_channel:opts()) -> {ok, pid()}.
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
info(socktype, #state{}) ->
    tcp;
info(peername, #state{channel = Channel}) ->
    emqx_channel:info(peername, Channel);
info(sockname, #state{channel = Channel}) ->
    emqx_channel:info(sockname, Channel);
info(sockstate, #state{sockstate = SS}) ->
    case SS of
        #congested{} -> congested;
        _ -> SS
    end;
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
sockstats(Keys, #state{socket = Socket, sockstate = SS}) ->
    #{counters := Counters} = socket:info(Socket),
    lists:map(
        fun
            (S = recv_oct) -> {S, maps:get(read_byte, Counters, 0)};
            (S = recv_cnt) -> {S, maps:get(read_pkg, Counters, 0)};
            (S = send_oct) -> {S, maps:get(write_byte, Counters, 0)};
            (S = send_cnt) -> {S, maps:get(write_pkg, Counters, 0)};
            (S = send_pend) -> {S, sendq_bytesize(SS)}
        end,
        Keys
    ).

%% @doc Gather socket options, for `emqx_congestion` alarms.
-spec sockopts([atom()], state()) -> emqx_types:stats().
sockopts(Names, #state{socket = Socket}) ->
    emqx_utils:flattermap(
        fun
            (buffer = N) -> sockopt_val(N, socket:getopt(Socket, {otp, rcvbuf}));
            (recbuf = N) -> sockopt_val(N, socket:getopt(Socket, {socket, rcvbuf}));
            (sndbuf = N) -> sockopt_val(N, socket:getopt(Socket, {socket, sndbuf}));
            (high_watermark) -> _NA = [];
            (low_watermark) -> _NA = [];
            (high_msgq_watermark) -> _NA = []
        end,
        Names
    ).

sockopt_val(Name = buffer, {ok, {_Keep, V}}) -> {Name, V};
sockopt_val(Name, {ok, V}) -> {Name, V};
sockopt_val(_, {error, _}) -> [].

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
async_set_keepalive(Pid, Idle, Interval, Probes) ->
    async_set_socket_options(Pid, [
        {{socket, keepalive}, true},
        {{tcp, keepcnt}, Probes},
        {{tcp, keepidle}, Idle},
        {{tcp, keepintvl}, Interval}
    ]).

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

init(Parent, esockd_socket, RawSocket, Options) ->
    ok = assert_node_ready(RawSocket),
    case esockd_socket:wait(RawSocket) of
        {ok, Socket} ->
            ?tp(connection_started, #{
                socket => Socket,
                listener => maps:get(listener, Options),
                connmod => ?MODULE
            }),
            run_loop(Parent, init_state(Socket, Options));
        {error, Reason} ->
            ok = fast_close(Reason, RawSocket),
            exit_on_sock_error(Reason)
    end.

%% Refuse to serve before node boot completes: authn/authz hooks
%% (e.g. from plugins) may not be installed yet. Refuse to serve also
%% when the node is close to its process limit. The exit reason feeds
%% the listener's shutdown counter. Same gate as `emqx_connection:init/4'.
%% The socket has not completed wait/1 yet, so the peername lookup must
%% not crash the refusal path, hence the catch-all.
assert_node_ready(RawSocket) ->
    case emqx_node_readiness:check_new_connection() of
        ok ->
            ok;
        {error, too_many_processes} ->
            ok = emqx_node_readiness:log_process_limit_refusal(#{transport => esockd_socket}),
            _ = esockd_socket:fast_close(RawSocket),
            erlang:exit({shutdown, too_many_processes});
        {error, node_not_ready} ->
            Peername =
                try esockd_socket:peername(RawSocket) of
                    {ok, Peer} -> esockd:format(Peer);
                    _ -> unknown
                catch
                    _:_ -> unknown
                end,
            ?SLOG(info, #{
                msg => connection_refused_before_boot_complete,
                transport => esockd_socket,
                peername => Peername
            }),
            _ = esockd_socket:fast_close(RawSocket),
            erlang:exit({shutdown, node_not_ready})
    end.

init_state(
    Socket,
    #{zone := Zone, listener := {Type, Listener}} = Opts
) ->
    SockType = ensure_ok_or_exit(esockd_socket:type(Socket), Socket),
    {ok, Peername} = ensure_ok_or_exit(esockd_socket:peername(Socket), Socket),
    {ok, Sockname} = ensure_ok_or_exit(esockd_socket:sockname(Socket), Socket),
    Peercert = ensure_ok_or_exit(esockd_socket:peercert(Socket), Socket),
    PeerSNI = ensure_ok_or_exit(esockd_socket:peersni(Socket), Socket),
    ConnInfo = #{
        socktype => SockType,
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
        socket = Socket,
        sockstate = idle,
        channel = Channel,
        thresholds = #thresholds{},
        conf = Conf,
        namespace = ?global_ns,
        extra = []
    },
    init_zone_specific_state(Conf, Zone, State0).

ensure_ok_or_exit(Result, Sock) ->
    case Result of
        {error, Reason} when Reason =:= enotconn; Reason =:= closed ->
            exit(normal);
        {error, Reason} ->
            esockd_socket:fast_close(Sock),
            exit({shutdown, Reason});
        Ok ->
            Ok
    end.

run_loop(
    Parent,
    State = #state{
        socket = Socket,
        channel = Channel,
        conf = #conf{listener = Listener, force_shutdown = ShutdownPolicy}
    }
) ->
    emqx_connection_util:label_process(Listener, emqx_channel:info(conninfo, Channel)),
    _ = emqx_utils:tune_heap_size(ShutdownPolicy),
    _ = set_tcp_keepalive(Listener),
    %% A nowait recv that returns data also arms the next read select.
    %% A failure is not fatal: without the option, recv returns `{ok, Data}'
    %% and the connection reads again until it gets `{select, _}'.
    %% On a closed socket, the recv below returns the error.
    _ = socket:setopt(Socket, {otp, select_read}, true),
    %% Not possible to get {select, {Info, Partial}} because length is 0
    case sock_async_recv(Socket, 0) of
        %% Only when `select_read' is not set, or when `{otp, rcvbuf}' has a
        %% read count above 0. No select is armed, so read again.
        {ok, Data} ->
            ?BROKER_INSTR_SOCKPACKET(begin
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_bytes, byte_size(Data)),
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, 0)
            end),
            NState = start_idle_timer(State),
            handle_recv({recv_more, Data}, Parent, NState);
        {select_read, {_SelectInfo, Data}} ->
            ?BROKER_INSTR_SOCKPACKET(begin
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_bytes, byte_size(Data)),
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, 0)
            end),
            NState = start_idle_timer(State),
            handle_recv({recv_armed, Data}, Parent, NState);
        {select, _SelectInfo} ->
            ?BROKER_INSTR_SOCKPACKET(
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, 0)
            ),
            NState = start_idle_timer(State),
            hibernate(Parent, NState);
        {error, {Reason, _}} ->
            ok = fast_close(Reason, Socket),
            exit_on_sock_error(Reason);
        {error, Reason} ->
            ok = fast_close(Reason, Socket),
            exit_on_sock_error(Reason)
    end.

fast_close(closed, _Socket) ->
    ok;
fast_close(_, Socket) ->
    _ = esockd_socket:fast_close(Socket),
    ok.

-spec exit_on_sock_error(any()) -> no_return().
exit_on_sock_error(Reason) when ?IS_NORMAL_SOCKET_ERROR(Reason) ->
    erlang:exit(normal);
exit_on_sock_error(Reason) ->
    erlang:exit({shutdown, emqx_connection_util:sock_error_shutdown(Reason)}).

%%--------------------------------------------------------------------
%% Recv Loop

recvloop(Parent, State = #state{conf = Conf}) ->
    #conf{
        zone = Zone, hibernate_after = HibernateTimeout
    } = Conf,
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
            #state{conf = #conf{minor_gc_after = Timeout}} = NewState,
            drain_loop(Parent, NewState, Timeout);
        {stop, Reason, NewSate} ->
            terminate(Reason, NewSate)
    end.

drain_loop(Parent, State, infinity) ->
    ?MODULE:recvloop(Parent, State);
drain_loop(Parent, State, Timeout) ->
    receive
        Msg ->
            handle_recv_drain(Msg, Parent, State, Timeout)
    after Timeout ->
        %% NOTE
        %% Run a minor GC after a minimal period of inactivity.
        %% This makes the next minor GC less likely to occur in the middle of
        %% message processing, while temporary terms are still live and could
        %% be promoted to the old heap.
        run_minor_gc(),
        ?MODULE:recvloop(Parent, State)
    end.

handle_recv_drain({system, From, Request}, Parent, State, _Timeout) ->
    sys:handle_system_msg(Request, From, Parent, ?MODULE, [], State);
handle_recv_drain(Msg, Parent, State, Timeout) ->
    case process_msg(Msg, ensure_stats_timer(State)) of
        {ok, NewState = #state{sockstate = tarpit}} ->
            hibernate(Parent, NewState);
        {ok, NewState} ->
            ?MODULE:drain_loop(Parent, NewState, Timeout);
        {stop, Reason, NewSate} ->
            terminate(Reason, NewSate)
    end.

hibernate(Parent, State = #state{channel = Channel}) ->
    NState = State#state{channel = emqx_channel:hibernate(Channel)},
    proc_lib:hibernate(?MODULE, wakeup_from_hib, [Parent, NState]).

wakeup_from_hib(Parent, State = #state{channel = Channel}) ->
    ?MODULE:recvloop(Parent, State#state{channel = emqx_channel:wakeup(Channel)}).

%%--------------------------------------------------------------------

-compile({inline, [sock_async_recv/2]}).

sock_async_recv(Socket, Len) ->
    socket:recv(Socket, Len, [], nowait).

sock_setopts(Socket, [{Opt, Value} | Rest]) ->
    case socket:setopt(Socket, Opt, Value) of
        ok -> sock_setopts(Socket, Rest);
        Error -> Error
    end;
sock_setopts(_Sock, []) ->
    ok.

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

start_idle_timer(State = #state{conf = #conf{zone = Zone}}) ->
    IdleTimeout = get_zone_idle_timeout(Zone),
    TimerRef = start_timer(IdleTimeout, idle_timeout),
    State#state{stats_timer = {idle, TimerRef}}.

cancel_idle_timer(#state{stats_timer = {idle, TRef}}) ->
    emqx_utils:cancel_timer(TRef);
cancel_idle_timer(_State) ->
    ok.

-compile({inline, [get_zone_idle_timeout/1]}).
get_zone_idle_timeout(Zone) ->
    emqx_channel:get_mqtt_conf(Zone, idle_timeout).

%%--------------------------------------------------------------------
%% Process next Msg

-compile({inline, [process_msg_tail/2, process_msg_cont/3, append_msgs/2]}).

process_msg(Msg, State) ->
    %% NOTE: Optimized hot path.
    try handle_msg(Msg, State) of
        ok ->
            {ok, State};
        {ok, NState} ->
            {ok, NState};
        {ok, [], NState} ->
            {ok, NState};
        {ok, [NextMsg | Rest], NState} ->
            process_msg_cont(NextMsg, Rest, NState);
        {ok, NextMsg, NState} ->
            process_msg(NextMsg, NState);
        {stop, Reason, NState} ->
            {stop, Reason, NState}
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
        C:E:Stack ->
            {stop, #{exception => C, context => E, stacktrace => Stack}, State}
    end.

process_msg(Msg, [Next | Rest], State) ->
    try handle_msg(Msg, State) of
        ok ->
            process_msg_cont(Next, Rest, State);
        {ok, NState} ->
            process_msg_cont(Next, Rest, NState);
        {ok, NextMsg, NState} ->
            process_msg_cont(NextMsg, [Next | Rest], NState);
        {stop, Reason, NState} ->
            {stop, Reason, NState}
    catch
        %% See emqx_channel:notify_discarded/1.
        throw:{emqx_channel, close_discarded, Reason} ->
            process_msg({close, Reason}, [Next | Rest], State);
        exit:normal ->
            {stop, normal, State};
        exit:shutdown ->
            {stop, shutdown, State};
        exit:{shutdown, _} = Shutdown ->
            {stop, Shutdown, State};
        C:E:Stack ->
            {stop, #{exception => C, context => E, stacktrace => Stack}, State}
    end;
process_msg(Msg, [], State) ->
    process_msg(Msg, State).

process_msg_cont([], Tail, State) ->
    process_msg_tail(Tail, State);
process_msg_cont([Msg | Rest], Tail, State) ->
    process_msg_cont(Msg, append_msgs(Rest, Tail), State);
process_msg_cont(Msg, Tail, State) ->
    process_msg(Msg, Tail, State).

process_msg_tail([], State) ->
    {ok, State};
process_msg_tail([NextMsg | Rest], State) ->
    process_msg_cont(NextMsg, Rest, State).

append_msgs(Rest, []) -> Rest;
append_msgs([], Tail) -> Tail;
append_msgs([M1], Tail) -> [M1 | Tail];
append_msgs(Rest, Tail) -> [Rest | Tail].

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
handle_msg({'$socket', Socket, select, Handle}, State = #state{sockstate = SS}) ->
    case SS of
        idle ->
            handle_data_ready(Socket, State);
        #congested{handle = Handle} ->
            handle_send_ready(Socket, State);
        _ ->
            handle_data_ready(Socket, State)
    end;
handle_msg({'$socket', _Socket, abort, {_Handle, Reason}}, State = #state{sockstate = SS}) ->
    case SS =/= closed of
        true ->
            handle_info({sock_error, Reason}, State);
        false ->
            %% In case there were more than 1 outstanding select:
            ok
    end;
handle_msg({recv, Data}, State) ->
    handle_data(Data, false, State);
handle_msg({recv_more, Data}, State) ->
    handle_data(Data, true, State);
handle_msg({recv_armed, Data}, State) ->
    handle_data(Data, armed, State);
handle_msg({request_more_data, More}, State = #state{socket = Socket, sockstate = SS}) ->
    case SS =/= closed of
        true ->
            request_more_data(Socket, More, State);
        false ->
            {ok, State}
    end;
handle_msg({incoming, [Connect = ?PACKET(?CONNECT) | Rest]}, State) ->
    %% NOTE
    %% Technically, `Rest` may also contain CONNECT packets. This is protocol
    %% violation anyway, and those CONNECTs skip `{incoming, ?PACKET(?CONNECT)}`
    %% clause on purpose.
    {ok, [{incoming, Connect}, {incoming, Rest}], State};
handle_msg({incoming, Packets}, State) when is_list(Packets) ->
    handle_incoming_packets(Packets, State, State#state.channel, []);
handle_msg({incoming, Packet = ?PACKET(?CONNECT)}, State) ->
    %% NOTE
    %% CONNECT is fully received: initialize before handling authentication or
    %% rejection.
    ok = cancel_idle_timer(State),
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
    with_channel_result(handle_incoming(Packet, NState), NState);
handle_msg({incoming, Packet}, State) ->
    with_channel_result(handle_incoming(Packet, State), State);
handle_msg({outgoing, Packets}, State) ->
    case handle_outgoing(Packets, State) of
        {ok, NState} ->
            case maybe_signal_congestion(NState) of
                {ok, FState} ->
                    {ok, FState};
                {ok, Msgs, FState} ->
                    {ok, Msgs, FState}
            end;
        {ok, {sock_error, _}, _State} = Error ->
            Error
    end;
handle_msg(
    Deliver = #deliver{},
    #state{conf = #conf{active_n = ActiveN}, channel = Channel} = State
) ->
    ?BROKER_INSTR_EXTRACT_MARK(Mark, Deliver#deliver.message),
    ?BROKER_INSTR_MSGLATENCY(?BROKER_INSTR_SETMARK(t0_deliver, {Mark, ?BROKER_INSTR_TS()})),
    Delivers = [Deliver | emqx_utils:drain_deliver(ActiveN)],
    with_channel_result(emqx_channel:handle_deliver(Delivers, Channel), State);
handle_msg({connack, ConnAck}, State) ->
    handle_outgoing(ConnAck, State);
handle_msg({close, Reason}, State) ->
    %% @FIXME here it could be close due to appl error.
    ?TRACE("SOCKET", "socket_force_closed", #{reason => Reason}),
    handle_info({sock_closed, Reason}, close_socket(State));
handle_msg({event, connected}, State = #state{channel = Channel}) ->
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

%% A banned client in the tarpit. A select notification is dropped without a
%% recv, so no further select is armed. Data and packets left over from the
%% CONNECT batch are dropped too: the client gets nothing before the close.
%% A peer close is seen only when the tarpit timer fires.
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
    State = #state{channel = Channel}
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
    ?tp(info, terminate, #{reason => Reason}),
    maybe_raise_exception(Reason).

%% close socket, discard new state, always return ok.
close_socket_ok(State) ->
    _ = close_socket(State),
    ok.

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
handle_timeout(
    _TRef,
    emit_stats,
    State = #state{
        channel = Channel,
        sockstate = SS
    }
) ->
    ok = set_chan_stats(State),
    emqx_congestion:maybe_alarm_conn_congestion(?MODULE, State),
    check_send_timeout(SS, State#state{
        channel = emqx_channel:refresh_quota(Channel), stats_timer = undefined
    });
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
            with_channel_result(emqx_channel:handle_timeout(TRef, keepalive, Channel), State)
    end;
handle_timeout(TRef, Msg, State = #state{channel = Channel}) ->
    with_channel_result(emqx_channel:handle_timeout(TRef, Msg, Channel), State).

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

handle_data(
    Data,
    RequestMore,
    State0 = #state{
        sockstate = SS,
        thresholds = T0,
        channel = Channel
    }
) ->
    Oct = iolist_size(Data),
    inc_metrics('bytes.received', State0, Oct),
    ?LOG(
        debug,
        emqx_packet_data_logger:add_packet_data(
            #{msg => "raw_bin_received", size => Oct}, bin, Data, Channel, hex
        )
    ),
    {More, N, Packets, State1} = parse_incoming(Data, State0),
    Thresholds = T0#thresholds{
        gc_bytes = dec_threshold(T0#thresholds.gc_bytes, Oct),
        gc_packets = dec_threshold(T0#thresholds.gc_packets, N)
    },
    State = trigger_gc(State1#state{thresholds = Thresholds}),
    Tail =
        case SS of
            closed -> [];
            _Live -> request_more_data_msgs(RequestMore, More)
        end,
    Msgs = next_incoming_msgs(Tail, Packets),
    ?BROKER_INSTR_SOCKPACKET(
        ?BROKER_INSTR_OBSERVE_BS(socket_packets, packet_remaining_bytes, More)
    ),
    {ok, Msgs, State}.

%% - `true': the last read did not arm a select, so read again.
%% - `false': a select is armed, wait for it.
%% - `armed': a select is armed. When the parser is inside a packet body and
%%   knows how many bytes it still needs, read them now, up to MAX_RECV_SIZE.
%%   Otherwise wait for the select.
-compile({inline, [request_more_data_msgs/2]}).
request_more_data_msgs(_RequestMore, disconnect) ->
    [];
request_more_data_msgs(armed, More) when is_integer(More), More > 0 ->
    [{request_more_data, min(More, ?MAX_RECV_SIZE)}];
request_more_data_msgs(true, More) when is_integer(More) ->
    [{request_more_data, min(More, ?MAX_RECV_SIZE)}];
request_more_data_msgs(true, _More) ->
    [{request_more_data, 0}];
request_more_data_msgs(_RequestMore, _More) ->
    [].

%% Dialyzer warns that {error, {closed, DataMore}} can never match, but this pattern
%% can occur at runtime in OTP 27 or under certain error conditions where the socket
%% closes with data available. We keep this clause for backward compatibility.
-dialyzer({nowarn_function, request_more_data/3}).
-compile({inline, [request_more_data/3]}).
request_more_data(Socket, Len, State) ->
    case sock_async_recv(Socket, Len) of
        {ok, DataMore} ->
            ?BROKER_INSTR_SOCKPACKET(begin
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_bytes, byte_size(DataMore)),
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, Len),
                ?BROKER_INSTR_OBSERVE_BS(
                    socket_packets,
                    recv_shortfall_bytes,
                    max(0, Len - byte_size(DataMore)),
                    Len > 0
                )
            end),
            {ok, {recv_more, DataMore}, State};
        {select_read, {_Info, DataMore}} ->
            ?BROKER_INSTR_SOCKPACKET(begin
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_bytes, byte_size(DataMore)),
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, Len),
                ?BROKER_INSTR_OBSERVE_BS(
                    socket_packets,
                    recv_shortfall_bytes,
                    max(0, Len - byte_size(DataMore)),
                    Len > 0
                )
            end),
            {ok, {recv_armed, DataMore}, State};
        {select, {_Info, DataMore}} ->
            ?BROKER_INSTR_SOCKPACKET(begin
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_bytes, byte_size(DataMore)),
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, Len),
                ?BROKER_INSTR_OBSERVE_BS(
                    socket_packets,
                    recv_shortfall_bytes,
                    max(0, Len - byte_size(DataMore)),
                    Len > 0
                )
            end),
            {ok, {recv, DataMore}, State};
        {select, _Info} ->
            ?BROKER_INSTR_SOCKPACKET(begin
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, Len),
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_shortfall_bytes, Len, Len > 0)
            end),
            {ok, State};
        {error, {closed, DataMore}} ->
            %% This is dead code starting from OTP 28
            NState = socket_closed(State),
            {ok, [{recv, DataMore}, {sock_closed, tcp_closed}], NState};
        {error, closed} ->
            NState = socket_closed(State),
            {ok, {sock_closed, tcp_closed}, NState};
        {error, {Reason, DataMore}} ->
            {ok, [{recv, DataMore}, {sock_error, Reason}], State};
        {error, Reason} ->
            {ok, {sock_error, Reason}, State}
    end.

%% Dialyzer warns that {error, {closed, Data}} can never match, but this pattern
%% can occur at runtime in OTP 27 or under certain error conditions where the socket
%% closes with data available. We keep this clause for backward compatibility.
%%
%% Call async receive after '$socket' receive notification is received
%% Getting `{select, Info}` is _expected_ under some circumstances: readiness
%% notification is not a guarantee that a subsequent nonblocking recv will succeed.
%% Getting `{select, {Info, Partial}}` is not expected because length is 0,
%% but keep the clause for consistency with other async receive paths.
-dialyzer({nowarn_function, handle_data_ready/2}).
-compile({inline, [handle_data_ready/2]}).
handle_data_ready(Socket, State) ->
    case sock_async_recv(Socket, 0) of
        {ok, Data} ->
            ?BROKER_INSTR_SOCKPACKET(begin
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_bytes, byte_size(Data)),
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, 0)
            end),
            handle_data(Data, true, State);
        {select_read, {_Info, Data}} ->
            ?BROKER_INSTR_SOCKPACKET(begin
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_bytes, byte_size(Data)),
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, 0)
            end),
            handle_data(Data, armed, State);
        {select, {_Info, Data}} ->
            ?BROKER_INSTR_SOCKPACKET(begin
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_bytes, byte_size(Data)),
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, 0)
            end),
            handle_data(Data, false, State);
        {select, _Info} ->
            ?BROKER_INSTR_SOCKPACKET(
                ?BROKER_INSTR_OBSERVE_BS(socket_packets, recv_requested_bytes, 0)
            ),
            {ok, State};
        {error, {closed, Data}} ->
            %% This is dead code starting from OTP 28
            {ok, [{recv, Data}, {sock_closed, tcp_closed}], socket_closed(State)};
        {error, closed} ->
            handle_info({sock_closed, tcp_closed}, socket_closed(State));
        {error, {Reason, Data}} ->
            {ok, [{recv, Data}, {sock_error, Reason}], State};
        {error, Reason} ->
            handle_info({sock_error, Reason}, State)
    end.

%% The parser accumulates packets in reverse wire order.
-compile({inline, [next_incoming_msgs/2]}).
next_incoming_msgs(Tail, [Packet]) ->
    [{incoming, Packet} | Tail];
next_incoming_msgs(Tail, []) ->
    Tail;
next_incoming_msgs(Tail, Packets) ->
    [{incoming, lists:reverse(Packets)} | Tail].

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
            {0, 0, [{frame_error, NReason}], NState};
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
            {0, 0, [{frame_error, NReason}], State}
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

%% A CONNECT that failed to parse still names its protocol version, which the
%% serializer needs for the reply.
update_state_on_parse_error(#{proto_ver := ProtoVer}, State) ->
    State#state{serialize = emqx_frame:serialize_opts(ProtoVer, ?MAX_PACKET_SIZE)};
update_state_on_parse_error(_, State) ->
    State.

run_parser(Data, ParseState, State) ->
    run_stream_parser(Data, [], 0, ParseState, State).

-compile({inline, [run_stream_parser/5]}).
run_stream_parser(<<>>, Acc, N, NParseState, State) ->
    {0, N, Acc, State#state{parser = NParseState}};
run_stream_parser(Data, Acc, N, ParseState, State) ->
    case emqx_frame:parse(Data, ParseState) of
        {?PACKET(?DISCONNECT) = Packet, _Rest, NParseState} ->
            %% A client must not send more packets after DISCONNECT.
            %% Do not parse the rest of the data, and do not read more.
            {disconnect, N + 1, [Packet | Acc], State#state{parser = NParseState}};
        {Packet, Rest, NParseState} ->
            run_stream_parser(Rest, [Packet | Acc], N + 1, NParseState, State);
        {More, NParseState} ->
            {More, N, Acc, State#state{parser = NParseState}}
    end.

describe_parser_state(ParseState) ->
    emqx_frame:describe_state(ParseState).

%% Swap in the zone's shared parse state and serializer options where they are
%% equal to the connection's own.
share_frame_opts(ProtoVer, ParseState, Serialize, #state{
    conf = #conf{zone = Zone}
}) ->
    emqx_connection_conf:post_connect_codec(Zone, ProtoVer, ParseState, Serialize).

%%--------------------------------------------------------------------
%% Handle incoming packet

handle_incoming(Packet, State = #state{channel = Channel}) ->
    handle_incoming(Packet, State, Channel).

handle_incoming(Packet = ?PACKET(_), State, Channel) ->
    ?TRACE("MQTT", "mqtt_packet_received", #{packet => Packet}),
    inc_incoming_stats(Packet, State),
    emqx_channel:handle_in(Packet, Channel);
handle_incoming(FrameError, _State, Channel) ->
    ?TRACE("MQTT", "mqtt_packet_received", #{packet => FrameError}),
    emqx_channel:handle_in(FrameError, Channel).

handle_incoming_packets([], State, Channel, []) ->
    NState = State#state{channel = Channel},
    {ok, NState};
handle_incoming_packets([], State, Channel, Outgoing) ->
    Batch = mk_batch(Outgoing, []),
    NState = State#state{channel = Channel},
    {ok, {outgoing, Batch}, NState};
handle_incoming_packets([Packet | Rest], State, Channel, Outgoing) ->
    case handle_incoming(Packet, State, Channel) of
        {ok, NChannel} ->
            handle_incoming_packets(Rest, State, NChannel, Outgoing);
        {ok, Replies, NChannel} ->
            case collect_outgoing_replies(Replies, Outgoing) of
                NOutgoing when is_list(NOutgoing) ->
                    handle_incoming_packets(Rest, State, NChannel, NOutgoing);
                unbatchable ->
                    handle_unbatchable([Replies], Rest, State, NChannel, Outgoing)
            end;
        {continue, Replies, NChannel} ->
            %% Run the continuation before processing the remaining packets.
            handle_unbatchable([Replies, continue], Rest, State, NChannel, Outgoing);
        {shutdown, Reason, NChannel} = Shutdown ->
            case Outgoing of
                [] ->
                    with_channel_result(Shutdown, State);
                _ ->
                    Batch = mk_batch(Outgoing, []),
                    with_channel_result({shutdown, Reason, Batch, NChannel}, State)
            end;
        {shutdown, Reason, OutPacket, NChannel} = Shutdown ->
            case Outgoing of
                [] ->
                    with_channel_result(Shutdown, State);
                _ ->
                    Batch = mk_batch(Outgoing, ensure_list(OutPacket)),
                    with_channel_result({shutdown, Reason, Batch, NChannel}, State)
            end;
        {tarpit, _Reason, _Delay, _NChannel} = Tarpit ->
            %% Only a CONNECT enters the tarpit, and CONNECT is handled on
            %% its own (see `handle_msg/2'), so `Outgoing' is empty here.
            with_channel_result(Tarpit, State)
    end.

handle_unbatchable(Replies, Rest, State, Channel, Outgoing) ->
    Pending = [{outgoing, mk_batch(Outgoing, [])} || Outgoing =/= []],
    Remaining = [{incoming, P} || P <- Rest],
    NState = State#state{channel = Channel},
    {ok, Pending ++ Replies ++ Remaining, NState}.

collect_outgoing_replies([], Outgoing) ->
    Outgoing;
collect_outgoing_replies([Reply | Rest], Outgoing) ->
    case collect_outgoing_replies(Reply, Outgoing) of
        NOutgoing when is_list(NOutgoing) ->
            collect_outgoing_replies(Rest, NOutgoing);
        unbatchable ->
            unbatchable
    end;
collect_outgoing_replies({outgoing, []}, Outgoing) ->
    Outgoing;
collect_outgoing_replies({outgoing, PacketOrPackets}, Outgoing) ->
    [PacketOrPackets | Outgoing];
collect_outgoing_replies(_Reply, _Outgoing) ->
    unbatchable.

%% Accumulated packets are in reverse order; preserve order within each list.
mk_batch([List | Rest], Tail) when is_list(List) ->
    mk_batch(Rest, List ++ Tail);
mk_batch([Item | Rest], Tail) ->
    mk_batch(Rest, [Item | Tail]);
mk_batch([], Tail) ->
    Tail.

ensure_list(L) when is_list(L) ->
    L;
ensure_list(X) ->
    [X].

%%--------------------------------------------------------------------
%% With Channel

with_channel_result(Result, State) ->
    case Result of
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

%% Keep only the tarpit timer and send nothing. Reads stop because the
%% tarpit state drops select notifications. The process hibernates in
%% `handle_recv/3'.
enter_tarpit(Reason, Delay, State) ->
    _ = start_timer(Delay, {tarpit, Reason}),
    NState = cancel_stats_timer(State),
    {ok, NState#state{sockstate = tarpit, stats_timer = disabled}}.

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
    IoVec = serialize_and_inc_stats(State, Packet),
    send(1, IoVec, State).

-spec do_handle_outgoing_loop(
    pos_integer(), [emqx_types:packet()], state(), non_neg_integer(), non_neg_integer(), iolist()
) -> {ok, state()} | {ok, {sock_error, _}, state()}.
do_handle_outgoing_loop(_, [], State, N, _BufOctets, Buf) ->
    send(N, append_reversed_iovec(Buf, []), State);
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
do_handle_outgoing_loop(MaxBufSize, Rest, State0, N, _BufOctets, Buf) ->
    case send(N, append_reversed_iovec(Buf, []), State0) of
        {ok, State} ->
            do_handle_outgoing_loop(MaxBufSize, Rest, State, 0, 0, []);
        {ok, {sock_error, _}, _State} = Error ->
            Error
    end.

%% Append the inner lists in reverse outer order, preserving their element order.
append_reversed_iovec([List | Rest], Tail) ->
    append_reversed_iovec(Rest, List ++ Tail);
append_reversed_iovec([], Tail) ->
    Tail.

serialize_and_inc_stats(#state{serialize = Serialize} = State, Packet) ->
    try emqx_frame:serialize_iovec(Packet, Serialize) of
        [] ->
            ?LOG(warning, #{
                msg => "packet_is_discarded",
                reason => "frame_is_too_large",
                packet => emqx_packet:format(Packet, hidden)
            }),
            emqx_metrics:inc_global('delivery.dropped.too_large'),
            emqx_metrics:inc_global('delivery.dropped'),
            inc_dropped_stats(),
            ok = emqx_channel:notify_discarded(Packet),
            [];
        IoVec ->
            ?TRACE("MQTT", "mqtt_packet_sent", #{packet => Packet}),
            emqx_metrics:inc_sent(Packet, State#state.namespace),
            inc_outgoing_stats(Packet),
            IoVec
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

-spec send(non_neg_integer(), erlang:iovec(), state()) ->
    {ok, state()} | {ok, {sock_error, _Reason}, state()}.
send(
    Num,
    IoVec,
    #state{socket = Socket, sockstate = idle} = State
) ->
    Oct = iolist_size(IoVec),
    Handle = make_ref(),
    case send_iovec(Socket, IoVec, Handle) of
        ok ->
            {ok, sent(Num, Oct, State)};
        {select, {_Info, Rest}} ->
            NState = queue_send(Handle, Rest, iolist_size(Rest), State),
            {ok, sent(Num, Oct, NState)};
        {select, _Info} ->
            NState = queue_send(Handle, IoVec, Oct, State),
            {ok, sent(Num, Oct, NState)};
        {error, {Reason, _Rest}} ->
            %% Defer error handling:
            {ok, {sock_error, Reason}, State};
        {error, Reason} ->
            {ok, {sock_error, Reason}, State}
    end;
send(
    Num,
    IoVec,
    State = #state{
        sockstate = SS = #congested{sendq = SQ, deadline = Deadline, queued = NOctets},
        conf = Conf
    }
) ->
    Oct = iolist_size(IoVec),
    case Deadline =:= infinity orelse erlang:monotonic_time(millisecond) < Deadline of
        true ->
            NSS = SS#congested{sendq = [IoVec | SQ], queued = NOctets + Oct},
            NState = State#state{sockstate = maybe_arm_send_deadline(NSS, Conf)},
            {ok, sent(Num, Oct, NState)};
        false ->
            {ok, {sock_error, send_timeout}, State}
    end;
send(_Num, _IoVec, #state{sockstate = closed} = State) ->
    {ok, State}.

send_iovec(Socket, IoVec, Handle) ->
    case socket:sendv(Socket, IoVec, Handle) of
        ok ->
            ok;
        {ok, Rest} ->
            send_iovec(Socket, Rest, Handle);
        Otherwise ->
            Otherwise
    end.

-compile({inline, [handle_send_ready/2]}).
handle_send_ready(
    Socket,
    State = #state{sockstate = SS = #congested{sendq = SQ, watermark = WM}}
) ->
    IoVec = append_reversed_iovec(SQ, []),
    Handle = make_ref(),
    case send_iovec(Socket, IoVec, Handle) of
        ok ->
            Signal = {connection, decongested, #{sendq_size => 0}},
            signal_channel(Signal, State#state{sockstate = idle});
        {select, {_Info, Rest}} ->
            %% Partially accepted, renew deadline.
            NState = queue_send(Handle, Rest, iolist_size(Rest), WM, State),
            maybe_signal_congestion(NState);
        {select, _Info} ->
            %% Totally congested, keep the deadline.
            NSS = SS#congested{handle = Handle, sendq = [IoVec]},
            NState = State#state{sockstate = NSS},
            {ok, NState};
        {error, {Reason, _Rest}} ->
            %% Defer error handling:
            {ok, {sock_error, Reason}, State};
        {error, Reason} ->
            {ok, {sock_error, Reason}, State}
    end.

queue_send(Handle, IoVec, NOctets, State = #state{conf = Conf}) ->
    Watermark = get_high_watermark(Conf),
    queue_send(Handle, IoVec, NOctets, {high, Watermark}, State).

queue_send(Handle, IoVec, NOctets, WM, State = #state{conf = Conf}) ->
    SS = #congested{
        handle = Handle,
        deadline = infinity,
        sendq = [IoVec],
        queued = NOctets,
        watermark = WM
    },
    State#state{sockstate = maybe_arm_send_deadline(SS, Conf)}.

maybe_signal_congestion(
    State = #state{
        sockstate = SS = #congested{queued = NOctets, watermark = {high, WM}}
    }
) when NOctets > WM div 2 ->
    Signal = {connection, congested, #{sendq_size => NOctets}},
    NSS = SS#congested{watermark = {low, WM}},
    signal_channel(Signal, State#state{sockstate = NSS});
maybe_signal_congestion(
    State = #state{
        sockstate = SS = #congested{queued = NOctets, watermark = {low, WM}}
    }
) when NOctets < WM div 4 ->
    Signal = {connection, decongested, #{sendq_size => NOctets}},
    NSS = SS#congested{watermark = {high, WM}},
    signal_channel(Signal, State#state{sockstate = NSS});
maybe_signal_congestion(State) ->
    {ok, State}.

signal_channel(Signal, State = #state{channel = Channel}) ->
    case emqx_channel:handle_signal(Signal, Channel) of
        {ok, NChannel} ->
            {ok, State#state{channel = NChannel}};
        {ok, Replies, NChannel} ->
            {ok, Replies, State#state{channel = NChannel}}
    end.

maybe_arm_send_deadline(
    SS = #congested{deadline = infinity, queued = NQ, watermark = {_, WM}},
    Conf
) when NQ > WM ->
    Timeout = get_send_timeout(Conf),
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    SS#congested{deadline = Deadline};
maybe_arm_send_deadline(SS, _Conf) ->
    SS.

check_send_timeout(#congested{deadline = Deadline}, State) when is_integer(Deadline) ->
    case erlang:monotonic_time(millisecond) of
        BeforeDeadline when BeforeDeadline < Deadline ->
            {ok, State};
        _PastDeadline ->
            {ok, {sock_error, send_timeout}, State}
    end;
check_send_timeout(_, State) ->
    {ok, State}.

sendq_bytesize(#congested{queued = NOctets}) ->
    NOctets;
sendq_bytesize(_) ->
    0.

%% Some bytes sent
-spec sent(non_neg_integer(), non_neg_integer(), state()) -> state().
sent(
    Num,
    Oct,
    State = #state{thresholds = Thresholds0}
) ->
    %% TODO: Not actually "sent", as is `emqx_metrics:inc_sent/1`.
    inc_metrics('bytes.sent', State, Oct),
    Thresholds = Thresholds0#thresholds{
        gc_bytes = dec_threshold(Thresholds0#thresholds.gc_bytes, Oct),
        gc_packets = dec_threshold(Thresholds0#thresholds.gc_packets, Num),
        oom_packets = dec_threshold(Thresholds0#thresholds.oom_packets, Num)
    },
    NState = trigger_oom(trigger_gc(State#state{thresholds = Thresholds})),
    ?BROKER_INSTR_MSGLATENCY(?BROKER_INSTR_TS(TSent)),
    ?BROKER_INSTR_MSGLATENCY(
        ?BROKER_INSTR_WMARK(
            t0_deliver,
            {?BROKER_INSTR_MARK(T0, TDisp), TDeliver},
            begin
                ?BROKER_INSTR_OBSERVE_INTVL(connection, deliver_delay_us, TDisp, TDeliver),
                ?BROKER_INSTR_OBSERVE_INTVL(connection, deliver_total_lat_us, TDisp, TSent),
                ?BROKER_INSTR_OBSERVE_INTVL(connection, brokerage_delay_us, T0, TDeliver),
                ?BROKER_INSTR_OBSERVE_INTVL(connection, brokerage_latency_us, T0, TSent)
            end
        )
    ),
    NState.

-compile({inline, [trigger_gc/1, trigger_oom/1]}).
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
    reset_oom_threshold(Conf, reset_gc_threshold(Conf, Thresholds)).

reset_gc_threshold(#conf{force_gc = {Count, Bytes}}, Thresholds) ->
    Thresholds#thresholds{gc_packets = Count, gc_bytes = Bytes};
reset_gc_threshold(#conf{force_gc = false}, Thresholds) ->
    Thresholds.

reset_oom_threshold(#conf{active_n = ActiveN}, Thresholds) ->
    Thresholds#thresholds{oom_packets = ActiveN}.

-compile({inline, [dec_threshold/2]}).
dec_threshold(undefined, _) ->
    undefined;
dec_threshold(T, N) ->
    T - N.

%%--------------------------------------------------------------------
%% Handle Info

handle_info({sock_error, Reason}, State) ->
    %% Do not log warning for econnreset
    case ?IS_NORMAL_SOCKET_ERROR(Reason) orelse Reason =:= econnreset of
        true ->
            ok;
        false ->
            ?SLOG(warning, #{msg => "socket_error", reason => Reason})
    end,
    handle_info({sock_closed, Reason}, ensure_close_socket(Reason, State));
handle_info(Info, State = #state{channel = Channel}) ->
    with_channel_result(emqx_channel:handle_info(Info, Channel), State).

%%--------------------------------------------------------------------
%% Handle Info

handle_cast(
    {async_set_socket_options, SockOpts},
    State = #state{socket = Socket}
) ->
    case sock_setopts(Socket, SockOpts) of
        ok ->
            ?tp(debug, "custom_socket_options_successfully", #{opts => SockOpts});
        {error, {invalid, {socket_option, SockOpt}}} ->
            ?tp(warning, "unsupported_socket_keepalive", #{option => SockOpt});
        {error, Reason} when Reason == closed; Reason == einval ->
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
%% Run GC and Check OOM

-compile({inline, [run_minor_gc/0]}).

run_gc(#state{conf = #conf{zone = Zone}}) ->
    case emqx_olp:backoff_gc(Zone) of
        false -> erlang:garbage_collect();
        true -> ok
    end.

run_minor_gc() ->
    erlang:garbage_collect(self(), [{type, minor}]).

check_oom(Pubs, Bytes, #state{conf = #conf{force_shutdown = ShutdownPolicy}}) ->
    case emqx_connection_util:check_oom(ShutdownPolicy) of
        {shutdown, Reason} ->
            %% triggers terminate/2 callback immediately
            ?tp(warning, check_oom_shutdown, #{
                policy => ShutdownPolicy,
                incoming_pubs => Pubs,
                incoming_bytes => Bytes,
                shutdown => Reason
            }),
            erlang:exit({shutdown, Reason});
        Result ->
            ?tp(debug, check_oom_ok, #{
                policy => ShutdownPolicy,
                incoming_pubs => Pubs,
                incoming_bytes => Bytes,
                result => Result
            }),
            ok
    end.

%%--------------------------------------------------------------------
%% Close Socket

ensure_close_socket(closed, State) ->
    socket_closed(State);
ensure_close_socket(_Reason, State) ->
    close_socket(State).

close_socket(State = #state{sockstate = closed}) ->
    State;
close_socket(State = #state{socket = Socket}) ->
    ok = esockd_socket:fast_close(Socket),
    State#state{sockstate = closed}.

socket_closed(State) ->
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
    emqx_metrics:inc(?global_ns, Name, Val),
    case State#state.namespace of
        ?global_ns ->
            ok;
        Namespace ->
            _ = emqx_metrics:inc_safe(Namespace, Name, Val),
            ok
    end.

%%--------------------------------------------------------------------
%% Helper functions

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

set_tcp_keepalive({tcp, Id}) ->
    Conf = emqx_config:get_listener_conf(tcp, Id, [tcp_options, keepalive], "none"),
    case Conf of
        "none" ->
            ok;
        Value ->
            {Idle, Interval, Probes} = emqx_schema:parse_tcp_keepalive(Value),
            async_set_keepalive(self(), Idle, Interval, Probes)
    end.

-spec graceful_shutdown_transport(atom(), state()) -> state().
graceful_shutdown_transport(_Reason, S = #state{socket = Socket}) ->
    _ = socket:shutdown(Socket, read_write),
    S#state{sockstate = closed}.

start_timer(Time, Msg) ->
    emqx_utils:start_timer(Time, Msg).

%% A zone change on a live connection.
init_zone_specific_state(Zone, #state{conf = Conf0} = State0) ->
    init_zone_specific_state(
        emqx_connection_conf:conn_conf(Conf0#conf.listener, Zone), Zone, State0
    ).

init_zone_specific_state(Conf, Zone, State0) ->
    {Parser, Serialize} =
        case State0#state.parser of
            undefined ->
                init_parser_and_serializer(Zone);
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
        conf = Conf,
        thresholds = reset_thresholds(Conf, #thresholds{})
    }.

init_parser_and_serializer(Zone) ->
    #{initial_parse_state := Parser, serialize_opts := Serialize} = emqx_connection_conf:pre_connect_codec(
        Zone
    ),
    {Parser, Serialize}.

get_send_timeout(#conf{listener = {Type, Listener}}) ->
    emqx_config:get_listener_conf(Type, Listener, [tcp_options, send_timeout], 15_000).

get_high_watermark(#conf{listener = {Type, Listener}}) ->
    %% TODO protect against too small hwm
    emqx_config:get_listener_conf(Type, Listener, [tcp_options, high_watermark]).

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
