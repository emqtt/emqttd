%%-------------------------------------------------------------------
%% Copyright (c) 2017-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% Channel Manager
-module(emqx_cm).

-behaviour(gen_server).

-include("emqx_cm.hrl").
-include("logger.hrl").
-include("types.hrl").
-include("emqx_mqtt.hrl").
-include("emqx_external_trace.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("stdlib/include/ms_transform.hrl").

-export([start_link/0]).

-export([
    register_channel/3,
    unregister_channel/1,
    unregister_channel/2,
    insert_channel_info/3,
    is_monitored/1
]).

-export([
    get_chan_info/1,
    get_chan_info/2,
    set_chan_info/2
]).

-export([
    get_chan_stats/1,
    get_chan_stats/2
]).

-export([
    open_session/4,
    discard_session/1,
    discard_session/2,
    takeover_session_begin/1,
    takeover_session_end/1,
    kick_session/1,
    kick_session/2,
    try_kick_session/1,
    takeover_kick/1
]).

-export([
    lookup_channels/1,
    lookup_channels/2,
    lookup_client/1,
    lookup_client_and_format/2,
    pick_channel/1
]).

%% Test/debug interface
-export([
    all_channels/0,
    all_client_ids/0,
    do_unregister_channel/1
]).

%% Client management
-export([
    all_channels_stream/1,
    live_connection_stream/1
]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

%% Internal export
-export([
    stats_fun/0,
    clean_down/1,
    mark_channel_connected/1,
    mark_channel_disconnected/1,
    is_channel_connected/1,
    get_connected_client_count/0,
    get_sessions_count/0,
    request_stepdown/4
]).

%% RPC targets
-export([
    takeover_session/2,
    takeover_finish/2,
    do_kick_session/3,
    do_takeover_kick_session_v3/2,
    do_get_chan_info/2,
    do_get_chan_stats/2,
    do_get_chann_conn_mod/2
]).

-export_type([
    channel_info/0,
    chan_pid/0
]).

-type chan_pid() :: pid().

%% A row of the channel info table, as `lookup_client/1` returns it. In the
%% table, the third element is the reference of the stats array of the channel
%% process (see `emqx_chan_stats`), which is only valid on this node.
-type channel_info() :: {
    _Chan :: {emqx_types:clientid(), pid()},
    _Info :: emqx_types:infos(),
    _Stats :: emqx_types:stats()
}.

-define(BPAPI_NAME, emqx_cm).

-define(CHAN_STATS, [
    {?CHAN_TAB, 'channels.count', 'channels.max'},
    {?CHAN_TAB, 'sessions.count', 'sessions.max'},
    {?CHAN_CONN_TAB, 'connections.count', 'connections.max'},
    {?CHAN_LIVE_TAB, 'live_connections.count', 'live_connections.max'},
    {?CHAN_REG_TAB, 'cluster_sessions.count', 'cluster_sessions.max'}
]).

%% Max number of channel events that emqx_cm handles in one batch, and the number
%% of channels at which a clean-down task stops taking the queued clean-down tasks.
%% `node.channel_cleanup_batch_size` can lower it. A larger configured value, such
%% as the default of an older release, is capped.
-define(MAX_BATCH_SIZE, 1000).

-define(CHAN_INFO_SELECT_LIMIT, 100).

%% Server name
-define(CM, ?MODULE).

-define(IS_CLIENTID(CLIENTID),
    (is_binary(CLIENTID) orelse (is_atom(CLIENTID) andalso CLIENTID =/= undefined))
).

%% linting overrides
-elvis([
    %% The channel manager calls the connection module of each channel, and
    %% maybe_format/2 calls a formatter that the caller gives.
    {elvis_style, no_invalid_dynamic_calls, disable},
    {elvis_style, no_god_modules, disable}
]).

%% @doc Start the channel manager.
-spec start_link() -> startlink_ret().
start_link() ->
    gen_server:start_link({local, ?CM}, ?MODULE, [], []).

%%--------------------------------------------------------------------
%% API
%%--------------------------------------------------------------------

-doc """
Insert the row of the calling channel process in the channel info table: the
info map and the reference of the stats array of the process.
""".
-spec insert_channel_info(
    emqx_types:clientid(),
    emqx_types:infos(),
    emqx_chan_stats:ref()
) -> ok.
insert_channel_info(ClientId, Info, StatsRef) when ?IS_CLIENTID(ClientId), is_reference(StatsRef) ->
    Chan = {ClientId, self()},
    true = ets:insert(?CHAN_INFO_TAB, {Chan, Info, StatsRef}),
    ?tp(debug, insert_channel_info, #{clientid => ClientId}),
    ok.

%% @private
%% @doc Register a channel with pid and conn_mod.
%%
%% There is a Race-Condition on one node or cluster when many connections
%% login to Broker with the same clientid. We should register it and save
%% the conn_mod first for taking up the clientid access right.
%%
%% Note that: It should be called on a lock transaction
register_channel(ClientId, ChanPid, #{conn_mod := ConnMod}) when
    is_pid(ChanPid) andalso ?IS_CLIENTID(ClientId)
->
    Chan = {ClientId, ChanPid},
    true = ets:insert(?CHAN_CONN_TAB, #chan_conn{pid = ChanPid, mod = ConnMod, clientid = ClientId}),
    %% cast (for process monitor) after inserting the conn table
    ok = cast({registered, ChanPid}),
    true = ets:insert(?CHAN_TAB, Chan),
    ok = emqx_cm_registry:register_channel(Chan),
    ok = mark_channel_connected(ChanPid),
    ok.

%% @doc Return 'true' if the process is monitored by emqx_cm.
%% @end
%% This implementation depends on the fact that
%% the insertion to ?CHAN_CONN_TAB is always followed by
%% a {registered, ChannPid} cast.
is_monitored(ChanPid) ->
    try
        ets:member(?CHAN_CONN_TAB, ChanPid)
    catch
        _:_ ->
            false
    end.

%% @doc Unregister a channel.
-spec unregister_channel(emqx_types:clientid()) -> ok.
unregister_channel(ClientId) when ?IS_CLIENTID(ClientId) ->
    unregister_channel(ClientId, self()).

-spec unregister_channel(emqx_types:clientid(), pid()) -> ok.
unregister_channel(ClientId, ChanPid) when ?IS_CLIENTID(ClientId) ->
    do_unregister_channel({ClientId, ChanPid}).

%% @private
do_unregister_channel(Chan) ->
    ok = emqx_cm_registry:unregister_channel(Chan),
    unregister_channel_local(Chan).

unregister_channel_local({_ClientId, ChanPid} = Chan) ->
    true = ets:delete(?CHAN_CONN_TAB, ChanPid),
    true = ets:delete(?CHAN_INFO_TAB, Chan),
    ets:delete_object(?CHAN_TAB, Chan),
    ok = emqx_hooks:'cm.channel.unregistered'(ChanPid).

%% @doc Get info of a channel.
-spec get_chan_info(emqx_types:clientid()) -> option(emqx_types:infos()).
get_chan_info(ClientId) ->
    with_channel(ClientId, fun(ChanPid) -> get_chan_info(ClientId, ChanPid) end).

-spec do_get_chan_info(emqx_types:clientid(), chan_pid()) ->
    option(emqx_types:infos()).
do_get_chan_info(ClientId, ChanPid) ->
    Chan = {ClientId, ChanPid},
    try
        ets:lookup_element(?CHAN_INFO_TAB, Chan, 2)
    catch
        error:badarg -> undefined
    end.

-spec get_chan_info(emqx_types:clientid(), chan_pid()) ->
    option(emqx_types:infos()).
get_chan_info(ClientId, ChanPid) ->
    wrap_rpc(emqx_cm_proto_v3:get_chan_info(ClientId, ChanPid)).

%% @doc Update infos of the channel.
-spec set_chan_info(emqx_types:clientid(), emqx_types:channel_attrs()) -> boolean().
set_chan_info(ClientId, Info) when ?IS_CLIENTID(ClientId) ->
    Chan = {ClientId, self()},
    try
        ets:update_element(?CHAN_INFO_TAB, Chan, {2, Info})
    catch
        error:badarg -> false
    end.

-doc """
Get the stats of the channel, read from its stats array on the node of the
channel (see `emqx_chan_stats`).
""".
-spec get_chan_stats(emqx_types:clientid()) -> option(emqx_types:stats()).
get_chan_stats(ClientId) ->
    with_channel(ClientId, fun(ChanPid) -> get_chan_stats(ClientId, ChanPid) end).

-doc "RPC target of `get_chan_stats/2`.".
-spec do_get_chan_stats(emqx_types:clientid(), chan_pid()) ->
    option(emqx_types:stats()).
do_get_chan_stats(ClientId, ChanPid) ->
    try ets:lookup_element(?CHAN_INFO_TAB, {ClientId, ChanPid}, 3) of
        StatsRef -> emqx_chan_stats:to_list(StatsRef) ++ emqx_utils:proc_stats(ChanPid)
    catch
        error:badarg -> undefined
    end.

-doc "Same as `get_chan_stats/1`, for a known channel pid, possibly on another node.".
-spec get_chan_stats(emqx_types:clientid(), chan_pid()) ->
    option(emqx_types:stats()).
get_chan_stats(ClientId, ChanPid) ->
    wrap_rpc(emqx_cm_proto_v3:get_chan_stats(ClientId, ChanPid)).

%% @doc Open a session.
-spec open_session(
    _CleanStart :: boolean(),
    emqx_types:clientinfo(),
    emqx_types:conninfo(),
    emqx_maybe:t(emqx_types:message())
) ->
    {ok, #{
        session := emqx_session:t(),
        present := boolean(),
        replay => _ReplayContext
    }}
    | {error, Reason :: term()}.
open_session(CleanStart, ClientInfo = #{clientid := ClientId}, ConnInfo, MaybeWillMsg) ->
    Pids = emqx_cm_registry:lookup_all_channels(ClientId),
    {Local, Remote} = lists:partition(fun(Pid) -> node(Pid) =:= node() end, Pids),
    {LocalAlive, LocalDown} = lists:partition(fun erlang:is_process_alive/1, Local),
    LocalStillDown = drop_stale_local_rows(ClientId, LocalDown),
    case LocalStillDown of
        [_ | _] ->
            %% At least one old session is in the middle of getting cleaned up.
            %% i.e. emqx_cm_pool is busy handling the async clean_down messages.
            %% Do not accept this client ID in this node.
            ?SLOG(warning, #{
                msg => "clientid_registration_throttled",
                local_alive => length(LocalAlive),
                local_down => length(LocalStillDown),
                remote => length(Remote)
            }),
            {error, client_id_unavailable};
        [] ->
            do_open_session(CleanStart, ClientInfo, ConnInfo, MaybeWillMsg)
    end.

%% A local dead pid in the registry is either:
%%   (a) a channel that just exited; its DOWN is queued, emqx_cm_pool is
%%       about to call do_unregister_channel and remove the row. The
%%       chan-conn table still has its conn_mod entry. Throttle so the new
%%       register does not race with the pending unregister.
%%   (b) a tombstone: the row points at a pid that this node never
%%       registered (or already cleaned up). No DOWN is coming, the
%%       chan-conn table has no entry, and the throttle would block this
%%       clientid on this node forever. Remove the stale row and let the
%%       connect proceed.
drop_stale_local_rows(ClientId, LocalDownPids) ->
    lists:filter(
        fun(DeadPid) ->
            case do_get_chann_conn_mod(ClientId, DeadPid) of
                undefined ->
                    _ = emqx_cm_registry:unregister_channel({ClientId, DeadPid}),
                    false;
                _ConnMod ->
                    true
            end
        end,
        LocalDownPids
    ).

%% @private
do_open_session(_CleanStart = true, ClientInfo = #{clientid := ClientId}, ConnInfo, MaybeWillMsg) ->
    emqx_cm_locker:trans(ClientId, fun(_) ->
        ok = discard_session(ClientId),
        ok = emqx_session:destroy(ClientInfo, ConnInfo),
        Session = emqx_session:create(ClientInfo, ConnInfo, MaybeWillMsg),
        {ok, #{session => Session, present => false}}
    end);
do_open_session(_CleanStart = false, ClientInfo = #{clientid := ClientId}, ConnInfo, MaybeWillMsg) ->
    emqx_cm_locker:trans(ClientId, fun(_) ->
        case emqx_session:open(ClientInfo, ConnInfo, MaybeWillMsg) of
            {true, Session, ReplayContext} ->
                {ok, #{session => Session, present => true, replay => ReplayContext}};
            {false, Session} ->
                {ok, #{session => Session, present => false}};
            {error, session_resuming} = Error ->
                Error
        end
    end).

%% @doc Try to takeover a session from existing channel.
-spec takeover_session_begin(emqx_types:clientid()) ->
    {ok, emqx_cm_takeover:channelref(), emqx_cm_takeover:state()}
    | none
    | {error, session_resuming}.
takeover_session_begin(ClientId) ->
    case pick_channel(ClientId) of
        ChanPid when is_pid(ChanPid) ->
            emqx_cm_takeover:begin_(ClientId, ChanPid);
        undefined ->
            none
    end.

%% @doc Conclude the session takeover process.
-spec takeover_session_end(emqx_cm_takeover:channelref()) ->
    {ok, _ReplayContext} | {error, _Reason}.
takeover_session_end(ChannelRef) ->
    emqx_cm_takeover:finish(ChannelRef).

-spec pick_channel(emqx_types:clientid()) ->
    option(pid()).
pick_channel(ClientId) ->
    case lookup_channels(ClientId) of
        [] ->
            undefined;
        [ChanPid] ->
            ChanPid;
        ChanPids ->
            [ChanPid | StalePids] = lists:reverse(ChanPids),
            ?SLOG(
                warning,
                #{
                    msg => "more_than_one_channel_found",
                    chan_pids => ChanPids
                },
                #{clientid => ClientId}
            ),
            lists:foreach(
                fun(StalePid) ->
                    discard_session(ClientId, StalePid)
                end,
                StalePids
            ),
            ChanPid
    end.

%% Used by `emqx_persistent_session_ds'
-spec takeover_kick(emqx_types:clientid()) -> ok.
takeover_kick(ClientId) ->
    case lookup_channels(ClientId) of
        [] ->
            ok;
        ChanPids ->
            lists:foreach(
                fun(Pid) ->
                    takeover_kick(ClientId, Pid)
                end,
                ChanPids
            )
    end.

%% Used by `emqx_persistent_session_ds'.
%% We stop any running channels with reason `takenover' so that correct reason codes and
%% will message processing may take place.  For older BPAPI nodes, we don't have much
%% choice other than calling the old `discard_session' code.
takeover_kick(ClientId, Pid) ->
    Node = node(Pid),
    case emqx_bpapi:supported_version(Node, ?BPAPI_NAME) of
        undefined ->
            %% Race: node (re)starting? Assume v2.
            discard_session(ClientId, Pid);
        Vsn when Vsn =< 2 ->
            discard_session(ClientId, Pid);
        _Vsn ->
            takeover_kick_session(ClientId, Pid)
    end.

%% @doc RPC Target @ `emqx_cm_proto_v3:takeover_session/2`
%% Used only by `emqx_session_mem'
takeover_session(ClientId, ChanPid) when node(ChanPid) == node() ->
    emqx_cm_takeover:begin_rpc_legacy(ClientId, ChanPid).

%% @doc RPC target @ `emqx_cm_proto_v3:takeover_finish/2`
%% Used only by `emqx_session_mem'
takeover_finish(ConnMod, ChanPid) ->
    emqx_cm_takeover:finish_rpc_legacy(ConnMod, ChanPid).

%% @doc Discard all the sessions identified by the ClientId.
-spec discard_session(emqx_types:clientid()) -> ok.
discard_session(ClientId) when is_binary(ClientId) ->
    case lookup_channels(ClientId) of
        [] -> ok;
        ChanPids -> lists:foreach(fun(Pid) -> discard_session(ClientId, Pid) end, ChanPids)
    end.

%% @private Kick a local stale session to force it step down.
%% If failed to kick (e.g. timeout) force a kill.
%% Keeping the stale pid around, or returning error or raise an exception
%% benefits nobody.
%%
%% The exception is `{takeover, 'begin'}': a channel that has not finished
%% resuming its session refuses to hand it over and keeps running. Its reply
%% comes back as `{ok, {error, session_resuming}}', and
%% `emqx_cm_takeover:begin_local/2' handles it.
-spec request_stepdown(Action, module(), pid(), timeout()) ->
    ok
    | {ok, emqx_session:t() | _ReplayContext}
    | {error, term()}
when
    Action :: kick | discard | {takeover, 'begin'} | {takeover, 'end'} | takeover_kick.
request_stepdown(Action, ConnMod, Pid, Timeout) ->
    try ConnMod:call(Pid, Action, Timeout) of
        ok -> ok;
        Reply -> {ok, Reply}
    catch
        Err:Reason:St ->
            handle_stepdown_exception(Err, Reason, St, ConnMod, Pid, Action)
    end.

%% The emqx_connection returns `{Reason, {gen_server, call, _}}` on failure, but
%% emqx_ws_connection returns `Reason`.
handle_stepdown_exception(Exit, {Reason, {gen_server, _Call, _}}, St, ConnMod, Pid, Action) ->
    handle_stepdown_exception(Exit, Reason, St, ConnMod, Pid, Action);
handle_stepdown_exception(Err, Reason, St, ConnMod, Pid, Action) ->
    Meta = #{
        conn_mod => ConnMod,
        stale_pid => Pid,
        action => Action
    },
    case Reason of
        noproc ->
            ok = ?tp(debug, "session_already_gone", Meta),
            {error, noproc};
        normal ->
            ?tp(debug, "session_already_stopped_normally", Meta),
            {error, noproc};
        {shutdown, _} ->
            ok = ?tp(debug, "session_already_shutdown", Meta),
            {error, noproc};
        killed ->
            ?tp(debug, "session_already_killed", Meta),
            {error, noproc};
        timeout ->
            ?tp(warning, "session_stepdown_request_timeout", Meta#{
                stale_channel => stale_channel_info(Pid)
            }),
            _ = exit(Pid, kill),
            {error, timeout};
        _ ->
            ?tp(error, "session_stepdown_request_exception", Meta#{
                stale_channel => stale_channel_info(Pid),
                error => Err,
                reason => Reason,
                stacktrace => St
            }),
            _ = exit(Pid, kill),
            {error, unexpected_exception}
    end.

stale_channel_info(Pid) ->
    process_info(Pid, [status, message_queue_len, current_stacktrace]).

discard_session(ClientId, ChanPid) ->
    kick_session(discard, ClientId, ChanPid).

kick_session(ClientId, ChanPid) ->
    kick_session(kick, ClientId, ChanPid).

%% @doc RPC Target @ emqx_cm_proto_v3:kick_session/3
-spec do_kick_session(kick | discard, emqx_types:clientid(), chan_pid()) -> ok.
do_kick_session(Action, ClientId, ChanPid) when node(ChanPid) =:= node() ->
    case do_get_chann_conn_mod(ClientId, ChanPid) of
        undefined ->
            ensure_stale_unregistered(ClientId, ChanPid);
        ConnMod when is_atom(ConnMod) ->
            %% NOTE: Ignoring any errors here.
            _ = request_stepdown(Action, ConnMod, ChanPid, ?T_KICK),
            ok
    end.

%% @doc RPC Target for emqx_cm_proto_v3:takeover_kick_session/3
-spec do_takeover_kick_session_v3(emqx_types:clientid(), chan_pid()) -> ok.
do_takeover_kick_session_v3(ClientId, ChanPid) when node(ChanPid) =:= node() ->
    case do_get_chann_conn_mod(ClientId, ChanPid) of
        undefined ->
            ensure_stale_unregistered(ClientId, ChanPid);
        ConnMod when is_atom(ConnMod) ->
            %% NOTE: Ignoring any errors here.
            _ = request_stepdown(takeover_kick, ConnMod, ChanPid, ?T_KICK),
            ok
    end.

%% The local channel-conn table has no entry for ChanPid.
%% Either the channel never ran on this node (stale registry row from a
%% lost dirty_delete during a partition + autoheal) or it exited and its
%% unregister did not propagate. If the pid is no longer alive, delete the
%% registry row so the cluster view converges; otherwise leave it alone.
ensure_stale_unregistered(ClientId, ChanPid) ->
    case erlang:is_process_alive(ChanPid) of
        true ->
            ok;
        false ->
            emqx_cm_registry:unregister_channel({ClientId, ChanPid})
    end.

%% @private This function is shared for session `kick' and `discard' (as the first arg
%% Action).
kick_session(Action, ClientId, ChanPid) ->
    try
        wrap_rpc(emqx_cm_proto_v3:kick_session(Action, ClientId, ChanPid))
    catch
        Error:Reason ->
            %% This should mostly be RPC failures.
            ?SLOG(
                error,
                #{
                    msg => "failed_to_kick_session_on_remote_node",
                    node => node(ChanPid),
                    action => Action,
                    error => Error,
                    reason => Reason
                },
                #{clientid => ClientId}
            )
    end.

takeover_kick_session(ClientId, ChanPid) ->
    try
        wrap_rpc(emqx_cm_proto_v3:takeover_kick_session(ClientId, ChanPid))
    catch
        Error:Reason ->
            %% This should mostly be RPC failures.
            ?SLOG(
                error,
                #{
                    msg => "failed_to_kick_session_on_remote_node",
                    node => node(ChanPid),
                    action => takeover,
                    error => Error,
                    reason => Reason
                },
                #{clientid => ClientId}
            )
    end.

kick_session(ClientId) ->
    case lookup_channels(ClientId) of
        [] ->
            ?SLOG(
                warning,
                #{msg => "kicked_an_unknown_session"},
                #{clientid => ClientId}
            ),
            ok;
        ChanPids ->
            kick_session_chans(ClientId, ChanPids)
    end.

try_kick_session(ClientId) ->
    case lookup_channels(ClientId) of
        [] ->
            ok;
        ChanPids ->
            kick_session_chans(ClientId, ChanPids)
    end.

%% @doc Is clean start?
% is_clean_start(#{clean_start := false}) -> false;
% is_clean_start(_Attrs) -> true.

with_channel(ClientId, Fun) ->
    case lookup_channels(ClientId) of
        [] -> undefined;
        [Pid] -> Fun(Pid);
        Pids -> Fun(lists:last(Pids))
    end.

%% @doc Get all registered channel pids. Debug/test interface
all_channels() ->
    Pat = [{{'_', '$1'}, [], ['$1']}],
    ets:select(?CHAN_TAB, Pat).

%% @doc Get clientinfo for all clients
-spec all_channels_stream([module()]) ->
    emqx_utils_stream:stream({
        emqx_types:clientid(),
        _ConnState :: atom(),
        emqx_types:conninfo(),
        emqx_types:clientinfo()
    }).
all_channels_stream(ConnModuleList) ->
    Ms = ets:fun2ms(
        fun({{ClientId, ChanPid}, Info, _Stats}) ->
            {ClientId, ChanPid, Info}
        end
    ),
    ConnModules = sets:from_list(ConnModuleList, [{version, 2}]),
    AllChanInfoStream = emqx_utils_stream:ets(fun
        (undefined) -> ets:select(?CHAN_INFO_TAB, Ms, ?CHAN_INFO_SELECT_LIMIT);
        (Cont) -> ets:select(Cont)
    end),
    WithModulesFilteredStream = emqx_utils_stream:filter(
        fun({_ClientId, _ChanPid, #{conninfo := #{conn_mod := ConnModule}}}) ->
            sets:is_element(ConnModule, ConnModules)
        end,
        AllChanInfoStream
    ),
    %% Map to the plain tuples
    emqx_utils_stream:map(
        fun(
            {ClientId, ChanPid, #{
                conn_state := ConnState,
                clientinfo := ClientInfo,
                conninfo := ConnInfo
            }}
        ) ->
            {ClientId, ChanPid, ConnState, ConnInfo, ClientInfo}
        end,
        WithModulesFilteredStream
    ).

%% @doc Get all local connection query handle
-spec live_connection_stream([module()]) -> emqx_utils_stream:stream(pid()).
live_connection_stream(ConnModules) ->
    Ms = lists:flatmap(fun live_connection_ms/1, ConnModules),
    AllConnStream = emqx_utils_stream:ets(fun
        (undefined) -> ets:select(?CHAN_CONN_TAB, Ms, ?CHAN_INFO_SELECT_LIMIT);
        (Cont) -> ets:select(Cont)
    end),
    emqx_utils_stream:filter(fun is_channel_connected/1, AllConnStream).

live_connection_ms(ConnModule) ->
    ets:fun2ms(fun(#chan_conn{mod = M, pid = Pid}) when M =:= ConnModule -> Pid end).

is_channel_connected(ChanPid) when node(ChanPid) =:= node() ->
    ets:member(?CHAN_LIVE_TAB, ChanPid);
is_channel_connected(_ChanPid) ->
    false.

%% @doc Get all registered clientIDs. Debug/test interface
all_client_ids() ->
    Pat = [{{'$1', '_'}, [], ['$1']}],
    ets:select(?CHAN_TAB, Pat).

%% @doc Lookup channels.
-spec lookup_channels(emqx_types:clientid()) -> list(chan_pid()).
lookup_channels(ClientId) ->
    lookup_channels(global, ClientId).

%% @doc Lookup local or global channels.
-spec lookup_channels(local | global, emqx_types:clientid()) -> list(chan_pid()).
lookup_channels(global, ClientId) ->
    case emqx_cm_registry:is_enabled() of
        true ->
            emqx_cm_registry:lookup_channels(ClientId);
        false ->
            lookup_channels(local, ClientId)
    end;
lookup_channels(local, ClientId) ->
    [ChanPid || {_, ChanPid} <- ets:lookup(?CHAN_TAB, ClientId)].

-doc """
Look up the channel info rows of a client, with the stats of each row read
from its stats array, because other nodes call this function through
`emqx_cm_proto_v3:lookup_client/2` and the array reference is only valid on
this node.
""".
-spec lookup_client(
    {clientid, emqx_types:clientid()}
    | {username, emqx_types:username()}
    | {chan_pid, chan_pid()}
) ->
    [channel_info()].
lookup_client(Key) ->
    [
        {Chan, Info, emqx_chan_stats:to_list(StatsRef) ++ emqx_utils:proc_stats(ChanPid)}
     || {{_, ChanPid} = Chan, Info, StatsRef} <- select_client(Key)
    ].

select_client({username, Username}) ->
    MatchSpec = [
        {{'_', #{clientinfo => #{username => '$1'}}, '_'}, [{'=:=', '$1', Username}], ['$_']}
    ],
    ets:select(?CHAN_INFO_TAB, MatchSpec);
select_client({clientid, ClientId}) ->
    [
        Rec
     || Key <- ets:lookup(?CHAN_TAB, ClientId),
        Rec <- ets:lookup(?CHAN_INFO_TAB, Key)
    ];
select_client({chan_pid, ChanPid}) ->
    MatchSpec = [{{{'_', '$1'}, '_', '_'}, [{'=:=', '$1', ChanPid}], ['$_']}],
    ets:select(?CHAN_INFO_TAB, MatchSpec).

%% This is what was previously (before 6.3.0) known as `emqx_mgmt:lookup_client`.  Since
%% this implementation uses only function from `emqx` application, it has since been moved
%% here, to avoid a dependency on `emqx_management` solely for this functionality.
lookup_client_and_format({clientid, ClientId}, FormatFun) ->
    IsPersistenceEnabled = emqx_persistent_message:is_persistence_enabled(),
    case do_lookup_running_client_and_format(ClientId, FormatFun) of
        [] when IsPersistenceEnabled ->
            [
                maybe_format(FormatFun, I)
             || I <- emqx_persistent_session_ds_state:print_channel(ClientId)
            ];
        Res ->
            Res
    end;
lookup_client_and_format({username, Username}, FormatFun) ->
    lists:append([
        do_lookup_client_and_format(Node, {username, Username}, FormatFun)
     || Node <- emqx:running_nodes()
    ]).

do_lookup_client_and_format(Node, Key, FormatFun) ->
    case unwrap_rpc(emqx_cm_proto_v3:lookup_client(Node, Key)) of
        {error, Err} ->
            {error, Err};
        L ->
            lists:map(
                fun({Chan, Info0, Stats}) ->
                    Info = Info0#{node => Node},
                    maybe_format(FormatFun, {Chan, Info, Stats})
                end,
                L
            )
    end.

do_lookup_running_client_and_format(ClientId, FormatFun) ->
    case emqx_cm_registry:is_enabled() of
        false ->
            lists:append([
                do_lookup_client_and_format(Node, {clientid, ClientId}, FormatFun)
             || Node <- emqx:running_nodes()
            ]);
        true ->
            with_client_node(
                ClientId,
                _WhenNotFound = [],
                fun(Node) -> do_lookup_client_and_format(Node, {clientid, ClientId}, FormatFun) end
            )
    end.

maybe_format(undefined, A) ->
    A;
maybe_format({M, F}, A) ->
    M:F(A).

with_client_node(ClientId, WhenNotFound, Fn) ->
    case emqx_cm_registry:lookup_channels(ClientId) of
        [ChanPid | _] ->
            Node = node(ChanPid),
            Fn(Node);
        [] ->
            WhenNotFound
    end.

unwrap_rpc({badrpc, Reason}) ->
    {error, Reason};
unwrap_rpc(Res) ->
    Res.

%% @private
wrap_rpc(Result) ->
    case Result of
        {badrpc, Reason} ->
            %% since emqx app 4.3.10, the 'kick' and 'discard' calls handler
            %% should catch all exceptions and always return 'ok'.
            %% This leaves 'badrpc' only possible when there is problem
            %% calling the remote node.
            error({badrpc, Reason});
        Res ->
            Res
    end.

%% @private
cast(Msg) ->
    _ = erlang:send(?CM, Msg),
    ok.

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init([]) ->
    process_flag(priority, high),
    process_flag(message_queue_data, off_heap),
    TabOpts = [public, {write_concurrency, true}],
    ok = emqx_utils_ets:new(?CHAN_TAB, [bag, {read_concurrency, true} | TabOpts]),
    ok = emqx_utils_ets:new(?CHAN_CONN_TAB, [ordered_set, {keypos, #chan_conn.pid} | TabOpts]),
    ok = emqx_utils_ets:new(?CHAN_INFO_TAB, [ordered_set, compressed | TabOpts]),
    ok = emqx_utils_ets:new(?CHAN_LIVE_TAB, [ordered_set | TabOpts]),
    ok = emqx_stats:update_interval(chan_stats, fun ?MODULE:stats_fun/0),
    {ok, #{}}.

handle_call(Req, _From, State) ->
    ?SLOG(error, #{msg => "emqx_cm_unexpected_call", call => Req}),
    {reply, ignored, State}.

handle_cast(Msg, State) ->
    ?SLOG(error, #{msg => "emqx_cm_unexpected_cast", cast => Msg}),
    {noreply, State}.

handle_info({registered, Pid}, State) ->
    ok = collect_and_handle([Pid], []),
    {noreply, State};
handle_info({'DOWN', _MRef, process, Pid, _Reason}, State) ->
    ok = collect_and_handle([], [Pid]),
    {noreply, State};
handle_info(Info, State) ->
    ?SLOG(error, #{msg => "emqx_cm_unexpected_info", info => Info}),
    {noreply, State}.

terminate(_Reason, _State) ->
    emqx_stats:cancel_update(chan_stats).

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

handle_reg_pids(Pids) ->
    lists:foreach(fun(Pid) -> _ = erlang:monitor(process, Pid) end, Pids).

handle_down_pids([]) ->
    %% do not submit a no-op async task
    ok;
handle_down_pids(Pids) ->
    lists:foreach(fun mark_channel_disconnected/1, Pids),
    ok = emqx_pool:async_submit_to_pool(?CM_POOL, fun ?MODULE:clean_down/1, [Pids]).

collect_and_handle(Regs0, Down0) ->
    {Regs, Down} = collect_msgs(Regs0, Down0, batch_size()),
    ok = handle_reg_pids(Regs),
    ok = handle_down_pids(Down).

collect_msgs(Regs, Down, 0) ->
    {Regs, Down};
collect_msgs(Regs, Down, N) ->
    receive
        {registered, Pid} ->
            collect_msgs([Pid | Regs], Down, N - 1);
        {'DOWN', _MRef, process, Pid, _Reason} ->
            collect_msgs(Regs, [Pid | Down], N - 1)
    after 0 ->
        {Regs, Down}
    end.

-doc """
Clean up after channels that are down. This task runs in an `emqx_cm_pool` worker.
It also takes the clean-down tasks that are queued behind it until there are
`batch_size()` channels, and removes all of them from the global registry with one
call. The last task that it takes can make the batch larger, up to two times
`batch_size()`. On a replicant, the call is a round trip to a core node.
""".
clean_down(Pids) ->
    %% emqx_cm_pool runs only this task, so the receive does not skip messages.
    More = emqx_pool:take_async_tasks(fun ?MODULE:clean_down/1, batch_size() - length(Pids)),
    clean_down_batch(Pids ++ More).

batch_size() ->
    min(emqx:get_config([node, channel_cleanup_batch_size], ?MAX_BATCH_SIZE), ?MAX_BATCH_SIZE).

clean_down_batch(Pids) ->
    Chans = clean_down_subscribers(Pids, [], 0, undefined),
    case emqx_cm_registry:unregister_channels(Chans) of
        ok ->
            ok;
        {error, Reason} ->
            %% Delete the local rows anyway. The registry keeper removes
            %% the registry rows of local pids that are dead.
            ?SLOG(error, #{
                msg => "failed_to_unregister_channels",
                reason => Reason,
                count => length(Chans)
            })
    end,
    lists:foreach(fun do_clean_down/1, Chans).

%% Clean up the subscriptions of the down channels. Return the channels that are
%% still registered on this node, in the order of `Pids`. A failure for one channel
%% must not stop the clean-down of the other channels of the batch.
clean_down_subscribers([], Chans, NErrors, Example) ->
    NErrors > 0 andalso
        ?SLOG(error, #{
            msg => "failed_to_clean_down_subscribers",
            count => NErrors,
            example => Example
        }),
    lists:reverse(Chans);
clean_down_subscribers([Pid | Pids], Chans0, NErrors0, Example0) when is_pid(Pid) ->
    {NErrors, Example} =
        try
            ok = emqx_broker_helper:clean_down(Pid),
            {NErrors0, Example0}
        catch
            Class:Reason:Stacktrace when NErrors0 =:= 0 ->
                {1, {Class, Reason, Stacktrace}};
            _:_ ->
                {NErrors0 + 1, Example0}
        end,
    Chans =
        try ets:lookup_element(?CHAN_CONN_TAB, Pid, #chan_conn.clientid) of
            ClientId ->
                [{ClientId, Pid} | Chans0]
        catch
            error:badarg ->
                Chans0
        end,
    clean_down_subscribers(Pids, Chans, NErrors, Example).

do_clean_down({ClientId, _ChanPid} = Chan) ->
    try
        unregister_channel_local(Chan)
    catch
        error:badarg -> ok
    end,
    ok = ?tp(debug, emqx_cm_clean_down, #{client_id => ClientId}).

stats_fun() ->
    %% `ets:info/2' on the channel tables is not a plain read: they are
    %% `ordered_set' tables with `write_concurrency', so their size counters are
    %% decentralized and every read is a snapshot handed over to thread
    %% progress.  Read each distinct table size once per tick and derive all
    %% stats from it.
    Tables = lists:usort([Tab || {Tab, _Stat, _MaxStat} <- ?CHAN_STATS]),
    Sizes = maps:from_list([{Tab, ets:info(Tab, size)} || Tab <- Tables]),
    lists:foreach(fun(Entry) -> update_stats(Entry, Sizes) end, ?CHAN_STATS),
    update_disconnected_sessions_stat(Sizes),
    ok.

update_stats({Tab, Stat, MaxStat}, Sizes) ->
    case maps:get(Tab, Sizes) of
        undefined -> ok;
        Size -> emqx_stats:setstat(Stat, MaxStat, Size)
    end.

%% A session is "disconnected" once its client has gone away but its
%% `session_expiry_interval' has not yet elapsed: the connection process is
%% still alive and its `?CHAN_CONN_TAB' row is still registered, while its
%% `?CHAN_LIVE_TAB' row has already been removed.  The live table is normally
%% a subset of the connection table, so the count is the difference of the two
%% sizes read above.  The difference is clamped at zero because during a session
%% takeover the connection row is deleted before the live row, which would
%% otherwise report a transiently negative value.
update_disconnected_sessions_stat(Sizes) ->
    case {maps:get(?CHAN_CONN_TAB, Sizes), maps:get(?CHAN_LIVE_TAB, Sizes)} of
        {ConnCount, LiveCount} when is_integer(ConnCount), is_integer(LiveCount) ->
            emqx_stats:setstat('disconnected_sessions.count', max(0, ConnCount - LiveCount));
        _ ->
            ok
    end.

%% This function is mostly called locally, but also exported for RPC (from older versions).
%% The first arg ClientId is no longer used since 5.8.5, but the function is still `/2`
%% for backward compatibility.
-spec do_get_chann_conn_mod(emqx_types:clientid(), chan_pid()) ->
    module() | undefined.
do_get_chann_conn_mod(_ClientId, ChanPid) ->
    try
        ets:lookup_element(?CHAN_CONN_TAB, ChanPid, #chan_conn.mod)
    catch
        error:badarg -> undefined
    end.

mark_channel_connected(ChanPid) ->
    ets:insert_new(?CHAN_LIVE_TAB, {ChanPid, true}),
    ?tp(emqx_cm_connected_client_count_inc, #{chan_pid => ChanPid}),
    ok.

mark_channel_disconnected(ChanPid) ->
    ets:delete(?CHAN_LIVE_TAB, ChanPid),
    ?tp(emqx_cm_connected_client_count_dec, #{chan_pid => ChanPid}),
    ok.

%% @doc This function counts the sessions (channels) table but not the live-channel table.
%% Meaning it includes the disconnected sessions (channels at disconnected state).
get_sessions_count() ->
    case ets:info(?CHAN_TAB, size) of
        undefined -> 0;
        Size -> Size
    end.

get_connected_client_count() ->
    case ets:info(?CHAN_LIVE_TAB, size) of
        undefined -> 0;
        Size -> Size
    end.

kick_session_chans(ClientId, ChanPids) ->
    case ChanPids of
        [_, _ | _] ->
            ?SLOG(
                warning,
                #{
                    msg => "more_than_one_channel_found",
                    chan_pids => ChanPids
                },
                #{clientid => ClientId}
            );
        _ ->
            ok
    end,
    lists:foreach(fun(Pid) -> kick_session(ClientId, Pid) end, ChanPids).
