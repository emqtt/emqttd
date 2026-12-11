%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% @doc The gateway instance context
-module(emqx_gateway_ctx).

-export_type([context/0]).

-include("emqx_gateway.hrl").
-include_lib("emqx/include/logger.hrl").

%% @doc The running context for a Connection/Channel process.
%%
%% The `Context` encapsulates a complex structure of contextual information.
%% It is convenient to use it directly in Channel/Connection to read
%% configuration, register devices and other common operations.
%%
-type context() ::
    #{
        %% Gateway Name
        gwname := gateway_name(),
        %% FIXME: use process name instead of pid()
        %% The ConnectionManager PID
        cm := pid(),
        %% Cached metrics table for hot-path updates
        metrics_tab := ets:table()
    }.

%% Authentication circle
-export([
    authenticate/2,
    connection_expire_interval/2,
    open_session/5,
    open_session/6,
    insert_channel_info/4,
    set_chan_info/3,
    set_chan_stats/3,
    connection_closed/2
]).

%% Message circle
-export([
    authorize/4,
    authorize_publish/3
    % Needless for pub/sub
    %, publish/3
    %, subscribe/4
]).

%% Metrics & Stats
-export([
    metrics_inc/2,
    metrics_inc/3
]).

%%--------------------------------------------------------------------
%% Authentication circle

%% @doc Authenticate whether the client has access to the Broker.
-spec authenticate(context(), emqx_types:clientinfo()) ->
    {ok, emqx_types:clientinfo()}
    | {error, any()}.
authenticate(#{gwname := GwName}, ClientInfo0) ->
    ClientInfo = ClientInfo0#{zone => default},
    case emqx_access_control:authenticate(ClientInfo) of
        {ok, AuthResult} ->
            handle_auth_result(GwName, ClientInfo, AuthResult);
        {error, Reason} ->
            {error, Reason}
    end.

-spec connection_expire_interval(context(), emqx_types:clientinfo()) ->
    undefined | non_neg_integer().
connection_expire_interval(_Ctx, #{auth_expire_at := undefined}) ->
    undefined;
connection_expire_interval(_Ctx, #{auth_expire_at := ExpireAt}) ->
    max(0, ExpireAt - erlang:system_time(millisecond)).

%% @doc Register the session to the cluster.
%%
%%  This function should be called after the client has authenticated
%%  successfully so that the client can be managed in the cluster.
-spec open_session(
    context(),
    true | emqx_gateway_cm:open_mode(),
    emqx_types:clientinfo(),
    emqx_types:conninfo(),
    undefined
    | fun(
        (
            emqx_types:clientinfo(),
            emqx_types:conninfo()
        ) -> Session
    )
) ->
    {ok, #{
        session := Session,
        present := boolean(),
        pendings => list(),
        atom() => term()
    }}
    | {error, any()}.
open_session(Ctx, Mode, ClientInfo, ConnInfo, CreateSessionFun) ->
    open_session(
        Ctx,
        Mode,
        ClientInfo,
        ConnInfo,
        CreateSessionFun,
        emqx_session
    ).

%% Compatibility for existing gateway callers that use `true` for clean sessions.
open_session(Ctx, true, ClientInfo, ConnInfo, CreateSessionFun, SessionMod) ->
    open_session(Ctx, clean, ClientInfo, ConnInfo, CreateSessionFun, SessionMod);
open_session(
    _Ctx = #{gwname := GwName},
    Mode,
    ClientInfo,
    ConnInfo,
    CreateSessionFun,
    SessionMod
) ->
    emqx_gateway_cm:open_session(
        GwName,
        Mode,
        ClientInfo,
        ConnInfo,
        CreateSessionFun,
        SessionMod
    ).

-spec insert_channel_info(
    context(),
    emqx_types:clientid(),
    emqx_types:infos(),
    emqx_types:stats()
) -> ok.
insert_channel_info(_Ctx = #{gwname := GwName}, ClientId, Infos, Stats) ->
    emqx_gateway_cm:insert_channel_info(GwName, ClientId, Infos, Stats).

%% @doc Set the Channel Info to the ConnectionManager for this client
-spec set_chan_info(
    context(),
    emqx_types:clientid(),
    emqx_types:infos()
) -> boolean().
set_chan_info(_Ctx = #{gwname := GwName}, ClientId, Infos) ->
    emqx_gateway_cm:set_chan_info(GwName, ClientId, Infos).

-spec set_chan_stats(
    context(),
    emqx_types:clientid(),
    emqx_types:stats()
) -> boolean().
set_chan_stats(_Ctx = #{gwname := GwName}, ClientId, Stats) ->
    emqx_gateway_cm:set_chan_stats(GwName, ClientId, Stats).

-spec connection_closed(context(), emqx_types:clientid()) -> boolean().
connection_closed(_Ctx = #{gwname := GwName}, ClientId) ->
    emqx_gateway_cm:connection_closed(GwName, ClientId).

%%--------------------------------------------------------------------
%% Message circle

-spec authorize(
    context(),
    emqx_types:clientinfo(),
    emqx_types:pubsub(),
    emqx_types:topic() | emqx_types:share()
) ->
    allow | deny.
authorize(_Ctx, ClientInfo, Action, Topic) ->
    AuthzContext = emqx_authz_context:make(ClientInfo),
    RealTopic = emqx_topic:get_shared_real_topic(Topic),
    emqx_access_control:authorize(AuthzContext, Action, RealTopic).

-spec authorize_publish(
    context(),
    emqx_types:clientinfo(),
    emqx_types:message()
) -> {allow, emqx_types:message()} | deny | {error, term()}.
authorize_publish(_Ctx, ClientInfo, Msg) ->
    emqx_message_ingress:ingress_and_authorize(ClientInfo, Msg).

%%--------------------------------------------------------------------
%% Metrics & Stats

metrics_inc(_Ctx = #{metrics_tab := Tab}, Name) ->
    emqx_gateway_metrics:inc_tab(Tab, Name).

metrics_inc(_Ctx = #{metrics_tab := Tab}, Name, Oct) ->
    emqx_gateway_metrics:inc_tab(Tab, Name, Oct).

%%--------------------------------------------------------------------
%% Internal funcs
%%--------------------------------------------------------------------

eval_mountpoint(ClientInfo = #{mountpoint := undefined}) ->
    ClientInfo;
eval_mountpoint(ClientInfo = #{mountpoint := MountPoint}) ->
    MountPoint1 = emqx_mountpoint:replvar(MountPoint, ClientInfo),
    ClientInfo#{mountpoint := MountPoint1}.

handle_auth_result(GwName, ClientInfo, AuthResult0) ->
    AuthResult = maybe_drop_clientid_override(GwName, ClientInfo, AuthResult0),
    ClientInfo1 = merge_auth_result(ClientInfo, AuthResult),
    ClientInfo2 = #{mountpoint := MountPoint} = eval_mountpoint(ClientInfo1),
    case emqx_mountpoint:check(MountPoint) of
        ok ->
            {ok, ClientInfo2};
        {error, Reason} ->
            ?SLOG(warning, #{
                msg => "connection_refused_due_to_invalid_mountpoint",
                reason => Reason,
                gateway => GwName,
                clientid => maps:get(clientid, ClientInfo2, undefined),
                mountpoint => MountPoint
            }),
            {error, not_authorized}
    end.

maybe_drop_clientid_override(GwName, ClientInfo, AuthResult) ->
    case maps:take(clientid_override, AuthResult) of
        {ClientIdOverride, AuthResult1} ->
            ?SLOG(warning, #{
                msg => "gateway_authn_clientid_override_not_supported",
                gateway => GwName,
                clientid => maps:get(clientid, ClientInfo, undefined),
                clientid_override => ClientIdOverride
            }),
            AuthResult1;
        error ->
            AuthResult
    end.

merge_auth_result(ClientInfo, AuthResult0) when is_map(ClientInfo) andalso is_map(AuthResult0) ->
    IsSuperuser = maps:get(is_superuser, AuthResult0, false),
    ExpireAt = maps:get(expire_at, AuthResult0, undefined),
    AuthResult1 = maps:without([expire_at], AuthResult0),
    maps:merge(ClientInfo#{auth_expire_at => ExpireAt}, AuthResult1#{is_superuser => IsSuperuser}).
