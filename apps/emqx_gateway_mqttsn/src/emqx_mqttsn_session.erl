%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_mqttsn_session).

-include_lib("emqx/include/emqx_mqtt.hrl").

-export([registry/1, set_registry/2]).

-export([
    init/2,
    info/1,
    info/2,
    stats/1
]).

-export([
    publish/4,
    subscribe/4,
    unsubscribe/4,
    puback/3,
    pubrec/3,
    pubrel/3,
    pubcomp/3
]).

-export([
    replay/2,
    deliver/3,
    handle_timeout/3,
    obtain_next_pkt_id/1,
    takeover/1,
    resume/2,
    resume/3,
    export/1,
    import/2,
    disconnect/2,
    enqueue/3
]).

-export_type([
    session/0,
    exported/0
]).

-type session() :: #{
    registry := emqx_mqttsn_registry:registry(),
    session := emqx_session_mem:session()
}.

-type exported() :: #{
    registry := emqx_mqttsn_registry:registry(),
    session := emqx_session_mem:exported()
}.

init(ClientInfo, MaybeWillMsg) ->
    ConnInfo = #{receive_maximum => 1, expiry_interval => 0},
    #{
        registry => emqx_mqttsn_registry:init(),
        session => emqx_session_mem:create(ClientInfo, ConnInfo, MaybeWillMsg)
    }.

registry(#{registry := Registry}) ->
    Registry.

set_registry(Registry, Session) ->
    Session#{registry := Registry}.

info(#{session := Session}) ->
    emqx_session:info(Session).

info(Key, #{session := Session}) ->
    emqx_session:info(Key, Session).

stats(#{session := Session}) ->
    %% The gateway keeps the session attributes among the stats, where the
    %% MQTT channel caches them in the channel info map.
    Attrs = [durable, subscriptions_max, awaiting_rel_max, inflight_max, mqueue_max, next_pkt_id],
    emqx_session:info(Attrs, Session) ++ emqx_session:stats(Session).

puback(ClientInfo, MsgId, Session = #{session := S}) ->
    wrap_result(emqx_session:puback(ClientInfo, MsgId, ?RC_SUCCESS, [], S), Session).

pubrec(ClientInfo, MsgId, Session = #{session := S}) ->
    wrap_result(emqx_session:pubrec(ClientInfo, MsgId, S), Session).

pubrel(ClientInfo, MsgId, Session = #{session := S}) ->
    wrap_result(emqx_session:pubrel(ClientInfo, MsgId, S), Session).

pubcomp(ClientInfo, MsgId, Session = #{session := S}) ->
    wrap_result(emqx_session:pubcomp(ClientInfo, MsgId, ?RC_SUCCESS, [], S), Session).

publish(ClientInfo, MsgId, Msg, Session = #{session := S}) ->
    wrap_result(emqx_session:publish(ClientInfo, MsgId, Msg, S), Session).

subscribe(ClientInfo, Topic, SubOpts, Session = #{session := S}) ->
    wrap_result(emqx_session:subscribe(ClientInfo, Topic, SubOpts, S), Session).

unsubscribe(ClientInfo, Topic, SubOpts, Session = #{session := S}) ->
    wrap_result(emqx_session:unsubscribe(ClientInfo, Topic, SubOpts, S), Session).

deliver(ClientInfo, Delivers, Session = #{session := S}) ->
    wrap_result(emqx_session:deliver(ClientInfo, Delivers, [], S), Session).

handle_timeout(ClientInfo, Name, Session = #{session := S}) ->
    wrap_result(emqx_session:handle_timeout(ClientInfo, Name, [], S), Session).

obtain_next_pkt_id(Session = #{session := Sess}) ->
    {Id, Sess1} = emqx_session_mem:obtain_next_pkt_id(Sess),
    {Id, Session#{session := Sess1}}.

takeover(_Session = #{session := Sess}) ->
    emqx_session_mem:takeover(Sess).

-spec resume(emqx_types:clientinfo(), exported()) -> session().
resume(ClientInfo, Exported) ->
    Session = #{session := S} = import(ClientInfo, Exported),
    Session#{session := emqx_session_mem:resume(ClientInfo, S)}.

-doc "Restore the sleeping session and its association metadata.".
-spec resume(emqx_types:clientinfo(), emqx_types:conninfo(), map()) -> map().
resume(ClientInfo = #{clientid := ClientId}, ConnInfo, #{
    session := Exported,
    clientinfo := OldClientInfo = #{clientid := ClientId},
    conninfo := OldConnInfo = #{},
    asleep_timer_duration := SleepDuration
}) when is_integer(SleepDuration) andalso SleepDuration > 0 ->
    ResumeClientInfo = resume_clientinfo(ClientInfo, OldClientInfo),
    #{
        session => ?MODULE:resume(ResumeClientInfo, Exported),
        clientinfo => ResumeClientInfo,
        conninfo => maps:merge(OldConnInfo, ConnInfo),
        asleep_timer_duration => SleepDuration
    };
resume(_ClientInfo, _ConnInfo, _Data) ->
    error(malformed_takeover_reply).

-spec export(session()) -> exported().
export(#{registry := Registry, session := Sess}) ->
    #{
        registry => Registry,
        session => emqx_session_mem:export(Sess)
    }.

-spec import(emqx_types:clientinfo(), exported()) -> session().
import(ClientInfo, #{registry := Registry, session := Exported}) ->
    #{
        registry => Registry,
        session => emqx_session_mem:import(
            ClientInfo,
            #{receive_maximum => 1},
            Exported
        )
    }.

disconnect(ConnInfo, Session = #{session := S}) ->
    wrap_result(emqx_session_mem:disconnect(S, ConnInfo), Session).

-spec resume_clientinfo(
    emqx_types:clientinfo(),
    emqx_types:clientinfo()
) -> emqx_types:clientinfo().
resume_clientinfo(NewClientInfo, OldClientInfo) ->
    %% Keep session-scoped authorization and topic namespace attributes from
    %% the authenticated session; transport-specific fields come from the new
    %% association.
    PreservedKeys = [
        username,
        password,
        auth_result,
        auth_expire_at,
        is_superuser,
        mountpoint,
        dn,
        cn,
        client_attrs,
        acl
    ],
    maps:merge(NewClientInfo, maps:with(PreservedKeys, OldClientInfo)).

replay(ClientInfo, Session = #{session := S}) ->
    wrap_result(emqx_session_mem:replay(ClientInfo, S), Session).

enqueue(ClientInfo, Delivers, Session = #{session := Sess}) ->
    Msgs = emqx_session:enrich_delivers(ClientInfo, Delivers, Sess),
    Session#{session := emqx_session_mem:enqueue(ClientInfo, Msgs, Sess)}.

%%--------------------------------------------------------------------
%% internal funcs

%% for subscribe / unsubscribe / pubrel
wrap_result({ok, S}, Session) ->
    {ok, Session#{session := S}};
%% for publish / pubrec / pubcomp / deliver
wrap_result({OkEffects, ResultReplies, S}, Session) ->
    {OkEffects, ResultReplies, Session#{session := S}};
%% for puback / handle_timeout
wrap_result({OkEffects, Msgs, Replies, S}, Session) ->
    {OkEffects, Msgs, Replies, Session#{session := S}};
%% for any errors
wrap_result({error, Reason}, _Session) ->
    {error, Reason}.
