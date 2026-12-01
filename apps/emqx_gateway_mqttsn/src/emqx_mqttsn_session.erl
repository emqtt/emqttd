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
    resume_clientinfo/2,
    enqueue/3
]).

-type session() :: #{
    registry := emqx_mqttsn_registry:registry(),
    session := emqx_session:session()
}.

-export_type([session/0]).

init(ClientInfo, MaybeWillMsg) ->
    ConnInfo = #{receive_maximum => 1, expiry_interval => 0},
    SessionConf = emqx_session:get_session_conf(ClientInfo),
    #{
        registry => emqx_mqttsn_registry:init(),
        session => emqx_session_mem:create(ClientInfo, ConnInfo, MaybeWillMsg, SessionConf)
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
    emqx_session:stats(Session).

puback(ClientInfo, MsgId, Session) ->
    with_sess(?FUNCTION_NAME, [ClientInfo, MsgId, ?RC_SUCCESS], Session).

pubrec(ClientInfo, MsgId, Session) ->
    with_sess(?FUNCTION_NAME, [ClientInfo, MsgId], Session).

pubrel(ClientInfo, MsgId, Session) ->
    with_sess(?FUNCTION_NAME, [ClientInfo, MsgId], Session).

pubcomp(ClientInfo, MsgId, Session) ->
    with_sess(?FUNCTION_NAME, [ClientInfo, MsgId, ?RC_SUCCESS], Session).

publish(ClientInfo, MsgId, Msg, Session) ->
    with_sess(?FUNCTION_NAME, [ClientInfo, MsgId, Msg], Session).

subscribe(ClientInfo, Topic, SubOpts, Session) ->
    with_sess(?FUNCTION_NAME, [ClientInfo, Topic, SubOpts], Session).

unsubscribe(ClientInfo, Topic, SubOpts, Session) ->
    with_sess(?FUNCTION_NAME, [ClientInfo, Topic, SubOpts], Session).

deliver(ClientInfo, Delivers, Session) ->
    with_sess(?FUNCTION_NAME, [ClientInfo, Delivers], Session).

handle_timeout(ClientInfo, Name, Session) ->
    with_sess(?FUNCTION_NAME, [ClientInfo, Name], Session).

obtain_next_pkt_id(Session = #{session := Sess}) ->
    {Id, Sess1} = emqx_session_mem:obtain_next_pkt_id(Sess),
    {Id, Session#{session := Sess1}}.

takeover(_Session = #{session := Sess}) ->
    emqx_session_mem:takeover(Sess).

resume(ClientInfo, Session = #{session := Sess}) ->
    Session#{session := emqx_session_mem:resume(ClientInfo, Sess)}.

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

replay(ClientInfo, Session = #{session := Sess}) ->
    {ok, Replies, NSess} = emqx_session_mem:replay(ClientInfo, Sess),
    {ok, Replies, Session#{session := NSess}}.

enqueue(ClientInfo, Delivers, Session = #{session := Sess}) ->
    Msgs = emqx_session:enrich_delivers(ClientInfo, Delivers, Sess),
    Session#{session := emqx_session_mem:enqueue(ClientInfo, Msgs, Sess)}.

%%--------------------------------------------------------------------
%% internal funcs

with_sess(Fun, Args, Session = #{session := Sess}) ->
    case apply(emqx_session, Fun, Args ++ [Sess]) of
        %% for subscribe / unsubscribe / pubrel
        {ok, Sess1} ->
            {ok, Session#{session := Sess1}};
        %% for publish / pubrec / pubcomp / deliver
        {ok, ResultReplies, Sess1} ->
            {ok, ResultReplies, Session#{session := Sess1}};
        %% for puback / handle_timeout
        {ok, Msgs, Replies, Sess1} ->
            {ok, Msgs, Replies, Session#{session := Sess1}};
        %% for any errors
        {error, Reason} ->
            {error, Reason}
    end.
