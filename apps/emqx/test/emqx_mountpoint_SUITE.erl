%%--------------------------------------------------------------------
%% Copyright (c) 2018-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_mountpoint_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-import(
    emqx_mountpoint,
    [
        mount/2,
        unmount/2,
        replvar/2,
        check/1
    ]
).

-include_lib("emqx/include/emqx.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("eunit/include/eunit.hrl").

all() -> emqx_common_test_helpers:all(?MODULE).

t_mount(_) ->
    Msg = emqx_message:make(<<"clientid">>, <<"topic">>, <<"payload">>),
    TopicFilters = [{<<"topic">>, #{qos => 2}}],
    ?assertEqual(<<"topic">>, mount(undefined, <<"topic">>)),
    ?assertEqual(Msg, mount(undefined, Msg)),
    ?assertEqual(TopicFilters, mount(undefined, TopicFilters)),
    ?assertEqual(
        <<"device/1/topic">>,
        mount(<<"device/1/">>, <<"topic">>)
    ),
    ?assertEqual(
        Msg#message{topic = <<"device/1/topic">>, extra = #{mountpoint => <<"device/1/">>}},
        mount(<<"device/1/">>, Msg)
    ),
    ?assertEqual(
        [{<<"device/1/topic">>, #{qos => 2}}],
        mount(<<"device/1/">>, TopicFilters)
    ).

t_mount_share(_) ->
    T = {TopicFilter, Opts} = emqx_topic:parse(<<"$share/group/topic">>),
    TopicFilters = [T],
    ?assertEqual(TopicFilter, #share{group = <<"group">>, topic = <<"topic">>}),

    ?assertEqual(
        TopicFilter,
        mount(undefined, TopicFilter)
    ),
    ?assertEqual(
        #share{group = <<"group">>, topic = <<"device/1/topic">>},
        mount(<<"device/1/">>, TopicFilter)
    ),
    ?assertEqual(
        [{#share{group = <<"group">>, topic = <<"device/1/topic">>}, Opts}],
        mount(<<"device/1/">>, TopicFilters)
    ).

t_unmount(_) ->
    Msg = emqx_message:make(<<"clientid">>, <<"device/1/topic">>, <<"payload">>),
    ?assertEqual(<<"topic">>, unmount(undefined, <<"topic">>)),
    ?assertEqual(Msg, unmount(undefined, Msg)),
    ?assertEqual(<<"topic">>, unmount(<<"device/1/">>, <<"device/1/topic">>)),
    ?assertEqual(Msg#message{topic = <<"topic">>}, unmount(<<"device/1/">>, Msg)),
    ?assertEqual(<<"device/1/topic">>, unmount(<<"device/2/">>, <<"device/1/topic">>)),
    ?assertEqual(Msg#message{topic = <<"device/1/topic">>}, unmount(<<"device/2/">>, Msg)).

t_unmount_share(_) ->
    {TopicFilter, _Opts} = emqx_topic:parse(<<"$share/group/topic">>),
    MountedTopicFilter = #share{group = <<"group">>, topic = <<"device/1/topic">>},

    ?assertEqual(TopicFilter, #share{group = <<"group">>, topic = <<"topic">>}),

    ?assertEqual(
        TopicFilter,
        unmount(undefined, TopicFilter)
    ),
    ?assertEqual(
        #share{group = <<"group">>, topic = <<"topic">>},
        unmount(<<"device/1/">>, MountedTopicFilter)
    ).

-doc "A mountpoint that is not a valid topic name fails the check.".
t_check(_) ->
    lists:foreach(
        fun(MountPoint) ->
            ?assertMatch({error, _}, check(MountPoint), MountPoint)
        end,
        [
            <<"+/">>,
            <<"#/">>,
            <<"a/+/">>,
            <<"a/#/b/">>,
            <<"a/+">>,
            <<"+">>,
            <<"#">>,
            <<"a#b/">>,
            <<"a/b#">>,
            <<"#a/">>,
            <<"a+b/">>,
            <<"a/b+">>,
            <<"+a/">>,
            <<"a", 0, "b/">>,
            replvar(<<"t/${clientid}/">>, #{clientid => <<255, $a>>})
        ]
    ),
    lists:foreach(
        fun(MountPoint) ->
            ?assertEqual(ok, check(MountPoint), MountPoint)
        end,
        [undefined, <<>>, <<"a/b/">>, <<"prefix">>, <<"/">>, <<"a b/">>, <<"a@example.com/">>]
    ).

t_replvar(_) ->
    ?assertEqual(undefined, replvar(undefined, #{})),
    ?assertEqual(
        <<"mount/user/clientid/">>,
        replvar(
            <<"mount/${username}/${clientid}/">>,
            #{
                clientid => <<"clientid">>,
                username => <<"user">>
            }
        )
    ),
    ?assertEqual(
        <<"mount/${username}/clientid/">>,
        replvar(
            <<"mount/${username}/${clientid}/">>,
            #{
                clientid => <<"clientid">>,
                username => undefined
            }
        )
    ),
    ?assertEqual(
        <<"mount/g1/clientid/">>,
        replvar(
            <<"mount/${client_attrs.group}/${clientid}/">>,
            #{
                clientid => <<"clientid">>,
                client_attrs => #{<<"group">> => <<"g1">>}
            }
        )
    ),
    ?assertEqual(
        <<"mount/${client_attrs.group}/clientid/">>,
        replvar(
            <<"mount/${client_attrs.group}/${clientid}/">>,
            #{
                clientid => <<"clientid">>
            }
        )
    ),
    ?assertEqual(
        <<"mount/${not.allowed}/clientid/">>,
        replvar(
            <<"mount/${not.allowed}/${clientid}/">>,
            #{
                clientid => <<"clientid">>
            }
        )
    ),
    ?assertEqual(
        <<"mount/default">>,
        replvar(
            <<"mount/${zone}">>,
            #{
                zone => default
            }
        )
    ).
