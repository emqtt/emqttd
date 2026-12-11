%%--------------------------------------------------------------------
%% Copyright (c) 2022-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_gateway_ctx_SUITE).

-include_lib("eunit/include/eunit.hrl").

-compile(export_all).
-compile(nowarn_export_all).

%%--------------------------------------------------------------------
%% setups
%%--------------------------------------------------------------------

all() -> emqx_common_test_helpers:all(?MODULE).

init_per_suite(Conf) ->
    emqx_gateway_test_utils:load_all_gateway_apps(),
    ok = meck:new(emqx_access_control, [passthrough, no_history, no_link]),
    ok = meck:expect(
        emqx_access_control,
        authenticate,
        fun
            (#{clientid := bad_client}) ->
                {error, bad_username_or_password};
            (#{clientid := admin}) ->
                {ok, #{is_superuser => true}};
            (#{clientid := <<"original-clientid">>}) ->
                {ok, #{clientid_override => <<"overridden-clientid">>}};
            (#{clientid := <<"client-with-auth-attrs">>}) ->
                {ok, #{client_attrs => #{<<"tenant">> => <<"tenant-1">>}}};
            (#{clientid := <<"client-with-wildcard-attr">>}) ->
                {ok, #{client_attrs => #{<<"tenant">> => <<"+">>}}};
            (#{clientid := <<"client-with-password">>, password := <<"pw">>}) ->
                {ok, #{}};
            (#{clientid := <<"client-with-password">>}) ->
                {error, bad_username_or_password};
            (_) ->
                {ok, #{}}
        end
    ),
    Conf.

end_per_suite(_Conf) ->
    meck:unload(emqx_access_control),
    ok.

%%--------------------------------------------------------------------
%% cases
%%--------------------------------------------------------------------

t_authenticate(_) ->
    Ctx = #{gwname => mqttsn, cm => self()},
    Info1 = #{
        mountpoint => undefined,
        clientid => <<"user1">>
    },
    NInfo1 = default_result(Info1),
    ?assertMatch({ok, NInfo1}, emqx_gateway_ctx:authenticate(Ctx, Info1)),

    Info2 = #{
        mountpoint => <<"mqttsn/${clientid}/">>,
        clientid => <<"user1">>
    },
    NInfo2 = default_result(Info2#{mountpoint => <<"mqttsn/user1/">>}),
    ?assertMatch({ok, NInfo2}, emqx_gateway_ctx:authenticate(Ctx, Info2)),

    Info3 = #{
        mountpoint => <<"mqttsn/${clientid}/">>,
        clientid => bad_client
    },
    {error, bad_username_or_password} =
        emqx_gateway_ctx:authenticate(Ctx, Info3),

    Info4 = #{
        mountpoint => undefined,
        clientid => admin
    },
    ?assertMatch({ok, #{is_superuser := true}}, emqx_gateway_ctx:authenticate(Ctx, Info4)),
    ok.

-doc """
The authentication provider receives the password, and the returned client
info does not contain it.
""".
t_password_dropped_after_authn(_) ->
    Ctx = #{gwname => mqttsn, cm => self()},
    Info = #{
        mountpoint => undefined,
        clientid => <<"client-with-password">>,
        password => <<"pw">>
    },
    {ok, NInfo} = emqx_gateway_ctx:authenticate(Ctx, Info),
    ?assertEqual(default_result(maps:remove(password, Info)), NInfo),
    ok.

t_clientid_override_ignored(_) ->
    Ctx = #{gwname => mqttsn, cm => self()},
    Info = #{
        mountpoint => <<"mqttsn/${clientid}/">>,
        clientid => <<"original-clientid">>
    },
    Reports = emqx_cth_log_capture:capture(warning, fun() ->
        {ok, NInfo} = emqx_gateway_ctx:authenticate(Ctx, Info),
        ?assertEqual(<<"original-clientid">>, maps:get(clientid, NInfo)),
        ?assertEqual(<<"mqttsn/original-clientid/">>, maps:get(mountpoint, NInfo)),
        ?assertEqual(false, maps:is_key(clientid_override, NInfo))
    end),
    ?assertMatch(
        [
            #{
                msg := "gateway_authn_clientid_override_not_supported",
                gateway := mqttsn,
                clientid := <<"original-clientid">>,
                clientid_override := <<"overridden-clientid">>
            }
        ],
        Reports
    ),
    ok.

t_mountpoint_after_authn(_) ->
    Ctx = #{gwname => mqttsn, cm => self()},
    Info = #{
        mountpoint => <<"mqttsn/${client_attrs.tenant}/${clientid}/">>,
        clientid => <<"client-with-auth-attrs">>
    },
    ?assertMatch(
        {ok, #{
            clientid := <<"client-with-auth-attrs">>,
            mountpoint := <<"mqttsn/tenant-1/client-with-auth-attrs/">>
        }},
        emqx_gateway_ctx:authenticate(Ctx, Info)
    ),
    ok.

-doc "A client whose rendered mountpoint has `+` or `#` fails to authenticate.".
t_mountpoint_wildcard_level_refused(_) ->
    Ctx = #{gwname => mqttsn, cm => self()},
    Refuse = fun(ClientId) ->
        Info = #{mountpoint => <<"mqttsn/${clientid}/">>, clientid => ClientId},
        emqx_gateway_ctx:authenticate(Ctx, Info)
    end,
    Reports = emqx_cth_log_capture:capture(warning, fun() ->
        ?assertEqual({error, not_authorized}, Refuse(<<"+">>)),
        ?assertEqual({error, not_authorized}, Refuse(<<"#">>))
    end),
    ?assertMatch(
        [
            #{
                msg := "connection_refused_due_to_invalid_mountpoint",
                gateway := mqttsn,
                clientid := <<"+">>,
                mountpoint := <<"mqttsn/+/">>
            },
            #{clientid := <<"#">>, mountpoint := <<"mqttsn/#/">>}
        ],
        Reports
    ),
    ?assertEqual({error, not_authorized}, Refuse(<<"a#b">>)),
    ?assertEqual({error, not_authorized}, Refuse(<<"a+b">>)),
    ?assertMatch({ok, #{mountpoint := <<"mqttsn/a-b/">>}}, Refuse(<<"a-b">>)),
    %% a value from the authentication result is checked too
    Info = #{
        mountpoint => <<"mqttsn/${client_attrs.tenant}/">>,
        clientid => <<"client-with-wildcard-attr">>
    },
    ?assertEqual({error, not_authorized}, emqx_gateway_ctx:authenticate(Ctx, Info)),
    ok.

default_result(Info) -> Info#{zone => default, is_superuser => false, auth_expire_at => undefined}.
