%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_authn_test_lib).

-include("emqx_authn.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("stdlib/include/assert.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/asserts.hrl").

-compile(nowarn_export_all).
-compile(export_all).

-import(emqx_common_test_helpers, [on_exit/1]).

authenticator_example(Id) ->
    #{Id := #{value := Example}} = emqx_authn_api:authenticator_examples(),
    Example.

http_example() ->
    authenticator_example('password_based:http').

built_in_database_example() ->
    authenticator_example('password_based:built_in_database').

jwt_example() ->
    authenticator_example(jwt).

delete_authenticators(Path, Chain) ->
    case emqx_authn_chains:list_authenticators(Chain) of
        {error, _} ->
            ok;
        {ok, Authenticators} ->
            lists:foreach(
                fun(#{id := ID}) ->
                    emqx:update_config(
                        Path,
                        {delete_authenticator, Chain, ID},
                        #{rawconf_with_defaults => true}
                    )
                end,
                Authenticators
            )
    end.

delete_config(ID) ->
    {ok, _} =
        emqx:update_config(
            [authentication],
            {delete_authenticator, ?GLOBAL, ID},
            #{rawconf_with_defaults => false}
        ).

client_ssl_cert_opts() ->
    Dir = code:lib_dir(emqx_auth),
    #{
        <<"keyfile">> => filename:join([Dir, <<"test/data/certs">>, <<"client.key">>]),
        <<"certfile">> => filename:join([Dir, <<"test/data/certs">>, <<"client.crt">>]),
        <<"cacertfile">> => filename:join([Dir, <<"test/data/certs">>, <<"ca.crt">>])
    }.

register_fake_providers(ProviderTypes) ->
    %% The fake provider implements add_user/2 — declare that here so
    %% emqx_authn_chains dispatches optional callbacks instead of returning
    %% {error, unsupported_operation}.
    Providers = [
        {ProviderType, emqx_authn_fake_provider, #{support_user_operations => true}}
     || ProviderType <- ProviderTypes
    ],
    emqx_authn_chains:register_providers(Providers).

deregister_providers() ->
    ProviderTypes = maps:keys(emqx_authn_chains:get_providers()),
    emqx_authn_chains:deregister_providers(ProviderTypes).

enable_node_cache(Enable) ->
    {ok, _} = emqx:update_config(
        [authentication_settings, node_cache],
        #{<<"enable">> => Enable}
    ),
    emqx_auth_cache:reset(?AUTHN_CACHE),
    ok.

with_security_profiles(Case, Fun) ->
    Profiles =
        case Case of
            #{security_profile := Profile} -> [Profile];
            #{} -> [legacy, hardened]
        end,
    lists:foreach(
        fun(Profile) ->
            ct:pal("table case security profile: ~p", [Profile]),
            Fun(Case#{security_profile => Profile})
        end,
        Profiles
    ).

add_permissive_builtin_authenticator(Path, Chain, Username, Password) ->
    Config = #{
        <<"mechanism">> => <<"password_based">>,
        <<"backend">> => <<"built_in_database">>,
        <<"password_hash_algorithm">> => #{
            <<"name">> => <<"plain">>,
            <<"salt_position">> => <<"disable">>
        }
    },
    {ok, _} = emqx:update_config(Path, {create_authenticator, Chain, Config}),
    {ok, _} = emqx_authn_chains:add_user(
        Chain,
        <<"password_based:built_in_database">>,
        #{user_id => Username, password => Password}
    ),
    ok.

-doc """
Checks that, if an authentication backend returns the `clientid_override` attribute, it's
used to override.
""".
t_clientid_override(TCConfig, Opts) when is_list(TCConfig) ->
    #{
        mk_config_fn := MkConfigFn,
        overridden_clientid := OverriddenClientId
    } = Opts,
    PostConfigFn = maps:get(post_config_fn, Opts, fun() -> ok end),
    ClientOpts = maps:get(client_opts, Opts, #{}),
    Config = MkConfigFn(),
    on_exit(fun() -> _ = emqx_authn_test_lib:delete_authenticators([?CONF_NS_ATOM], ?GLOBAL) end),
    {ok, _} = emqx:update_config(
        [?CONF_NS_ATOM],
        {create_authenticator, ?GLOBAL, Config}
    ),
    PostConfigFn(),
    OriginalClientId = <<"original_clientid">>,
    {ok, C} = emqtt:start_link(ClientOpts#{clientid => OriginalClientId}),
    {ok, _} = emqtt:connect(C),
    %% We use the clientid override internally.
    ?assertMatch([OverriddenClientId], emqx_cm:all_client_ids()),
    %% We don't return `'Assigned-Client-Identifier'` in `CONNACK` properties because the
    %% client did not specify an empty clientid.
    ?assertMatch(OriginalClientId, proplists:get_value(clientid, emqtt:info(C))),
    ok = emqtt:stop(C),
    ok.

-doc """
Checks that, if an authentication backend returns the `zone_override` attribute, it's
used to override the listener's zone.
""".
t_zone_override(TCConfig, Opts) when is_list(TCConfig) ->
    #{
        mk_config_fn := MkConfigFn,
        overridden_zone := OverriddenZone
    } = Opts,
    PostConfigFn = maps:get(post_config_fn, Opts, fun() -> ok end),
    ClientOpts = maps:get(client_opts, Opts, #{proto_ver => v5}),
    Config = MkConfigFn(),
    OldZoneConfig = emqx_config:get_raw([zones]),
    NewZoneConfig = OldZoneConfig#{atom_to_binary(OverriddenZone) => #{}},
    {ok, _} = emqx:update_config([zones], NewZoneConfig),
    on_exit(fun() ->
        _ = emqx_authn_test_lib:delete_authenticators([?CONF_NS_ATOM], ?GLOBAL),
        {ok, _} = emqx:update_config([zones], OldZoneConfig)
    end),
    {ok, _} = emqx:update_config(
        [?CONF_NS_ATOM],
        {create_authenticator, ?GLOBAL, Config}
    ),
    PostConfigFn(),
    {ok, C} = emqtt:start_link(ClientOpts),
    ConnFn = maps:get(conn_fn, Opts, fun emqtt:connect/1),
    {ok, _} = ConnFn(C),
    %% We use the zone override internally.
    ?assertEqual(OverriddenZone, emqx_cth_broker:connection_info({channel, zone}, C)),
    ?assertEqual(OverriddenZone, emqx_cth_broker:connection_info(zone, C)),
    %% Smoke test: subscribe and publish simple payload
    SubQoS = maps:get(sub_qos, Opts, 0),
    ?assertMatch({ok, _, [RC]} when RC =< 16#02, emqtt:subscribe(C, <<"t">>, SubQoS)),
    {ok, _} = emqtt:publish(C, <<"t">>, <<"hey">>, [{qos, 1}]),
    ?assertReceive({publish, #{payload := <<"hey">>}}),
    ok = emqtt:stop(C),
    ok.

emqx_appspec() ->
    emqx_appspec(#{}).

emqx_appspec(AppSpec) ->
    Config = emqx_utils_maps:deep_merge(
        emqx_cth_suite:emqx_config_authn(true),
        emqx_cth_suite:emqx_config_authz(allow)
    ),
    emqx_cth_suite:merge_appspec(#{config => Config}, AppSpec).

scram_client_callbacks(Username, Password) ->
    Method = <<"SCRAM-SHA-512">>,
    First = sasl_auth_scram:client_first_message(Username),
    Props = #{'Authentication-Method' => Method},
    Init = fun() -> {Props#{'Authentication-Data' => First}, #{}} end,
    Handle = fun(_, continue_authentication, #{'Authentication-Data' := Challenge}) ->
        {continue, Proof, _} = sasl_auth_scram:check_server_first_message(Challenge, #{
            client_first_message => First, password => Password, algorithm => sha512
        }),
        {continue, {?RC_CONTINUE_AUTHENTICATION, Props#{'Authentication-Data' => Proof}}, #{}}
    end,
    #{init => {Init, []}, handle_auth => Handle}.

assert_channel_username(ClientId, Username) ->
    #{clientinfo := ClientInfo, conninfo := Stored} = emqx_cm:get_chan_info(ClientId),
    ?assertMatch(#{username := Username}, ClientInfo),
    ConnInfo = emqx_channel:restore_derivable_conninfo_fields(Stored, ClientInfo),
    ?assertMatch(#{username := Username}, ConnInfo).

assert_authn_username_mismatch(AuthenticatorId, Callbacks) ->
    Hook = 'client.check_authn_complete',
    ClientId = <<"username-mismatch-test">>,
    ok = emqx_hooks:add(Hook, {?MODULE, record_authn_result, [ClientId, self()]}, ?HP_HIGHEST),
    on_exit(fun() -> emqx_hooks:del(Hook, {?MODULE, record_authn_result}) end),
    MetricsId = emqx_authn_chains:metrics_id(?GLOBAL, AuthenticatorId),
    Counters = fun() -> emqx_metrics_worker:get_counters(authn_metrics, MetricsId) end,
    #{success := ProviderSuccess, failed := ProviderFailed} = Counters(),
    Success = emqx_metrics:val_global('authentication.success'),
    Failure = emqx_metrics:val_global('authentication.failure'),
    {ok, Client} = emqtt:start_link(#{
        proto_ver => v5,
        clientid => ClientId,
        username => <<"different-connect-name">>,
        custom_auth_callbacks => Callbacks
    }),
    unlink(Client),
    try
        ?assertMatch({error, {not_authorized, _}}, emqtt:connect(Client)),
        ?assertReceive({authn_complete, enhanced_auth_username_mismatch}),
        ?assertNotReceive({authn_complete, _}, 0),
        ?assertEqual(Success, emqx_metrics:val_global('authentication.success')),
        ?assertEqual(Failure + 1, emqx_metrics:val_global('authentication.failure')),
        ExpectedFailures = ProviderFailed + 1,
        ?assertMatch(#{success := ProviderSuccess, failed := ExpectedFailures}, Counters())
    after
        catch emqtt:stop(Client)
    end.

record_authn_result(#{clientid := ClientId}, #{reason_code := Reason}, ClientId, Pid) ->
    Pid ! {authn_complete, Reason},
    ok;
record_authn_result(_, _, _, _) ->
    ok.
