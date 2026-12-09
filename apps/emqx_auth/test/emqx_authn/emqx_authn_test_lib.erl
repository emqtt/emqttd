%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(emqx_authn_test_lib).

-include("emqx_authn.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx/include/asserts.hrl").
-include_lib("stdlib/include/assert.hrl").

-compile(nowarn_export_all).
-compile(export_all).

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
    Dir = code:lib_dir(emqx_auth, test),
    #{
        <<"keyfile">> => filename:join([Dir, <<"data/certs">>, <<"client.key">>]),
        <<"certfile">> => filename:join([Dir, <<"data/certs">>, <<"client.crt">>]),
        <<"cacertfile">> => filename:join([Dir, <<"data/certs">>, <<"ca.crt">>])
    }.

register_fake_providers(ProviderTypes) ->
    Providers = [
        {ProviderType, emqx_authn_fake_provider}
     || ProviderType <- ProviderTypes
    ],
    emqx_authn_chains:register_providers(Providers).

deregister_providers() ->
    ProviderTypes = maps:keys(emqx_authn_chains:get_providers()),
    emqx_authn_chains:deregister_providers(ProviderTypes).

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

assert_authn_username_mismatch(AuthenticatorId, Callbacks) ->
    Hook = 'client.check_authn_complete',
    ClientId = <<"username-mismatch-test">>,
    ok = emqx_hooks:add(Hook, {?MODULE, record_authn_result, [ClientId, self()]}, ?HP_HIGHEST),
    MetricsId = emqx_authn_chains:metrics_id(?GLOBAL, AuthenticatorId),
    Counters = fun() -> emqx_metrics_worker:get_counters(authn_metrics, MetricsId) end,
    #{success := ProviderSuccess, failed := ProviderFailed} = Counters(),
    Success = emqx_metrics:val('authentication.success'),
    Failure = emqx_metrics:val('authentication.failure'),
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
        ?assertEqual(Success, emqx_metrics:val('authentication.success')),
        ?assertEqual(Failure + 1, emqx_metrics:val('authentication.failure')),
        ExpectedFailures = ProviderFailed + 1,
        ?assertMatch(#{success := ProviderSuccess, failed := ExpectedFailures}, Counters())
    after
        emqx_hooks:del(Hook, {?MODULE, record_authn_result}),
        catch emqtt:stop(Client)
    end.

record_authn_result(#{clientid := ClientId}, #{reason_code := Reason}, ClientId, Pid) ->
    Pid ! {authn_complete, Reason},
    ok;
record_authn_result(_, _, _, _) ->
    ok.
