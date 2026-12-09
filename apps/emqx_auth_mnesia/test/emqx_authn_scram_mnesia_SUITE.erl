%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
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

-module(emqx_authn_scram_mnesia_SUITE).

-compile(export_all).
-compile(nowarn_export_all).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").

-include_lib("emqx/include/emqx_mqtt.hrl").
-include_lib("emqx_auth/include/emqx_authn.hrl").

-define(PATH, [authentication]).

-define(USER_MAP, #{
    user_id := _,
    is_superuser := _
}).

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(Config) ->
    MqttConfig =
        "mqtt.peer_cert_as_username = cn\n"
        "listeners.ssl.default.ssl_options.verify = verify_peer",
    Apps = emqx_cth_suite:start(
        [{emqx, MqttConfig}, {emqx_conf, MqttConfig}, emqx_auth, emqx_auth_mnesia], #{
            work_dir => ?config(priv_dir, Config)
        }
    ),
    IdleTimeout = emqx_config:get([mqtt, idle_timeout]),
    [{apps, Apps}, {idle_timeout, IdleTimeout} | Config].

end_per_suite(Config) ->
    ok = emqx_config:put([mqtt, idle_timeout], ?config(idle_timeout, Config)),
    ok = emqx_cth_suite:stop(?config(apps, Config)),
    ok.

init_per_testcase(_Case, Config) ->
    mria:clear_table(emqx_authn_scram_mnesia),
    emqx_authn_test_lib:delete_authenticators(
        [authentication],
        ?GLOBAL
    ),
    Config.

end_per_testcase(_Case, Config) ->
    Config.

%%------------------------------------------------------------------------------
%% Tests
%%------------------------------------------------------------------------------

t_create(_Config) ->
    ValidConfig = #{
        <<"mechanism">> => <<"scram">>,
        <<"backend">> => <<"built_in_database">>,
        <<"algorithm">> => <<"sha512">>,
        <<"iteration_count">> => <<"4096">>
    },

    {ok, _} = emqx:update_config(
        ?PATH,
        {create_authenticator, ?GLOBAL, ValidConfig}
    ),

    {ok, [#{provider := emqx_authn_scram_mnesia}]} =
        emqx_authn_chains:list_authenticators(?GLOBAL).

t_create_invalid(_Config) ->
    InvalidConfig = #{
        <<"mechanism">> => <<"scram">>,
        <<"backend">> => <<"built_in_database">>,
        <<"algorithm">> => <<"sha271828">>,
        <<"iteration_count">> => <<"4096">>
    },

    {error, _} = emqx:update_config(
        ?PATH,
        {create_authenticator, ?GLOBAL, InvalidConfig}
    ),

    ?assertEqual(
        {error, {not_found, {chain, ?GLOBAL}}},
        emqx_authn_chains:list_authenticators(?GLOBAL)
    ).

t_authenticate(_Config) ->
    Algorithm = sha512,
    Username = <<"u">>,
    Password = <<"p">>,

    init_auth(Username, Password, Algorithm),

    ok = emqx_config:put([mqtt, idle_timeout], 500),

    {ok, Pid} = emqx_authn_mqtt_test_client:start_link("127.0.0.1", 1883),

    ClientFirstMessage = sasl_auth_scram:client_first_message(Username),

    ConnectPacket = ?CONNECT_PACKET(
        #mqtt_packet_connect{
            username = Username,
            proto_ver = ?MQTT_PROTO_V5,
            properties = #{
                'Authentication-Method' => <<"SCRAM-SHA-512">>,
                'Authentication-Data' => ClientFirstMessage
            }
        }
    ),

    ok = emqx_authn_mqtt_test_client:send(Pid, ConnectPacket),

    %% Intentional sleep to trigger idle timeout for the connection not yet authenticated
    ok = ct:sleep(1000),

    ?AUTH_PACKET(
        ?RC_CONTINUE_AUTHENTICATION,
        #{'Authentication-Data' := ServerFirstMessage}
    ) = receive_packet(),

    {continue, ClientFinalMessage, ClientCache} =
        sasl_auth_scram:check_server_first_message(
            ServerFirstMessage,
            #{
                client_first_message => ClientFirstMessage,
                password => Password,
                algorithm => Algorithm
            }
        ),

    AuthContinuePacket = ?AUTH_PACKET(
        ?RC_CONTINUE_AUTHENTICATION,
        #{
            'Authentication-Method' => <<"SCRAM-SHA-512">>,
            'Authentication-Data' => ClientFinalMessage
        }
    ),

    ok = emqx_authn_mqtt_test_client:send(Pid, AuthContinuePacket),

    ?CONNACK_PACKET(
        ?RC_SUCCESS,
        _,
        #{'Authentication-Data' := ServerFinalMessage}
    ) = receive_packet(),

    ok = sasl_auth_scram:check_server_final_message(
        ServerFinalMessage, ClientCache#{algorithm => Algorithm}
    ).

%% A valid credential with a different CONNECT username produces one authentication failure.
t_authenticate_username_mismatch(_Config) ->
    init_auth(<<"scram-user">>, <<"password">>, sha512),
    Callbacks = emqx_authn_test_lib:scram_client_callbacks(<<"scram-user">>, <<"password">>),
    emqx_authn_test_lib:assert_authn_username_mismatch(<<"scram:built_in_database">>, Callbacks).

%% The SCRAM identity must match the certificate CN even when CONNECT supplies a different username.
t_peer_cert_as_username(_Config) ->
    CertName = <<"Client">>,
    Other = <<"other-user">>,
    Password = <<"password">>,
    {ok, _} = init_auth(CertName, Password, sha512),
    {ok, [#{state := State}]} = emqx_authn_chains:list_authenticators(?GLOBAL),
    {ok, _} = emqx_authn_scram_mnesia:add_user(#{user_id => Other, password => Password}, State),
    Connect = fun(ScramName, Opts) ->
        {ok, Client} = emqtt:start_link(Opts#{
            proto_ver => v5,
            port => 8883,
            ssl => true,
            ssl_opts => emqx_common_test_helpers:client_mtls(),
            custom_auth_callbacks => emqx_authn_test_lib:scram_client_callbacks(ScramName, Password)
        }),
        unlink(Client),
        try
            emqtt:connect(Client)
        after
            catch emqtt:stop(Client)
        end
    end,
    ?assertMatch({ok, _}, Connect(CertName, #{})),
    ?assertMatch({ok, _}, Connect(CertName, #{username => Other})),
    ?assertMatch({error, {not_authorized, _}}, Connect(Other, #{username => Other})).

t_authenticate_bad_props(_Config) ->
    Algorithm = sha512,
    Username = <<"u">>,
    Password = <<"p">>,

    init_auth(Username, Password, Algorithm),

    {ok, Pid} = emqx_authn_mqtt_test_client:start_link("127.0.0.1", 1883),

    ConnectPacket = ?CONNECT_PACKET(
        #mqtt_packet_connect{
            username = Username,
            proto_ver = ?MQTT_PROTO_V5,
            properties = #{
                'Authentication-Method' => <<"SCRAM-SHA-512">>
            }
        }
    ),

    ok = emqx_authn_mqtt_test_client:send(Pid, ConnectPacket),

    ?CONNACK_PACKET(?RC_NOT_AUTHORIZED) = receive_packet().

t_authenticate_bad_username(_Config) ->
    Algorithm = sha512,
    Username = <<"u">>,
    Password = <<"p">>,

    init_auth(Username, Password, Algorithm),

    {ok, Pid} = emqx_authn_mqtt_test_client:start_link("127.0.0.1", 1883),

    ClientFirstMessage = sasl_auth_scram:client_first_message(<<"badusername">>),

    ConnectPacket = ?CONNECT_PACKET(
        #mqtt_packet_connect{
            username = <<"badusername">>,
            proto_ver = ?MQTT_PROTO_V5,
            properties = #{
                'Authentication-Method' => <<"SCRAM-SHA-512">>,
                'Authentication-Data' => ClientFirstMessage
            }
        }
    ),

    ok = emqx_authn_mqtt_test_client:send(Pid, ConnectPacket),

    ?CONNACK_PACKET(?RC_NOT_AUTHORIZED) = receive_packet().

t_authenticate_bad_password(_Config) ->
    Algorithm = sha512,
    Username = <<"u">>,
    Password = <<"p">>,

    init_auth(Username, Password, Algorithm),

    {ok, Pid} = emqx_authn_mqtt_test_client:start_link("127.0.0.1", 1883),

    ClientFirstMessage = sasl_auth_scram:client_first_message(Username),

    ConnectPacket = ?CONNECT_PACKET(
        #mqtt_packet_connect{
            username = Username,
            proto_ver = ?MQTT_PROTO_V5,
            properties = #{
                'Authentication-Method' => <<"SCRAM-SHA-512">>,
                'Authentication-Data' => ClientFirstMessage
            }
        }
    ),

    ok = emqx_authn_mqtt_test_client:send(Pid, ConnectPacket),

    ?AUTH_PACKET(
        ?RC_CONTINUE_AUTHENTICATION,
        #{'Authentication-Data' := ServerFirstMessage}
    ) = receive_packet(),

    {continue, ClientFinalMessage, _ClientCache} =
        sasl_auth_scram:check_server_first_message(
            ServerFirstMessage,
            #{
                client_first_message => ClientFirstMessage,
                password => <<"badpassword">>,
                algorithm => Algorithm
            }
        ),

    AuthContinuePacket = ?AUTH_PACKET(
        ?RC_CONTINUE_AUTHENTICATION,
        #{
            'Authentication-Method' => <<"SCRAM-SHA-512">>,
            'Authentication-Data' => ClientFinalMessage
        }
    ),

    ok = emqx_authn_mqtt_test_client:send(Pid, AuthContinuePacket),

    ?CONNACK_PACKET(?RC_NOT_AUTHORIZED) = receive_packet().

t_destroy(_) ->
    Config = config(),
    OtherId = list_to_binary([<<"id-other">>]),
    {ok, State0} = emqx_authn_scram_mnesia:create(<<"id">>, Config),
    {ok, StateOther} = emqx_authn_scram_mnesia:create(OtherId, Config),

    User = #{user_id => <<"u">>, password => <<"p">>},

    {ok, _} = emqx_authn_scram_mnesia:add_user(User, State0),
    {ok, _} = emqx_authn_scram_mnesia:add_user(User, StateOther),

    {ok, _} = emqx_authn_scram_mnesia:lookup_user(<<"u">>, State0),
    {ok, _} = emqx_authn_scram_mnesia:lookup_user(<<"u">>, StateOther),

    ok = emqx_authn_scram_mnesia:destroy(State0),

    {ok, State1} = emqx_authn_scram_mnesia:create(<<"id">>, Config),
    {error, not_found} = emqx_authn_scram_mnesia:lookup_user(<<"u">>, State1),
    {ok, _} = emqx_authn_scram_mnesia:lookup_user(<<"u">>, StateOther).

t_add_user(_) ->
    Config = config(),
    {ok, State} = emqx_authn_scram_mnesia:create(<<"id">>, Config),

    User = #{user_id => <<"u">>, password => <<"p">>},
    {ok, _} = emqx_authn_scram_mnesia:add_user(User, State),
    {error, already_exist} = emqx_authn_scram_mnesia:add_user(User, State).

t_delete_user(_) ->
    Config = config(),
    {ok, State} = emqx_authn_scram_mnesia:create(<<"id">>, Config),

    {error, not_found} = emqx_authn_scram_mnesia:delete_user(<<"u">>, State),
    User = #{user_id => <<"u">>, password => <<"p">>},
    {ok, _} = emqx_authn_scram_mnesia:add_user(User, State),

    ok = emqx_authn_scram_mnesia:delete_user(<<"u">>, State),
    {error, not_found} = emqx_authn_scram_mnesia:delete_user(<<"u">>, State).

t_update_user(_) ->
    Config = config(),
    {ok, State} = emqx_authn_scram_mnesia:create(<<"id">>, Config),

    User = #{user_id => <<"u">>, password => <<"p">>},
    {ok, _} = emqx_authn_scram_mnesia:add_user(User, State),
    {ok, #{is_superuser := false}} = emqx_authn_scram_mnesia:lookup_user(<<"u">>, State),

    {ok, #{
        user_id := <<"u">>,
        is_superuser := true
    }} = emqx_authn_scram_mnesia:update_user(
        <<"u">>,
        #{password => <<"p1">>, is_superuser => true},
        State
    ),

    {ok, #{is_superuser := true}} = emqx_authn_scram_mnesia:lookup_user(<<"u">>, State).

t_update_user_keys(_Config) ->
    Algorithm = sha512,
    Username = <<"u">>,
    Password = <<"p">>,

    init_auth(Username, <<"badpass">>, Algorithm),

    {ok, [#{state := State}]} = emqx_authn_chains:list_authenticators(?GLOBAL),

    emqx_authn_scram_mnesia:update_user(
        Username,
        #{password => Password},
        State
    ),

    ok = emqx_config:put([mqtt, idle_timeout], 500),

    {ok, Pid} = emqx_authn_mqtt_test_client:start_link("127.0.0.1", 1883),

    ClientFirstMessage = sasl_auth_scram:client_first_message(Username),

    ConnectPacket = ?CONNECT_PACKET(
        #mqtt_packet_connect{
            username = Username,
            proto_ver = ?MQTT_PROTO_V5,
            properties = #{
                'Authentication-Method' => <<"SCRAM-SHA-512">>,
                'Authentication-Data' => ClientFirstMessage
            }
        }
    ),

    ok = emqx_authn_mqtt_test_client:send(Pid, ConnectPacket),

    ?AUTH_PACKET(
        ?RC_CONTINUE_AUTHENTICATION,
        #{'Authentication-Data' := ServerFirstMessage}
    ) = receive_packet(),

    {continue, ClientFinalMessage, ClientCache} =
        sasl_auth_scram:check_server_first_message(
            ServerFirstMessage,
            #{
                client_first_message => ClientFirstMessage,
                password => Password,
                algorithm => Algorithm
            }
        ),

    AuthContinuePacket = ?AUTH_PACKET(
        ?RC_CONTINUE_AUTHENTICATION,
        #{
            'Authentication-Method' => <<"SCRAM-SHA-512">>,
            'Authentication-Data' => ClientFinalMessage
        }
    ),

    ok = emqx_authn_mqtt_test_client:send(Pid, AuthContinuePacket),

    ?CONNACK_PACKET(
        ?RC_SUCCESS,
        _,
        #{'Authentication-Data' := ServerFinalMessage}
    ) = receive_packet(),

    ok = sasl_auth_scram:check_server_final_message(
        ServerFinalMessage, ClientCache#{algorithm => Algorithm}
    ).

t_list_users(_) ->
    Config = config(),
    {ok, State} = emqx_authn_scram_mnesia:create(<<"id">>, Config),

    Users = [
        #{user_id => <<"u1">>, password => <<"p">>},
        #{user_id => <<"u2">>, password => <<"p">>},
        #{user_id => <<"u3">>, password => <<"p">>}
    ],

    lists:foreach(
        fun(U) -> {ok, _} = emqx_authn_scram_mnesia:add_user(U, State) end,
        Users
    ),

    #{
        data := [?USER_MAP, ?USER_MAP],
        meta := #{page := 1, limit := 2, count := 3, hasnext := true}
    } = emqx_authn_scram_mnesia:list_users(
        #{<<"page">> => 1, <<"limit">> => 2},
        State
    ),
    #{
        data := [?USER_MAP],
        meta := #{page := 2, limit := 2, count := 3, hasnext := false}
    } = emqx_authn_scram_mnesia:list_users(
        #{<<"page">> => 2, <<"limit">> => 2},
        State
    ),
    #{
        data := [
            #{
                user_id := <<"u1">>,
                is_superuser := _
            }
        ],
        meta := #{page := 1, limit := 3, hasnext := false}
    } = emqx_authn_scram_mnesia:list_users(
        #{
            <<"page">> => 1,
            <<"limit">> => 3,
            <<"like_user_id">> => <<"1">>
        },
        State
    ).

t_is_superuser(_Config) ->
    ok = test_is_superuser(#{is_superuser => false}, false),
    ok = test_is_superuser(#{is_superuser => true}, true),
    ok = test_is_superuser(#{}, false).

test_is_superuser(UserInfo, ExpectedIsSuperuser) ->
    Config = config(),
    {ok, State} = emqx_authn_scram_mnesia:create(<<"id">>, Config),

    Username = <<"u,=">>,
    Password = <<"p">>,

    UserInfo0 = UserInfo#{
        user_id => Username,
        password => Password
    },

    {ok, _} = emqx_authn_scram_mnesia:add_user(UserInfo0, State),

    ClientFirstMessage = sasl_auth_scram:client_first_message(<<"u=2C=3D">>),

    {continue, ServerFirstMessage, ServerCache} =
        emqx_authn_scram_mnesia:authenticate(
            #{
                username => Username,
                auth_method => <<"SCRAM-SHA-512">>,
                auth_data => ClientFirstMessage,
                auth_cache => #{}
            },
            State
        ),

    {continue, ClientFinalMessage, ClientCache} =
        sasl_auth_scram:check_server_first_message(
            ServerFirstMessage,
            #{
                client_first_message => ClientFirstMessage,
                password => Password,
                algorithm => sha512
            }
        ),

    FinalCredential = #{
        auth_method => <<"SCRAM-SHA-512">>,
        auth_data => ClientFinalMessage,
        auth_cache => ServerCache
    },
    Mismatch = {error, enhanced_auth_username_mismatch},
    ?assertEqual(Mismatch, emqx_authn_scram_mnesia:authenticate(FinalCredential, State)),
    ?assertEqual(
        Mismatch,
        emqx_authn_scram_mnesia:authenticate(FinalCredential#{username => <<>>}, State)
    ),
    {ok, UserInfo1, ServerFinalMessage} = emqx_authn_scram_mnesia:authenticate(
        FinalCredential#{username => Username}, State
    ),

    ok = sasl_auth_scram:check_server_final_message(
        ServerFinalMessage, ClientCache#{algorithm => sha512}
    ),

    ?assertEqual(#{is_superuser => ExpectedIsSuperuser}, UserInfo1),

    ok = emqx_authn_scram_mnesia:destroy(State).

%%------------------------------------------------------------------------------
%% Helpers
%%------------------------------------------------------------------------------

config() ->
    #{
        mechanism => <<"scram">>,
        backend => <<"built_in_database">>,
        algorithm => sha512,
        iteration_count => 4096
    }.

raw_config(Algorithm) ->
    #{
        <<"mechanism">> => <<"scram">>,
        <<"backend">> => <<"built_in_database">>,
        <<"algorithm">> => atom_to_binary(Algorithm),
        <<"iteration_count">> => <<"4096">>
    }.

init_auth(Username, Password, Algorithm) ->
    Config = raw_config(Algorithm),

    {ok, _} = emqx:update_config(
        ?PATH,
        {create_authenticator, ?GLOBAL, Config}
    ),

    {ok, [#{state := State}]} = emqx_authn_chains:list_authenticators(?GLOBAL),

    emqx_authn_scram_mnesia:add_user(
        #{user_id => Username, password => Password},
        State
    ).

receive_packet() ->
    receive
        {packet, Packet} ->
            ct:pal("Delivered packet: ~p", [Packet]),
            Packet
    after 1000 ->
        ct:fail("Deliver timeout")
    end.
