%%--------------------------------------------------------------------
%% Copyright (c) 2017-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_schema_tests).

-include_lib("eunit/include/eunit.hrl").

ssl_opts_dtls_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(
        #{
            versions => dtls_all_available
        },
        false
    ),
    Checked = validate(Sc, #{<<"versions">> => [<<"dtlsv1.2">>, <<"dtlsv1">>]}),
    ?assertMatch(
        #{
            versions := ['dtlsv1.2', 'dtlsv1'],
            ciphers := []
        },
        Checked
    ).

ssl_opts_dtls_ecdhe_psk_chacha20_cipher_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(
        #{
            versions => dtls_all_available
        },
        false
    ),
    Checked = validate(Sc, #{
        <<"versions">> => [<<"dtlsv1.2">>],
        <<"ciphers">> => [<<"ECDHE-PSK-CHACHA20-POLY1305">>]
    }),
    ?assertMatch(
        #{
            versions := ['dtlsv1.2'],
            ciphers := ["ECDHE-PSK-CHACHA20-POLY1305"]
        },
        Checked
    ).

ssl_opts_tls_1_3_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, false),
    Checked = validate(Sc, #{<<"versions">> => [<<"tlsv1.3">>]}),
    ?assertMatch(
        #{
            versions := ['tlsv1.3'],
            ciphers := [],
            handshake_timeout := _
        },
        Checked
    ).

ssl_opts_tls_for_ranch_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, true),
    Checked = validate(Sc, #{<<"versions">> => [<<"tlsv1.3">>]}),
    ?assertMatch(
        #{
            versions := ['tlsv1.3'],
            ciphers := [],
            handshake_timeout := _
        },
        Checked
    ).

ssl_opts_cipher_array_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, false),
    Checked = validate(Sc, #{
        <<"versions">> => [<<"tlsv1.3">>],
        <<"ciphers">> => [
            <<"TLS_AES_256_GCM_SHA384">>,
            <<"ECDHE-ECDSA-AES256-GCM-SHA384">>
        ]
    }),
    ?assertMatch(
        #{
            versions := ['tlsv1.3'],
            ciphers := ["TLS_AES_256_GCM_SHA384", "ECDHE-ECDSA-AES256-GCM-SHA384"]
        },
        Checked
    ).

ssl_opts_cipher_comma_separated_string_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, false),
    Checked = validate(Sc, #{
        <<"versions">> => [<<"tlsv1.3">>],
        <<"ciphers">> => <<"TLS_AES_256_GCM_SHA384,ECDHE-ECDSA-AES256-GCM-SHA384">>
    }),
    ?assertMatch(
        #{
            versions := ['tlsv1.3'],
            ciphers := ["TLS_AES_256_GCM_SHA384", "ECDHE-ECDSA-AES256-GCM-SHA384"]
        },
        Checked
    ).

ssl_opts_tls_psk_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, false),
    Checked = validate(Sc, #{<<"versions">> => [<<"tlsv1.2">>]}),
    ?assertMatch(#{versions := ['tlsv1.2']}, Checked).

ssl_opts_version_gap_test_() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, false),
    RanchSc = emqx_schema:server_ssl_opts_schema(#{}, true),
    Reason = "Using multiple versions that include tlsv1.3 but exclude tlsv1.2 is not allowed",
    [
        ?_assertThrow(
            {_, [#{kind := validation_error, reason := Reason}]},
            validate(S, #{<<"versions">> => [<<"tlsv1.1">>, <<"tlsv1.3">>]})
        )
     || S <- [Sc, RanchSc]
    ].

ssl_opts_cert_depth_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, false),
    Reason = #{expected => "non_neg_integer()"},
    ?assertThrow(
        {_Sc, [#{kind := validation_error, reason := Reason}]},
        validate(Sc, #{<<"depth">> => -1})
    ).

ssl_client_opts_sni_test_() ->
    Check = fun(SNI) ->
        Sc = #{roots => [{ssl, hoconsc:ref(emqx_schema, "ssl_client_opts")}]},
        Conf = #{<<"ssl">> => #{<<"enable">> => true, <<"server_name_indication">> => SNI}},
        #{ssl := Opts} = hocon_tconf:check_plain(Sc, Conf, #{atom_key => true}),
        {
            maps:get(server_name_indication, Opts),
            proplists:get_value(server_name_indication, emqx_tls_lib:to_client_opts(Opts))
        }
    end,
    [
        ?_assertEqual({disable, disable}, Check(<<"disable">>)),
        ?_assertEqual({"example.com", "example.com"}, Check(<<"example.com">>)),
        ?_assertThrow(_, Check(<<>>))
    ].

bad_cipher_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, false),
    Reason = #{cause => bad_ciphers, ciphers => [<<"foo">>]},
    ?assertThrow(
        {_Sc, [#{kind := validation_error, reason := Reason}]},
        validate(Sc, #{
            <<"versions">> => [<<"tlsv1.2">>],
            <<"ciphers">> => [<<"foo">>]
        })
    ),
    ok.

validate_ciphers_accepts_both_formats_test_() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, false),
    Check = fun(Ciphers) ->
        validate(Sc, #{
            <<"versions">> => [<<"tlsv1.3">>, <<"tlsv1.2">>],
            <<"ciphers">> => Ciphers
        })
    end,
    [
        %% OpenSSL-format TLS 1.2 cipher
        ?_assertMatch(
            #{ciphers := ["ECDHE-ECDSA-AES256-GCM-SHA384"]},
            Check([<<"ECDHE-ECDSA-AES256-GCM-SHA384">>])
        ),
        %% IANA/RFC-format TLS 1.2 cipher
        ?_assertMatch(
            #{ciphers := ["TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384"]},
            Check([<<"TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384">>])
        ),
        %% TLS 1.3 cipher (same name in both formats)
        ?_assertMatch(
            #{ciphers := ["TLS_AES_256_GCM_SHA384"]},
            Check([<<"TLS_AES_256_GCM_SHA384">>])
        )
    ].

-doc "MQTT connection heap sizes default to 610 words and accept integers of at least 200.".
mqtt_min_heap_size_test() ->
    Schema = #{
        roots => [mqtt],
        fields => #{mqtt => emqx_schema:fields("mqtt")}
    },
    Check = fun(Conf) ->
        hocon_tconf:check_plain(Schema, #{<<"mqtt">> => Conf}, #{required => false})
    end,
    ?assertMatch(#{<<"mqtt">> := #{<<"min_heap_size">> := 610}}, Check(#{})),
    ?assertMatch(
        #{<<"mqtt">> := #{<<"min_heap_size">> := 1598}},
        Check(#{<<"min_heap_size">> => 1598})
    ),
    lists:foreach(
        fun(Value) ->
            ?assertThrow(_, Check(#{<<"min_heap_size">> => Value}))
        end,
        [0, -1, 199, 200.5]
    ).

mqtt_tcp_listener_backend_default_test() ->
    Opts = #{atom_key => true, required => false},
    Sc = #{
        roots => [mqtt_tcp_listener],
        fields => #{mqtt_tcp_listener => emqx_schema:fields("mqtt_tcp_listener")}
    },
    Backend = default_mqtt_tcp_backend(),
    ?assertMatch(
        #{mqtt_tcp_listener := #{tcp_backend := Backend}},
        hocon_tconf:check_plain(Sc, #{<<"mqtt_tcp_listener">> => #{}}, Opts)
    ).

default_mqtt_tcp_backend() ->
    gen_tcp.

fail_if_no_peer_cert_test_() ->
    Sc = #{
        roots => [mqtt_ssl_listener],
        fields => #{mqtt_ssl_listener => emqx_schema:fields("mqtt_ssl_listener")}
    },
    Opts = #{atom_key => false, required => false},
    OptsAtomKey = #{atom_key => true, required => false},
    InvalidConf = #{
        <<"bind">> => <<"0.0.0.0:9883">>,
        <<"ssl_options">> => #{
            <<"fail_if_no_peer_cert">> => true,
            <<"verify">> => <<"verify_none">>
        }
    },
    InvalidListener = #{<<"mqtt_ssl_listener">> => InvalidConf},
    ValidListener = #{
        <<"mqtt_ssl_listener">> => InvalidConf#{
            <<"ssl_options">> =>
                #{
                    <<"fail_if_no_peer_cert">> => true,
                    <<"verify">> => <<"verify_peer">>
                }
        }
    },
    ValidListener1 = #{
        <<"mqtt_ssl_listener">> => InvalidConf#{
            <<"ssl_options">> =>
                #{
                    <<"fail_if_no_peer_cert">> => false,
                    <<"verify">> => <<"verify_none">>
                }
        }
    },
    Reason = "verify must be verify_peer when fail_if_no_peer_cert is true",
    [
        ?_assertThrow(
            {_Sc, [#{kind := validation_error, reason := Reason}]},
            hocon_tconf:check_plain(Sc, InvalidListener, Opts)
        ),
        ?_assertThrow(
            {_Sc, [#{kind := validation_error, reason := Reason}]},
            hocon_tconf:check_plain(Sc, InvalidListener, OptsAtomKey)
        ),
        ?_assertMatch(
            #{mqtt_ssl_listener := #{}},
            hocon_tconf:check_plain(Sc, ValidListener, OptsAtomKey)
        ),
        ?_assertMatch(
            #{mqtt_ssl_listener := #{}},
            hocon_tconf:check_plain(Sc, ValidListener1, OptsAtomKey)
        ),
        ?_assertMatch(
            #{<<"mqtt_ssl_listener">> := #{}},
            hocon_tconf:check_plain(Sc, ValidListener, Opts)
        ),
        ?_assertMatch(
            #{<<"mqtt_ssl_listener">> := #{}},
            hocon_tconf:check_plain(Sc, ValidListener1, Opts)
        )
    ].

listener_allow_log_packet_data_from_test_() ->
    Sc = #{
        roots => [mqtt_tcp_listener],
        fields => #{mqtt_tcp_listener => emqx_schema:fields("mqtt_tcp_listener")}
    },
    Check = fun(Listener) ->
        hocon_tconf:check_plain(
            Sc,
            #{<<"mqtt_tcp_listener">> => Listener},
            #{atom_key => true, required => false}
        )
    end,
    [
        ?_assertMatch(
            #{mqtt_tcp_listener := #{allow_log_packet_data_from := []}},
            Check(#{})
        ),
        ?_assertMatch(
            #{
                mqtt_tcp_listener := #{
                    allow_log_packet_data_from := [
                        {{127, 0, 0, 1}, {127, 0, 0, 1}, 32},
                        {{10, 20, 0, 0}, {10, 20, 255, 255}, 16},
                        {
                            {16#2001, 16#db8, 0, 0, 0, 0, 0, 0},
                            {16#2001, 16#db8, 16#ffff, 16#ffff, 16#ffff, 16#ffff, 16#ffff, 16#ffff},
                            32
                        }
                    ]
                }
            },
            Check(#{
                <<"allow_log_packet_data_from">> =>
                    <<"127.0.0.1, 10.20.0.0/16, 2001:db8::/32">>
            })
        ),
        ?_assertThrow(
            {_, [#{kind := validation_error}]},
            Check(#{<<"allow_log_packet_data_from">> => <<"127.0.0.1, invalid">>})
        )
    ].

listener_ws_proxy_header_defaults_test() ->
    Sc = #{
        roots => [mqtt_ws_listener],
        fields => #{mqtt_ws_listener => emqx_schema:fields("mqtt_ws_listener")}
    },
    ?assertMatch(
        #{
            <<"mqtt_ws_listener">> := #{
                <<"websocket">> := #{
                    <<"proxy_address_header">> := "",
                    <<"proxy_port_header">> := ""
                }
            }
        },
        hocon_tconf:check_plain(
            Sc,
            #{<<"mqtt_ws_listener">> => #{<<"websocket">> => #{}}},
            #{required => false}
        )
    ).

listener_ws_max_frame_size_test_() ->
    Sc = #{
        roots => [mqtt_ws_listener],
        fields => #{mqtt_ws_listener => emqx_schema:fields("mqtt_ws_listener")}
    },
    Check = fun(Websocket) ->
        #{<<"mqtt_ws_listener">> := #{<<"websocket">> := #{<<"max_frame_size">> := Value}}} =
            hocon_tconf:check_plain(
                Sc,
                #{<<"mqtt_ws_listener">> => #{<<"websocket">> => Websocket}},
                #{required => false}
            ),
        Value
    end,
    [
        ?_assertEqual(infinity, Check(#{})),
        ?_assertEqual(infinity, Check(#{<<"max_frame_size">> => <<"infinity">>})),
        ?_assertEqual(1024, Check(#{<<"max_frame_size">> => 1024})),
        ?_assertEqual(268435455, Check(#{<<"max_frame_size">> => 268435455})),
        ?_assertThrow(
            {_, [#{kind := validation_error}]},
            Check(#{<<"max_frame_size">> => 300 * 1024 * 1024})
        ),
        ?_assertThrow({_, [#{kind := validation_error}]}, Check(#{<<"max_frame_size">> => 0}))
    ].

validate(Schema, Data0) ->
    Sc = #{
        roots => [ssl_opts],
        fields => #{ssl_opts => Schema}
    },
    Data = Data0#{
        cacertfile => <<"cacertfile">>,
        certfile => <<"certfile">>,
        keyfile => <<"keyfile">>
    },
    #{ssl_opts := Checked} =
        hocon_tconf:check_plain(
            Sc,
            #{<<"ssl_opts">> => Data},
            #{atom_key => true}
        ),
    Checked.

ciphers_schema_test() ->
    Sc = emqx_schema:ciphers_schema(undefined),
    WSc = #{roots => [{ciphers, Sc}]},
    ?assertThrow(
        {_, [#{kind := validation_error}]},
        hocon_tconf:check_plain(WSc, #{<<"ciphers">> => <<"foo,bar">>})
    ).

bad_tls_version_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, false),
    Reason = {unsupported_tls_versions, [foo]},
    ?assertThrow(
        {_Sc, [#{kind := validation_error, reason := Reason}]},
        validate(Sc, #{<<"versions">> => [<<"foo">>]})
    ),
    ok.

ssl_opts_gc_after_handshake_test_rancher_listener_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(
        #{
            gc_after_handshake => false
        },
        _IsRanchListener = true
    ),
    ?assertThrow(
        {_Sc, [
            #{
                kind := validation_error,
                reason := unknown_fields,
                unknown := "gc_after_handshake"
            }
        ]},
        validate(Sc, #{<<"gc_after_handshake">> => true})
    ),
    ok.

ssl_opts_gc_after_handshake_test_not_rancher_listener_test() ->
    Sc = emqx_schema:server_ssl_opts_schema(
        #{
            gc_after_handshake => false
        },
        _IsRanchListener = false
    ),
    Checked = validate(Sc, #{<<"gc_after_handshake">> => <<"true">>}),
    ?assertMatch(
        #{
            gc_after_handshake := true
        },
        Checked
    ),
    ok.

-doc """
Checks that we accept both a single `managed_certs` struct or an array of such structs for
the `managed_certs` field of a server's `ssl_opts`.

An empty array is not acceptable.

If OCSP Stapling is enabled, we do not allow specifying an array of managed certs (we
don't compose the SNI functions).
""".
server_ssl_opts_managed_certs_validation_test_() ->
    Sc = emqx_schema:server_ssl_opts_schema(#{}, _IsRanchListener = false),
    [
        {"empty array",
            ?_assertThrow(
                {_, [
                    #{
                        kind := validation_error,
                        reason := "must define at least one managed cert bundle"
                    }
                ]},
                validate(Sc, #{<<"managed_certs">> => []})
            )},
        {"singleton array",
            ?_assertMatch(
                #{},
                validate(Sc, #{<<"managed_certs">> => [#{<<"bundle_name">> => <<"b">>}]})
            )},
        {"single bundle (not an array)",
            ?_assertMatch(
                #{},
                validate(Sc, #{<<"managed_certs">> => #{<<"bundle_name">> => <<"b">>}})
            )}
    ].

-doc """
We currently don't support OCSP stapling in conjunction with dynamic certificate
selection.
""".
server_ssl_opts_managed_certs_ocsp_validation_test() ->
    Sc = #{
        roots => [mqtt_ssl_listener],
        fields => #{mqtt_ssl_listener => emqx_schema:fields("mqtt_ssl_listener")}
    },
    InvalidListener = #{
        <<"ssl_options">> => #{
            <<"managed_certs">> => [#{<<"bundle_name">> => <<"b">>}],
            <<"ocsp">> => #{
                <<"enable_ocsp_stapling">> => true,
                <<"responder_url">> => <<"http://localhost:9877">>,
                <<"issuer_pem">> => <<"/path/to/issuer.pem">>
            }
        }
    },
    ValidListener = emqx_utils_maps:deep_put(
        [<<"ssl_options">>, <<"ocsp">>, <<"enable_ocsp_stapling">>],
        InvalidListener,
        false
    ),
    Opts = #{atom_key => false, required => false},
    Check = fun(Conf, Opts0) ->
        hocon_tconf:check_plain(Sc, #{<<"mqtt_ssl_listener">> => Conf}, Opts0)
    end,
    ?assertThrow(
        {_, [
            #{
                kind := validation_error,
                reason := "OCSP stapling is not supported when using dynamic certificate selection"
            }
        ]},
        Check(InvalidListener, Opts)
    ),
    ?assertMatch(#{}, Check(ValidListener, Opts)),
    ok.

to_ip_port_test_() ->
    Ip = fun emqx_schema:to_ip_port/1,
    [
        ?_assertEqual({ok, 80}, Ip("80")),
        ?_assertEqual({ok, 80}, Ip(":80")),
        ?_assertEqual({error, bad_ip_port}, Ip("localhost:80")),
        ?_assertEqual({ok, {{127, 0, 0, 1}, 80}}, Ip("127.0.0.1:80")),
        ?_assertEqual({error, bad_ip_port}, Ip("$:1900")),
        ?_assertMatch({ok, {_, 1883}}, Ip("[::1]:1883")),
        ?_assertMatch({ok, {_, 1883}}, Ip("::1:1883")),
        ?_assertMatch({ok, {_, 1883}}, Ip(":::1883"))
    ].

-define(T(CASE, EXPR), {CASE, fun() -> EXPR end}).

parse_server_test_() ->
    DefaultPort = ?LINE,
    DefaultOpts = #{default_port => DefaultPort},
    Parse2 = fun(Value0, Opts) ->
        Value = emqx_schema:convert_servers(Value0),
        Validator = emqx_schema:servers_validator(Opts, _Required = true),
        try
            Result = emqx_schema:parse_servers(Value, Opts),
            ?assertEqual(ok, Validator(Value)),
            Result
        catch
            throw:Throw ->
                %% assert validator throws the same exception
                ?assertThrow(Throw, Validator(Value)),
                %% and then let the test code validate the exception
                throw(Throw)
        end
    end,
    Parse = fun(Value) -> Parse2(Value, DefaultOpts) end,
    HoconParse = fun(Str0) ->
        {ok, Map} = hocon:binary(Str0),
        Str = emqx_schema:convert_servers(Map),
        Parse(Str)
    end,
    [
        ?T(
            "single server, binary, no port",
            ?assertEqual(
                [#{hostname => "localhost", port => DefaultPort}],
                Parse(<<"localhost">>)
            )
        ),
        ?T(
            "single server, string, no port",
            ?assertEqual(
                [#{hostname => "localhost", port => DefaultPort}],
                Parse("localhost")
            )
        ),
        ?T(
            "single server, list(string), no port",
            ?assertEqual(
                [#{hostname => "localhost", port => DefaultPort}],
                Parse(["localhost"])
            )
        ),
        ?T(
            "single server, list(binary), no port",
            ?assertEqual(
                [#{hostname => "localhost", port => DefaultPort}],
                Parse([<<"localhost">>])
            )
        ),
        ?T(
            "single server, binary, with port",
            ?assertEqual(
                [#{hostname => "localhost", port => 9999}],
                Parse(<<"localhost:9999">>)
            )
        ),
        ?T(
            "single server, list(string), with port",
            ?assertEqual(
                [#{hostname => "localhost", port => 9999}],
                Parse(["localhost:9999"])
            )
        ),
        ?T(
            "single server, string, with port",
            ?assertEqual(
                [#{hostname => "localhost", port => 9999}],
                Parse("localhost:9999")
            )
        ),
        ?T(
            "single server, list(binary), with port",
            ?assertEqual(
                [#{hostname => "localhost", port => 9999}],
                Parse([<<"localhost:9999">>])
            )
        ),
        ?T(
            "multiple servers, string, no port",
            ?assertEqual(
                [
                    #{hostname => "host1", port => DefaultPort},
                    #{hostname => "host2", port => DefaultPort}
                ],
                Parse("host1, host2")
            )
        ),
        ?T(
            "multiple servers, binary, no port",
            ?assertEqual(
                [
                    #{hostname => "host1", port => DefaultPort},
                    #{hostname => "host2", port => DefaultPort}
                ],
                Parse(<<"host1, host2,,,">>)
            )
        ),
        ?T(
            "multiple servers, list(string), no port",
            ?assertEqual(
                [
                    #{hostname => "host1", port => DefaultPort},
                    #{hostname => "host2", port => DefaultPort}
                ],
                Parse(["host1", "host2"])
            )
        ),
        ?T(
            "multiple servers, list(binary), no port",
            ?assertEqual(
                [
                    #{hostname => "host1", port => DefaultPort},
                    #{hostname => "host2", port => DefaultPort}
                ],
                Parse([<<"host1">>, <<"host2">>])
            )
        ),
        ?T(
            "multiple servers, string, with port",
            ?assertEqual(
                [#{hostname => "host1", port => 1234}, #{hostname => "host2", port => 2345}],
                Parse("host1:1234, host2:2345")
            )
        ),
        ?T(
            "multiple servers, binary, with port",
            ?assertEqual(
                [#{hostname => "host1", port => 1234}, #{hostname => "host2", port => 2345}],
                Parse(<<"host1:1234, host2:2345, ">>)
            )
        ),
        ?T(
            "multiple servers, list(string), with port",
            ?assertEqual(
                [#{hostname => "host1", port => 1234}, #{hostname => "host2", port => 2345}],
                Parse([" host1:1234 ", "host2:2345"])
            )
        ),
        ?T(
            "multiple servers, list(binary), with port",
            ?assertEqual(
                [#{hostname => "host1", port => 1234}, #{hostname => "host2", port => 2345}],
                Parse([<<"host1:1234">>, <<"host2:2345">>])
            )
        ),
        ?T(
            "unexpected multiple servers",
            ?assertThrow(
                "expecting_one_host_but_got: 2",
                emqx_schema:parse_server(<<"host1:1234, host2:1234">>, #{default_port => 1})
            )
        ),
        ?T(
            "multiple servers without ports invalid string list",
            ?assertThrow(
                "hostname_has_space",
                Parse2(["host1 host2"], #{no_port => true})
            )
        ),
        ?T(
            "multiple servers without ports invalid binary list",
            ?assertThrow(
                "hostname_has_space",
                Parse2([<<"host1 host2">>], #{no_port => true})
            )
        ),
        ?T(
            "multiple servers without port, mixed list(binary|string)",
            ?assertEqual(
                [#{hostname => "host1"}, #{hostname => "host2"}],
                Parse2([<<"host1">>, "host2"], #{no_port => true})
            )
        ),
        ?T(
            "no default port, missing port number in config",
            ?assertThrow(
                "missing_port_number",
                emqx_schema:parse_server(<<"a">>, #{})
            )
        ),
        ?T(
            "empty binary string",
            ?assertEqual(
                undefined,
                emqx_schema:parse_server(<<>>, #{no_port => true})
            )
        ),
        ?T(
            "empty array",
            ?assertEqual(
                undefined,
                emqx_schema:parse_servers([], #{no_port => true})
            )
        ),
        ?T(
            "empty binary array",
            ?assertThrow(
                "bad_host_port",
                emqx_schema:parse_servers([<<>>], #{no_port => true})
            )
        ),
        ?T(
            "HOCON value undefined",
            ?assertEqual(
                undefined,
                emqx_schema:parse_server(undefined, #{no_port => true})
            )
        ),
        ?T(
            "single server map",
            ?assertEqual(
                [#{hostname => "host1.domain", port => 1234}],
                HoconParse("host1.domain:1234")
            )
        ),
        ?T(
            "multiple servers map",
            ?assertEqual(
                [
                    #{hostname => "host1.domain", port => 1234},
                    #{hostname => "host2.domain", port => 2345},
                    #{hostname => "host3.domain", port => 3456}
                ],
                HoconParse("host1.domain:1234,host2.domain:2345,host3.domain:3456")
            )
        ),
        ?T(
            "no port expected valid port",
            ?assertThrow(
                "not_expecting_port_number",
                emqx_schema:parse_server("localhost:80", #{no_port => true})
            )
        ),
        ?T(
            "no port expected invalid port",
            ?assertThrow(
                "not_expecting_port_number",
                emqx_schema:parse_server("localhost:notaport", #{no_port => true})
            )
        ),

        ?T(
            "bad hostname",
            ?assertThrow(
                "expecting_hostname_but_got_a_number",
                emqx_schema:parse_server(":80", #{default_port => 80})
            )
        ),
        ?T(
            "bad port",
            ?assertThrow(
                "bad_port_number",
                emqx_schema:parse_server("host:33x", #{default_port => 33})
            )
        ),
        ?T(
            "bad host with port",
            ?assertThrow(
                "bad_host_port",
                emqx_schema:parse_server("host:name:80", #{default_port => 80})
            )
        ),
        ?T(
            "bad schema",
            ?assertError(
                "bad_schema",
                emqx_schema:parse_server("whatever", #{default_port => 10, no_port => true})
            )
        ),
        ?T(
            "scheme, hostname and port",
            ?assertEqual(
                #{scheme => "pulsar+ssl", hostname => "host", port => 6651},
                emqx_schema:parse_server(
                    "pulsar+ssl://host:6651",
                    #{
                        default_port => 6650,
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "scheme and hostname, default port",
            ?assertEqual(
                #{scheme => "pulsar", hostname => "host", port => 6650},
                emqx_schema:parse_server(
                    "pulsar://host",
                    #{
                        default_port => 6650,
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "scheme and hostname, no port",
            ?assertEqual(
                #{scheme => "pulsar", hostname => "host"},
                emqx_schema:parse_server(
                    "pulsar://host",
                    #{
                        no_port => true,
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "scheme and hostname, missing port",
            ?assertThrow(
                "missing_port_number",
                emqx_schema:parse_server(
                    "pulsar://host",
                    #{
                        no_port => false,
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "hostname, default scheme, no default port",
            ?assertEqual(
                #{scheme => "pulsar", hostname => "host"},
                emqx_schema:parse_server(
                    "host",
                    #{
                        default_scheme => "pulsar",
                        no_port => true,
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "hostname, default scheme, default port",
            ?assertEqual(
                #{scheme => "pulsar", hostname => "host", port => 6650},
                emqx_schema:parse_server(
                    "host",
                    #{
                        default_port => 6650,
                        default_scheme => "pulsar",
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "just hostname, expecting missing scheme",
            ?assertThrow(
                "missing_scheme",
                emqx_schema:parse_server(
                    "host",
                    #{
                        no_port => true,
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "hostname, default scheme, defined port",
            ?assertEqual(
                #{scheme => "pulsar", hostname => "host", port => 6651},
                emqx_schema:parse_server(
                    "host:6651",
                    #{
                        default_port => 6650,
                        default_scheme => "pulsar",
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "inconsistent scheme opts",
            ?assertError(
                "bad_schema",
                emqx_schema:parse_server(
                    "pulsar+ssl://host:6651",
                    #{
                        default_port => 6650,
                        default_scheme => "something",
                        supported_schemes => ["not", "supported"]
                    }
                )
            )
        ),
        ?T(
            "hostname, default scheme, defined port",
            ?assertEqual(
                #{scheme => "pulsar", hostname => "host", port => 6651},
                emqx_schema:parse_server(
                    "host:6651",
                    #{
                        default_port => 6650,
                        default_scheme => "pulsar",
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "unsupported scheme",
            ?assertThrow(
                "unsupported_scheme",
                emqx_schema:parse_server(
                    "pulsar+quic://host:6651",
                    #{
                        default_port => 6650,
                        supported_schemes => ["pulsar"]
                    }
                )
            )
        ),
        ?T(
            "multiple hostnames with schemes (1)",
            ?assertEqual(
                [
                    #{scheme => "pulsar", hostname => "host", port => 6649},
                    #{scheme => "pulsar+ssl", hostname => "other.host", port => 6651},
                    #{scheme => "pulsar", hostname => "yet.another", port => 6650}
                ],
                emqx_schema:parse_servers(
                    "pulsar://host:6649, pulsar+ssl://other.host:6651,pulsar://yet.another",
                    #{
                        default_port => 6650,
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "ipv6 in brackets, no port",
            ?assertEqual(
                [#{hostname => "::1", port => DefaultPort}],
                Parse(<<"[::1]">>)
            )
        ),
        ?T(
            "ipv6 in brackets, with port",
            ?assertEqual(
                [#{hostname => "::1", port => 9999}],
                Parse(<<"[::1]:9999">>)
            )
        ),
        ?T(
            "full ipv6 in brackets, with port",
            ?assertEqual(
                [#{hostname => "2a00:1098:2b::1:2e12:3a1f", port => 1877}],
                Parse(<<"[2a00:1098:2b::1:2e12:3a1f]:1877">>)
            )
        ),
        ?T(
            "ipv6 in brackets with scheme and port",
            ?assertEqual(
                #{scheme => "pulsar+ssl", hostname => "::1", port => 6651},
                emqx_schema:parse_server(
                    "pulsar+ssl://[::1]:6651",
                    #{
                        default_port => 6650,
                        supported_schemes => ["pulsar", "pulsar+ssl"]
                    }
                )
            )
        ),
        ?T(
            "multiple ipv6 servers in brackets, with ports",
            ?assertEqual(
                [
                    #{hostname => "::1", port => 1234},
                    #{hostname => "fe80::1", port => 2345}
                ],
                Parse("[::1]:1234, [fe80::1]:2345")
            )
        )
    ].

servers_validator_test() ->
    Required = emqx_schema:servers_validator(#{}, true),
    NotRequired = emqx_schema:servers_validator(#{}, false),
    ?assertThrow("cannot_be_empty", Required("")),
    ?assertThrow("cannot_be_empty", Required(<<>>)),
    ?assertThrow("cannot_be_empty", NotRequired("")),
    ?assertThrow("cannot_be_empty", NotRequired(<<>>)),
    ?assertThrow("cannot_be_empty", Required(undefined)),
    ?assertEqual(ok, NotRequired(undefined)),
    ?assertEqual(ok, NotRequired("undefined")),
    SingleServer = emqx_schema:servers_validator(
        #{
            single_server => true,
            supported_schemes => ["http", "https"]
        },
        true
    ),
    ?assertThrow(
        "expecting_one_host_but_got: 2",
        SingleServer("http://localhost:4317,https://localhost:4318")
    ),
    ?assertThrow(
        "expecting_single_server_but_found_comma",
        SingleServer("http://localhost:4317,")
    ),
    ?assertThrow(
        "expecting_single_server_but_found_comma",
        SingleServer("http://localhost:4317,  ")
    ),
    ?assertEqual(ok, SingleServer("http://localhost:4317")),
    ok.

converter_invalid_input_test() ->
    ?assertEqual(undefined, emqx_schema:convert_servers(undefined)),
    %% 'foo: bar' is a valid HOCON value, but 'bar' is not a port number
    ?assertThrow("bad_host_port", emqx_schema:convert_servers(#{foo => bar})).

password_converter_test() ->
    ?assertEqual(undefined, emqx_schema:password_converter(undefined, #{})),
    ?assertEqual(<<"123">>, emqx_schema:password_converter(123, #{})),
    ?assertEqual(<<"123">>, emqx_schema:password_converter(<<"123">>, #{})),
    ?assertThrow("must_quote", emqx_schema:password_converter(foobar, #{})),
    ok.

-define(MQTT(B, M), #{<<"keepalive_backoff">> => B, <<"keepalive_multiplier">> => M}).

keepalive_convert_test() ->
    ?assertEqual(undefined, emqx_schema:mqtt_converter(undefined, #{})),
    DefaultBackoff = 0.75,
    DefaultMultiplier = 1.5,
    Default = ?MQTT(DefaultBackoff, DefaultMultiplier),
    ?assertEqual(Default, emqx_schema:mqtt_converter(Default, #{})),
    ?assertEqual(?MQTT(1.5, 3), emqx_schema:mqtt_converter(?MQTT(1.5, 3), #{})),
    ?assertEqual(
        ?MQTT(DefaultBackoff, 3), emqx_schema:mqtt_converter(?MQTT(DefaultBackoff, 3), #{})
    ),
    ?assertEqual(?MQTT(1, 2), emqx_schema:mqtt_converter(?MQTT(1, DefaultMultiplier), #{})),
    ?assertEqual(?MQTT(1.5, 3), emqx_schema:mqtt_converter(?MQTT(1.5, 3), #{})),

    ?assertEqual(#{}, emqx_schema:mqtt_converter(#{}, #{})),
    ?assertEqual(
        #{<<"keepalive_backoff">> => 1.5, <<"keepalive_multiplier">> => 3.0},
        emqx_schema:mqtt_converter(#{<<"keepalive_backoff">> => 1.5}, #{})
    ),
    ?assertEqual(
        #{<<"keepalive_multiplier">> => 5.0},
        emqx_schema:mqtt_converter(#{<<"keepalive_multiplier">> => 5.0}, #{})
    ),
    ?assertEqual(
        #{
            <<"keepalive_backoff">> => DefaultBackoff,
            <<"keepalive_multiplier">> => DefaultMultiplier
        },
        emqx_schema:mqtt_converter(#{<<"keepalive_backoff">> => DefaultBackoff}, #{})
    ),
    ?assertEqual(
        #{<<"keepalive_multiplier">> => DefaultMultiplier},
        emqx_schema:mqtt_converter(#{<<"keepalive_multiplier">> => DefaultMultiplier}, #{})
    ),
    ok.

url_type_test_() ->
    [
        ?_assertEqual(
            {ok, <<"http://some.server/">>},
            typerefl:from_string(emqx_schema:url(), <<"http://some.server/">>)
        ),
        ?_assertEqual(
            {ok, <<"http://192.168.0.1/">>},
            typerefl:from_string(emqx_schema:url(), <<"http://192.168.0.1">>)
        ),
        ?_assertEqual(
            {ok, <<"http://some.server/">>},
            typerefl:from_string(emqx_schema:url(), "http://some.server/")
        ),
        ?_assertEqual(
            {ok, <<"http://some.server/">>},
            typerefl:from_string(emqx_schema:url(), <<"http://some.server">>)
        ),
        ?_assertEqual(
            {ok, <<"http://some.server:9090/">>},
            typerefl:from_string(emqx_schema:url(), <<"http://some.server:9090">>)
        ),
        ?_assertEqual(
            {ok, <<"https://some.server:9090/">>},
            typerefl:from_string(emqx_schema:url(), <<"https://some.server:9090">>)
        ),
        ?_assertEqual(
            {ok, <<"https://some.server:9090/path?q=uery">>},
            typerefl:from_string(emqx_schema:url(), <<"https://some.server:9090/path?q=uery">>)
        ),
        ?_assertEqual(
            {error, {unsupported_scheme, <<"postgres">>}},
            typerefl:from_string(emqx_schema:url(), <<"postgres://some.server:9090">>)
        ),
        ?_assertEqual(
            {error, empty_host_not_allowed},
            typerefl:from_string(emqx_schema:url(), <<"">>)
        )
    ].

env_test_() ->
    Do = fun emqx_schema:naive_env_interpolation/1,
    [
        {"undefined", fun() -> ?assertEqual(undefined, Do(undefined)) end},
        {"full env abs path",
            with_env_fn(
                "MY_FILE",
                "/path/to/my/file",
                fun() -> ?assertEqual("/path/to/my/file", Do("$MY_FILE")) end
            )},
        {"full env relative path",
            with_env_fn(
                "MY_FILE",
                "path/to/my/file",
                fun() -> ?assertEqual("path/to/my/file", Do("${MY_FILE}")) end
            )},
        %% we can not test windows style file join though
        {"windows style",
            with_env_fn(
                "MY_FILE",
                "path\\to\\my\\file",
                fun() -> ?assertEqual("path\\to\\my\\file", Do("$MY_FILE")) end
            )},
        {"dir no {}",
            with_env_fn(
                "MY_DIR",
                "/mydir",
                fun() -> ?assertEqual("/mydir/foobar", Do(<<"$MY_DIR/foobar">>)) end
            )},
        {"dir with {}",
            with_env_fn(
                "MY_DIR",
                "/mydir",
                fun() -> ?assertEqual("/mydir/foobar", Do(<<"${MY_DIR}/foobar">>)) end
            )},
        %% a trailing / should not cause the sub path to become absolute
        {"env dir with trailing /",
            with_env_fn(
                "MY_DIR",
                "/mydir//",
                fun() -> ?assertEqual("/mydir/foobar", Do(<<"${MY_DIR}/foobar">>)) end
            )},
        {"string dir with doulbe /",
            with_env_fn(
                "MY_DIR",
                "/mydir/",
                fun() -> ?assertEqual("/mydir/foobar", Do(<<"${MY_DIR}//foobar">>)) end
            )},
        {"env not found",
            with_env_fn(
                "MY_DIR",
                "/mydir/",
                fun() -> ?assertEqual("${MY_DIR2}//foobar", Do(<<"${MY_DIR2}//foobar">>)) end
            )}
    ].

with_env_fn(Name, Value, F) ->
    fun() ->
        with_envs(F, [{Name, Value}])
    end.

with_envs(Fun, Envs) ->
    with_envs(Fun, [], Envs).

with_envs(Fun, Args, [{_Name, _Value} | _] = Envs) ->
    set_envs(Envs),
    try
        apply(Fun, Args)
    after
        unset_envs(Envs)
    end.

set_envs([{_Name, _Value} | _] = Envs) ->
    lists:map(fun({Name, Value}) -> os:putenv(Name, Value) end, Envs).

unset_envs([{_Name, _Value} | _] = Envs) ->
    lists:map(fun({Name, _}) -> os:unsetenv(Name) end, Envs).

timeout_types_test_() ->
    [
        ?_assertEqual(
            {ok, 4294967295},
            typerefl:from_string(emqx_schema:timeout_duration(), <<"4294967295ms">>)
        ),
        ?_assertEqual(
            {ok, 4294967295},
            typerefl:from_string(emqx_schema:timeout_duration_ms(), <<"4294967295ms">>)
        ),
        ?_assertEqual(
            {ok, 4294967},
            typerefl:from_string(emqx_schema:timeout_duration_s(), <<"4294967000ms">>)
        ),
        ?_assertEqual(
            {error, "timeout value too large (max: 4294967295 ms)"},
            typerefl:from_string(emqx_schema:timeout_duration(), <<"4294967296ms">>)
        ),
        ?_assertEqual(
            {error, "timeout value too large (max: 4294967295 ms)"},
            typerefl:from_string(emqx_schema:timeout_duration_ms(), <<"4294967296ms">>)
        ),
        ?_assertEqual(
            {error, "timeout value too large (max: 4294967 s)"},
            typerefl:from_string(emqx_schema:timeout_duration_s(), <<"4294967001ms">>)
        )
    ].

unicode_template_test() ->
    Sc = #{
        roots => [root],
        fields => #{root => [{template, #{type => emqx_schema:template()}}]}
    },
    HoconText = <<"root = {template = \"中文\"}"/utf8>>,
    {ok, Hocon} = hocon:binary(HoconText),
    ?assertEqual(
        #{<<"root">> => #{<<"template">> => <<"中文"/utf8>>}},
        hocon_tconf:check_plain(Sc, Hocon)
    ).

max_packet_size_test_() ->
    Sc = emqx_schema,
    Check = fun(Input) ->
        {ok, Hocon} = hocon:binary(Input),
        hocon_tconf:check_plain(Sc, Hocon, #{}, [mqtt])
    end,
    [
        {"one byte less than 256MB",
            ?_assertMatch(
                #{<<"mqtt">> := #{<<"max_packet_size">> := 268435455}},
                Check(<<"mqtt.max_packet_size = 256MB">>)
            )},
        {"default value",
            ?_assertMatch(
                #{<<"mqtt">> := #{<<"max_packet_size">> := 1048576}},
                Check(<<"mqtt.max_packet_size = null">>)
            )},
        {"1KB is 1024 bytes",
            ?_assertMatch(
                #{<<"mqtt">> := #{<<"max_packet_size">> := 1024}},
                Check(<<"mqtt.max_packet_size = 1KB">>)
            )},
        {"257MB is not allowed",
            ?_assertThrow(
                {emqx_schema, [
                    #{reason := #{cause := max_mqtt_packet_size_too_large, maximum := 268435455}}
                ]},
                Check(<<"mqtt.max_packet_size = 257MB">>)
            )},
        {"0 is not allowed",
            ?_assertThrow(
                {emqx_schema, [
                    #{reason := #{cause := max_mqtt_packet_size_too_small, minimum := 1}}
                ]},
                Check(<<"mqtt.max_packet_size = 0">>)
            )}
    ].

session_total_payload_bytes_high_watermark_test_() ->
    Check = fun(Input) ->
        {ok, Hocon} = hocon:binary(Input),
        hocon_tconf:check_plain(emqx_schema, Hocon, #{required => false}, [sysmon])
    end,
    [
        {"0 disables warning logs",
            ?_assertMatch(
                #{
                    <<"sysmon">> := #{
                        <<"session">> := #{<<"total_payload_bytes_high_watermark">> := 0}
                    }
                },
                Check(<<"sysmon.session.total_payload_bytes_high_watermark = 0">>)
            )},
        {"bytesize units are accepted",
            ?_assertMatch(
                #{
                    <<"sysmon">> := #{
                        <<"session">> := #{<<"total_payload_bytes_high_watermark">> := 1024}
                    }
                },
                Check(<<"sysmon.session.total_payload_bytes_high_watermark = 1KB">>)
            )},
        {"negative values are rejected",
            ?_assertThrow(
                {emqx_schema, [
                    #{
                        kind := validation_error,
                        path := "sysmon.session.total_payload_bytes_high_watermark",
                        reason := #{minimum := 0}
                    }
                ]},
                Check(<<"sysmon.session.total_payload_bytes_high_watermark = -1">>)
            )}
    ].

max_heap_size_test_() ->
    WordSize = erlang:system_info(wordsize),
    MaxWords = 128 * 1024 * 1024 * 1024 div WordSize,
    MaxBytes = MaxWords * WordSize,
    DefaultWords = 32 * 1024 * 1024 div WordSize,
    Sc = emqx_schema,
    Check = fun(Input) ->
        {ok, Hocon} = hocon:binary(Input),
        hocon_tconf:check_plain(Sc, Hocon, #{}, [force_shutdown])
    end,
    [
        {"equal to default of 128GB",
            ?_assertMatch(
                #{<<"force_shutdown">> := #{<<"max_heap_size">> := MaxWords}},
                Check(<<"force_shutdown.max_heap_size = 128GB">>)
            )},
        {"default value",
            ?_assertMatch(
                #{<<"force_shutdown">> := #{<<"max_heap_size">> := DefaultWords}},
                Check(<<"force_shutdown.max_heap_size = null">>)
            )},
        {"divides by the wordsize",
            ?_test(begin
                Expected = 1024 div WordSize,
                ?assertMatch(
                    #{<<"force_shutdown">> := #{<<"max_heap_size">> := Expected}},
                    Check(<<"force_shutdown.max_heap_size = 1KB">>),
                    #{expected => Expected}
                )
            end)},
        {"129GB is not allowed",
            ?_assertThrow(
                {emqx_schema, [
                    #{reason := #{cause := max_heap_size_too_large, maximum := MaxBytes}}
                ]},
                Check(<<"force_shutdown.max_heap_size = 129GB">>)
            )},
        {"0 is allowed",
            ?_assertMatch(
                #{<<"force_shutdown">> := #{<<"max_heap_size">> := 0}},
                Check(<<"force_shutdown.max_heap_size = 0KB">>)
            )}
    ].

delivery_rate_limiter_test_() ->
    CheckMqtt = fun(Input) ->
        {ok, Hocon} = hocon:binary(Input),
        hocon_tconf:check_plain(emqx_schema, Hocon, #{}, [mqtt])
    end,
    CheckZone = fun(Input) ->
        {ok, Hocon} = hocon:binary(Input),
        hocon_tconf:check_plain(emqx_schema, Hocon, #{required => false}, [zones])
    end,
    CheckListener = fun(Input) ->
        {ok, Hocon} = hocon:binary(Input),
        hocon_tconf:check_plain(emqx_schema, Hocon, #{required => false}, [listeners])
    end,
    [
        {"delivery_messages_rate is not supported for shared limiters (mqtt)",
            ?_assertThrow(
                {_, [
                    #{
                        reason := unknown_fields,
                        path := "mqtt.limiter",
                        unknown := "delivery_messages_rate"
                    }
                ]},
                CheckMqtt("mqtt.limiter.delivery_messages_rate = \"1/s\" ")
            )},
        {"delivery_messages_rate is not supported for shared limiters (zone)",
            ?_assertThrow(
                {_, [
                    #{
                        reason := unknown_fields,
                        path := "zones.default.mqtt.limiter",
                        unknown := "delivery_messages_rate"
                    }
                    | _
                ]},
                CheckZone("zones.default.mqtt.limiter.delivery_messages_rate = \"1/s\" ")
            )},
        {"delivery_messages_burst is not supported for shared limiters (mqtt)",
            ?_assertThrow(
                {_, [
                    #{
                        reason := unknown_fields,
                        path := "mqtt.limiter",
                        unknown := "delivery_messages_burst"
                    }
                ]},
                CheckMqtt("mqtt.limiter.delivery_messages_burst = \"1/s\" ")
            )},
        {"delivery_messages_burst is not supported for shared limiters (zone)",
            ?_assertThrow(
                {_, [
                    #{
                        reason := unknown_fields,
                        path := "zones.default.mqtt.limiter",
                        unknown := "delivery_messages_burst"
                    }
                    | _
                ]},
                CheckZone("zones.default.mqtt.limiter.delivery_messages_burst = \"1/s\" ")
            )},
        {"delivery_bytes_rate is not supported for shared limiters (mqtt)",
            ?_assertThrow(
                {_, [
                    #{
                        reason := unknown_fields,
                        path := "mqtt.limiter",
                        unknown := "delivery_bytes_rate"
                    }
                ]},
                CheckMqtt("mqtt.limiter.delivery_bytes_rate = \"1/s\" ")
            )},
        {"delivery_bytes_rate is not supported for shared limiters (zone)",
            ?_assertThrow(
                {_, [
                    #{
                        reason := unknown_fields,
                        path := "zones.default.mqtt.limiter",
                        unknown := "delivery_bytes_rate"
                    }
                    | _
                ]},
                CheckZone("zones.default.mqtt.limiter.delivery_bytes_rate = \"1/s\" ")
            )},
        {"delivery_bytes_burst is not supported for shared limiters (mqtt)",
            ?_assertThrow(
                {_, [
                    #{
                        reason := unknown_fields,
                        path := "mqtt.limiter",
                        unknown := "delivery_bytes_burst"
                    }
                ]},
                CheckMqtt("mqtt.limiter.delivery_bytes_burst = \"1/s\" ")
            )},
        {"delivery_bytes_burst is not supported for shared limiters (zone)",
            ?_assertThrow(
                {_, [
                    #{
                        reason := unknown_fields,
                        path := "zones.default.mqtt.limiter",
                        unknown := "delivery_bytes_burst"
                    }
                    | _
                ]},
                CheckZone("zones.default.mqtt.limiter.delivery_bytes_burst = \"1/s\" ")
            )},
        {"delivery_* is allowed for listeners",
            ?_assertMatch(
                #{
                    <<"listeners">> := #{
                        <<"tcp">> := #{
                            <<"default">> := #{
                                <<"delivery_messages_rate">> := _,
                                <<"delivery_messages_burst">> := _,
                                <<"delivery_bytes_rate">> := _,
                                <<"delivery_bytes_burst">> := _
                            }
                        }
                    }
                },
                CheckListener(
                    ~b"""
                    listeners.tcp.default = {
                      delivery_messages_rate = "1/s"
                      delivery_messages_burst = "2/s"
                      delivery_bytes_rate = "3/s"
                      delivery_bytes_burst = "4/s"
                    }
                    """
                )
            )}
    ].

mkunion_test_() ->
    [
        {
            "gracefully handle dummy value types when resolving union from a map",
            ?_test(begin
                Sc = #{
                    roots => [some_union],
                    fields => #{
                        some_union =>
                            [
                                {u,
                                    emqx_schema:mkunion(
                                        type,
                                        #{<<"x">> => hoconsc:ref(x)}
                                    )}
                            ]
                    }
                },
                %% Should be a map instead of a string.
                DumbValue = #{<<"some_union">> => #{<<"u">> => <<"xxx">>}},
                ?assertThrow(
                    {_Sc, [
                        #{
                            kind := validation_error,
                            reason := {not_a_map, <<"xxx">>}
                        }
                    ]},
                    hocon_tconf:check_plain(Sc, DumbValue)
                )
            end)
        }
    ].

%% taken from `apps/emqx_enterprise/test/emqx_enterprise_schema_tests.erl` when syncing
http_oauth2_is_not_exposed_by_derived_connectors_test() ->
    ?assertNot(proplists:is_defined(oauth2, emqx_bridge_es_connector:fields(config))),
    ?assertNot(
        proplists:is_defined(oauth2, emqx_bridge_iotdb_connector:fields("config_restapi"))
    ).

cacertfile_system_default_test_() ->
    Check = fun(Schema) ->
        Sc = #{roots => [ssl_opts], fields => #{ssl_opts => Schema}},
        Conf = #{<<"ssl_opts">> => #{<<"cacertfile">> => <<"system_default">>}},
        hocon_tconf:check_plain(Sc, Conf, #{atom_key => true})
    end,
    [
        {"accepted by TLS clients",
            ?_assertMatch(
                #{ssl_opts := #{cacertfile := <<"system_default">>}},
                Check(emqx_schema:client_ssl_opts_schema(#{}))
            )},
        {"default set by a client schema",
            ?_assertMatch(
                #{ssl_opts := #{cacertfile := <<"system_default">>, verify := verify_peer}},
                begin
                    Sc = #{
                        roots => [ssl_opts],
                        fields => #{
                            ssl_opts => emqx_schema:client_ssl_opts_schema(#{
                                cacertfile => system_default, verify => verify_peer
                            })
                        }
                    },
                    hocon_tconf:check_plain(Sc, #{<<"ssl_opts">> => #{}}, #{atom_key => true})
                end
            )},
        {"rejected by listeners",
            ?_assertThrow(
                {_, [#{kind := validation_error, path := "ssl_opts.cacertfile"}]},
                Check(emqx_schema:server_ssl_opts_schema(#{}, false))
            )}
    ].
