%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_utils_certs_SUITE).

-compile([nowarn_export_all, export_all]).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("public_key/include/public_key.hrl").

%%------------------------------------------------------------------------------
%% CT Boilerplate
%%------------------------------------------------------------------------------

all() ->
    emqx_common_test_helpers:all(?MODULE).

%%------------------------------------------------------------------------------
%% Helper fns
%%------------------------------------------------------------------------------

sans() ->
    [
        {dns, "localhost"},
        {ip, {127, 0, 0, 1}},
        {ip, {0, 0, 0, 0, 0, 0, 0, 1}}
    ].

decode_cert(Pem) ->
    [{'Certificate', Der, not_encrypted}] = public_key:pem_decode(Pem),
    {Der, public_key:pkix_decode_cert(Der, otp)}.

tbs(#'OTPCertificate'{tbsCertificate = TBS}) ->
    TBS.

extension(ExtnID, #'OTPTBSCertificate'{extensions = Exts}) ->
    case lists:keyfind(ExtnID, #'Extension'.extnID, Exts) of
        false -> undefined;
        #'Extension'{extnValue = Value} -> Value
    end.

decode_key(Pem) ->
    [Entry] = public_key:pem_decode(Pem),
    public_key:pem_entry_decode(Entry).

signature_algorithm(#'OTPCertificate'{
    signatureAlgorithm = #'SignatureAlgorithm'{algorithm = Algorithm}
}) ->
    Algorithm.

rsa_modulus_bits(N) ->
    bit_size(binary:encode_unsigned(N)).

%%------------------------------------------------------------------------------
%% Test cases
%%------------------------------------------------------------------------------

-doc "A leaf certificate validates against the CA that signed it.".
t_leaf_validates_against_ca(_TCConfig) ->
    #{cert := CertPem, ca := CaPem} = emqx_utils_certs:self_signed_bundle(#{
        cn => "localhost", sans => sans()
    }),
    {LeafDer, _} = decode_cert(CertPem),
    {CaDer, _} = decode_cert(CaPem),
    ?assertMatch({ok, _}, public_key:pkix_path_validation(CaDer, [LeafDer], [])).

-doc "SANs on the leaf carry the DNS name and both the IPv4 and IPv6 addresses.".
t_sans_dns_and_ip(_TCConfig) ->
    #{cert := CertPem} = emqx_utils_certs:self_signed_bundle(#{
        cn => "localhost", sans => sans()
    }),
    {_, LeafOtp} = decode_cert(CertPem),
    SANs = extension(?'id-ce-subjectAltName', tbs(LeafOtp)),
    ?assert(lists:member({dNSName, "localhost"}, SANs)),
    ?assert(lists:member({iPAddress, <<127, 0, 0, 1>>}, SANs)),
    IPv6Bytes = <<0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1>>,
    ?assert(lists:member({iPAddress, IPv6Bytes}, SANs)).

-doc "The CA certificate has basicConstraints CA:TRUE; the leaf has CA:FALSE.".
t_basic_constraints(_TCConfig) ->
    #{cert := CertPem, ca := CaPem} = emqx_utils_certs:self_signed_bundle(#{
        cn => "localhost", sans => sans()
    }),
    {_, LeafOtp} = decode_cert(CertPem),
    {_, CaOtp} = decode_cert(CaPem),
    ?assertMatch(
        #'BasicConstraints'{cA = true},
        extension(?'id-ce-basicConstraints', tbs(CaOtp))
    ),
    ?assertMatch(
        #'BasicConstraints'{cA = false},
        extension(?'id-ce-basicConstraints', tbs(LeafOtp))
    ).

-doc "The validity window starts in the past and spans the configured number of days.".
t_validity_window(_TCConfig) ->
    #{cert := CertPem} = emqx_utils_certs:self_signed_bundle(#{
        cn => "localhost", sans => sans()
    }),
    {_, LeafOtp} = decode_cert(CertPem),
    #'OTPTBSCertificate'{
        validity = #'Validity'{
            notBefore = {generalTime, NotBefore},
            notAfter = {generalTime, NotAfter}
        }
    } = tbs(LeafOtp),
    Today = calendar:date_to_gregorian_days(erlang:date()),
    NotBeforeDay = parse_generaltime_day(NotBefore),
    NotAfterDay = parse_generaltime_day(NotAfter),
    ?assertEqual(Today - 1, NotBeforeDay),
    ?assertEqual(Today + 3650, NotAfterDay).

parse_generaltime_day([Y1, Y2, Y3, Y4, Mo1, Mo2, D1, D2 | _]) ->
    Year = list_to_integer([Y1, Y2, Y3, Y4]),
    Month = list_to_integer([Mo1, Mo2]),
    Day = list_to_integer([D1, D2]),
    calendar:date_to_gregorian_days({Year, Month, Day}).

-doc "Two calls to self_signed_bundle/1 produce different keys and different serial numbers.".
t_distinct_keys_and_serials(_TCConfig) ->
    #{key := Key1, cert := Cert1} = emqx_utils_certs:self_signed_bundle(#{cn => "localhost"}),
    #{key := Key2, cert := Cert2} = emqx_utils_certs:self_signed_bundle(#{cn => "localhost"}),
    ?assertNotEqual(Key1, Key2),
    {_, Otp1} = decode_cert(Cert1),
    {_, Otp2} = decode_cert(Cert2),
    #'OTPTBSCertificate'{serialNumber = Serial1} = tbs(Otp1),
    #'OTPTBSCertificate'{serialNumber = Serial2} = tbs(Otp2),
    ?assertNotEqual(Serial1, Serial2).

-doc "self_signed_bundle/1 returns no CA private key, in any form, in any value.".
t_no_ca_key_in_bundle(_TCConfig) ->
    Bundle = emqx_utils_certs:self_signed_bundle(#{cn => "localhost", sans => sans()}),
    ?assertEqual([ca, cert, key], lists:sort(maps:keys(Bundle))),
    lists:foreach(
        fun(Pem) ->
            Entries = public_key:pem_decode(Pem),
            ?assertEqual(
                [],
                [
                    E
                 || {Kind, _, _} = E <- Entries,
                    Kind =:= 'RSAPrivateKey' orelse Kind =:= 'ECPrivateKey'
                ]
            )
        end,
        [maps:get(cert, Bundle), maps:get(ca, Bundle)]
    ).

-doc "Both rsa and ec key types generate a bundle whose leaf validates against its CA.".
t_rsa_and_ec_key_types(_TCConfig) ->
    lists:foreach(
        fun(KeyType) ->
            #{cert := CertPem, ca := CaPem} = emqx_utils_certs:self_signed_bundle(#{
                cn => "localhost", sans => sans(), key_type => KeyType
            }),
            {LeafDer, _} = decode_cert(CertPem),
            {CaDer, _} = decode_cert(CaPem),
            ?assertMatch({ok, _}, public_key:pkix_path_validation(CaDer, [LeafDer], []))
        end,
        [rsa, ec]
    ).

-doc """
Without a `key_type` a CA gets a 3072-bit RSA key, and it signs with SHA-256 RSA:
its own certificate and the leaf of `self_signed_bundle/1`.
""".
t_ca_default_key_rsa_3072(_TCConfig) ->
    #{key_pem := CaKeyPem} = emqx_utils_certs:generate_ca(#{cn => "test-ca"}),
    ?assertMatch(#'RSAPrivateKey'{}, decode_key(CaKeyPem)),
    #'RSAPrivateKey'{modulus = KeyModulus} = decode_key(CaKeyPem),
    ?assertEqual(3072, rsa_modulus_bits(KeyModulus)),
    #{cert := CertPem, ca := CaPem} = emqx_utils_certs:self_signed_bundle(#{
        cn => "localhost", sans => sans()
    }),
    {_, CaOtp} = decode_cert(CaPem),
    {_, LeafOtp} = decode_cert(CertPem),
    #'OTPTBSCertificate'{
        subjectPublicKeyInfo = #'OTPSubjectPublicKeyInfo'{subjectPublicKey = CaPublicKey}
    } = tbs(CaOtp),
    ?assertMatch(#'RSAPublicKey'{}, CaPublicKey),
    #'RSAPublicKey'{modulus = CertModulus} = CaPublicKey,
    ?assertEqual(3072, rsa_modulus_bits(CertModulus)),
    ?assertEqual(?'sha256WithRSAEncryption', signature_algorithm(CaOtp)),
    ?assertEqual(?'sha256WithRSAEncryption', signature_algorithm(LeafOtp)).

-doc "Each pair of CA and leaf key types gives a leaf that validates against its CA.".
t_ca_and_leaf_key_types(_TCConfig) ->
    lists:foreach(
        fun({CaKeyType, LeafKeyType}) ->
            Ca =
                #{cert_pem := CaPem} = emqx_utils_certs:generate_ca(#{
                    cn => "test-ca", key_type => CaKeyType
                }),
            #{cert_pem := CertPem, key_pem := KeyPem} = emqx_utils_certs:generate_cert(Ca, #{
                cn => "localhost", sans => sans(), key_type => LeafKeyType
            }),
            {LeafDer, _} = decode_cert(CertPem),
            {CaDer, _} = decode_cert(CaPem),
            ?assertMatch(
                {ok, _},
                public_key:pkix_path_validation(CaDer, [LeafDer], []),
                #{ca => CaKeyType, leaf => LeafKeyType}
            ),
            case LeafKeyType of
                rsa ->
                    #'RSAPrivateKey'{modulus = N} = decode_key(KeyPem),
                    ?assertEqual(3072, rsa_modulus_bits(N));
                ec ->
                    ?assertMatch(
                        #'ECPrivateKey'{parameters = {namedCurve, ?'secp256r1'}},
                        decode_key(KeyPem)
                    )
            end
        end,
        [{Ca, Leaf} || Ca <- [rsa, ec], Leaf <- [rsa, ec]]
    ).

-doc """
Without a `key_type` the bundle's key is `ec` when the crypto library supports
`secp256r1` and `rsa` otherwise, and `default_key_type/0` reports which.
""".
t_default_key_type(_TCConfig) ->
    {ExpectedType, ExpectedRecord} =
        case lists:member(secp256r1, crypto:supports(curves)) of
            true -> {ec, 'ECPrivateKey'};
            false -> {rsa, 'RSAPrivateKey'}
        end,
    ?assertEqual(ExpectedType, emqx_utils_certs:default_key_type()),
    #{key := KeyPem} = emqx_utils_certs:self_signed_bundle(#{cn => "localhost", sans => sans()}),
    [Entry] = public_key:pem_decode(KeyPem),
    ?assertEqual(ExpectedRecord, element(1, public_key:pem_entry_decode(Entry))).

-doc "A CN with a control character or an MQTT topic-structural character is rejected.".
t_invalid_cn_raises(_TCConfig) ->
    Invalid = [
        "localhost\r\nX-Injected: 1",
        "local\thost",
        "client#1",
        "client+1",
        "client/1"
    ],
    lists:foreach(
        fun(CN) ->
            ?assertError(
                #{reason := invalid_common_name},
                emqx_utils_certs:generate_ca(#{cn => CN})
            )
        end,
        Invalid
    ).
