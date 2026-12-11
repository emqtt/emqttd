%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_mgmt_api_certs).

-behaviour(minirest_api).

-include_lib("typerefl/include/types.hrl").
-include_lib("hocon/include/hoconsc.hrl").
-include_lib("emqx/include/emqx.hrl").
-include_lib("typerefl/include/types.hrl").
-include_lib("emqx_utils/include/emqx_http_api.hrl").
-include_lib("emqx/include/emqx_config.hrl").
-include_lib("emqx/include/emqx_managed_certs.hrl").
-include_lib("emqx_utils/include/emqx_api_key_scopes.hrl").
-include_lib("public_key/include/public_key.hrl").

%% `minirest' and `minirest_trails' API
-export([
    namespace/0,
    api_spec/0,
    fields/1,
    paths/0,
    schema/1,
    scopes/0
]).

%% `minirest' handlers
-export([
    '/certs/global/list'/2,
    '/certs/global/name/:name'/2,
    '/certs/global/name/:name/trusts'/2,
    '/certs/global/name/:name/trusts/:fingerprint'/2,
    '/certs/ns/:namespace/list'/2,
    '/certs/ns/:namespace/name/:name'/2,
    '/certs/pem_cache_clean'/2
]).
-export([ns_bundle_filter/2]).

-ifdef(TEST).
-export([trusted_cert_out/1]).
-endif.

%%-------------------------------------------------------------------------------------------------
%% Type definitions
%%-------------------------------------------------------------------------------------------------

-define(TAGS, [<<"TLS Management">>]).

%% Seconds from 0000-01-01 to 1970-01-01, as `calendar:datetime_to_gregorian_seconds/1' counts.
-define(EPOCH_START, 62167219200).

%%-------------------------------------------------------------------------------------------------
%% `minirest' and `minirest_trails' API
%%-------------------------------------------------------------------------------------------------

namespace() -> undefined.

scopes() -> ?SCOPE_SYSTEM.

api_spec() ->
    emqx_dashboard_swagger:spec(?MODULE, #{
        check_schema => true, translate_body => {true, atom_keys}
    }).

paths() ->
    [
        "/certs/global/list",
        "/certs/global/name/:name",
        "/certs/global/name/:name/trusts",
        "/certs/global/name/:name/trusts/:fingerprint",
        "/certs/ns/:namespace/list",
        "/certs/ns/:namespace/name/:name",
        "/certs/pem_cache_clean"
    ].

schema("/certs/global/list") ->
    #{
        'operationId' => '/certs/global/list',
        get => #{
            tags => ?TAGS,
            description => ?DESC("global_bundle_list"),
            responses =>
                #{
                    200 =>
                        emqx_dashboard_swagger:schema_with_examples(
                            array(ref(bundle_out)),
                            example_bundle_list()
                        ),
                    500 => internal_error(?DESC("internal_error"))
                }
        }
    };
schema("/certs/global/name/:name") ->
    #{
        'operationId' => '/certs/global/name/:name',
        get => #{
            tags => ?TAGS,
            description => ?DESC("global_file_list"),
            parameters => [param_path_bundle_name()],
            responses =>
                #{
                    200 =>
                        emqx_dashboard_swagger:schema_with_examples(
                            hoconsc:map(file_kind, ref(file_out)),
                            example_file_list()
                        ),
                    404 => not_found(?DESC("bundle_not_found")),
                    500 => internal_error(?DESC("internal_error"))
                }
        },
        post => #{
            tags => ?TAGS,
            description => ?DESC("global_file_upload"),
            parameters => [param_path_bundle_name()],
            'requestBody' => upload_files_request_body(),
            responses =>
                #{
                    204 => <<"">>,
                    400 => bad_request(?DESC("bad_request")),
                    500 => internal_error(?DESC("internal_error"))
                }
        },
        delete => #{
            tags => ?TAGS,
            description => ?DESC("global_bundle_delete"),
            parameters => [param_path_bundle_name(), param_qs_file_kind()],
            responses =>
                #{
                    204 => <<"">>,
                    400 => bad_request(?DESC("bad_request")),
                    500 => internal_error(?DESC("internal_error"))
                }
        }
    };
schema("/certs/global/name/:name/trusts") ->
    #{
        'operationId' => '/certs/global/name/:name/trusts',
        get => #{
            tags => ?TAGS,
            description => ?DESC("global_trusts_list"),
            parameters => [param_path_bundle_name()],
            responses =>
                #{
                    200 =>
                        emqx_dashboard_swagger:schema_with_examples(
                            array(ref(trusted_cert_out)),
                            example_trusted_cert_list()
                        ),
                    400 => bad_request(?DESC("bad_request")),
                    404 => not_found(?DESC("bundle_not_found")),
                    500 => internal_error(?DESC("internal_error"))
                }
        },
        post => #{
            tags => ?TAGS,
            description => ?DESC("global_trusts_merge"),
            parameters => [param_path_bundle_name()],
            'requestBody' => hoconsc:mk(ref(trusts_in), #{
                converter => fun upload_files_request_body_converter/2
            }),
            responses =>
                #{
                    200 => ref(trusts_merge_out),
                    400 => bad_request(?DESC("bad_request")),
                    404 => not_found(?DESC("bundle_not_found")),
                    500 => internal_error(?DESC("internal_error"))
                }
        }
    };
schema("/certs/global/name/:name/trusts/:fingerprint") ->
    #{
        'operationId' => '/certs/global/name/:name/trusts/:fingerprint',
        delete => #{
            tags => ?TAGS,
            description => ?DESC("global_trusts_delete"),
            parameters => [param_path_bundle_name(), param_path_fingerprint()],
            responses =>
                #{
                    200 => ref(trusts_delete_out),
                    400 => bad_request(?DESC("bad_request")),
                    404 => not_found(?DESC("trusted_cert_not_found")),
                    500 => internal_error(?DESC("internal_error"))
                }
        }
    };
schema("/certs/ns/:namespace/list") ->
    #{
        'operationId' => '/certs/ns/:namespace/list',
        get => #{
            tags => ?TAGS,
            description => ?DESC("ns_bundle_list"),
            parameters => [param_path_ns()],
            responses =>
                #{
                    200 =>
                        emqx_dashboard_swagger:schema_with_examples(
                            array(ref(bundle_out)),
                            example_bundle_list()
                        ),
                    500 => internal_error(?DESC("internal_error"))
                }
        }
    };
schema("/certs/ns/:namespace/name/:name") ->
    #{
        'operationId' => '/certs/ns/:namespace/name/:name',
        filter => fun ?MODULE:ns_bundle_filter/2,
        get => #{
            tags => ?TAGS,
            description => ?DESC("ns_file_list"),
            parameters => [param_path_ns(), param_path_bundle_name()],
            responses =>
                #{
                    200 =>
                        emqx_dashboard_swagger:schema_with_examples(
                            hoconsc:map(file_kind, ref(file_out)),
                            example_file_list()
                        ),
                    404 => not_found(?DESC("bundle_not_found")),
                    500 => internal_error(?DESC("internal_error"))
                }
        },
        post => #{
            tags => ?TAGS,
            description => ?DESC("ns_file_upload"),
            parameters => [param_path_ns(), param_path_bundle_name()],
            'requestBody' => upload_files_request_body(),
            responses =>
                #{
                    204 => <<"">>,
                    400 => bad_request(?DESC("bad_request")),
                    500 => internal_error(?DESC("internal_error"))
                }
        },
        delete => #{
            tags => ?TAGS,
            description => ?DESC("ns_bundle_delete"),
            parameters => [
                param_path_ns(),
                param_path_bundle_name(),
                param_qs_file_kind()
            ],
            responses =>
                #{
                    204 => <<"">>,
                    400 => bad_request(?DESC("bad_request")),
                    500 => internal_error(?DESC("internal_error"))
                }
        }
    };
schema("/certs/pem_cache_clean") ->
    #{
        'operationId' => '/certs/pem_cache_clean',
        post => #{
            tags => ?TAGS,
            description => ?DESC("pem_cache_clean"),
            responses =>
                #{
                    204 => <<"">>,
                    500 => internal_error(?DESC("internal_error"))
                }
        }
    }.

fields(files_in) ->
    Kinds = [
        ?FILE_KIND_KEY,
        ?FILE_KIND_CHAIN,
        ?FILE_KIND_CA,
        ?FILE_KIND_ACC_KEY,
        ?FILE_KIND_KEY_PASSWORD
    ],
    [
        {Kind, mk(binary(), #{required => false})}
     || Kind <- Kinds
    ];
fields(trusts_in) ->
    [{?FILE_KIND_CA, mk(binary(), #{required => true, desc => ?DESC("trusts_merge_in")})}];
fields(trusts_merge_out) ->
    [
        {added, mk(non_neg_integer(), #{desc => ?DESC("trusts_merge_added")})},
        {total, mk(non_neg_integer(), #{desc => ?DESC("trusts_merge_total")})}
    ];
fields(trusts_delete_out) ->
    [{total, mk(non_neg_integer(), #{desc => ?DESC("trusts_merge_total")})}];
fields(trusted_cert_out) ->
    [
        {fingerprint, mk(binary(), #{required => true, desc => ?DESC("trusted_cert_fingerprint")})},
        {subject, mk(binary(), #{required => false, desc => ?DESC("trusted_cert_subject")})},
        {issuer, mk(binary(), #{required => false, desc => ?DESC("trusted_cert_issuer")})},
        {serial_number,
            mk(binary(), #{required => false, desc => ?DESC("trusted_cert_serial_number")})},
        {not_before, mk(binary(), #{required => false, desc => ?DESC("trusted_cert_not_before")})},
        {not_after, mk(binary(), #{required => false, desc => ?DESC("trusted_cert_not_after")})}
    ];
fields(bundle_out) ->
    [{name, mk(binary(), #{})}];
fields(file_out) ->
    [{path, mk(binary(), #{})}].

param_path_ns() ->
    {namespace,
        mk(
            binary(),
            #{
                in => path,
                required => true,
                example => <<"ns1">>,
                desc => ?DESC("param_path_ns")
            }
        )}.

param_path_bundle_name() ->
    {name,
        mk(
            binary(),
            #{
                in => path,
                required => true,
                example => <<"bundle1">>,
                validator => fun emqx_managed_certs:validate_bundle_name/1,
                desc => ?DESC("param_path_bundle_name")
            }
        )}.

param_path_fingerprint() ->
    {fingerprint,
        mk(
            binary(),
            #{
                in => path,
                required => true,
                example => <<"9F86D081884C7D659A2FEAA0C55AD015A3BF4F1B2B0B822CD15D6C15B0F00A08">>,
                desc => ?DESC("param_path_fingerprint")
            }
        )}.

param_qs_file_kind() ->
    {kind,
        mk(
            hoconsc:enum([
                ?FILE_KIND_KEY,
                ?FILE_KIND_CHAIN,
                ?FILE_KIND_CA,
                ?FILE_KIND_ACC_KEY,
                ?FILE_KIND_KEY_PASSWORD
            ]),
            #{
                in => query,
                required => false,
                desc => ?DESC("param_qs_file_kind")
            }
        )}.

upload_files_request_body() ->
    hoconsc:mk(ref(files_in), #{
        converter => fun upload_files_request_body_converter/2,
        validator => fun upload_files_request_body_validator/1
    }).

upload_files_request_body_converter(#{} = Input, _HoconOpts) ->
    case maps:to_list(Input) of
        [{_Type, #{type := _}} | _] = InputList ->
            %% multipart/form-data
            lists:foldl(
                fun({Type, Data0}, Acc) ->
                    Acc#{Type => multipart_contents(Type, Data0)}
                end,
                #{},
                InputList
            );
        _ ->
            Input
    end;
upload_files_request_body_converter(Input, _HoconOpts) ->
    Input.

%% Throwing here makes `hocon' report the message as the validation error. Returning the
%% value instead would put the uploaded file, a private key among them, in the response.
multipart_contents(Type, Data) ->
    case maps:to_list(maps:remove(type, Data)) of
        [{_Filename, Contents}] ->
            Contents;
        _ ->
            throw(<<"send exactly one file for `", (bin(Type))/binary, "`">>)
    end.

upload_files_request_body_validator(#{} = Input) when map_size(Input) == 0 ->
    {error, <<"must include at least one file kind">>};
upload_files_request_body_validator(#{} = _Input) ->
    ok;
upload_files_request_body_validator(_Input) ->
    {error, <<"invalid input">>}.

not_found(Desc) -> emqx_dashboard_swagger:error_codes([?NOT_FOUND], Desc).
bad_request(Desc) -> emqx_dashboard_swagger:error_codes([?BAD_REQUEST], Desc).
internal_error(Desc) -> emqx_dashboard_swagger:error_codes([?INTERNAL_ERROR], Desc).

%%-------------------------------------------------------------------------------------------------
%% `minirest' handlers
%%-------------------------------------------------------------------------------------------------

'/certs/global/list'(get, _Req) ->
    handle_list_bundles(?global_ns).

'/certs/global/name/:name'(get, #{bindings := #{name := BundleName}} = _Req) ->
    handle_list_files(?global_ns, BundleName);
'/certs/global/name/:name'(post, #{bindings := #{name := BundleName}} = Req) ->
    #{body := Files} = Req,
    handle_upload_files(?global_ns, BundleName, Files);
'/certs/global/name/:name'(delete, #{bindings := #{name := BundleName}} = Req) ->
    #{query_string := QueryParams} = Req,
    case QueryParams of
        #{<<"kind">> := Kind} ->
            handle_delete_file(?global_ns, BundleName, Kind);
        _ ->
            handle_delete_bundle(?global_ns, BundleName)
    end.

'/certs/global/name/:name/trusts'(get, #{bindings := #{name := BundleName}} = _Req) ->
    handle_list_ca_certs(?global_ns, BundleName);
'/certs/global/name/:name/trusts'(post, #{bindings := #{name := BundleName}} = Req) ->
    #{body := #{?FILE_KIND_CA := PEM}} = Req,
    handle_merge_ca_certs(?global_ns, BundleName, PEM).

'/certs/global/name/:name/trusts/:fingerprint'(delete, Req) ->
    #{bindings := #{name := BundleName, fingerprint := Fingerprint}} = Req,
    handle_delete_ca_cert(?global_ns, BundleName, Fingerprint).

'/certs/ns/:namespace/list'(get, #{bindings := #{namespace := Namespace}} = _Req) ->
    handle_list_bundles(Namespace).

'/certs/ns/:namespace/name/:name'(get, Req) ->
    #{bindings := #{namespace := Namespace, name := BundleName}} = Req,
    handle_list_files(Namespace, BundleName);
'/certs/ns/:namespace/name/:name'(post, Req) ->
    #{bindings := #{namespace := Namespace, name := BundleName}} = Req,
    #{body := Files} = Req,
    handle_upload_files(Namespace, BundleName, Files);
'/certs/ns/:namespace/name/:name'(delete, Req) ->
    #{
        bindings := #{namespace := Namespace, name := BundleName},
        query_string := QueryParams
    } = Req,
    case QueryParams of
        #{<<"kind">> := Kind} ->
            handle_delete_file(Namespace, BundleName, Kind);
        _ ->
            handle_delete_bundle(Namespace, BundleName)
    end.

'/certs/pem_cache_clean'(post, _Req) ->
    case emqx_mgmt:clean_pem_cache_all() of
        ok ->
            ?NO_CONTENT;
        {error, BadNodes} ->
            Msg = ?ERROR_MSG(?INTERNAL_ERROR, <<"Failed to clean PEM cache on some nodes">>),
            NodeErrors = [
                #{node => Node, reason => emqx_utils:readable_error_msg(Reason)}
             || {Node, Reason} <- BadNodes
            ],
            {500, Msg#{node_errors => NodeErrors}}
    end.

%%-------------------------------------------------------------------------------------------------
%% Examples
%%-------------------------------------------------------------------------------------------------

example_bundle_list() ->
    #{
        <<"list">> =>
            #{
                summary => <<"List">>,
                value => [#{name => <<"bundle1">>}, #{name => <<"bundle2">>}]
            }
    }.

example_file_list() ->
    #{
        <<"list">> =>
            #{
                summary => <<"List">>,
                value => #{
                    ca => #{path => <<"/path/to/bundle/ca.pem">>},
                    chain => #{path => <<"/path/to/bundle/chain.pem">>},
                    key => #{path => <<"/path/to/bundle/key.pem">>},
                    key_password => #{path => <<"/path/to/bundle/key-password.pem">>},
                    acc_key => #{path => <<"/path/to/bundle/acc-key.pem">>}
                }
            }
    }.

example_trusted_cert_list() ->
    #{
        <<"list">> =>
            #{
                summary => <<"List">>,
                value => [
                    #{
                        fingerprint =>
                            <<"9F86D081884C7D659A2FEAA0C55AD015A3BF4F1B2B0B822CD15D6C15B0F00A08">>,
                        subject => <<"CN=Example Root CA,O=Example,C=SE">>,
                        issuer => <<"CN=Example Root CA,O=Example,C=SE">>,
                        serial_number => <<"5A0C3E8F2B71D94C">>,
                        not_before => <<"2026-01-01T00:00:00Z">>,
                        not_after => <<"2036-01-01T00:00:00Z">>
                    }
                ]
            }
    }.

%%-------------------------------------------------------------------------------------------------
%% Internal fns
%%-------------------------------------------------------------------------------------------------

handle_list_bundles(Namespace) ->
    case emqx_managed_certs:list_bundles(Namespace) of
        {ok, Bundles} ->
            Res = bundles_out(Bundles),
            ?OK(Res);
        {error, enoent} ->
            ?OK([]);
        {error, bad_namespace} ->
            ?BAD_REQUEST(bad_namespace_msg());
        {error, Reason} ->
            ?INTERNAL_ERROR(emqx_utils:explain_posix(Reason))
    end.

handle_list_files(Namespace, BundleName) ->
    case emqx_managed_certs:list_managed_files(Namespace, BundleName) of
        {ok, Files} ->
            ?OK(Files);
        {error, enoent} ->
            ?NOT_FOUND(<<"Bundle not found">>);
        {error, bad_namespace} ->
            ?BAD_REQUEST(bad_namespace_msg());
        {error, Reason} ->
            ?INTERNAL_ERROR(emqx_utils:explain_posix(Reason))
    end.

handle_delete_bundle(Namespace, BundleName) ->
    case validate_no_dependencies(Namespace, BundleName) of
        ok ->
            do_handle_delete_bundle(Namespace, BundleName);
        {error, Return} ->
            Return
    end.

do_handle_delete_bundle(Namespace, BundleName) ->
    case emqx_managed_certs:delete_bundle(Namespace, BundleName) of
        ok ->
            ?NO_CONTENT;
        {error, bad_namespace} ->
            ?BAD_REQUEST(bad_namespace_msg());
        {error, Errors} ->
            ?INTERNAL_ERROR(Errors)
    end.

handle_delete_file(Namespace, BundleName, Kind) ->
    case validate_no_dependencies(Namespace, BundleName) of
        ok ->
            do_handle_delete_file(Namespace, BundleName, Kind);
        {error, Return} ->
            Return
    end.

do_handle_delete_file(Namespace, BundleName, Kind) ->
    case emqx_managed_certs:delete_managed_file(Namespace, BundleName, Kind) of
        ok ->
            ?NO_CONTENT;
        {error, bad_namespace} ->
            ?BAD_REQUEST(bad_namespace_msg());
        {error, Errors} ->
            ?INTERNAL_ERROR(Errors)
    end.

validate_no_dependencies(Namespace, BundleName) ->
    case emqx_managed_certs:find_references(Namespace, BundleName) of
        [] ->
            ok;
        [_ | _] = Refs ->
            {error, referenced_response(Refs)}
    end.

referenced_response(Refs) ->
    Msg0 = ?ERROR_MSG(
        ?BAD_REQUEST,
        <<"Cannot delete file or bundle while configurations are depending on it">>
    ),
    RefsByNs = lists:foldl(
        fun({Ns, Path}, Acc) ->
            maps:update_with(Ns, fun(Ps) -> [Path | Ps] end, [Path], Acc)
        end,
        #{},
        Refs
    ),
    {400, Msg0#{referencing_configs => RefsByNs}}.

handle_upload_files(Namespace, BundleName, Files) ->
    case validate_upload_files(Files) of
        ok ->
            do_handle_upload_files(Namespace, BundleName, Files);
        {error, Msg} ->
            ?BAD_REQUEST(Msg)
    end.

do_handle_upload_files(Namespace, BundleName, Files) ->
    %% Special case: if an ACME account key exists, we forbid uploading key and chain
    %% files as it's probably an user error, since ACME client will generate these other
    %% kinds.  Updating CA and the account key itself is fine.
    IsUpdatingChainOrKey =
        is_map_key(?FILE_KIND_CHAIN, Files) orelse
            is_map_key(?FILE_KIND_KEY, Files),
    DoesAccKeyExist = does_acc_key_exist(Namespace, BundleName),
    case DoesAccKeyExist andalso IsUpdatingChainOrKey of
        true ->
            ?BAD_REQUEST(<<"Account key exists; chain and key will be managed by ACME client.">>);
        false ->
            case emqx_managed_certs:add_managed_files(Namespace, BundleName, Files) of
                ok ->
                    ?NO_CONTENT;
                {error, bad_namespace} ->
                    ?BAD_REQUEST(bad_namespace_msg());
                {error, Errors} ->
                    ?INTERNAL_ERROR(Errors)
            end
    end.

handle_merge_ca_certs(Namespace, BundleName, PEM) ->
    case emqx_managed_certs:merge_ca_certs(Namespace, BundleName, PEM) of
        {ok, Result} ->
            ?OK(Result);
        {error, bundle_not_found} ->
            ?NOT_FOUND(<<"Bundle not found">>);
        {error, bad_namespace} ->
            ?BAD_REQUEST(bad_namespace_msg());
        {error, {bad_ca_certs, Msg}} ->
            ?BAD_REQUEST(Msg);
        {error, {read_ca_file, Reason}} ->
            ?INTERNAL_ERROR(emqx_utils:explain_posix(Reason));
        {error, Errors} ->
            ?INTERNAL_ERROR(Errors)
    end.

handle_list_ca_certs(Namespace, BundleName) ->
    case emqx_managed_certs:list_ca_certs(Namespace, BundleName) of
        {ok, Ders} ->
            ?OK(lists:map(fun trusted_cert_out/1, Ders));
        {error, bundle_not_found} ->
            ?NOT_FOUND(<<"Bundle not found">>);
        {error, bad_namespace} ->
            ?BAD_REQUEST(bad_namespace_msg());
        {error, {read_ca_file, Reason}} ->
            ?INTERNAL_ERROR(emqx_utils:explain_posix(Reason))
    end.

%% The fingerprint is computed over the DER, so it is there also for an entry that
%% does not decode as X.509. The caller can then still delete that entry.
trusted_cert_out(Der) ->
    Fingerprint = #{fingerprint => binary:encode_hex(emqx_tls_lib:cert_fingerprint(Der))},
    try public_key:pkix_decode_cert(Der, otp) of
        #'OTPCertificate'{tbsCertificate = TBS} ->
            maps:merge(Fingerprint, tbs_cert_out(Der, TBS))
    catch
        _:_ ->
            Fingerprint
    end.

tbs_cert_out(Der, #'OTPTBSCertificate'{
    serialNumber = Serial,
    validity = #'Validity'{notBefore = NotBefore, notAfter = NotAfter}
}) ->
    #{
        subject => esockd_ssl:peer_cert_subject(Der),
        issuer => esockd_ssl:peer_cert_issuer(Der),
        serial_number => serial_number_hex(Serial),
        not_before => cert_time_rfc3339(NotBefore),
        not_after => cert_time_rfc3339(NotAfter)
    }.

%% As `openssl x509 -serial' prints it: two uppercase hex digits for each byte.
serial_number_hex(Serial) when Serial >= 0 ->
    binary:encode_hex(binary:encode_unsigned(Serial));
serial_number_hex(Serial) ->
    <<"-", (serial_number_hex(-Serial))/binary>>.

%% UTC, so the value does not depend on the time zone of the node that answers.
cert_time_rfc3339(Time) ->
    Seconds = pubkey_cert:time_str_2_gregorian_sec(Time) - ?EPOCH_START,
    bin(calendar:system_time_to_rfc3339(Seconds, [{unit, second}, {offset, "Z"}])).

handle_delete_ca_cert(Namespace, BundleName, Fingerprint0) ->
    maybe
        {ok, Fingerprint} ?= parse_fingerprint(Fingerprint0),
        {ok, Result} ?= emqx_managed_certs:delete_ca_cert(Namespace, BundleName, Fingerprint),
        ?OK(Result)
    else
        {error, bad_fingerprint} ->
            ?BAD_REQUEST(<<"Fingerprint must be a SHA-256 digest in hexadecimal">>);
        {error, bundle_not_found} ->
            ?NOT_FOUND(<<"Bundle not found">>);
        {error, cert_not_found} ->
            ?NOT_FOUND(<<"Certificate not found">>);
        {error, {referenced, Refs}} ->
            referenced_response(Refs);
        {error, bad_namespace} ->
            ?BAD_REQUEST(bad_namespace_msg());
        {error, {read_ca_file, Reason}} ->
            ?INTERNAL_ERROR(emqx_utils:explain_posix(Reason));
        {error, Errors} ->
            ?INTERNAL_ERROR(Errors)
    end.

%% Also accepts the `openssl x509 -fingerprint' form, which separates bytes with colons.
parse_fingerprint(Hex0) ->
    Hex = binary:replace(Hex0, <<":">>, <<>>, [global]),
    try binary:decode_hex(Hex) of
        <<Digest:32/binary>> -> {ok, Digest};
        _ -> {error, bad_fingerprint}
    catch
        error:badarg -> {error, bad_fingerprint}
    end.

ns_bundle_filter(Req, #{method := post} = _Meta) ->
    #{bindings := #{namespace := Namespace}} = Req,
    Res = emqx_hooks:run_fold('namespace.resource_pre_create', [#{namespace => Namespace}], #{
        exists => false
    }),
    case Res of
        #{exists := false} ->
            ?BAD_REQUEST(<<"Managed namespace not found">>);
        #{exists := true} ->
            {ok, Req}
    end;
ns_bundle_filter(Req, _Meta) ->
    {ok, Req}.

%% Checks the content of each uploaded file before any file is written. The error
%% message names the file kind and the reason, never the file content: a key file is
%% secret.
validate_upload_files(Files) ->
    Password = maps:get(?FILE_KIND_KEY_PASSWORD, Files, undefined),
    Kinds = [?FILE_KIND_CA, ?FILE_KIND_CHAIN, ?FILE_KIND_KEY, ?FILE_KIND_ACC_KEY],
    validate_upload_files([{K, maps:get(K, Files)} || K <- Kinds, is_map_key(K, Files)], Password).

validate_upload_files([], _Password) ->
    ok;
validate_upload_files([{Kind, Contents} | Rest], Password) ->
    case validate_upload_file(Kind, Contents, Password) of
        ok ->
            validate_upload_files(Rest, Password);
        {error, Reason} ->
            {error, iolist_to_binary(["Invalid `", atom_to_binary(Kind), "` file: ", Reason])}
    end.

validate_upload_file(Kind, PEM, _Password) when Kind =:= ?FILE_KIND_CA; Kind =:= ?FILE_KIND_CHAIN ->
    explain_pem_error(emqx_tls_lib:validate_certs_pem(PEM));
validate_upload_file(?FILE_KIND_KEY, PEM, Password) ->
    case emqx_tls_lib:validate_key_pem(PEM, Password) of
        {error, #{reason := encrypted_keyfile_missing_password}} ->
            %% The password can be uploaded in a later request, so the key cannot be
            %% decrypted to check it now.
            ok;
        Result ->
            explain_pem_error(Result)
    end;
validate_upload_file(?FILE_KIND_ACC_KEY, PEM, _Password) ->
    %% The bundle holds no password for the ACME account key.
    explain_pem_error(emqx_tls_lib:validate_key_pem(PEM, undefined)).

explain_pem_error(ok) ->
    ok;
explain_pem_error({error, #{reason := not_a_certificate, type := Type}}) ->
    {error, ["PEM entry is not a certificate: ", atom_to_binary(Type)]};
explain_pem_error({error, #{reason := Reason}}) ->
    {error, pem_error_msg(Reason)}.

pem_error_msg(no_certificate_found) ->
    <<"no PEM certificate found">>;
pem_error_msg(failed_to_parse_certfile) ->
    <<"malformed PEM data">>;
pem_error_msg(failed_to_decode_certificate) ->
    <<"malformed X.509 certificate">>;
pem_error_msg(failed_to_parse_keyfile) ->
    <<"expected exactly one PEM private key">>;
pem_error_msg(not_a_private_key) ->
    <<"PEM entry is not a private key">>;
pem_error_msg(failed_to_decode) ->
    <<"malformed private key">>;
pem_error_msg(encrypted_keyfile_missing_password) ->
    <<"encrypted key is not supported">>;
pem_error_msg(bad_password_or_invalid_keyfile) ->
    <<"wrong key_password, or malformed private key">>;
pem_error_msg(Reason) ->
    atom_to_binary(Reason).

does_acc_key_exist(Namespace, BundleName) ->
    case emqx_managed_certs:list_managed_files(Namespace, BundleName) of
        {ok, #{?FILE_KIND_ACC_KEY := _}} ->
            true;
        _ ->
            false
    end.

bad_namespace_msg() ->
    <<"Invalid namespace: cannot resolve a certificate directory for this namespace name">>.

bundles_out(Bundles) ->
    lists:map(fun(Bundle) -> #{<<"name">> => bin(Bundle)} end, Bundles).

mk(Type, Props) -> hoconsc:mk(Type, Props).
ref(Struct) -> hoconsc:ref(?MODULE, Struct).
array(Type) -> hoconsc:array(Type).
bin(X) -> emqx_utils_conv:bin(X).
