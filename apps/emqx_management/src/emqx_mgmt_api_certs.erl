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
    '/certs/ns/:namespace/list'/2,
    '/certs/ns/:namespace/name/:name'/2
]).
-export([ns_bundle_filter/2]).

%%-------------------------------------------------------------------------------------------------
%% Type definitions
%%-------------------------------------------------------------------------------------------------

-define(TAGS, [<<"TLS Management">>]).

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
        "/certs/ns/:namespace/list",
        "/certs/ns/:namespace/name/:name"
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
                validator => fun emqx_resource:validate_name/1,
                desc => ?DESC("param_path_bundle_name")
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
                    [{_Filename, Contents}] = maps:to_list(maps:remove(type, Data0)),
                    Acc#{Type => Contents}
                end,
                #{},
                InputList
            );
        _ ->
            Input
    end;
upload_files_request_body_converter(Input, _HoconOpts) ->
    Input.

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
            Msg = Msg0#{referencing_configs => RefsByNs},
            {error, {400, Msg}}
    end.

handle_upload_files(Namespace, BundleName, Files) ->
    maybe
        ok ?= validate_upload_files(Files),
        ok ?= validate_key_matches_chain(Namespace, BundleName, Files),
        do_handle_upload_files(Namespace, BundleName, Files)
    else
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

validate_upload_file(?FILE_KIND_CA, PEM, _Password) ->
    explain_pem_error(emqx_tls_lib:validate_certs_pem(PEM));
validate_upload_file(?FILE_KIND_CHAIN, PEM, _Password) ->
    explain_pem_error(emqx_tls_lib:validate_cert_chain_pem(PEM));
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
explain_pem_error({error, #{reason := cert_not_issued_by_next, position := Pos}}) ->
    {error, [
        "certificate ",
        integer_to_binary(Pos),
        " is not signed by certificate ",
        integer_to_binary(Pos + 1),
        ". The file must hold one certificate chain, each certificate followed by its issuer"
    ]};
explain_pem_error({error, #{reason := self_signed_cert_not_last, position := Pos}}) ->
    {error, [
        "certificate ",
        integer_to_binary(Pos),
        " is self-signed. Only the last certificate of the chain can be a root CA"
    ]};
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

%% Checks that the key matches the first certificate of the chain, in the bundle as it
%% is after this upload: a file in the request replaces the stored file of the same
%% kind. The chain, the key and the key password can come in separate requests, so the
%% request that completes the set does the check.
validate_key_matches_chain(Namespace, BundleName, Files) ->
    Kinds = [?FILE_KIND_CHAIN, ?FILE_KIND_KEY, ?FILE_KIND_KEY_PASSWORD],
    case maps:with(Kinds, Files) of
        Uploaded when map_size(Uploaded) =:= 0 ->
            ok;
        Uploaded ->
            Stored = read_stored_files(Namespace, BundleName, Kinds),
            check_key_matches_chain(maps:merge(Stored, Uploaded))
    end.

check_key_matches_chain(#{?FILE_KIND_CHAIN := Chain, ?FILE_KIND_KEY := Key} = Bundle) ->
    Password = maps:get(?FILE_KIND_KEY_PASSWORD, Bundle, undefined),
    case emqx_tls_lib:validate_key_matches_cert(Key, Password, Chain) of
        ok ->
            ok;
        {error, #{reason := encrypted_keyfile_missing_password}} ->
            %% Checked when the password is uploaded.
            ok;
        {error, #{reason := key_cert_mismatch}} ->
            {error, <<"`key` does not match the first certificate in `chain`">>};
        {error, #{reason := bad_password_or_invalid_keyfile}} ->
            {error, <<"`key_password` cannot decrypt `key`">>};
        {error, _} = Error ->
            %% A stored file that was uploaded before the files were checked.
            {error, Reason} = explain_pem_error(Error),
            {error, iolist_to_binary(["Cannot check that `key` matches `chain`: ", Reason])}
    end;
check_key_matches_chain(_Bundle) ->
    ok.

read_stored_files(Namespace, BundleName, Kinds) ->
    case emqx_managed_certs:list_managed_files(Namespace, BundleName) of
        {ok, Stored} ->
            maps:filtermap(
                fun(_Kind, #{path := Path}) ->
                    case file:read_file(Path) of
                        {ok, Contents} -> {true, Contents};
                        {error, _} -> false
                    end
                end,
                maps:with(Kinds, Stored)
            );
        {error, _} ->
            #{}
    end.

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
