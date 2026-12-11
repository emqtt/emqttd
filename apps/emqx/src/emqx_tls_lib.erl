%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_tls_lib).

-elvis([{elvis_style, atom_naming_convention, #{regex => "^([a-z][a-z0-9A-Z]*_?)*(_SUITE)?$"}}]).

%% version & cipher suites
-export([
    available_versions/1,
    integral_versions/2,
    default_ciphers/0,
    selected_ciphers/1,
    integral_ciphers/2,
    all_ciphers_set_cached/0,
    cipher_to_rfc/1,
    convert_ciphers_to_rfc/2
]).

%% SSL files
-export([
    ensure_ssl_files_in_mutable_certs_dir/2,
    ensure_ssl_files_in_mutable_certs_dir/3,
    ensure_ssl_files/2,
    ensure_ssl_files/3,
    drop_invalid_certs/1,
    ssl_file_conf_keypaths/0,
    pem_dir/1,
    is_managed_ssl_file/1,
    resolve_cacertfile_path/1,
    cert_fingerprint/1,
    validate_certs_pem/1,
    validate_key_pem/2
]).

-export([
    to_server_opts/2,
    to_client_opts/1,
    to_client_opts/2,
    to_emqtt_client_opts/2,
    ensure_default_certs/1,
    is_cert_configured/1,
    default_certs_if_present/1,
    hostname_check_opts/1
]).

%% ssl:tls_version/0 is not exported.
-type tls_version() :: tlsv1 | 'tlsv1.1' | 'tlsv1.2' | 'tlsv1.3'.

-include("logger.hrl").
-include("emqx_schema.hrl").
-include_lib("emqx/include/emqx_config.hrl").
-include("emqx_managed_certs.hrl").
-include_lib("snabbkaffe/include/trace.hrl").

-define(IS_TRUE(Val), ((Val =:= true) orelse (Val =:= <<"true">>))).
-define(IS_FALSE(Val), ((Val =:= false) orelse (Val =:= <<"false">>))).

-define(SSL_FILE_OPT_PATHS, [
    %% common ssl options
    [<<"keyfile">>],
    [<<"certfile">>],
    [<<"cacertfile">>],
    %% OCSP
    [<<"ocsp">>, <<"issuer_pem">>],
    %% SSO
    [<<"sp_public_key">>],
    [<<"sp_private_key">>]
]).

-define(SSL_FILE_OPT_PATHS_A, [
    [keyfile],
    [certfile],
    [cacertfile],
    [ocsp, issuer_pem]
]).

-define(ALLOW_EMPTY_PEM, [[<<"cacertfile">>], [cacertfile]]).

%% non-empty string
-define(IS_STRING(L), (is_list(L) andalso L =/= [] andalso is_integer(hd(L)))).
%% non-empty list of strings
-define(IS_STRING_LIST(L), (is_list(L) andalso L =/= [] andalso ?IS_STRING(hd(L)))).
-define(NO_PWD(PWD), (PWD =:= undefined orelse PWD =:= "" orelse PWD =:= <<>>)).

-define(SELECTED_CIPHERS, [
    "ECDHE-ECDSA-AES256-GCM-SHA384",
    "ECDHE-RSA-AES256-GCM-SHA384",
    "ECDHE-ECDSA-AES256-SHA384",
    "ECDHE-RSA-AES256-SHA384",
    "ECDH-ECDSA-AES256-GCM-SHA384",
    "ECDH-RSA-AES256-GCM-SHA384",
    "ECDH-ECDSA-AES256-SHA384",
    "ECDH-RSA-AES256-SHA384",
    "DHE-DSS-AES256-GCM-SHA384",
    "DHE-DSS-AES256-SHA256",
    "AES256-GCM-SHA384",
    "AES256-SHA256",
    "ECDHE-ECDSA-AES128-GCM-SHA256",
    "ECDHE-RSA-AES128-GCM-SHA256",
    "ECDHE-ECDSA-AES128-SHA256",
    "ECDHE-RSA-AES128-SHA256",
    "ECDH-ECDSA-AES128-GCM-SHA256",
    "ECDH-RSA-AES128-GCM-SHA256",
    "ECDH-ECDSA-AES128-SHA256",
    "ECDH-RSA-AES128-SHA256",
    "DHE-DSS-AES128-GCM-SHA256",
    "DHE-DSS-AES128-SHA256",
    "AES128-GCM-SHA256",
    "AES128-SHA256",
    "ECDHE-ECDSA-AES256-SHA",
    "ECDHE-RSA-AES256-SHA",
    "DHE-DSS-AES256-SHA",
    "ECDH-ECDSA-AES256-SHA",
    "ECDH-RSA-AES256-SHA",
    "ECDHE-ECDSA-AES128-SHA",
    "ECDHE-RSA-AES128-SHA",
    "DHE-DSS-AES128-SHA",
    "ECDH-ECDSA-AES128-SHA",
    "ECDH-RSA-AES128-SHA",

    %% psk
    "RSA-PSK-AES256-GCM-SHA384",
    "RSA-PSK-AES256-CBC-SHA384",
    "RSA-PSK-AES128-GCM-SHA256",
    "RSA-PSK-AES128-CBC-SHA256",
    "RSA-PSK-AES256-CBC-SHA",
    "RSA-PSK-AES128-CBC-SHA"
]).

%% @doc Validate a given list of desired tls versions.
%% raise an error exception if non of them are available.
%% The input list can be a string/binary of comma separated versions.
-spec integral_versions(tls | dtls, undefined | string() | binary() | [tls_version()]) ->
    [tls_version()].
integral_versions(Type, undefined) ->
    available_versions(Type);
integral_versions(Type, []) ->
    available_versions(Type);
integral_versions(Type, <<>>) ->
    available_versions(Type);
integral_versions(Type, Desired) when ?IS_STRING(Desired) ->
    integral_versions(Type, iolist_to_binary(Desired));
integral_versions(Type, Desired) when is_binary(Desired) ->
    integral_versions(Type, parse_versions(Desired));
integral_versions(Type, DesiredIn) ->
    Available = available_versions(Type),
    Desired = dedup(DesiredIn),
    case lists:filter(fun(V) -> lists:member(V, Available) end, Desired) of
        [] ->
            erlang:error(#{
                reason => no_available_tls_version,
                desired => Desired,
                available => Available
            });
        Filtered ->
            Filtered
    end.

%% @doc Return a set of all ciphers
all_ciphers_set_cached() ->
    case persistent_term:get(?FUNCTION_NAME, false) of
        false ->
            OpenSslNames = all_ciphers(),
            %% Also include the RFC/IANA name for every supported cipher so
            %% configs written in either convention validate. ssl:str_to_suite
            %% accepts both, so we keep both forms in the set for the
            %% schema-side validator.
            RfcNames = [
                try
                    cipher_to_rfc(C)
                catch
                    _:_ -> C
                end
             || C <- OpenSslNames
            ],
            S = sets:from_list(OpenSslNames ++ RfcNames),
            persistent_term:put(?FUNCTION_NAME, S),
            S;
        Set ->
            Set
    end.

%% @doc Convert an OpenSSL cipher name to RFC/IANA format.
-spec cipher_to_rfc(string() | binary()) -> string().
cipher_to_rfc(Cipher) when is_binary(Cipher) ->
    cipher_to_rfc(binary_to_list(Cipher));
cipher_to_rfc(Cipher) ->
    Suite = ssl:str_to_suite(Cipher),
    ssl:suite_to_str(Suite).

%% @doc Convert a list of OpenSSL cipher names to RFC format,
%% filtering against a supported list.
%% Returns {Converted, Unsupported} where both lists contain
%% original cipher name strings.
-spec convert_ciphers_to_rfc([string() | binary()], [string() | binary()]) ->
    {[string()], [string() | binary()]}.
convert_ciphers_to_rfc(Ciphers, Supported) ->
    StrSupported = lists:map(
        fun
            (C) when is_binary(C) -> binary_to_list(C);
            (C) -> C
        end,
        Supported
    ),
    lists:foldr(
        fun(Cipher, {Ok, Bad}) ->
            try cipher_to_rfc(Cipher) of
                Rfc ->
                    case lists:member(Rfc, StrSupported) of
                        true -> {[Rfc | Ok], Bad};
                        false -> {Ok, [Cipher | Bad]}
                    end
            catch
                _:_ ->
                    {Ok, [Cipher | Bad]}
            end
        end,
        {[], []},
        Ciphers
    ).

%% @hidden Return a list of all supported ciphers.
all_ciphers() ->
    all_ciphers(available_versions(all)).

%% @hidden Return a list of (openssl string format) cipher suites.
-spec all_ciphers([tls_version()]) -> [string()].
all_ciphers(['tlsv1.3']) ->
    %% When it's only tlsv1.3 wanted, use 'exclusive' here
    %% because 'all' returns legacy cipher suites too,
    %% which does not make sense since tlsv1.3 can not use
    %% legacy cipher suites.
    ssl:cipher_suites(exclusive, 'tlsv1.3', openssl);
all_ciphers(Versions) ->
    %% assert non-empty
    List = lists:append([ssl:cipher_suites(all, V, openssl) || V <- Versions]),

    %% Some PSK ciphers are both supported by OpenSSL and Erlang, but they need manual add here.
    %% Found by this cmd
    %% openssl ciphers -v|grep ^PSK| awk '{print $1}'| sed  "s/^/\"/;s/$/\"/" | tr "\n" ","
    %% Then remove the ciphers that aren't supported by Erlang
    PSK = [
        "ECDHE-PSK-CHACHA20-POLY1305",
        "PSK-AES256-GCM-SHA384",
        "PSK-AES128-GCM-SHA256",
        "PSK-AES256-CBC-SHA384",
        "PSK-AES256-CBC-SHA",
        "PSK-AES128-CBC-SHA256",
        "PSK-AES128-CBC-SHA"
    ],
    [_ | _] = dedup(List ++ PSK).

%% @doc All Pre-selected TLS ciphers.
default_ciphers() ->
    selected_ciphers(available_versions(all)).

%% @doc Pre-selected TLS ciphers for given versions..
selected_ciphers(Vsns) ->
    All = all_ciphers(Vsns),
    dedup(
        lists:filter(
            fun(Cipher) -> lists:member(Cipher, All) end,
            lists:flatmap(fun do_selected_ciphers/1, Vsns)
        )
    ).

do_selected_ciphers('tlsv1.3') ->
    case lists:member('tlsv1.3', proplists:get_value(available, ssl:versions())) of
        true -> ssl:cipher_suites(exclusive, 'tlsv1.3', openssl);
        false -> []
    end ++ do_selected_ciphers('tlsv1.2');
do_selected_ciphers(_) ->
    ?SELECTED_CIPHERS.

%% @doc Ensure version & cipher-suites integrity.
-spec integral_ciphers([tls_version()], binary() | string() | [string()]) -> [string()].
integral_ciphers(Versions, Ciphers) when Ciphers =:= [] orelse Ciphers =:= undefined ->
    %% not configured
    integral_ciphers(Versions, selected_ciphers(Versions));
integral_ciphers(Versions, Ciphers) when ?IS_STRING_LIST(Ciphers) ->
    %% ensure tlsv1.3 ciphers if none of them is found in Ciphers
    dedup(ensure_tls13_cipher(lists:member('tlsv1.3', Versions), Ciphers));
integral_ciphers(Versions, Ciphers) when is_binary(Ciphers) ->
    %% parse binary
    integral_ciphers(Versions, binary_to_list(Ciphers));
integral_ciphers(Versions, Ciphers) ->
    %% parse comma separated cipher suite names
    integral_ciphers(Versions, string:tokens(Ciphers, ", ")).

%% In case tlsv1.3 is present, ensure tlsv1.3 cipher is added if user
%% did not provide it from config --- which is a common mistake
ensure_tls13_cipher(true, Ciphers) ->
    Tls13Ciphers = selected_ciphers(['tlsv1.3']),
    case lists:any(fun(C) -> lists:member(C, Tls13Ciphers) end, Ciphers) of
        true -> Ciphers;
        false -> Tls13Ciphers ++ Ciphers
    end;
ensure_tls13_cipher(false, Ciphers) ->
    Ciphers.

%% @doc Returns the default available tls/dtls versions.
available_versions(Type) ->
    All = ssl:versions(),
    available_versions(Type, All).

available_versions(tls, All) ->
    proplists:get_value(available, All);
available_versions(dtls, All) ->
    proplists:get_value(available_dtls, All);
available_versions(all, All) ->
    available_versions(tls, All) ++ available_versions(dtls, All).

%% Deduplicate a list without re-ordering the elements.
dedup([]) ->
    [];
dedup(List0) ->
    List = lists:foldl(
        fun(L, Acc) ->
            case lists:member(L, Acc) of
                false -> [L | Acc];
                true -> Acc
            end
        end,
        [],
        List0
    ),
    lists:reverse(List).

%% parse comma separated tls version strings
parse_versions(Versions) ->
    do_parse_versions(split_by_comma(Versions), []).

do_parse_versions([], Acc) ->
    lists:reverse(Acc);
do_parse_versions([V | More], Acc) ->
    case parse_version(V) of
        unknown ->
            ?SLOG(warning, #{msg => "unknown_tls_version_discarded", version => V}),
            do_parse_versions(More, Acc);
        Parsed ->
            do_parse_versions(More, [Parsed | Acc])
    end.

parse_version(<<"dtlsv1.2">>) -> 'dtlsv1.2';
parse_version(<<"dtlsv1">>) -> dtlsv1;
parse_version(<<"tlsv", Vsn/binary>>) -> parse_version(Vsn);
parse_version(<<"v", Vsn/binary>>) -> parse_version(Vsn);
parse_version(<<"1.3">>) -> 'tlsv1.3';
parse_version(<<"1.2">>) -> 'tlsv1.2';
parse_version(<<"1.1">>) -> 'tlsv1.1';
parse_version(<<"1">>) -> 'tlsv1';
parse_version(_) -> unknown.

split_by_comma(Bin) ->
    [trim_space(I) || I <- binary:split(Bin, <<",">>, [global])].

%% trim spaces
trim_space(Bin) ->
    hd([I || I <- binary:split(Bin, <<" ">>), I =/= <<>>]).

%% @doc The input map is a HOCON decoded result of a struct defined as
%% emqx_schema:server_ssl_opts_schema. (NOTE: before schema-checked).
%% `keyfile', `certfile' and `cacertfile' can be either pem format key or certificates,
%% or file path.
%% When PEM format key or certificate is given, it tries to to save them in the given
%% sub-dir in emqx's data_dir, and replace saved file paths for SSL options.
-spec ensure_ssl_files_in_mutable_certs_dir(file:name_all(), undefined | map()) ->
    {ok, undefined | map()} | {error, map()}.
ensure_ssl_files_in_mutable_certs_dir(Dir, SSL) ->
    ensure_ssl_files_in_mutable_certs_dir(Dir, SSL, #{dry_run => false, required_keys => []}).

ensure_ssl_files_in_mutable_certs_dir(_Dir, undefined, _Opts) ->
    {ok, undefined};
ensure_ssl_files_in_mutable_certs_dir(_Dir, #{<<"enable">> := False} = SSL, _Opts) when
    ?IS_FALSE(False)
->
    {ok, SSL};
ensure_ssl_files_in_mutable_certs_dir(_Dir, #{enable := False} = SSL, _Opts) when
    ?IS_FALSE(False)
->
    {ok, SSL};
ensure_ssl_files_in_mutable_certs_dir(Dir, SSL, Opts) ->
    %% NOTE:
    %% Pass Raw Dir to keep the file name hash consistent with the previous version
    ensure_ssl_files(pem_dir(Dir), SSL, Opts#{raw_dir => Dir}).

ensure_ssl_files(Dir, SSL) ->
    ensure_ssl_files(Dir, SSL, #{dry_run => false, required_keys => [], raw_dir => Dir}).
ensure_ssl_files(Dir, SSL, Opts) ->
    RequiredKeys = maps:get(required_keys, Opts, []),
    case ensure_ssl_file_key(SSL, RequiredKeys) of
        ok ->
            KeyPaths = ?SSL_FILE_OPT_PATHS ++ ?SSL_FILE_OPT_PATHS_A,
            ensure_ssl_files_per_key(Dir, SSL, KeyPaths, Opts);
        {error, _} = Error ->
            Error
    end.

ensure_ssl_files_per_key(_Dir, SSL, [], _Opts) ->
    {ok, SSL};
ensure_ssl_files_per_key(Dir, SSL, [KeyPath | KeyPaths], Opts) ->
    case
        ensure_ssl_file(Dir, KeyPath, SSL, emqx_utils_maps:deep_get(KeyPath, SSL, undefined), Opts)
    of
        {ok, NewSSL} ->
            ensure_ssl_files_per_key(Dir, NewSSL, KeyPaths, Opts);
        {error, Reason} ->
            {error, Reason#{which_option => format_key_path(KeyPath)}}
    end.

ensure_ssl_file(_Dir, _KeyPath, SSL, undefined, _Opts) ->
    {ok, SSL};
ensure_ssl_file(Dir, KeyPath, SSL, MaybePem, Opts) ->
    case is_system_default_cacertfile(KeyPath, MaybePem) of
        true -> {ok, SSL};
        false -> ensure_ssl_file_1(Dir, KeyPath, SSL, MaybePem, Opts)
    end.

ensure_ssl_file_1(_Dir, KeyPath, SSL, MaybePem, _Opts) when
    MaybePem =:= "" orelse MaybePem =:= <<"">>
->
    case lists:member(KeyPath, ?ALLOW_EMPTY_PEM) of
        true -> {ok, SSL};
        false -> {error, #{reason => pem_file_path_or_string_is_required}}
    end;
ensure_ssl_file_1(Dir, KeyPath, SSL, MaybePem, Opts) ->
    case is_valid_string(MaybePem) of
        true ->
            DryRun = maps:get(dry_run, Opts, false),
            RawDir = maps:get(raw_dir, Opts, Dir),
            %% RawDir for backward compatibility
            %% when RawDir is not given, it is the same as Dir
            %% to keep the file name hash consistent with the previous version (Depends on RawDir)
            do_ensure_ssl_file(Dir, RawDir, KeyPath, SSL, MaybePem, DryRun);
        false ->
            {error, #{reason => invalid_file_path_or_pem_string}}
    end.

do_ensure_ssl_file(Dir, RawDir, KeyPath, SSL, MaybePem, DryRun) ->
    Type = keypath_to_type(KeyPath),
    Password = resolve_password(maps:get(password, SSL, maps:get(<<"password">>, SSL, undefined))),
    case is_pem(MaybePem) of
        true ->
            maybe
                ok ?= try_validate_pem(MaybePem, Type, Password),
                {ok, Path} ?= save_pem_file(Dir, RawDir, KeyPath, MaybePem, DryRun),
                NewSSL = emqx_utils_maps:deep_put(KeyPath, SSL, Path),
                {ok, NewSSL}
            end;
        false ->
            case is_valid_pem_file(MaybePem, Type, Password) of
                true ->
                    {ok, SSL};
                {error, #{pem_check := enoent}} when DryRun ->
                    {ok, SSL};
                {error, Reason} ->
                    {error, Reason}
            end
    end.

keypath_to_type(KeyPath) when is_list(KeyPath) ->
    case lists:map(fun emqx_utils_conv:bin/1, KeyPath) of
        [<<"certfile">>] ->
            certfile;
        [<<"keyfile">>] ->
            keyfile;
        _ ->
            undefined
    end.

%% @doc Wrap a raw `<<"file://...">>' binary into a secret closure so that
%% `emqx_secret:unwrap/1' at the use site resolves it to the file contents.
%% Pre-config-update validation runs before the schema converter, so the
%% password value in `RawConf' may still be a literal `file://' string here.
resolve_password(<<"file://", _/binary>> = Bin) ->
    emqx_schema_secret:convert_secret(Bin, #{});
resolve_password(Other) ->
    Other.

is_valid_string(Empty) when Empty == <<>>; Empty == "" -> false;
is_valid_string(String) when is_list(String) ->
    io_lib:printable_unicode_list(String);
is_valid_string(Binary) when is_binary(Binary) ->
    case unicode:characters_to_list(Binary, utf8) of
        String when is_list(String) -> is_valid_string(String);
        _Otherwise -> false
    end.

-spec ssl_file_conf_keypaths() -> [_ConfKeypath :: [binary()]].
ssl_file_conf_keypaths() ->
    ?SSL_FILE_OPT_PATHS.

%% Check if it is a valid PEM formatted key.
is_pem(MaybePem) ->
    try
        public_key:pem_decode(MaybePem) =/= []
    catch
        _:_ -> false
    end.

-define(catching(BODY, ON_ERROR),
    try
        {ok, BODY}
    catch
        _:_ -> ON_ERROR
    end
).
-define(catching(BODY), ?catching(BODY, error)).
-doc """
Checks that `PEM` holds one or more X.509 certificates and nothing else, such
as the content of a `certfile` or a `cacertfile`. Each certificate must decode.
""".
-spec validate_certs_pem(binary()) -> ok | {error, #{reason := atom(), type => atom()}}.
validate_certs_pem(PEM) ->
    case ?catching(public_key:pem_decode(PEM)) of
        {ok, []} ->
            {error, #{reason => no_certificate_found}};
        {ok, Entries} ->
            validate_cert_entries(Entries);
        error ->
            {error, #{reason => failed_to_parse_certfile}}
    end.

validate_cert_entries([]) ->
    ok;
validate_cert_entries([{'Certificate', DER, not_encrypted} | Rest]) ->
    case ?catching(public_key:pkix_decode_cert(DER, otp)) of
        {ok, _} -> validate_cert_entries(Rest);
        error -> {error, #{reason => failed_to_decode_certificate}}
    end;
validate_cert_entries([{Type, _DER, _EncryptionData} | _]) ->
    {error, #{reason => not_a_certificate, type => Type}}.

-doc """
Checks that `PEM` holds exactly one private key, and that the key decodes. An
encrypted key is decrypted with `Password`. These are the checks that a
`keyfile` in a TLS configuration gets. A binary password is converted to a
string, as a managed bundle's `key_password` file is converted for `ssl`.
""".
-spec validate_key_pem(binary(), undefined | binary()) -> ok | {error, #{reason := atom()}}.
validate_key_pem(PEM, Password) ->
    do_validate_keyfile(PEM, ensure_str(Password)).

try_validate_pem(PEM, keyfile, Password) ->
    do_validate_keyfile(PEM, Password);
try_validate_pem(PEM, _, _Password) ->
    do_validate_certfile(PEM).

do_validate_certfile(PEM) ->
    maybe
        {ok, [{'Certificate' = Type, DER, not_encrypted} | _]} ?=
            ?catching(public_key:pem_decode(PEM)),
        {ok, _} ?= ?catching(public_key:der_decode(Type, DER)),
        ok
    else
        _ -> {error, #{reason => failed_to_parse_certfile}}
    end.

do_validate_keyfile(PEM, Password) ->
    case ?catching(public_key:pem_decode(PEM)) of
        {ok, [Entry]} ->
            {Type, _DER, _EncryptionData} = Entry,
            %% Ensure it's actually a key type, not a certificate
            case is_key_type(Type) andalso der_decode_file(Entry, Password) of
                {ok, _} ->
                    ok;
                false ->
                    {error, #{reason => not_a_private_key}};
                {error, Reason} ->
                    {error, Reason}
            end;
        _ ->
            {error, #{reason => failed_to_parse_keyfile}}
    end.

is_key_type('RSAPrivateKey') -> true;
is_key_type('ECPrivateKey') -> true;
is_key_type('DSAPrivateKey') -> true;
is_key_type('PrivateKeyInfo') -> true;
is_key_type(_) -> false.

der_decode_file({Type, DER, not_encrypted}, _Password) ->
    ?catching(
        public_key:der_decode(Type, DER), {error, #{reason => failed_to_decode, type => Type}}
    );
der_decode_file({_EncType, _EncDER, _EncryptionData}, Password) when ?NO_PWD(Password) ->
    {error, #{reason => encrypted_keyfile_missing_password}};
der_decode_file({_EncType, _EncDER, _EncryptionData} = EncryptedEntry, Password) ->
    ?catching(
        public_key:pem_entry_decode(EncryptedEntry, emqx_secret:unwrap(Password)),
        {error, #{reason => bad_password_or_invalid_keyfile}}
    ).
-undef(catching).

%% Write the pem file to the given dir.
%% To make it simple, the file is always overwritten.
%% Also a potentially half-written PEM file (e.g. due to power outage)
%% can be corrected with an overwrite.
save_pem_file(Dir, RawDir, KeyPath, PEM, DryRun) ->
    Path = pem_file_path(Dir, RawDir, KeyPath, PEM),
    case filelib:ensure_dir(Path) of
        ok when DryRun ->
            {ok, Path};
        ok ->
            case file:write_file(Path, PEM) of
                ok -> {ok, Path};
                {error, Reason} -> {error, #{failed_to_write_file => Reason, file_path => Path}}
            end;
        {error, Reason} ->
            {error, #{failed_to_create_dir_for => Path, reason => Reason}}
    end.

%% compute the filename for a PEM format key/certificate
%% the filename is prefixed by the option name without the 'file' part
%% and suffixed with the first 8 byets the PEM content's md5 checksum.
%% e.g. key-1234567890abcdef, cert-1234567890abcdef, and cacert-1234567890abcdef
is_managed_ssl_file(Filename) ->
    case string:split(filename:basename(Filename), "-") of
        [_Name, Suffix] -> is_hex_str(Suffix);
        _ -> false
    end.

pem_file_path(Dir, RawDir, KeyPath, PEM) ->
    % NOTE
    % Wee need to have the same filename on every cluster node.
    Segments = lists:map(fun ensure_bin/1, KeyPath),
    Filename0 = iolist_to_binary(lists:join(<<"_">>, Segments)),
    Filename1 = binary:replace(Filename0, <<"file">>, <<>>),
    Fingerprint = crypto:hash(md5, [RawDir, Filename1, PEM]),
    Suffix = binary:encode_hex(binary:part(Fingerprint, 0, 8)),
    Filename = <<Filename1/binary, "-", Suffix/binary>>,
    filename:join([Dir, Filename]).

pem_dir(Dir) ->
    filename:join([emqx:mutable_certs_dir(), Dir]).

is_hex_str(Str) ->
    try
        _ = binary:decode_hex(iolist_to_binary(Str)),
        true
    catch
        error:badarg -> false
    end.

%% @doc Returns 'true' when the file is a valid pem, otherwise {error, Reason}.
is_valid_pem_file(Path0, Type, Password) ->
    Path = resolve_cert_path_for_read(Path0),
    case is_valid_filename(Path) of
        true ->
            case file:read_file(Path) of
                {ok, PEM} ->
                    case is_pem(PEM) andalso try_validate_pem(PEM, Type, Password) of
                        ok ->
                            true;
                        {error, Reason} ->
                            {error, Reason#{file_path => Path}};
                        false ->
                            {error, #{pem_check => not_pem, file_path => Path}}
                    end;
                {error, Reason} ->
                    {error, #{pem_check => Reason, file_path => Path}}
            end;
        false ->
            %% do not report path because the content can be huge
            {error, #{pem_check => not_pem, file_path => not_file_path}}
    end.

%% no controle chars 0-31
%% the input is always string for this function
is_valid_filename(Path) ->
    lists:all(fun(C) -> C >= 32 end, Path).

-doc """
Returns the fingerprint of a certificate: the SHA-256 digest of its DER
encoding, as 32 raw bytes. The DER does not have to decode as X.509.
""".
-spec cert_fingerprint(public_key:der_encoded()) -> binary().
cert_fingerprint(DER) when is_binary(DER) ->
    crypto:hash(sha256, DER).

%% @doc Input and output are both HOCON-checked maps, with invalid SSL
%% file options dropped.
%% This is to give a feedback to the front-end or management API caller
%% so they are forced to upload a cert file, or use an existing file path.
-spec drop_invalid_certs(map()) -> map().
drop_invalid_certs(#{enable := False} = SSL) when ?IS_FALSE(False) ->
    lists:foldl(fun emqx_utils_maps:deep_remove/2, SSL, ?SSL_FILE_OPT_PATHS_A);
drop_invalid_certs(#{<<"enable">> := False} = SSL) when ?IS_FALSE(False) ->
    lists:foldl(fun emqx_utils_maps:deep_remove/2, SSL, ?SSL_FILE_OPT_PATHS);
drop_invalid_certs(#{enable := True} = SSL) when ?IS_TRUE(True) ->
    do_drop_invalid_certs(?SSL_FILE_OPT_PATHS_A, SSL);
drop_invalid_certs(#{<<"enable">> := True} = SSL) when ?IS_TRUE(True) ->
    do_drop_invalid_certs(?SSL_FILE_OPT_PATHS, SSL).

do_drop_invalid_certs([], SSL) ->
    SSL;
do_drop_invalid_certs([KeyPath | KeyPaths], SSL) ->
    Type = keypath_to_type(KeyPath),
    Password = resolve_password(maps:get(password, SSL, maps:get(<<"password">>, SSL, undefined))),
    case emqx_utils_maps:deep_get(KeyPath, SSL, undefined) of
        undefined ->
            do_drop_invalid_certs(KeyPaths, SSL);
        PemOrPath ->
            case
                is_system_default_cacertfile(KeyPath, PemOrPath) orelse
                    is_valid_pem_file(PemOrPath, Type, Password)
            of
                true ->
                    do_drop_invalid_certs(KeyPaths, SSL);
                {error, _} ->
                    do_drop_invalid_certs(KeyPaths, emqx_utils_maps:deep_remove(KeyPath, SSL))
            end
    end.

%% @doc Convert hocon-checked ssl server options (map()) to
%% proplist accepted by ssl library.
%% Every field defined in `emqx_schema:server_ssl_opts_schema/2` is
%% taken care of, except for:
%%  * `ocsp`: current machinery is tied to `emqx_listeners`, this
%%            is where OCSP setup is happening.
%% If you plan to make changes here, please take care to follow the
%% spec and avoid introducing options not recognizable by `ssl`.
-spec to_server_opts(tls | dtls, map()) -> [ssl:tls_server_option()].
to_server_opts(Type, Opts) ->
    Versions = integral_versions(Type, conf_get_opt(versions, Opts)),
    Ciphers = integral_ciphers(Versions, conf_get_opt(ciphers, Opts)),
    DefaultUserLookupFun =
        case Versions of
            ['tlsv1.3'] -> undefined;
            [_ | _] -> {fun emqx_tls_psk:lookup/3, undefined}
        end,
    TLSServerOpts = [
        {versions, Versions},
        {ciphers, Ciphers}
        | emqx_utils:flattermap(
            fun(Extractor) -> conf_extract_opt(Extractor, Opts) end,
            [
                {cacerts, fun conf_get_opt/2},
                {depth, fun conf_get_opt/2},
                {dhfile, fun conf_get_opt/2},
                {verify, fun conf_get_opt/2},
                {fail_if_no_peer_cert, fun conf_get_opt/2},
                {secure_renegotiate, fun conf_get_opt/2, #{omit_if => true}},
                {honor_cipher_order, fun conf_get_opt/2},
                {client_renegotiation, fun conf_get_opt/2, #{omit_if => true}},
                {handshake_timeout, fun conf_get_opt/2},
                {user_lookup_fun, fun conf_get_opt/2, #{default => DefaultUserLookupFun}},
                {log_level, fun conf_get_opt/2},
                {hibernate_after, fun conf_get_opt/2},
                {reuse_sessions, fun conf_get_opt/2, #{omit_if => true}},
                {session_tickets, fun conf_get_opt/2, #{omit_if => disabled}},
                %% esockd-only
                {gc_after_handshake, fun conf_get_opt/2, #{omit_if => false}},
                {crl_check, conf_crl_check(Opts)},
                {crl_cache, conf_crl_cache(Opts)}
            ]
        )
    ],
    CertsOpts = resolve_managed_certs(conf_get_opt(managed_certs, Opts), Opts),
    %% Add stateless_tickets_seed from node config if not empty
    Seed = emqx_config:get([node, tls_stateless_tickets_seed], <<>>),
    TLSServerOptsWithSeed =
        case Seed of
            <<>> -> TLSServerOpts;
            _ -> [{stateless_tickets_seed, Seed} | TLSServerOpts]
        end,
    TLSAuthExt = lists:append(
        emqx_tls_lib_auth_ext:opt_partial_chain(Opts),
        emqx_tls_lib_auth_ext:opt_verify_fun(Opts)
    ),
    ensure_no_early_data(
        session_tickets(
            ensure_valid_options(TLSServerOptsWithSeed ++ CertsOpts ++ TLSAuthExt)
        )
    ).

conf_crl_check(#{enable_crl_check := true}) ->
    %% `{crl_check, true}' doesn't work
    peer;
conf_crl_check(#{}) ->
    undefined.

conf_crl_cache(#{enable_crl_check := true}) ->
    HTTPTimeout = emqx_config:get([crl_cache, http_timeout], timer:seconds(15)),
    {emqx_ssl_crl_cache, {internal, [{http, HTTPTimeout}]}};
conf_crl_cache(#{}) ->
    undefined.

%% @doc Convert hocon-checked tls client options (map()) to
%% proplist accepted by ssl library.
-spec to_client_opts(map()) -> [ssl:tls_client_option()].
to_client_opts(Opts) ->
    to_client_opts(tls, Opts).

%% @doc Convert hocon-checked tls or dtls client options (map()) to
%% proplist accepted by ssl library.
%% Every field defined in `emqx_schema:server_ssl_opts_schema/2` is
%% taken care of, except for:
%%  * `dhfile`
%%  * `cacerts`
%%  * `log_level`
%%  * `hibernate_after`
%%  * `partial_chain`: mostly makes sense in server context.
%%  * `verify_peer_ext_key_usage`: mostly makes sense in server context.
-spec to_client_opts(tls | dtls, map()) -> [ssl:tls_client_option()].
to_client_opts(Type, Opts = #{enable := true}) ->
    Versions = integral_versions(Type, conf_get_opt(versions, Opts)),
    Ciphers = integral_ciphers(Versions, conf_get_opt(ciphers, Opts)),
    Verify = conf_get_opt(verify, Opts, verify_none),
    TLSClientOpts0 =
        [
            {versions, Versions},
            {ciphers, Ciphers},
            {verify, Verify}
            | emqx_utils:flattermap(
                fun(Extractor) -> conf_extract_opt(Extractor, Opts) end,
                [
                    {depth, fun conf_get_opt/2},
                    {verify, fun conf_get_opt/2},
                    {middlebox_comp_mode, fun conf_get_opt/2, #{omit_if => true}},
                    {server_name_indication, fun conf_get_sni/2},
                    {customize_hostname_check, customize_hostname_check(Verify)},
                    {reuse_sessions, fun conf_get_opt/2, #{omit_if => true}},
                    {secure_renegotiate, fun conf_get_opt/2, #{omit_if => true}}
                ]
            )
        ],
    CertsOpts = resolve_managed_certs(conf_get_opt(managed_certs, Opts), Opts),
    TLSClientOpts = ensure_trusted_certs(
        Verify, CertsOpts ++ TLSClientOpts0 ++ hostname_check_opts(Opts)
    ),
    ensure_valid_options(TLSClientOpts);
to_client_opts(_Type, #{}) ->
    [].

-doc """
Points a server at the node's default certificate bundle when it has no
certificate of its own, generating that bundle if this node does not have one
yet.

Applied to *checked* configuration at listener start, immediately before
`to_server_opts/2', and deliberately never to raw configuration. Raw
configuration is what gets persisted and what later REST updates deep-merge
against, so a bundle injected there would outlive the listener start and read
back as a certificate the operator had configured, which they did not.

Kept out of `to_server_opts/2' for the same reason it is kept out of raw
configuration: that function is a plain conversion from configuration to `ssl'
options, and this is a decision about what the configuration should have been.

Returns `{error, Reason}' when the node has no default certificate and cannot
generate one. The caller declines to start that server: `ssl' would accept a
listener with no certificate and only fail each handshake afterwards, with an
alert that names no cause.
""".
-spec ensure_default_certs(map()) -> {ok, map()} | {error, map()}.
ensure_default_certs(Opts) ->
    case is_cert_configured(Opts) of
        true ->
            {ok, Opts};
        false ->
            case emqx_default_cert:ensure_localhost_bundle() of
                {ok, Files} ->
                    {ok, use_default_certs(Opts, Files)};
                {error, Reason} ->
                    %% Returning the configuration unchanged would leave a TLS
                    %% server with no certificate at all. `ssl' accepts that at
                    %% listen time and only fails each handshake afterwards, with
                    %% an alert that names no cause, so the server would bind its
                    %% port, look healthy and serve nobody. Report the failure
                    %% here, where the cause is known, and let the caller decline
                    %% to start that server.
                    {error, #{
                        error => <<"no_default_tls_certificate">>,
                        bundle => ?NODE_DEFAULT_CERT_BUNDLE_NAME,
                        reason => Reason
                    }}
            end
    end.

-doc """
Points this configuration at the node's default certificate only if the node
already has one, generating nothing.

Use this for a configuration that is being read rather than served, such as the
one a running listener is being updated away from. Generating there would create
a key as a side effect of inspecting one. A node with no bundle yet is not an
error here: the configuration is simply left as it is.
""".
-spec default_certs_if_present(map()) -> map().
default_certs_if_present(Opts) ->
    case is_cert_configured(Opts) of
        true ->
            Opts;
        false ->
            case emqx_default_cert:localhost_bundle() of
                {ok, Files} -> use_default_certs(Opts, Files);
                {error, _NoBundle} -> Opts
            end
    end.

%% Names the bundle's files directly rather than pointing `managed_certs' at it.
%% Resolving a managed bundle replaces the whole certificate triple, which would
%% drop a `cacertfile' the configuration sets to verify peers with.
use_default_certs(Opts, Files) ->
    #{
        ?FILE_KIND_CHAIN := #{path := Chain},
        ?FILE_KIND_KEY := #{path := Key}
    } = Files,
    use_default_cacertfile(Opts#{certfile => Chain, keyfile => Key}, Files).

%% The bundle a node generates for itself holds no `ca' file, but an operator can
%% install their own under the same name, and theirs may carry one. Use it, so a
%% listener that verifies peers has the trust anchor its bundle came with.
%%
%% A `cacertfile' the configuration names wins: the bundle only fills a slot
%% nothing else does. A file holding no certificate is ignored rather than
%% passed on, because `ssl' refuses to start a listener with such a `cacertfile'.
use_default_cacertfile(Opts, #{?FILE_KIND_CA := #{path := Path}}) ->
    case is_configured(conf_get_opt(cacertfile, Opts)) of
        true ->
            Opts;
        false ->
            case holds_certificate(Path) of
                true ->
                    Opts#{cacertfile => Path};
                false ->
                    ?SLOG(warning, #{
                        msg => "ignored_default_tls_ca_file_without_certificate",
                        bundle => ?NODE_DEFAULT_CERT_BUNDLE_NAME,
                        file => Path
                    }),
                    Opts
            end
    end;
use_default_cacertfile(Opts, _Files) ->
    Opts.

holds_certificate(Path) ->
    case file:read_file(Path) of
        {ok, PEM} -> is_pem(PEM);
        {error, _} -> false
    end.

-doc """
Whether this configuration names a server certificate of its own, by file or by
managed bundle. Empty values do not count: the schema can leave a key present
and unset.

`cacertfile' is deliberately not one of the keys. It names the authority used to
verify peers, not this server's own identity, so a listener that sets only a
`cacertfile' to require client certificates still has no certificate to present
and still wants the default one.
""".
-spec is_cert_configured(map()) -> boolean().
is_cert_configured(Opts) ->
    lists:any(
        fun(Key) -> is_configured(conf_get_opt(Key, Opts)) end,
        [certfile, keyfile, managed_certs]
    ).

%% Not all of these are shapes the schema can produce. Most callers pass checked
%% configuration, but `emqx_dashboard_listener_config' passes a request's own
%% `ssl_options', which has only been through a converter: there, `null' is how
%% a request clears a value, and an empty map is an emptied `managed_certs'
%% object. If that caller ever goes, the clauses below can go with it.
is_configured(undefined) -> false;
is_configured(null) -> false;
is_configured(<<>>) -> false;
%% Also covers "": an empty string is an empty list.
is_configured([]) -> false;
is_configured(Map) when is_map(Map) -> map_size(Map) > 0;
is_configured(_Other) -> true.

%% A client that verifies its peer and names no CA trusts `node.trusted_certs'.
%% `verify_none' is left as it is: `ssl' opens `cacertfile' even when it does not verify.
ensure_trusted_certs(verify_peer, Opts) ->
    case has_ca_opt(Opts) of
        true ->
            Opts;
        false ->
            case application:get_env(emqx, trusted_certs_path) of
                {ok, Path} -> [{cacertfile, Path} | lists:keydelete(cacertfile, 1, Opts)];
                undefined -> Opts
            end
    end;
ensure_trusted_certs(_Verify, Opts) ->
    Opts.

has_ca_opt(Opts) ->
    lists:any(
        fun
            ({cacertfile, V}) -> V =/= undefined andalso V =/= "" andalso V =/= <<>>;
            ({cacerts, _}) -> true;
            (_) -> false
        end,
        Opts
    ).

-doc """
Converts hocon-checked TLS client options (a map) to the option list that the
`emqtt' client takes. `Namespace' is the namespace of the resource that owns the
options.

Unlike `to_client_opts/1', the configured options are passed on as they are. So
`emqtt' and `ssl' apply their own defaults, for example for cipher suites, and a
configured file that does not exist makes the connection fail. Only these
options change:

* A `managed_certs' reference is replaced with the files of the bundle. A
  resource in a namespace can only use a bundle of its own namespace.
* CA options follow the node trust settings, including an explicit `system_default'.
* `middlebox_comp_mode' is left out when TLS 1.3 is not enabled, because `ssl'
  accepts it only together with TLS 1.3.
""".
-spec to_emqtt_client_opts(emqx_config:maybe_namespace(), map()) ->
    {ok, [ssl:tls_client_option()]} | {error, map()}.
to_emqtt_client_opts(Namespace, #{enable := true} = Opts0) ->
    Opts = drop_middlebox_comp_mode_without_tls13(
        maps:without([enable, managed_certs, hostname_check], Opts0)
    ),
    HostnameOpts = hostname_check_opts(Opts0),
    case conf_get_opt(managed_certs, Opts0) of
        undefined ->
            {ok, emqtt_trust_opts(maps:to_list(Opts)) ++ HostnameOpts};
        Ref ->
            maybe
                {ok, CertOpts} ?= resolve_owned_managed_certs(Namespace, Ref),
                OtherOpts = maps:without([cacertfile, certfile, keyfile, password], Opts),
                {ok, emqtt_trust_opts(CertOpts ++ maps:to_list(OtherOpts)) ++ HostnameOpts}
            end
    end;
to_emqtt_client_opts(_Namespace, #{}) ->
    {ok, []}.

emqtt_trust_opts(Opts) ->
    case is_system_default(proplists:get_value(cacertfile, Opts)) of
        true ->
            Rest = lists:keydelete(cacertfile, 1, Opts),
            case system_default_ca_opt() of
                {cacertfile, undefined} -> Rest;
                CA -> [CA | Rest]
            end;
        false ->
            ensure_trusted_certs(proplists:get_value(verify, Opts), Opts)
    end.

resolve_owned_managed_certs(OwnerNamespace, Ref) ->
    Namespace = conf_get_opt(namespace, Ref, ?global_ns),
    case OwnerNamespace =:= ?global_ns orelse Namespace =:= OwnerNamespace of
        true ->
            try
                {ok, resolve_managed_certs(Ref, #{})}
            catch
                throw:Reason -> {error, Reason}
            end;
        false ->
            {error, #{
                error => <<"managed_certs_bundle_not_allowed">>,
                namespace => OwnerNamespace,
                bundle => conf_get_opt(bundle_name, Ref)
            }}
    end.

drop_middlebox_comp_mode_without_tls13(#{versions := Versions} = Opts) when is_list(Versions) ->
    case lists:member('tlsv1.3', Versions) of
        true -> Opts;
        false -> maps:remove(middlebox_comp_mode, Opts)
    end;
drop_middlebox_comp_mode_without_tls13(Opts) ->
    Opts.

resolve_managed_certs(undefined, Opts) ->
    Password = conf_get_password(password, Opts),
    Keyfile = resolve_keyfile(Password, Opts),
    [
        {password, Password},
        {keyfile, Keyfile},
        {certfile, resolve_certfile(certfile, Opts)},
        resolve_cacertfile(Opts)
    ];
resolve_managed_certs([FirstCertOpts | _] = ManagedCertOpts, Opts) ->
    DefaultOpts = resolve_managed_certs(FirstCertOpts, Opts),
    SNIFnOpts = mk_managed_certs_sni_fun(ManagedCertOpts, Opts),
    %% Note: we currently do not support dynamic certificate selection in conjunction with
    %% OCSP stapling.  This is checked in the schema.  Therefore, no need to compose the
    %% two SNI functions.
    SNIFnOpts ++ DefaultOpts;
resolve_managed_certs(#{} = ManagedCertOpts, _Opts) ->
    Namespace = conf_get_opt(namespace, ManagedCertOpts, ?global_ns),
    BundleName = conf_get_opt(bundle_name, ManagedCertOpts),
    case emqx_managed_certs:list_managed_files(Namespace, BundleName) of
        {ok, ManagedFiles} ->
            CertOpts = maps:fold(
                fun
                    (?FILE_KIND_CA, #{path := CAPath}, Acc) ->
                        [{cacertfile, absolute_path(ensure_str(CAPath))} | Acc];
                    (?FILE_KIND_CHAIN, #{path := ChainPath}, Acc) ->
                        [{certfile, ensure_str(ChainPath)} | Acc];
                    (?FILE_KIND_KEY, #{path := KeyPath}, Acc) ->
                        [{keyfile, ensure_str(KeyPath)} | Acc];
                    (?FILE_KIND_KEY_PASSWORD, #{path := KeyPasswordPath}, Acc) ->
                        Context = #{namespace => Namespace, bundle => BundleName},
                        Password = read_contents(KeyPasswordPath, Context),
                        [{password, ensure_str(Password)} | Acc];
                    (_Kind, _Path, Acc) ->
                        Acc
                end,
                [],
                ManagedFiles
            ),
            Context = #{namespace => Namespace, bundle_name => BundleName},
            verify_required_managed_files_are_present(CertOpts, Context),
            CertOpts;
        {error, Reason} ->
            throw(#{
                error => <<"failed_to_resolve_managed_certs">>,
                dir => emqx_managed_certs:dir(Namespace, BundleName),
                namespace => Namespace,
                bundle => BundleName,
                reason => emqx_utils:explain_posix(Reason)
            })
    end.

mk_managed_certs_sni_fun([_ | _] = ManagedCertOpts, Opts) ->
    PerSNIOpts =
        lists:foldl(
            fun(MCOpts, Acc) ->
                case conf_get_opt(sni, MCOpts) of
                    undefined ->
                        Acc;
                    SNI ->
                        Acc#{ensure_str(SNI) => resolve_managed_certs(MCOpts, Opts)}
                end
            end,
            #{},
            ManagedCertOpts
        ),
    case map_size(PerSNIOpts) == 0 of
        true ->
            [];
        false ->
            SNIFn = emqx_const_v1:make_managed_certs_sni_fun(PerSNIOpts),
            [{sni_fun, SNIFn}]
    end.

read_contents(Path, Context) ->
    case file:read_file(Path) of
        {ok, Contents} ->
            Contents;
        {error, Reason} ->
            throw(Context#{
                error => <<"failed_to_read_managed_file">>,
                path => Path,
                reason => emqx_utils:explain_posix(Reason)
            })
    end.

verify_required_managed_files_are_present(Opts, Context) ->
    Required = [?FILE_KIND_CHAIN, ?FILE_KIND_KEY],
    Missing =
        lists:foldl(
            fun
                ({cacertfile, _}, Acc) ->
                    Acc -- [?FILE_KIND_CA];
                ({certfile, _}, Acc) ->
                    Acc -- [?FILE_KIND_CHAIN];
                ({keyfile, _}, Acc) ->
                    Acc -- [?FILE_KIND_KEY];
                ({password, _}, Acc) ->
                    Acc -- [?FILE_KIND_KEY_PASSWORD];
                (_, Acc) ->
                    Acc
            end,
            Required,
            Opts
        ),
    case Missing of
        [] ->
            ok;
        [_ | _] ->
            ?tp(error, "missing_required_managed_cert_files", Context#{missing => Missing}),
            ok
    end.

%% @doc The ssl client options for the `hostname_check' field of hocon-checked
%% tls client options (map()). For callers that pass the rest of the map to
%% ssl as is, which must also drop the `hostname_check' key itself.
-spec hostname_check_opts(map()) -> [ssl:tls_client_option()].
hostname_check_opts(Opts) ->
    Verify = conf_get_opt(verify, Opts, verify_none),
    HostnameCheck = conf_get_opt(hostname_check, Opts, san_only),
    case {Verify, HostnameCheck} of
        {verify_peer, San} when San =:= san_or_common_name; San =:= <<"san_or_common_name">> ->
            [
                {verify_fun,
                    emqx_tls_lib_const_v1:make_tls_verify_fun(
                        hostname_check_san_or_common_name, []
                    )}
            ];
        _ ->
            []
    end.

customize_hostname_check(verify_none) ->
    undefined;
customize_hostname_check(verify_peer) ->
    %% allow wildcard certificates
    [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}].

conf_extract_opt({Name, Fun}, Opts) ->
    conf_extract_opt({Name, Fun, #{}}, Opts);
conf_extract_opt({Name, Fun, Extra}, Opts) when is_function(Fun, 2) ->
    V0 = Fun(Name, Opts),
    conf_extract_opt(Name, V0, Extra);
conf_extract_opt({Name, V0, Extra}, _Opts) ->
    conf_extract_opt(Name, V0, Extra).

conf_extract_opt(Name, V0, Extra) ->
    V1 = emqx_maybe:define(V0, maps:get(default, Extra, undefined)),
    case V1 of
        undefined -> [];
        "" -> [];
        V when map_get(omit_if, Extra) == V -> [];
        V -> {Name, V}
    end.

resolve_cert_path_for_read_strict(Path) ->
    case resolve_cert_path_for_read(Path) of
        undefined ->
            undefined;
        "" ->
            %% An empty optional CA file path means no CA file is configured.
            undefined;
        ResolvedPath ->
            case filelib:is_regular(ResolvedPath) of
                true ->
                    ResolvedPath;
                false ->
                    PathToLog = ensure_str(Path),
                    LogData =
                        case PathToLog =:= ResolvedPath of
                            true ->
                                #{path => PathToLog};
                            false ->
                                #{path => PathToLog, resolved_path => ResolvedPath}
                        end,
                    ?SLOG(error, LogData#{msg => "cert_file_not_found"}),
                    undefined
            end
    end.

resolve_cert_path_for_read(Path) ->
    emqx_schema:naive_env_interpolation(Path).

ensure_valid_options(Options) ->
    Versions = proplists:get_value(versions, Options),
    lists:filter(
        fun({_, V}) -> V =/= undefined andalso V =/= "" end,
        ensure_valid_options(Options, Versions, [])
    ).

ensure_valid_options([], _, Acc) ->
    lists:reverse(Acc);
ensure_valid_options([{K, V} | T], Versions, Acc) ->
    case tls_option_compatible_versions(K) of
        all ->
            ensure_valid_options(T, Versions, [{K, V} | Acc]);
        CompatibleVersions ->
            case Versions -- CompatibleVersions of
                %% No intersection.
                Versions ->
                    ?SLOG(warning, #{
                        msg => "drop_incompatible_tls_option", option => K, versions => Versions
                    }),
                    ensure_valid_options(T, Versions, Acc);
                _ ->
                    ensure_valid_options(T, Versions, [{K, V} | Acc])
            end
    end.

%% Ensure early_data (0-RTT) is disabled when session_tickets is enabled.
%% 0-RTT is hard-coded to disabled because EMQX does not offer stateful session tickets.
%% With stateless tickets, anyone who captures a session ticket can replay it, and there is no
%% server-side state to prevent replay attacks. The nature of MQTT CONNECT replay can be a DoS
%% attack since a replayed CONNECT packet with the same client ID forces existing clients to go
%% offline (session takeover). Without stateful ticket tracking, EMQX cannot distinguish
%% between legitimate resumption and malicious replay of early data.
%% Additionally, bloom filters for anti-replay protection are not configured, and even if they were,
%% they are local to each node and would not be effective in a cluster environment.
ensure_no_early_data(Opts) ->
    case lists:keyfind(session_tickets, 1, Opts) of
        false ->
            Opts;
        {_, _} ->
            %% session_tickets is present, ensure early_data is disabled
            [{early_data, disabled} | lists:keydelete(early_data, 1, Opts)]
    end.

%% Ensure session_tickets and stateless_tickets_seed are always addeed together
%% Silently drop stateless_tickets_seed if session_tickets is not found
%% Emit a error log if session_tickets is configured, but stateless_tickets_seed is not
session_tickets(Opts) ->
    case lists:keyfind(session_tickets, 1, Opts) of
        false ->
            lists:keydelete(stateless_tickets_seed, 1, Opts);
        {_, _} ->
            case lists:keyfind(stateless_tickets_seed, 1, Opts) of
                false ->
                    ?SLOG(error, #{
                        msg => "cannot_enable_tls_1_3_session_resumption",
                        cause => "node.tls_stateless_tickets_seed is not configured"
                    }),
                    lists:keydelete(session_tickets, 1, Opts);
                {_, _} ->
                    Opts
            end
    end.

%% see otp/lib/ssl/src/ssl.erl, `assert_option_dependency/4`
tls_option_compatible_versions(beast_mitigation) ->
    [dtlsv1, 'tlsv1'];
tls_option_compatible_versions(padding_check) ->
    [dtlsv1, 'tlsv1'];
tls_option_compatible_versions(client_renegotiation) ->
    [dtlsv1, 'dtlsv1.2', 'tlsv1', 'tlsv1.1', 'tlsv1.2'];
tls_option_compatible_versions(reuse_session) ->
    [dtlsv1, 'dtlsv1.2', 'tlsv1', 'tlsv1.1', 'tlsv1.2'];
tls_option_compatible_versions(reuse_sessions) ->
    [dtlsv1, 'dtlsv1.2', 'tlsv1', 'tlsv1.1', 'tlsv1.2'];
tls_option_compatible_versions(secure_renegotiate) ->
    [dtlsv1, 'dtlsv1.2', 'tlsv1', 'tlsv1.1', 'tlsv1.2'];
tls_option_compatible_versions(next_protocol_advertised) ->
    [dtlsv1, 'dtlsv1.2', 'tlsv1', 'tlsv1.1', 'tlsv1.2'];
tls_option_compatible_versions(client_preferred_next_protocols) ->
    [dtlsv1, 'dtlsv1.2', 'tlsv1', 'tlsv1.1', 'tlsv1.2'];
tls_option_compatible_versions(psk_identity) ->
    [dtlsv1, 'dtlsv1.2', 'tlsv1', 'tlsv1.1', 'tlsv1.2'];
tls_option_compatible_versions(srp_identity) ->
    [dtlsv1, 'dtlsv1.2', 'tlsv1', 'tlsv1.1', 'tlsv1.2'];
tls_option_compatible_versions(user_lookup_fun) ->
    [dtlsv1, 'dtlsv1.2', 'tlsv1', 'tlsv1.1', 'tlsv1.2'];
tls_option_compatible_versions(early_data) ->
    ['tlsv1.3'];
tls_option_compatible_versions(certificate_authorities) ->
    ['tlsv1.3'];
tls_option_compatible_versions(cookie) ->
    ['tlsv1.3'];
tls_option_compatible_versions(key_update_at) ->
    ['tlsv1.3'];
tls_option_compatible_versions(anti_replay) ->
    ['tlsv1.3'];
tls_option_compatible_versions(session_tickets) ->
    ['tlsv1.3'];
tls_option_compatible_versions(supported_groups) ->
    ['tlsv1.3'];
tls_option_compatible_versions(use_ticket) ->
    ['tlsv1.3'];
tls_option_compatible_versions(_) ->
    all.

-spec conf_get_opt(atom(), map()) -> any() | undefined.
conf_get_opt(Key, Options) ->
    conf_get_opt(Key, Options, undefined).

-spec conf_get_opt(atom(), map(), Default :: any()) -> any().
conf_get_opt(Key, Options, Default) ->
    case maps:find(Key, Options) of
        {ok, Value} ->
            Value;
        _Otherwise ->
            maps:get(atom_to_binary(Key, utf8), Options, Default)
    end.

resolve_keyfile(Password, Options) ->
    case resolve_cert_path_for_read_strict(conf_get_opt(keyfile, Options)) of
        undefined ->
            undefined;
        Path ->
            case is_valid_pem_file(Path, keyfile, Password) of
                true ->
                    Path;
                {error, Reason} ->
                    ?SLOG(error, Reason#{msg => "bad_keyfile_ignored"}),
                    undefined
            end
    end.

resolve_certfile(Key, Options) ->
    case resolve_cert_path_for_read_strict(conf_get_opt(Key, Options)) of
        undefined ->
            undefined;
        Path ->
            case is_valid_pem_file(Path, Key, undefined) of
                true ->
                    Path;
                {error, Reason} ->
                    ?SLOG(error, Reason#{msg => "invalid_pem_file_ignored"}),
                    undefined
            end
    end.

resolve_cacertfile(Opts) ->
    case is_system_default(conf_get_opt(cacertfile, Opts)) of
        true -> system_default_ca_opt();
        false -> {cacertfile, absolute_path(resolve_certfile(cacertfile, Opts))}
    end.

%% The CA option for `cacertfile = system_default'.
%% Returns `{cacertfile, Path}' when `node.trusted_certs' resolved to a file.
%% Otherwise returns `{cacerts, Certs}' with the CA certificates that OTP loads
%% from the OS, or `{cacertfile, undefined}' when OTP cannot load them.
system_default_ca_opt() ->
    case application:get_env(emqx, trusted_certs_path) of
        {ok, Path} ->
            {cacertfile, Path};
        undefined ->
            try
                {cacerts, public_key:cacerts_get()}
            catch
                _:_ -> {cacertfile, undefined}
            end
    end.

-doc """
Resolve a `cacertfile` value to a file path, for clients that take a path and not
`ssl` options. `system_default` resolves to the `node.trusted_certs` file, or to
`undefined` when there is none.
""".
-spec resolve_cacertfile_path(undefined | string() | binary()) -> undefined | string() | binary().
resolve_cacertfile_path(Value) ->
    case is_system_default(Value) of
        true -> application:get_env(emqx, trusted_certs_path, undefined);
        false -> Value
    end.

is_system_default_cacertfile([cacertfile], Value) ->
    is_system_default(Value);
is_system_default_cacertfile([<<"cacertfile">>], Value) ->
    is_system_default(Value);
is_system_default_cacertfile(_KeyPath, _Value) ->
    false.

is_system_default(?CACERTFILE_SYSTEM_DEFAULT) ->
    true;
is_system_default(Value) when is_list(Value) ->
    Value =:= binary_to_list(?CACERTFILE_SYSTEM_DEFAULT);
is_system_default(_) ->
    false.

%% `ssl` takes an absolute `cacertfile` path as it is.
%% It makes a relative path absolute again on each handshake.
absolute_path(undefined) ->
    undefined;
absolute_path(Path) ->
    filename:absname(Path).

conf_get_password(Name, Opts) ->
    ensure_password(conf_get_opt(Name, Opts)).

conf_get_sni(Name, Opts) ->
    ensure_sni(conf_get_opt(Name, Opts)).

ensure_sni(disable) -> disable;
ensure_sni(undefined) -> undefined;
ensure_sni(L) when is_list(L) -> L;
ensure_sni(B) when is_binary(B) -> unicode:characters_to_list(B, utf8).

ensure_password(Password) ->
    case emqx_secret:unwrap(Password) of
        Pwd when ?NO_PWD(Pwd) ->
            undefined;
        S ->
            ensure_str(S)
    end.

ensure_str(undefined) -> undefined;
ensure_str(L) when is_list(L) -> L;
ensure_str(B) when is_binary(B) -> unicode:characters_to_list(B, utf8).

ensure_bin(B) when is_binary(B) -> B;
ensure_bin(A) when is_atom(A) -> atom_to_binary(A, utf8).

ensure_ssl_file_key(_SSL, []) ->
    ok;
ensure_ssl_file_key(SSL, RequiredKeyPaths) ->
    Filter = fun(KeyPath) ->
        case emqx_utils_maps:deep_find(KeyPath, SSL) of
            {not_found, _, _} -> true;
            _ -> false
        end
    end,
    case lists:filter(Filter, RequiredKeyPaths) of
        [] ->
            ok;
        MissingL ->
            {error, #{
                reason => ssl_file_option_not_found,
                missing_options => format_key_paths(MissingL)
            }}
    end.

format_key_paths(Paths) ->
    lists:map(fun format_key_path/1, Paths).

format_key_path(Path) ->
    iolist_to_binary(lists:join(".", [ensure_bin(S) || S <- Path])).
