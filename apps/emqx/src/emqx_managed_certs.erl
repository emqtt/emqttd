%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_managed_certs).

%% API
-export([
    list_managed_files/2,
    list_bundles/1,
    delete_bundle/2,
    delete_managed_file/3,
    add_managed_files/3,
    list_ca_certs/2,
    merge_ca_certs/3,
    delete_ca_cert/3,
    install_files/3,
    find_references/2,
    ensure_private_file_modes/0,
    validate_bundle_name/1
]).

%% RPC targets (v1)
-export([
    add_managed_files_v1/3,
    delete_managed_file_v1/3,
    delete_bundle_v1/2
]).

%% Internal exports for debugging
-export([dir/2]).

-ifdef(TEST).
-export([clean_certs_dir/0]).
-export([do_find_references/3]).
-endif.

-export_type([
    file_kind/0,
    bundle_name/0
]).

%%------------------------------------------------------------------------------
%% Type declarations
%%------------------------------------------------------------------------------

-include("emqx_managed_certs.hrl").
-include("emqx_config.hrl").
-include_lib("kernel/include/file.hrl").

-define(path, path).

-define(FILENAME_KEY, "key.pem").
-define(FILENAME_CHAIN, "chain.pem").
-define(FILENAME_CA, "ca.pem").
-define(FILENAME_ACC_KEY, "acc-key.pem").
-define(FILENAME_KEY_PASSWORD, "key-password").

%% Owner read and write only, for a file that holds private material.
-define(PRIVATE_MODE, 8#600).

-define(BPAPI, emqx_managed_certs).

-type maybe_namespace() :: emqx_config:maybe_namespace().
-type file_kind() ::
    ?FILE_KIND_KEY
    | ?FILE_KIND_CHAIN
    | ?FILE_KIND_CA
    | ?FILE_KIND_ACC_KEY.
-type bundle_name() :: binary().
-type contents() :: binary().
-type managed_file() :: #{
    ?path := file:filename()
}.

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-doc """
Checks that `Name` is a valid bundle name: 1 to 254 bytes, starting with a letter or
a digit, and holding only letters, digits, `_` and `-`. The REST API checks the name
of a bundle with this function, and the configuration schema checks each bundle
reference with it.
""".
-spec validate_bundle_name(term()) -> ok | {error, binary()}.
validate_bundle_name(Name) when is_binary(Name), Name =/= <<>>, byte_size(Name) < 255 ->
    case re:run(Name, <<"^[0-9a-zA-Z][-0-9a-zA-Z_]*$">>, [{capture, none}]) of
        match ->
            ok;
        nomatch ->
            {error, <<
                "Invalid bundle name. The name must begin with a letter or number "
                "(0-9, a-z, A-Z) and can only include underscores and hyphens as "
                "non-initial characters."
            >>}
    end;
validate_bundle_name(_Name) ->
    {error, <<"Invalid bundle name. The name must be 1 to 254 bytes long.">>}.

-spec list_managed_files(maybe_namespace(), bundle_name()) ->
    {ok, #{file_kind() => managed_file()}} | {error, file:posix()}.
list_managed_files(Namespace, BundleName) ->
    maybe
        ok ?= check_namespace(Namespace),
        Dir = dir(Namespace, BundleName),
        {ok, Files0} ?= file:list_dir(Dir),
        Files = lists:foldl(
            fun(Filename, Acc) ->
                maybe
                    {ok, Kind} ?= filename_to_kind(Filename),
                    Path = filename:join([Dir, Filename]),
                    true ?= filelib:is_regular(Path),
                    Acc#{Kind => #{?path => Path}}
                else
                    _ -> Acc
                end
            end,
            #{},
            Files0
        ),
        {ok, Files}
    end.

-spec list_bundles(maybe_namespace()) ->
    {ok, [bundle_name()]} | {error, file:posix()}.
list_bundles(Namespace) ->
    maybe
        ok ?= check_namespace(Namespace),
        Dir = base_dir(Namespace),
        {ok, Contents} ?= file:list_dir(Dir),
        Bundles = lists:sort(
            lists:filter(
                fun(Filename) ->
                    filelib:is_dir(filename:join([Dir, Filename]))
                end,
                Contents
            )
        ),
        {ok, Bundles}
    else
        {error, enoent} ->
            {ok, []};
        Error ->
            Error
    end.

-spec delete_bundle(maybe_namespace(), bundle_name()) ->
    ok
    | {error, bad_namespace}
    | {error, [#{node := node(), kind := file | rpc, reason := term()}]}.
delete_bundle(Namespace, BundleName) ->
    maybe
        ok ?= check_namespace(Namespace),
        Nodes = emqx_bpapi:nodes_supporting_bpapi_version(?BPAPI, 1),
        Res = emqx_managed_certs_proto_v1:delete_bundle(Nodes, Namespace, BundleName),
        NodeRes = lists:zip(Nodes, Res),
        Errors = lists:filtermap(
            fun
                ({_Node, {ok, ok}}) ->
                    false;
                ({_Node, {ok, {error, enoent}}}) ->
                    false;
                ({Node, {ok, {error, Reason}}}) ->
                    {true, #{node => Node, kind => file, reason => Reason}};
                ({Node, {Class, Reason}}) ->
                    {true, #{node => Node, kind => rpc, reason => {Class, Reason}}}
            end,
            NodeRes
        ),
        case Errors of
            [] ->
                ok;
            [_ | _] ->
                {error, Errors}
        end
    end.

-spec delete_managed_file(maybe_namespace(), bundle_name(), file_kind()) ->
    ok
    | {error, bad_namespace}
    | {error, [#{node := node(), kind := file | rpc, reason := term()}]}.
delete_managed_file(Namespace, BundleName, Kind) ->
    maybe
        ok ?= check_namespace(Namespace),
        Nodes = emqx_bpapi:nodes_supporting_bpapi_version(?BPAPI, 1),
        Res = emqx_managed_certs_proto_v1:delete_managed_file(
            Nodes, Namespace, BundleName, Kind
        ),
        NodeRes = lists:zip(Nodes, Res),
        Errors = lists:filtermap(
            fun
                ({_Node, {ok, ok}}) ->
                    false;
                ({_Node, {ok, {error, enoent}}}) ->
                    false;
                ({Node, {ok, {error, Reason}}}) ->
                    {true, #{node => Node, kind => file, reason => Reason}};
                ({Node, {Class, Reason}}) ->
                    {true, #{node => Node, kind => rpc, reason => {Class, Reason}}}
            end,
            NodeRes
        ),
        case Errors of
            [] ->
                ok;
            [_ | _] ->
                {error, Errors}
        end
    end.

-spec add_managed_files(maybe_namespace(), bundle_name(), #{file_kind() := iodata()}) ->
    ok
    | {error, bad_namespace}
    | {error, [#{node := node(), kind := file | rpc, reason := term()}]}.
add_managed_files(Namespace, BundleName, Files) ->
    maybe
        ok ?= check_namespace(Namespace),
        Nodes = emqx_bpapi:nodes_supporting_bpapi_version(?BPAPI, 1),
        Res = emqx_managed_certs_proto_v1:add_managed_files(
            Nodes, Namespace, BundleName, Files
        ),
        NodeRes = lists:zip(Nodes, Res),
        Errors = lists:filtermap(
            fun
                ({_Node, {ok, ok}}) ->
                    false;
                ({Node, {ok, {error, Reason}}}) ->
                    {true, #{node => Node, kind => file, reason => Reason}};
                ({Node, {Class, Reason}}) ->
                    {true, #{node => Node, kind => rpc, reason => {Class, Reason}}}
            end,
            NodeRes
        ),
        case Errors of
            [] ->
                ok;
            [_ | _] ->
                {error, Errors}
        end
    end.

-doc """
Writes files into a bundle on the local node, leaving every other file in it
alone.

All files are written under temporary names in the bundle's own directory
first. When one of these writes fails, the real files are left untouched.
Then each temporary file is renamed over the real one, so a reader sees either
the previous file or the complete new one. The directory itself is never
replaced or removed: it can be a mount point, where renaming over it or
deleting it fails outright.

Kinds the caller does not pass are left as they are, so writing a key and a
chain into a bundle that already holds a `ca' keeps that `ca'. A file that
already holds the given content is not written again.

Local only: unlike `add_managed_files/3', nothing is sent to the other nodes.
""".
-spec install_files(maybe_namespace(), bundle_name(), #{file_kind() := contents()}) ->
    ok | {error, bad_namespace} | {error, term()}.
install_files(Namespace, BundleName, Files) ->
    maybe
        ok ?= check_namespace(Namespace),
        Dir = dir(Namespace, BundleName),
        ok ?= ensure_dir(Dir),
        write_files_staged(Dir, Namespace, BundleName, Files)
    end.

-doc """
Returns the DER of each certificate in the `ca` file of a bundle, in file
order. A bundle without a `ca` file has no certificate.

Reads the file of the local node only. The other nodes hold the same file,
because every write sends it to all nodes.

Entries that are not certificates are left out. The DER is returned as it is
in the file: the caller must not assume that it decodes as X.509, because the
file upload API does not check the content of the `ca` file.
""".
-spec list_ca_certs(maybe_namespace(), bundle_name()) ->
    {ok, [binary()]}
    | {error, bad_namespace}
    | {error, bundle_not_found}
    | {error, {read_ca_file, file:posix()}}.
list_ca_certs(Namespace, BundleName) ->
    maybe
        ok ?= check_namespace(Namespace),
        true ?= filelib:is_dir(dir(Namespace, BundleName)) orelse {error, bundle_not_found},
        {ok, Contents} ?= read_ca_file(filename(Namespace, BundleName, ?FILE_KIND_CA)),
        {ok, [Der || {'Certificate', Der, _} <- public_key:pem_decode(Contents)]}
    end.

-doc """
Adds CA certificates to the `ca` file of an existing bundle on all nodes.

`PEM` must hold one or more X.509 certificates and nothing else. Certificates
already in the file are skipped. The current file content is kept byte for byte
and the new certificates are appended to it.

The node that runs this function reads the current file, and sends the merged
file to all nodes with `add_managed_files/3`, like any other upload. The file
is sent also when no certificate is new, so a retry after a failure on some
nodes brings those nodes up to date. Concurrent writes to the same file are
not serialized: the last one wins.
""".
-spec merge_ca_certs(maybe_namespace(), bundle_name(), binary()) ->
    {ok, #{added := non_neg_integer(), total := non_neg_integer()}}
    | {error, bad_namespace}
    | {error, bundle_not_found}
    | {error, {bad_ca_certs, binary()}}
    | {error, {read_ca_file, file:posix()}}
    | {error, [#{node := node(), kind := file | rpc, reason := term()}]}.
merge_ca_certs(Namespace, BundleName, PEM) ->
    maybe
        ok ?= check_namespace(Namespace),
        {ok, NewCerts} ?= decode_ca_certs(PEM),
        do_merge_ca_certs(Namespace, BundleName, NewCerts)
    end.

-doc """
Removes one CA certificate from the `ca` file of a bundle on all nodes.

`Fingerprint` is the SHA-256 digest of the DER-encoded certificate, as raw
bytes. The other entries of the file are kept in order.

When no certificate is left, the `ca` file is deleted: a file that holds no
certificate is not a valid `cacertfile`. This is refused while a configuration
refers to the bundle, like deleting the `ca` file directly.

When the certificate is not in the file on this node, the file of this node is
still sent to all nodes before `cert_not_found` is returned. A retry after a
failure on some nodes then brings those nodes up to date. When this node has
no `ca` file and a configuration refers to the bundle, the other nodes are left
as they are.
""".
-spec delete_ca_cert(maybe_namespace(), bundle_name(), binary()) ->
    {ok, #{total := non_neg_integer()}}
    | {error, bad_namespace}
    | {error, bundle_not_found}
    | {error, cert_not_found}
    | {error, {referenced, [{maybe_namespace(), [binary()]}]}}
    | {error, {read_ca_file, file:posix()}}
    | {error, [#{node := node(), kind := file | rpc, reason := term()}]}.
delete_ca_cert(Namespace, BundleName, Fingerprint) ->
    maybe
        ok ?= check_namespace(Namespace),
        true ?= filelib:is_dir(dir(Namespace, BundleName)) orelse {error, bundle_not_found},
        {ok, Existing} ?= read_ca_file(filename(Namespace, BundleName, ?FILE_KIND_CA)),
        Entries = public_key:pem_decode(Existing),
        Remaining = [E || E <- Entries, not is_cert_with_fingerprint(E, Fingerprint)],
        case length(Remaining) < length(Entries) of
            true ->
                remove_ca_entry(Namespace, BundleName, Remaining);
            false ->
                %% Not in the local file. The call can be a retry after a removal
                %% that failed on other nodes, so the local file is sent to all
                %% nodes first.
                case sync_ca_file(Namespace, BundleName, Existing) of
                    ok -> {error, cert_not_found};
                    {error, _} = Error -> Error
                end
        end
    end.

remove_ca_entry(Namespace, BundleName, Remaining) ->
    maybe
        ok ?= write_remaining_ca_entries(Namespace, BundleName, Remaining),
        {ok, #{total => length([E || {'Certificate', _, _} = E <- Remaining])}}
    end.

sync_ca_file(Namespace, BundleName, <<>>) ->
    %% No `ca' file on this node, so there is nothing to delete here. While a
    %% configuration refers to the bundle, the other nodes keep their file,
    %% and the caller answers `cert_not_found' instead of `referenced'.
    case find_references(Namespace, BundleName) of
        [] -> delete_managed_file(Namespace, BundleName, ?FILE_KIND_CA);
        [_ | _] -> ok
    end;
sync_ca_file(Namespace, BundleName, Existing) ->
    add_managed_files(Namespace, BundleName, #{?FILE_KIND_CA => Existing}).

is_cert_with_fingerprint({'Certificate', Der, _}, Fingerprint) ->
    emqx_tls_lib:cert_fingerprint(Der) =:= Fingerprint;
is_cert_with_fingerprint(_Entry, _Fingerprint) ->
    false.

write_remaining_ca_entries(Namespace, BundleName, Remaining) ->
    case [E || {'Certificate', _, _} = E <- Remaining] of
        [] ->
            delete_unreferenced_ca_file(Namespace, BundleName);
        [_ | _] ->
            Contents = public_key:pem_encode(Remaining),
            add_managed_files(Namespace, BundleName, #{?FILE_KIND_CA => Contents})
    end.

delete_unreferenced_ca_file(Namespace, BundleName) ->
    case find_references(Namespace, BundleName) of
        [] -> delete_managed_file(Namespace, BundleName, ?FILE_KIND_CA);
        [_ | _] = Refs -> {error, {referenced, Refs}}
    end.

do_merge_ca_certs(Namespace, BundleName, NewCerts) ->
    maybe
        true ?= filelib:is_dir(dir(Namespace, BundleName)) orelse {error, bundle_not_found},
        {ok, Existing} ?= read_ca_file(filename(Namespace, BundleName, ?FILE_KIND_CA)),
        ExistingCerts = [Der || {'Certificate', Der, _} <- public_key:pem_decode(Existing)],
        ToAdd = NewCerts -- ExistingCerts,
        Result = #{
            added => length(ToAdd),
            total => length(ExistingCerts) + length(ToAdd)
        },
        ok ?= append_ca_certs(Namespace, BundleName, Existing, ToAdd),
        {ok, Result}
    end.

%% With no new certificate, the local file is still sent to all nodes. The call
%% can be a retry after a write that failed on other nodes.
append_ca_certs(Namespace, BundleName, Existing, []) ->
    add_managed_files(Namespace, BundleName, #{?FILE_KIND_CA => Existing});
append_ca_certs(Namespace, BundleName, Existing, Certs) ->
    Appended = public_key:pem_encode([{'Certificate', Der, not_encrypted} || Der <- Certs]),
    Merged = iolist_to_binary([with_trailing_newline(Existing), Appended]),
    add_managed_files(Namespace, BundleName, #{?FILE_KIND_CA => Merged}).

read_ca_file(Path) ->
    case file:read_file(Path) of
        {ok, Contents} -> {ok, Contents};
        {error, enoent} -> {ok, <<>>};
        {error, Reason} -> {error, {read_ca_file, Reason}}
    end.

with_trailing_newline(<<>>) ->
    <<>>;
with_trailing_newline(Bin) ->
    case binary:last(Bin) of
        $\n -> Bin;
        _ -> <<Bin/binary, "\n">>
    end.

%% Returns the DER of each certificate in `PEM', without duplicates, in input
%% order. Fails when `PEM' holds no entry, or any entry that is not a
%% certificate, such as a private key.
decode_ca_certs(PEM) ->
    try public_key:pem_decode(PEM) of
        [] ->
            {error, {bad_ca_certs, <<"no PEM certificate found">>}};
        Entries ->
            decode_ca_cert_entries(Entries, [])
    catch
        _:_ ->
            {error, {bad_ca_certs, <<"malformed PEM data">>}}
    end.

decode_ca_cert_entries([], Acc) ->
    {ok, lists:reverse(Acc)};
decode_ca_cert_entries([{'Certificate', Der, not_encrypted} | Rest], Acc) ->
    case is_x509_cert(Der) of
        true ->
            decode_ca_cert_entries(Rest, add_new(Der, Acc));
        false ->
            {error, {bad_ca_certs, <<"malformed X.509 certificate">>}}
    end;
decode_ca_cert_entries([{Type, _, _} | _], _Acc) ->
    Msg = iolist_to_binary(["PEM entry is not a certificate: ", atom_to_binary(Type)]),
    {error, {bad_ca_certs, Msg}}.

add_new(Der, Acc) ->
    case lists:member(Der, Acc) of
        true -> Acc;
        false -> [Der | Acc]
    end.

is_x509_cert(Der) ->
    try public_key:pkix_decode_cert(Der, otp) of
        _ -> true
    catch
        _:_ -> false
    end.

ensure_dir(Dir) ->
    case filelib:ensure_path(Dir) of
        ok -> ok;
        {error, _} = Error -> Error
    end.

%% Writes all files under temporary names first. When any of these writes
%% fails, removes the temporary files and leaves the real ones untouched.
%% Then renames the temporary files over the real ones, one right after
%% another. The directory is never replaced: it can be a mount point.
%% Returns the failed kinds with their errors.
write_files_staged(Dir, Namespace, BundleName, Files) ->
    Staged = maps:fold(
        fun(Kind, Contents, Acc) ->
            Path = filename:join(Dir, filename:basename(filename(Namespace, BundleName, Kind))),
            case has_contents(Path, Contents) of
                true ->
                    case ensure_kind_mode(Kind, Path) of
                        ok -> Acc;
                        {error, _} = Error -> Acc#{Kind => {Path, undefined, Error}}
                    end;
                false ->
                    Tmp = tmp_filename(Path),
                    %% `sync': the content is on disk before the rename makes it visible.
                    Acc#{Kind => {Path, Tmp, write_file(Kind, Tmp, Contents)}}
            end
        end,
        #{},
        Files
    ),
    case maps:filter(fun(_Kind, {_Path, _Tmp, Res}) -> Res =/= ok end, Staged) of
        Failed when map_size(Failed) =:= 0 ->
            rename_staged(maps:to_list(Staged), #{});
        Failed ->
            maps:foreach(fun(_Kind, {_Path, Tmp, _Res}) -> delete_staged(Tmp) end, Staged),
            {error, maps:map(fun(_Kind, {_Path, _Tmp, Res}) -> Res end, Failed)}
    end.

delete_staged(undefined) ->
    ok;
delete_staged(Tmp) ->
    _ = file:delete(Tmp),
    ok.

%% A file that already holds `Contents' is not written again, so a repeated
%% write does not change the file or its modification time.
has_contents(Path, Contents) when is_binary(Contents) ->
    file:read_file(Path) =:= {ok, Contents};
has_contents(_Path, _Contents) ->
    false.

rename_staged([], Errors) when map_size(Errors) =:= 0 ->
    ok;
rename_staged([], Errors) ->
    {error, Errors};
rename_staged([{Kind, {Path, Tmp, ok}} | Rest], Errors) ->
    case file:rename(Tmp, Path) of
        ok ->
            rename_staged(Rest, Errors);
        {error, _} = Error ->
            _ = file:delete(Tmp),
            rename_staged(Rest, Errors#{Kind => Error})
    end.

%% In the same directory as `Path', so the rename stays on one filesystem.
%% `list_managed_files/2' does not list files with this name.
tmp_filename(Path) ->
    %% `Path' may be a binary: build the temporary name without assuming a list.
    iolist_to_binary([Path, ".tmp.", binary:encode_hex(crypto:strong_rand_bytes(8))]).

-doc """
Sets the owner-only mode on the private files of every managed bundle on this
node: the key, the key password and the account key.

An upload sets the mode when it writes the file. This function is for the files
that got the default mode in another way: files written by an earlier release,
and files that a node copied from another node when it joined the cluster. The
files are local, so run it on each node:

    emqx eval 'emqx_managed_certs:ensure_private_file_modes().'

Returns the files whose mode could not be changed, with the reason.
""".
-spec ensure_private_file_modes() -> ok | {error, #{file:filename() => file:posix()}}.
ensure_private_file_modes() ->
    Failed = lists:foldl(
        fun(Path, Acc) ->
            case ensure_private_mode(Path) of
                ok -> Acc;
                {error, Reason} -> Acc#{Path => Reason}
            end
        end,
        #{},
        private_files()
    ),
    case map_size(Failed) > 0 of
        true -> {error, Failed};
        false -> ok
    end.

%%------------------------------------------------------------------------------
%% RPC Targets
%%------------------------------------------------------------------------------

-spec add_managed_files_v1(maybe_namespace(), bundle_name(), #{file_kind() := contents()}) ->
    ok | {error, bad_namespace} | {error, #{file_kind() := file:posix()}}.
-doc #{since => <<"6.1.0">>}.
add_managed_files_v1(Namespace, BundleName, Files) ->
    maybe
        ok ?= check_namespace(Namespace),
        add_managed_files_local(Namespace, BundleName, Files)
    end.

add_managed_files_local(Namespace, BundleName, Files) ->
    Dir = dir(Namespace, BundleName),
    case ensure_dir(Dir) of
        ok ->
            write_files_staged(Dir, Namespace, BundleName, Files);
        {error, _} = Error ->
            {error, maps:map(fun(_Kind, _Contents) -> Error end, Files)}
    end.

-spec delete_managed_file_v1(maybe_namespace(), bundle_name(), file_kind()) ->
    ok | {error, bad_namespace | file:posix()}.
-doc #{since => <<"6.1.0">>}.
delete_managed_file_v1(Namespace, BundleName, Kind) ->
    maybe
        ok ?= check_namespace(Namespace),
        Filename = filename(Namespace, BundleName, Kind),
        file:delete(Filename)
    end.

-spec delete_bundle_v1(maybe_namespace(), bundle_name()) ->
    ok | {error, bad_namespace | file:posix()}.
-doc #{since => <<"6.1.0">>}.
delete_bundle_v1(Namespace, BundleName) ->
    maybe
        ok ?= check_namespace(Namespace),
        Dir = dir(Namespace, BundleName),
        file:del_dir_r(Dir)
    end.

%%------------------------------------------------------------------------------
%% Internal fns
%%------------------------------------------------------------------------------

write_file(Kind, Path, Contents) ->
    case is_private(Kind) of
        true -> write_private_file(Path, Contents);
        false -> file:write_file(Path, Contents, [sync])
    end.

%% Set the mode before writing the staged file's contents.
write_private_file(Path, Contents) ->
    maybe
        {ok, Fd} ?= file:open(Path, [write, raw, binary, sync]),
        try
            maybe
                ok ?= file:change_mode(Path, ?PRIVATE_MODE),
                file:write(Fd, Contents)
            end
        after
            _ = file:close(Fd)
        end
    end.

is_private(?FILE_KIND_KEY) -> true;
is_private(?FILE_KIND_ACC_KEY) -> true;
is_private(?FILE_KIND_KEY_PASSWORD) -> true;
is_private(_Kind) -> false.

ensure_kind_mode(Kind, Path) ->
    case is_private(Kind) of
        true -> ensure_private_mode(Path);
        false -> ok
    end.

%% The private files of every bundle, global and namespaced.
private_files() ->
    DataDir = emqx:data_dir(),
    BundleDirs = ["certs2/global/*", "certs2/ns/*/*"],
    Names = [?FILENAME_KEY, ?FILENAME_ACC_KEY, ?FILENAME_KEY_PASSWORD],
    %% The pattern is relative, so a special character in the data directory
    %% path is not taken as a wildcard.
    [
        filename:join(DataDir, Rel)
     || BundleDir <- BundleDirs,
        Name <- Names,
        Rel <- filelib:wildcard(filename:join(BundleDir, Name), DataDir)
    ].

ensure_private_mode(Path) ->
    case file:read_file_info(Path) of
        {ok, #file_info{type = regular, mode = Mode}} when Mode band 8#7777 =/= ?PRIVATE_MODE ->
            file:change_mode(Path, ?PRIVATE_MODE);
        _ ->
            ok
    end.

filename(Namespace, BundleName, ?FILE_KIND_KEY) ->
    filename:join(dir(Namespace, BundleName), ?FILENAME_KEY);
filename(Namespace, BundleName, ?FILE_KIND_CHAIN) ->
    filename:join(dir(Namespace, BundleName), ?FILENAME_CHAIN);
filename(Namespace, BundleName, ?FILE_KIND_CA) ->
    filename:join(dir(Namespace, BundleName), ?FILENAME_CA);
filename(Namespace, BundleName, ?FILE_KIND_ACC_KEY) ->
    filename:join(dir(Namespace, BundleName), ?FILENAME_ACC_KEY);
filename(Namespace, BundleName, ?FILE_KIND_KEY_PASSWORD) ->
    filename:join(dir(Namespace, BundleName), ?FILENAME_KEY_PASSWORD).

base_dir(?global_ns) ->
    DataDir = emqx:data_dir(),
    filename:join([DataDir, certs2, global]);
base_dir(Namespace0) when is_binary(Namespace0) ->
    DataDir = emqx:data_dir(),
    Namespace = escape_name(Namespace0),
    filename:join([DataDir, certs2, ns, Namespace]).

dir(Namespace, BundleName) ->
    BaseDir = base_dir(Namespace),
    %% Bundle name is already safe (validated in HTTP API)
    filename:join([BaseDir, BundleName]).

filename_to_kind(?FILENAME_KEY) ->
    {ok, ?FILE_KIND_KEY};
filename_to_kind(?FILENAME_CHAIN) ->
    {ok, ?FILE_KIND_CHAIN};
filename_to_kind(?FILENAME_CA) ->
    {ok, ?FILE_KIND_CA};
filename_to_kind(?FILENAME_ACC_KEY) ->
    {ok, ?FILE_KIND_ACC_KEY};
filename_to_kind(?FILENAME_KEY_PASSWORD) ->
    {ok, ?FILE_KIND_KEY_PASSWORD};
filename_to_kind(_) ->
    error.

escape_name(Name) ->
    uri_string:quote(Name).

%% The namespace becomes a directory name under `<data>/certs2/ns/'. It must be
%% a single path component that is not a special one, so it cannot escape into
%% the shared `certs2' directory or another tenant's directory. `escape_name/1'
%% (applied when building the path) percent-encodes characters such as `:' or
%% spaces, but path separators and the components `.' and `..' would still let
%% the name traverse, so reject them here by checking the raw name. The
%% namespace comes from the caller or config and is never recovered from the
%% directory name, so the check does not need to be reversible.
check_namespace(?global_ns) ->
    ok;
check_namespace(Namespace) when is_binary(Namespace) ->
    case filename:split(Namespace) of
        [Namespace] when Namespace =/= <<".">>, Namespace =/= <<"..">> ->
            ok;
        _ ->
            {error, bad_namespace}
    end.

find_references(TargetNamespace, TargetBundleName) ->
    NsConfigs = maps:merge(
        #{?global_ns => emqx_config:get_raw([])},
        emqx_config:get_all_raw_namespaced_configs()
    ),
    do_find_references(NsConfigs, TargetNamespace, TargetBundleName).

do_find_references(NsConfigs, TargetNamespace, TargetBundleName) ->
    emqx_config_lib:fold_namespace_configs(
        fun
            (Ns, [<<"managed_certs">> | _] = Stack, Value, Acc) ->
                case contains_managed_cert(Value, TargetNamespace, TargetBundleName) of
                    true ->
                        PrettyStack =
                            case Stack of
                                [_, <<"ssl">> | Stack0] ->
                                    Stack0;
                                [_, <<"ssl_options">> | Stack0] ->
                                    Stack0;
                                [_ | Stack0] ->
                                    Stack0
                            end,
                        {stop, [{Ns, lists:reverse(PrettyStack)} | Acc]};
                    false ->
                        {cont, Acc}
                end;
            (_Ns, _Stack, _Value, Acc) ->
                {cont, Acc}
        end,
        [],
        NsConfigs
    ).

contains_managed_cert(
    #{<<"bundle_name">> := TargetBundleName} = Config,
    ?global_ns = _TargetNamespace,
    TargetBundleName
) when
    not is_map_key(<<"namespace">>, Config)
->
    true;
contains_managed_cert(
    #{<<"bundle_name">> := TargetBundleName, <<"namespace">> := TargetNamespace},
    TargetNamespace,
    TargetBundleName
) ->
    true;
contains_managed_cert(Items, TargetNamespace, TargetBundleName) when is_list(Items) ->
    lists:any(
        fun(Item) -> contains_managed_cert(Item, TargetNamespace, TargetBundleName) end,
        Items
    );
contains_managed_cert(_, _TargetNamespace, _TargetBundleName) ->
    false.

-ifdef(TEST).
clean_certs_dir() ->
    DataDir = emqx:data_dir(),
    case file:del_dir_r(filename:join([DataDir, certs2])) of
        ok ->
            ok;
        {error, enoent} ->
            ok;
        Error ->
            Error
    end.
-endif.
