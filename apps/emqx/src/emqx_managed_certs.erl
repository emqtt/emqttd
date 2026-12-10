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
    Errors = maps:fold(
        fun(Kind, Contents, ErrAcc) ->
            Filename = filename(Namespace, BundleName, Kind),
            maybe
                ok ?= filelib:ensure_dir(Filename),
                ok ?= write_file(Kind, Filename, Contents),
                ErrAcc
            else
                Err -> ErrAcc#{Kind => Err}
            end
        end,
        #{},
        Files
    ),
    case map_size(Errors) > 0 of
        true ->
            {error, Errors};
        false ->
            ok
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
        false -> file:write_file(Path, Contents)
    end.

%% The mode is set before the content is written, so the content is never
%% readable by another user. An existing file is truncated and keeps its inode.
write_private_file(Path, Contents) ->
    maybe
        {ok, Fd} ?= file:open(Path, [write, raw, binary]),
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
