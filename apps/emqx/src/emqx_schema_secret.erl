%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% @doc HOCON schema that defines _secret_ concept.
-module(emqx_schema_secret).

-include_lib("emqx/include/logger.hrl").
-include_lib("typerefl/include/types.hrl").
-include_lib("emqx/include/emqx_config.hrl").

-export([mk/1]).
-export([check_opts/1]).

%% HOCON Schema API
-export([convert_secret/2, source/1]).

-export([file_sources/1, check_file_source/1]).

%% Secret loader callback, see `emqx_secret:wrap_load/2`
-export([load/1]).

%% For validators
-export([validator_opts/0, validator_opts/1, unwrap_in_validator/2]).

%% @doc Secret value.
-type t() :: binary().

%% @doc Source of the secret value.
%% * "file://...": file path to a file containing secret value.
%% * other binaries: secret value itself.
-type source() :: iodata().

-type secret() :: binary() | function().
-reflect_type([secret/0]).

-define(SCHEMA, #{
    required => false,
    format => <<"password">>,
    sensitive => true,
    converter => fun ?MODULE:convert_secret/2
}).

%% The check option that lets a validator read the file of a `file://` secret.
-define(READ_SECRET_FILES, read_secret_files).

-dialyzer({nowarn_function, source/1}).
%% The `is_function/2` guard in `convert_secret/2` hides the opaque `emqx_secret:t/1` type.
-dialyzer({no_opaque, check_closure/2}).
%% The argument is known to be a closure, but not to be a secret.
-dialyzer({no_opaque, [file_source/1, file_secret_source/1]}).

-define(FILE_SECRET_OPT, file_secret).
-define(FILE_SECRET_DENIED, <<
    "A 'file://' secret is not allowed in a namespace. Set the secret value directly."
>>).

%%

-spec mk(#{atom() => _}) -> hocon_schema:field_schema().
mk(Overrides = #{}) ->
    hoconsc:mk(secret(), maps:merge(?SCHEMA, Overrides)).

-doc """
Return the options for a HOCON check of a config that belongs to `Namespace`.

In a namespace, a secret field must not refer to a file. With these options, a check
fails for each secret field whose value is a `file://` path. The file is not read.
""".
-spec check_opts(?global_ns | binary()) -> #{atom() => term()}.
check_opts(?global_ns) ->
    #{};
check_opts(Namespace) when is_binary(Namespace) ->
    #{?FILE_SECRET_OPT => deny}.

convert_secret(undefined, #{}) ->
    undefined;
convert_secret(Secret, #{make_serializable := true} = Opts) ->
    check_source(unicode:characters_to_binary(source(Secret)), Opts);
convert_secret(Secret, #{} = Opts) when is_function(Secret, 0) ->
    check_closure(Secret, Opts);
convert_secret(Secret, #{}) when is_integer(Secret) ->
    wrap(integer_to_binary(Secret));
convert_secret(Secret, #{} = Opts) ->
    try unicode:characters_to_binary(Secret) of
        String when is_binary(String) ->
            wrap(check_source(String, Opts));
        {error, _, _} ->
            throw(invalid_string)
    catch
        error:_ ->
            throw(invalid_type)
    end.

%% Check the normalized source text of a secret against the check options.
check_source(<<"file://", _/binary>>, #{?FILE_SECRET_OPT := deny}) ->
    throw(?FILE_SECRET_DENIED);
check_source(Source, #{}) ->
    Source.

%% A closure is an already converted secret: check the source it was made from.
%% A closure that `emqx_secret` did not make has no source to check.
check_closure(Secret, #{?FILE_SECRET_OPT := deny} = Opts) ->
    _ =
        try unicode:characters_to_binary(source(Secret)) of
            Source -> _ = check_source(Source, Opts)
        catch
            error:badarg -> ok
        end,
    Secret;
check_closure(Secret, #{}) ->
    Secret.

-spec wrap(source()) -> emqx_secret:t(t()).
wrap(<<"file://", _Filename/binary>> = Secret) ->
    emqx_secret:wrap_load(?MODULE, {file, Secret});
wrap(Secret) ->
    emqx_secret:wrap(Secret).

-spec source(emqx_secret:t(t())) -> source().
source(Secret) when is_function(Secret) ->
    source(emqx_secret:term(Secret));
source({file, Filename}) ->
    <<"file://", Filename/binary>>;
source(Secret) ->
    Secret.

-doc """
Load the value of a `file://` secret. The secret calls this function each time it is
unwrapped.

`emqx_secret_loader` reads no config. This function gives it the allow list of the
node, `node.secret_file_allow_list`.
""".
-spec load(emqx_secret_loader:source()) -> binary() | no_return().
load(Source) ->
    emqx_secret_loader:load(Source, file_allow_list()).

-doc """
Tell whether a `file://` secret with `Source` can read its file.

The file is not read. The error has the fields that are logged when the secret
does not read the file.
""".
-spec check_file_source(binary()) -> ok | {error, emqx_secret_loader:denied()}.
check_file_source(Source) ->
    emqx_secret_loader:check({file, Source}, file_allow_list()).

%% The fallback applies until the node has loaded its config. No `file://` secret is
%% read in that time, see `unwrap_in_validator/2`.
file_allow_list() ->
    emqx_config:get([node, secret_file_allow_list], [<<"**">>]).

-doc """
Return the check options that let a validator read the file of a `file://` secret,
see `unwrap_in_validator/2`.

Add them to the options of a check that follows a request to change or to test a
config. The node has its config then, so the secret loader has its rules.
""".
-spec validator_opts() -> hocon_tconf:opts().
validator_opts() ->
    validator_opts([]).

-doc """
Like `validator_opts/0`, but only for the secrets under `KeyPath` in the checked
config.

An update of one entry of a config root checks the whole root. With the key path of
the update, a validator reads no file for a secret of another entry.
""".
-spec validator_opts(emqx_utils_maps:config_key_path()) -> hocon_tconf:opts().
validator_opts(KeyPath) ->
    #{?READ_SECRET_FILES => [emqx_utils_conv:bin(Key) || Key <- KeyPath]}.

-doc """
Unwrap a secret in a schema validator.

A validator runs in each check of a config: in the boot script, when the node loads
its config, for the body of an API request, for a config update, in a dry run. The
first two run before the node has its config, so before the secret loader has its
rules. No `file://` secret is read then. So a validator reads the file of such a
secret only in a check that has the options of `validator_opts/0,1`. Two checks have
them: the one of `emqx_config_handler` for a config update, and the one of a dry run.

The result is `file` when the validator must not read the file:

- in each other check;
- for a secret that is not under the key path of `validator_opts/1`;
- when `node.secret_file_allow_list` does not allow the file. The secret is then
  empty where it is used, and an empty value is not the value to validate.

The validator must then accept the secret without a look at its value. The value is
checked when it is used.
""".
-spec unwrap_in_validator(emqx_secret:t(Value) | Value, hocon_tconf:opts()) ->
    {value, Value} | file.
unwrap_in_validator(Secret, Opts) ->
    case file_secret_source(Secret) of
        {ok, Source} ->
            case is_in_read_scope(Opts) andalso check_file_source(Source) of
                ok -> {value, emqx_secret:unwrap(Secret)};
                _NotInScopeOrDenied -> file
            end;
        false ->
            {value, emqx_secret:unwrap(Secret)}
    end.

file_secret_source(Secret) when is_function(Secret, 0) ->
    file_source(Secret);
file_secret_source(_Value) ->
    false.

%% HOCON gives a validator the path of its field, in reverse order, as `stack`.
is_in_read_scope(#{?READ_SECRET_FILES := KeyPath} = Opts) ->
    Stack = maps:get(stack, Opts, []),
    FieldPath = [emqx_utils_conv:bin(Name) || Name <- lists:reverse(Stack)],
    lists:prefix(KeyPath, FieldPath);
is_in_read_scope(#{}) ->
    false.

-doc """
Return the `file://` sources of the secrets in `Term` that load their value from a file.

`Term` is a checked config: a map, a list, or a value in one of them.
""".
-spec file_sources(term()) -> [binary()].
file_sources(Term) ->
    lists:reverse(file_sources(Term, [])).

file_sources(Map, Acc) when is_map(Map) ->
    maps:fold(fun(_Key, Value, Acc1) -> file_sources(Value, Acc1) end, Acc, Map);
file_sources([Head | Tail], Acc) ->
    file_sources(Tail, file_sources(Head, Acc));
file_sources(Secret, Acc) when is_function(Secret, 0) ->
    case file_source(Secret) of
        {ok, Source} -> [Source | Acc];
        false -> Acc
    end;
file_sources(_Term, Acc) ->
    Acc.

file_source(Secret) ->
    try emqx_secret:term(Secret) of
        {file, Source} -> {ok, unicode:characters_to_binary(Source)};
        _ -> false
    catch
        %% A closure that is not a secret.
        error:badarg -> false
    end.
