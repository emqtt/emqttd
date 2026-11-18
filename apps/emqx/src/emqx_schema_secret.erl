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

-export([file_sources/1, deny_file_sources/1]).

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

-dialyzer({nowarn_function, source/1}).
%% The `is_function/2` guard in `convert_secret/2` hides the opaque `emqx_secret:t/1` type.
-dialyzer({no_opaque, check_closure/2}).
%% The argument is known to be a closure, but not to be a secret.
-dialyzer({no_opaque, file_source/1}).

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
    emqx_secret:wrap_load({file, Secret});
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
Return the `file://` sources of the secrets in `Term` that load their value from a file.

`Term` is a checked config: a map, a list, or a value in one of them.
""".
-spec file_sources(term()) -> [binary()].
file_sources(Term) ->
    {_, Sources} = deny_file_sources(Term),
    Sources.

-doc """
Replace each secret in `Term` that loads its value from a file with an empty secret.

`Term` is a checked config: a map, a list, or a value in one of them.
Return the new term and the `file://` sources of the replaced secrets.
""".
-spec deny_file_sources(Term) -> {Term, [binary()]} when Term :: term().
deny_file_sources(Term0) ->
    {Term, Sources} = deny_file_sources(Term0, []),
    {Term, lists:reverse(Sources)}.

deny_file_sources(Map, Acc0) when is_map(Map) ->
    maps:fold(
        fun(Key, Value0, {MapAcc, Acc1}) ->
            {Value, Acc} = deny_file_sources(Value0, Acc1),
            {MapAcc#{Key := Value}, Acc}
        end,
        {Map, Acc0},
        Map
    );
deny_file_sources([Head0 | Tail0], Acc0) ->
    {Head, Acc1} = deny_file_sources(Head0, Acc0),
    {Tail, Acc} = deny_file_sources(Tail0, Acc1),
    {[Head | Tail], Acc};
deny_file_sources(Secret, Acc) when is_function(Secret, 0) ->
    case file_source(Secret) of
        {ok, Source} -> {emqx_secret:wrap(<<>>), [Source | Acc]};
        false -> {Secret, Acc}
    end;
deny_file_sources(Term, Acc) ->
    {Term, Acc}.

file_source(Secret) ->
    try emqx_secret:term(Secret) of
        {file, Source} -> {ok, unicode:characters_to_binary(Source)};
        _ -> false
    catch
        %% A closure that is not a secret.
        error:badarg -> false
    end.
