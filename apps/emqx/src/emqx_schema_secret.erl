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

convert_secret(Secret, #{?FILE_SECRET_OPT := deny} = Opts) ->
    case is_file_secret(Secret) of
        true ->
            throw(?FILE_SECRET_DENIED);
        false ->
            convert_secret(Secret, maps:remove(?FILE_SECRET_OPT, Opts))
    end;
convert_secret(undefined, #{}) ->
    undefined;
convert_secret(Secret, #{make_serializable := true}) ->
    unicode:characters_to_binary(source(Secret));
convert_secret(Secret, #{}) when is_function(Secret, 0) ->
    Secret;
convert_secret(Secret, #{}) when is_integer(Secret) ->
    wrap(integer_to_binary(Secret));
convert_secret(Secret, #{}) ->
    try unicode:characters_to_binary(Secret) of
        String when is_binary(String) ->
            wrap(String);
        {error, _, _} ->
            throw(invalid_string)
    catch
        error:_ ->
            throw(invalid_type)
    end.

is_file_secret(Secret) when is_function(Secret, 0) ->
    try emqx_secret:term(Secret) of
        {file, _} -> true;
        _ -> false
    catch
        error:badarg -> false
    end;
is_file_secret(<<"file://", _/binary>>) ->
    true;
is_file_secret("file://" ++ _) ->
    true;
is_file_secret(_) ->
    false.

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
