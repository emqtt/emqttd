%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------

-module(emqx_secret_loader).

-include_lib("kernel/include/file.hrl").

%% API
-export([load/1]).
-export([file/1]).

-export_type([source/0]).

-type source() :: {file, string() | binary()}.

%% The size limit applies to the raw file content, before trailing whitespace is trimmed.
%% `node.secret_file_max_size' sets it, through the application environment.
-define(DEFAULT_MAX_FILE_SIZE, 1048576).
-define(READ_CHUNK_SIZE, 65536).

-spec load(source()) -> binary() | no_return().
load({file, <<"file://", Path/binary>>}) ->
    file(Path);
load({file, "file://" ++ Path}) ->
    file(Path).

-doc """
Read a secret from a file and trim trailing whitespace.

An I/O error throws a map with the path and the reason. When the path is not a
regular file (a symlink is followed), when the file is larger than
`node.secret_file_max_size` (default 1 MiB), or when its content is not UTF-8 text,
the function returns an empty binary and logs the reason at error level.
""".
-spec file(file:filename_all()) -> binary() | no_return().
file(Filename0) ->
    Filename = emqx_utils_schema:naive_env_interpolation(Filename0),
    MaxSize = max_size(),
    maybe
        {ok, Secret} ?= read_bounded(Filename, MaxSize),
        ok ?= validate_text(Secret),
        string:trim(Secret, trailing)
    else
        {error, {io, Reason}} ->
            throw(#{
                msg => failed_to_read_secret_file,
                path => Filename,
                reason => emqx_utils:explain_posix(Reason)
            });
        {error, Rejection} ->
            reject(Filename, Rejection, MaxSize)
    end.

%%--------------------------------------------------------------------
%% Internal functions
%%--------------------------------------------------------------------

%% Read a regular file only. Check the type before the open, because the open of a
%% FIFO blocks until a writer appears. `read_file_info/1' follows symlinks.
read_bounded(Filename, Limit) ->
    case file:read_file_info(Filename) of
        {ok, #file_info{type = regular}} ->
            open_and_read(Filename, Limit);
        {ok, #file_info{}} ->
            {error, not_regular_file};
        {error, Reason} ->
            {error, {io, Reason}}
    end.

open_and_read(Filename, Limit) ->
    case file:open(Filename, [read, raw, binary]) of
        {ok, Fd} ->
            try
                read_fd(Fd, Limit)
            after
                _ = file:close(Fd)
            end;
        {error, Reason} ->
            {error, {io, Reason}}
    end.

%% Check the type again on the open file, in case the path changed after the first check.
%% Read at most `Limit + 1' bytes. The size can understate the content, for example for
%% a file under /proc or a file that grows, so the read itself is bounded too.
read_fd(Fd, Limit) ->
    case file:read_file_info(Fd) of
        {ok, #file_info{type = regular, size = Size}} when Size > Limit ->
            {error, too_large};
        {ok, #file_info{type = regular}} ->
            read_loop(Fd, Limit + 1, []);
        {ok, #file_info{}} ->
            {error, not_regular_file};
        {error, Reason} ->
            {error, {io, Reason}}
    end.

read_loop(_Fd, 0, _Acc) ->
    {error, too_large};
read_loop(Fd, Remaining, Acc) ->
    case file:read(Fd, min(Remaining, ?READ_CHUNK_SIZE)) of
        {ok, Data} ->
            read_loop(Fd, Remaining - byte_size(Data), [Data | Acc]);
        eof ->
            {ok, iolist_to_binary(lists:reverse(Acc))};
        {error, Reason} ->
            {error, {io, Reason}}
    end.

%% Accept UTF-8 text. Reject C0 and C1 control characters except tab, LF and CR.
%% The `utf8' segment type rejects overlong encodings, surrogates and truncated sequences.
validate_text(<<>>) ->
    ok;
validate_text(<<C, Rest/binary>>) when C >= 16#20, C < 16#7F ->
    validate_text(Rest);
validate_text(<<C, Rest/binary>>) when C =:= $\t; C =:= $\n; C =:= $\r ->
    validate_text(Rest);
validate_text(<<C, _/binary>>) when C < 16#80 ->
    {error, control_character};
validate_text(<<C/utf8, _/binary>>) when C =< 16#9F ->
    {error, control_character};
validate_text(<<_/utf8, Rest/binary>>) ->
    validate_text(Rest);
validate_text(_) ->
    {error, invalid_utf8}.

%% The log must not contain any byte of the file content.
reject(Filename, Reason, MaxSize) ->
    logger:log(error, #{
        msg => "secret_file_rejected",
        path => path_bin(Filename),
        reason => Reason,
        max_size => MaxSize
    }),
    <<>>.

max_size() ->
    case application:get_env(emqx_utils, secret_file_max_size) of
        {ok, Size} when is_integer(Size), Size >= 0 -> Size;
        _ -> ?DEFAULT_MAX_FILE_SIZE
    end.

path_bin(Filename) ->
    case unicode:characters_to_binary(Filename) of
        Bin when is_binary(Bin) -> Bin;
        _ -> iolist_to_binary(io_lib:format("~0p", [Filename]))
    end.
