%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_secret_tests).

-include_lib("eunit/include/eunit.hrl").

-export([log/2]).

wrap_unwrap_test() ->
    ?assertEqual(
        42,
        emqx_secret:unwrap(emqx_secret:wrap(42))
    ).

unwrap_immediate_test() ->
    ?assertEqual(
        42,
        emqx_secret:unwrap(42)
    ).

wrap_unwrap_load_test_() ->
    Secret = <<"foobaz">>,
    {
        setup,
        fun() -> write_temp_file(Secret) end,
        fun(Filename) -> file:delete(Filename) end,
        fun(Filename) ->
            ?_assertEqual(
                Secret,
                emqx_secret:unwrap(emqx_secret:wrap_load(file_ref(Filename)))
            )
        end
    }.

wrap_unwrap_load_path_env_interpolate_test_() ->
    Secret = <<"111">>,
    {
        setup,
        fun() -> write_temp_file(Secret) end,
        fun(Filename) -> file:delete(Filename) end,
        fun(Filename) ->
            fun() ->
                os:putenv("SECRETFILEPATH", Filename),
                File = "file://${SECRETFILEPATH}",
                try
                    ?assertEqual(
                        Secret,
                        emqx_secret:unwrap(emqx_secret:wrap_load({file, File}))
                    )
                after
                    os:unsetenv("SECRETFILEPATH")
                end
            end
        end
    }.

wrap_load_term_test() ->
    Ref = file_ref("no/such/file/i/swear"),
    ?assertEqual(Ref, emqx_secret:term(emqx_secret:wrap_load(Ref))).

wrap_unwrap_missing_file_test() ->
    ?assertThrow(
        #{msg := failed_to_read_secret_file, reason := "No such file or directory"},
        emqx_secret:unwrap(emqx_secret:wrap_load(file_ref("no/such/file/i/swear")))
    ).

-define(MAX_FILE_SIZE, 1048576).

-doc "A file of exactly the size limit is read in full.".
file_at_size_limit_test() ->
    Secret = binary:copy(<<"a">>, ?MAX_FILE_SIZE),
    ?assertEqual(Secret, load_bytes(Secret)).

-doc "A file one byte over the limit is rejected, also when the extra byte is whitespace.".
file_over_size_limit_test_() ->
    Base = binary:copy(<<"a">>, ?MAX_FILE_SIZE),
    [
        ?_assertEqual(<<>>, load_bytes(<<Base/binary, "a">>)),
        ?_assertEqual(<<>>, load_bytes(<<Base/binary, "\n">>)),
        ?_assertEqual(<<>>, load_bytes(<<Base/binary, " ">>))
    ].

-doc """
A path that is not a regular file is rejected. A FIFO is rejected before the open,
so the read does not wait for a writer.
""".
file_not_regular_test_() ->
    [
        {"directory", fun() ->
            Dir = temp_filename(),
            ok = file:make_dir(Dir),
            try
                ?assertEqual(<<>>, load_path(Dir))
            after
                file:del_dir(Dir)
            end
        end},
        {"character device", ?_assertEqual(<<>>, load_path("/dev/null"))},
        {"fifo without a writer",
            {timeout, 5, fun() ->
                Fifo = make_fifo(),
                try
                    ?assertEqual(<<>>, load_path(Fifo))
                after
                    file:delete(Fifo)
                end
            end}}
    ].

-doc "A symlink is followed. The checks apply to the target.".
file_symlink_test_() ->
    [
        {"to a regular file", fun() ->
            with_symlink_to(regular_file(<<"secret\n">>), fun(Link) ->
                ?assertEqual(<<"secret">>, load_path(Link))
            end)
        end},
        {"chain of symlinks", fun() ->
            with_symlink_to(regular_file(<<"secret">>), fun(Link1) ->
                with_symlink_to(Link1, fun(Link2) ->
                    ?assertEqual(<<"secret">>, load_path(Link2))
                end)
            end)
        end},
        {"to an oversized file", fun() ->
            Big = regular_file(binary:copy(<<"a">>, ?MAX_FILE_SIZE + 1)),
            with_symlink_to(Big, fun(Link) -> ?assertEqual(<<>>, load_path(Link)) end)
        end},
        {"to invalid content", fun() ->
            with_symlink_to(regular_file(<<"abc", 0>>), fun(Link) ->
                ?assertEqual(<<>>, load_path(Link))
            end)
        end},
        {"to a directory", fun() ->
            with_symlink_to(temp_dir(), fun(Link) -> ?assertEqual(<<>>, load_path(Link)) end)
        end},
        {"to a fifo",
            {timeout, 5, fun() ->
                with_symlink_to(make_fifo(), fun(Link) -> ?assertEqual(<<>>, load_path(Link)) end)
            end}},
        {"to a character device", fun() ->
            Link = temp_filename(),
            ok = file:make_symlink("/dev/zero", Link),
            try
                ?assertEqual(<<>>, load_path(Link))
            after
                file:delete(Link)
            end
        end},
        {"dangling", fun() ->
            Link = temp_filename(),
            ok = file:make_symlink(temp_filename(), Link),
            try
                ?assertThrow(
                    #{msg := failed_to_read_secret_file, reason := "No such file or directory"},
                    load_path(Link)
                )
            after
                file:delete(Link)
            end
        end},
        {"loop", fun() ->
            Link1 = temp_filename(),
            Link2 = temp_filename(),
            ok = file:make_symlink(Link2, Link1),
            ok = file:make_symlink(Link1, Link2),
            try
                ?assertThrow(#{msg := failed_to_read_secret_file}, load_path(Link1))
            after
                file:delete(Link1),
                file:delete(Link2)
            end
        end}
    ].

-doc "Malformed and truncated UTF-8 sequences are rejected.".
file_invalid_utf8_test_() ->
    Cases = [
        <<"abc", 16#FF, "def">>,
        %% overlong encoding of "/"
        <<"abc", 16#C0, 16#AF>>,
        %% UTF-16 surrogate
        <<"abc", 16#ED, 16#A0, 16#80>>,
        %% above U+10FFFF
        <<"abc", 16#F4, 16#90, 16#80, 16#80>>,
        %% truncated 3-byte sequence at the end of the file
        <<"abc", 16#E2, 16#82>>,
        %% truncated sequence followed by trailing whitespace
        <<"abc", 16#E2, 16#82, "\n">>,
        %% lone continuation byte
        <<16#80, "abc">>
    ],
    [?_assertEqual(<<>>, load_bytes(Bytes)) || Bytes <- Cases].

-doc "Control characters other than tab, CR and LF are rejected.".
file_control_character_test_() ->
    Cases = [
        <<"abc", 0, "def">>,
        <<"abc", 16#1B, "[0m">>,
        <<"abc", 16#7F>>,
        <<"abc", 16#0B, "def">>,
        <<"abc", 16#0C, "def">>,
        <<"abc"/utf8, 16#85/utf8, "def"/utf8>>,
        <<"\n", 0>>
    ],
    [?_assertEqual(<<>>, load_bytes(Bytes)) || Bytes <- Cases].

-doc "Valid multi-byte UTF-8 characters are returned unchanged.".
file_multibyte_utf8_test() ->
    Secret = <<"p\x{e4}ss-\x{20ac}-\x{4e2d}\x{6587}-\x{1f512}-\x{feff}"/utf8>>,
    ?assertEqual(Secret, load_bytes(<<Secret/binary, "\n">>)).

-doc "Embedded line breaks and tabs are kept. Only trailing whitespace is trimmed.".
file_multiline_test_() ->
    Pem = iolist_to_binary(
        lists:join("\r\n", [
            "-----BEGIN PRIVATE KEY-----",
            "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC",
            "-----END PRIVATE KEY-----"
        ])
    ),
    Json = <<"""
    {
      "type": "service_account",
      "private_key": "-----BEGIN PRIVATE KEY-----\nMIIE\n-----END PRIVATE KEY-----\n",
      "client_email": "näme@example.com"
    }
    """/utf8>>,
    [
        ?_assertEqual(Pem, load_bytes(<<Pem/binary, "\r\n">>)),
        ?_assertEqual(Json, load_bytes(<<Json/binary, "\n\n \t">>)),
        ?_assertEqual(<<"a\tb">>, load_bytes(<<"a\tb\t">>))
    ].

-doc "`node.secret_file_max_size` sets the limit through the application environment.".
file_configured_size_limit_test() ->
    with_max_size(16, fun() ->
        ?assertEqual(<<"0123456789abcdef">>, load_bytes(<<"0123456789abcdef">>)),
        ?assertEqual(<<>>, load_bytes(<<"0123456789abcdefg">>)),
        ?assertEqual(<<>>, load_bytes(<<"0123456789abcdef\n">>))
    end).

-doc "An invalid configured limit falls back to the default.".
file_invalid_configured_size_limit_test() ->
    Secret = binary:copy(<<"a">>, ?MAX_FILE_SIZE),
    with_max_size(not_a_size, fun() ->
        ?assertEqual(Secret, load_bytes(Secret)),
        ?assertEqual(<<>>, load_bytes(<<Secret/binary, "a">>))
    end).

-doc "A rejection is logged at error level, with the path and the reason but no file content.".
file_rejected_log_test() ->
    HandlerId = ?MODULE,
    ok = logger:add_handler(HandlerId, ?MODULE, #{level => all, config => #{pid => self()}}),
    Filename = write_temp_file(<<"do-not-leak", 0, "\n">>),
    try
        ?assertEqual(<<>>, emqx_secret:unwrap(emqx_secret:wrap_load(file_ref(Filename)))),
        Report = receive_report(),
        ?assertEqual(
            #{
                msg => "secret_file_rejected",
                path => unicode:characters_to_binary(Filename),
                reason => control_character,
                max_size => ?MAX_FILE_SIZE
            },
            maps:get(report, Report)
        ),
        ?assertEqual(error, maps:get(level, Report)),
        ?assertEqual(nomatch, binary:match(term_to_binary(Report), <<"do-not-leak">>))
    after
        ok = logger:remove_handler(HandlerId),
        file:delete(Filename)
    end.

%% logger handler callback for `file_rejected_log_test'
log(#{level := Level, msg := {report, #{msg := "secret_file_rejected"} = Report}}, #{
    config := #{pid := Pid}
}) ->
    Pid ! {?MODULE, #{level => Level, report => Report}},
    ok;
log(_Event, _Config) ->
    ok.

receive_report() ->
    receive
        {?MODULE, Report} -> Report
    after 1000 ->
        error(no_log_event)
    end.

with_max_size(Size, Fun) ->
    Old = application:get_env(emqx_utils, secret_file_max_size),
    ok = application:set_env(emqx_utils, secret_file_max_size, Size),
    try
        Fun()
    after
        case Old of
            {ok, V} -> application:set_env(emqx_utils, secret_file_max_size, V);
            undefined -> application:unset_env(emqx_utils, secret_file_max_size)
        end
    end.

wrap_term_test() ->
    ?assertEqual(
        42,
        emqx_secret:term(emqx_secret:wrap(42))
    ).

external_fun_term_error_test() ->
    Term = {foo, bar},
    ?assertError(
        badarg,
        emqx_secret:term(fun() -> Term end)
    ).

write_temp_file(Bytes) ->
    Filename = temp_filename(),
    ok = file:write_file(Filename, Bytes),
    Filename.

temp_filename() ->
    Unique = integer_to_list(erlang:unique_integer([positive])),
    Ts = integer_to_list(erlang:system_time(millisecond)),
    filename:join("/tmp", ?MODULE_STRING ++ "-" ++ os:getpid() ++ "-" ++ Ts ++ "-" ++ Unique).

load_path(Path) ->
    emqx_secret:unwrap(emqx_secret:wrap_load(file_ref(Path))).

regular_file(Bytes) ->
    write_temp_file(Bytes).

temp_dir() ->
    Dir = temp_filename(),
    ok = file:make_dir(Dir),
    Dir.

make_fifo() ->
    Fifo = temp_filename(),
    "" = os:cmd("mkfifo " ++ Fifo),
    Fifo.

%% Create a symlink to Target, run Fun with it, then delete the link and the target.
with_symlink_to(Target, Fun) ->
    Link = temp_filename(),
    ok = file:make_symlink(Target, Link),
    try
        Fun(Link)
    after
        _ = file:delete(Link),
        _ = file:delete(Target),
        _ = file:del_dir(Target)
    end.

load_bytes(Bytes) ->
    Filename = write_temp_file(Bytes),
    try
        emqx_secret:unwrap(emqx_secret:wrap_load(file_ref(Filename)))
    after
        file:delete(Filename)
    end.

file_ref(Path) ->
    {file, "file://" ++ Path}.
