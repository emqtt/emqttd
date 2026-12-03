%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_schema_secret_tests).

-include_lib("eunit/include/eunit.hrl").

-define(DENIED,
    <<"A 'file://' secret is not allowed in a namespace. Set the secret value directly.">>
).
-define(FILE_SRC, <<"file:///no/such/dir/secret">>).

ns_opts() ->
    emqx_schema_secret:check_opts(<<"ns1">>).

convert(Value, Opts) ->
    emqx_schema_secret:convert_secret(Value, Opts).

%% Every form of a `file://` source that the converter accepts.
file_forms() ->
    [
        {binary, ?FILE_SRC},
        {string, binary_to_list(?FILE_SRC)},
        {chardata_split_scheme, [<<"file:">>, "///no/such/dir/secret"]},
        {chardata_nested, ["file://", [<<"/no/such">>, "/dir/secret"]]},
        {chardata_codepoints, [$f, $i, $l, $e, $:, $/, $/ | "/no/such/dir/secret"]},
        {wrapped, emqx_secret:wrap_load({file, ?FILE_SRC})}
    ].

check_opts_test() ->
    ?assertEqual(#{}, emqx_schema_secret:check_opts(global)),
    ?assertEqual(#{file_secret => deny}, ns_opts()).

namespace_denies_file_forms_test_() ->
    [
        {atom_to_list(Name), ?_assertThrow(?DENIED, convert(Value, ns_opts()))}
     || {Name, Value} <- file_forms()
    ].

namespace_denies_serializable_file_forms_test_() ->
    Opts = maps:put(make_serializable, true, ns_opts()),
    [
        {atom_to_list(Name), ?_assertThrow(?DENIED, convert(Value, Opts))}
     || {Name, Value} <- file_forms()
    ].

%% Without the namespace option, each form becomes a file secret. The file is not read.
global_accepts_file_forms_test_() ->
    [
        {atom_to_list(Name), ?_assertMatch({file, _}, emqx_secret:term(convert(Value, #{})))}
     || {Name, Value} <- file_forms()
    ].

namespace_accepts_other_values_test_() ->
    Opts = ns_opts(),
    Unwrap = fun(Value) -> emqx_secret:unwrap(convert(Value, Opts)) end,
    Foreign = fun() -> <<"foreign">> end,
    [
        ?_assertEqual(<<"pass">>, Unwrap(<<"pass">>)),
        ?_assertEqual(<<"pass">>, Unwrap("pass")),
        ?_assertEqual(<<"password">>, Unwrap(["pass", <<"word">>])),
        ?_assertEqual(<<"pässwörd"/utf8>>, Unwrap("pässwörd")),
        ?_assertEqual(<<"123">>, Unwrap(123)),
        ?_assertEqual(<<"x file:///etc/hostname">>, Unwrap(<<"x file:///etc/hostname">>)),
        ?_assertEqual(<<"FILE:///etc/hostname">>, Unwrap(<<"FILE:///etc/hostname">>)),
        ?_assertEqual(<<"pass">>, Unwrap(emqx_secret:wrap(<<"pass">>))),
        ?_assertEqual(Foreign, convert(Foreign, Opts)),
        ?_assertEqual(undefined, convert(undefined, Opts)),
        ?_assertEqual(
            <<"pass">>,
            convert(emqx_secret:wrap(<<"pass">>), maps:put(make_serializable, true, Opts))
        )
    ].

namespace_keeps_conversion_errors_test_() ->
    Opts = ns_opts(),
    [
        ?_assertThrow(invalid_type, convert(not_a_secret, Opts)),
        ?_assertThrow(invalid_string, convert([16#D800], Opts))
    ].

secret(Value) ->
    emqx_schema_secret:convert_secret(Value, #{}).

file_sources_test() ->
    Conf = #{
        server => <<"localhost:1883">>,
        username => "file://not-a-secret-field",
        password => secret(<<"file:///run/secrets/password">>),
        pool_size => 8,
        ssl => #{enable => true, password => secret("file://${EMQX_ETC_DIR}/key-password")},
        authentication => [
            #{mechanism => plain, password => secret(<<"plain">>)},
            #{mechanism => plain, password => secret(<<"file://relative/path">>)}
        ],
        %% A closure that is not a secret.
        callback => fun() -> {file, <<"file:///not/a/secret">>} end
    },
    ?assertEqual(
        [
            <<"file://${EMQX_ETC_DIR}/key-password">>,
            <<"file:///run/secrets/password">>,
            <<"file://relative/path">>
        ],
        lists:sort(emqx_schema_secret:file_sources(Conf))
    ).

file_sources_none_test() ->
    Conf = #{
        password => secret(<<"plain">>),
        list => [1, "string", <<"binary">>, atom, {tuple, 1}],
        improper => [a | b]
    },
    ?assertEqual([], emqx_schema_secret:file_sources(Conf)),
    ?assertEqual([], emqx_schema_secret:file_sources(undefined)).

%% A `file://' secret of the schema takes the allow list from the config each time it
%% is unwrapped.
file_secret_allow_list_test() ->
    File = filename:join("/tmp", ?MODULE_STRING ++ "-list-" ++ os:getpid()),
    FileRef = iolist_to_binary(["file://", File]),
    ok = file:write_file(File, <<"from-file\n">>),
    NodeConf = emqx_config:get([node], undefined),
    SetAllowList = fun(Patterns) ->
        emqx_config:put([node, secret_file_allow_list], Patterns)
    end,
    try
        ok = emqx_config:erase(node),
        Secret = secret(FileRef),
        ?assertEqual({file, FileRef}, emqx_secret:term(Secret)),
        %% No list in the config, as before the node loads its config.
        ?assertEqual(<<"from-file">>, emqx_secret:unwrap(Secret)),
        ?assertEqual(ok, emqx_schema_secret:check_file_source(FileRef)),
        SetAllowList([<<"/no/such/dir/*">>]),
        ?assertEqual(<<>>, emqx_secret:unwrap(Secret)),
        ?assertMatch(
            {error, #{reason := not_in_allow_list}},
            emqx_schema_secret:check_file_source(FileRef)
        ),
        %% A validator gets no value for it: the empty secret is not validated.
        ReadOpts = emqx_schema_secret:validator_opts(),
        NoReads = emqx_common_test_helpers:file_reads(fun() ->
            file = emqx_schema_secret:unwrap_in_validator(Secret, ReadOpts)
        end),
        ?assertEqual([], NoReads),
        SetAllowList([<<"/tmp/*">>]),
        ?assertEqual(<<"from-file">>, emqx_secret:unwrap(Secret)),
        ?assertEqual(ok, emqx_schema_secret:check_file_source(FileRef)),
        ?assertEqual(
            {value, <<"from-file">>},
            emqx_schema_secret:unwrap_in_validator(Secret, ReadOpts)
        )
    after
        ok = emqx_config:erase(node),
        NodeConf =:= undefined orelse emqx_config:put([node], NodeConf),
        file:delete(File)
    end.

%% A validator reads the file of a `file://' secret only in a check that has the
%% options of `validator_opts/0'.
unwrap_in_validator_test() ->
    File = filename:join("/tmp", ?MODULE_STRING ++ "-" ++ os:getpid()),
    ok = file:write_file(File, <<"from-file\n">>),
    try
        FileSecret = secret(iolist_to_binary(["file://", File])),
        Unwrap = fun(Secret, Opts) -> emqx_schema_secret:unwrap_in_validator(Secret, Opts) end,
        ReadOpts = emqx_schema_secret:validator_opts(),
        %% A check without these options: at boot, or of an API request body.
        NoReads = emqx_common_test_helpers:file_reads(fun() ->
            file = Unwrap(FileSecret, #{}),
            file = Unwrap(FileSecret, #{maybe_obfuscated => true}),
            file = Unwrap(FileSecret, emqx_schema_secret:check_opts(global))
        end),
        ?assertEqual([], NoReads),
        Reads = emqx_common_test_helpers:file_reads(fun() ->
            {value, <<"from-file">>} = Unwrap(FileSecret, ReadOpts)
        end),
        ?assertEqual([File], Reads),
        %% A secret that is not from a file has its value in each check.
        Plain = secret(<<"plain">>),
        ?assertEqual({value, <<"plain">>}, Unwrap(Plain, #{})),
        ?assertEqual({value, <<"plain">>}, Unwrap(Plain, ReadOpts)),
        ?assertEqual({value, <<"raw">>}, Unwrap(<<"raw">>, #{}))
    after
        file:delete(File)
    end.

%% With the key path of an update, a validator reads the file only for a secret under
%% that path. HOCON gives the validator the path of its field, in reverse order.
unwrap_in_validator_scope_test() ->
    File = filename:join("/tmp", ?MODULE_STRING ++ "-scope-" ++ os:getpid()),
    ok = file:write_file(File, <<"from-file\n">>),
    try
        FileSecret = secret(iolist_to_binary(["file://", File])),
        ReadOpts = emqx_schema_secret:validator_opts([connectors, mqtt, <<"c1">>]),
        Unwrap = fun(FieldPath) ->
            Opts = ReadOpts#{stack => lists:reverse(FieldPath)},
            emqx_schema_secret:unwrap_in_validator(FileSecret, Opts)
        end,
        NoReads = emqx_common_test_helpers:file_reads(fun() ->
            %% Another connector, another type, a shorter path, no path.
            file = Unwrap([<<"connectors">>, <<"mqtt">>, <<"c2">>, <<"password">>]),
            file = Unwrap([<<"connectors">>, <<"http">>, <<"c1">>, <<"password">>]),
            file = Unwrap([<<"connectors">>, <<"mqtt">>]),
            file = emqx_schema_secret:unwrap_in_validator(FileSecret, ReadOpts)
        end),
        ?assertEqual([], NoReads),
        Reads = emqx_common_test_helpers:file_reads(fun() ->
            {value, <<"from-file">>} =
                Unwrap([<<"connectors">>, <<"mqtt">>, <<"c1">>, <<"password">>]),
            %% Field names can be strings or atoms.
            {value, <<"from-file">>} =
                Unwrap(["connectors", mqtt, <<"c1">>, "ssl", "password"])
        end),
        ?assertEqual([File, File], Reads),
        %% A secret that is not from a file has its value for each path.
        ?assertEqual(
            {value, <<"plain">>},
            emqx_schema_secret:unwrap_in_validator(secret(<<"plain">>), ReadOpts)
        )
    after
        file:delete(File)
    end.
