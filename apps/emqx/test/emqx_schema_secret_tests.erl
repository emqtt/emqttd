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

-doc """
A converted file secret serializes back to the same `file://` source, with one prefix.
`make_serializable` and the config writer both go through `source/1`.
""".
file_source_round_trip_test_() ->
    [
        {atom_to_list(Name), fun() ->
            Secret = convert(Value, #{}),
            ?assertEqual(?FILE_SRC, emqx_schema_secret:source(Secret)),
            ?assertEqual(?FILE_SRC, convert(Secret, #{make_serializable => true})),
            ?assertEqual(Secret, convert(convert(Secret, #{make_serializable => true}), #{}))
        end}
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
