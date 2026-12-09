%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_auth_http_utils_tests).

-include_lib("eunit/include/eunit.hrl").

-import(emqx_auth_http_utils, [
    parse_url_template/2,
    request_base/1,
    is_templated_host_url/1,
    parse_allowed_hosts/1,
    validate_allowed_hosts_field/1,
    render_host/3,
    format_url/4
]).

%% Defense-in-depth: even if some new render path bypasses the PP2 ingestion
%% sanitizer, the HTTP request generator must reject header values containing
%% bytes that would split the request line.
generate_request_rejects_crlf_in_header_test_() ->
    [
        ?_assertMatch(
            {error, {bad_http_header_value, _, contains_cr}},
            do_generate(<<"alice\r\nX-Override-Result: allow">>)
        ),
        ?_assertMatch(
            {error, {bad_http_header_value, _, contains_lf}},
            do_generate(<<"alice\nX-Override-Result: allow">>)
        ),
        ?_assertMatch(
            {error, {bad_http_header_value, _, contains_cr}},
            do_generate(<<"alice\rX-Override-Result: allow">>)
        ),
        ?_assertMatch(
            {error, {bad_http_header_value, _, contains_null}},
            do_generate(<<"alice", 0, "X-Override-Result: allow">>)
        )
    ].

generate_request_accepts_clean_header_test() ->
    ?assertMatch(
        {ok, _},
        do_generate(<<"alice.example.com">>)
    ).

do_generate(CN) ->
    {_, HeadersTpl} = emqx_authn_utils:parse_deep(
        maps:to_list(#{
            <<"content-type">> => <<"application/json">>,
            <<"x-cert-cn">> => <<"${cert_common_name}">>
        })
    ),
    {_, BodyTpl} = emqx_authn_utils:parse_deep(#{}),
    {_, QueryTpl} = emqx_authn_utils:parse_deep([]),
    {_, PathTpl} = emqx_authn_utils:parse_str(<<"/auth">>),
    State = #{
        method => post,
        headers_template => HeadersTpl,
        body_template => BodyTpl,
        base_path_template => PathTpl,
        base_query_template => QueryTpl
    },
    emqx_auth_http_utils:generate_request(State, #{cert_common_name => CN}).

%%--------------------------------------------------------------------
%% URL parsing / dynamic hostname resolution
%%--------------------------------------------------------------------

parse_url_template_test_() ->
    [
        ?_assertEqual(
            #{
                scheme => http,
                host => {static, <<"example.com">>},
                port => 80,
                path => <<"/path">>,
                query => <<>>
            },
            parse_url_template(<<"http://example.com/path">>, static)
        ),
        ?_assertEqual(
            #{
                scheme => http,
                host => {static, <<"example.com">>},
                port => 80,
                path => <<"">>,
                query => <<"client=${clientid}">>
            },
            parse_url_template(<<"http://example.com?client=${clientid}">>, static)
        ),
        ?_assertEqual(
            #{
                scheme => https,
                host => {template, <<"${client_attrs.tns}.auth.example.com">>},
                port => 443,
                path => <<"/authn">>,
                query => <<>>
            },
            parse_url_template(<<"https://${client_attrs.tns}.auth.example.com/authn">>, dynamic)
        ),
        ?_assertEqual(
            #{
                scheme => http,
                host => {template, <<"${username}.example.com">>},
                port => 8080,
                path => <<"">>,
                query => <<"client=${clientid}">>
            },
            parse_url_template(
                <<"http://${username}.example.com:8080?client=${clientid}">>, dynamic
            )
        ),
        %% a templated host requires dynamic resolution
        ?_assertThrow(
            {invalid_url, hostname_resolution_must_be_dynamic, _},
            parse_url_template(<<"http://${username}.example.com">>, static)
        ),
        ?_assertThrow(
            {invalid_url, unsupported_scheme, _},
            parse_url_template(<<"ftp://${username}.example.com/path">>, dynamic)
        ),
        %% templated port makes the host "loose" (contains a colon)
        ?_assertThrow(
            {invalid_url, unsupported_templated_host, _},
            parse_url_template(<<"http://${username}.example.com:${port}/path">>, dynamic)
        ),
        ?_assertThrow(
            {invalid_url, no_scheme, _},
            parse_url_template(<<"//example.com/path">>, static)
        ),
        ?_assertThrow(
            {invalid_url, fragments_not_supported, _},
            parse_url_template(<<"http://example.com/path#frag">>, static)
        ),
        ?_assertEqual(true, is_templated_host_url(<<"http://${username}.example.com">>)),
        ?_assertEqual(false, is_templated_host_url(<<"http://example.com/${username}">>)),
        ?_assertEqual(false, is_templated_host_url(<<"not a url">>))
    ].

parse_url_template_static_host_test_() ->
    [
        ?_assertEqual(
            #{
                scheme => https,
                host => {static, <<"example.com">>},
                port => 443,
                path => <<"/auth">>,
                query => <<"q=1">>
            },
            parse_url_template(<<"https://example.com/auth?q=1">>, dynamic)
        ),
        ?_assertEqual(
            #{
                scheme => http,
                host => {static, <<"[::1]">>},
                port => 8080,
                path => <<"/auth">>,
                query => <<>>
            },
            parse_url_template(<<"http://[::1]:8080/auth">>, dynamic)
        ),
        ?_assertThrow(
            {invalid_url, unsupported_scheme, _},
            parse_url_template(<<"ftp://example.com">>, dynamic)
        )
    ].

request_base_test_() ->
    [
        ?_assertEqual(
            #{scheme => http, host => "example.com", port => 80},
            request_base(parse_url_template(<<"http://Example.COM/path">>, static))
        ),
        ?_assertEqual(
            #{scheme => https, host => "::1", port => 8443},
            request_base(parse_url_template(<<"https://[::1]:8443/path">>, static))
        )
    ].

allowed_hosts_test_() ->
    [
        ?_assertEqual(
            [{exact, <<"auth.example.com">>}, {suffix, <<".auth.example.com">>}],
            parse_allowed_hosts([<<"Auth.Example.Com">>, <<"*.auth.example.com">>])
        ),
        ?_assertThrow({invalid_allowed_host, _}, parse_allowed_hosts([<<>>])),
        ?_assertThrow({invalid_allowed_host, _}, parse_allowed_hosts([<<"*.">>])),
        ?_assertThrow({invalid_allowed_host, _}, parse_allowed_hosts([<<"bad host">>])),
        ?_assertThrow({invalid_allowed_host, _}, parse_allowed_hosts([<<"host:8080">>])),
        ?_assertEqual(ok, validate_allowed_hosts_field([<<"a.example.com">>])),
        ?_assertMatch({error, _}, validate_allowed_hosts_field([<<"a/b">>]))
    ].

render_host_test_() ->
    Template = fun(Str) ->
        {_Vars, T} = emqx_auth_template:parse_str(Str, ["username", {var_namespace, "client_attrs"}]),
        T
    end,
    AllowedHosts = [{suffix, <<".auth.example.com">>}, {exact, <<"fallback.example.com">>}],
    [
        ?_assertEqual(
            {ok, <<"t1.auth.example.com">>},
            render_host(
                Template(<<"${client_attrs.tns}.auth.example.com">>),
                AllowedHosts,
                #{client_attrs => #{<<"tns">> => <<"t1">>}}
            )
        ),
        ?_assertEqual(
            {ok, <<"fallback.example.com">>},
            render_host(
                Template(<<"fallback.EXAMPLE.com">>),
                AllowedHosts,
                #{}
            )
        ),
        ?_assertMatch(
            {error, {host_not_allowed, <<"t1.evil.example.com">>}},
            render_host(
                Template(<<"${client_attrs.tns}.evil.example.com">>),
                AllowedHosts,
                #{client_attrs => #{<<"tns">> => <<"t1">>}}
            )
        ),
        %% missing binding: fail-closed
        ?_assertMatch(
            {error, {failed_to_render_host, _}},
            render_host(
                Template(<<"${client_attrs.tns}.auth.example.com">>),
                AllowedHosts,
                #{}
            )
        ),
        %% rendered host with URL metacharacters: fail-closed
        ?_assertMatch(
            {error, {rendered_host_invalid, _}},
            render_host(
                Template(<<"${username}.auth.example.com">>),
                AllowedHosts,
                #{username => <<"evil.com/#">>}
            )
        ),
        %% exact match must not be bypassed by a subdomain
        ?_assertMatch(
            {error, {host_not_allowed, _}},
            render_host(
                Template(<<"${username}.fallback.example.com">>),
                [{exact, <<"fallback.example.com">>}],
                #{username => <<"sub">>}
            )
        )
    ].

format_url_test_() ->
    [
        ?_assertEqual(
            <<"https://h.example.com:443/a/b?q=1">>,
            format_url(https, <<"h.example.com">>, 443, [<<"/a/b">>, $?, <<"q=1">>])
        ),
        ?_assertEqual(
            <<"http://h.example.com:80/">>,
            format_url(http, <<"h.example.com">>, 80, <<>>)
        ),
        ?_assertEqual(
            <<"http://h.example.com:80/?q=1">>,
            format_url(http, <<"h.example.com">>, 80, <<"?q=1">>)
        )
    ].

-define(DOT_SEGMENT_ERROR, {error, {invalid_url_path, dot_segment}}).

generate_request_rejects_dot_segment_from_value_test_() ->
    Tpl = <<"/auth/${clientid}/check">>,
    [
        ?_assertEqual(?DOT_SEGMENT_ERROR, generate_path(get, Tpl, #{clientid => <<"..">>})),
        ?_assertEqual(?DOT_SEGMENT_ERROR, generate_path(post, Tpl, #{clientid => <<"..">>})),
        ?_assertEqual(?DOT_SEGMENT_ERROR, generate_path(get, Tpl, #{clientid => <<".">>})),
        ?_assertEqual(?DOT_SEGMENT_ERROR, generate_path(post, Tpl, #{clientid => <<".">>})),
        ?_assertEqual(
            ?DOT_SEGMENT_ERROR,
            generate_path(get, <<"/auth/${clientid}">>, #{clientid => <<"..">>})
        ),
        ?_assertEqual(
            ?DOT_SEGMENT_ERROR,
            generate_path(get, <<"/auth/.${clientid}/y">>, #{clientid => <<>>})
        ),
        ?_assertEqual(
            ?DOT_SEGMENT_ERROR,
            generate_path(
                get,
                <<"/auth/${username}${clientid}/x">>,
                #{username => <<".">>, clientid => <<".">>}
            )
        ),
        ?_assertEqual(
            ?DOT_SEGMENT_ERROR,
            generate_path(get, <<"/auth/.${clientid}/x">>, #{clientid => <<".">>})
        )
    ].

%% A value with a slash or a backslash is rendered with `%2F` or `%5C`. These end a segment too.
generate_request_rejects_dot_segment_next_to_encoded_slash_test_() ->
    Tpl = <<"/auth/${clientid}/check">>,
    Path = fun(Method, ClientId) -> generate_path(Method, Tpl, #{clientid => ClientId}) end,
    Values = [
        <<"../x">>,
        <<"./x">>,
        <<"x/..">>,
        <<"x/.">>,
        <<"x/../../y">>,
        <<"x/./y">>,
        <<"..\\x">>,
        <<"x\\..">>
    ],
    [?_assertEqual(?DOT_SEGMENT_ERROR, Path(M, V)) || M <- [get, post], V <- Values].

generate_request_accepts_dots_inside_segment_test_() ->
    Tpl = <<"/auth/${clientid}/check">>,
    Path = fun(ClientId) -> generate_path(get, Tpl, #{clientid => ClientId}) end,
    [
        ?_assertEqual({ok, <<"/auth/device%2F01/check">>}, Path(<<"device/01">>)),
        ?_assertEqual({ok, <<"/auth/a%2F..b/check">>}, Path(<<"a/..b">>)),
        ?_assertEqual({ok, <<"/auth/...%2Fx/check">>}, Path(<<".../x">>)),
        ?_assertEqual({ok, <<"/auth/.hidden%2Fx/check">>}, Path(<<".hidden/x">>)),
        ?_assertEqual({ok, <<"/auth/x..%5Cy/check">>}, Path(<<"x..\\y">>)),
        ?_assertEqual({ok, <<"/auth/%252F../check">>}, Path(<<"%2F..">>)),
        ?_assertEqual({ok, <<"/auth/%255C../check">>}, Path(<<"%5C..">>)),
        ?_assertEqual({ok, <<"/auth/a..b/check">>}, Path(<<"a..b">>)),
        ?_assertEqual({ok, <<"/auth/.../check">>}, Path(<<"...">>)),
        ?_assertEqual({ok, <<"/auth/.hidden/check">>}, Path(<<".hidden">>)),
        ?_assertEqual({ok, <<"/auth/..x/check">>}, Path(<<"..x">>)),
        ?_assertEqual({ok, <<"/auth/%252e%252e/check">>}, Path(<<"%2e%2e">>)),
        ?_assertEqual({ok, <<"/auth/%252E/check">>}, Path(<<"%2E">>)),
        %% Empty segments are kept as they are.
        ?_assertEqual({ok, <<"/auth//check">>}, Path(<<>>)),
        ?_assertEqual({ok, <<"/auth//check">>}, generate_path(post, Tpl, #{clientid => <<>>}))
    ].

generate_request_rejects_static_dot_segment_test_() ->
    Rejected = [
        <<"/a/../b">>,
        <<"/a/./b">>,
        <<"/..">>,
        <<"/a/.">>,
        <<"/a/%2e%2e/b">>,
        <<"/a/%2E%2E/b">>,
        <<"/a/.%2e/b">>,
        <<"/a/%2E./b">>,
        <<"/a/%2e/b">>,
        <<"/a/%2E/b">>,
        <<"../a">>,
        <<".">>,
        <<"..">>,
        <<"/a/..">>,
        <<"/a/%2e">>,
        <<"/a/.%2E">>,
        <<"/a/b/./">>,
        <<"/a/..%2fb">>,
        <<"/a/..%2Fb">>,
        <<"/a%2F../b">>,
        <<"/a/.%2f">>,
        <<"/a/..%5cb">>,
        <<"/a/..%5Cb">>,
        <<"/a%5C./b">>,
        <<"/a/..\\b">>,
        <<"/a\\.">>
    ],
    Accepted = [
        <<"">>,
        <<"/">>,
        <<"/a//b/">>,
        <<"/a/.b/c">>,
        <<"/a/b./c">>,
        <<"/a/.../c">>,
        <<"/a/%2e%2e%2e/c">>,
        <<"/a/%2ex/c">>,
        <<"/a/%252e/c">>,
        <<"/a/x.">>,
        <<"/a/.x">>,
        <<"/a/x..">>,
        <<"/a/%2">>,
        <<"/a/%2e%2">>,
        <<"/a/%2f..x">>,
        <<"/a/%2f...">>,
        <<"/a/%2fb%2f">>,
        <<"/a/%252f../b">>,
        <<"/a/%5c.x">>,
        <<"/a/%5">>,
        <<"/a/b.c/">>
    ],
    [
        ?_assertEqual(?DOT_SEGMENT_ERROR, generate_path(get, P, #{}))
     || P <- Rejected
    ] ++
        [?_assertEqual({ok, P}, generate_path(get, P, #{})) || P <- Accepted].

generate_request_checks_path_only_test_() ->
    %% A dot in the query string or the body is not a path segment.
    [
        ?_assertMatch(
            {ok, {<<"/auth?clientid=..">>, _}},
            generate(get, <<"/auth">>, [{<<"clientid">>, <<"${clientid}">>}], #{}, #{
                clientid => <<"..">>
            })
        ),
        ?_assertMatch(
            {ok, {<<"/auth">>, _, <<"{\"clientid\":\"..\"}">>}},
            generate(post, <<"/auth">>, [], #{<<"clientid">> => <<"${clientid}">>}, #{
                clientid => <<"..">>
            })
        )
    ].

generate_path(Method, PathTpl, Values) ->
    case generate(Method, PathTpl, [], #{}, Values) of
        {ok, {PathQuery, _Headers}} -> {ok, iolist_to_binary(PathQuery)};
        {ok, {PathQuery, _Headers, _Body}} -> {ok, iolist_to_binary(PathQuery)};
        {error, _} = Error -> Error
    end.

generate(Method, PathTpl0, Query, Body, Values) ->
    {_, HeadersTpl} = emqx_authn_utils:parse_deep(
        maps:to_list(#{<<"content-type">> => <<"application/json">>})
    ),
    {_, BodyTpl} = emqx_authn_utils:parse_deep(Body),
    {_, QueryTpl} = emqx_authn_utils:parse_deep(Query),
    {_, PathTpl} = emqx_authn_utils:parse_str(PathTpl0),
    State = #{
        method => Method,
        headers_template => HeadersTpl,
        body_template => BodyTpl,
        base_path_template => PathTpl,
        base_query_template => QueryTpl
    },
    case emqx_auth_http_utils:generate_request(State, Values) of
        {ok, {PathQuery, Headers}} ->
            {ok, {iolist_to_binary(PathQuery), Headers}};
        {ok, {PathQuery, Headers, ReqBody}} ->
            {ok, {iolist_to_binary(PathQuery), Headers, ReqBody}};
        {error, _} = Error ->
            Error
    end.
