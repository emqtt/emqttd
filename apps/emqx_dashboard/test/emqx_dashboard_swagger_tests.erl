%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_dashboard_swagger_tests).

-include_lib("eunit/include/eunit.hrl").

-define(JSON, <<"application/json">>).

check(Method, ContentType) ->
    Headers =
        case ContentType of
            undefined -> #{};
            _ -> #{<<"content-type">> => ContentType}
        end,
    Params = #{body => #{<<"k">> => <<"v">>}, headers => Headers},
    emqx_dashboard_swagger:validate_content_type(Params, #{method => Method}, ?JSON).

%% PUT, POST and PATCH requests with a body must have the expected content type.
validate_content_type_test_() ->
    [
        {atom_to_list(Method), [
            ?_assertMatch({ok, _}, check(Method, ?JSON)),
            ?_assertMatch({ok, _}, check(Method, <<"application/json; charset=utf-8">>)),
            ?_assertMatch({415, 'UNSUPPORTED_MEDIA_TYPE', _}, check(Method, <<"text/plain">>)),
            ?_assertMatch({415, 'UNSUPPORTED_MEDIA_TYPE', _}, check(Method, undefined))
        ]}
     || Method <- [put, post, patch]
    ].

%% A request without a body, or a GET or DELETE request, is not checked.
validate_content_type_skip_test_() ->
    [
        ?_assertMatch({ok, _}, check(get, <<"text/plain">>)),
        ?_assertMatch({ok, _}, check(delete, <<"text/plain">>)),
        ?_assertMatch(
            {ok, _},
            emqx_dashboard_swagger:validate_content_type(
                #{body => #{}, headers => #{}}, #{method => patch}, ?JSON
            )
        )
    ].
