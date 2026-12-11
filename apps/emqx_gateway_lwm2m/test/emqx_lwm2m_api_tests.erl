%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_lwm2m_api_tests).

-include_lib("eunit/include/eunit.hrl").

-define(CLIENT, <<"unit-client">>).

missing_client_test() ->
    with_lookup(
        fun(lwm2m, ?CLIENT) -> [] end,
        fun assert_client_not_found/0
    ).

unavailable_registry_test() ->
    Tab = emqx_gateway_cm_registry:tabname(lwm2m),
    with_lookup(
        fun(lwm2m, ClientId) -> exit({aborted, {no_exists, [Tab, ClientId]}}) end,
        fun assert_client_not_found/0
    ).

other_registry_results_test() ->
    Tab = emqx_gateway_cm_registry:tabname(lwm2m),
    Reasons = [
        {aborted, {no_exists, [Tab, <<"different-client">>]}},
        {aborted, registry_read_failed}
    ],
    lists:foreach(
        fun(Reason) ->
            with_lookup(
                fun(lwm2m, ?CLIENT) -> exit(Reason) end,
                fun() ->
                    lists:foreach(
                        fun(Request) -> ?assertExit(Reason, Request()) end,
                        requests()
                    )
                end
            )
        end,
        Reasons
    ).

registered_client_test() ->
    Channel = self(),
    ok = meck:new(emqx_lwm2m_channel, [passthrough, no_link]),
    try
        ok = meck:expect(emqx_lwm2m_channel, lookup_cmd, fun(Pid, _, _) when Pid =:= Channel ->
            {ok, undefined}
        end),
        ok = meck:expect(emqx_lwm2m_channel, send_cmd, fun(Pid, _) when Pid =:= Channel ->
            ok
        end),
        with_lookup(
            fun(lwm2m, ?CLIENT) -> [Channel] end,
            fun() ->
                [Lookup | Commands] = requests(),
                ?assertMatch({200, #{clientid := ?CLIENT}}, Lookup()),
                lists:foreach(fun(Request) -> ?assertEqual({204}, Request()) end, Commands)
            end
        )
    after
        meck:unload(emqx_lwm2m_channel)
    end.

assert_client_not_found() ->
    lists:foreach(
        fun(Request) ->
            ?assertEqual({404, #{code => 'CLIENT_NOT_FOUND'}}, Request())
        end,
        requests()
    ).

requests() ->
    Params = #{bindings => #{clientid => ?CLIENT}},
    Resource = #{<<"path">> => <<"/3/0/0">>},
    [
        fun() ->
            emqx_lwm2m_api:lookup(get, Params#{
                query_string => Resource#{<<"action">> => <<"read">>}
            })
        end,
        fun() ->
            emqx_lwm2m_api:observe(post, Params#{query_string => Resource#{<<"enable">> => true}})
        end,
        fun() -> emqx_lwm2m_api:read(post, Params#{query_string => Resource}) end,
        fun() ->
            Qs = Resource#{<<"type">> => <<"String">>, <<"value">> => <<"test">>},
            emqx_lwm2m_api:write(post, Params#{query_string => Qs})
        end
    ].

with_lookup(Lookup, Check) ->
    ok = meck:new(emqx_gateway_cm_registry, [passthrough, no_link]),
    try
        ok = meck:expect(emqx_gateway_cm_registry, lookup_channels, Lookup),
        Check()
    after
        meck:unload(emqx_gateway_cm_registry)
    end.
