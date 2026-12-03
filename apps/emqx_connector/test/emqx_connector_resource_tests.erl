%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_connector_resource_tests).

-include_lib("eunit/include/eunit.hrl").

%% Logger handler callback
-export([log/2]).

setup(Enable) ->
    persistent_term:put(
        {emqx_utils_ssrf, cache},
        #{
            enable => Enable,
            allow_cidrs => [],
            deny_cidrs => emqx_utils_ssrf:compile_cidrs(
                emqx_utils_ssrf:default_deny_cidrs()
            ),
            deny_hosts => []
        }
    ).

teardown() ->
    persistent_term:erase({emqx_utils_ssrf, cache}).

with_ssrf(Enable, Fun) ->
    setup(Enable),
    try
        Fun()
    after
        teardown()
    end.

parse_url_allows_public_host_test() ->
    with_ssrf(true, fun() ->
        ?assertMatch(
            {_, _},
            emqx_connector_resource:parse_url(<<"http://example.com:8080/path">>)
        )
    end).

parse_url_rejects_imds_test() ->
    with_ssrf(true, fun() ->
        ?assertThrow(
            #{kind := validation_error, reason := <<"Address resolves", _/binary>>},
            emqx_connector_resource:parse_url(<<"http://169.254.169.254/">>)
        )
    end).

parse_url_rejects_rfc1918_test() ->
    with_ssrf(true, fun() ->
        ?assertThrow(
            #{kind := validation_error},
            emqx_connector_resource:parse_url(<<"http://10.0.0.1:8080/">>)
        )
    end).

parse_url_allows_private_when_disabled_test() ->
    with_ssrf(false, fun() ->
        ?assertMatch(
            {_, _},
            emqx_connector_resource:parse_url(<<"http://10.0.0.1:8080/">>)
        )
    end).

%%--------------------------------------------------------------------
%% `file://' secrets in a dry run
%%--------------------------------------------------------------------

check_secret_files_test_() ->
    File = <<"/run/secrets/password">>,
    Conf = #{
        server => <<"localhost:1883">>,
        password => emqx_schema_secret:convert_secret(<<"file://", File/binary>>, #{})
    },
    PlainConf = Conf#{password := emqx_schema_secret:convert_secret(<<"plain">>, #{})},
    LogMeta = #{config_root => connectors, type => <<"mqtt">>, name => <<"c1">>},
    SetAllowList = fun(Patterns) ->
        emqx_config:put([node, secret_file_allow_list], Patterns)
    end,
    {setup, local,
        fun() ->
            ok = logger:add_handler(?MODULE, ?MODULE, #{config => #{pid => self()}}),
            NodeConf = emqx_config:get([node], undefined),
            ok = emqx_config:erase(node),
            NodeConf
        end,
        fun(NodeConf) ->
            ok = emqx_config:erase(node),
            NodeConf =:= undefined orelse emqx_config:put([node], NodeConf),
            logger:remove_handler(?MODULE)
        end,
        [
            {"the allow list decides", fun() ->
                ?assertEqual(ok, emqx_connector_resource:check_secret_files(LogMeta, Conf)),
                SetAllowList([<<"/run/secrets/*">>]),
                ?assertEqual(ok, emqx_connector_resource:check_secret_files(LogMeta, Conf)),
                ?assertEqual([], denied_logs()),
                SetAllowList([<<"/etc/emqx/*">>]),
                {error, Message} = emqx_connector_resource:check_secret_files(LogMeta, Conf),
                ?assertMatch({_, _}, binary:match(Message, File)),
                ?assertMatch(
                    {_, _}, binary:match(Message, <<"node.secret_file_allow_list">>)
                ),
                ?assertMatch(
                    [
                        #{
                            msg := "secret_file_read_denied",
                            path := File,
                            reason := not_in_allow_list,
                            config_root := connectors,
                            type := <<"mqtt">>,
                            name := <<"c1">>
                        }
                    ],
                    denied_logs()
                ),
                ?assertEqual(
                    ok, emqx_connector_resource:check_secret_files(LogMeta, PlainConf)
                ),
                ?assertEqual([], denied_logs())
            end}
        ]}.

log(
    #{msg := {report, #{msg := "secret_file_read_denied"} = Report}, level := error},
    #{config := #{pid := Pid}}
) ->
    Pid ! {connector_denied_log, Report},
    ok;
log(_Event, _Config) ->
    ok.

denied_logs() ->
    receive
        {connector_denied_log, Report} -> [Report | denied_logs()]
    after 0 ->
        []
    end.
