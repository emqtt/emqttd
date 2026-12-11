%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_rule_engine_api).

-include("rule_engine.hrl").
-include("emqx_rule_engine_internal.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("hocon/include/hoconsc.hrl").
-include_lib("typerefl/include/types.hrl").
-include_lib("emqx_utils/include/emqx_http_api.hrl").
-include_lib("emqx/include/emqx_config.hrl").
-include_lib("emqx_utils/include/emqx_api_key_scopes.hrl").

%% Builds atoms that need not exist yet.
-elvis([{elvis_style, no_common_caveats_call, disable}]).

-behaviour(minirest_api).

-import(hoconsc, [mk/2, ref/2, array/1]).

-export([printable_function_name/2]).

%% Swagger specs from hocon schema
-export([api_spec/0, paths/0, schema/1, namespace/0]).

%% API callbacks
-export([
    '/rule_engine'/2,
    '/rule_events'/2,
    '/rule_test'/2,
    '/rules'/2,
    '/rules/:id'/2,
    '/rules/:id/test'/2,
    '/rules/:id/metrics'/2,
    '/rules/:id/metrics/reset'/2
]).

%% minirest filter callback
-export([filter/2, rules_filter/2]).

%% query callback
-export([run_fuzzy_match/2, format_rule_info_resp/2]).
-export([scopes/0]).

%%------------------------------------------------------------------------------
%% Type declarations
%%------------------------------------------------------------------------------

-define(RPC_GET_METRICS_TIMEOUT, 5_000).

-define(ERR_BADARGS(REASON), begin
    R0 = err_msg(REASON),
    <<"Bad Arguments: ", R0/binary>>
end).

-define(CHECK_PARAMS(PARAMS, TAG, EXPR),
    case emqx_rule_api_schema:check_params(PARAMS, TAG) of
        {ok, CheckedParams} ->
            EXPR;
        {error, REASON} ->
            {400, #{code => 'BAD_REQUEST', message => ?ERR_BADARGS(REASON)}}
    end
).

%% Metrics map value
-define(METRICS_VAL(
    MATCH,
    PASS,
    FAIL,
    FAIL_EX,
    FAIL_NORES,
    O_TOTAL,
    O_FAIL,
    O_FAIL_OOS,
    O_FAIL_UNKNOWN,
    O_SUCC,
    O_DISCARDED,
    RATE,
    RATE_MAX,
    RATE_5
),
    #{
        'matched' => MATCH,
        'passed' => PASS,
        'failed' => FAIL,
        'failed.exception' => FAIL_EX,
        'failed.no_result' => FAIL_NORES,
        'actions.total' => O_TOTAL,
        'actions.failed' => O_FAIL,
        'actions.failed.out_of_service' => O_FAIL_OOS,
        'actions.failed.unknown' => O_FAIL_UNKNOWN,
        'actions.success' => O_SUCC,
        'actions.discarded' => O_DISCARDED,
        'matched.rate' => RATE,
        'matched.rate.max' => RATE_MAX,
        'matched.rate.last5m' => RATE_5
    }
).

-define(METRICS_VAL_ZERO, ?METRICS_VAL(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)).

%% Metrics map match pattern
-define(METRICS_PAT(
    MATCH,
    PASS,
    FAIL,
    FAIL_EX,
    FAIL_NORES,
    O_TOTAL,
    O_FAIL,
    O_FAIL_OOS,
    O_FAIL_UNKNOWN,
    O_SUCC,
    O_DISCARDED,
    RATE,
    RATE_MAX,
    RATE_5
),
    #{
        'matched' := MATCH,
        'passed' := PASS,
        'failed' := FAIL,
        'failed.exception' := FAIL_EX,
        'failed.no_result' := FAIL_NORES,
        'actions.total' := O_TOTAL,
        'actions.failed' := O_FAIL,
        'actions.failed.out_of_service' := O_FAIL_OOS,
        'actions.failed.unknown' := O_FAIL_UNKNOWN,
        'actions.success' := O_SUCC,
        'actions.discarded' := O_DISCARDED,
        'matched.rate' := RATE,
        'matched.rate.max' := RATE_MAX,
        'matched.rate.last5m' := RATE_5
    }
).

-define(RULE_QS_SCHEMA, [
    {<<"enable">>, atom},
    {<<"from">>, binary},
    {<<"like_id">>, binary},
    {<<"like_from">>, binary},
    {<<"match_from">>, binary},
    {<<"action">>, binary},
    {<<"source">>, binary},
    {<<"like_description">>, binary}
]).

-type maybe_namespace() :: ?global_ns | binary().

%%-------------------------------------------------------------------------------------------------
%% `minirest' and `minirest_trails' API
%%-------------------------------------------------------------------------------------------------

namespace() -> "rule".

api_spec() ->
    emqx_dashboard_swagger:spec(?MODULE, #{
        check_schema => fun emqx_dashboard_swagger:validate_content_type_json/2
    }).

scopes() -> ?SCOPE_DATA_INTEGRATION.

paths() ->
    [
        "/rule_engine",
        "/rule_events",
        "/rule_test",
        "/rules",
        "/rules/:id",
        "/rules/:id/test",
        "/rules/:id/metrics",
        "/rules/:id/metrics/reset"
    ].

error_schema(Code, Message) when is_atom(Code) ->
    emqx_dashboard_swagger:error_codes([Code], Message).

rule_engine_schema() ->
    ref(emqx_rule_api_schema, "rule_engine").

rule_creation_schema() ->
    ref(emqx_rule_api_schema, "rule_creation").

rule_test_schema() ->
    ref(emqx_rule_api_schema, "rule_test").

rule_apply_test_schema() ->
    ref(emqx_rule_api_schema, "rule_apply_test").

rule_info_schema() ->
    ref(emqx_rule_api_schema, "rule_info").

rule_metrics_schema() ->
    ref(emqx_rule_api_schema, "rule_metrics").

schema("/rules") ->
    #{
        'operationId' => '/rules',
        filter => fun ?MODULE:rules_filter/2,
        get => #{
            tags => [<<"rules">>],
            description => ?DESC("api1"),
            parameters => [
                ns_qs_param(),
                only_global_qs_param(),
                {enable,
                    mk(boolean(), #{desc => ?DESC("api1_enable"), in => query, required => false})},
                {from, mk(binary(), #{desc => ?DESC("api1_from"), in => query, required => false})},
                {like_id,
                    mk(binary(), #{desc => ?DESC("api1_like_id"), in => query, required => false})},
                {like_from,
                    mk(binary(), #{desc => ?DESC("api1_like_from"), in => query, required => false})},
                {like_description,
                    mk(binary(), #{
                        desc => ?DESC("api1_like_description"), in => query, required => false
                    })},
                {match_from,
                    mk(binary(), #{desc => ?DESC("api1_match_from"), in => query, required => false})},
                {action,
                    mk(hoconsc:array(binary()), #{
                        in => query, desc => ?DESC("api1_qs_action"), required => false
                    })},
                {source,
                    mk(hoconsc:array(binary()), #{
                        in => query, desc => ?DESC("api1_qs_source"), required => false
                    })},
                ref(emqx_dashboard_swagger, page),
                ref(emqx_dashboard_swagger, limit)
            ],
            responses => #{
                200 =>
                    [
                        {data, mk(array(rule_info_schema()), #{desc => ?DESC("api1_resp")})},
                        {meta, mk(ref(emqx_dashboard_swagger, meta), #{})}
                    ],
                400 => error_schema('BAD_REQUEST', ?DESC("invalid_parameters"))
            }
        },
        post => #{
            tags => [<<"rules">>],
            description => ?DESC("api2"),
            parameters => [ns_qs_param()],
            'requestBody' => rule_creation_schema(),
            responses => #{
                400 => error_schema('BAD_REQUEST', ?DESC("invalid_parameters")),
                201 => rule_info_schema()
            }
        }
    };
schema("/rule_events") ->
    #{
        'operationId' => '/rule_events',
        get => #{
            tags => [<<"rules">>],
            description => ?DESC("api3"),
            responses => #{
                200 => mk(ref(emqx_rule_api_schema, "rule_events"), #{})
            }
        }
    };
schema("/rules/:id") ->
    #{
        'operationId' => '/rules/:id',
        filter => fun ?MODULE:filter/2,
        get => #{
            tags => [<<"rules">>],
            description => ?DESC("api4"),
            parameters => [param_path_id(), ns_qs_param()],
            responses => #{
                404 => error_schema('NOT_FOUND', ?DESC("rule_not_found")),
                200 => rule_info_schema()
            }
        },
        put => #{
            tags => [<<"rules">>],
            description => ?DESC("api5"),
            parameters => [param_path_id(), ns_qs_param()],
            'requestBody' => rule_creation_schema(),
            responses => #{
                400 => error_schema('BAD_REQUEST', ?DESC("invalid_parameters")),
                404 => error_schema('NOT_FOUND', ?DESC("rule_not_found")),
                200 => rule_info_schema()
            }
        },
        delete => #{
            tags => [<<"rules">>],
            description => ?DESC("api6"),
            parameters => [param_path_id(), ns_qs_param()],
            responses => #{
                404 => error_schema('NOT_FOUND', ?DESC("rule_not_found")),
                204 => ?DESC("delete_rule_successfully")
            }
        }
    };
schema("/rules/:id/test") ->
    #{
        'operationId' => '/rules/:id/test',
        filter => fun ?MODULE:filter/2,
        post => #{
            tags => [<<"rules">>],
            description => ?DESC("api11"),
            parameters => [param_path_id(), ns_qs_param()],
            'requestBody' => rule_apply_test_schema(),
            responses => #{
                400 => error_schema('BAD_REQUEST', ?DESC("invalid_parameters")),
                412 => error_schema('NOT_MATCH', ?DESC("sql_not_match")),
                404 => error_schema('RULE_NOT_FOUND', ?DESC("rule_could_not_be_found")),
                200 => ?DESC("rule_applied")
            }
        }
    };
schema("/rules/:id/metrics") ->
    #{
        'operationId' => '/rules/:id/metrics',
        filter => fun ?MODULE:filter/2,
        get => #{
            tags => [<<"rules">>],
            description => ?DESC("api4_1"),
            parameters => [param_path_id(), ns_qs_param()],
            responses => #{
                404 => error_schema('NOT_FOUND', ?DESC("rule_not_found")),
                200 => rule_metrics_schema()
            }
        }
    };
schema("/rules/:id/metrics/reset") ->
    #{
        'operationId' => '/rules/:id/metrics/reset',
        filter => fun ?MODULE:filter/2,
        put => #{
            tags => [<<"rules">>],
            description => ?DESC("api7"),
            parameters => [param_path_id(), ns_qs_param()],
            responses => #{
                404 => error_schema('NOT_FOUND', ?DESC("rule_not_found")),
                204 => ?DESC("reset_success")
            }
        }
    };
schema("/rule_test") ->
    #{
        'operationId' => '/rule_test',
        filter => fun ?MODULE:filter/2,
        post => #{
            tags => [<<"rules">>],
            description => ?DESC("api8"),
            parameters => [ns_qs_param()],
            'requestBody' => rule_test_schema(),
            responses => #{
                400 => error_schema('BAD_REQUEST', ?DESC("invalid_parameters")),
                412 => error_schema('NOT_MATCH', ?DESC("sql_not_match")),
                200 => ?DESC("rule_test_pass")
            }
        }
    };
schema("/rule_engine") ->
    #{
        'operationId' => '/rule_engine',
        filter => fun ?MODULE:filter/2,
        get => #{
            tags => [<<"rules">>],
            description => ?DESC("api9"),
            parameters => [ns_qs_param()],
            responses => #{
                200 => rule_engine_schema()
            }
        },
        put => #{
            tags => [<<"rules">>],
            description => ?DESC("api10"),
            parameters => [ns_qs_param()],
            'requestBody' => rule_engine_schema(),
            responses => #{
                200 => rule_engine_schema(),
                400 => error_schema('BAD_REQUEST', ?DESC("invalid_request"))
            }
        }
    }.

param_path_id() ->
    {id, mk(binary(), #{in => path, example => <<"my_rule_id">>})}.

ns_qs_param() ->
    {ns, mk(binary(), #{in => query, required => false})}.

only_global_qs_param() ->
    {only_global, mk(boolean(), #{in => query, required => false, default => false})}.

%%------------------------------------------------------------------------------
%% Rules API
%%------------------------------------------------------------------------------

'/rule_events'(get, _Params) ->
    {200, emqx_rule_events:event_info()}.

'/rules'(get, #{query_string := QueryString} = Req) ->
    Namespace0 = get_namespace(Req),
    Namespace =
        case maps:get(<<"only_global">>, QueryString, false) of
            false when Namespace0 == ?global_ns -> all;
            _ -> Namespace0
        end,
    case
        emqx_mgmt_api:node_query(
            node(),
            ?RULE_TAB,
            QueryString,
            ?RULE_QS_SCHEMA,
            mk_qs2ms_fn(Namespace),
            mk_format_fn(Namespace)
        )
    of
        {error, page_limit_invalid} ->
            {400, #{code => 'BAD_REQUEST', message => <<"page_limit_invalid">>}};
        {error, Node, Error} ->
            Message = list_to_binary(io_lib:format("bad rpc call ~p, Reason ~p", [Node, Error])),
            {500, #{code => <<"NODE_DOWN">>, message => Message}};
        Result ->
            {200, Result}
    end;
'/rules'(post, #{body := Params0} = Req) ->
    Namespace = get_namespace(Req),
    case maps:get(<<"id">>, Params0, list_to_binary(emqx_utils:gen_id(8))) of
        <<>> ->
            {400, #{code => 'BAD_REQUEST', message => <<"empty rule id is not allowed">>}};
        Id when is_binary(Id) ->
            Params = filter_out_request_body(add_metadata(Params0)),
            case emqx_rule_engine:get_rule(Namespace, Id) of
                {ok, _Rule} ->
                    ?BAD_REQUEST(<<"rule id already exists">>);
                not_found ->
                    UpdateRes = emqx_rule_engine_config:create_or_update_rule(
                        Namespace,
                        Id,
                        Params
                    ),
                    case UpdateRes of
                        {ok, #{post_config_update := #{emqx_rule_engine_config := Rule}}} ->
                            FormatFn = mk_format_fn(Namespace),
                            ?CREATED(FormatFn(Rule));
                        {error, Reason} ->
                            ?SLOG(
                                info,
                                #{
                                    msg => "create_rule_failed",
                                    namespace => Namespace,
                                    rule_id => Id,
                                    reason => Reason
                                },
                                #{tag => ?TAG}
                            ),
                            ?BAD_REQUEST(?ERR_BADARGS(Reason))
                    end
            end;
        _BadId ->
            ?BAD_REQUEST(<<"rule id must be a string">>)
    end.

'/rule_test'(post, #{body := Params} = Req) ->
    Namespace = emqx_dashboard:get_namespace(Req),
    ?CHECK_PARAMS(
        Params,
        rule_test,
        case emqx_rule_sqltester:test(Namespace, CheckedParams) of
            {ok, Result} ->
                {200, Result};
            {error, {parse_error, Reason}} ->
                {400, #{code => 'BAD_REQUEST', message => err_msg(Reason)}};
            {error, nomatch} ->
                {412, #{code => 'NOT_MATCH', message => <<"SQL Not Match">>}};
            {error, Reason} ->
                {400, #{code => 'BAD_REQUEST', message => err_msg(Reason)}}
        end
    ).

'/rules/:id/test'(post, #{body := Params, bindings := #{id := RuleId}} = Req) ->
    Namespace = get_namespace(Req),
    ?CHECK_PARAMS(
        Params,
        rule_apply_test,
        case emqx_rule_sqltester:apply_rule(Namespace, RuleId, CheckedParams) of
            {ok, Result} ->
                {200, emqx_utils_json:best_effort_json_obj(Result)};
            {error, {parse_error, Reason}} ->
                {400, #{code => 'BAD_REQUEST', message => err_msg(Reason)}};
            {error, nomatch} ->
                {412, #{code => 'NOT_MATCH', message => <<"SQL Not Match">>}};
            {error, rule_not_found} ->
                {404, #{code => 'RULE_NOT_FOUND', message => <<"The rule could not be found">>}};
            {error, Reason} ->
                {400, #{code => 'BAD_REQUEST', message => err_msg(Reason)}}
        end
    ).

'/rules/:id'(get, #{bindings := #{id := Id}} = Req) ->
    Namespace = get_namespace(Req),
    case emqx_rule_engine:get_rule(Namespace, Id) of
        {ok, Rule} ->
            FormatFn = mk_format_fn(Namespace),
            {200, FormatFn(Rule)};
        not_found ->
            {404, #{code => 'NOT_FOUND', message => <<"Rule Id Not Found">>}}
    end;
'/rules/:id'(put, #{bindings := #{id := Id}, body := Params0} = Req) ->
    Namespace = get_namespace(Req),
    Params1 = filter_out_request_body(Params0),
    Params2 = ensure_last_modified_at(Params1),
    case emqx_rule_engine_config:get_raw_rule(Namespace, Id) of
        {ok, RawRule0} ->
            Params = maps:merge(RawRule0, Params2),
            UpdateRes = emqx_rule_engine_config:create_or_update_rule(
                Namespace,
                Id,
                Params
            ),
            case UpdateRes of
                {ok, #{post_config_update := #{emqx_rule_engine_config := Rule}}} ->
                    FormatFn = mk_format_fn(Namespace),
                    {200, FormatFn(Rule)};
                {error, Reason} ->
                    ?SLOG(
                        info,
                        #{
                            msg => "update_rule_failed",
                            namespace => Namespace,
                            rule_id => Id,
                            reason => Reason
                        },
                        #{tag => ?TAG}
                    ),
                    {400, #{code => 'BAD_REQUEST', message => ?ERR_BADARGS(Reason)}}
            end;
        {error, not_found} ->
            {404, #{code => 'NOT_FOUND', message => <<"Rule Id Not Found">>}}
    end;
'/rules/:id'(delete, #{bindings := #{id := Id}} = Req) ->
    Namespace = get_namespace(Req),
    case emqx_rule_engine:get_rule(Namespace, Id) of
        {ok, _Rule} ->
            UpdateRes = emqx_rule_engine_config:delete_rule(
                Namespace,
                Id
            ),
            case UpdateRes of
                {ok, _} ->
                    {204};
                {error, Reason} ->
                    ?SLOG(
                        error,
                        #{
                            msg => "delete_rule_failed",
                            namespace => Namespace,
                            rule_id => Id,
                            reason => Reason
                        },
                        #{tag => ?TAG}
                    ),
                    {500, #{code => 'INTERNAL_ERROR', message => ?ERR_BADARGS(Reason)}}
            end;
        not_found ->
            {404, #{code => 'NOT_FOUND', message => <<"Rule Id Not Found">>}}
    end.

'/rules/:id/metrics'(get, #{bindings := #{id := Id}} = Req) ->
    Namespace = get_namespace(Req),
    case emqx_rule_engine:get_rule(Namespace, Id) of
        {ok, Rule} ->
            RuleResId = emqx_rule_engine:rule_resource_id(Rule),
            NodeMetrics = get_rule_metrics(RuleResId),
            MetricsResp =
                #{
                    id => Id,
                    metrics => aggregate_metrics(NodeMetrics),
                    node_metrics => NodeMetrics
                },
            {200, MetricsResp};
        not_found ->
            {404, #{code => 'NOT_FOUND', message => <<"Rule Id Not Found">>}}
    end.

'/rules/:id/metrics/reset'(put, #{bindings := #{id := Id}} = Req) ->
    Namespace = get_namespace(Req),
    case emqx_rule_engine:get_rule(Namespace, Id) of
        {ok, Rule} ->
            RuleResId = emqx_rule_engine:rule_resource_id(Rule),
            ok = emqx_rule_engine_proto_v1:reset_metrics(RuleResId),
            {204};
        not_found ->
            {404, #{code => 'NOT_FOUND', message => <<"Rule Id Not Found">>}}
    end.

'/rule_engine'(get, Req) ->
    Namespace = get_namespace(Req),
    {200, format_rule_engine_resp(get_config(Namespace, [rule_engine], #{}))};
'/rule_engine'(put, #{body := Params} = Req) ->
    Namespace = get_namespace(Req),
    case rule_engine_update(Namespace, Params) of
        {ok, Config} ->
            {200, format_rule_engine_resp(Config)};
        {error, Reason} ->
            {400, #{code => 'BAD_REQUEST', message => ?ERR_BADARGS(Reason)}}
    end.

%%------------------------------------------------------------------------------
%% Internal functions
%%------------------------------------------------------------------------------

err_msg({RuleError, {_E, Reason, _S}}) ->
    emqx_utils:readable_error_msg(encode_nested_error(RuleError, Reason));
err_msg({Reason, _Details}) ->
    emqx_utils:readable_error_msg(Reason);
err_msg(Msg) ->
    emqx_utils:readable_error_msg(Msg).

encode_nested_error(RuleError, Reason) when is_tuple(Reason) ->
    encode_nested_error(RuleError, element(1, Reason));
encode_nested_error(RuleError, Reason) ->
    case emqx_utils_json:safe_encode(#{RuleError => Reason}) of
        {ok, Json} ->
            Json;
        _ ->
            {RuleError, Reason}
    end.

mk_format_fn(Namespace) ->
    SummaryIndex =
        maybe
            {ok, Summary} ?= emqx_bridge_v2_api:do_handle_summary(Namespace, actions),
            lists:foldl(
                fun(#{name := N, type := T, status := S}, Acc) ->
                    Acc#{{T, N} => S}
                end,
                #{},
                Summary
            )
        else
            {error, Reason} ->
                ?SLOG(warning, #{
                    msg => "failed_to_fetch_action_summary_for_rules", reason => Reason
                }),
                #{}
        end,
    fun(Row) ->
        ?MODULE:format_rule_info_resp(Row, #{action_summary_index => SummaryIndex})
    end.

format_rule_info_resp({?KEY(Namespace, Id), Rule}, Context) ->
    format_rule_info_resp(Rule#{namespace => Namespace, id => Id}, Context);
format_rule_info_resp(
    #{
        namespace := Namespace,
        id := Id,
        name := Name,
        created_at := CreatedAt,
        updated_at := LastModifiedAt,
        from := Topics,
        actions := Actions,
        sql := SQL,
        enable := Enable,
        description := Descr
    } = Rule,
    Context
) ->
    #{
        namespace => namespace_out(Namespace),
        id => Id,
        name => Name,
        from => Topics,
        actions => format_action(Actions),
        action_details => format_action_details(Actions, Context),
        sql => SQL,
        enable => Enable,
        consume_message => maps:get(consume_message, Rule, false),
        created_at => format_datetime(CreatedAt, millisecond),
        last_modified_at => format_datetime(LastModifiedAt, millisecond),
        description => Descr
    }.

format_rule_engine_resp(Config) ->
    maps:remove(rules, Config).

format_datetime(Timestamp, Unit) ->
    emqx_utils_calendar:epoch_to_rfc3339(Timestamp, Unit).

format_action(Actions) ->
    [do_format_action(Act) || Act <- Actions].

do_format_action({bridge, BridgeType, BridgeName, _ResId}) ->
    emqx_bridge_resource:bridge_id(BridgeType, BridgeName);
do_format_action({bridge_v2, BridgeType, BridgeName}) ->
    emqx_bridge_resource:bridge_id(BridgeType, BridgeName);
do_format_action(#{mod := Mod, func := Func, args := Args}) ->
    #{
        function => printable_function_name(Mod, Func),
        args => maps:remove(preprocessed_tmpl, Args)
    };
do_format_action(#{mod := Mod, func := Func}) ->
    #{
        function => printable_function_name(Mod, Func)
    }.

format_action_details(RuleActions, Context) ->
    #{action_summary_index := SummaryIndex} = Context,
    Actions0 =
        lists:filtermap(
            fun
                ({bridge, Type, Name}) ->
                    {true, {bin(Type), bin(Name)}};
                ({bridge_v2, Type, Name}) ->
                    {true, {bin(Type), bin(Name)}};
                (_) ->
                    false
            end,
            RuleActions
        ),
    Actions = lists:sort(Actions0),
    lists:foldl(
        fun({T, N}, Acc) ->
            case SummaryIndex of
                #{{T, N} := S} ->
                    [#{type => T, name => N, status => S} | Acc];
                _ ->
                    [#{type => T, name => N, status => not_found} | Acc]
            end
        end,
        [],
        Actions
    ).

printable_function_name(emqx_rule_actions, Func) ->
    Func;
printable_function_name(Mod, Func) ->
    list_to_binary(lists:concat([Mod, ":", Func])).

get_rule_metrics(Id) ->
    Nodes = emqx:running_nodes(),
    Results = emqx_metrics_proto_v2:get_metrics(Nodes, rule_metrics, Id, ?RPC_GET_METRICS_TIMEOUT),
    NodeResults = lists:zip(Nodes, Results),
    NodeMetrics = [format_metrics(Node, Metrics) || {Node, {ok, Metrics}} <- NodeResults],
    NodeErrors = [Result || Result = {_Node, {NOk, _}} <- NodeResults, NOk =/= ok],
    NodeErrors == [] orelse
        ?SLOG(
            warning,
            #{
                msg => "rpc_get_rule_metrics_errors",
                rule_id => Id,
                errors => NodeErrors
            },
            #{tag => ?TAG}
        ),
    NodeMetrics.

format_metrics(Node, #{
    counters :=
        #{
            'matched' := Matched,
            'passed' := Passed,
            'failed' := Failed,
            'failed.exception' := FailedEx,
            'failed.no_result' := FailedNoRes,
            'actions.total' := OTotal,
            'actions.failed' := OFailed,
            'actions.failed.out_of_service' := OFailedOOS,
            'actions.failed.unknown' := OFailedUnknown,
            'actions.success' := OSucc,
            'actions.discarded' := ODiscard
        },
    rate :=
        #{
            'matched' :=
                #{current := Current, max := Max, last5m := Last5M}
        }
}) ->
    #{
        metrics => ?METRICS_VAL(
            Matched,
            Passed,
            Failed,
            FailedEx,
            FailedNoRes,
            OTotal,
            OFailed,
            OFailedOOS,
            OFailedUnknown,
            OSucc,
            ODiscard,
            Current,
            Max,
            Last5M
        ),
        node => Node
    };
format_metrics(Node, _Metrics) ->
    %% Empty metrics: can happen when a node joins another and a bridge is not yet
    %% replicated to it, so the counters map is empty.
    #{
        metrics => ?METRICS_VAL_ZERO,
        node => Node
    }.

aggregate_metrics(AllMetrics) ->
    InitMetrics = ?METRICS_VAL_ZERO,
    lists:foldl(fun do_aggregate_metrics/2, InitMetrics, AllMetrics).

do_aggregate_metrics(#{metrics := Mt1}, Mt0) when map_size(Mt1) =:= map_size(Mt0) ->
    ?METRICS_PAT(A1, B1, C1, D1, E1, F1, G1, H1, I1, J1, K1, L1, M1, N1) = Mt1,
    ?METRICS_PAT(A0, B0, C0, D0, E0, F0, G0, H0, I0, J0, K0, L0, M0, N0) = Mt0,
    ?METRICS_VAL(
        A0 + A1,
        B0 + B1,
        C0 + C1,
        D0 + D1,
        E0 + E1,
        F0 + F1,
        G0 + G1,
        H0 + H1,
        I0 + I1,
        J0 + J1,
        K0 + K1,
        L0 + L1,
        M0 + M1,
        N0 + N1
    );
do_aggregate_metrics(#{metrics := M1}, M0) ->
    %% this happens during rolling upgrade
    %% fallback to per-map-key iteration
    maps:fold(
        fun(Name, V1, Acc) ->
            case maps:get(Name, Acc, false) of
                false ->
                    %% this is an unknown metric name for this node
                    %% discard
                    Acc;
                V0 ->
                    Acc#{Name => V0 + V1}
            end
        end,
        M0,
        M1
    ).

add_metadata(Params) ->
    NowMS = emqx_rule_engine:now_ms(),
    Params#{
        <<"metadata">> => #{
            <<"created_at">> => NowMS,
            <<"last_modified_at">> => NowMS
        }
    }.

filter_out_request_body(Conf) ->
    ExtraConfs = [
        <<"id">>,
        <<"status">>,
        <<"node_status">>,
        <<"node_metrics">>,
        <<"metrics">>,
        <<"node">>
    ],
    maps:without(ExtraConfs, Conf).

-spec mk_qs2ms_fn(maybe_namespace()) ->
    fun((atom(), {list(), list()}) -> emqx_mgmt_api:match_spec_and_filter()).
mk_qs2ms_fn(Namespace) ->
    fun(_Tab, {Qs0, Fuzzy0}) ->
        {Qs1, Fuzzy} = adapt_custom_filters(Qs0, Fuzzy0),
        case lists:keytake(from, 1, Qs1) of
            false ->
                #{
                    match_spec => generate_match_spec(Namespace, Qs1),
                    fuzzy_fun => fuzzy_match_fun(Fuzzy)
                };
            {value, {from, '=:=', From}, Qs2} ->
                #{
                    match_spec => generate_match_spec(Namespace, Qs2),
                    fuzzy_fun => fuzzy_match_fun([{from, '=:=', From} | Fuzzy])
                }
        end
    end.

%% Some filters are run as fuzzy filters because they cannot be expressed as simple ETS
%% match specs.
-spec adapt_custom_filters(Qs, Fuzzy) -> {Qs, Fuzzy}.
adapt_custom_filters(Qs, Fuzzy) ->
    lists:foldl(
        fun
            ({action, '=:=', X}, {QsAcc, FuzzyAcc}) ->
                ActionIds = wrap(X),
                Parsed = lists:map(fun emqx_rule_actions:parse_action/1, ActionIds),
                {QsAcc, [{action, in, Parsed} | FuzzyAcc]};
            ({source, '=:=', X}, {QsAcc, FuzzyAcc}) ->
                SourceIds = wrap(X),
                Parsed = lists:flatmap(
                    fun(SourceId) ->
                        [
                            emqx_bridge_resource:bridge_hookpoint(SourceId),
                            emqx_bridge_v2:source_hookpoint(SourceId)
                        ]
                    end,
                    SourceIds
                ),
                {QsAcc, [{source, in, Parsed} | FuzzyAcc]};
            (Clause, {QsAcc, FuzzyAcc}) ->
                {[Clause | QsAcc], FuzzyAcc}
        end,
        {[], Fuzzy},
        Qs
    ).

wrap(Xs) when is_list(Xs) -> Xs;
wrap(X) -> [X].

generate_match_spec(Namespace, Qs) ->
    {MatchHead, Conds} = match_enable(Qs, '$2'),
    NsSpec =
        case Namespace of
            all -> '_';
            _ -> Namespace
        end,
    [{{?KEY(NsSpec, '_'), MatchHead}, Conds, ['$_']}].

%% Only the enable filter is handled by ETS. The other filters run in run_fuzzy_match/2.
match_enable([], _MatchVar) ->
    {#{}, []};
match_enable(Filters, MatchVar) ->
    Conditions = lists:map(fun({enable, Op, Value}) -> {Op, MatchVar, Value} end, Filters),
    {#{enable => MatchVar}, Conditions}.

fuzzy_match_fun([]) ->
    undefined;
fuzzy_match_fun(Fuzzy) ->
    {fun ?MODULE:run_fuzzy_match/2, [Fuzzy]}.

run_fuzzy_match(_, []) ->
    true;
run_fuzzy_match(E = {?KEY(_, Id), _}, [{id, like, Pattern} | Fuzzy]) ->
    binary:match(Id, Pattern) /= nomatch andalso run_fuzzy_match(E, Fuzzy);
run_fuzzy_match(E = {_, #{description := Desc}}, [{description, like, Pattern} | Fuzzy]) ->
    binary:match(Desc, Pattern) /= nomatch andalso run_fuzzy_match(E, Fuzzy);
run_fuzzy_match(E = {_, #{from := Topics}}, [{from, '=:=', Pattern} | Fuzzy]) ->
    lists:member(Pattern, Topics) andalso run_fuzzy_match(E, Fuzzy);
run_fuzzy_match(E = {_, #{from := Topics}}, [{from, match, Pattern} | Fuzzy]) ->
    lists:any(fun(For) -> emqx_topic:match(For, Pattern) end, Topics) andalso
        run_fuzzy_match(E, Fuzzy);
run_fuzzy_match(E = {_, #{from := Topics}}, [{from, like, Pattern} | Fuzzy]) ->
    lists:any(fun(For) -> binary:match(For, Pattern) /= nomatch end, Topics) andalso
        run_fuzzy_match(E, Fuzzy);
run_fuzzy_match(E = {_, #{actions := Actions}}, [{action, in, ActionIds} | Fuzzy]) ->
    lists:any(fun(AId) -> lists:member(AId, Actions) end, ActionIds) andalso
        run_fuzzy_match(E, Fuzzy);
run_fuzzy_match(E = {_, #{from := Froms}}, [{source, in, SourceIds} | Fuzzy]) ->
    lists:any(fun(SId) -> lists:member(SId, Froms) end, SourceIds) andalso
        run_fuzzy_match(E, Fuzzy);
run_fuzzy_match(E, [_ | Fuzzy]) ->
    run_fuzzy_match(E, Fuzzy).

rule_engine_update(Namespace, Params) when is_binary(Namespace), map_size(Params) =:= 0 ->
    {ok, #{}};
rule_engine_update(Namespace, Params0) ->
    maybe
        {ok, _} ?= emqx_rule_api_schema:check_params(Params0, rule_engine),
        ok ?= emqx_config:check_config_scope(Namespace, #{?ROOT_KEY_BIN => Params0}),
        ok ?= emqx_rule_engine_config:check_api_policy(Params0),
        Params = emqx_rule_engine_config:with_current_policy(Namespace, Params0),
        Rules = emqx_rule_engine_config:list_raw_rules(Namespace),
        {ok, #{config := Config}} ?=
            emqx_conf:update(
                [?ROOT_KEY],
                Params#{<<"rules">> => Rules},
                with_namespace(#{override_to => cluster}, Namespace)
            ),
        {ok, Config}
    end.

ensure_last_modified_at(RawConfig) ->
    emqx_utils_maps:deep_merge(
        RawConfig,
        #{<<"metadata">> => #{<<"last_modified_at">> => emqx_rule_engine:now_ms()}}
    ).

bin(X) -> emqx_utils_conv:bin(X).

with_namespace(UpdateOpts, ?global_ns) ->
    UpdateOpts;
with_namespace(UpdateOpts, Namespace) when is_binary(Namespace) ->
    UpdateOpts#{namespace => Namespace}.

get_config(Namespace, KeyPath, Default) when is_binary(Namespace) ->
    emqx:get_namespaced_config(Namespace, KeyPath, Default);
get_config(?global_ns, KeyPath, Default) ->
    emqx:get_config(KeyPath, Default).

namespace_out(?global_ns) ->
    null;
namespace_out(Namespace) when is_binary(Namespace) ->
    Namespace.

get_namespace(#{resolved_ns := Namespace}) ->
    Namespace.

parse_namespace(#{query_string := QueryString} = Req) ->
    ActorNamespace = emqx_dashboard:get_namespace(Req),
    case maps:get(<<"ns">>, QueryString, ActorNamespace) of
        QSNamespace when QSNamespace /= ActorNamespace andalso ActorNamespace /= ?global_ns ->
            {error, not_authorized};
        QSNamespace ->
            {ok, QSNamespace}
    end.

resolve_namespace(Req, _Meta) ->
    case parse_namespace(Req) of
        {ok, Namespace} ->
            ok = log_ns(Namespace),
            {ok, Req#{resolved_ns => Namespace}};
        {error, not_authorized} ->
            ?FORBIDDEN(<<"User not authorized to operate on requested namespace">>)
    end.

log_ns(?global_ns) ->
    _ = minirest_handler:update_log_meta(#{namespace => <<"global">>}),
    ok;
log_ns(NS) when is_binary(NS) ->
    _ = minirest_handler:update_log_meta(#{namespace => NS}),
    ok.

validate_managed_namespace(#{resolved_ns := ?global_ns} = Req, _Meta) ->
    {ok, Req};
validate_managed_namespace(#{resolved_ns := Namespace} = Req, _Meta) ->
    Res = emqx_hooks:run_fold('namespace.resource_pre_create', [#{namespace => Namespace}], #{
        exists => false
    }),
    case Res of
        #{exists := false} ->
            ?BAD_REQUEST(<<"Managed namespace not found">>);
        #{exists := true} ->
            {ok, Req}
    end.

filter(Req0, Meta) ->
    maybe
        {ok, Req1} ?= resolve_namespace(Req0, Meta),
        validate_managed_namespace(Req1, Meta)
    end.

%% This API checks only the content type, so the query string of `GET /rules' is checked
%% here against the route schema. The check converts the values and keeps the first value
%% of a repeated single-value parameter. The namespace is resolved after the check, so
%% the namespace that is authorized is also the namespace that is queried.
rules_filter(Req0, #{method := get} = Meta) ->
    maybe
        {ok, Req1} ?= emqx_dashboard_swagger:filter_check_request(Req0, Meta),
        filter(Req1, Meta)
    end;
rules_filter(Req, Meta) ->
    filter(Req, Meta).
