%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_conf_cli).

-behaviour(emqx_ctl).

-include("emqx_conf.hrl").
-include_lib("emqx_auth/include/emqx_authn_chains.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("emqx/include/emqx_schema.hrl").
-include_lib("emqx/include/emqx_config.hrl").

%% Deprecated RPC target (`emqx_conf_proto_v{3,4}`)
-deprecated({get_config, 0, "use get_config_namespaced/1 instead"}).
%% Deprecated RPC target (`emqx_conf_proto_v{3,4}`)
-deprecated({get_config, 1, "use get_config_namespaced/2 instead"}).

-export([
    load/0,
    admins/1,
    admins_audit_args/1,
    conf/1,
    conf_audit_args/1,
    audit/3,
    unload/0,
    mark_fix_log/2
]).

%% Deprecated RPC targets (`emqx_conf_proto_v{3,4}`)
-export([get_config/0, get_config/1]).

-export([keys/0, get_config_namespaced/1, get_config_namespaced/2, load_config/3]).

-include_lib("hocon/include/hoconsc.hrl").

-define(BPAPI_NAME, emqx_conf).

%% kept cluster_call for compatibility
-define(CLUSTER_CALL, cluster_call).
-define(CONF, conf).
-define(AUDIT_MOD, audit).
-define(UPDATE_READONLY_KEYS_PROHIBITED, <<"Cannot update read-only key '~s'.">>).
-define(SCHEMA_VALIDATION_CONF_ROOT_BIN, <<"schema_validation">>).
-define(MESSAGE_TRANSFORMATION_CONF_ROOT_BIN, <<"message_transformation">>).
-define(CONNECTORS_CONF_ROOT_BIN, <<"connectors">>).
-define(LOCAL_OPTIONS, #{rawconf_with_defaults => true, persistent => false}).

-define(key, key).
-define(mode, mode).
-define(namespace, namespace).
-define(path, path).
-define(raw_config, raw_config).
-define(redact, redact).
-define(single_arg, single_arg).
-define(vararg, vararg).

%% All 'cluster.*' keys, except for 'cluster.link', should also be treated as read-only.
-define(READONLY_ROOT_KEYS, [rpc, node]).
%% Generated UI/API metadata should not make status report a runtime config mismatch.
-define(CLUSTER_SYNC_METADATA_ROOTS, [
    actions,
    sources,
    bridges,
    <<"actions">>,
    <<"sources">>,
    <<"bridges">>
]).
-define(CLUSTER_SYNC_TIMESTAMP_KEYS, [
    created_at,
    last_modified_at,
    <<"created_at">>,
    <<"last_modified_at">>
]).

-define(OPTIONS, #{rawconf_with_defaults => true, override_to => cluster}).

load() ->
    emqx_ctl:register_command(?CLUSTER_CALL, {?MODULE, admins}, [hidden]),
    emqx_ctl:register_command(?CONF, {?MODULE, conf}, []),
    emqx_ctl:register_command(?AUDIT_MOD, {?MODULE, audit}, [hidden]),
    ok.

unload() ->
    emqx_ctl:unregister_command(?CLUSTER_CALL),
    emqx_ctl:unregister_command(?CONF),
    emqx_ctl:unregister_command(?AUDIT_MOD).

conf(["show_keys" | _]) ->
    print_keys(keys());
conf(["show" | Args]) ->
    case show_args(Args) of
        {ok, #{?key := Key, ?namespace := Namespace, ?redact := Redact}} ->
            print_show_output(read_config_for_output(Namespace, Key, Redact), Redact);
        {error, Reason} = Error ->
            print_error(Reason),
            conf_usage(),
            Error
    end;
conf(["load" | Args]) ->
    case load_args(Args) of
        {ok, #{?raw_config := RawConfig, ?namespace := Namespace, ?mode := Mode}} ->
            load_config_from_raw(Namespace, RawConfig, #{mode => Mode});
        {error, Reason} = Error ->
            print_error(Reason),
            conf_usage(),
            Error
    end;
conf(["remove" | Args]) ->
    case remove_args(Args) of
        {ok, #{?path := Path, ?namespace := Namespace}} ->
            remove_config(Namespace, Path);
        {error, Reason} = Error ->
            print_error(Reason),
            conf_usage(),
            Error
    end;
conf(["cluster_sync" | Args]) ->
    admins(Args);
conf(["reload", "--merge"]) ->
    reload_etc_conf_on_local_node(#{mode => merge});
conf(["reload", "--replace"]) ->
    reload_etc_conf_on_local_node(#{mode => replace});
conf(["reload"]) ->
    conf(["reload", "--merge"]);
conf(_) ->
    conf_usage().

conf_audit_args(Args) ->
    Args.

conf_usage() ->
    emqx_ctl:usage(usage_conf() ++ usage_sync()).

admins(["status"]) ->
    status();
admins(["skip" | Args]) ->
    case Args of
        [] ->
            status(),
            Nodes = emqx:running_nodes(),
            lists:foreach(fun emqx_cluster_rpc:skip_failed_commit/1, Nodes),
            status();
        [Node0] ->
            status(),
            Node = list_to_existing_atom(Node0),
            emqx_cluster_rpc:skip_failed_commit(Node),
            status();
        _ ->
            Reason = vararg_len_error_msg({0, 1}, length(Args)),
            print_error(Reason),
            {error, Reason}
    end;
admins(["inspect", TxId0]) ->
    TxId = list_to_integer(TxId0),
    print(emqx_cluster_rpc:query(TxId));
admins(["fix"]) ->
    {atomic, Status} = emqx_cluster_rpc:status(),
    case mria_rlog:role() of
        core ->
            #{stopped_nodes := StoppedNodes} = emqx_mgmt_cli:cluster_info(),
            maybe_fix_lagging(Status, #{fix => true}),
            StoppedNodes =/= [] andalso
                emqx_ctl:warning("Found stopped nodes: ~p~n", [StoppedNodes]),
            ok;
        Role ->
            Leader = emqx_cluster_rpc:find_leader(),
            emqx_ctl:print("Run fix command on ~p(core) node, but current is ~p~n", [
                Leader, Role
            ])
    end;
admins(["fast_forward" | Args]) ->
    case Args of
        [] ->
            status(),
            Nodes = emqx:running_nodes(),
            TxId = emqx_cluster_rpc:latest_tnx_id(),
            lists:foreach(fun(N) -> emqx_cluster_rpc:fast_forward_to_commit(N, TxId) end, Nodes),
            status();
        [ToTxId] ->
            status(),
            Nodes = emqx:running_nodes(),
            TxId = list_to_integer(ToTxId),
            lists:foreach(fun(N) -> emqx_cluster_rpc:fast_forward_to_commit(N, TxId) end, Nodes),
            status();
        [Node0, ToTxId] ->
            status(),
            TxId = list_to_integer(ToTxId),
            Node = list_to_existing_atom(Node0),
            emqx_cluster_rpc:fast_forward_to_commit(Node, TxId),
            status();
        _ ->
            Reason = vararg_len_error_msg({0, 2}, length(Args)),
            print_error(Reason),
            {error, Reason}
    end;
admins(_) ->
    emqx_ctl:usage(usage_sync()).

admins_audit_args(Args) ->
    Args.

fix_lagging_with_raw(ToTxId, Node, Keys) ->
    Confs = lists:foldl(
        fun(Key, Acc) ->
            KeyRaw = atom_to_binary(Key),
            Acc#{KeyRaw => emqx_conf_proto_v5:get_raw_config(Node, ?global_ns, [Key])}
        end,
        #{},
        Keys
    ),
    case mark_fix_begin(Node, ToTxId) of
        ok ->
            maybe
                ok ?= load_config_from_raw(?global_ns, Confs, #{mode => replace}),
                ok ?= reload_all_namespaced_configs(),
                waiting_for_fix_finish()
            end;
        {error, Reason} ->
            emqx_ctl:warning("mark fix begin failed: ~s~n", [Reason])
    end.

mark_fix_begin(Node, TxId) ->
    {atomic, Status} = emqx_cluster_rpc:status(),
    MFA = {?MODULE, mark_fix_log, [Status]},
    emqx_cluster_rpc:update_mfa(Node, MFA, TxId).

mark_fix_log(Status, Opts) ->
    ?SLOG(warning, #{
        msg => cluster_config_sync_triggered,
        status => emqx_utils:redact(Status),
        opts => Opts
    }),
    ok.

%% While the raw configuration is guaranteed to be in sync by mnesia, the checked
%% configuration (in persistent term) and the pre/post configuration side-effects might
%% still be lagging and need to be evaluated if a node is lagging.
reload_all_namespaced_configs() ->
    Errors =
        maps:fold(
            fun(Namespace, RawConfig, Errors) ->
                case load_config_from_raw(Namespace, RawConfig, #{mode => replace}) of
                    ok ->
                        Errors;
                    Error ->
                        Errors#{Namespace => Error}
                end
            end,
            #{},
            emqx_config:get_all_raw_namespaced_configs()
        ),
    case map_size(Errors) == 0 of
        true ->
            ok;
        false ->
            {error, Errors}
    end.

audit(Level, From, Log) ->
    ?AUDIT(Level, Log#{from => From}).

print_error(Reason) ->
    case io_lib:printable_unicode_list(Reason) of
        true ->
            emqx_ctl:warning("~ts~n", [Reason]);
        false ->
            emqx_ctl:warning("~p~n", [Reason])
    end.

usage_conf() ->
    NamespaceOptLine = {"", "Set `--namespace <ns>` to narrow the scope to a specific namespace."},
    [
        {"conf reload [--namespace <ns>] --replace|--merge", "reload etc/emqx.conf on local node"},
        {"", "The new configuration values will be overlaid on the existing values by default."},
        {"", "use the --replace flag to replace existing values with the new ones instead."},
        NamespaceOptLine,
        {"----------------------------------", "------------"},
        {"conf show_keys", "print all the currently used configuration keys."},
        {"----------------------------------", "------------"},
        {"conf show [--namespace <ns>] [--no-secret-redaction] [<key>]",
            "Print in-use configs (including default values) under the given key."},
        {"", "Print ALL keys if key is not provided"},
        {"", "Sensitive values are redacted by default."},
        {"", "Use the --no-secret-redaction flag to print the stored values."},
        {"", "An export of a single writable root can be loaded back with `conf load`."},
        {"", "A raw full export can be used as `etc/emqx.conf` when restarting the node."},
        {"", "Exports exclude hidden roots and keep `file://` references without their contents;"},
        {"", "store exported configurations as secrets."},
        NamespaceOptLine,
        {"----------------------------------", "------------"},
        {"conf load [--namespace <ns>] --replace|--merge <path>",
            "Load a HOCON format config file."},
        {"", "The new configuration values will be overlaid on the existing values by default."},
        {"", "use the --replace flag to replace existing values with the new ones instead."},
        {"", "The current node will initiate a cluster wide config change"},
        {"", "transaction to sync the changes to other nodes in the cluster. "},
        {"", "NOTE: do not make runtime config changes during rolling upgrade."},
        NamespaceOptLine,
        {"----------------------------------", "------------"},
        {"conf remove [--namespace <ns>] <conf-path>",
            "Removes a config path (e.g. `a.b.c`) from the current config."},
        NamespaceOptLine,
        {"----------------------------------", "------------"}
    ].

usage_sync() ->
    [
        {"conf cluster_sync status", "Show cluster config sync status summary for all nodes."},
        {"conf cluster_sync inspect <ID>",
            "Inspect detailed information of the config change transaction at the given commit ID"},
        {"conf cluster_sync skip [node]",
            "Increment the (currently failing) commit on the given node.\n"
            "WARNING: This results in inconsistent configs among the clustered nodes."},
        {"conf cluster_sync fast_forward [node] <ID>",
            "Fast-forward config change to the given commit ID on the given node.\n"
            "WARNING: This results in inconsistent configs among the clustered nodes."},
        {"conf cluster_sync fix",
            "Sync the node with the most comprehensive configuration to other node.\n"
            "WARNING: typically the config leader(with the highest tnxid)."}
    ].

status() ->
    {atomic, Status} = emqx_cluster_rpc:status(),
    status(Status).

status(Status) ->
    emqx_ctl:print("-----------------------------------------------\n"),
    #{stopped_nodes := StoppedNodes} = emqx_mgmt_cli:cluster_info(),
    maybe_fix_lagging(Status, #{fix => false}),
    StoppedNodes =/= [] andalso emqx_ctl:warning("Found stopped nodes: ~p~n", [StoppedNodes]),
    emqx_ctl:print("-----------------------------------------------\n").

maybe_fix_lagging(Status, #{fix := Fix}) ->
    %% find inconsistent in conf, but fix in raw way.
    %% because the raw conf is hard to be compared. (e.g, 1000ms vs 1s)
    AllConfs = find_running_confs(),
    case find_lagging(Status, AllConfs) of
        {inconsistent_tnx_id_key, ToTxId, Target, InconsistentKeys} when Fix ->
            _ = fix_lagging_with_raw(ToTxId, Target, InconsistentKeys),
            ok;
        {inconsistent_tnx_id_key, _ToTxId, Target, InconsistentKeys} ->
            emqx_ctl:warning("Inconsistent keys: ~p~n", [InconsistentKeys]),
            print_inconsistent_conf(InconsistentKeys, Target, Status, AllConfs);
        {inconsistent_tnx_id, ToTxId, Target} when Fix ->
            print_tx_id_status(Status),
            maybe
                ok ?= mark_fix_begin(Target, ToTxId),
                ok ?= reload_all_namespaced_configs(),
                waiting_for_fix_finish(),
                emqx_ctl:print("Forward tnxid to ~w successfully~n", [ToTxId + 1])
            end;
        {inconsistent_tnx_id, _ToTxId, _Target} ->
            print_tx_id_status(Status),
            Leader = emqx_cluster_rpc:find_leader(),
            emqx_ctl:print(?SUGGESTION(Leader));
        {inconsistent_key, ToTxId, InconsistentKeys} ->
            [{Target, _} | _] = AllConfs,
            print_inconsistent_conf(InconsistentKeys, Target, Status, AllConfs),
            emqx_ctl:warning("All configuration synchronized(tnx_id=~w)~n", [
                ToTxId
            ]),
            emqx_ctl:warning(
                "but inconsistent keys were found: ~p, which come from environment variables or etc/emqx.conf.~n",
                [InconsistentKeys]
            ),
            emqx_ctl:warning(
                "Configuring different values (excluding node.name) through environment variables and etc/emqx.conf"
                " is allowed but not recommended.~n"
            ),
            Fix andalso emqx_ctl:warning("So this fix will not make any changes.~n"),
            ok;
        {consistent, Msg} ->
            emqx_ctl:print(Msg)
    end.

print_tx_id_status(List0) ->
    emqx_ctl:print("No inconsistent configuration found but has inconsistent tnxId ~n"),
    List1 = lists:map(fun(#{node := Node, tnx_id := TxId}) -> {Node, TxId} end, List0),
    emqx_ctl:print("~p~n", [List1]).

print_keys(Keys) ->
    SortKeys = lists:sort(Keys),
    emqx_ctl:print("~1p~n", [[binary_to_existing_atom(K) || K <- SortKeys]]).

print(Json) ->
    emqx_ctl:print("~ts~n", [emqx_utils_json:best_effort_json(Json)]).

print_hocon(Hocon) when is_map(Hocon) ->
    emqx_ctl:print("~ts~n", [hocon_pp:do(Hocon, #{})]);
print_hocon(undefined) ->
    emqx_ctl:print("No value~n", []);
print_hocon({error, Error}) ->
    emqx_ctl:warning("~ts~n", [Error]).

print_show_output(Result, Redact) ->
    print_show_notice(Result, Redact),
    print_hocon(Result).

%% The notice is a HOCON comment so that the whole output remains a valid HOCON document.
%% `conf load` does not de-obfuscate, so a redacted export cannot be loaded back.
print_show_notice(Conf, true) when is_map(Conf) ->
    emqx_ctl:print(
        "# Sensitive values are redacted; use --no-secret-redaction to export them unchanged.~n"
    );
print_show_notice(_Result, _Redact) ->
    ok.

%% Deprecated RPC target (`emqx_conf_proto_v{3,4}`)
get_config() ->
    get_config_namespaced(?global_ns).

%% Deprecated RPC target (`emqx_conf_proto_v{3,4}`)
get_config(Key) ->
    get_config_namespaced(?global_ns, Key).

get_config_namespaced(Namespace) ->
    read_config_for_output(Namespace, all, false).

get_config_namespaced(Namespace, Key) ->
    read_config_for_output(Namespace, Key, false).

%% `all' (atom) selects the whole config, a binary selects the single root key it names.
read_config_for_output(Namespace, all, Redact) ->
    AllConf = fill_defaults(Namespace, get_raw_config(Namespace, [], #{}), Redact),
    maybe_redact(Redact, drop_hidden_roots(AllConf));
read_config_for_output(Namespace, Key, Redact) ->
    case get_raw_config(Namespace, [Key], undefined) of
        undefined -> {error, "key_not_found"};
        Value -> maybe_redact(Redact, fill_defaults(Namespace, #{Key => Value}, Redact))
    end.

maybe_redact(false, Conf) ->
    Conf;
maybe_redact(true, Conf) ->
    emqx_utils:redact(Conf).

get_raw_config(Namespace, KeyPath, Default) when is_binary(Namespace) ->
    emqx:get_raw_namespaced_config(Namespace, KeyPath, Default);
get_raw_config(?global_ns, KeyPath, Default) ->
    emqx:get_raw_config(KeyPath, Default).

keys() ->
    emqx_config:get_root_names() -- hidden_roots().

drop_hidden_roots(Conf) ->
    maps:without(hidden_roots(), Conf).

hidden_roots() ->
    [
        <<"stats">>,
        <<"broker">>,
        <<"plugins">>,
        <<"zones">>
    ].

read_hocon_file(Path) ->
    case hocon:files([Path]) of
        {ok, RawConf} when RawConf =:= #{} ->
            case filelib:is_regular(Path) of
                true ->
                    emqx_ctl:warning("load ~ts is empty~n", [Path]),
                    {error, #{cause => empty_hocon_file, path => Path}};
                false ->
                    emqx_ctl:warning("~ts file is not found~n", [Path]),
                    {error, #{cause => not_a_file, path => Path}}
            end;
        {ok, RawConf} ->
            {ok, RawConf};
        {error, Reason} ->
            emqx_ctl:warning("load ~ts failed~n~p~n", [Path, Reason]),
            {error, bad_hocon_file}
    end.

load_config(Namespace, Bin, Opts) when is_binary(Bin) ->
    case hocon:binary(Bin) of
        {ok, RawConf} ->
            maybe
                ok ?= check_api_policy(Namespace, RawConf, Opts),
                load_config_from_raw(Namespace, RawConf, Opts)
            end;
        %% Type is scan_error, parse_error...
        %% Reason may be an atom, a binary or a string.
        {error, {Type, Meta = #{reason := Reason}}} ->
            {error, Meta#{
                reason => emqx_utils:readable_error_msg(Reason),
                type => Type
            }};
        {error, Reason} ->
            {error, Reason}
    end.

check_api_policy(?global_ns, #{<<"rule_engine">> := RuleEngine}, #{source := api}) ->
    emqx_rule_engine_config:check_api_policy(RuleEngine);
check_api_policy(_, _, _) ->
    ok.

load_config_from_raw(Namespace, RawConf0, Opts) ->
    case Namespace of
        ?global_ns ->
            print(Opts, "loading config for global namespace~n", []);
        _ ->
            print(Opts, "loading config for namespace \"~s\"~n", [Namespace])
    end,
    SchemaMod = emqx_conf:schema_module(),
    RawConf1 = emqx_config:upgrade_raw_conf(SchemaMod, RawConf0),
    case check_loaded_config(RawConf1, Namespace, Opts) of
        {ok, RawConf} ->
            case update_cluster_links(cluster, RawConf, Namespace, Opts) of
                ok ->
                    %% It has been ensured that the connector is always the first
                    %% configuration to be updated.
                    %%
                    %% However, when deleting the connector, we need to clean up the
                    %% dependent actions/sources first; otherwise, the deletion will fail.
                    %%
                    %% Note: we can't create action/sources before connector.
                    uninstall(<<"actions">>, RawConf, Namespace, Opts),
                    uninstall(<<"sources">>, RawConf, Namespace, Opts),
                    Error = update_config_cluster(Namespace, Opts, RawConf),
                    case iolist_to_binary(Error) of
                        <<"">> -> ok;
                        ErrorBin -> {error, ErrorBin}
                    end;
                {error, Reason} ->
                    {error, Reason}
            end;
        {error, ?UPDATE_READONLY_KEYS_PROHIBITED, ReadOnlyKeyStr} ->
            Reason = iolist_to_binary(
                io_lib:format(
                    ?UPDATE_READONLY_KEYS_PROHIBITED,
                    [ReadOnlyKeyStr]
                )
            ),
            warning(Opts, "load config failed~n~ts~n", [Reason]),
            warning(
                Opts,
                "Maybe try `emqx_ctl conf reload` to reload etc/emqx.conf on local node~n",
                []
            ),
            {error, Reason};
        {error, Errors} ->
            warning(Opts, "load schema check failed~n", []),
            lists:foreach(
                fun({Key, Error}) ->
                    warning(Opts, "~ts: ~p~n", [Key, Error])
                end,
                Errors
            ),
            {error, Errors}
    end.

update_config_cluster(Namespace, Opts, RawConf) ->
    lists:filtermap(
        fun({K, V}) ->
            case update_config_cluster(K, V, Namespace, Opts) of
                ok -> false;
                {error, Msg} -> {true, Msg}
            end
        end,
        to_sorted_list(RawConf)
    ).

update_cluster_links(cluster, #{<<"cluster">> := #{<<"links">> := Links}}, Namespace, Opts) ->
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    Res = emqx_conf:update([<<"cluster">>, <<"links">>], Links, UpdateOpts),
    check_cluster_res(Namespace, <<"cluster.links">>, Res, Links, Opts);
update_cluster_links(local, #{<<"cluster">> := #{<<"links">> := Links}}, Namespace, Opts) ->
    UpdateOpts = with_namespace(?LOCAL_OPTIONS, Namespace),
    Res = emqx:update_config([<<"cluster">>, <<"links">>], Links, UpdateOpts),
    check_local_res(Namespace, <<"cluster.links">>, Res, Links, Opts);
update_cluster_links(_, _, _, _) ->
    ok.

remove_config(Namespace, ConfPathStr) ->
    ConfPath = hocon_util:split_path(ConfPathStr),
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    Res = emqx_conf:remove(ConfPath, UpdateOpts),
    case Res of
        {error, #{reason := {badkey, BadRootKey}}} ->
            emqx_ctl:warning("Root key ~s not found ~n", [BadRootKey]);
        {error, Reason} ->
            emqx_ctl:warning("Error: ~p~n", [Reason]);
        {ok, _} ->
            emqx_ctl:print("ok~n")
    end.

uninstall(ActionOrSource, Conf, Namespace, #{mode := replace}) ->
    case maps:find(ActionOrSource, Conf) of
        {ok, New} ->
            Old = get_raw_config(Namespace, [ActionOrSource], #{}),
            ActionOrSourceAtom = binary_to_existing_atom(ActionOrSource),
            #{removed := Removed} = emqx_bridge_v2:diff_confs(New, Old),
            maps:foreach(
                fun({Type, Name}, _) ->
                    case emqx_bridge_v2:remove(Namespace, ActionOrSourceAtom, Type, Name) of
                        ok ->
                            ok;
                        {error, Reason} ->
                            ?SLOG(error, #{
                                msg => "failed_to_remove",
                                type => Type,
                                name => Name,
                                error => Reason
                            })
                    end
                end,
                Removed
            );
        error ->
            ok
    end;
%% we don't delete things when in merge mode or without actions/sources key.
uninstall(_, _RawConf, _Namespace, _) ->
    ok.

update_config_cluster(
    ?EMQX_AUTHORIZATION_CONFIG_ROOT_NAME_BINARY = Key,
    Conf,
    _Namespace,
    #{mode := merge} = Opts
) ->
    %% Currently, authn/authz are not namespaced roots.
    check_cluster_res(?global_ns, Key, emqx_authz:merge(Conf), Conf, Opts);
update_config_cluster(
    ?EMQX_AUTHENTICATION_CONFIG_ROOT_NAME_BINARY = Key,
    Conf,
    _Namespace,
    #{mode := merge} = Opts
) ->
    %% Currently, authn/authz are not namespaced roots.
    check_cluster_res(?global_ns, Key, emqx_authn:merge_config(Conf), Conf, Opts);
update_config_cluster(
    ?SCHEMA_VALIDATION_CONF_ROOT_BIN = Key, NewConf, Namespace, #{mode := merge} = Opts
) ->
    %% Currently not a namespaced root, but nevertheless adding the option for consistency.
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    check_cluster_res(
        Namespace, Key, emqx_conf:update([Key], {merge, NewConf}, UpdateOpts), NewConf, Opts
    );
update_config_cluster(
    ?SCHEMA_VALIDATION_CONF_ROOT_BIN = Key, NewConf, Namespace, #{mode := replace} = Opts
) ->
    %% Currently not a namespaced root, but nevertheless adding the option for consistency.
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    check_cluster_res(
        Namespace, Key, emqx_conf:update([Key], {replace, NewConf}, UpdateOpts), NewConf, Opts
    );
update_config_cluster(
    ?MESSAGE_TRANSFORMATION_CONF_ROOT_BIN = Key, NewConf, Namespace, #{mode := merge} = Opts
) ->
    %% Currently not a namespaced root, but nevertheless adding the option for consistency.
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    check_cluster_res(
        Namespace, Key, emqx_conf:update([Key], {merge, NewConf}, UpdateOpts), NewConf, Opts
    );
update_config_cluster(
    ?MESSAGE_TRANSFORMATION_CONF_ROOT_BIN = Key, NewConf, Namespace, #{mode := replace} = Opts
) ->
    %% Currently not a namespaced root, but nevertheless adding the option for consistency.
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    check_cluster_res(
        Namespace, Key, emqx_conf:update([Key], {replace, NewConf}, UpdateOpts), NewConf, Opts
    );
update_config_cluster(?CONNECTORS_CONF_ROOT_BIN = Key, NewConf, Namespace, #{mode := merge} = Opts) ->
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    Merged = merge_conf(Namespace, Key, NewConf),
    check_cluster_res(
        Namespace, Key, emqx_conf:update([Key], {async_start, Merged}, UpdateOpts), NewConf, Opts
    );
update_config_cluster(?CONNECTORS_CONF_ROOT_BIN = Key, Value, Namespace, #{mode := replace} = Opts) ->
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    check_cluster_res(
        Namespace, Key, emqx_conf:update([Key], {async_start, Value}, UpdateOpts), Value, Opts
    );
update_config_cluster(
    <<"rule_engine">> = Key, NewConf, Namespace, #{source := api, mode := Mode} = Opts
) ->
    Value =
        case Mode of
            merge -> merge_conf(Namespace, Key, NewConf);
            replace -> NewConf
        end,
    Update = emqx_rule_engine_config:with_current_policy(Namespace, Value),
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    check_cluster_res(Namespace, Key, emqx_conf:update([Key], Update, UpdateOpts), NewConf, Opts);
update_config_cluster(Key, NewConf, Namespace, #{mode := merge} = Opts) ->
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    Merged = merge_conf(Namespace, Key, NewConf),
    check_cluster_res(Namespace, Key, emqx_conf:update([Key], Merged, UpdateOpts), NewConf, Opts);
update_config_cluster(Key, Value, Namespace, #{mode := replace} = Opts) ->
    UpdateOpts = with_namespace(?OPTIONS, Namespace),
    check_cluster_res(Namespace, Key, emqx_conf:update([Key], Value, UpdateOpts), Value, Opts).

update_config_local(
    ?EMQX_AUTHORIZATION_CONFIG_ROOT_NAME_BINARY = Key,
    Conf,
    #{mode := merge} = Opts
) ->
    check_local_res(?global_ns, Key, emqx_authz:merge_local(Conf, ?LOCAL_OPTIONS), Conf, Opts);
update_config_local(
    ?EMQX_AUTHENTICATION_CONFIG_ROOT_NAME_BINARY = Key,
    Conf,
    #{mode := merge} = Opts
) ->
    check_local_res(
        ?global_ns, Key, emqx_authn:merge_config_local(Conf, ?LOCAL_OPTIONS), Conf, Opts
    );
update_config_local(Key, NewConf, #{mode := merge} = Opts) ->
    Merged = merge_conf(?global_ns, Key, NewConf),
    check_local_res(
        ?global_ns, Key, emqx:update_config([Key], Merged, ?LOCAL_OPTIONS), NewConf, Opts
    );
update_config_local(Key, Value, #{mode := replace} = Opts) ->
    check_local_res(
        ?global_ns, Key, emqx:update_config([Key], Value, ?LOCAL_OPTIONS), Value, Opts
    ).

-doc "Report the result of a cluster-wide update of `Key` in `Namespace`.".
check_cluster_res(Namespace, Key, Res, Conf, Opts) ->
    check_res(Namespace, cluster, Key, Res, Conf, Opts).

-doc "Report the result of an update of `Key` in `Namespace` on the local node.".
check_local_res(Namespace, Key, Res, Conf, Opts) ->
    check_res(Namespace, node(), Key, Res, Conf, Opts).

check_res(_Namespace, Node, Key, {ok, _}, _Conf, Opts) ->
    print(Opts, "load ~ts on ~p ok~n", [Key, Node]),
    ok;
check_res(Namespace, _Node, Key, {error, Reason}, Conf, Opts = #{mode := Mode}) ->
    Warning =
        "Can't ~ts the new configurations!~n"
        "Root key: ~ts~n"
        "Reason: ~p~n",
    ActiveMsg0 =
        "The effective configurations:~n"
        "```~n"
        "~ts```~n~n",
    %% `Key` may be a dotted path such as `cluster.links`.
    KeyPath = binary:split(Key, <<".">>, [global]),
    ActiveMsg = io_lib:format(ActiveMsg0, [
        hocon_pp:do(#{Key => get_raw_config(Namespace, KeyPath, #{})}, #{})
    ]),
    FailedMsg0 =
        "Try to ~ts with:~n"
        "```~n"
        "~ts```~n",
    FailedMsg = io_lib:format(FailedMsg0, [Mode, hocon_pp:do(#{Key => Conf}, #{})]),
    SuggestMsg = suggest_msg(Reason, Mode),
    Msg = iolist_to_binary([ActiveMsg, FailedMsg, SuggestMsg]),
    print(Opts, "~ts~n", [Msg]),
    warning(Opts, Warning, [Mode, Key, Reason]),
    {error, iolist_to_binary([Msg, "\n", io_lib:format(Warning, [Mode, Key, Reason])])}.

%% The mix data failed validation, suggest the user to retry with another mode.
suggest_msg(#{kind := validation_error, reason := unknown_fields}, Mode) ->
    RetryMode =
        case Mode of
            merge -> "replace";
            replace -> "merge"
        end,
    io_lib:format(
        "Tips: There may be some conflicts in the new configuration under `~ts` mode,~n"
        "Please retry with the `~ts` mode.",
        [Mode, RetryMode]
    );
suggest_msg(_, _) ->
    <<"">>.

check_loaded_config(Conf0, Namespace, Opts) ->
    maybe
        ok ?= emqx_config:check_config_scope(Namespace, Conf0),
        {ok, Conf1} ?= check_keys_is_not_readonly(Conf0, Opts),
        {ok, Conf2} ?= check_cluster_keys(Conf1, Opts),
        check_config_for_mode(Conf2, Namespace, Opts)
    else
        {error, #{path := Path, reason := Reason}} -> {error, [{Path, Reason}]};
        Error -> Error
    end.

-doc """
In `merge` mode, the loaded config is normalized but not filled with
defaults, so that the merge does not overwrite stored values. Each root
that is merged with `merge_conf/2` is validated as the merge result.
In `replace` mode, omitted fields are filled with defaults.
""".
check_config_for_mode(Conf0, Namespace, #{mode := merge}) ->
    maybe
        {ok, Conf} ?= normalize_config(Conf0),
        ToCheck = maps:map(
            fun(Key, NewConf) -> config_to_check_for_merge(Namespace, Key, NewConf) end,
            Conf
        ),
        ok ?= check_config_schema(ToCheck),
        {ok, Conf}
    end;
check_config_for_mode(Conf0, Namespace, _Opts) ->
    Conf = emqx_config:fill_defaults_for_namespace(Namespace, Conf0),
    maybe
        ok ?= check_config_schema(Conf),
        {ok, Conf}
    end.

normalize_config(Conf) ->
    Fold = fun(Key, Value, {Acc, Errors}) ->
        try emqx_config:normalize_raw_conf(#{Key => Value}) of
            Normalized -> {maps:merge(Acc, Normalized), Errors}
        catch
            throw:{_SchemaMod, Reason} -> {Acc, [{Key, Reason} | Errors]}
        end
    end,
    case maps:fold(Fold, {#{}, []}, Conf) of
        {Normalized, []} -> {ok, Normalized};
        {_, Errors} -> {error, Errors}
    end.

config_to_check_for_merge(Namespace, Key, NewConf) ->
    case is_merged_by_handler(Key) of
        true -> NewConf;
        false -> merge_conf(Namespace, Key, NewConf)
    end.

%% These roots are merged by their config handlers, not by `merge_conf/2`.
is_merged_by_handler(?EMQX_AUTHORIZATION_CONFIG_ROOT_NAME_BINARY) -> true;
is_merged_by_handler(?EMQX_AUTHENTICATION_CONFIG_ROOT_NAME_BINARY) -> true;
is_merged_by_handler(?SCHEMA_VALIDATION_CONF_ROOT_BIN) -> true;
is_merged_by_handler(?MESSAGE_TRANSFORMATION_CONF_ROOT_BIN) -> true;
is_merged_by_handler(_) -> false.

check_keys_is_not_readonly(Conf, Opts) ->
    IgnoreReadonly = maps:get(ignore_readonly, Opts, false),
    Keys = maps:keys(Conf),
    ReadOnlyKeys = [atom_to_binary(K) || K <- ?READONLY_ROOT_KEYS],
    case lists:filter(fun(K) -> lists:member(K, Keys) end, ReadOnlyKeys) of
        [] ->
            {ok, Conf};
        BadKeys when IgnoreReadonly ->
            ?SLOG(info, #{msg => "readonly_root_keys_ignored", keys => BadKeys}),
            {ok, maps:without(BadKeys, Conf)};
        BadKeys ->
            BadKeysStr = lists:join(<<",">>, BadKeys),
            {error, ?UPDATE_READONLY_KEYS_PROHIBITED, BadKeysStr}
    end.

check_cluster_keys(Conf = #{<<"cluster">> := Cluster}, Opts) ->
    IgnoreReadonly = maps:get(ignore_readonly, Opts, false),
    case maps:keys(Cluster) -- [<<"links">>] of
        [] ->
            {ok, Conf};
        Keys when IgnoreReadonly ->
            ?SLOG(info, #{msg => "readonly_root_keys_ignored", keys => Keys}),
            {ok, Conf#{<<"cluster">> => maps:with([<<"links">>], Cluster)}};
        Keys ->
            BadKeys = [<<"cluster.", K/binary>> || K <- Keys],
            BadKeysStr = lists:join(<<",">>, BadKeys),
            {error, ?UPDATE_READONLY_KEYS_PROHIBITED, BadKeysStr}
    end;
check_cluster_keys(Conf, _Opts) ->
    {ok, Conf}.

check_config_schema(Conf) ->
    SchemaMod = emqx_conf:schema_module(),
    Fold = fun({Key, Value}, Acc) ->
        case check_config(SchemaMod, Key, Value) of
            {ok, _} -> Acc;
            {error, Reason} -> [{Key, Reason} | Acc]
        end
    end,
    sorted_fold(Fold, Conf).

%% @doc Reload etc/emqx.conf to runtime config except for the readonly config
-spec reload_etc_conf_on_local_node(#{mode => replace | merge}) -> ok | {error, term()}.
reload_etc_conf_on_local_node(Opts) ->
    case load_etc_config_file() of
        {ok, RawConf} ->
            case filter_readonly_config(RawConf) of
                {ok, Reloaded} ->
                    reload_config(Reloaded, Opts);
                {error, Error} ->
                    warning(Opts, "check config failed~n~p~n", [Error]),
                    {error, Error}
            end;
        {error, Error} ->
            warning(Opts, "bad_hocon_file~n ~p~n", [Error]),
            {error, bad_hocon_file}
    end.

%% @doc Merge etc/emqx.conf on top of cluster.hocon.
%% For example:
%% `authorization.sources` will be merged into cluster.hocon when updated via dashboard,
%% but `authorization.sources` in not in the default emqx.conf file.
%% To make sure all root keys in emqx.conf has a fully merged value.
load_etc_config_file() ->
    ConfFiles = emqx_config:config_files(),
    Opts = #{format => map, include_dirs => emqx_config:include_dirs()},
    case hocon:files(ConfFiles, Opts) of
        {ok, RawConf} ->
            HasDeprecatedFile = emqx_config:has_deprecated_file(),
            %% Merge etc.conf on top of cluster.hocon,
            %% Don't use map deep_merge, use hocon files merge instead.
            %% In order to have a chance to delete. (e.g. zones.zone1.mqtt = null)
            Keys = maps:keys(RawConf),
            MergedRaw = emqx_config:load_config_files(HasDeprecatedFile, ConfFiles),
            {ok, maps:with(Keys, MergedRaw)};
        {error, Error} ->
            ?SLOG(error, #{
                msg => "failed_to_read_etc_config",
                files => ConfFiles,
                error => Error
            }),
            {error, Error}
    end.

filter_readonly_config(Raw) ->
    SchemaMod = emqx_conf:schema_module(),
    try
        RawDefault = fill_defaults(Raw),
        _ = emqx_config:check_config(SchemaMod, RawDefault),
        {ok, maps:without([atom_to_binary(K) || K <- ?READONLY_ROOT_KEYS], Raw)}
    catch
        throw:Error ->
            ?SLOG(error, #{
                msg => "bad_etc_config_schema_found",
                error => Error
            }),
            {error, Error}
    end.

reload_config(AllConf, Opts) ->
    %% Since the reload operation is about reading "etc/emqx.conf", it pertains to the
    %% global namespace.
    Namespace = ?global_ns,
    case update_cluster_links(local, AllConf, Namespace, Opts) of
        ok ->
            uninstall(<<"actions">>, AllConf, Namespace, Opts),
            uninstall(<<"sources">>, AllConf, Namespace, Opts),
            Fold = fun({Key, Conf}, Acc) ->
                case update_config_local(Key, Conf, Opts) of
                    ok ->
                        Acc;
                    Error ->
                        ?SLOG(error, #{
                            msg => "failed_to_reload_etc_config",
                            key => Key,
                            value => emqx_utils:redact(Conf),
                            error => Error
                        }),
                        [{Key, Error} | Acc]
                end
            end,
            sorted_fold(Fold, AllConf);
        {error, Reason} ->
            {error, Reason}
    end.

sorted_fold(Func, Conf) ->
    case lists:foldl(Func, [], to_sorted_list(Conf)) of
        [] -> ok;
        Error -> {error, Error}
    end.

to_sorted_list(Conf0) ->
    Conf1 = maps:remove(<<"cluster">>, Conf0),
    %% fixme: use `emqx_conf_dep_registry:sorted_importer_modules()` like
    %% `emqx_mgmt_data_backup:import` does.
    %% connectors > actions/bridges/sources > rule_engine
    Keys = [<<"connectors">>, <<"actions">>, <<"sources">>, <<"bridges">>, <<"rule_engine">>],
    {HighPriorities, Conf2} = split_high_priority_conf(Keys, Conf1, []),
    HighPriorities ++ lists:keysort(1, maps:to_list(Conf2)).

split_high_priority_conf([], Conf0, Acc) ->
    {lists:reverse(Acc), Conf0};
split_high_priority_conf([Key | Keys], Conf0, Acc) ->
    case maps:take(Key, Conf0) of
        error ->
            split_high_priority_conf(Keys, Conf0, Acc);
        {Value, Conf1} ->
            split_high_priority_conf(Keys, Conf1, [{Key, Value} | Acc])
    end.

merge_conf(Namespace, Key, NewConf) ->
    OldConf = get_raw_config(Namespace, [Key], #{}),
    do_merge_conf(OldConf, NewConf).

do_merge_conf(OldConf = #{}, NewConf = #{}) ->
    emqx_utils_maps:deep_merge(OldConf, NewConf);
do_merge_conf(_OldConf, NewConf) ->
    NewConf.

fill_defaults(Conf) ->
    fill_defaults(?global_ns, Conf, false).

%% `Redact' obfuscates the sensitive schema fields while defaults are filled in.
fill_defaults(Namespace, Conf, Redact) ->
    Opts = #{obfuscate_sensitive_values => Redact},
    Conf1 = emqx_config:fill_defaults_for_namespace(Namespace, Conf, Opts),
    filter_cluster_conf(Conf1).

-define(ALL_STRATEGY, [<<"manual">>, <<"static">>, <<"dns">>, <<"etcd">>, <<"k8s">>]).

filter_cluster_conf(#{<<"cluster">> := #{<<"discovery_strategy">> := Strategy} = Cluster} = Conf) ->
    Cluster1 = maps:without(lists:delete(Strategy, ?ALL_STRATEGY), Cluster),
    Conf#{<<"cluster">> => Cluster1};
filter_cluster_conf(Conf) ->
    Conf.

check_config(SchemaMod, Key, Value) ->
    try
        Schema = emqx_config_handler:schema(SchemaMod, [Key]),
        {_AppEnvs, CheckedConf} = emqx_config:check_config(Schema, #{Key => Value}),
        {ok, CheckedConf}
    catch
        throw:Error ->
            {error, Error}
    end.

warning(#{log := none}, _, _) -> ok;
warning(_, Format, Args) -> emqx_ctl:warning(Format, Args).

print(#{log := none}, _, _) -> ok;
print(_, Format, Args) -> emqx_ctl:print(Format, Args).

waiting_for_fix_finish() ->
    timer:sleep(1000),
    waiting_for_sync_finish(1).

waiting_for_sync_finish(10) ->
    emqx_ctl:warning(
        "Config is still not in sync after 10s.~n"
        "It may need more time, and check the logs in the lagging nodes.~n"
    );
waiting_for_sync_finish(Sec) ->
    {atomic, Status} = emqx_cluster_rpc:status(),
    case lists:usort([TxId || #{tnx_id := TxId} <- Status]) of
        [_] ->
            emqx_ctl:warning("sync successfully in ~ws ~n", [Sec]);
        _ ->
            Res = lists:sort([{TxId, Node} || #{node := Node, tnx_id := TxId} <- Status]),
            emqx_ctl:warning("sync status: ~p~n", [Res]),
            timer:sleep(1000),
            waiting_for_sync_finish(Sec + 1)
    end.

find_lagging(Status, AllConfs0) ->
    AllConfs = normalize_cluster_sync_status_confs(AllConfs0),
    case find_highest_node(Status) of
        {same_tnx_id, TxId} ->
            %% check the conf is the same or not
            [{_, TargetConf} | OtherConfs] = AllConfs,
            case find_inconsistent_key(TargetConf, OtherConfs) of
                [] ->
                    Msg =
                        <<"All configuration synchronized(tnx_id=",
                            (integer_to_binary(TxId))/binary, ") successfully\n">>,
                    {consistent, Msg};
                InconsistentKeys ->
                    {inconsistent_key, TxId, InconsistentKeys}
            end;
        {ok, TargetId, Target} ->
            {value, {_, TargetConf}, OtherConfs} = lists:keytake(Target, 1, AllConfs),
            case find_inconsistent_key(TargetConf, OtherConfs) of
                [] -> {inconsistent_tnx_id, TargetId, Target};
                ChangedKeys -> {inconsistent_tnx_id_key, TargetId, Target, ChangedKeys}
            end
    end.

find_inconsistent_key(TargetConf, OtherConfs) ->
    lists:usort(
        lists:foldl(
            fun({_Node, OtherConf}, Changed) ->
                lists:filtermap(
                    fun({K, V}) -> changed(K, V, TargetConf) end,
                    maps:to_list(OtherConf)
                ) ++ Changed
            end,
            [],
            OtherConfs
        )
    ).

find_highest_node([]) ->
    {same_tnx_id, 0};
find_highest_node(Status) ->
    Ids = [{Id, Node} || #{tnx_id := Id, node := Node} <- Status],
    case lists:usort(fun({A, _}, {B, _}) -> A >= B end, Ids) of
        [{TxId, _}] ->
            {same_tnx_id, TxId};
        [{TxId, Target} | _] ->
            {ok, TxId, Target}
    end.

changed(K, V, Conf) ->
    case maps:find(K, Conf) of
        {ok, V1} when V =:= V1 -> false;
        _ -> {true, K}
    end.

%% We only need to consult the global config for individual nodes, as namespaced raw
%% config is already replicated by mnesia (the checked configuration and the pre/post
%% config update side effects might still be lagging, though).
find_running_confs() ->
    lists:map(
        fun(Node) ->
            Conf = normalize_running_conf(Node),
            {Node, maps:without(?READONLY_ROOT_KEYS, Conf)}
        end,
        emqx_bpapi:nodes_supporting_bpapi_version(?BPAPI_NAME, 5)
    ).

normalize_running_conf(Node) ->
    try normalize_running_raw_conf(emqx_conf_proto_v5:get_raw_config(Node, ?global_ns, [])) of
        Conf ->
            Conf
    catch
        Class:Reason:Stacktrace ->
            ?SLOG(warning, #{
                msg => "failed_to_normalize_cluster_sync_status_conf",
                node => Node,
                exception => Class,
                reason => Reason,
                stacktrace => Stacktrace
            }),
            normalize_cluster_sync_status_conf(emqx_conf_proto_v5:get_config(Node, ?global_ns, []))
    end.

normalize_running_raw_conf(RawConf) ->
    %% Keep only roots that are registered in this node's local schema-mods
    %% map. `fill_defaults/1` calls `emqx_config:get_schema_mod/1` per key,
    %% which throws `{badkey, _}` for any raw root the local node never
    %% loaded a schema for (e.g. `<<"mq">>` when emqx_mq isn't started).
    %% Dropping unknown roots is safe for cluster-sync comparison since
    %% every node applies the same filter.
    KnownRoots = emqx_config:get_root_names(),
    RawConf1 = fill_defaults(maps:with(KnownRoots, RawConf)),
    {_AppEnvs, Conf} = emqx_config:check_config(emqx_conf:schema_module(), RawConf1),
    normalize_cluster_sync_status_conf(Conf).

normalize_cluster_sync_status_confs(AllConfs) ->
    [
        {Node, normalize_cluster_sync_status_conf(Conf)}
     || {Node, Conf} <- AllConfs
    ].

normalize_cluster_sync_status_conf(Conf) when is_map(Conf) ->
    Conf1 = lists:foldl(
        fun(Root, Acc) ->
            update_if_present(Root, fun drop_named_config_timestamp_metadata/1, Acc)
        end,
        Conf,
        ?CLUSTER_SYNC_METADATA_ROOTS
    ),
    update_if_present(
        <<"rule_engine">>,
        fun drop_rule_engine_timestamp_metadata/1,
        update_if_present(rule_engine, fun drop_rule_engine_timestamp_metadata/1, Conf1)
    );
normalize_cluster_sync_status_conf(Conf) ->
    Conf.

update_if_present(Key, Fun, Map) when is_map(Map) ->
    case maps:find(Key, Map) of
        {ok, Value} ->
            Map#{Key => Fun(Value)};
        error ->
            Map
    end.

drop_named_config_timestamp_metadata(ConfigsByType) when is_map(ConfigsByType) ->
    maps:map(
        fun(_Type, ConfigsByName) ->
            drop_named_config_timestamp_metadata_by_name(ConfigsByName)
        end,
        ConfigsByType
    );
drop_named_config_timestamp_metadata(ConfigsByType) ->
    ConfigsByType.

drop_named_config_timestamp_metadata_by_name(ConfigsByName) when is_map(ConfigsByName) ->
    maps:map(
        fun(_Name, Config) ->
            drop_timestamp_metadata(Config)
        end,
        ConfigsByName
    );
drop_named_config_timestamp_metadata_by_name(ConfigsByName) ->
    ConfigsByName.

drop_rule_engine_timestamp_metadata(RuleEngine) when is_map(RuleEngine) ->
    update_if_present(
        <<"rules">>,
        fun drop_rules_timestamp_metadata/1,
        update_if_present(rules, fun drop_rules_timestamp_metadata/1, RuleEngine)
    );
drop_rule_engine_timestamp_metadata(RuleEngine) ->
    RuleEngine.

drop_rules_timestamp_metadata(Rules) when is_map(Rules) ->
    maps:map(
        fun(_RuleId, Rule) ->
            drop_rule_timestamp_metadata(Rule)
        end,
        Rules
    );
drop_rules_timestamp_metadata(Rules) ->
    Rules.

drop_rule_timestamp_metadata(Rule) when is_map(Rule) ->
    update_if_present(
        <<"metadata">>,
        fun drop_timestamp_metadata/1,
        update_if_present(metadata, fun drop_timestamp_metadata/1, Rule)
    );
drop_rule_timestamp_metadata(Rule) ->
    Rule.

drop_timestamp_metadata(Config) when is_map(Config) ->
    maps:without(?CLUSTER_SYNC_TIMESTAMP_KEYS, Config);
drop_timestamp_metadata(Config) ->
    Config.

print_inconsistent_conf(Keys, Target, Status, AllConfs) ->
    {value, {_, TargetConf}, OtherConfs} = lists:keytake(Target, 1, AllConfs),
    TargetTxId = get_tnx_id(Target, Status),
    lists:foreach(
        fun(Key) ->
            lists:foreach(
                fun({Node, OtherConf}) ->
                    TargetV = maps:get(Key, TargetConf, undefined),
                    PrevV = maps:get(Key, OtherConf, undefined),
                    NodeTxId = get_tnx_id(Node, Status),
                    Options = #{
                        key => Key,
                        node => {Node, NodeTxId},
                        target => {Target, TargetTxId}
                    },
                    print_inconsistent_conf(TargetV, PrevV, Options)
                end,
                OtherConfs
            )
        end,
        Keys
    ).

get_tnx_id(Node, Status) ->
    case lists:filter(fun(#{node := Node0}) -> Node0 =:= Node end, Status) of
        [] -> 0;
        [#{tnx_id := TxId}] -> TxId
    end.

print_inconsistent_conf(SameConf, SameConf, _Options) ->
    ok;
print_inconsistent_conf(New = #{}, Old = #{}, Options) ->
    #{
        added := Added,
        removed := Removed,
        changed := Changed
    } = emqx_utils_maps:diff_maps(New, Old),
    RemovedFmt = "~ts(~w)'s ~s has deleted certain keys, but they are still present on ~ts(~w).~n",
    print_inconsistent(Removed, RemovedFmt, removed, Options),
    AddedFmt = "~ts(~w)'s ~s has new setting, but it has not been applied to ~ts(~w).~n",
    print_inconsistent(Added, AddedFmt, added, Options),
    ChangedFmt =
        "~ts(~w)'s ~s has been updated, but the changes have not been applied to ~ts(~w).~n",
    print_inconsistent(Changed, ChangedFmt, changed, Options);
%% authentication rewrite topic_metrics is list(not map).
print_inconsistent_conf(New, Old, Options) ->
    #{
        key := Key,
        target := {Target, TargetTxId},
        node := {Node, NodeTxId}
    } = Options,
    emqx_ctl:print("~ts(tnx_id=~w)'s ~s is different from ~ts(tnx_id=~w).~n", [
        Node, NodeTxId, Key, Target, TargetTxId
    ]),
    emqx_ctl:print("~ts:~n", [Node]),
    print_hocon(Old),
    emqx_ctl:print("~ts:~n", [Target]),
    print_hocon(New).

print_inconsistent(Conf, Fmt, Kind, Options) when Conf =/= #{} ->
    #{
        key := Key,
        target := {Target, TargetTxId},
        node := {Node, NodeTxId}
    } = Options,
    NodeRawConf = emqx_conf_proto_v5:get_raw_config(Node, ?global_ns, [Key]),
    TargetRawConf = emqx_conf_proto_v5:get_raw_config(Target, ?global_ns, [Key]),
    {NodeConf, TargetConf} =
        maps:fold(
            fun(SubKey, CheckedDiff, {NodeAcc, TargetAcc}) ->
                RawSubKey = raw_config_key(SubKey),
                SubNew0 = maps:get(RawSubKey, NodeRawConf, undefined),
                SubOld0 = maps:get(RawSubKey, TargetRawConf, undefined),
                {SubNew1, SubOld1} =
                    remove_identical_config_value(Kind, SubNew0, SubOld0, CheckedDiff),
                {
                    maybe_put_config_diff(SubKey, SubNew1, NodeAcc),
                    maybe_put_config_diff(SubKey, SubOld1, TargetAcc)
                }
            end,
            {#{}, #{}},
            Conf
        ),
    %% zones.default is a virtual zone. It will be changed when mqtt changes,
    %% so we can't retrieve the raw data for zones.default(always undefined).
    emqx_ctl:warning(Fmt, [Target, TargetTxId, Key, Node, NodeTxId]),
    case has_config_diff(NodeConf) orelse has_config_diff(TargetConf) of
        true ->
            print_hocon(#{Target => #{Key => TargetConf}, Node => #{Key => NodeConf}});
        false ->
            ok
    end;
print_inconsistent(_Conf, _Format, _Kind, _Options) ->
    ok.

raw_config_key(K) when is_atom(K) ->
    atom_to_binary(K);
raw_config_key(K) ->
    K.

remove_identical_config_value(changed, NodeRaw, TargetRaw, {NodeChecked, TargetChecked}) ->
    remove_identical_config_values(NodeRaw, TargetRaw, NodeChecked, TargetChecked);
remove_identical_config_value(_Kind, NodeRaw, TargetRaw, _CheckedDiff) ->
    remove_identical_value(NodeRaw, TargetRaw).

remove_identical_config_values(NodeRaw, TargetRaw, NodeChecked, TargetChecked) ->
    {NodeRaw1, TargetRaw1} = remove_identical_value(NodeRaw, TargetRaw),
    keep_checked_changes(NodeRaw1, TargetRaw1, NodeChecked, TargetChecked).

keep_checked_changes(_NodeRaw, _TargetRaw, SameChecked, SameChecked) ->
    {undefined, undefined};
keep_checked_changes(NodeRaw = #{}, TargetRaw = #{}, NodeChecked = #{}, TargetChecked = #{}) ->
    lists:foldl(
        fun(K, {NodeAcc, TargetAcc}) ->
            {NodeV, TargetV} = keep_checked_changes(
                maps:get(K, NodeRaw, undefined),
                maps:get(K, TargetRaw, undefined),
                find_checked_value(K, NodeChecked),
                find_checked_value(K, TargetChecked)
            ),
            {
                maybe_put_config_diff(K, NodeV, NodeAcc),
                maybe_put_config_diff(K, TargetV, TargetAcc)
            }
        end,
        {#{}, #{}},
        lists:usort(maps:keys(NodeRaw) ++ maps:keys(TargetRaw))
    );
keep_checked_changes(NodeRaw, TargetRaw, _NodeChecked, _TargetChecked) ->
    {NodeRaw, TargetRaw}.

find_checked_value(K, Map) when is_map(Map) ->
    case maps:find(K, Map) of
        {ok, V} ->
            V;
        error ->
            maps:get(alt_config_key(K), Map, undefined)
    end.

alt_config_key(K) when is_atom(K) ->
    atom_to_binary(K);
alt_config_key(K) when is_binary(K) ->
    try
        binary_to_existing_atom(K, utf8)
    catch
        _:_ -> K
    end;
alt_config_key(K) ->
    K.

maybe_put_config_diff(K, V, Acc) ->
    case has_config_diff(V) of
        true -> Acc#{K => V};
        false -> Acc
    end.

has_config_diff(undefined) ->
    false;
has_config_diff(Map) when is_map(Map) ->
    maps:fold(fun(_K, V, Acc) -> Acc orelse has_config_diff(V) end, false, Map);
has_config_diff(_Value) ->
    true.

remove_identical_value(New = #{}, Old = #{}) ->
    maps:fold(
        fun(K, NewV, {Acc1, Acc2}) ->
            case maps:find(K, Old) of
                error ->
                    {Acc1, Acc2};
                {ok, NewV} ->
                    {maps:remove(K, Acc1), maps:remove(K, Acc2)};
                {ok, OldV} ->
                    {NewV1, OldV1} = remove_identical_value(NewV, OldV),
                    {maps:put(K, NewV1, Acc1), maps:put(K, OldV1, Acc2)}
            end
        end,
        {New, Old},
        New
    );
remove_identical_value(New, Old) ->
    {New, Old}.

show_args(Args) ->
    maybe
        {ok, Collected} ?= collect_conf_args(Args),
        Namespace = maps:get("--namespace", Collected, ?global_ns),
        Redact = maps:get(?redact, Collected, true),
        case Collected of
            #{?single_arg := Key} ->
                {ok, #{?key => Key, ?namespace => Namespace, ?redact => Redact}};
            #{} ->
                {ok, #{?key => all, ?namespace => Namespace, ?redact => Redact}}
        end
    end.

load_args(Args) ->
    maybe
        {ok, Collected} ?= collect_conf_args(Args),
        ok ?= reject_secret_redaction_flag(Collected),
        #{?single_arg := Path} = Collected,
        Namespace = maps:get("--namespace", Collected, ?global_ns),
        Mode = maps:get(?mode, Collected, merge),
        {ok, RawConf} ?= read_hocon_file(Path),
        {ok, #{?raw_config => RawConf, ?namespace => Namespace, ?mode => Mode}}
    end.

remove_args(Args) ->
    maybe
        {ok, Collected} ?= collect_conf_args(Args),
        ok ?= reject_secret_redaction_flag(Collected),
        #{?single_arg := Path} = Collected,
        Namespace = maps:get("--namespace", Collected, ?global_ns),
        {ok, #{?path => Path, ?namespace => Namespace}}
    end.

%% `--no-secret-redaction` only selects the output of `conf show`.
reject_secret_redaction_flag(#{?redact := false}) ->
    {error, "bad arguments: --no-secret-redaction is not supported by this command"};
reject_secret_redaction_flag(_Collected) ->
    ok.

collect_conf_args(Args) ->
    do_collect_conf_args(Args, #{}).

do_collect_conf_args([], Acc) ->
    {ok, Acc};
%% Load/reload
do_collect_conf_args(["--merge" | Rest], Acc) ->
    do_collect_conf_args(Rest, Acc#{?mode => merge});
do_collect_conf_args(["--replace" | Rest], Acc) ->
    do_collect_conf_args(Rest, Acc#{?mode => replace});
%% Common
do_collect_conf_args(["--no-secret-redaction" | Rest], Acc) ->
    do_collect_conf_args(Rest, Acc#{?redact => false});
do_collect_conf_args([KeyOrPath], Acc) when KeyOrPath /= "--namespace" ->
    do_collect_conf_args([], Acc#{?single_arg => bin(KeyOrPath)});
do_collect_conf_args(["--namespace", Namespace | Rest], Acc) ->
    do_collect_conf_args(Rest, Acc#{"--namespace" => bin(Namespace)});
do_collect_conf_args(Args, _Acc) ->
    {error, lists:flatten(io_lib:format("bad arguments: ~p", [Args]))}.

vararg_len_error_msg({Min, Max}, VarargLen) ->
    lists:flatten(
        io_lib:format(
            "expected ~b - ~b positional arguments, got ~b",
            [Min, Max, VarargLen]
        )
    ).

bin(X) -> emqx_utils_conv:bin(X).

with_namespace(UpdateOpts, ?global_ns) ->
    UpdateOpts;
with_namespace(UpdateOpts, Namespace) when is_binary(Namespace) ->
    UpdateOpts#{namespace => Namespace}.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

find_inconsistent_test() ->
    Status = [
        #{node => 'node1', tnx_id => 1},
        #{node => 'node2', tnx_id => 3},
        #{node => 'node3', tnx_id => 2}
    ],
    Stats = #{<<"enable">> => false},

    %% chose the highest tnx_id node
    Mqtt = #{
        <<"await_rel_timeout">> => <<"300s">>,
        <<"exclusive_subscription">> => false,
        <<"idle_timeout">> => <<"15s">>
    },
    TargetMqtt1 = Mqtt#{<<"idle_timeout">> => <<"16s">>},
    Confs0 = [
        {node1, #{<<"mqtt">> => Mqtt#{<<"idle_timeout">> => <<"11s">>}, <<"stats">> => Stats}},
        {node3, #{<<"mqtt">> => Mqtt#{<<"idle_timeout">> => <<"17s">>}, <<"stats">> => Stats}},
        {node2, #{<<"mqtt">> => TargetMqtt1, <<"stats">> => Stats}}
    ],
    ?assertEqual(
        {inconsistent_tnx_id_key, 3, node2, [<<"mqtt">>]}, find_lagging(Status, Confs0)
    ),

    %% conf is the same, no changed
    NoDiffConfs = [
        {node1, #{<<"mqtt">> => Mqtt, <<"stats">> => Stats}},
        {node2, #{<<"mqtt">> => Mqtt, <<"stats">> => Stats}},
        {node3, #{<<"mqtt">> => Mqtt, <<"stats">> => Stats}}
    ],
    ?assertEqual({inconsistent_tnx_id, 3, node2}, find_lagging(Status, NoDiffConfs)),

    %% same tnx_id
    SameStatus = [
        #{node => 'node1', tnx_id => 3},
        #{node => 'node2', tnx_id => 3},
        #{node => 'node3', tnx_id => 3}
    ],
    %% same conf
    ?assertEqual(
        {consistent, <<"All configuration synchronized(tnx_id=3) successfully\n">>},
        find_lagging(SameStatus, NoDiffConfs)
    ),
    %% diff conf same tnx_id use the first one
    ?assertEqual(
        {inconsistent_key, 3, [<<"mqtt">>]},
        find_lagging(SameStatus, Confs0)
    ),
    ok.

find_lagging_ignores_action_timestamp_metadata_test() ->
    Status = [
        #{node => node1, tnx_id => 3},
        #{node => node2, tnx_id => 3}
    ],
    Action = #{
        connector => <<"test">>,
        enable => true,
        parameters => #{topic => <<"testtopic-in">>},
        created_at => 1779764590042
    },
    ConfsWithOnlyTimestampDiff = [
        {node1, #{actions => #{kafka_producer => #{test => Action#{last_modified_at => 1}}}}},
        {node2, #{actions => #{kafka_producer => #{test => Action#{last_modified_at => 2}}}}}
    ],
    ?assertEqual(
        {consistent, <<"All configuration synchronized(tnx_id=3) successfully\n">>},
        find_lagging(Status, ConfsWithOnlyTimestampDiff)
    ),

    ConfsWithRealActionDiff = [
        {node1, #{actions => #{kafka_producer => #{test => Action#{last_modified_at => 1}}}}},
        {node2, #{
            actions => #{
                kafka_producer => #{
                    test => Action#{last_modified_at => 2, parameters => #{topic => <<"other">>}}
                }
            }
        }}
    ],
    ?assertEqual(
        {inconsistent_key, 3, [actions]},
        find_lagging(Status, ConfsWithRealActionDiff)
    ),
    ok.

-endif.
