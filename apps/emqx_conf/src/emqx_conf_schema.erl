%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_conf_schema).

-dialyzer(no_return).
-dialyzer(no_match).
-dialyzer(no_contracts).
-dialyzer(no_unused).
-dialyzer(no_fail_call).

-include_lib("emqx/include/emqx_access_control.hrl").
-include_lib("typerefl/include/types.hrl").
-include_lib("hocon/include/hoconsc.hrl").

-include("emqx_conf.hrl").

-elvis([{elvis_style, no_common_caveats_call, disable}]).
-elvis([{elvis_style, no_boolean_in_comparison, disable}]).

-behaviour(hocon_schema).

-export([
    namespace/0, roots/0, fields/1, translations/0, translation/1, validations/0, desc/1, tags/0
]).

-export([log_level/0]).

-export([conf_get/2, conf_get/3, keys/2, filter/1]).
-export([upgrade_raw_conf/1]).

-export([
    log_file_path_converter/2,
    fix_bad_log_path/1,
    ensure_unicode_path/2,
    convert_rotation/2,
    log_handler_common_confs/2
]).

%% exported for testing
-export([validate_tls_stateless_tickets_seed/1, auto_schedulers/2]).
-export([pinned_plugins_converter/2]).
-export([resolve_trusted_certs/1, system_ca_bundle_paths/0]).

-define(DEFAULT_NODE_NAME, <<"emqx@127.0.0.1">>).

-define(TRUSTED_CERTS_SYSTEM_DEFAULT, <<"system_default">>).
-define(TRUSTED_CERTS_FILE_PREFIX, "file://").

%% Keep distribution buffers above inet_drv's 1 MiB buffer-cache limit.
-define(DEFAULT_KERNEL_INET_DIST_OPTIONS, <<"[{buffer,1114112}]">>).
-define(DEFAULT_KERNEL_INET_DIST_CONNECT_OPTIONS, ?DEFAULT_KERNEL_INET_DIST_OPTIONS).
-define(DEFAULT_KERNEL_INET_DIST_LISTEN_OPTIONS, ?DEFAULT_KERNEL_INET_DIST_OPTIONS).

%% Static apps which merge their configs into the merged emqx.conf
%% The list can not be made a dynamic read at run-time as it is used
%% by nodetool to generate app.<time>.config before EMQX is started
-define(MERGED_CONFIGS, [
    emqx_connector_schema,
    emqx_bridge_v2_schema,
    emqx_retainer_schema,
    emqx_authn_schema,
    emqx_authz_schema,
    emqx_auto_subscribe_schema,
    emqx_telemetry_schema,
    emqx_modules_schema,
    emqx_plugins_schema,
    emqx_dashboard_schema,
    emqx_gateway_schema,
    emqx_prometheus_schema,
    emqx_rule_engine_schema,
    emqx_exhook_schema,
    emqx_psk_schema,
    emqx_slow_subs_schema,
    emqx_otel_schema,
    emqx_mgmt_api_key_schema,
    emqx_license_schema,
    emqx_schema_registry_schema,
    emqx_schema_validation_schema,
    emqx_message_transformation_schema,
    emqx_ft_schema,
    emqx_mt_schema,
    emqx_ai_completion_schema,
    emqx_mq_schema,
    emqx_streams_schema,
    emqx_a2a_registry_schema
]).

%% Fallback used when `node.max_ports' is `auto' and the host has more than
%% MAX_PORTS_CORES_CLAMP logical processors available (or the runtime cannot
%% report a CPU count). Matches the historical fixed default of 1 million.
-define(DEFAULT_MAX_PORTS, 1024 * 1024).

%% `node.max_ports = auto' scales linearly with logical_processors_available
%% up to MAX_PORTS_CORES_CLAMP cores. Above the clamp we fall back to
%% ?DEFAULT_MAX_PORTS so a large host doesn't end up with an unbounded table.
%% 65536 == 2^16 -- the VM rounds +Q up to the next power of two anyway, so
%% using a power-of-two multiplier keeps the configured and effective limits
%% in sync (no surprise gap between `node.max_ports' and what shows up at
%% runtime in `erlang:system_info(port_limit)').
-define(MAX_PORTS_PER_CORE, 65536).
-define(MAX_PORTS_CORES_CLAMP, 8).

%% Process table is sized as ?PROCESS_LIMIT_RATIO * +Q.
%% 2x is the historical default and is required for TLS/QUIC: each TLS
%% connection owns 2 Erlang processes (the connection process plus the SSL
%% handshake/record process), so the process table must scale at 2x the port
%% table to avoid hitting +P before +Q under a full TLS load.
-define(PROCESS_LIMIT_RATIO, 2).

%% Dirty I/O scheduler threads run blocking NIF jobs (file I/O, rocksdb),
%% so the pool size is about how many blocking calls may overlap, not about
%% CPU parallelism. `node.dirty_io_schedulers = auto' keeps the historical
%% fixed default of 8 threads whenever the resolved regular-scheduler count
%% (see `resolve_schedulers/1') is above 2, and drops to 4 on 1-2 scheduler
%% nodes to save thread memory while retaining some I/O overlap.
-define(DEFAULT_DIRTY_IO_SCHEDULERS, 8).
-define(MIN_DIRTY_IO_SCHEDULERS, 4).

%% Don't forget to update `emqx_log_throttler:new_throttler/1` when adding a message that
%% is throttled on a per-resource basis.
-define(LOG_THROTTLING_MSGS, [
    async_reply_to_expired_request,
    async_send_error,
    authentication_failure,
    authenticator_rejection,
    authorization_permission_denied,
    authorization_source_denied,
    buffer_worker_dropped_expired_messages,
    cannot_deliver_from_topic_due_to_quota_exceeded,
    cannot_publish_to_topic_due_to_not_authorized,
    cannot_publish_to_topic_due_to_quota_exceeded,
    connection_rejected_due_to_license_limit_reached,
    connection_rejected_due_to_trial_license_uptime_limit,
    connection_rejected_due_to_license_expired,
    connection_refused_due_to_process_limit,
    listener_accept_throttled_due_to_quota_exceeded,
    listener_accept_refused_reached_max_connections,
    failed_to_consume_from_limiter,
    failed_to_put_back_to_limiter,
    data_bridge_buffer_overflow,
    dropped_qos0_msg,
    dropped_msg_due_to_mqueue_is_full,
    external_broker_crashed,
    failed_to_connect_server,
    failed_to_fetch_crl,
    failed_to_retain_message,
    failed_to_trigger_fallback_action,
    failed_to_update_metric_counter,
    gcp_client_ehttpc_health_check_failed,
    gcp_client_request_failed,
    gcp_pubsub_consumer_worker_pull_error,
    handle_resource_metrics_failed,
    mq_message_db_key_expression_error,
    mq_queue_full,
    mq_sub_auto_create_error,
    readiness_check_failed,
    resource_exception,
    retain_failed_for_payload_size_exceeded_limit,
    retain_failed_for_rate_exceeded_limit,
    retained_fetch_rate_limit_exceeded,
    retained_read_dropped,
    retained_delete_failed_for_rate_exceeded_limit,
    session_buffer_high_watermark,
    socket_receive_paused_by_rate_limit,
    streams_message_db_key_expression_error,
    topic_index_table_missing,
    %% ==== message transformation/validation ====
    transformation_failed,
    transformation_eval_operation_failure,
    transformation_eval_operation_exception,
    payload_encode_failed,
    payload_decode_failed,
    payload_decode_schema_not_found,
    payload_encode_schema_not_found,
    payload_decode_schema_failure,
    payload_encode_schema_failure,
    payload_decode_error,
    validation_failed,
    validation_sql_check_throw,
    validation_sql_check_failure,
    validation_schema_check_schema_not_found,
    validation_schema_check_failure,
    %% ==== message transformation/validation end ====
    %% ==== offline messages plugin, PostgreSQL backend ====
    offline_messages_pg_batch_failed,
    offline_messages_pg_dispatch_failed,
    offline_messages_pg_query_failed,
    offline_messages_pg_rejected,
    offline_messages_pg_restore_failed,
    offline_messages_pg_write_failed,
    %% ==== offline messages plugin end ====
    unrecoverable_resource_error
]).

-define(DEFAULT_RPC_PORT, 5369).

%% Callback to upgrade config after loaded from config file but before validation.
upgrade_raw_conf(Raw0) ->
    Raw = emqx_bridge_gcp_pubsub:upgrade_raw_conf(Raw0),
    emqx_bridge_v2_schema:actions_convert_from_connectors(Raw).

namespace() -> emqx.

tags() ->
    [<<"EMQX">>].

roots() ->
    Injections = schema_injections(),
    ok = emqx_schema_hooks:inject_from_modules(Injections),
    emqx_schema_high_prio_roots() ++
        [
            {node,
                sc(
                    ?R_REF("node"),
                    #{
                        translate_to => ["emqx"]
                    }
                )},
            {cluster,
                sc(
                    ?R_REF("cluster"),
                    #{translate_to => ["ekka"]}
                )},
            {log,
                sc(
                    ?R_REF("log"),
                    #{
                        translate_to => ["kernel"],
                        importance => ?IMPORTANCE_HIGH,
                        desc => ?DESC(log_root)
                    }
                )},
            {rpc,
                sc(
                    ?R_REF("rpc"),
                    #{
                        translate_to => ["gen_rpc"],
                        importance => ?IMPORTANCE_LOW
                    }
                )}
        ] ++
        emqx_schema:roots(medium) ++
        emqx_schema:roots(low) ++
        lists:flatmap(fun roots/1, common_apps()).

validations() ->
    [
        {check_node_name_and_discovery_strategy, fun validate_cluster_strategy/1},
        {validate_durable_sessions_strategy, fun validate_durable_sessions_strategy/1},
        {validate_rpc_transport, fun validate_rpc_transport/1}
    ] ++
        hocon_schema:validations(emqx_schema) ++
        lists:flatmap(fun hocon_schema:validations/1, common_apps()).

%% With `node.rpc_transport = dist_only', no node listens for gen_rpc, so the
%% database must not use gen_rpc either.
validate_rpc_transport(Conf) ->
    case hocon_maps:get("node.rpc_transport", Conf) of
        dist_only ->
            case [Key || {Key, gen_rpc} <- db_rpc_settings(Conf)] of
                [] ->
                    ok;
                Keys ->
                    throw(#{
                        explain =>
                            "node.rpc_transport = dist_only disables gen_rpc, which these use",
                        keys => Keys
                    })
            end;
        _ ->
            ok
    end.

db_rpc_settings(Conf) ->
    Shards = hocon_maps:get("node.shard_transports", Conf, #{}),
    [
        {"node.rpc_module", hocon_maps:get("node.rpc_module", Conf)},
        {"node.default_shard_transport", hocon_maps:get("node.default_shard_transport", Conf)}
    ] ++
        [
            {"node.shard_transports." ++ emqx_utils_conv:str(Shard), Transport}
         || {Shard, Transport} <- maps:to_list(Shards)
        ].

validate_durable_sessions_strategy(Conf) ->
    DSEnabled = hocon_maps:get("durable_sessions.enable", Conf),
    DiscoveryStrategy = hocon_maps:get("cluster.discovery_strategy", Conf),
    LocalBackends = lists:filter(
        fun(Key) ->
            hocon_maps:get(Key, Conf) =:= builtin_local
        end,
        [
            "durable_storage.messages.backend",
            "durable_storage.sessions.backend",
            "durable_storage.timers.backend"
        ]
    ),
    case LocalBackends of
        [_ | _] when DSEnabled, DiscoveryStrategy =/= singleton ->
            throw(#{
                explain =>
                    "Cluster discovery strategy must be 'singleton' when"
                    " 'builtin_local' durable storage backend is used.",
                keys =>
                    LocalBackends
            });
        _ ->
            ok
    end.

common_apps() ->
    ?MERGED_CONFIGS.

schema_injections() ->
    [
        emqx_cluster_link_schema,
        {emqx_authn_schema, [
            emqx_authn_mnesia_schema,
            emqx_authn_mysql_schema,
            emqx_authn_postgresql_schema,
            emqx_authn_mongodb_schema,
            emqx_authn_redis_schema,
            emqx_authn_http_schema,
            emqx_authn_jwt_schema,
            emqx_authn_scram_mnesia_schema,
            emqx_authn_ldap_schema,
            emqx_authn_scram_restapi_schema,
            emqx_authn_kerberos_schema,
            emqx_authn_cinfo_schema
        ]},
        {emqx_authz_schema, [
            emqx_authz_file_schema,
            emqx_authz_mnesia_schema,
            emqx_authz_http_schema,
            emqx_authz_redis_schema,
            emqx_authz_mysql_schema,
            emqx_authz_postgresql_schema,
            emqx_authz_mongodb_schema,
            emqx_authz_ldap_schema
        ]},
        emqx_bridge_disk_log_connector_schema,
        emqx_bridge_mqtt_connector_schema,
        emqx_bridge_snowflake_aggregated_connector_schema
    ].

schema_delegate(Method, Name) ->
    case schema_module(Name) of
        {ok, Module} ->
            apply(Module, Method, [Name]);
        error ->
            error(function_clause)
    end.

schema_desc(Name) ->
    case schema_module(Name) of
        {ok, Module} ->
            apply(Module, desc, [Name]);
        error ->
            undefined
    end.

schema_module(Name) ->
    schema_module(Name, common_apps()).

schema_module(Name, [Module | Modules]) ->
    case lists:member(Name, lists:map(fun root_name/1, roots(Module))) of
        true ->
            {ok, Module};
        false ->
            schema_module(Name, Modules)
    end;
schema_module(_Name, []) ->
    error.

root_name({Root, _Schema}) ->
    Root;
root_name(Root) ->
    Root.

fields("cluster") ->
    [
        {"name",
            sc(
                atom(),
                #{
                    mapping => "ekka.cluster_name",
                    default => emqxcl,
                    desc => ?DESC(cluster_name),
                    'readOnly' => true
                }
            )},
        {"description", emqx_schema:description_schema()},
        {"discovery_strategy",
            sc(
                hoconsc:enum([manual, static, singleton, dns, etcd, k8s]),
                #{
                    default => manual,
                    desc => ?DESC(cluster_discovery_strategy),
                    'readOnly' => true
                }
            )},
        {"autoclean",
            sc(
                emqx_schema:duration_s(),
                #{
                    mapping => "mria.cluster_autoclean",
                    default => <<"24h">>,
                    desc => ?DESC(cluster_autoclean)
                }
            )},
        {"autoheal",
            sc(
                boolean(),
                #{
                    mapping => "mria.cluster_autoheal",
                    default => true,
                    desc => ?DESC(cluster_autoheal),
                    'readOnly' => true
                }
            )},
        {"proto_dist",
            sc(
                hoconsc:enum([inet_tcp, inet6_tcp, inet_tls, inet6_tls]),
                #{
                    mapping => "ekka.proto_dist",
                    default => inet_tcp,
                    'readOnly' => true,
                    desc => ?DESC(cluster_proto_dist)
                }
            )},
        {"quic_lb_mode",
            sc(
                hoconsc:union([integer(), string()]),
                #{
                    mapping => "quicer.lb_mode",
                    default => 0,
                    'readOnly' => true,
                    desc => ?DESC(cluster_quic_lb_mode),
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"static",
            sc(
                ?R_REF(cluster_static),
                #{}
            )},
        {"dns",
            sc(
                ?R_REF(cluster_dns),
                #{}
            )},
        {"etcd",
            sc(
                ?R_REF(cluster_etcd),
                #{}
            )},
        {"k8s",
            sc(
                ?R_REF(cluster_k8s),
                #{}
            )},
        {"prevent_overlapping_partitions",
            sc(
                boolean(),
                #{
                    mapping => "vm_args.-kernel prevent_overlapping_partitions",
                    desc => ?DESC(prevent_overlapping_partitions),
                    default => false,
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"heartbeat_interval",
            sc(
                emqx_schema:duration_ms(),
                #{
                    default => <<"10s">>,
                    desc => ?DESC(durable_timer_heartbeat_interval),
                    importance => ?IMPORTANCE_HIDDEN,
                    mapping => "emqx_durable_timer.heartbeat_interval"
                }
            )},
        {"missed_heartbeats",
            sc(
                pos_integer(),
                #{
                    default => 6,
                    desc => ?DESC(durable_timer_missed_heartbeats),
                    importance => ?IMPORTANCE_HIDDEN,
                    mapping => "emqx_durable_timer.missed_heartbeats"
                }
            )},
        {"durable_timers",
            sc(
                ?R_REF(durable_timers),
                #{}
            )}
    ] ++ emqx_schema_hooks:list_injection_point(cluster);
fields(cluster_static) ->
    [
        {"seeds",
            sc(
                node_array(),
                #{
                    default => [],
                    desc => ?DESC(cluster_static_seeds),
                    'readOnly' => true
                }
            )}
    ];
fields(cluster_dns) ->
    [
        {"name",
            sc(
                string(),
                #{
                    default => <<"localhost">>,
                    desc => ?DESC(cluster_dns_name),
                    'readOnly' => true
                }
            )},
        {"record_type",
            sc(
                hoconsc:enum([a, aaaa, srv]),
                #{
                    default => a,
                    desc => ?DESC(cluster_dns_record_type),
                    'readOnly' => true
                }
            )}
    ];
fields(cluster_etcd) ->
    [
        {"server",
            sc(
                emqx_schema:comma_separated_list(),
                #{
                    desc => ?DESC(cluster_etcd_server),
                    'readOnly' => true
                }
            )},
        {"prefix",
            sc(
                string(),
                #{
                    default => <<"emqxcl">>,
                    desc => ?DESC(cluster_etcd_prefix),
                    'readOnly' => true
                }
            )},
        {"node_ttl",
            sc(
                emqx_schema:duration(),
                #{
                    default => <<"1m">>,
                    'readOnly' => true,
                    desc => ?DESC(cluster_etcd_node_ttl)
                }
            )},
        {"ssl_options",
            sc(
                ?R_REF(emqx_schema, "ssl_client_opts"),
                #{
                    desc => ?DESC(cluster_etcd_ssl),
                    aliases => [ssl],
                    'readOnly' => true
                }
            )}
    ];
fields(cluster_k8s) ->
    [
        {"apiserver",
            sc(
                string(),
                #{
                    default => <<"https://kubernetes.default.svc:443">>,
                    desc => ?DESC(cluster_k8s_apiserver),
                    'readOnly' => true
                }
            )},
        {"service_name",
            sc(
                string(),
                #{
                    default => <<"emqx">>,
                    desc => ?DESC(cluster_k8s_service_name),
                    'readOnly' => true
                }
            )},
        {"address_type",
            sc(
                hoconsc:enum([ip, dns, hostname]),
                #{
                    default => ip,
                    desc => ?DESC(cluster_k8s_address_type),
                    'readOnly' => true
                }
            )},
        {"namespace",
            sc(
                string(),
                #{
                    default => <<"default">>,
                    desc => ?DESC(cluster_k8s_namespace),
                    'readOnly' => true
                }
            )},
        {"suffix",
            sc(
                string(),
                #{
                    default => <<"pod.local">>,
                    'readOnly' => true,
                    desc => ?DESC(cluster_k8s_suffix)
                }
            )}
    ];
fields("node") ->
    [
        {"name",
            sc(
                string(),
                #{
                    default => ?DEFAULT_NODE_NAME,
                    'readOnly' => true,
                    importance => ?IMPORTANCE_HIGH,
                    desc => ?DESC(node_name)
                }
            )},
        {"default_listener_address",
            sc(
                binary(),
                #{
                    required => false,
                    'readOnly' => true,
                    importance => ?IMPORTANCE_MEDIUM,
                    desc => ?DESC(node_default_listener_address),
                    validator => fun emqx_default_address:validate/1
                }
            )},
        {"cookie",
            sc(
                string(),
                #{
                    %% NOTE: intentionally NOT mapped to "vm_args.-setcookie".
                    %% The cookie is passed to the Erlang VM via the `-setcookie`
                    %% command-line flag from `bin/emqx` instead, so the resolved
                    %% secret is never written to the generated vm.<time>.args file
                    %% on disk. This also lets `bin/emqx` resolve `file://` sources
                    %% (which the VM/HOCON layer cannot do, as the cookie is needed
                    %% before the VM starts).
                    required => true,
                    'readOnly' => true,
                    sensitive => true,
                    desc => ?DESC(node_cookie),
                    importance => ?IMPORTANCE_HIGH,
                    converter => fun emqx_schema:password_converter/2,
                    validator => fun validate_cookie/1
                }
            )},
        {"process_limit",
            sc(
                range(1024, 134217727),
                #{
                    desc => ?DESC(process_limit),
                    %% Hidden so to infer from max_ports
                    importance => ?IMPORTANCE_HIDDEN,
                    'readOnly' => true
                }
            )},
        {"max_ports",
            sc(
                hoconsc:union([auto, range(1024, 134217727)]),
                #{
                    %% `mapping' is intentionally omitted: the translation
                    %% `tr_vm_args_max_ports/1' below resolves `auto' to the
                    %% per-core value and emits the final integer into
                    %% `vm_args.+Q'.
                    desc => ?DESC(max_ports),
                    default => auto,
                    importance => ?IMPORTANCE_HIGH,
                    'readOnly' => true
                }
            )},
        {"schedulers",
            sc(
                hoconsc:union([auto, pos_integer()]),
                #{
                    %% `mapping' is intentionally omitted: the translation
                    %% `tr_vm_args_schedulers/1' below resolves `auto' to the
                    %% number of logical processors available and emits the
                    %% final `N:N' string into `vm_args.+S'.
                    desc => ?DESC(schedulers),
                    default => auto,
                    importance => ?IMPORTANCE_LOW,
                    'readOnly' => true
                }
            )},
        {"dirty_io_schedulers",
            sc(
                hoconsc:union([auto, pos_integer()]),
                #{
                    %% `mapping' is intentionally omitted: the translation
                    %% `tr_vm_args_dirty_io_schedulers/1' below resolves `auto'
                    %% to a value derived from `node.schedulers' and emits the
                    %% final integer into `vm_args.+SDio'.
                    desc => ?DESC(dirty_io_schedulers),
                    default => auto,
                    importance => ?IMPORTANCE_LOW,
                    'readOnly' => true
                }
            )},
        {"dist_buffer_size",
            sc(
                range(1, 2097151),
                #{
                    mapping => "vm_args.+zdbbl",
                    desc => ?DESC(dist_buffer_size),
                    default => 8192,
                    importance => ?IMPORTANCE_LOW,
                    'readOnly' => true
                }
            )},
        {"rpc_transport",
            sc(
                hoconsc:enum([gen_rpc, dist, dist_only]),
                #{
                    desc => ?DESC(node_rpc_transport),
                    default => gen_rpc,
                    importance => ?IMPORTANCE_LOW,
                    'readOnly' => true
                }
            )},
        {"dist_listen_options",
            sc(
                binary(),
                #{
                    desc => ?DESC(dist_listen_options),
                    default => ?DEFAULT_KERNEL_INET_DIST_LISTEN_OPTIONS,
                    importance => ?IMPORTANCE_LOW,
                    'readOnly' => false
                }
            )},
        {"dist_connect_options",
            sc(
                binary(),
                #{
                    desc => ?DESC(dist_connect_options),
                    default => ?DEFAULT_KERNEL_INET_DIST_CONNECT_OPTIONS,
                    importance => ?IMPORTANCE_LOW,
                    'readOnly' => false
                }
            )},
        {"max_ets_tables",
            sc(
                pos_integer(),
                #{
                    mapping => "vm_args.+e",
                    default => 262144,
                    importance => ?IMPORTANCE_HIDDEN,
                    'readOnly' => true
                }
            )},
        {"data_dir",
            sc(
                string(),
                #{
                    required => true,
                    'readOnly' => true,
                    mapping => "emqx.data_dir",
                    %% for now, it's tricky to use a different data_dir
                    %% otherwise data paths in cluster config may differ
                    %% TODO: change configurable data file paths to relative
                    importance => ?IMPORTANCE_LOW,
                    desc => ?DESC(node_data_dir)
                }
            )},
        {"pinned_plugins",
            sc(
                hoconsc:array(binary()),
                #{
                    default => [],
                    'readOnly' => true,
                    importance => ?IMPORTANCE_MEDIUM,
                    converter => fun pinned_plugins_converter/2,
                    validator => fun emqx_plugins_utils:validate_pinned_plugins/1,
                    desc => ?DESC(node_pinned_plugins)
                }
            )},
        {"config_files",
            sc(
                hoconsc:array(string()),
                #{
                    mapping => "emqx.config_files",
                    importance => ?IMPORTANCE_HIDDEN,
                    required => false,
                    'readOnly' => true
                }
            )},
        {"global_gc_interval",
            sc(
                hoconsc:union([disabled, emqx_schema:duration()]),
                #{
                    mapping => "emqx_machine.global_gc_interval",
                    default => <<"15m">>,
                    desc => ?DESC(node_global_gc_interval),
                    importance => ?IMPORTANCE_LOW,
                    'readOnly' => true
                }
            )},
        {"secret_file_max_size",
            sc(
                emqx_schema:bytesize(),
                #{
                    mapping => "emqx_utils.secret_file_max_size",
                    default => <<"1MB">>,
                    desc => ?DESC(node_secret_file_max_size),
                    importance => ?IMPORTANCE_LOW,
                    'readOnly' => true
                }
            )},
        {"crash_dump_file",
            sc(
                string(),
                #{
                    mapping => "vm_args.-env ERL_CRASH_DUMP",
                    desc => ?DESC(node_crash_dump_file),
                    default => crash_dump_file_default(),
                    importance => ?IMPORTANCE_HIDDEN,
                    converter => fun ensure_unicode_path/2,
                    'readOnly' => true
                }
            )},
        {"trusted_certs",
            sc(
                binary(),
                #{
                    desc => ?DESC(node_trusted_certs),
                    default => ?TRUSTED_CERTS_SYSTEM_DEFAULT,
                    importance => ?IMPORTANCE_MEDIUM,
                    validator => fun validate_trusted_certs/1,
                    'readOnly' => true
                }
            )},
        {"crash_dump_seconds",
            sc(
                emqx_schema:timeout_duration_s(),
                #{
                    mapping => "vm_args.-env ERL_CRASH_DUMP_SECONDS",
                    default => <<"30s">>,
                    desc => ?DESC(node_crash_dump_seconds),
                    importance => ?IMPORTANCE_HIDDEN,
                    'readOnly' => true
                }
            )},
        {"crash_dump_bytes",
            sc(
                emqx_schema:bytesize(),
                #{
                    mapping => "vm_args.-env ERL_CRASH_DUMP_BYTES",
                    default => <<"100MB">>,
                    desc => ?DESC(node_crash_dump_bytes),
                    importance => ?IMPORTANCE_HIDDEN,
                    'readOnly' => true
                }
            )},
        {"dist_net_ticktime",
            sc(
                emqx_schema:timeout_duration_s(),
                #{
                    mapping => "vm_args.-kernel net_ticktime",
                    default => <<"60s">>,
                    'readOnly' => true,
                    importance => ?IMPORTANCE_HIDDEN,
                    desc => ?DESC(node_dist_net_ticktime)
                }
            )},
        {"dist_bind_address",
            sc(
                string(),
                #{
                    required => false,
                    'readOnly' => true,
                    importance => ?IMPORTANCE_LOW,
                    desc => ?DESC(node_dist_bind_address)
                }
            )},
        {"backtrace_depth",
            sc(
                integer(),
                #{
                    mapping => "emqx_machine.backtrace_depth",
                    default => 23,
                    'readOnly' => true,
                    importance => ?IMPORTANCE_HIDDEN,
                    desc => ?DESC(node_backtrace_depth)
                }
            )},
        {"applications",
            sc(
                emqx_schema:comma_separated_atoms(),
                #{
                    mapping => "emqx_machine.applications",
                    default => <<"">>,
                    'readOnly' => true,
                    importance => ?IMPORTANCE_HIDDEN,
                    desc => ?DESC(node_applications)
                }
            )},
        {"etc_dir",
            sc(
                string(),
                #{
                    desc => ?DESC(node_etc_dir),
                    'readOnly' => true,
                    importance => ?IMPORTANCE_HIDDEN,
                    deprecated => {since, "5.0.8"}
                }
            )},
        {"cluster_call",
            sc(
                ?R_REF("cluster_call"),
                #{
                    'readOnly' => true,
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"db_backend",
            sc(
                hoconsc:enum([mnesia, rlog]),
                #{
                    mapping => "mria.db_backend",
                    default => rlog,
                    'readOnly' => true,
                    importance => ?IMPORTANCE_HIDDEN,
                    desc => ?DESC(db_backend)
                }
            )},
        {"role",
            sc(
                hoconsc:enum(node_role_symbols()),
                #{
                    mapping => "mria.node_role",
                    default => core,
                    'readOnly' => true,
                    importance => ?IMPORTANCE_HIGH,
                    aliases => [db_role],
                    desc => ?DESC(db_role),
                    validator => fun validate_node_role/1
                }
            )},
        {"rpc_module",
            sc(
                hoconsc:enum([gen_rpc, rpc]),
                #{
                    mapping => "mria.rlog_rpc_module",
                    default => rpc,
                    'readOnly' => true,
                    importance => ?IMPORTANCE_HIDDEN,
                    desc => ?DESC(db_rpc_module)
                }
            )},
        {"tlog_push_mode",
            sc(
                hoconsc:enum([sync, async]),
                #{
                    mapping => "mria.tlog_push_mode",
                    default => async,
                    'readOnly' => true,
                    deprecated => {since, "5.2.0"},
                    importance => ?IMPORTANCE_HIDDEN,
                    desc => ?DESC(db_tlog_push_mode)
                }
            )},
        {"default_shard_transport",
            sc(
                hoconsc:enum([gen_rpc, distr]),
                #{
                    mapping => "mria.shard_transport",
                    importance => ?IMPORTANCE_HIDDEN,
                    default => distr,
                    desc => ?DESC(db_default_shard_transport)
                }
            )},
        {"shard_transports",
            sc(
                map(shard, hoconsc:enum([gen_rpc, distr])),
                #{
                    desc => ?DESC(db_shard_transports),
                    importance => ?IMPORTANCE_HIDDEN,
                    mapping => "emqx_machine.custom_shard_transports",
                    default => #{}
                }
            )},
        {"default_bootstrap_batch_size",
            sc(
                pos_integer(),
                #{
                    mapping => "mria.bootstrap_batch_size",
                    importance => ?IMPORTANCE_HIDDEN,
                    default => 500,
                    desc => ?DESC(db_default_bootstrap_batch_size)
                }
            )},
        {"broker_pool_size",
            sc(
                pos_integer(),
                #{
                    importance => ?IMPORTANCE_HIDDEN,
                    default => emqx_vm:schedulers() * 2,
                    'readOnly' => true,
                    desc => ?DESC(node_broker_pool_size)
                }
            )},
        {"generic_pool_size",
            sc(
                pos_integer(),
                #{
                    importance => ?IMPORTANCE_HIDDEN,
                    default => emqx_vm:schedulers(),
                    'readOnly' => true,
                    desc => ?DESC(node_generic_pool_size)
                }
            )},
        {"channel_cleanup_batch_size",
            sc(
                pos_integer(),
                #{
                    importance => ?IMPORTANCE_HIDDEN,
                    default => 1000,
                    desc => ?DESC(node_channel_cleanup_batch_size)
                }
            )},
        {"tls_server_session_tickets_amount",
            sc(
                pos_integer(),
                #{
                    mapping => "ssl.server_session_tickets_amount",
                    default => 1,
                    desc => ?DESC("node_tls_server_session_tickets_amount")
                }
            )},
        {"tls_server_session_ticket_lifetime",
            sc(
                range(1, 604800),
                #{
                    mapping => "ssl.server_session_ticket_lifetime",
                    default => 7200,
                    desc => ?DESC("node_tls_server_session_ticket_lifetime")
                }
            )},
        {"tls_connection_tree_owner",
            sc(
                hoconsc:enum([caller, supervisor]),
                #{
                    mapping => "ssl.connection_tree_owner",
                    default => caller,
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"tls_stateless_tickets_seed",
            sc(
                binary(),
                #{
                    default => <<>>,
                    'readOnly' => true,
                    sensitive => true,
                    desc => ?DESC("node_tls_stateless_tickets_seed"),
                    validator => fun validate_tls_stateless_tickets_seed/1
                }
            )}
    ];
fields("cluster_call") ->
    [
        {"retry_interval",
            sc(
                emqx_schema:duration(),
                #{
                    desc => ?DESC(cluster_call_retry_interval),
                    default => <<"1m">>
                }
            )},
        {"max_history",
            sc(
                range(100, 10240),
                #{
                    desc => ?DESC(cluster_call_max_history),
                    default => 1024
                }
            )},
        {"cleanup_interval",
            sc(
                emqx_schema:duration(),
                #{
                    desc => ?DESC(cluster_call_cleanup_interval),
                    default => <<"24h">>
                }
            )}
    ];
fields("rpc") ->
    [
        {"mode",
            sc(
                hoconsc:enum([sync, async]),
                #{
                    default => async,
                    desc => ?DESC(rpc_mode)
                }
            )},
        {"protocol",
            sc(
                hoconsc:enum([tcp, ssl]),
                #{
                    mapping => "gen_rpc.driver",
                    aliases => [driver],
                    default => tcp,
                    desc => ?DESC(rpc_driver)
                }
            )},
        {"async_batch_size",
            sc(
                integer(),
                #{
                    mapping => "gen_rpc.max_batch_size",
                    default => 256,
                    desc => ?DESC(rpc_async_batch_size)
                }
            )},
        {"compress_level",
            sc(
                range(0, 9),
                #{
                    mapping => "gen_rpc.compress",
                    default => 0,
                    desc => ?DESC(rpc_compress_level),
                    importance => ?IMPORTANCE_LOW
                }
            )},
        {"compress_threshold",
            sc(
                emqx_schema:bytesize(),
                #{
                    mapping => "gen_rpc.compression_threshold",
                    default => <<"1KB">>,
                    validator => fun emqx_schema:validate_non_negative_bytesize/1,
                    desc => ?DESC(rpc_compress_threshold),
                    importance => ?IMPORTANCE_LOW
                }
            )},
        {"port_discovery",
            sc(
                hoconsc:enum([manual, stateless]),
                #{
                    mapping => "gen_rpc.port_discovery",
                    default => stateless,
                    desc => ?DESC(rpc_port_discovery)
                }
            )},
        {"server_port",
            sc(
                pos_integer(),
                #{
                    aliases => [tcp_server_port, ssl_server_port],
                    default => ?DEFAULT_RPC_PORT,
                    desc => ?DESC(rpc_server_port)
                }
            )},
        {"client_num",
            sc(
                range(1, 256),
                #{
                    aliases => [tcp_client_num],
                    default => 10,
                    desc => ?DESC(rpc_client_num)
                }
            )},
        {"connect_timeout",
            sc(
                emqx_schema:duration(),
                #{
                    mapping => "gen_rpc.connect_timeout",
                    default => <<"5s">>,
                    desc => ?DESC(rpc_connect_timeout)
                }
            )},
        {"certfile",
            sc(
                string(),
                #{
                    mapping => "gen_rpc.certfile",
                    converter => fun ensure_unicode_path/2,
                    desc => ?DESC(rpc_certfile)
                }
            )},
        {"keyfile",
            sc(
                string(),
                #{
                    mapping => "gen_rpc.keyfile",
                    converter => fun ensure_unicode_path/2,
                    desc => ?DESC(rpc_keyfile)
                }
            )},
        {"cacertfile",
            sc(
                string(),
                #{
                    mapping => "gen_rpc.cacertfile",
                    converter => fun ensure_unicode_path/2,
                    desc => ?DESC(rpc_cacertfile)
                }
            )},
        {"send_timeout",
            sc(
                emqx_schema:duration(),
                #{
                    mapping => "gen_rpc.send_timeout",
                    default => <<"5s">>,
                    desc => ?DESC(rpc_send_timeout)
                }
            )},
        {"authentication_timeout",
            sc(
                emqx_schema:duration(),
                #{
                    mapping => "gen_rpc.authentication_timeout",
                    default => <<"5s">>,
                    desc => ?DESC(rpc_authentication_timeout)
                }
            )},
        {"call_receive_timeout",
            sc(
                emqx_schema:duration(),
                #{
                    mapping => "gen_rpc.call_receive_timeout",
                    default => <<"15s">>,
                    desc => ?DESC(rpc_call_receive_timeout)
                }
            )},
        {"socket_keepalive_idle",
            sc(
                emqx_schema:timeout_duration_s(),
                #{
                    mapping => "gen_rpc.socket_keepalive_idle",
                    default => <<"15m">>,
                    desc => ?DESC(rpc_socket_keepalive_idle)
                }
            )},
        {"socket_keepalive_interval",
            sc(
                emqx_schema:timeout_duration_s(),
                #{
                    mapping => "gen_rpc.socket_keepalive_interval",
                    default => <<"75s">>,
                    desc => ?DESC(rpc_socket_keepalive_interval)
                }
            )},
        {"socket_keepalive_count",
            sc(
                integer(),
                #{
                    mapping => "gen_rpc.socket_keepalive_count",
                    default => 9,
                    desc => ?DESC(rpc_socket_keepalive_count)
                }
            )},
        {"socket_sndbuf",
            sc(
                emqx_schema:bytesize(),
                #{
                    mapping => "gen_rpc.socket_sndbuf",
                    default => <<"1MB">>,
                    desc => ?DESC(rpc_socket_sndbuf)
                }
            )},
        {"socket_recbuf",
            sc(
                emqx_schema:bytesize(),
                #{
                    mapping => "gen_rpc.socket_recbuf",
                    default => <<"1MB">>,
                    desc => ?DESC(rpc_socket_recbuf)
                }
            )},
        {"socket_buffer",
            sc(
                emqx_schema:bytesize(),
                #{
                    mapping => "gen_rpc.socket_buffer",
                    %% Avoid recycling these buffers through inet_drv's buffer cache.
                    default => <<"1088KB">>,
                    desc => ?DESC(rpc_socket_buffer)
                }
            )},
        {"insecure_fallback",
            sc(
                boolean(),
                #{
                    deprecated => {since, "6.3.0"},
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"ciphers", emqx_schema:ciphers_schema(tls_all_available)},
        {"tls_versions", emqx_schema:tls_versions_schema(tls_all_available)},
        {"listen_address",
            sc(
                string(),
                #{
                    default => <<"0.0.0.0">>,
                    desc => ?DESC(rpc_listen_address),
                    importance => ?IMPORTANCE_MEDIUM
                }
            )},
        {"ipv6_only",
            sc(
                boolean(),
                #{
                    default => false,
                    mapping => "gen_rpc.ipv6_only",
                    desc => ?DESC(rpc_ipv6_only),
                    importance => ?IMPORTANCE_LOW
                }
            )}
    ];
fields("log") ->
    [
        {"console",
            sc(?R_REF("console_handler"), #{
                aliases => [console_handler],
                importance => ?IMPORTANCE_HIGH
            })},
        {"file",
            sc(
                hoconsc:union([
                    ?R_REF("log_file_handler"),
                    ?MAP(handler_name, ?R_REF("log_file_handler"))
                ]),
                #{
                    desc => ?DESC("log_file_handlers"),
                    converter => fun ensure_file_handlers/2,
                    default => #{<<"level">> => <<"warning">>},
                    aliases => [file_handlers],
                    importance => ?IMPORTANCE_HIGH
                }
            )},
        {throttling,
            sc(?R_REF("log_throttling"), #{
                desc => ?DESC("log_throttling"),
                importance => ?IMPORTANCE_MEDIUM
            })}
    ] ++ audit_log_conf();
fields("console_handler") ->
    log_handler_common_confs(console, #{});
fields("log_file_handler") ->
    [
        {"path",
            sc(
                string(),
                #{
                    desc => ?DESC("log_file_handler_file"),
                    default => <<"${EMQX_LOG_DIR}/emqx.log">>,
                    aliases => [file, to],
                    importance => ?IMPORTANCE_HIGH,
                    converter => fun log_file_path_converter/2
                }
            )},
        {"rotation_count",
            sc(
                range(1, 128),
                #{
                    aliases => [rotation],
                    default => 10,
                    converter => fun convert_rotation/2,
                    desc => ?DESC("log_rotation_count"),
                    importance => ?IMPORTANCE_MEDIUM
                }
            )},
        {"rotation_size",
            sc(
                hoconsc:union([infinity, emqx_schema:bytesize()]),
                #{
                    default => <<"50MB">>,
                    desc => ?DESC("log_file_handler_max_size"),
                    aliases => [max_size],
                    importance => ?IMPORTANCE_MEDIUM
                }
            )}
    ] ++ log_handler_common_confs(file, #{});
fields("log_audit_handler") ->
    CommonConfs = log_handler_common_confs(file, #{}),
    CommonConfs1 = lists:filter(
        fun({Key, _}) ->
            not lists:member(Key, ["level", "formatter"])
        end,
        CommonConfs
    ),
    [
        {"level",
            sc(
                log_level(),
                #{
                    default => info,
                    desc => ?DESC("audit_handler_level"),
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"path",
            sc(
                string(),
                #{
                    desc => ?DESC("audit_file_handler_path"),
                    default => <<"${EMQX_LOG_DIR}/audit.log">>,
                    importance => ?IMPORTANCE_HIGH,
                    converter => fun log_file_path_converter/2
                }
            )},
        {"rotation_count",
            sc(
                range(1, 128),
                #{
                    default => 10,
                    converter => fun convert_rotation/2,
                    desc => ?DESC("log_rotation_count"),
                    importance => ?IMPORTANCE_MEDIUM
                }
            )},
        {"rotation_size",
            sc(
                hoconsc:union([infinity, emqx_schema:bytesize()]),
                #{
                    default => <<"50MB">>,
                    desc => ?DESC("log_file_handler_max_size"),
                    importance => ?IMPORTANCE_MEDIUM
                }
            )},
        {"cache_size",
            sc(
                range(10, 30000),
                #{
                    default => 5000,
                    desc => ?DESC("audit_log_cache_size"),
                    aliases => [max_filter_size],
                    importance => ?IMPORTANCE_MEDIUM
                }
            )},
        {"ignore_high_frequency_request",
            sc(
                boolean(),
                #{
                    default => true,
                    desc => ?DESC("audit_log_ignore_high_frequency_request"),
                    importance => ?IMPORTANCE_MEDIUM
                }
            )}
    ] ++ CommonConfs1;
fields("log_overload_kill") ->
    [
        {"enable",
            sc(
                boolean(),
                #{
                    default => true,
                    importance => ?IMPORTANCE_NO_DOC,
                    desc => ?DESC("log_overload_kill_enable")
                }
            )},
        {"mem_size",
            sc(
                emqx_schema:bytesize(),
                #{
                    default => <<"30MB">>,
                    desc => ?DESC("log_overload_kill_mem_size")
                }
            )},
        {"qlen",
            sc(
                pos_integer(),
                #{
                    default => 20000,
                    desc => ?DESC("log_overload_kill_qlen")
                }
            )},
        {"restart_after",
            sc(
                hoconsc:union([emqx_schema:timeout_duration_ms(), infinity]),
                #{
                    default => <<"5s">>,
                    desc => ?DESC("log_overload_kill_restart_after")
                }
            )}
    ];
fields("log_burst_limit") ->
    [
        {"enable",
            sc(
                boolean(),
                #{
                    default => true,
                    importance => ?IMPORTANCE_NO_DOC,
                    desc => ?DESC("log_burst_limit_enable")
                }
            )},
        {"max_count",
            sc(
                pos_integer(),
                #{
                    default => 10000,
                    desc => ?DESC("log_burst_limit_max_count")
                }
            )},
        {"window_time",
            sc(
                emqx_schema:duration(),
                #{
                    default => <<"1s">>,
                    desc => ?DESC("log_burst_limit_window_time")
                }
            )}
    ];
fields("log_throttling") ->
    [
        {time_window,
            sc(
                emqx_schema:timeout_duration_s(),
                #{
                    default => <<"1m">>,
                    desc => ?DESC("log_throttling_time_window"),
                    importance => ?IMPORTANCE_MEDIUM
                }
            )},
        %% A static list of msgs used in ?SLOG_THROTTLE/2,3 macro.
        %% For internal (developer) use only.
        {msgs,
            sc(
                hoconsc:array(hoconsc:enum(?LOG_THROTTLING_MSGS)),
                #{
                    default => ?LOG_THROTTLING_MSGS,
                    importance => ?IMPORTANCE_HIDDEN
                }
            )}
    ];
fields("authorization") ->
    emqx_schema:authz_fields() ++
        emqx_authz_schema:authz_fields();
fields(durable_timers) ->
    [
        {"replay_retry_interval",
            sc(
                emqx_schema:duration_ms(),
                #{
                    default => <<"100ms">>,
                    desc => ?DESC(durable_timer_retry_interval),
                    importance => ?IMPORTANCE_HIDDEN,
                    mapping => "emqx_durable_timer.replay_retry_interval"
                }
            )},
        {"batch_size",
            sc(
                pos_integer(),
                #{
                    default => 100,
                    desc => ?DESC(durable_timer_batch_size),
                    mapping => "emqx_durable_timer.batch_size"
                }
            )}
    ];
fields(Name) ->
    schema_delegate(fields, Name).

desc("cluster") ->
    ?DESC("desc_cluster");
desc(cluster_static) ->
    ?DESC("desc_cluster_static");
desc(cluster_dns) ->
    ?DESC("desc_cluster_dns");
desc(cluster_etcd) ->
    ?DESC("desc_cluster_etcd");
desc(cluster_k8s) ->
    ?DESC("desc_cluster_k8s");
desc("node") ->
    ?DESC("desc_node");
desc("cluster_call") ->
    ?DESC("desc_cluster_call");
desc("rpc") ->
    ?DESC("desc_rpc");
desc("log") ->
    ?DESC("desc_log");
desc("console_handler") ->
    ?DESC("desc_console_handler");
desc("log_file_handler") ->
    ?DESC("desc_log_file_handler");
desc("log_rotation") ->
    ?DESC("desc_log_rotation");
desc("log_overload_kill") ->
    ?DESC("desc_log_overload_kill");
desc("log_burst_limit") ->
    ?DESC("desc_log_burst_limit");
desc("authorization") ->
    ?DESC("desc_authorization");
desc("log_throttling") ->
    ?DESC("desc_log_throttling");
desc("log_audit_handler") ->
    ?DESC("desc_audit_log_handler");
desc(durable_timers) ->
    ?DESC("desc_durable_timers");
desc(Name) ->
    schema_desc(Name).

translations() -> ["ekka", "kernel", "emqx", "gen_rpc", "prometheus", "hackney", "vm_args"].

translation("ekka") ->
    [{"cluster_discovery", fun tr_cluster_discovery/1}];
translation("kernel") ->
    [
        {"logger_level", fun emqx_config_logger:tr_level/1},
        {"logger", fun emqx_config_logger:tr_handlers/1},
        {"error_logger", fun(_) -> silent end}
    ];
translation("emqx") ->
    [
        {"config_files", fun tr_config_files/1},
        {"cluster_override_conf_file", fun tr_cluster_override_conf_file/1},
        {"local_override_conf_file", fun tr_local_override_conf_file/1},
        {"cluster_hocon_file", fun tr_cluster_hocon_file/1},
        {"trusted_certs_path", fun tr_trusted_certs_path/1}
    ];
translation("gen_rpc") ->
    [
        {"default_client_driver", fun tr_gen_rpc_default_client_driver/1},
        {"tcp_server_port", fun tr_gen_rpc_server_port/1},
        {"ssl_server_port", fun tr_gen_rpc_server_port/1},
        {"tcp_client_port", fun tr_gen_rpc_port/1},
        {"ssl_client_port", fun tr_gen_rpc_port/1},
        {"ssl_client_options", fun tr_gen_rpc_ssl_options/1},
        {"ssl_server_options", fun tr_gen_rpc_ssl_options/1},
        {"socket_ip", fun(Conf) ->
            Addr = conf_get("rpc.listen_address", Conf),
            case inet:parse_address(Addr) of
                {ok, Tuple} ->
                    Tuple;
                {error, _Reason} ->
                    throw(#{bad_ip_address => Addr})
            end
        end}
    ];
translation("prometheus") ->
    [
        {"collectors", fun(_) -> [] end}
    ];
translation("hackney") ->
    [
        {"cacertfile_path", fun tr_trusted_certs_path/1}
    ];
translation("vm_args") ->
    [
        {"+Q", fun tr_vm_args_max_ports/1},
        {"+P", fun tr_vm_args_process_limit/1},
        {"+S", fun tr_vm_args_schedulers/1},
        {"+SDio", fun tr_vm_args_dirty_io_schedulers/1},
        {"-kernel inet_dist_use_interface", fun tr_vm_args_dist_bind_address/1},
        {"-kernel inet_dist_connect_options", fun tr_kernel_inet_dist_connect_options/1},
        {"-kernel inet_dist_listen_options", fun tr_kernel_inet_dist_listen_options/1}
    ].

%% hocon drops an `undefined' value, so the key is not set.
tr_trusted_certs_path(Conf) ->
    resolve_trusted_certs(
        hocon_maps:get("node.trusted_certs", Conf, ?TRUSTED_CERTS_SYSTEM_DEFAULT)
    ).

validate_trusted_certs(Value) ->
    try resolve_trusted_certs(Value) of
        _ -> ok
    catch
        throw:Reason -> {error, Reason}
    end.

-doc """
Resolve `node.trusted_certs` to the absolute path of a CA bundle file.

`system_default` returns the first readable regular file in
`system_ca_bundle_paths/0`, or `undefined` when there is none. `file:///abs/path`
returns `/abs/path` when it is an absolute path to a readable regular file.
Any other value throws.
""".
-spec resolve_trusted_certs(binary()) -> file:filename() | undefined.
resolve_trusted_certs(Value) ->
    case Value of
        ?TRUSTED_CERTS_SYSTEM_DEFAULT ->
            first_regular_file(?MODULE:system_ca_bundle_paths());
        <<?TRUSTED_CERTS_FILE_PREFIX, Path/binary>> ->
            ensure_trusted_certs_file(unicode:characters_to_list(Path));
        _ ->
            throw(#{
                cause => "bad_trusted_certs",
                value => Value,
                expected => "system_default or file:///absolute/path"
            })
    end.

ensure_trusted_certs_file(Path) ->
    case filename:pathtype(Path) of
        absolute ->
            case filelib:is_regular(Path) of
                true -> ensure_readable(Path);
                false -> throw(#{cause => "trusted_certs_file_not_found", path => Path})
            end;
        _ ->
            throw(#{cause => "trusted_certs_path_not_absolute", path => Path})
    end.

ensure_readable(Path) ->
    case is_readable(Path) of
        ok ->
            Path;
        {error, Reason} ->
            throw(#{cause => "trusted_certs_file_not_readable", path => Path, reason => Reason})
    end.

first_regular_file([]) ->
    undefined;
first_regular_file([Path | Paths]) ->
    case filelib:is_regular(Path) andalso is_readable(Path) =:= ok of
        true -> Path;
        false -> first_regular_file(Paths)
    end.

%% Open the file, so the check uses the permissions of the user that runs EMQX.
is_readable(Path) ->
    case file:open(Path, [read, raw]) of
        {ok, Fd} -> file:close(Fd);
        {error, _} = Error -> Error
    end.

-doc """
Return the CA bundle paths that `public_key:cacerts_load/0` probes on this OS.
OTP has no API for the path, so this copies the lists in `pubkey_os_cacerts.erl`
of OTP-28.4.1 (public_key 1.20.2). Keep it in sync with OTP.

- https://github.com/erlang/otp/blob/c8fca7e34e/lib/public_key/src/pubkey_os_cacerts.erl#L69-L79
- https://github.com/erlang/otp/blob/c8fca7e34e/lib/public_key/src/pubkey_os_cacerts.erl#L220-L233
""".
-spec system_ca_bundle_paths() -> [file:filename()].
system_ca_bundle_paths() ->
    case os:type() of
        {unix, linux} ->
            [
                "/etc/ssl/certs/ca-certificates.crt",
                "/etc/pki/tls/certs/ca-bundle.crt",
                "/etc/ssl/ca-bundle.pem",
                "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
                "/etc/ssl/cert.pem"
            ];
        {unix, BSD} when
            BSD =:= openbsd; BSD =:= freebsd; BSD =:= dragonfly; BSD =:= netbsd
        ->
            [
                "/etc/ssl/cert.pem",
                "/etc/openssl/certs/cacert.pem",
                "/etc/openssl/certs/ca-certificates.crt",
                "/usr/local/share/certs/ca-root-nss.crt"
            ];
        _ ->
            []
    end.

%% Cap +S at the number of logical processors actually available to the VM.
%% BEAM's default is one scheduler per host CPU regardless of cgroup CPU set,
%% so a 20-core host running emqx in a `--cpuset-cpus=0-7' container would
%% otherwise spawn 20 scheduler OS threads where only 8 can run in parallel,
%% wasting ~MB-per-scheduler of stack/heap overhead with no throughput gain.
%% `logical_processors_available' reflects sched_getaffinity (and therefore
%% the cgroup) on Linux; falls back to the static `logical_processors' count
%% on platforms where the runtime can't determine availability.
%% A CPU quota (`--cpus', k8s CPU limits) further caps the count: BEAM puts
%% only the quota online when `+S' is not given, and an explicit `+S' turns
%% that off.
%% A user-specified `node.schedulers' overrides the auto-detected value.
tr_vm_args_schedulers(Conf) ->
    N = resolve_schedulers(conf_get("node.schedulers", Conf, auto)),
    integer_to_list(N) ++ ":" ++ integer_to_list(N).

resolve_schedulers(auto) ->
    Available =
        case erlang:system_info(logical_processors_available) of
            X when is_integer(X), X >= 1 -> X;
            _ -> erlang:system_info(logical_processors)
        end,
    auto_schedulers(Available, erlang:system_info(cpu_quota));
resolve_schedulers(N) when is_integer(N), N >= 1 ->
    N.

-doc """
Return the scheduler count for `node.schedulers = auto`.
`Quota` is the value of `erlang:system_info(cpu_quota)`.
""".
auto_schedulers(Available, Quota) when is_integer(Quota), Quota >= 1 ->
    min(Available, Quota);
auto_schedulers(Available, _Quota) ->
    Available.

%% `vm.args.cloud' used to hardcode `+SDio 8' unconditionally -- fine for the
%% multi-core host the "cloud" defaults were sized for, but on a small
%% cgroup (e.g. 2 vCPUs, where `node.schedulers' auto-resolves to 2) it
%% spawns 8 dirty I/O scheduler OS threads regardless, each with its own
%% stack/heap overhead, the same waste `tr_vm_args_schedulers/1' already
%% avoids for regular schedulers.
tr_vm_args_dirty_io_schedulers(Conf) ->
    N = resolve_dirty_io_schedulers(conf_get("node.dirty_io_schedulers", Conf, auto), Conf),
    integer_to_list(N).

resolve_dirty_io_schedulers(auto, Conf) ->
    case resolve_schedulers(conf_get("node.schedulers", Conf, auto)) of
        Schedulers when Schedulers > 2 -> ?DEFAULT_DIRTY_IO_SCHEDULERS;
        _ -> ?MIN_DIRTY_IO_SCHEDULERS
    end;
resolve_dirty_io_schedulers(N, _Conf) when is_integer(N), N >= 1 ->
    N.

tr_vm_args_max_ports(Conf) ->
    resolve_max_ports(conf_get("node.max_ports", Conf, auto)).

%% `+P' is normally derived from `+Q' (max_ports) so users don't have to
%% think about it. The hidden `node.process_limit' override is honored only
%% when it's strictly larger than the derived value -- a smaller user value
%% would silently cap the process table below what max_ports already promises.
tr_vm_args_process_limit(Conf) ->
    MaxPorts = resolve_max_ports(conf_get("node.max_ports", Conf, auto)),
    Derived = ?PROCESS_LIMIT_RATIO * MaxPorts,
    case conf_get("node.process_limit", Conf, undefined) of
        N when is_integer(N), N > Derived -> N;
        _ -> Derived
    end.

%% Resolve `node.max_ports' to an integer suitable for `+Q'.
%% `auto' -> per-core formula clamped at ?MAX_PORTS_CORES_CLAMP cores;
%% above the clamp (or when the runtime cannot report a CPU count) we use
%% ?DEFAULT_MAX_PORTS so very large hosts keep the historical default.
resolve_max_ports(auto) ->
    case erlang:system_info(logical_processors_available) of
        Cores when is_integer(Cores), Cores >= 1, Cores =< ?MAX_PORTS_CORES_CLAMP ->
            Cores * ?MAX_PORTS_PER_CORE;
        _ ->
            ?DEFAULT_MAX_PORTS
    end;
resolve_max_ports(N) when is_integer(N) ->
    N.

tr_vm_args_dist_bind_address(Conf) ->
    %% Try accessing via node first (like max_ports does)
    %% If that doesn't work, try emqx since node has translate_to => ["emqx"]
    case conf_get("node.dist_bind_address", Conf, undefined) of
        undefined ->
            case conf_get("emqx.dist_bind_address", Conf, undefined) of
                undefined ->
                    undefined;
                Addr when is_binary(Addr) ->
                    tr_vm_args_dist_bind_address_parse(binary_to_list(Addr));
                Addr when is_list(Addr) ->
                    tr_vm_args_dist_bind_address_parse(Addr);
                Addr ->
                    throw(#{bad_ip_address => Addr, cause => "not_a_string"})
            end;
        Addr when is_binary(Addr) ->
            tr_vm_args_dist_bind_address_parse(binary_to_list(Addr));
        Addr when is_list(Addr) ->
            tr_vm_args_dist_bind_address_parse(Addr);
        Addr ->
            throw(#{bad_ip_address => Addr, cause => "not_a_string"})
    end.

tr_vm_args_dist_bind_address_parse(Addr) ->
    case inet:parse_address(Addr) of
        {ok, Tuple} ->
            %% Convert tuple to atom string representation for VM args
            %% Erlang's inet_dist_use_interface in VM args expects an atom representation
            lists:flatten(io_lib:format("~0p", [Tuple]));
        {error, Reason} ->
            throw(#{
                bad_ip_address => Addr,
                cause => Reason
            })
    end.

tr_kernel_inet_dist_connect_options(Conf) ->
    Val = conf_get("node.dist_connect_options", Conf, [?DEFAULT_KERNEL_INET_DIST_CONNECT_OPTIONS]),
    lists:flatten(io_lib:format("~0p", [Val])).

tr_kernel_inet_dist_listen_options(Conf) ->
    Val = conf_get("node.dist_listen_options", Conf, [?DEFAULT_KERNEL_INET_DIST_CONNECT_OPTIONS]),
    lists:flatten(io_lib:format("~0p", [Val])).

tr_gen_rpc_default_client_driver(Conf) ->
    conf_get("rpc.protocol", Conf).

tr_gen_rpc_port(Conf) ->
    conf_get("rpc.server_port", Conf).

%% With `node.rpc_transport = dist_only', gen_rpc does not listen.
tr_gen_rpc_server_port(Conf) ->
    case conf_get("node.rpc_transport", Conf, gen_rpc) of
        dist_only -> false;
        _ -> tr_gen_rpc_port(Conf)
    end.

tr_gen_rpc_ssl_options(Conf) ->
    Ciphers = conf_get("rpc.ciphers", Conf),
    Versions = conf_get("rpc.tls_versions", Conf),
    [{ciphers, Ciphers}, {versions, Versions}].

tr_config_files(_Conf) ->
    case os:getenv("EMQX_ETC_DIR") of
        false ->
            %% testing, or running emqx app as deps
            [filename:join([code:lib_dir(emqx), "etc", "emqx.conf"])];
        Dir ->
            [filename:join([Dir, "emqx.conf"])]
    end.

tr_cluster_override_conf_file(Conf) ->
    tr_conf_file(Conf, "cluster-override.conf").

tr_local_override_conf_file(Conf) ->
    tr_conf_file(Conf, "local-override.conf").

tr_cluster_hocon_file(Conf) ->
    tr_conf_file(Conf, "cluster.hocon").

tr_conf_file(Conf, Filename) ->
    DataDir = conf_get("node.data_dir", Conf),
    %% assert, this config is not nullable
    [_ | _] = DataDir,
    filename:join([DataDir, "configs", Filename]).

audit_log_conf() ->
    [
        {"audit",
            sc(
                ?R_REF("log_audit_handler"),
                #{
                    desc => ?DESC("log_audit_handler"),
                    importance => ?IMPORTANCE_HIGH,
                    default => #{<<"enable">> => false, <<"level">> => <<"info">>}
                }
            )}
    ].

tr_cluster_discovery(Conf) ->
    Strategy = conf_get("cluster.discovery_strategy", Conf),
    {Strategy, filter(cluster_options(Strategy, Conf))}.

log_handler_common_confs(Handler, Default) ->
    %% We rarely support dynamic defaults like this.
    %% For this one, we have build-time default the same as runtime default so it's less tricky
    %% Build time default: "" (which is the same as "file")
    %% Runtime default: "file" (because .service file sets EMQX_DEFAULT_LOG_HANDLER to "file")
    EnableValues =
        case Handler of
            console -> ["console", "both"];
            file -> ["file", "both", "", false]
        end,
    EnvValue = os:getenv("EMQX_DEFAULT_LOG_HANDLER"),
    Enable = lists:member(EnvValue, EnableValues),
    LevelDesc = maps:get(level_desc, Default, "common_handler_level"),
    EnableImportance =
        case Enable of
            true -> ?IMPORTANCE_NO_DOC;
            false -> ?IMPORTANCE_MEDIUM
        end,
    [
        {"level",
            sc(
                log_level(),
                #{
                    default => maps:get(level, Default, warning),
                    desc => ?DESC(LevelDesc),
                    importance => ?IMPORTANCE_HIGH
                }
            )},
        {"enable",
            sc(
                boolean(),
                #{
                    default => Enable,
                    desc => ?DESC("common_handler_enable"),
                    importance => EnableImportance
                }
            )},
        {"formatter",
            sc(
                hoconsc:enum([text, json]),
                #{
                    aliases => [format],
                    default => maps:get(formatter, Default, text),
                    desc => ?DESC("common_handler_formatter"),
                    importance => ?IMPORTANCE_MEDIUM
                }
            )},
        {"timestamp_format",
            sc(
                hoconsc:enum([auto, epoch, rfc3339]),
                #{
                    default => auto,
                    desc => ?DESC("common_handler_timestamp_format"),
                    importance => ?IMPORTANCE_MEDIUM
                }
            )},
        {"time_offset",
            sc(
                string(),
                #{
                    default => <<"system">>,
                    desc => ?DESC("common_handler_time_offset"),
                    validator => fun validate_time_offset/1,
                    importance => ?IMPORTANCE_LOW
                }
            )},
        {"chars_limit",
            sc(
                hoconsc:union([unlimited, range(100, inf)]),
                #{
                    default => unlimited,
                    desc => ?DESC("common_handler_chars_limit"),
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"single_line",
            sc(
                boolean(),
                #{
                    default => true,
                    desc => ?DESC("common_handler_single_line"),
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"sync_mode_qlen",
            sc(
                non_neg_integer(),
                #{
                    default => 100,
                    desc => ?DESC("common_handler_sync_mode_qlen"),
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"drop_mode_qlen",
            sc(
                pos_integer(),
                #{
                    default => 3000,
                    desc => ?DESC("common_handler_drop_mode_qlen"),
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"flush_qlen",
            sc(
                pos_integer(),
                #{
                    default => 8000,
                    desc => ?DESC("common_handler_flush_qlen"),
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"overload_kill", sc(?R_REF("log_overload_kill"), #{importance => ?IMPORTANCE_HIDDEN})},
        {"burst_limit", sc(?R_REF("log_burst_limit"), #{importance => ?IMPORTANCE_HIDDEN})},
        {"supervisor_reports",
            sc(
                hoconsc:enum([error, progress]),
                #{
                    default => error,
                    desc => ?DESC("common_handler_supervisor_reports"),
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"max_depth",
            sc(
                hoconsc:union([unlimited, non_neg_integer()]),
                #{
                    default => 100,
                    desc => ?DESC("common_handler_max_depth"),
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"with_mfa",
            sc(
                boolean(),
                #{
                    default => false,
                    desc => <<"Recording MFA and line in the log(usefully).">>,
                    importance => ?IMPORTANCE_HIDDEN
                }
            )},
        {"payload_encode",
            sc(hoconsc:enum([hex, text, hidden]), #{
                default => text,
                desc => ?DESC(emqx_schema, fields_trace_payload_encode)
            })}
    ].

crash_dump_file_default() ->
    File = "erl_crash." ++ emqx_utils_calendar:now_time(second) ++ ".dump",
    LogDir =
        case os:getenv("EMQX_LOG_DIR") of
            false ->
                %% testing, or running emqx app as deps
                "log";
            Dir ->
                Dir
        end,
    unicode:characters_to_binary(filename:join([LogDir, File]), utf8).

%% utils
-spec conf_get(string() | [string()], hocon:config()) -> term().
conf_get(Key, Conf) -> emqx_schema:conf_get(Key, Conf).

conf_get(Key, Conf, Default) -> emqx_schema:conf_get(Key, Conf, Default).

filter(Opts) ->
    [{K, V} || {K, V} <- Opts, V =/= undefined].

%% @private return a list of keys in a parent field
-spec keys(string(), hocon:config()) -> [string()].
keys(Parent, Conf) ->
    [binary_to_list(B) || B <- maps:keys(conf_get(Parent, Conf, #{}))].

%% types

sc(Type, Meta) -> hoconsc:mk(Type, Meta).

map(Name, Type) -> hoconsc:map(Name, Type).

cluster_options(static, Conf) ->
    [{seeds, conf_get("cluster.static.seeds", Conf, [])}];
cluster_options(dns, Conf) ->
    [
        {name, conf_get("cluster.dns.name", Conf)},
        {type, conf_get("cluster.dns.record_type", Conf)}
    ];
cluster_options(etcd, Conf) ->
    Namespace = "cluster.etcd.ssl_options",
    SslOpts = fun(C) ->
        Options = keys(Namespace, C),
        lists:map(fun(Key) -> {to_atom(Key), conf_get([Namespace, Key], Conf)} end, Options)
    end,
    [
        {server, conf_get("cluster.etcd.server", Conf)},
        {prefix, conf_get("cluster.etcd.prefix", Conf, "emqxcl")},
        {node_ttl, conf_get("cluster.etcd.node_ttl", Conf, 60)},
        {ssl_options, filter(SslOpts(Conf))}
    ];
cluster_options(k8s, Conf) ->
    [
        {apiserver, conf_get("cluster.k8s.apiserver", Conf)},
        {service_name, conf_get("cluster.k8s.service_name", Conf)},
        {address_type, conf_get("cluster.k8s.address_type", Conf, ip)},
        {namespace, conf_get("cluster.k8s.namespace", Conf)},
        {suffix, conf_get("cluster.k8s.suffix", Conf, "")}
    ];
cluster_options(manual, _Conf) ->
    [];
cluster_options(singleton, _Conf) ->
    [].

to_atom(Atom) when is_atom(Atom) ->
    Atom;
to_atom(Str) when is_list(Str) ->
    list_to_atom(Str);
to_atom(Bin) when is_binary(Bin) ->
    binary_to_atom(Bin, utf8).

roots(Module) ->
    lists:map(fun({_BinName, Root}) -> Root end, hocon_schema:roots(Module)).

%% Like authentication schema, authorization schema is incomplete in emqx_schema
%% module, this function replaces the root field 'authorization' with a new schema
emqx_schema_high_prio_roots() ->
    Roots = emqx_schema:roots(high),
    Authz =
        {authorization,
            sc(
                ?R_REF("authorization"),
                #{
                    desc => ?DESC("authorization"),
                    importance => ?IMPORTANCE_HIGH
                }
            )},
    lists:keyreplace(authorization, 1, Roots, Authz).

validate_time_offset(Offset) ->
    ValidTimeOffset = "^([\\-\\+][0-1][0-9]:[0-6][0-9]|system|utc)$",
    Error =
        "Invalid time offset, should be of format: +[hh]:[mm], "
        "i.e. +08:00 or -02:00",
    validator_string_re(Offset, ValidTimeOffset, Error).

validator_string_re(Val, RE, Error) ->
    try re:run(Val, RE) of
        nomatch -> {error, Error};
        _ -> ok
    catch
        _:_ -> {error, Error}
    end.

node_array() ->
    hoconsc:union([emqx_schema:comma_separated_atoms(), hoconsc:array(atom())]).

-doc """
Normalize `node.pinned_plugins` to a list of name-vsn binaries.

The value is either a comma-separated string or an array of strings. Spaces
around each entry are trimmed, and empty entries are dropped.
""".
pinned_plugins_converter(undefined, _Opts) ->
    undefined;
pinned_plugins_converter(Str, Opts) when is_binary(Str) ->
    pinned_plugins_converter(binary:split(Str, <<",">>, [global]), Opts);
pinned_plugins_converter(List, _Opts) when is_list(List) ->
    Trimmed = [trim_pinned_plugin(Item) || Item <- List],
    [Item || Item <- Trimmed, Item =/= <<>>];
pinned_plugins_converter(Other, _Opts) ->
    Other.

trim_pinned_plugin(Item) when is_binary(Item) ->
    string:trim(Item, both, " \t");
trim_pinned_plugin(Item) ->
    Item.

ensure_file_handlers(Conf, _Opts) ->
    FileFields = lists:flatmap(
        fun({F, Schema}) ->
            Alias = [atom_to_binary(A) || A <- maps:get(aliases, Schema, [])],
            [list_to_binary(F) | Alias]
        end,
        fields("log_file_handler")
    ),
    HandlersWithoutName = maps:with(FileFields, Conf),
    HandlersWithName = maps:without(FileFields, Conf),
    %% Make sure the handler with name is high priority than the handler without name
    emqx_utils_maps:deep_merge(#{<<"default">> => HandlersWithoutName}, HandlersWithName).

convert_rotation(undefined, _Opts) -> undefined;
convert_rotation(#{} = Rotation, _Opts) -> maps:get(<<"count">>, Rotation, 10);
convert_rotation(Count, _Opts) when is_integer(Count) -> Count;
convert_rotation(Count, _Opts) -> throw({"bad_rotation", Count}).

log_file_path_converter(Path, Opts) ->
    Fixed = fix_bad_log_path(Path),
    ensure_unicode_path(Fixed, Opts).

%% Prior to 5.8.3, the log file paths are resolved by scehma module
%% and the interpolated paths (absolute paths) are exported.
%% When exported from docker but import to a non-docker environment,
%% the absolute paths are not valid anymore.
%% Here we try to fix non-existing log dir with default log dir.
fix_bad_log_path(Bin) when is_binary(Bin) ->
    try
        List = [_ | _] = unicode:characters_to_list(Bin, utf8),
        Fixed = fix_bad_log_path(List),
        unicode:characters_to_binary(Fixed, utf8)
    catch
        _:_ ->
            %% defer validation to ensure_unicode_path
            Bin
    end;
fix_bad_log_path(Path) when is_list(Path) ->
    Dir = filename:dirname(Path),
    Name = filename:basename(Path),
    maybe_subst_log_dir(Dir, Name);
fix_bad_log_path(Path) ->
    %% defer validation to ensure_unicode_path
    Path.

%% Substitute the log dir with environment variable EMQX_LOG_DIR
%% when possible
maybe_subst_log_dir("${" ++ _ = Dir, Name) ->
    %% the original path is already using environment variable
    filename:join([Dir, Name]);
maybe_subst_log_dir(Dir, Name) ->
    Env = os:getenv("EMQX_LOG_DIR"),
    IsEnvSet = (Env =/= false andalso Env =/= ""),
    case Env =:= Dir of
        true ->
            %% the path is the same as the environment variable
            %% substitute it with the environment variable
            filename:join(["${EMQX_LOG_DIR}", Name]);
        false ->
            case filelib:is_dir(Dir) of
                true ->
                    %% the path exists, keep it
                    filename:join(Dir, Name);
                false when IsEnvSet ->
                    %% the path does not exist, but the environment variable is set
                    %% substitute it with the environment variable
                    filename:join(["${EMQX_LOG_DIR}", Name]);
                false ->
                    %% the path does not exist, and the environment variable is not set
                    %% keep it
                    filename:join(Dir, Name)
            end
    end.

ensure_unicode_path(Path, Opts) ->
    emqx_schema:ensure_unicode_path(Path, Opts).

log_level() ->
    hoconsc:enum([debug, info, notice, warning, error, critical, alert, emergency, all]).

validate_cluster_strategy(#{<<"node">> := _, <<"cluster">> := _} = Conf) ->
    Name = hocon_maps:get("node.name", Conf),
    [_Prefix, Host] = re:split(Name, "@", [{return, list}, unicode]),
    Strategy = hocon_maps:get("cluster.discovery_strategy", Conf),
    Type = hocon_maps:get("cluster.dns.record_type", Conf),
    validate_dns_cluster_strategy(Strategy, Type, Host);
validate_cluster_strategy(_) ->
    true.

validate_dns_cluster_strategy(dns, srv, _Host) ->
    ok;
validate_dns_cluster_strategy(dns, Type, Host) ->
    case is_ip_addr(unicode:characters_to_list(Host), Type) of
        true ->
            ok;
        false ->
            throw(#{
                explain =>
                    "Node name must be of name@IP format "
                    "for DNS cluster discovery strategy with '" ++ atom_to_list(Type) ++
                    "' record type.",
                domain => unicode:characters_to_list(Host)
            })
    end;
validate_dns_cluster_strategy(_Other, _Type, _Name) ->
    true.

is_ip_addr(Host, Type) ->
    case inet:parse_address(Host) of
        {ok, IP} ->
            AddrType = address_type(IP),
            case
                (AddrType =:= ipv4 andalso Type =:= a) orelse
                    (AddrType =:= ipv6 andalso Type =:= aaaa)
            of
                true ->
                    true;
                false ->
                    throw(#{
                        explain => "Node name address " ++ atom_to_list(AddrType) ++
                            " is incompatible with DNS record type " ++ atom_to_list(Type),
                        record_type => Type,
                        address_type => address_type(IP)
                    })
            end;
        _ ->
            false
    end.

address_type(IP) when tuple_size(IP) =:= 4 -> ipv4;
address_type(IP) when tuple_size(IP) =:= 8 -> ipv6.

node_role_symbols() ->
    [core, replicant] ++ emqx_schema_hooks:list_injection_point('node.role').

validate_node_role(Role) ->
    Allowed = node_role_symbols(),
    case lists:member(Role, Allowed) of
        true ->
            ok;
        false when Role =:= replicant ->
            throw("Node role 'replicant' is only allowed in Enterprise edition since 5.8.0");
        false ->
            throw("Invalid node role: " ++ atom_to_list(Role))
    end.

validate_tls_stateless_tickets_seed(<<>>) ->
    ok;
validate_tls_stateless_tickets_seed(Seed) when is_binary(Seed) ->
    case byte_size(Seed) >= 16 of
        true ->
            ok;
        false ->
            {error,
                "tls_stateless_tickets_seed must be at least 16 bytes, got " ++
                    integer_to_list(byte_size(Seed)) ++ " bytes"}
    end;
validate_tls_stateless_tickets_seed(_) ->
    {error, "tls_stateless_tickets_seed must be a string value"}.

validate_cookie("") ->
    throw("Cookie must be non-empty string");
validate_cookie(Cookie) when is_list(Cookie) ->
    case length(Cookie) > 255 of
        true ->
            throw("Cookie cannot be more than 255 bytes");
        false ->
            validate_cookie_chars(Cookie)
    end.

%% There is technically no such limit for 'erl' command,
%% but hard to handle these chars in bash for commands 'ctl', 'remote' etc.,
%% so, why not be nice, don't use them at all.
validate_cookie_chars(Cookie) ->
    InvalidChars = [$\\, $', $", $\s],
    case find_invalid_cookie_char(Cookie, InvalidChars) of
        ok ->
            ok;
        {error, Char} ->
            throw("Cookie cannot contain character: " ++ describe_char(Char))
    end.

find_invalid_cookie_char([], _InvalidChars) ->
    ok;
find_invalid_cookie_char([Char | Rest], InvalidChars) ->
    case lists:member(Char, InvalidChars) of
        true ->
            {error, Char};
        false ->
            find_invalid_cookie_char(Rest, InvalidChars)
    end.

describe_char($\\) -> "backslash (\\)";
describe_char($') -> "single quote (')";
describe_char($") -> "double quote (\")";
describe_char($\s) -> "space".
