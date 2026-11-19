%%--------------------------------------------------------------------
%% Copyright (c) 2020-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_connector_resource).

-include("../../emqx_bridge/include/emqx_bridge_resource.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("emqx_resource/include/emqx_resource.hrl").
-include_lib("emqx_resource/include/emqx_resource_id.hrl").
-include("emqx_connector.hrl").
-include_lib("emqx/include/emqx_config.hrl").

%% For the existing `binary_to_atom/2` call in this module.
-elvis([{elvis_style, no_common_caveats_call, disable}]).

-export([
    connector_to_resource_type/1,
    resource_id/3,
    connector_id/2,
    parse_connector_id/1,
    parse_connector_id/2,
    connector_hookpoint/1,
    connector_hookpoint_to_connector_id/1
]).

-export([
    create/5,
    create_dry_run/3,
    create_dry_run/4,
    check_secret_files/3,
    deny_secret_files/3,
    recreate/5,
    remove/3,
    restart/3,
    start/2,
    start/3,
    stop/3,
    update/5,
    get_channels/3
]).

-export([parse_url/1]).

%% Deprecated RPC target (`emqx_connector_proto_v1`).
-deprecated({start, 2, "use start/3 instead"}).

-define(PROBE_ID_SEP, $_).

%% Some connectors (e.g., Kafka producer/wolff) have some timeouts of 5 s when tearing
%% down unresponsive processes.
-define(STOP_TIMEOUT, 10_000).

-define(NAMESPACED_SECRET_FILE_HINT, <<
    "A connector, an action or a source in a namespace cannot use a 'file://' secret. "
    "Set the value directly."
>>).

-callback connector_config(ParsedConfig, Context) ->
    ParsedConfig
when
    ParsedConfig :: #{atom() => any()}, Context :: #{atom() => any()}.
-optional_callbacks([connector_config/2]).

connector_to_resource_type(ConnectorType) ->
    try
        emqx_connector_info:resource_callback_module(ConnectorType)
    catch
        _:_ ->
            error({unknown_connector_type, ConnectorType})
    end.

connector_impl_module(ConnectorType) when is_binary(ConnectorType) ->
    connector_impl_module(binary_to_atom(ConnectorType, utf8));
connector_impl_module(ConnectorType) ->
    emqx_connector_info:config_transform_module(ConnectorType).

resource_id(Namespace, ConnectorType0, ConnectorName0) ->
    ConnectorType = bin(ConnectorType0),
    ConnectorName = bin(ConnectorName0),
    case is_binary(Namespace) of
        true ->
            iolist_to_binary(
                lists:join(?RES_SEP, ?NAMESPACED_CONNECTOR(Namespace, ConnectorType, ConnectorName))
            );
        false ->
            iolist_to_binary(
                lists:join(?RES_SEP, ?NON_NAMESPACED_CONNECTOR(ConnectorType, ConnectorName))
            )
    end.

connector_id(ConnectorType, ConnectorName) ->
    Name = bin(ConnectorName),
    Type = bin(ConnectorType),
    <<Type/binary, ":", Name/binary>>.

parse_connector_id(ConnectorId) ->
    parse_connector_id(ConnectorId, #{atom_name => true}).

-spec parse_connector_id(binary() | atom(), #{atom_name => boolean()}) ->
    #{type := atom(), name := atom() | binary(), namespace := ?global_ns | binary()}.
parse_connector_id(<<?NS_SEG_PREFIX_STR, NSConnectorId/binary>>, Opts) ->
    case binary:split(NSConnectorId, ?RES_SEP) of
        [Namespace, ConnectorId] when size(Namespace) > 0 ->
            Parsed = parse_connector_id(ConnectorId, Opts),
            Parsed#{namespace => Namespace};
        _ ->
            throw(#{
                kind => validation_error,
                reason => <<"Invalid connector id: bad namespace tag">>
            })
    end;
parse_connector_id(<<?CONN_SEG_PREFIX_STR, ConnectorId/binary>>, Opts) ->
    parse_connector_id(ConnectorId, Opts);
parse_connector_id(?PROBE_ID_MATCH(Suffix), Opts) ->
    <<?PROBE_ID_SEP, ConnectorId/binary>> = Suffix,
    parse_connector_id(ConnectorId, Opts);
parse_connector_id(ConnectorId, Opts) ->
    {Type, Name} = emqx_resource:parse_resource_id(ConnectorId, Opts),
    #{type => Type, name => Name, namespace => ?global_ns}.

connector_hookpoint(ConnectorId) ->
    <<"$connectors/", (bin(ConnectorId))/binary>>.

connector_hookpoint_to_connector_id(?BRIDGE_HOOKPOINT(ConnectorId)) ->
    {ok, ConnectorId};
connector_hookpoint_to_connector_id(_) ->
    {error, bad_connector_hookpoint}.

restart(Namespace, Type, Name) ->
    ConnResId = resource_id(Namespace, Type, Name),
    emqx_resource:restart(ConnResId).

stop(Namespace, Type, Name) ->
    ConnResId = resource_id(Namespace, Type, Name),
    emqx_resource:stop(ConnResId, ?STOP_TIMEOUT).

%% Deprecated RPC target (`emqx_connector_proto_v1`).
start(Type, Name) ->
    start(?global_ns, Type, Name).

start(Namespace, Type, Name) ->
    ConnResId = resource_id(Namespace, Type, Name),
    emqx_resource:start(ConnResId).

create(Namespace, Type, Name, Conf0, Opts) ->
    ?SLOG(info, #{
        msg => "create connector",
        type => Type,
        name => Name,
        namespace => Namespace,
        config => redact(Conf0, Type)
    }),
    TypeBin = bin(Type),
    ResourceId = resource_id(Namespace, Type, Name),
    Conf1 = deny_secret_files(Namespace, log_meta(TypeBin, Name), Conf0),
    Conf = Conf1#{connector_type => TypeBin, connector_name => Name},
    _ = emqx_alarm:ensure_deactivated(ResourceId),
    {ok, _Data} = emqx_resource:create_local(
        ResourceId,
        ?CONNECTOR_RESOURCE_GROUP,
        ?MODULE:connector_to_resource_type(Type),
        parse_confs(TypeBin, Name, Conf),
        parse_opts(Conf, Opts)
    ),
    ok.

update(Namespace, Type, Name, {OldConf, Conf0}, Opts) ->
    %% TODO: sometimes its not necessary to restart the connector connection.
    %%
    %% - if the connection related configs like `servers` is updated, we should restart/start
    %% or stop connectors according to the change.
    %% - if the connection related configs are not update, only non-connection configs like
    %% the `method` or `headers` of a WebHook is changed, then the connector can be updated
    %% without restarting the connector.
    %%
    Conf = Conf0#{connector_type => bin(Type), connector_name => bin(Name)},
    case emqx_utils_maps:if_only_to_toggle_enable(OldConf, Conf0) of
        false ->
            ?SLOG(info, #{
                msg => "update connector",
                type => Type,
                name => Name,
                namespace => Namespace,
                config => redact(Conf, Type)
            }),
            case recreate(Namespace, Type, Name, Conf, Opts) of
                {ok, _} ->
                    ok;
                {error, not_found} ->
                    ?SLOG(warning, #{
                        msg => "updating_a_non_existing_connector",
                        type => Type,
                        name => Name,
                        namespace => Namespace,
                        config => redact(Conf, Type)
                    }),
                    create(Namespace, Type, Name, Conf, Opts);
                {error, Reason} ->
                    {error, {update_connector_failed, Reason}}
            end;
        true ->
            %% we don't need to recreate the connector if this config change is only to
            %% toggle the config 'connector.{type}.{name}.enable'
            _ =
                case maps:get(enable, Conf, true) of
                    true ->
                        restart(Namespace, Type, Name);
                    false ->
                        stop(Namespace, Type, Name)
                end,
            ok
    end.

get_channels(Namespace, Type, Name) ->
    ConnResId = resource_id(Namespace, Type, Name),
    emqx_resource:get_channels(ConnResId).

recreate(Namespace, Type, Name, Conf0, Opts) ->
    TypeBin = bin(Type),
    Conf = deny_secret_files(Namespace, log_meta(TypeBin, Name), Conf0),
    emqx_resource:recreate_local(
        resource_id(Namespace, Type, Name),
        ?MODULE:connector_to_resource_type(Type),
        parse_confs(TypeBin, Name, Conf),
        parse_opts(Conf, Opts)
    ).

create_dry_run(Namespace, Type, Conf) ->
    create_dry_run(Namespace, Type, Conf, fun(_) -> ok end).

create_dry_run(Namespace, Type, Conf0, Callback) ->
    %% Already type checked, no need to catch errors
    TypeBin = bin(Type),
    TypeAtom = safe_atom(Type),
    %% We use a fixed name here to avoid creating an atom
    %% to avoid potential race condition, the resource id should be unique
    Prefix = ?PROBE_ID_NEW(),
    TmpName = iolist_to_binary([Prefix, ?PROBE_ID_SEP, TypeBin, $:, "dryrun"]),
    TmpPath = emqx_utils:safe_filename(TmpName),
    Conf1 = maps:without([<<"name">>], Conf0),
    RawConf = #{<<"connectors">> => #{TypeBin => #{<<"temp_name">> => Conf1}}},
    try
        CheckOpts = emqx_schema_secret:validator_opts(Namespace),
        CheckedConf1 =
            hocon_tconf:check_plain(
                emqx_connector_schema,
                RawConf,
                CheckOpts#{atom_key => true, required => false}
            ),
        CheckedConf2 = get_temp_conf(TypeAtom, CheckedConf1),
        CheckedConf = CheckedConf2#{connector_type => TypeBin, connector_name => TmpName},
        maybe
            ok ?= check_secret_files(Namespace, log_meta(TypeBin, TmpName), CheckedConf2),
            {ok, ConfNew} ?= emqx_connector_ssl:convert_certs(TmpPath, CheckedConf),
            ParseConf = parse_confs(bin(Type), TmpName, ConfNew),
            emqx_resource:create_dry_run_local(
                TmpName, ?MODULE:connector_to_resource_type(Type), ParseConf, Callback
            )
        end
    catch
        %% validation errors
        throw:Reason1 ->
            {error, Reason1}
    after
        _ = file:del_dir_r(emqx_tls_lib:pem_dir(TmpPath))
    end.

log_meta(Type, Name) ->
    #{config_root => connectors, type => Type, name => Name}.

-doc """
Check the `file://` secrets in the config of a dry run.

A dry run has a caller that waits for the result. So it fails with an error when a
secret in `Conf` cannot read its file, instead of running with an empty secret. An
error log names the files and the alarm is raised, as outside of a dry run.

- In a namespace, no `file://` secret is allowed.
- In the global namespace, the secret loader decides which files can be read.
""".
-spec check_secret_files(?global_ns | binary(), map(), map()) -> ok | {error, binary()}.
check_secret_files(Namespace, LogMeta, Conf) ->
    case emqx_schema_secret:file_sources(Conf) of
        [] ->
            ok;
        Sources when is_binary(Namespace) ->
            log_namespaced_secret_files(Namespace, LogMeta, Sources),
            {error, ?NAMESPACED_SECRET_FILE_HINT};
        Sources when Namespace =:= ?global_ns ->
            Denied = [
                Report
             || Source <- Sources,
                {error, Report} <- [emqx_secret_loader:check({file, Source})]
            ],
            lists:foreach(
                fun(Report) ->
                    ?SLOG(error, maps:merge(LogMeta, Report#{msg => "secret_file_read_denied"}))
                end,
                Denied
            ),
            case Denied of
                [] ->
                    ok;
                _ ->
                    emqx_secret_loader:raise_denied_alarm(),
                    {error, denied_message(Denied)}
            end
    end.

denied_message(Denied) ->
    iolist_to_binary(
        lists:join(<<" ">>, [
            <<"The 'file://' secret cannot read '", Path/binary, "'. ", Hint/binary>>
         || #{path := Path, hint := Hint} <- Denied
        ])
    ).

-doc """
Make a connector, an action or a source of a namespace load no secret from a file.

Each `file://` secret in `Conf` is replaced with an empty secret, an error log
names the files, and the alarm is raised. `Conf` of the global namespace is
returned as it is: for it, the secret loader decides which files can be read.
""".
-spec deny_secret_files(?global_ns | binary(), map(), Conf) -> Conf when Conf :: map().
deny_secret_files(?global_ns, _LogMeta, Conf) ->
    Conf;
deny_secret_files(Namespace, LogMeta, Conf0) when is_binary(Namespace) ->
    case emqx_schema_secret:deny_file_sources(Conf0) of
        {Conf, []} ->
            Conf;
        {Conf, Sources} ->
            log_namespaced_secret_files(Namespace, LogMeta, Sources),
            Conf
    end.

log_namespaced_secret_files(Namespace, LogMeta, Sources) ->
    ?SLOG(error, LogMeta#{
        msg => "namespaced_secret_file_read_denied",
        namespace => Namespace,
        paths => [Path || <<"file://", Path/binary>> <- Sources],
        hint => ?NAMESPACED_SECRET_FILE_HINT
    }),
    emqx_secret_loader:raise_denied_alarm().

get_temp_conf(TypeAtom, CheckedConf) ->
    case CheckedConf of
        #{connectors := #{TypeAtom := #{temp_name := Conf}}} ->
            Conf;
        #{connectors := #{TypeAtom := #{<<"temp_name">> := Conf}}} ->
            Conf
    end.

remove(Namespace, Type, Name) ->
    %% just for perform_connector_changes/1
    ?SLOG(info, #{
        msg => "remove_connector",
        type => Type,
        name => Name,
        namespace => Namespace
    }),
    ConnResId = resource_id(Namespace, Type, Name),
    emqx_resource:remove_local(ConnResId).

%% convert connector configs to what the connector modules want
parse_confs(
    <<"mqtt">> = Type,
    Name,
    #{server := Server} = Conf
) ->
    _ = check_ssrf(parse_mqtt_host(Server)),
    insert_hookpoints(Type, Name, Conf);
parse_confs(
    <<"mqtt">> = Type,
    Name,
    Conf
) ->
    insert_hookpoints(Type, Name, Conf);
parse_confs(
    <<"http">>,
    _Name,
    #{
        url := Url,
        headers := Headers
    } = Conf
) ->
    Url1 = bin(Url),
    {RequestBase, Path} = parse_url(Url1),
    ok = check_http_oauth2_headers_conflict(Headers, maps:get(oauth2, Conf, undefined)),
    Conf#{
        request_base => RequestBase,
        request =>
            #{
                path => Path,
                headers => Headers,
                body => undefined,
                method => undefined
            }
    };
parse_confs(ConnectorType, Name, Config) ->
    connector_config(ConnectorType, Name, Config).

insert_hookpoints(Type, Name, Conf) ->
    BId = emqx_bridge_resource:bridge_id(Type, Name),
    BridgeHookpoint = emqx_bridge_resource:bridge_hookpoint(BId),
    ConnectorHookpoint = connector_hookpoint(BId),
    HookPoints = [BridgeHookpoint, ConnectorHookpoint],
    Conf#{hookpoints => HookPoints}.

connector_config(ConnectorType, Name, Config) ->
    Mod = connector_impl_module(ConnectorType),
    case erlang:function_exported(Mod, connector_config, 2) of
        true ->
            Mod:connector_config(Config, #{
                type => ConnectorType,
                name => Name,
                parse_confs => fun parse_confs/3
            });
        false ->
            Config
    end.

parse_url(Url) ->
    Parsed = emqx_utils_uri:parse(Url),
    case Parsed of
        #{scheme := undefined} ->
            invalid_data(<<"Missing scheme in URL: ", Url/binary>>);
        #{authority := undefined} ->
            invalid_data(<<"Missing host in URL: ", Url/binary>>);
        #{authority := #{userinfo := Userinfo}} when Userinfo =/= undefined ->
            invalid_data(<<"Userinfo is not supported in URL: ", Url/binary>>);
        #{fragment := Fragment} when Fragment =/= undefined ->
            invalid_data(<<"Fragments are not supported in URL: ", Url/binary>>);
        _ ->
            case emqx_utils_uri:request_base(Parsed) of
                {ok, Base} ->
                    check_ssrf(emqx_utils_uri:host(Parsed)),
                    {Base, emqx_maybe:define(emqx_utils_uri:path(Parsed), <<>>)};
                {error, Reason0} ->
                    Reason1 = emqx_utils:readable_error_msg(Reason0),
                    invalid_data(<<"Invalid URL: ", Url/binary, ", details: ", Reason1/binary>>)
            end
    end.

check_ssrf(undefined) ->
    ok;
check_ssrf(Host) ->
    case emqx_utils_ssrf:check_host(Host) of
        ok -> ok;
        {error, Err} -> invalid_data(emqx_utils_ssrf:format_error(Err))
    end.

parse_mqtt_host(Server) ->
    %% The server has already been validated by the schema at this point; if parsing
    %% still fails, there is no host to check and the schema reports the real error.
    try emqx_schema:parse_server(Server, emqx_schema:mqtt_host_opts()) of
        #{hostname := Host} -> Host;
        _ -> undefined
    catch
        throw:_ -> undefined
    end.

-spec invalid_data(binary()) -> no_return().
invalid_data(Msg) ->
    throw(#{
        kind => validation_error,
        reason => Msg
    }).

%% Rejects an OAuth2 config that conflicts with a manually configured
%% `authorization' header on the HTTP connector.
check_http_oauth2_headers_conflict(Headers, Oauth2) ->
    case emqx_connector_oauth2_schema:validate(Headers, Oauth2) of
        ok ->
            ok;
        {error, #{message := Msg}} ->
            invalid_data(Msg)
    end.

bin(Bin) when is_binary(Bin) -> Bin;
bin(Str) when is_list(Str) -> list_to_binary(Str);
bin(Atom) when is_atom(Atom) -> atom_to_binary(Atom, utf8).

safe_atom(Bin) when is_binary(Bin) -> binary_to_existing_atom(Bin, utf8);
safe_atom(Atom) when is_atom(Atom) -> Atom.

parse_opts(Conf, Opts0) ->
    Opts1 = emqx_resource:fetch_creation_opts(Conf),
    Opts = maps:merge(Opts1, Opts0),
    set_no_buffer_workers(Opts).

set_no_buffer_workers(Opts) ->
    Opts#{spawn_buffer_workers => false}.

redact(Conf, _Type) ->
    emqx_utils:redact(Conf).
