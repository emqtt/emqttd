%%--------------------------------------------------------------------
%% Copyright (c) 2023-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_cth_suite).

-moduledoc """
# Common Test Helper / Running test suites

The purpose of this module is to run application-level, integration
tests in an isolated fashion.

Isolation is this context means that each testrun does not leave any
persistent state accessible to following testruns. The goal is to
make testruns completely independent of each other, of the order in
which they are executed, and of the testrun granularity, i.e. whether
they are executed individually or as part of a larger suite. This
should help to increase reproducibility and reduce the risk of false
positives.

Isolation is achieved through the following measures:
* Each testrun completely terminates and unload all applications
  started during the testrun.
* Each testrun is executed in a separate directory, usually under
  common_test's private directory, where all persistent state should
  be stored.
* Additionally, each cleans out few bits of persistent state that
  survives the above measures, namely persistent VM terms related
  to configuration and authentication (see `clean_suite_state/0`).

Integration test in this context means a test that works with applications
as a whole, and needs to start and stop them as part of the test run.
For this, there's an abstraction called _appspec_ that describes how to
configure and start an application.

The module also provides a set of default appspecs for some applications
that hide details and quirks of how to start them, to make it easier to
write test suites.

Most of the time, you just need to:
1. Describe the appspecs for the applications you want to test.
2. Call `emqx_cth_suite:start/2` to start the applications before the testrun
   (e.g. in `init_per_suite/1` / `init_per_group/2`), providing the appspecs
   and unique work dir for the testrun (e.g. `work_dir/1`). Save the result
   in a context.
3. Call `emqx_cth_suite:stop/1` to stop the applications after the testrun
   finishes (e.g. in `end_per_suite/1` / `end_per_group/2`), providing the
   result from step 2.
""".

-include_lib("common_test/include/ct.hrl").
-include_lib("snabbkaffe/include/trace.hrl").
-include_lib("classy/include/classy.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include_lib("stdlib/include/assert.hrl").
-include("emqx_machine_rl.hrl").

-export([start/2, start/3, stop/1]).

-export([hold_boot/0, release_boot/0]).

-export([work_dir/1, work_dir/2, clean_work_dir/1, maybe_clean_work_dir/2]).

-export([load_apps/1]).
-export([start_apps/2, start_app/2, start_app/3, stop_apps/1]).

-export([default_config/2]).
-export([merge_appspec/2]).
-export([merge_config/2]).

-export([emqx_config_authn/1]).
-export([emqx_config_authz/1]).
-export([emqx_config_no_auth/0]).

-export([inhibit_config_loader/2]).

%% "Unofficial" `emqx_config_handler' and `emqx_conf' APIs
-export([schema_module/0, upgrade_raw_conf/1]).

-export_type([appspec/0]).
-export_type([appspec_opts/0]).

-define(NOW,
    (calendar:system_time_to_rfc3339(erlang:system_time(millisecond), [{unit, millisecond}]))
).

-define(PAL(IMPORTANCE, FMT, ARGS),
    case erlang:whereis(ct_logs) of
        undefined ->
            io:format("*** " ?MODULE_STRING " ~s @ ~p ***~n" ++ FMT ++ "~n", [?NOW, node() | ARGS]);
        _ ->
            ct:pal(?MODULE, IMPORTANCE, FMT, ARGS, [{heading, ?MODULE_STRING}])
    end
).

-define(rest_started, emqx_cth_suite_start_result).

%%

-type appname() :: atom().
-type appspec() :: {appname(), appspec_opts()}.

%% Config structure serializable into HOCON document.
-type config() :: #{atom() => scalar() | [scalar()] | config() | [config()]}.
-type scalar() :: atom() | number() | string() | binary().

-type hookfun(R) ::
    fun(() -> R)
    | fun((appname()) -> R)
    | fun((appname(), appspec_opts()) -> R).

-type appspec_opts() :: #{
    %% 1. Perform anything right before starting the application
    %% If not defined or set to `false`, this step will be skipped.
    %% Merging amounts to redefining.
    before_start => hookfun(_) | false,

    %% 2. Enable loading application config
    %% If not defined or set to `false`, this step will be skipped.
    %% If application is missing a schema module, this step will fail.
    %% Merging amounts to appending, unless `false` is used, then merge result is also `false`.
    config => iodata() | config() | emqx_config:raw_config() | false,

    %% 3. Override the application environment
    %% If not defined or set to `false`, this step will be skipped.
    %% Merging amounts to appending, unless `false` is used, then merge result is `[]`.
    override_env => [{atom(), term()}] | false,

    %% 4. Starting the application
    %% If not defined or set to `true`, `application:ensure_all_started/1` is used.
    %% If custom function is used, it should return list of all applications that were started.
    %% If set to `false`, application will not be started.
    %% Merging amounts to redefining.
    start => hookfun({ok, [appname()]}) | boolean(),

    %% 5. Perform anything right after starting the application
    %% If not defined or set to `false`, this step will be skipped.
    %% Merging amounts to redefining.
    after_start => hookfun(_) | false
}.

start(Apps, SuiteOpts) ->
    start(infinity, Apps, SuiteOpts).

-doc """
Start applications with a clean slate.
Provided appspecs will be merged with defaults defined in `default_appspec/1`.

This function attempts to start applications in a way similar to
emqx_machine, utilizing the classy run_level logic.


NOTE: The return value is the list of *system* apps, i.e. ones not
managed by classy. That includes mria, classy and their dependencies.
The rest of "business" apps don't appear in the list, as they are
managed by `on_run_level` hook.
""".
-spec start(timeout(), [appname() | appspec()], SuiteOpts) ->
    StartedApps :: [appname()]
when
    SuiteOpts :: #{
        %% Working directory
        %% Everything a test produces should go here. If this directory is not empty,
        %% function will raise an error. Most of the time, the result of `work_dir/1`
        %% or `work_dir/2` (if used in a testcase) should be fine here.
        work_dir := file:name()
    }.
start(WaitStarted, Apps, SuiteOpts = #{work_dir := WorkDir}) ->
    emqx_common_test_helpers:clear_screen(),
    % 1. Prepare appspec instructions
    AppSpecs = [mk_appspec(App, SuiteOpts) || App <- Apps],
    % 2. Load every app so that stuff scanning attributes of loaded modules works
    ok = lists:foreach(fun load_appspec/1, AppSpecs),
    %% The machine hooks registered below report the EMQX version to
    %% mria's load balancer, and a replicant refuses to connect to a
    %% peer that reports no version. Bare clusters (for example, the
    %% cluster link extrouter suite) list no applications, so load
    %% `emqx' here to always have the version. Loading does not start
    %% the application.
    ok = emqx_common_test_helpers:load(emqx),
    % 3. Verify that we're running with a clean state.
    ok = filelib:ensure_path(WorkDir),
    ok = verify_clean_suite_state(SuiteOpts),
    %% FIXME: why is it here?
    ok = application:set_env(emqx_durable_storage, db_data_dir, filename:join([WorkDir, ds])),
    % 4. Separate applications into "system" and "managed" groups.
    % "Managed" applications are not started immediately, but instead
    % passed to classy hook that manages them depending on the run
    % level:
    SystemSpecs = [
        {App, proplists:get_value(App, AppSpecs, #{})}
     || App <- [gen_rpc, classy, mria]
    ],
    % 5. Configure system apps. NOTE: we cannot configure all apps
    % here, as some pre-config hooks rely on mria.
    [configure_app(App, AppSpec) || {App, AppSpec} <- SystemSpecs],
    ManagedSpecs = [AppSpec || AppSpec <- AppSpecs, not lists:member(AppSpec, SystemSpecs)],
    % 6. Pre-boot. Start system apps:
    SysApps = emqx_machine:start_sys_apps(WorkDir),
    classy:on_run_level(
        on_run_level(ManagedSpecs),
        #{prio => 0, timeout => infinity}
    ),
    % 7. Boot business apps:
    ok = classy:start_system(),
    %% NOTE: the barrier must be set after `classy:start_system/0': the
    %% boot server does not exist before that. The call is queued in the
    %% mailbox of the boot server, so it is applied between the run level
    %% transitions: in the worst case (the node has already entered the
    %% boot run level) it drops the level back, stopping the applications
    %% cleanly, before the caller joins the node to a cluster.
    maybe_hold_boot(SuiteOpts),
    wait_business_apps(WaitStarted),
    SysApps.

-doc """
Hold the node below the boot run level, so that business applications are not
started yet. The caller is responsible for calling `release_boot/0`.

Used by `emqx_cth_cluster` to form the cluster before the applications start:
joining a node that has already bootstrapped itself standalone would either
restart the applications while mria is stopping, or be refused altogether when
the node owns durable-storage shard replicas.
""".
-spec hold_boot() -> ok.
hold_boot() ->
    ok = classy_boot:set_barrier(?MODULE, ?emqx_rl_boot - 1, []).

-doc """
Allow the node to enter the boot run level after `hold_boot/0`.
""".
-spec release_boot() -> ok.
release_boot() ->
    ok = classy_boot:rm_barrier(?MODULE).

maybe_hold_boot(#{hold_boot := true}) ->
    ok = hold_boot();
maybe_hold_boot(_SuiteOpts) ->
    ok.

on_run_level(RestSpecs) ->
    fun(Action, Level) ->
        ?tp(
            info,
            test_run_level_change,
            #{
                Action => Level,
                peers => classy:nodes(all),
                node => node()
            }
        ),
        case {Action, Level} of
            {enter, ?emqx_rl_boot} ->
                Result =
                    try
                        ?tp_span(
                            info,
                            test_starting_business_apps,
                            #{node => node(), specs => RestSpecs, peers => classy:nodes(all)},
                            unsafe_start_appspecs(RestSpecs)
                        )
                    catch
                        Class:Reason:Stacktrace ->
                            ?tp(error, test_starting_business_apps_failed, #{
                                class => Class, reason => Reason, stacktrace => Stacktrace
                            }),
                            {error, {Class, Reason, Stacktrace}}
                    end,
                %% This must be set even when the applications fail to start:
                %% classy swallows hook exceptions, so otherwise the testcase
                %% process would wait for the result forever.
                optvar:set(?rest_started, Result);
            {leave, ?emqx_rl_boot} ->
                maybe
                    {ok, Started} ?= optvar:peek(?rest_started),
                    ?tp_span(
                        info,
                        test_stopping_business_apps,
                        #{node => node(), apps => Started, peers => classy:nodes(all)},
                        stop_apps(Started)
                    )
                end,
                %% Wake the testcase process waiting for apps:
                optvar:set(?rest_started, {error, stopping}),
                optvar:unset(?rest_started);
            _ ->
                ok
        end
    end.

-spec wait_business_apps(timeout()) -> ok.
wait_business_apps(Timeout) ->
    _ = emqx_machine:wait_cluster_ready(Timeout),
    case optvar:read(?rest_started, Timeout) of
        {ok, Apps} when is_list(Apps) ->
            wait_for_emqx_rl_ready(Timeout),
            ok;
        {ok, {error, stopping}} ->
            exit(cth_suite_boot_aborted);
        {ok, {error, Reason}} ->
            exit({cth_suite_boot_failed, Reason});
        timeout when Timeout =:= 0 ->
            %% Handle cases when apps are started async-ly, e.g. in
            %% cluster suites:
            ok;
        timeout ->
            exit(cth_suite_boot_timeout)
    end.

load_apps(Apps) ->
    lists:foreach(fun load_appspec/1, [mk_appspec(App, #{}) || App <- Apps]).

load_appspec({App, _Opts}) ->
    ok = emqx_common_test_helpers:load(App),
    load_app_deps(App).

load_app_deps(App) ->
    case application:get_key(App, applications) of
        {ok, Deps} ->
            Apps = [D || D <- Deps, application:get_key(D, id) == undefined],
            ok = lists:foreach(fun emqx_common_test_helpers:load/1, Apps),
            ok = lists:foreach(fun load_app_deps/1, Apps);
        undefined ->
            ok
    end.

wait_for_emqx_rl_ready(infinity) ->
    wait_for_emqx_rl_ready(999_999_999);
wait_for_emqx_rl_ready(Timeout) ->
    ?retry(
        100,
        Timeout div 100,
        ?assert(classy:run_level() >= ?emqx_rl_ready)
    ).

-doc """
Start applications without checking for system/business type of start.

The danger of using this function is that classy's run level logic
which should stop apps when node joins or leaves the cluster doesn't
activate. It means some applications can keep running while they
shouldn't.
""".
start_apps(Apps, SuiteOpts) ->
    unsafe_start_appspecs([mk_appspec(App, SuiteOpts) || App <- Apps]).

-doc """
Unsafe API that starts unconditionally applications outside of classy's
run level framework. Applications started this way don't get restarted
when the node leaves or joins the cluster.
""".
start_app(App, StartOpts) ->
    start_app(App, StartOpts, #{}).

start_app(App, StartOpts, SuiteOpts) ->
    unsafe_start_appspecs([mk_appspec({App, StartOpts}, SuiteOpts)]).

unsafe_start_appspecs(AppSpecs) ->
    lists:flatmap(
        fun({App, Spec}) ->
            configure_app(App, Spec),
            case maybe_start(App, Spec) of
                {ok, Started} ->
                    ?PAL(?STD_IMPORTANCE, "Started applications: ~0p", [Started]),
                    _ = maybe_after_start(App, Spec),
                    Started;
                {error, Reason} ->
                    error({failed_to_start_app, App, Reason})
            end
        end,
        AppSpecs
    ).

mk_appspec({App, Opts}, SuiteOpts) ->
    Defaults = default_appspec(App, SuiteOpts),
    {App, merge_appspec(Defaults, init_spec(Opts))};
mk_appspec(App, SuiteOpts) ->
    Defaults = default_appspec(App, SuiteOpts),
    {App, Defaults}.

init_spec(Opts = #{}) ->
    Opts;
init_spec(Config) when is_list(Config); is_binary(Config) ->
    #{config => [Config, "\n"]}.

-doc """
Prepare the application to start (configure and run pre-hooks).
Load the application and set its environment.
""".
configure_app(App, StartOpts) ->
    _ = log_appspec(App, StartOpts),
    _ = emqx_common_test_helpers:load(App),
    _ = maybe_before_start(App, StartOpts),
    _ = maybe_configure_app(App, StartOpts),
    _ = maybe_override_env(App, StartOpts),
    ok.

log_appspec(App, StartOpts) when map_size(StartOpts) > 0 ->
    Fmt = lists:flatmap(
        fun(Opt) -> "~n * ~p: " ++ spec_fmt(fc, Opt) end,
        maps:keys(StartOpts)
    ),
    Args = lists:flatmap(
        fun({Opt, V}) -> [Opt, spec_fmt(ffun, {Opt, V})] end,
        maps:to_list(StartOpts)
    ),
    ?PAL(?STD_IMPORTANCE, "Starting ~p with:" ++ Fmt, [App | Args]);
log_appspec(App, #{}) ->
    ?PAL(?STD_IMPORTANCE, "Starting ~p", [App]).

spec_fmt(fc, config) -> "~n~ts";
spec_fmt(fc, _) -> "~p";
spec_fmt(ffun, {config, false}) -> "false (don't inhibit config loader)";
spec_fmt(ffun, {config, C}) -> render_config(C);
spec_fmt(ffun, {_, X}) -> X.

maybe_configure_app(_App, #{config := false}) ->
    ok;
maybe_configure_app(_App, AppConfig = #{schema_mod := SchemaModule}) when is_atom(SchemaModule) ->
    #{config := Config} = AppConfig,
    do_configure_app(SchemaModule, Config);
maybe_configure_app(App, #{config := Config}) ->
    case app_schema(App) of
        {ok, SchemaModule} ->
            do_configure_app(SchemaModule, Config);
        {error, Reason} ->
            error({failed_to_configure_app, App, Reason})
    end;
maybe_configure_app(_App, #{}) ->
    ok.

do_configure_app(SchemaModule, Config) ->
    _ = emqx_config:create_tables(),
    Rendered = render_config(Config),
    ok = emqx_config:init_load(SchemaModule, Rendered),
    ok.

maybe_override_env(App, #{override_env := Env = [{_, _} | _]}) ->
    ok = application:set_env([{App, Env}]);
maybe_override_env(_App, #{}) ->
    ok.

maybe_before_start(App, #{before_start := Fun} = Opts) when is_function(Fun) ->
    apply_hookfun(Fun, App, Opts);
maybe_before_start(_App, #{}) ->
    ok.

maybe_start(_App, #{start := false}) ->
    {ok, []};
maybe_start(App, #{start := Fun} = Opts) when is_function(Fun) ->
    apply_hookfun(Fun, App, Opts);
maybe_start(App, #{}) ->
    application:ensure_all_started(App).

maybe_after_start(App, #{after_start := Fun} = Opts) when is_function(Fun) ->
    apply_hookfun(Fun, App, Opts);
maybe_after_start(_App, #{}) ->
    ok.

apply_hookfun(Fun, _App, _Opts) when is_function(Fun, 0) ->
    Fun();
apply_hookfun(Fun, App, _Opts) when is_function(Fun, 1) ->
    Fun(App);
apply_hookfun(Fun, App, Opts) when is_function(Fun, 2) ->
    Fun(App, Opts).

-spec merge_appspec(appspec_opts(), appspec_opts()) ->
    appspec_opts().
merge_appspec(Opts1, Opts2) ->
    maps:merge_with(
        fun
            (config, C1, C2) -> merge_config(C1, C2);
            (override_env, E1, E2) -> merge_envs(E1, E2);
            (_Opt, _Val1, Val2) -> Val2
        end,
        init_spec(Opts1),
        init_spec(Opts2)
    ).

merge_envs(false, E2) ->
    E2;
merge_envs(_E, false) ->
    [];
merge_envs(E1, E2) ->
    lists:foldl(fun({K, _} = Opt, EAcc) -> lists:keystore(K, 1, EAcc, Opt) end, E1, E2).

merge_config(false, C2) ->
    C2;
merge_config(_C, false) ->
    false;
merge_config(C1, C2) ->
    [render_config(C1), "\n", render_config(C2)].

default_appspec(emqx, SuiteOpts) ->
    #{
        override_env => [{data_dir, maps:get(work_dir, SuiteOpts, "data")}],
        % NOTE
        % We inform `emqx` of our config loader before starting it so that it won't
        % overwrite everything with a default configuration.
        before_start => fun inhibit_config_loader/2,
        config => emqx_config_no_auth()
    };
default_appspec(emqx_conf, SuiteOpts) ->
    Config = #{
        node => #{
            name => node(),
            cookie => erlang:get_cookie(),
            data_dir => unicode:characters_to_binary(maps:get(work_dir, SuiteOpts, "data"))
        },
        authorization => #{no_match => allow}
    },
    % NOTE
    % Since `emqx_conf_schema` manages config for a lot of applications, it's good to include
    % their defaults as well.
    SharedConfig = lists:foldl(
        fun(App, Acc) ->
            emqx_utils_maps:deep_merge(Acc, default_config(App, SuiteOpts))
        end,
        Config,
        [emqx]
    ),
    #{
        config => SharedConfig,
        before_start => fun(App, Conf) ->
            % NOTE
            % We inform `emqx` of our config loader before starting `emqx_conf` so that it won't
            % overwrite everything with a default configuration.
            ok = inhibit_config_loader(App, Conf),
            % NOTE
            % This should be done to pass authz schema validations.
            % In production, acl.conf file is created by the release process.
            ok = emqx_common_test_helpers:copy_acl_conf()
        end
    };
default_appspec(App, _SuiteOpts) when
    App == emqx_schema_registry;
    App == emqx_schema_validation;
    App == emqx_message_transformation;
    App == emqx_ds_shared_sub
->
    %% NOTE: Start those apps with default configuration.
    #{config => #{}};
default_appspec(emqx_auth, _SuiteOpts) ->
    #{
        after_start => fun() ->
            ok = emqx_authn_test_lib:enable_node_cache(false),
            ok = emqx_authz_test_lib:enable_node_cache(false)
        end
    };
default_appspec(_, _) ->
    #{}.

default_config(App, SuiteOpts) ->
    maps:get(config, default_appspec(App, SuiteOpts), #{}).

%%

emqx_config_authz(NoMatch) ->
    #{authorization => #{no_match => NoMatch}}.

emqx_config_authn(EnableAuthn) ->
    #{
        listeners => maps:from_keys(
            [tcp, ssl, ws, wss],
            #{default => #{enable_authn => EnableAuthn}}
        )
    }.

emqx_config_no_auth() ->
    emqx_utils_maps:deep_merge(emqx_config_authn(false), emqx_config_authz(allow)).

%% @doc Determine the unique work directory for the current test run.
%% Takes into account name of the test suite, and all test groups the current run
%% is part of.
-spec work_dir(CTConfig :: proplists:proplist()) ->
    file:filename_all().
work_dir(CTConfig) ->
    % Directory specific to the current test run.
    [PrivDir] = proplists:get_all_values(priv_dir, CTConfig),
    % Directory specific to the currently executing test suite.
    [DataDir] = proplists:get_all_values(data_dir, CTConfig),
    % NOTE: Contains the name of the current test group, if executed as part of a group.
    GroupProps = proplists:get_value(tc_group_properties, CTConfig, []),
    % NOTE: Contains names of outer test groups, if any.
    GroupPathOuter = proplists:get_value(tc_group_path, CTConfig, []),
    SuiteDir = filename:basename(DataDir),
    GroupPath = lists:append([GroupProps | GroupPathOuter]),
    GroupLevels = [atom_to_list(Name) || {name, Name} <- GroupPath],
    WorkDir1 = filename:join(PrivDir, SuiteDir),
    WorkDir2 =
        case GroupLevels of
            [] ->
                WorkDir1;
            [_ | _] ->
                GroupDir = string:join(lists:reverse(GroupLevels), "."),
                filename:join(WorkDir1, GroupDir)
        end,
    WorkDir2.

%% @doc Determine the unique work directory for the current testcase run.
%% Be careful when testcase runs under no groups, and its name matches the name of a
%% previously executed test group, it's best to avoid such naming.
-spec work_dir(TestCaseName :: file:name_all(), CTConfig :: proplists:proplist()) ->
    file:filename_all().
work_dir(TCName, CTConfig) ->
    WorkDir = work_dir(CTConfig),
    filename:join(WorkDir, TCName).

%% @doc Delete contents of the workdir.
clean_work_dir(WorkDir) ->
    ct:pal("Cleaning workdir ~p", [WorkDir]),
    case re:run(WorkDir, "_build/.*test/logs/") of
        {match, _} ->
            file:del_dir_r(WorkDir);
        nomatch ->
            error({unsafe_workdir, WorkDir})
    end.

maybe_clean_work_dir(WorkDirKey, Config) ->
    maybe
        WorkDir = proplists:get_value(WorkDirKey, Config, undefined),
        true ?= is_list(WorkDir) orelse is_binary(WorkDir),
        ok ?= proplists:get_value(tc_status, Config, undefined),
        clean_work_dir(WorkDir)
    else
        _ -> ct:pal("NOT cleaning the workdir")
    end.

%%

inhibit_config_loader(_App, #{config := Config}) when Config /= false ->
    ok = emqx_app:set_config_loader(?MODULE);
inhibit_config_loader(_App, #{}) ->
    ok.

%%

-doc """
A safe way to stop applications that imitates behavior of emqx_machine.
""".
-spec stop(_StartedSysApps :: [appname()]) ->
    ok.
stop(SysApps) ->
    try
        classy:stop_system()
    catch
        _:_ -> ok
    end,
    %% The boot may still be on hold if the caller never released it:
    _ = (catch release_boot()),
    stop_apps(SysApps),
    clean_suite_state().

-doc """
This function stops applications bypassing `classy`'s run level mechanism.
""".
-spec stop_apps(_StartedApps :: [appname()]) ->
    ok.
stop_apps(Apps) ->
    ct:pal("Stopping applications: ~p", [Apps]),
    ok = lists:foreach(fun application:stop/1, lists:reverse(Apps)),
    ok = lists:foreach(fun application:unload/1, Apps).

%%

verify_clean_suite_state(#{work_dir_dirty := true}) ->
    %% Used by `emqx_cth_cluster:restart/1` that implies the work dir is dirty.
    %% Use with care.
    ok;
verify_clean_suite_state(#{work_dir := WorkDir}) ->
    {ok, Files} = file:list_dir(WorkDir),
    %% Some files are allowed in the working directory, like log
    %% files. Check if any file doesn't match the exception:
    true = lists:all(
        fun
            ("erlang.log") -> true;
            (_) -> false
        end,
        Files
    ),
    false = emqx_schema_hooks:any_injections(),
    [] = emqx_config:get_root_names(),
    ok.

clean_suite_state() ->
    _ = emqx_schema_hooks:erase_injections(),
    _ = emqx_config:erase_all(),
    emqx_machine_features:clear_features(),
    emqx_security_profile:clear_profile(),
    emqx_default_address:clear(),
    ok.

%%

app_schema(emqx_bridge) ->
    {ok, emqx_bridge_v2_schema};
app_schema(App) ->
    Mod = list_to_atom(atom_to_list(App) ++ "_schema"),
    try
        Exports = Mod:module_info(exports),
        case lists:member({roots, 0}, Exports) of
            true -> {ok, Mod};
            false -> {error, schema_no_roots}
        end
    catch
        error:undef ->
            {error, schema_not_found}
    end.

render_config(Config = #{}) ->
    unicode:characters_to_binary(hocon_pp:do(Config, #{}));
render_config(Config) ->
    unicode:characters_to_binary(Config).

%%

%% "Unofficial" `emqx_config_handler' API
schema_module() ->
    ?MODULE.

%% "Unofficial" `emqx_conf' API
upgrade_raw_conf(Conf) ->
    emqx_conf_schema:upgrade_raw_conf(Conf).
