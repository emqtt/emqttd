defmodule EMQXUmbrella.MixProject do
  use Mix.Project

  @moduledoc """

  The purpose of this file is to configure the release of EMQX under
  Mix.  Since EMQX uses its own configuration conventions and startup
  procedures, one cannot simply use `iex -S mix`.  Instead, it's
  recommended to build and use the release.

  ## Profiles

  To control the profile and edition to build, we case split on the
  `PROFILE` value.

  The following profiles are valid:

    * `emqx-enterprise`
    * `emqx-enterprise-pkg`
    * `emqx-enterprise-test` (only for running tests)
    * `dev` -> same as `emqx-enterprise`, for convenience

  ## Release Environment Variables

  The release build is controlled by a few environment variables.

    * `PROFILE` - defines the EMQX profile to use.
    * `ELIXIR_MAKE_TAR` - If set to `yes`, will produce a `.tar.gz`
      tarball along with the release.
  """

  @default_profile_bin "emqx-enterprise"

  def project() do
    profile_info = check_profile!()
    version = pkg_vsn()

    [
      apps_path: "apps",
      erlc_options: erlc_options(version),
      version: version,
      deps: deps(profile_info, version),
      releases: releases(),
      aliases: aliases()
    ]
  end

  @doc """
  Please try to add dependencies that used by a single umbrella application in the
  application's own `mix.exs` file, if possible.  If it's shared by more than one
  application, or if the dependency requires an `override: true` option, add a new clause
  to `common_dep/1` so that we centralize versions in this root `mix.exs` file as much as
  possible.

  Here, transitive dependencies from our app dependencies should be placed when there's a
  need to override them.  For example, since `jsone` is a dependency to `rocketmq` and to
  `ekka`, which are both dependencies and not umbrella apps, we need to add the
  override here.  Also, there are cases where adding `override: true` to the umbrella
  application dependency simply won't satisfy mix.  In such cases, it's fine to add it
  here.
  """
  def deps(_profile_info, _version) do
    # we need several overrides here because dependencies specify
    # other exact versions, and not ranges.
    common_deps() ++
      quicer_dep() ++
      jq_dep() ++
      extra_release_apps() ++
      overridden_deps()
  end

  def overridden_deps() do
    [
      common_dep(:lc),
      common_dep(:typerefl),
      # in conflict between typerefl and emqx_utils
      common_dep(:erlang_qq),
      common_dep(:ehttpc),
      common_dep(:gproc),
      common_dep(:jiffy),
      common_dep(:cowboy),
      common_dep(:esockd),
      common_dep(:rocksdb),
      common_dep(:ekka),
      common_dep(:gen_rpc),
      common_dep(:grpc),
      common_dep(:minirest),
      common_dep(:ecpool),
      common_dep(:poolboy),
      common_dep(:replayq),
      # maybe forbid to fetch quicer
      common_dep(:emqtt),
      common_dep(:rulesql),
      common_dep(:telemetry),
      # in conflict by emqtt and hocon
      common_dep(:getopt),
      common_dep(:snabbkaffe),
      common_dep(:hocon),
      common_dep(:emqx_http_lib),
      common_dep(:jose),
      # in conflict by ehttpc and emqtt
      common_dep(:gun),
      common_dep(:epgsql),
      # in conflict by emqx and observer_cli
      common_dep(:recon),
      common_dep(:jsx),
      # in conflict by erlavro and rocketmq
      common_dep(:jsone),
      # dependencies of dependencies; we choose specific refs to match
      # what rebar3 chooses.
      # in conflict by gun and emqtt
      common_dep(:cowlib),
      # in conflict by cowboy_swagger and cowboy
      common_dep(:ranch),
      # in conflict by grpc and eetcd
      common_dep(:gpb),
      common_dep(:hackney),
      # set by hackney (dependency)
      {:ssl_verify_fun, "1.1.7", override: true},
      common_dep(:bcrypt),
      common_dep(:uuid),
      {:quickrand,
       github: "okeuday/quickrand", tag: "v2.0.7.1", manager: :rebar3, override: true},
      common_dep(:ra),
      {:mimerl, "1.2.0", override: true},
      common_dep(:sasl_auth),
      # avlizer currently uses older :erlavro version
      common_dep(:erlavro),
      # in conflict by erlavro and pulsar
      common_dep(:snappyer),
      # used by pulsar
      common_dep(:crc32cer),
      # transitive dependency of pulsar-client-erl, and direct dep in s3tables bridge
      common_dep(:murmerl3),
      common_dep(:unicode_util_compat),
      # Used by :sbom, we need the fixes with Elixir 1.19 warnings, and the security fix
      # about the ':max_nesting_depth' option
      {:protobuf, github: "elixir-protobuf/protobuf", tag: "v0.17.0", override: true},
      # transitive dep of iotdb-client-erl; pin our fork for OTP 28 compat
      common_dep(:thrift)
    ]
  end

  def extra_release_apps() do
    [
      common_dep(:redbug),
      common_dep(:observer_cli)
    ]
  end

  @doc """
  Helper function to wrap dependency specs in applications' `mix.exs` files.

  Dependencies that are common dependencies (i.e., have a clause in `common_dep/1`) may be
  specified just as their atom name.
  """
  def deps(dep_specs) do
    common_deps() ++
      Enum.map(dep_specs, fn
        name when is_atom(name) ->
          common_dep(name)

        dep_spec ->
          dep_spec
      end)
  end

  def common_dep(dep_name, overrides) do
    case common_dep(dep_name) do
      {^dep_name, opts} ->
        {dep_name, Keyword.merge(opts, overrides)}

      {^dep_name, tag, opts} when is_binary(tag) ->
        {dep_name, tag, Keyword.merge(opts, overrides)}
    end
  end

  def common_dep(:ekka), do: {:ekka, github: "emqx/ekka", tag: "1.0.4", override: true}
  def common_dep(:esockd), do: {:esockd, github: "emqx/esockd", tag: "5.18.3", override: true}
  def common_dep(:gproc), do: {:gproc, "1.0.0", override: true}
  def common_dep(:hocon), do: {:hocon, github: "emqx/hocon", tag: "1.0.4", override: true}
  def common_dep(:lc), do: {:lc, github: "emqx/lc", tag: "0.3.7", override: true}
  # in conflict by ehttpc and emqtt
  def common_dep(:gun), do: {:gun, "2.8.0", override: true}
  # in conflict by cowboy_swagger and cowboy
  def common_dep(:ranch), do: {:ranch, github: "emqx/ranch", tag: "2.2.0-emqx-5", override: true}

  def common_dep(:ehttpc),
    do: {:ehttpc, github: "emqx/ehttpc", tag: "0.7.9", override: true}

  def common_dep(:jiffy), do: {:jiffy, "2.0.1", override: true}

  def common_dep(:grpc),
    do:
      {:grpc,
       github: "emqx/grpc-erl", tag: "0.8.2", override: true, system_env: emqx_app_system_env()}

  def common_dep(:cowboy),
    do: {:cowboy, github: "emqx/cowboy", tag: "2.13.0-emqx-6", override: true}

  def common_dep(:hackney),
    do: {:hackney, github: "emqx/hackney", tag: "2.0.0", override: true}

  def common_dep(:jsone), do: {:jsone, github: "emqx/jsone", tag: "1.7.1", override: true}
  def common_dep(:ecpool), do: {:ecpool, github: "emqx/ecpool", tag: "0.7.0", override: true}

  # `emqx_mongodb` retains overflow connections, which needs the emqx fork.
  def common_dep(:poolboy),
    do: {:poolboy, github: "emqx/poolboy", tag: "1.5.2-emqx.1", override: true}

  def common_dep(:replayq), do: {:replayq, github: "emqx/replayq", tag: "0.5.0", override: true}
  def common_dep(:jsx), do: {:jsx, github: "talentdeficit/jsx", tag: "v3.1.0", override: true}
  # in conflict by emqtt and hocon
  def common_dep(:getopt), do: {:getopt, "1.0.3", manager: :rebar3, override: true}
  def common_dep(:telemetry), do: {:telemetry, "1.3.0", manager: :rebar3, override: true}
  # in conflict by grpc and eetcd
  # N.B.: it's important to use `make` as the manager for `gpb`.  Its compilation pipeline
  # first compile its core modules, then uses itself to compile `descr_scr/*` files, which
  # are needed to generate descriptor protobuf info used by some applications (e.g.:
  # zerobus).  When not using `make` as the manager, it is needed to compile `:gpb`
  # **twice** for the descriptor beams to be correctly placed in the ebin directory...
  def common_dep(:gpb), do: {:gpb, "4.21.5", override: true, runtime: false, manager: :make}

  def common_dep(:ra), do: {:ra, github: "emqx/ra", tag: "v2.17.3-emqx-2", override: true}

  # also a dependency of ra, which requires the same version
  def common_dep(:gen_batch_server), do: {:gen_batch_server, "0.8.9"}

  # in conflict by emqx_connector and system_monitor
  def common_dep(:epgsql), do: {:epgsql, github: "emqx/epgsql", tag: "4.7.1.5", override: true}
  def common_dep(:sasl_auth), do: {:sasl_auth, "2.3.3", override: true}
  def common_dep(:gen_rpc), do: {:gen_rpc, github: "emqx/gen_rpc", tag: "4.0.4", override: true}

  def common_dep(:uuid), do: {:uuid, github: "okeuday/uuid", tag: "v2.0.7.1", override: true}
  def common_dep(:redbug), do: {:redbug, github: "emqx/redbug", tag: "2.0.10"}
  def common_dep(:observer_cli), do: {:observer_cli, "1.8.4", manager: :rebar3}

  def common_dep(:jose),
    do:
      {:jose, github: "potatosalad/erlang-jose", tag: "1.11.12", manager: :rebar3, override: true}

  def common_dep(:rulesql), do: {:rulesql, github: "emqx/rulesql", tag: "0.2.1"}

  def common_dep(:bcrypt),
    do: {:bcrypt, github: "emqx/erlang-bcrypt", tag: "0.6.3", override: true}

  def common_dep(:minirest),
    do: {:minirest, github: "emqx/minirest", tag: "1.5.7", override: true}

  # maybe forbid to fetch quicer
  def common_dep(:emqtt),
    do:
      {:emqtt,
       github: "emqx/emqtt", tag: "1.16.0", override: true, system_env: maybe_no_quic_env()}

  def common_dep(:typerefl),
    do: {:typerefl, github: "ieQu1/typerefl", tag: "0.9.6", override: true}

  def common_dep(:erlang_qq),
    do: {:erlang_qq, github: "k32/erlang_qq", tag: "1.0.0", override: true}

  def common_dep(:rocksdb),
    do: {:rocksdb, github: "emqx/erlang-rocksdb", tag: "9.10.0-emqx-4", override: true}

  def common_dep(:emqx_http_lib),
    do: {:emqx_http_lib, github: "emqx/emqx_http_lib", tag: "0.5.3", override: true}

  def common_dep(:cowlib),
    do: {:cowlib, "2.22.0", override: true}

  def common_dep(:snabbkaffe),
    do: {
      :snabbkaffe,
      ## without this, snabbkaffe is compiled with `-define(snk_kind, '$kind')`, which
      ## will basically make events in tests never match any predicates.
      github: "kafka4beam/snabbkaffe",
      tag: "1.0.11",
      override: true,
      system_env: emqx_app_system_env()
    }

  def common_dep(:recon),
    do: {:recon, github: "ferd/recon", tag: "2.5.6", override: true}

  def common_dep(:influxdb),
    do: {:influxdb, github: "emqx/influxdb-client-erl", tag: "1.1.18", override: true}

  def common_dep(:wolff), do: {:wolff, "4.2.3", override: true}

  def common_dep(:brod_gssapi), do: {:brod_gssapi, "0.1.3"}

  def common_dep(:kafka_protocol), do: {:kafka_protocol, "4.3.8", override: true}

  def common_dep(:brod), do: {:brod, "4.5.5"}
  ## TODO: remove `mix.exs` from `wolff` and remove this override
  ## TODO: remove `mix.exs` from `pulsar` and remove this override
  def common_dep(:snappyer), do: {:snappyer, "1.2.10", override: true}
  def common_dep(:crc32cer), do: {:crc32cer, "1.1.4", override: true}
  def common_dep(:jesse), do: {:jesse, github: "emqx/jesse", tag: "1.9.1"}

  def common_dep(:erlavro),
    do: {:erlavro, github: "emqx/erlavro", tag: "2.11.2-emqx-1", override: true}

  def common_dep(:erlcloud), do: {:erlcloud, github: "emqx/erlcloud", tag: "3.8.3.3"}

  # transitive dependency of pulsar-client-erl, and direct dep in s3tables bridge
  def common_dep(:murmerl3),
    do: {:murmerl3, github: "emqx/murmerl3", tag: "0.1.0-emqx.1", override: true}

  def common_dep(:brod_oauth),
    do: {:brod_oauth, github: "emqx/brod_oauth", tag: "0.1.1.1"}

  def common_dep(:unicode_util_compat),
    do: {:unicode_util_compat, "0.7.1", override: true}

  def common_dep(:egbk), do: {:egbk, github: "emqx/egbk-conv", tag: "0.1.1", override: true}

  def common_dep(:proper),
    do: {:proper, "1.5.0"}

  def common_dep(:optvar),
    do: {:optvar, override: true, git: "https://github.com/emqx/optvar", tag: "1.0.5"}

  def common_dep(:parquer),
    do: {:parquer, github: "emqx/parquer", tag: "0.1.8", manager: :rebar3}

  def common_dep(:greptimedb),
    do: {:greptimedb, github: "emqx/greptimedb-ingester-erl", tag: "v0.2.5-emqx.3"}

  def common_dep(:greptimedb_rs),
    do: {:greptimedb_rs, github: "emqx/greptimedb-ingester-erlnif", tag: "0.2.0"}

  def common_dep(:sbom), do: {:sbom, "~> 0.8", runtime: false}

  def common_dep(:thrift),
    do: {:thrift, github: "emqx/thrift.erl", tag: "0.1.4", override: true}

  def emqx_app_system_env() do
    k = {__MODULE__, :emqx_app_system_env}

    get_memoized(k, fn ->
      emqx_app_system_env(pkg_vsn())
    end)
  end

  def emqx_app_system_env(version) do
    erlc_options(version)
    |> dump_as_erl()
    |> then(&[{"ERL_COMPILER_OPTIONS", &1}])
  end

  defp erlc_options(version) do
    [
      :debug_info,
      :warnings_as_errors,
      :warn_unused_vars,
      :warn_shadow_vars,
      :warn_unused_import,
      :warn_obsolete_guard,
      :warnings_as_errors,
      {:compile_info, [{:emqx_vsn, String.to_charlist(version)}]},
      {:d, :EMQX_ELIXIR},
      {:d, :EMQX_FLAVOR, get_emqx_flavor()},
      {:d, :snk_kind, :msg}
    ] ++
      singleton(not test_env?(), :compressed) ++
      singleton(not test_env?(), :deterministic) ++
      singleton(test_env?(), {:d, :TEST}) ++
      singleton(test_env?(), {:parse_transform, :cth_readable_transform}) ++
      broker_instr_options() ++
      singleton(not enable_quicer?(), {:d, :BUILD_WITHOUT_QUIC}) ++
      singleton(store_state_in_ds?(), {:d, :STORE_STATE_IN_DS, true})
  end

  # EMQX_BROKER_INSTR accepts comma-separated feature names; "1" enables all features.
  defp broker_instr_options() do
    features = %{
      "message_latency" => :EMQX_BROKER_INSTR_MESSAGE_LATENCY,
      "socket_packets" => :EMQX_BROKER_INSTR_SOCKET_PACKETS
    }

    enabled =
      case System.get_env("EMQX_BROKER_INSTR", "") do
        "1" -> Map.keys(features)
        value when value in ["", "0"] -> []
        value -> String.split(value, ",", trim: true) |> Enum.map(&String.trim/1)
      end

    defines =
      enabled
      |> Enum.uniq()
      |> Enum.map(fn feature ->
        case Map.fetch(features, feature) do
          {:ok, define} -> {:d, define}
          :error -> raise "Unknown EMQX_BROKER_INSTR feature: #{inspect(feature)}"
        end
      end)

    singleton(defines != [], {:d, :EMQX_BROKER_INSTR}) ++ defines
  end

  defp store_state_in_ds?() do
    "1" == System.get_env("STORE_STATE_IN_DS")
  end

  defp singleton(false, _value), do: []
  defp singleton(true, value), do: [value]

  def profile_info() do
    k = {__MODULE__, :profile_info}
    get_memoized(k, &check_profile!/0)
  end

  def pkg_vsn() do
    k = {__MODULE__, :pkg_vsn}
    get_memoized(k, &do_pkg_vsn/0)
  end

  def common_deps() do
    if test_env?() do
      [
        {:bbmustache, "1.10.0"},
        {:cth_readable, "1.5.1"},
        common_dep(:proper),
        {:meck, "1.1.0"}
      ]
    else
      []
    end
  end

  def extra_applications() do
    k = {__MODULE__, :extra_applications}

    get_memoized(k, fn ->
      if test_env?() do
        [:eunit, :common_test, :dialyzer, :mnesia, :cth_readable]
      else
        []
      end
    end)
  end

  def erlc_paths() do
    k = {__MODULE__, :erlc_paths}

    get_memoized(k, fn ->
      if test_env?() do
        ["src", "test"]
      else
        ["src"]
      end
    end)
  end

  def erlc_options() do
    k = {__MODULE__, :erlc_options}

    get_memoized(k, fn ->
      version = pkg_vsn()
      erlc_options(version)
    end)
  end

  def strict_erlc_options() do
    k = {__MODULE__, :strict_erlc_options}

    get_memoized(k, fn ->
      erlc_options()
    end)
  end

  def test_env?() do
    k = {__MODULE__, :test_env?}

    get_memoized(k, fn ->
      env = to_string(Mix.env())
      System.get_env("TEST") == "1" || env =~ ~r/-test$/
    end)
  end

  def set_test_env!(test_env?) do
    k = {__MODULE__, :test_env?}
    :persistent_term.put(k, test_env?)
  end

  defp get_memoized(k, compute_fn) do
    case :persistent_term.get(k, :undefined) do
      :undefined ->
        res = compute_fn.()
        :persistent_term.put(k, res)
        res

      res ->
        res
    end
  end

  def maybe_no_quic_env() do
    if not enable_quicer?() do
      [{"BUILD_WITHOUT_QUIC", "true"}]
    else
      []
    end
  end

  defp releases() do
    [
      emqx: fn ->
        %{
          release_type: release_type,
          package_type: package_type,
          edition_type: edition_type
        } = check_profile!()

        base_steps = [
          &merge_config/1,
          &make_docs/1,
          :assemble,
          &create_RELEASES/1,
          &copy_files(&1, release_type, package_type, edition_type),
          &copy_escript(&1, "nodetool", "nodetool.escript"),
          &compile_escript(&1, "nodetool.escript", "nodetool"),
          &strip_dependency_beams/1,
          &cleanup_release_package/1
        ]

        steps =
          if System.get_env("ELIXIR_MAKE_TAR") == "yes" do
            base_steps ++
              [
                &prepare_tar_overlays/1,
                :tar
              ]
          else
            base_steps
          end

        [
          applications: applications(release_type, edition_type),
          skip_mode_validation_for: [
            :lc,
            :emqx_mix,
            :emqx_bpapi,
            :emqx_machine,
            :emqx_gateway,
            :emqx_gateway_stomp,
            :emqx_gateway_mqttsn,
            :emqx_gateway_coap,
            :emqx_gateway_lwm2m,
            :emqx_dashboard,
            :emqx_dashboard_sso,
            :emqx_audit,
            :emqx_mt,
            :emqx_mq,
            :emqx_resource,
            :emqx_connector,
            :emqx_exhook,
            :emqx_bridge,
            :emqx_bridge_mqtt,
            :emqx_modules,
            :emqx_topic_metrics,
            :emqx_management,
            :emqx_retainer,
            :emqx_prometheus,
            :emqx_rule_engine,
            :emqx_auto_subscribe,
            :emqx_slow_subs,
            :emqx_plugins,
            :emqx_ft,
            :emqx_s3,
            :emqx_opentelemetry,
            :emqx_durable_storage,
            :emqx_durable_timer,
            :emqx_ds_builtin_local,
            :emqx_ds_builtin_raft,
            :rabbit_common,
            :emqx_eviction_agent,
            :emqx_node_rebalance
          ],
          steps: steps,
          strip_beams: [
            compress: true,
            keep: ["Dbgi", "Docs", "CInf"]
          ]
        ]
      end
    ]
  end

  def applications(_release_type, _edition_type) do
    {:ok,
     [
       %{
         db_apps: db_apps,
         system_apps: system_apps,
         common_business_apps: common_business_apps,
         ee_business_apps: ee_business_apps
       }
     ]} = :file.consult("apps/emqx_machine/priv/reboot_lists.eterm")

    business_apps = common_business_apps ++ ee_business_apps

    system_apps =
      Enum.map(system_apps, fn app ->
        if is_atom(app), do: {app, :permanent}, else: app
      end)

    db_apps = Enum.map(db_apps, &{&1, :load})
    business_apps = Enum.map(business_apps, &{&1, :load})

    unavailable_apps = unavailable_apps()

    [system_apps, db_apps, [emqx_ctl: :permanent, emqx_machine: :permanent], business_apps]
    |> List.flatten()
    |> Enum.reject(fn {app, _mode} -> app in unavailable_apps end)
  end

  defp unavailable_apps() do
    [
      quicer: enable_quicer?(),
      jq: enable_jq?(),
      observer: has_app?(:observer),
      mnesia_rocksdb: enable_rocksdb?()
    ]
    |> Enum.reject(fn {_, enabled?} -> enabled? end)
    |> MapSet.new(fn {app, _enabled?} -> app end)
  end

  def check_profile!() do
    valid_envs = [
      :"emqx-enterprise",
      :"emqx-enterprise-test",
      :"emqx-enterprise-pkg"
    ]

    if Mix.env() == :dev do
      env_profile = System.get_env("PROFILE")

      if env_profile do
        # copy from PROFILE env var
        System.get_env("PROFILE")
        |> String.to_atom()
        |> Mix.env()
      else
        Mix.env(:"emqx-enterprise")
      end
    end

    if Mix.env() not in valid_envs do
      formatted_envs =
        valid_envs
        |> Enum.map(&"  * #{&1}")
        |> Enum.join("\n")

      Mix.raise("""
      Invalid env #{Mix.env()}.  Valid options are:
      #{formatted_envs}
      """)
    end

    mix_env = Mix.env()

    {
      release_type,
      package_type,
      edition_type
    } =
      case mix_env do
        :dev ->
          {:standard, :bin, :enterprise}

        :"emqx-enterprise" ->
          {:standard, :bin, :enterprise}

        :"emqx-enterprise-test" ->
          {:standard, :bin, :enterprise}

        :"emqx-enterprise-pkg" ->
          {:standard, :pkg, :enterprise}
      end

    test? = to_string(mix_env) =~ ~r/-test$/ || test_env?()

    normalize_env!(test?)

    # Mix.debug(true)

    if Mix.debug?() do
      Mix.shell().info([
        :blue,
        "mix_env: #{Mix.env()}",
        "; release type: #{release_type}",
        "; package type: #{package_type}",
        "; edition type: #{edition_type}",
        "; test env?: #{test?}"
      ])
    end

    test? = to_string(mix_env) =~ ~r/-test$/ || test_env?()

    normalize_env!(test?)

    # Mix.debug(true)

    if Mix.debug?() do
      Mix.shell().info([
        :blue,
        "mix_env: #{Mix.env()}",
        "; release type: #{release_type}",
        "; package type: #{package_type}",
        "; edition type: #{edition_type}",
        "; test env?: #{test?}"
      ])
    end

    %{
      release_type: release_type,
      package_type: package_type,
      edition_type: edition_type,
      test?: test?
    }
  end

  #############################################################################
  #  Custom Steps
  #############################################################################

  # Gathers i18n files and merge them before producing docs and schemas.
  defp merge_config(release) do
    {_, 0} = System.cmd("bash", ["-c", "./scripts/merge-config.escript"])
    release
  end

  defp make_docs(release) do
    profile = System.get_env("PROFILE", @default_profile_bin)
    os_cmd("build", [profile, "docs"])
    release
  end

  defp copy_files(release, release_type, package_type, edition_type) do
    overwrite? = Keyword.get(release.options, :overwrite, false)

    bin = Path.join(release.path, "bin")
    etc = Path.join(release.path, "etc")
    log = Path.join(release.path, "log")
    plugins = Path.join(release.path, "plugins")

    Mix.Generator.create_directory(bin)
    Mix.Generator.create_directory(etc)
    Mix.Generator.create_directory(log)
    Mix.Generator.create_directory(plugins)
    Mix.Generator.create_directory(Path.join(etc, "certs"))

    Enum.each(
      ["mnesia", "configs", "patches", "scripts"],
      fn dir ->
        path = Path.join([release.path, "data", dir])
        Mix.Generator.create_directory(path)
      end
    )

    Mix.Generator.copy_file(
      "apps/emqx_auth/etc/acl.conf",
      Path.join(etc, "acl.conf"),
      force: overwrite?
    )

    # boot-time environment variables, read by the systemd service
    Mix.Generator.copy_file(
      "apps/emqx_conf/etc/emqx.env",
      Path.join(etc, "emqx.env"),
      force: overwrite?
    )

    # Holds only a README: the place operators put their own certificates.
    File.cp_r!(
      "apps/emqx/etc/certs",
      Path.join(etc, "certs")
    )

    File.cp_r!(
      "rel/config/examples",
      Path.join(etc, "examples"),
      force: overwrite?
    )

    # this is required by the produced escript / nodetool
    Mix.Generator.copy_file(
      Path.join(release.version_path, "start_clean.boot"),
      Path.join(bin, "no_dot_erlang.boot"),
      force: overwrite?
    )

    assigns = template_vars(release, release_type, package_type, edition_type)

    # This is generated by `scripts/merge-config.escript` or `make merge-config`
    # So, this should be run before the release.
    # TODO: run as a "compiler" step???
    render_template(
      "apps/emqx/etc/ssl_dist.conf",
      assigns,
      Path.join(etc, "ssl_dist.conf")
    )

    render_template(
      "apps/emqx_conf/etc/emqx.conf.all",
      assigns,
      Path.join(etc, "emqx.conf")
    )

    render_template(
      "apps/emqx_conf/etc/base.hocon",
      assigns,
      Path.join(etc, "base.hocon")
    )

    render_template(
      "rel/emqx_vars",
      assigns,
      Path.join([release.path, "releases", "emqx_vars"])
    )

    vm_args_template_path =
      case release_type do
        _ ->
          "apps/emqx/etc/vm.args.cloud"
      end

    render_template(
      vm_args_template_path,
      assigns,
      [
        Path.join(etc, "vm.args"),
        Path.join(release.version_path, "vm.args")
      ]
    )

    for name <- ["emqx", "emqx_ctl"] do
      Mix.Generator.copy_file(
        "bin/#{name}",
        Path.join(bin, name),
        force: overwrite?
      )

      File.chmod!(Path.join(bin, name), 0o755)
    end

    Mix.Generator.copy_file(
      "bin/node_dump",
      Path.join(bin, "node_dump"),
      force: overwrite?
    )

    File.chmod!(Path.join(bin, "node_dump"), 0o755)

    Mix.Generator.copy_file(
      "bin/emqx_cluster_rescue",
      Path.join(bin, "emqx_cluster_rescue"),
      force: overwrite?
    )

    File.chmod!(Path.join(bin, "emqx_cluster_rescue"), 0o755)

    Mix.Generator.copy_file(
      "bin/emqx_fw",
      Path.join(bin, "emqx_fw"),
      force: overwrite?
    )

    File.chmod!(Path.join(bin, "emqx_fw"), 0o755)

    render_template(
      "rel/BUILD_INFO",
      assigns,
      Path.join(release.version_path, "BUILD_INFO")
    )

    release
  end

  defp render_template(template, assigns, target) when is_binary(target) do
    render_template(template, assigns, [target])
  end

  defp render_template(template, assigns, tartgets) when is_list(tartgets) do
    rendered =
      File.read!(template)
      |> from_rebar_to_eex_template()
      |> EEx.eval_string(assigns)

    for target <- tartgets do
      File.write!(target, rendered)
    end
  end

  # needed by nodetool and by release_handler
  defp create_RELEASES(release) do
    apps =
      Enum.map(release.applications, fn {app_name, app_props} ->
        app_vsn = Keyword.fetch!(app_props, :vsn)

        app_path =
          "./lib"
          |> Path.join("#{app_name}-#{app_vsn}")
          |> to_charlist()

        {app_name, app_vsn, app_path}
      end)

    release_entry = [
      {
        :release,
        to_charlist(release.name),
        to_charlist(release.version),
        release.erts_version,
        apps,
        :permanent
      }
    ]

    release.path
    |> Path.join("releases")
    |> Path.join("RELEASES")
    |> File.open!([:write, :utf8], fn handle ->
      IO.puts(handle, "%% coding: utf-8")
      :io.format(handle, ~c"~tp.~n", [release_entry])
    end)

    release
  end

  defp compile_escript(release, source_name, target_name) do
    source_path = Path.join([release.path, "bin", source_name])
    {:ok, sections} = :escript.extract(String.to_charlist(source_path), [:compile_source])

    sections =
      Enum.map(sections, fn
        {:source, beam} -> {:beam, beam}
        section -> section
      end)

    compiled_path = Path.join([release.path, "bin", target_name])
    :ok = :escript.create(String.to_charlist(compiled_path), sections)
    File.chmod!(compiled_path, 0o755)

    release
  end

  defp copy_escript(release, source_name, target_name) do
    [shebang | lines] =
      "bin/#{source_name}"
      |> File.read!()
      |> String.split("\n")

    # The Elixir version of escript + start.boot requires the boot_var
    # RELEASE_LIB to be defined.
    rel_args = "-boot_var RELEASE_LIB $RUNNER_ROOT_DIR/lib"

    # escript reads emulator flags from the first %%! line only (line 2,
    # or line 3 when line 2 is a comment), so merge the release arguments
    # into the script's own %%! line instead of adding a second one.
    lines =
      case Enum.find_index(Enum.take(lines, 2), &String.starts_with?(&1, "%%!")) do
        nil ->
          ["%%! " <> rel_args | lines]

        idx ->
          List.update_at(lines, idx, fn "%%!" <> args ->
            "%%! " <> rel_args <> " " <> String.trim(args)
          end)
      end

    path = Path.join([release.path, "bin", target_name])
    File.write!(path, Enum.join([shebang | lines], "\n"))
    File.chmod!(path, 0o755)

    release
  end

  # The `:tar` built-in step in Mix Release does not currently add the
  # `etc` directory into the resulting tarball.  The workaround is to
  # add those to the `:overlays` key before running `:tar`.
  # See: https://hexdocs.pm/mix/1.13.4/Mix.Release.html#__struct__/0
  defp prepare_tar_overlays(release) do
    Map.update!(
      release,
      :overlays,
      &[
        "etc",
        "data",
        "plugins",
        "log",
        "bin/node_dump"
        | &1
      ]
    )
  end

  defp strip_dependency_beams(release) do
    umbrella_apps =
      Mix.Dep.Umbrella.loaded()
      |> MapSet.new(& &1.app)

    release.applications
    |> Stream.reject(fn {app, props} ->
      app in umbrella_apps || props[:otp_app?]
    end)
    |> Enum.each(fn {app, props} ->
      vsn = Keyword.fetch!(props, :vsn)
      ebin_path = Path.join([release.path, "lib", "#{app}-#{vsn}", "ebin"])

      for file <- File.ls!(ebin_path) do
        file = Path.join(ebin_path, file)
        binary = File.read!(file)

        with {:ok, binary} <- Mix.Release.strip_beam(binary, keep: ["Dbgi"], compress: true) do
          File.write!(file, binary)
        end
      end
    end)

    release
  end

  defp cleanup_release_package(release) do
    release.path
    |> List.wrap()
    |> Mix.Utils.extract_files("swagger*.{css,js}.map")
    |> Enum.each(&File.rm!/1)

    ## mix copies the whole ERTS bin, which contains some extra executables we don't want.
    executables_to_delete =
      MapSet.new([
        "dialyzer",
        "ct_run",
        "typer",
        "erlc"
      ])

    erts_bin_dir =
      [release.path, "erts-*", "bin"]
      |> Path.join()
      |> Path.wildcard()
      |> hd()

    erts_bin_dir
    |> File.ls!()
    |> Enum.filter(&(&1 in executables_to_delete))
    |> Enum.each(fn f ->
      f = Path.join(erts_bin_dir, f)
      File.rm!(f)
    end)

    ## mix copies `include` and `priv` dirs from apps, when they exist
    [release.path, "lib", "*", "include"]
    |> Path.join()
    |> Path.wildcard()
    |> Enum.each(&File.rm_rf!/1)

    ## Windows is not a supported platform, so the launchers mix generates for it
    ## are dead weight. remote.vm.args goes with them: bin/emqx.bat was its only
    ## reader, so once that is gone nothing in the release opens it.
    [
      [release.path, "bin", "emqx.bat"],
      [release.version_path, "env.bat"],
      [release.version_path, "elixir.bat"],
      [release.version_path, "iex.bat"],
      [release.version_path, "remote.vm.args"]
    ]
    |> Enum.map(&Path.join/1)
    |> Enum.each(&File.rm_rf!/1)

    release
  end

  #############################################################################
  #  Checks
  #############################################################################

  @doc """
  Equivalent to rebar3's `{xref_queries, _}`.
  """
  def xref_queries() do
    [
      {"E || \"mnesia\":\"dirty_delete.*\"/\".*\" : Fun", []},
      {"E || \"mnesia\":\"transaction\"/\".*\" : Fun", []},
      {"E || \"mnesia\":\"async_dirty\"/\".*\" : Fun", []},
      {"E || \"mnesia\":\"clear_table\"/\".*\" : Fun", []},
      {"E || \"mnesia\":\"create_table\"/\".*\" : Fun", []},
      {"E || \"mnesia\":\"delete_table\"/\".*\" : Fun", []}
    ]
  end

  @doc """
  Modules that should not be checked by dialyzer.
  """
  def dialyzer_excluded_mods() do
    [
      :emqx_exhook_v_2_hook_provider_client,
      :emqx_exhook_v_2_hook_provider_bhvr
    ]
  end

  @doc """
  Warnings such as "Expression produces a value of type bitstring(), but this value is
  unmatched" are not generated for these modules.
  They are still considered by dialyzer when referenced by other (checked) modules.
  """
  def dialyzer_excluded_mods_from_warnings() do
    [
      :DurableMessage,
      :DSBuiltinMetadata,
      :DSBuiltinSLReference,
      :DSBuiltinSLSkipstreamV1,
      :DSBuiltinSLSkipstreamV2,
      :DSMetadataCommon,
      :DurableSession,
      :ChannelInfo,
      :MQMessage
    ]
  end

  #############################################################################
  #  Helper functions
  #############################################################################

  defp template_vars(release, release_type, :bin = _package_type, edition_type) do
    [
      emqx_default_erlang_cookie: default_cookie(),
      emqx_configuration_doc: emqx_configuration_doc(edition_type, :root),
      emqx_configuration_doc_log: emqx_configuration_doc(edition_type, :log),
      platform_data_dir: "data",
      platform_etc_dir: "etc",
      platform_plugins_dir: "plugins",
      runner_bin_dir: "$RUNNER_ROOT_DIR/bin",
      emqx_etc_dir: "$BASE_RUNNER_ROOT_DIR/etc",
      runner_lib_dir: "$RUNNER_ROOT_DIR/lib",
      runner_log_dir: "$BASE_RUNNER_ROOT_DIR/log",
      runner_user: "",
      release_version: release.version,
      erts_vsn: release.erts_version,
      # FIXME: this is empty in `make emqx` ???
      erl_opts: "",
      emqx_description: emqx_description(release_type, edition_type),
      emqx_schema_mod: emqx_schema_mod(edition_type),
      is_enterprise: if(edition_type == :enterprise, do: "yes", else: "no")
    ] ++ build_info()
  end

  defp template_vars(release, release_type, :pkg = _package_type, edition_type) do
    [
      emqx_default_erlang_cookie: default_cookie(),
      emqx_configuration_doc: emqx_configuration_doc(edition_type, :root),
      emqx_configuration_doc_log: emqx_configuration_doc(edition_type, :log),
      platform_data_dir: "/var/lib/emqx",
      platform_etc_dir: "/etc/emqx",
      platform_plugins_dir: "/var/lib/emqx/plugins",
      runner_bin_dir: "/usr/bin",
      emqx_etc_dir: "/etc/emqx",
      runner_lib_dir: "$RUNNER_ROOT_DIR/lib",
      runner_log_dir: "/var/log/emqx",
      runner_user: "emqx",
      release_version: release.version,
      erts_vsn: release.erts_version,
      # FIXME: this is empty in `make emqx` ???
      erl_opts: "",
      emqx_description: emqx_description(release_type, edition_type),
      emqx_schema_mod: emqx_schema_mod(edition_type),
      is_enterprise: if(edition_type == :enterprise, do: "yes", else: "no")
    ] ++ build_info()
  end

  defp default_cookie() do
    "emqx50elixir"
  end

  defp emqx_description(release_type, edition_type) do
    case {release_type, edition_type} do
      {_, :enterprise} ->
        case get_emqx_flavor() do
          :official ->
            "EMQX Enterprise"

          flavor ->
            "EMQX Enterprise(#{flavor})"
        end
    end
  end

  defp emqx_configuration_doc(:enterprise, :root),
    do: "https://docs.emqx.com/en/enterprise/latest/configuration/configuration.html"

  defp emqx_configuration_doc(:enterprise, :log),
    do: "https://docs.emqx.com/en/enterprise/latest/configuration/logs.html"

  defp emqx_schema_mod(:enterprise), do: :emqx_conf_schema

  def jq_dep() do
    if enable_jq?(),
      do: [{:jq, github: "emqx/jq", tag: "v0.4.2", override: true}],
      else: []
  end

  def quicer_dep() do
    if enable_quicer?(),
      # in conflict with emqx and emqtt
      do: [
        {:quicer,
         github: "emqx/quic", tag: "0.4.13", override: true, system_env: quicer_build_env()}
      ],
      else: []
  end

  defp quicer_build_env() do
    case :os.type() do
      {:unix, :linux} ->
        # GCC 14.3 (el10 builder) reports a 'maybe-uninitialized' false positive
        # in the vendored msquic which compiles with -Werror; demote this one
        # diagnostic back to a warning. Remove when a quicer tag containing
        # emqx/quic#431 is picked up.
        [{"CFLAGS", "-Wno-error=maybe-uninitialized"}]

      _ ->
        # never hand the GCC-only flag to clang (macOS)
        []
    end
  end

  defp enable_jq?() do
    not Enum.any?([
      build_without_jq?()
    ])
  end

  def enable_quicer?() do
    "1" == System.get_env("BUILD_WITH_QUIC") or
      not build_without_quic?()
  end

  def enable_rocksdb?() do
    not build_without_rocksdb?()
  end

  def build_without_rocksdb?() do
    "1" == System.get_env("BUILD_WITHOUT_ROCKSDB")
  end

  def get_emqx_flavor() do
    case System.get_env("EMQX_FLAVOR") do
      nil -> :official
      "" -> :official
      flavor -> String.to_atom(flavor)
    end
  end

  defp do_pkg_vsn() do
    %{edition_type: edition_type} = check_profile!()
    basedir = Path.dirname(__ENV__.file)
    script = Path.join(basedir, "pkg-vsn.sh")
    os_cmd(script, [Atom.to_string(edition_type)])
  end

  defp os_cmd(script, args) do
    {str, 0} = System.cmd("bash", [script | args])
    String.trim(str)
  end

  defp build_without_jq?() do
    opt = System.get_env("BUILD_WITHOUT_JQ", "false")

    String.downcase(opt) != "false"
  end

  def build_without_quic?() do
    opt = System.get_env("BUILD_WITHOUT_QUIC", "false")

    String.downcase(opt) != "false"
  end

  defp from_rebar_to_eex_template(str) do
    # we must not consider surrounding space in the template var name
    # because some help strings contain informative variables that
    # should not be interpolated, and those have no spaces.
    Regex.replace(
      ~r/\{\{ ([a-zA-Z0-9_]+) \}\}/,
      str,
      "<%= \\g{1} %>"
    )
  end

  def has_app?(app) do
    case Application.ensure_loaded(app) do
      :ok ->
        true

      {:error, _} ->
        false
    end
  end

  defp build_info() do
    [
      build_info_arch: to_string(:erlang.system_info(:system_architecture)),
      build_info_wordsize: wordsize(),
      build_info_os: os_cmd("./scripts/get-distro.sh", []),
      build_info_erlang: otp_release(),
      build_info_elixir: System.version(),
      build_info_relform: System.get_env("EMQX_REL_FORM", "tgz")
    ]
  end

  # https://github.com/erlang/rebar3/blob/e3108ac187b88fff01eca6001a856283a3e0ec87/src/rebar_utils.erl#L142
  defp wordsize() do
    size =
      try do
        :erlang.system_info({:wordsize, :external})
      rescue
        ErlangError ->
          :erlang.system_info(:wordsize)
      end

    to_string(8 * size)
  end

  defp normalize_env!(test_env?) do
    env =
      case Mix.env() do
        :dev ->
          :"emqx-enterprise"

        env ->
          env
      end

    if test_env? do
      ensure_test_mix_env!()
    end

    Mix.env(env)
  end

  # As from Erlang/OTP 17, the OTP release number corresponds to the
  # major OTP version number. No erlang:system_info() argument gives
  # the exact OTP version.
  # https://www.erlang.org/doc/man/erlang.html#system_info_otp_release
  # https://github.com/erlang/rebar3/blob/e3108ac187b88fff01eca6001a856283a3e0ec87/src/rebar_utils.erl#L572-L577
  def otp_release() do
    major_version = System.otp_release()
    root_dir = to_string(:code.root_dir())

    [root_dir, "releases", major_version, "OTP_VERSION"]
    |> Path.join()
    |> File.read()
    |> case do
      {:error, _} ->
        major_version

      {:ok, version} ->
        version
        |> String.trim()
        |> String.split("**")
        |> List.first()
    end
  end

  defp dump_as_erl(term) do
    term
    |> then(&:io_lib.format("~0p", [&1]))
    |> :erlang.iolist_to_binary()
  end

  defp aliases() do
    [
      ct: "emqx.ct",
      cover: "emqx.cover",
      eunit: "emqx.eunit",
      proper: "emqx.proper",
      dialyzer: "emqx.dialyzer"
    ]
  end

  defp ensure_test_mix_env!() do
    Mix.env()
    |> to_string()
    |> then(fn env ->
      if String.ends_with?(env, "-test") do
        env
      else
        env <> "-test"
      end
    end)
    |> String.to_atom()
    |> Mix.env()
  end
end
