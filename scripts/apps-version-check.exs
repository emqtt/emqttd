#!/usr/bin/env elixir

defmodule AppsVersionCheck do
  @moduledoc """
  This script checks the versions from each of our umbrella applications and ensure they
  follow some conventions between EMQX releases.  It replaces the previous version that
  dealt with rebar3 configs:

  https://github.com/emqx/emqx/blob/abcebb7f76a6f5dfb099d05fea41cdf9489f0277/scripts/apps-version-check.sh

  # Usage

  Simply:

      $ scripts/apps-version-check.exs

  This script can also automatically fix version issues it finds.  For that, simply run:

      $ scripts/apps-version-check.exs --auto-fix

  # Conventions

  Let's say the latest release on the branch being examined is `RMajor.RMinor.RPatch`, or
  `LatestRelease` for short.

  1) We want that all app versions have the form `RMajor.RMinor.APatch`, where `APatch` is
     application-dependent.

  2) For a given application, if its version in `LatestRelease` was
     `RMajor.RMinor.APatch`, and it has production code changes since then, then its
     version at the next release must be `RMajor.RMinor.(APatch + 1)`.
  """

  # Matches a changed line that is neither blank nor an Erlang comment, at any indentation.
  # POSIX regex for `git diff -G`.
  @code_line_re "^[[:space:]]*[^[:space:]%]"

  def latest_release!() do
    case System.cmd("bash", ["./scripts/find-prev-rel-tag.sh"]) do
      {out, 0} ->
        git_ref = String.trim(out)
        vsn = git_ref |> String.replace(~r/^(e|v)/, "") |> Version.parse!()
        %{git_ref: git_ref, latest_release: vsn, target_release: target_release()}

      {_, 2} ->
        {out, 0} = System.cmd("env", ["-u", "PKG_VSN", "./pkg-vsn.sh", "--release"])
        target = out |> String.trim() |> Version.parse!()

        if target.patch != 0 do
          raise "No stable release tag found for #{target.major}.#{target.minor}; fetch release tags"
        end

        log("No stable release in #{target.major}.#{target.minor}; checking initial app versions")
        %{git_ref: nil, latest_release: target, target_release: target}

      {_, code} ->
        raise "Failed to find the previous release tag (exit #{code})"
    end
  end

  @doc """
  Determine the target major.minor from `./pkg-vsn.sh enterprise`.
  """
  def target_release() do
    {out, 0} = System.cmd("bash", ["-c", "./pkg-vsn.sh enterprise"])

    out
    |> String.trim()
    |> String.replace(~r/-.*$/, "")
    |> Version.parse!()
  end

  def mix_exs_at(filepath, git_ref) do
    System.cmd(
      "bash",
      ["-c", "git show '#{git_ref}:#{filepath}' 2>/dev/null"]
    )
    |> case do
      {out, 0} ->
        {:ok, out}

      {_, _} ->
        :error
    end
  end

  def get_version(mix_exs_contents) do
    %{"vsn" => vsn} = Regex.named_captures(~r/version: "(?<vsn>[^"]+)"/, mix_exs_contents)
    Version.parse!(vsn)
  end

  def get_plugin_release_version(file) do
    file
    |> File.read!()
    |> String.trim()
    |> Version.parse!()
  end

  def app_version_at(filepath, git_ref) do
    with {:ok, mix_exs_contents} <- mix_exs_at(filepath, git_ref) do
      get_version(mix_exs_contents)
    else
      _ -> :error
    end
  end

  def plugin_release_version_at(filepath, git_ref) do
    with {:ok, content} <- mix_exs_at(filepath, git_ref),
         {:ok, vsn} <- content |> String.trim() |> Version.parse() do
      vsn
    else
      _ -> :error
    end
  end

  def follows_convention?(vsn, context) do
    %{target_release: target, latest_release: latest_release} = context

    vsn.major == target.major &&
      (vsn.minor == target.minor || vsn.minor == latest_release.minor)
  end

  def has_valid_app_vsn?(app, context) do
    src_file = Path.join(["apps", app, "mix.exs"])

    if File.exists?(src_file) do
      do_has_valid_app_vsn?(app, context)
    else
      log("IGNORE: #{src_file} was deleted")
      true
    end
  end

  def has_changed_files?(app, context) do
    %{git_ref: git_ref} = context
    app_path = Path.join(["apps", app])

    {out, 0} =
      System.cmd(
        "git",
        [
          "diff",
          git_ref,
          "--ignore-blank-lines",
          "-G",
          @code_line_re,
          "--",
          "#{app_path}/src",
          "--",
          "#{app_path}/include",
          "--",
          ":(exclude)#{app_path}/mix.exs",
          "--",
          "#{app_path}/priv",
          "--",
          "#{app_path}/c_src"
        ]
      )

    out
    |> String.trim()
    |> String.split("\n", trim: true)
    |> Enum.count()
    |> Kernel.>(0)
  end

  def has_changed_plugin_files?(plugin, context) do
    %{git_ref: git_ref} = context
    plugin_path = Path.join(["plugins", plugin])

    {out, 0} =
      System.cmd(
        "git",
        [
          "diff",
          git_ref,
          "--ignore-blank-lines",
          "-G",
          @code_line_re,
          "--",
          "#{plugin_path}/src",
          "--",
          "#{plugin_path}/include",
          "--",
          ":(exclude)#{plugin_path}/mix.exs",
          "--",
          ":(exclude)#{plugin_path}/VERSION",
          "--",
          "#{plugin_path}/priv",
          "--",
          "#{plugin_path}/c_src"
        ]
      )

    out
    |> String.trim()
    |> String.split("\n", trim: true)
    |> Enum.count()
    |> Kernel.>(0)
  end

  def log_err(args) do
    IO.puts(IO.ANSI.format([:red, args]))
  end

  def log_debug(args) do
    debug = System.get_env("DEBUG", "0")

    if debug == "1" do
      IO.puts(IO.ANSI.format(args))
    end
  end

  def log(args) do
    IO.puts(IO.ANSI.format(args))
  end

  def fix_vsn(src_file, current_vsn, desired_vsn) do
    src_file
    |> File.read!()
    |> String.replace(
      ~r/version: "#{to_string(current_vsn)}"/,
      ~s/version: "#{to_string(desired_vsn)}"/
    )
    |> then(&File.write!(src_file, &1))
  end

  def fix_plugin_vsn(src_file, _current_vsn, desired_vsn) do
    File.write!(src_file, "#{desired_vsn}\n")
  end

  def do_has_valid_app_vsn?(app, %{git_ref: nil, latest_release: release} = context) do
    src_file = Path.join(["apps", app, "mix.exs"])
    current = src_file |> File.read!() |> get_version()
    desired = %{release | patch: 0, pre: [], build: nil}

    if current == desired do
      true
    else
      log_err("#{src_file}: app version must be #{desired} but got #{current}")
      Map.get(context, :auto_fix, false) && fix_vsn(src_file, current, desired)
      false
    end
  end

  def do_has_valid_app_vsn?(app, context) do
    %{
      latest_release: latest_release,
      target_release: target,
      git_ref: git_ref
    } = context

    src_file = Path.join(["apps", app, "mix.exs"])
    current_app_version = src_file |> File.read!() |> get_version()
    is_first_v6_release = latest_release.major < 6

    old_app_version = app_version_at(src_file, git_ref)
    current_follows_convention? = follows_convention?(current_app_version, context)

    old_follows_convention? =
      old_app_version != :error && follows_convention?(old_app_version, context)

    has_changes? = has_changed_files?(app, context)
    convention = "#{target.major}.#{target.minor}.PATCH_NUM"
    auto_fix? = Map.get(context, :auto_fix, false)

    cond do
      is_first_v6_release ->
        desired_version = Version.parse!("6.0.0")

        if current_app_version != desired_version do
          log_err("#{src_file}: app version must be 6.0.0 but got #{current_app_version}")
          auto_fix? && fix_vsn(src_file, current_app_version, desired_version)
          false
        else
          true
        end

      not current_follows_convention? ->
        log_err("#{src_file}: app version must be of form `#{convention}`")

        desired_version =
          target
          |> Map.put(:patch, 0)
          |> Map.put(:pre, [])

        auto_fix? && fix_vsn(src_file, current_app_version, desired_version)
        false

      old_app_version == :error ->
        log("IGNORE: #{src_file} is newly added")
        true

      old_app_version == current_app_version && has_changes? ->
        log_err("ERROR: #{src_file} needs a vsn bump")

        desired_version =
          old_app_version
          |> Map.update!(:patch, &(&1 + 1))

        auto_fix? && fix_vsn(src_file, current_app_version, desired_version)
        false

      old_app_version == current_app_version && not has_changes? ->
        log_debug("IGNORE: #{src_file}: no code changes in app")
        true

      not old_follows_convention? ->
        log("IGNORE: #{src_file}: old app version did not follow the convention #{convention}")
        true

      old_app_version.minor == current_app_version.minor &&
        current_app_version.patch != old_app_version.patch + 1 && has_changes? ->
        log_err([
          "#{src_file} non-strict semver version bump from ",
          "#{old_app_version} to #{current_app_version}"
        ])

        desired_version =
          old_app_version
          |> Map.update!(:patch, &(&1 + 1))

        auto_fix? && fix_vsn(src_file, current_app_version, desired_version)
        false

      :otherwise ->
        true
    end
  end

  def has_valid_plugin_release_vsn?(plugin, context) do
    plugin_dir = Path.join(["plugins", plugin])
    src_file = plugin_version_source(plugin_dir)

    cond do
      src_file == :none ->
        log("IGNORE: plugins/#{plugin} has no VERSION")
        true

      File.exists?(src_file) ->
        do_has_valid_plugin_release_vsn?(plugin, src_file, context)

      :otherwise ->
        log("IGNORE: #{src_file} was deleted")
        true
    end
  end

  def plugin_version_source(plugin_dir) do
    version_file = Path.join(plugin_dir, "VERSION")

    if File.exists?(version_file) do
      version_file
    else
      :none
    end
  end

  def do_has_valid_plugin_release_vsn?(_plugin, _src_file, %{git_ref: nil}), do: true

  def do_has_valid_plugin_release_vsn?(plugin, src_file, context) do
    %{git_ref: git_ref} = context

    current_release_version = get_plugin_release_version(src_file)
    old_release_version = plugin_release_version_at(src_file, git_ref)
    has_changes? = has_changed_plugin_files?(plugin, context)
    auto_fix? = Map.get(context, :auto_fix, false)

    cond do
      old_release_version == :error ->
        log("IGNORE: #{src_file} is newly added")
        true

      old_release_version == current_release_version && has_changes? ->
        log_err("ERROR: #{src_file} needs a plugin release version bump")

        desired_version =
          old_release_version
          |> Map.update!(:patch, &(&1 + 1))

        auto_fix? && fix_plugin_vsn(src_file, current_release_version, desired_version)

        false

      :otherwise ->
        true
    end
  end

  def main(argv) do
    {opts, _rest} = OptionParser.parse!(argv, strict: [auto_fix: :boolean])

    context =
      latest_release!()
      |> Map.put(:auto_fix, !!opts[:auto_fix])

    if System.get_env("DEBUG") == "1" do
      log("Context: #{inspect(context, pretty: true)}")
    end

    apps =
      "apps"
      |> File.ls!()
      |> Enum.filter(fn app ->
        ["apps", app]
        |> Path.join()
        |> File.dir?()
      end)

    plugins =
      "plugins"
      |> File.ls!()
      |> Enum.filter(fn plugin ->
        ["plugins", plugin]
        |> Path.join()
        |> File.dir?()
      end)

    invalid_apps =
      apps
      |> Enum.map(fn app -> Task.async(fn -> {app, has_valid_app_vsn?(app, context)} end) end)
      |> Task.await_many(:infinity)
      |> Enum.reject(fn {_app, valid?} -> valid? end)
      |> Enum.map(fn {app, _} -> "apps/#{app}" end)

    invalid_plugins =
      plugins
      |> Enum.map(fn app ->
        Task.async(fn -> {app, has_valid_plugin_release_vsn?(app, context)} end)
      end)
      |> Task.await_many(:infinity)
      |> Enum.reject(fn {_app, valid?} -> valid? end)
      |> Enum.map(fn {app, _} -> "plugins/#{app}" end)

    (invalid_apps ++ invalid_plugins)
    |> case do
      [] ->
        :ok

      invalid_entries ->
        log_err([
          "Errors were found\n",
          "Invalid apps/plugin-apps: \n",
          [inspect(invalid_entries, pretty: true), "\n"],
          "Run `./scripts/apps-version-check.exs --auto-fix` to automatically fix issues,",
          " or fix them manually."
        ])

        System.halt(1)
    end
  end
end

System.argv()
|> AppsVersionCheck.main()
