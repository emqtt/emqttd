%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_managed_certs_SUITE).

-compile([nowarn_export_all, export_all]).

-include_lib("eunit/include/eunit.hrl").
-include_lib("common_test/include/ct.hrl").
-include_lib("kernel/include/file.hrl").
-include_lib("emqx/include/asserts.hrl").
-include("emqx_config.hrl").

%%------------------------------------------------------------------------------
%% Defs
%%------------------------------------------------------------------------------

%%------------------------------------------------------------------------------
%% CT Boilerplate
%%------------------------------------------------------------------------------

all() ->
    emqx_common_test_helpers:all(?MODULE).

init_per_suite(TCConfig) ->
    Apps = emqx_cth_suite:start([emqx_conf], #{work_dir => emqx_cth_suite:work_dir(TCConfig)}),
    [{apps, Apps} | TCConfig].

end_per_suite(TCConfig) ->
    Apps = ?config(apps, TCConfig),
    ok = emqx_cth_suite:stop(Apps),
    ok.

%%------------------------------------------------------------------------------
%% Helper fns
%%------------------------------------------------------------------------------

mk_managed_certs_struct(?global_ns, Bundle) ->
    #{<<"bundle_name">> => Bundle};
mk_managed_certs_struct(Ns, Bundle) when is_binary(Ns) ->
    #{<<"namespace">> => Ns, <<"bundle_name">> => Bundle}.

file_mode(Path) ->
    {ok, #file_info{mode = Mode}} = file:read_file_info(Path),
    Mode band 8#7777.

%% Writes a file with the mode that the process umask gives, as a release
%% before the owner-only mode did.
write_file_with_default_mode(Path, Contents) ->
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, Contents),
    %% The default mode is wider than owner-only, unless the umask hides it.
    ok = file:change_mode(Path, 8#644).

%%------------------------------------------------------------------------------
%% Test cases
%%------------------------------------------------------------------------------

-doc """
Verifies that the key, the account key and the key password are written with
mode 0600, also when the file they replace has a wider mode, and that the
chain and the CA file get the default mode.
""".
t_private_files_owner_only(_TCConfig) ->
    Ns = <<"ns1">>,
    Bundle = <<"private_mode">>,
    Dir = emqx_managed_certs:dir(Ns, Bundle),
    KeyPath = filename:join(Dir, "key.pem"),
    write_file_with_default_mode(KeyPath, <<"old key">>),
    Files = #{
        key => <<"key">>,
        acc_key => <<"account key">>,
        key_password => <<"secret">>,
        chain => <<"chain">>,
        ca => <<"ca">>
    },
    ?assertEqual(ok, emqx_managed_certs:add_managed_files_v1(Ns, Bundle, Files)),
    ?assertEqual(8#600, file_mode(KeyPath)),
    ?assertEqual(8#600, file_mode(filename:join(Dir, "acc-key.pem"))),
    ?assertEqual(8#600, file_mode(filename:join(Dir, "key-password"))),
    ?assertEqual({ok, <<"key">>}, file:read_file(KeyPath)),
    Reference = filename:join(Dir, "reference"),
    ok = file:write_file(Reference, <<"reference">>),
    DefaultMode = file_mode(Reference),
    ?assertEqual(DefaultMode, file_mode(filename:join(Dir, "chain.pem"))),
    ?assertEqual(DefaultMode, file_mode(filename:join(Dir, "ca.pem"))),
    ok.

-doc """
Verifies that the boot-time pass sets mode 0600 on the private files of every
bundle, global and namespaced, and leaves the other files as they are.
""".
t_ensure_private_file_modes(_TCConfig) ->
    GlobalDir = emqx_managed_certs:dir(?global_ns, <<"bundle_g">>),
    NsDir = emqx_managed_certs:dir(<<"ns2">>, <<"bundle_ns">>),
    Private = [
        filename:join(GlobalDir, "key.pem"),
        filename:join(NsDir, "key.pem"),
        filename:join(NsDir, "acc-key.pem"),
        filename:join(NsDir, "key-password")
    ],
    Public = [
        filename:join(GlobalDir, "chain.pem"),
        filename:join(NsDir, "ca.pem")
    ],
    lists:foreach(
        fun(Path) -> write_file_with_default_mode(Path, <<"content">>) end,
        Private ++ Public
    ),
    ?assertEqual(ok, emqx_managed_certs:ensure_private_file_modes()),
    lists:foreach(fun(Path) -> ?assertEqual(8#600, file_mode(Path), Path) end, Private),
    lists:foreach(fun(Path) -> ?assertEqual(8#644, file_mode(Path), Path) end, Public),
    ok.

t_find_references(_TCConfig) ->
    Ns1 = <<"ns1">>,
    Ns2 = <<"ns2">>,
    Mk = fun(Ns, Bundle) -> mk_managed_certs_struct(Ns, Bundle) end,
    NsConfigs = #{
        ?global_ns => #{
            <<"a0">> => #{
                <<"a1">> => [
                    #{<<"managed_certs">> => Mk(?global_ns, <<"bundle1">>)},
                    [#{<<"managed_certs">> => Mk(?global_ns, <<"bundle2">>)}],
                    #{<<"ssl">> => #{<<"managed_certs">> => Mk(?global_ns, <<"bundle3">>)}}
                ],
                <<"a2">> => #{
                    <<"a3">> => #{<<"managed_certs">> => Mk(?global_ns, <<"bundle4">>)},
                    <<"a4">> => [#{<<"managed_certs">> => Mk(?global_ns, <<"bundle5">>)}],
                    <<"a5">> => #{<<"managed_certs">> => Mk(Ns1, <<"bundle4">>)}
                }
            },
            <<"b0">> => #{<<"managed_certs">> => Mk(?global_ns, <<"bundle6">>)},
            <<"c0">> => #{<<"managed_certs">> => Mk(Ns1, <<"bundle1">>)},
            <<"d0">> => #{
                <<"ssl_options">> => #{<<"managed_certs">> => Mk(?global_ns, <<"bundle7">>)}
            }
        },
        Ns1 => #{
            <<"a0">> => #{
                <<"a1">> => [
                    #{<<"managed_certs">> => Mk(Ns1, <<"bundle1">>)},
                    [#{<<"managed_certs">> => Mk(Ns1, <<"bundle2">>)}],
                    #{<<"ssl">> => #{<<"managed_certs">> => Mk(Ns1, <<"bundle3">>)}}
                ],
                <<"a2">> => #{
                    <<"a3">> => #{<<"managed_certs">> => Mk(Ns2, <<"bundle4">>)},
                    <<"a4">> => [#{<<"managed_certs">> => Mk(?global_ns, <<"bundle5">>)}],
                    <<"a5">> => #{<<"managed_certs">> => Mk(Ns1, <<"bundle4">>)},
                    <<"a6">> => #{<<"managed_certs">> => Mk(Ns1, <<"bundle1">>)}
                }
            }
        }
    },
    Refs = fun(Ns, Bundle) ->
        emqx_managed_certs:do_find_references(NsConfigs, Ns, Bundle)
    end,

    ?assertSameSet([], Refs(Ns2, <<"bundle1">>)),

    %% Same bundle name exists on multiple namespaces.
    ?assertSameSet(
        [{?global_ns, [<<"a0">>, <<"a2">>, <<"a3">>]}],
        Refs(?global_ns, <<"bundle4">>)
    ),
    ?assertSameSet(
        [{Ns1, [<<"a0">>, <<"a2">>, <<"a3">>]}],
        Refs(Ns2, <<"bundle4">>)
    ),

    %% Same reference on different namespaces
    ?assertSameSet(
        [
            {?global_ns, [<<"c0">>]},
            {Ns1, [<<"a0">>, <<"a1">>, 1]},
            {Ns1, [<<"a0">>, <<"a2">>, <<"a6">>]}
        ],
        Refs(Ns1, <<"bundle1">>)
    ),
    ?assertSameSet(
        [
            {?global_ns, [<<"a0">>, <<"a2">>, <<"a4">>, 1]},
            {Ns1, [<<"a0">>, <<"a2">>, <<"a4">>, 1]}
        ],
        Refs(?global_ns, <<"bundle5">>)
    ),

    %% Pretty path
    ?assertSameSet(
        [{?global_ns, [<<"a0">>, <<"a1">>, 3]}],
        Refs(?global_ns, <<"bundle3">>)
    ),
    ?assertSameSet(
        [{Ns1, [<<"a0">>, <<"a1">>, 3]}],
        Refs(Ns1, <<"bundle3">>)
    ),
    ?assertSameSet(
        [{?global_ns, [<<"d0">>]}],
        Refs(?global_ns, <<"bundle7">>)
    ),

    ok.
