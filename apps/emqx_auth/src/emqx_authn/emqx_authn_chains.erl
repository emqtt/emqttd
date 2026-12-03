%%--------------------------------------------------------------------
%% Copyright (c) 2021-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

%% @doc Authenticator management API module.
%% Authentication is a core functionality of MQTT,
%% the 'emqx' APP provides APIs for other APPs to implement
%% the authentication callbacks.
-module(emqx_authn_chains).

-behaviour(gen_server).

-include("emqx_authn_chains.hrl").
-include_lib("emqx/include/logger.hrl").
-include_lib("emqx/include/emqx_hooks.hrl").
-include_lib("emqx/include/emqx_external_trace.hrl").
-include_lib("stdlib/include/ms_transform.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").

-define(CONF_ROOT, ?EMQX_AUTHENTICATION_CONFIG_ROOT_NAME_ATOM).

-record(authenticator, {
    id :: binary(),
    provider :: module(),
    enable :: boolean(),
    precondition :: undefined | emqx_variform:compiled(),
    state :: map(),
    %% Whether this provider implements the optional user-management callbacks
    %% (add_user, delete_user, update_user, lookup_user, list_users, import_users).
    %% Declared by the provider at registration via register_provider/3 Opts;
    %% avoids an erlang:function_exported/3 probe on every dispatch.
    support_user_operations = false :: boolean()
}).

-record(chain, {
    name :: atom(),
    authenticators :: [#authenticator{}]
}).

%% The authentication entrypoint.
-export([
    authenticate/2
]).

%% Authenticator manager process start/stop
-export([
    start_link/0,
    stop/0,
    get_providers/0
]).

%% Authenticator management APIs
-export([
    register_provider/2,
    register_provider/3,
    register_providers/1,
    deregister_provider/1,
    deregister_providers/1,
    delete_chain/1,
    lookup_chain/1,
    list_chains/0,
    list_chain_names/0,
    create_authenticator/2,
    delete_authenticator/2,
    update_authenticator/3,
    lookup_authenticator/2,
    list_authenticators/1,
    move_authenticator/3,
    reorder_authenticator/2
]).

%% APIs for observer built_in_database
-export([
    import_users/3,
    add_user/3,
    delete_user/4,
    update_user/5,
    rotate_password/4,
    lookup_user/4,
    list_users/3
]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    handle_continue/2,
    terminate/2,
    code_change/3
]).

%% utility functions
-export([authenticator_id/1, metrics_id/2, global_chain/1]).

-export_type([
    authenticator_id/0,
    position/0,
    chain_name/0,
    authn_type/0
]).

-ifdef(TEST).
-compile(export_all).
-compile(nowarn_export_all).
-endif.

-define(CHAINS_TAB, emqx_authn_chains).

-define(TRACE_RESULT(Label, Result, Reason), begin
    ?TRACE_AUTHN(Label, #{
        result => (Result),
        reason => (Reason)
    }),
    Result
end).

-type chain_name() :: atom().
-type authenticator_id() :: binary().
-type position() :: front | rear | {before, authenticator_id()} | {'after', authenticator_id()}.
-type authn_type() :: atom() | {atom(), atom()}.
-type provider() :: module().
-type provider_opts() :: #{support_user_operations => boolean()}.
-type provider_spec() ::
    {authn_type(), module()} | {authn_type(), module(), provider_opts()}.

-type chain() :: #{
    name := chain_name(),
    authenticators := [authenticator()]
}.

-type authenticator() :: #{
    id := authenticator_id(),
    provider := provider(),
    enable := boolean(),
    state := map()
}.

-type config() :: emqx_authn_config:config().
-type state() :: #{atom() => term()}.
-type extra() :: #{
    is_superuser := boolean(),
    %% millisecond timestamp
    expire_at => pos_integer(),
    atom() => term()
}.
-type user_info() :: #{
    user_id := binary(),
    atom() => term()
}.

-type import_users_result() :: #{
    total := non_neg_integer(),
    success := non_neg_integer(),
    override := non_neg_integer(),
    skipped := non_neg_integer(),
    failed := non_neg_integer()
}.

-type maybe_namespace() :: emqx_config:maybe_namespace().

-export_type([authenticator/0, config/0, state/0, extra/0, user_info/0]).

%% Calls/casts/infos
-record(import_users, {chain_name, authenticator_id, filename}).
-record(add_user, {chain_name, authenticator_id, user_info}).
-record(delete_user, {chain_name, authenticator_id, namespace, user_id}).
-record(update_user, {chain_name, authenticator_id, namespace, user_id, user_info}).
-record(rotate_password, {chain_name, authenticator_id, namespace, user_id}).
-record(lookup_user, {chain_name, authenticator_id, namespace, user_id}).
-record(list_users, {chain_name, authenticator_id, fuzzy_params}).

%%------------------------------------------------------------------------------
%% Authenticate
%%------------------------------------------------------------------------------

authenticate(#{listener := Listener, protocol := Protocol} = Credential, _AuthResult) ->
    case get_authenticators(Listener, global_chain(Protocol)) of
        {ok, ChainName, Authenticators} ->
            case get_enabled(Authenticators) of
                [] ->
                    %% Empty chain means allowed anonymous access for legacy security profile,
                    %% and forbidden access for hardened security profile.
                    %%
                    %% Further authentication hooks may override this result
                    %% We return
                    %% {
                    %%   ok, %% to tell the hooks that we want to set a new AuthResult acc
                    %%   ok | {error, not_authorized} %% the actual new AuthResult acc
                    %% }
                    Result =
                        case emqx_security_profile:policy(authn_not_configured) of
                            allow -> ok;
                            deny -> {error, not_authorized}
                        end,
                    ?TRACE_RESULT("authentication_result", {ok, Result}, empty_chain);
                NAuthenticators ->
                    Result = do_authenticate(ChainName, NAuthenticators, Credential),
                    ?TRACE_RESULT("authentication_result", Result, chain_result)
            end;
        none ->
            Result =
                case emqx_security_profile:policy(authn_not_configured) of
                    allow -> ok;
                    deny -> {error, not_authorized}
                end,
            ?TRACE_RESULT("authentication_result", {ok, Result}, no_chain);
        no_table ->
            %% This basically means that authn app crashed or stopped or being restarted.
            ?TRACE_RESULT("authentication_result", {ok, {error, not_authorized}}, no_chain_table)
    end.

get_authenticators(Listener, Global) ->
    %% Under load, some clients may still execute this function
    %% while the authn app crashed or stopped and removed the table.
    %% So we handle this in restrictive manner (see authenticate/2).
    try ets:lookup(?CHAINS_TAB, Listener) of
        [#chain{name = Name, authenticators = Authenticators}] ->
            {ok, Name, Authenticators};
        _ ->
            try ets:lookup(?CHAINS_TAB, Global) of
                [#chain{name = Name, authenticators = Authenticators}] ->
                    {ok, Name, Authenticators};
                _ ->
                    none
            catch
                error:badarg ->
                    no_table
            end
    catch
        error:badarg ->
            no_table
    end.

get_enabled(Authenticators) ->
    [Authenticator || Authenticator <- Authenticators, Authenticator#authenticator.enable =:= true].

%%------------------------------------------------------------------------------
%% APIs
%%------------------------------------------------------------------------------

%% @doc Get all registered authentication providers.
-spec get_providers() -> #{authn_type() => module()}.
get_providers() ->
    call(get_providers).

%% @doc Get authenticator identifier from its config.
%% The authenticator config must contain a 'mechanism' key
%% and maybe a 'backend' key.
%% This function works with both parsed (atom keys) and raw (binary keys)
%% configurations.
-spec authenticator_id(config()) -> authenticator_id().
authenticator_id(Config) ->
    emqx_authn_config:authenticator_id(Config).

-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    %% Create chains ETS table here so that it belongs to the supervisor
    %% and survives `emqx_authn_chains` crashes.
    ok = create_chain_table(),
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec stop() -> ok.
stop() ->
    gen_server:stop(?MODULE).

%% @doc Register authentication providers.
%% A provider is a tuple of `AuthNType' the module which implements
%% the authenticator callbacks. An optional third element carries provider
%% metadata, currently just `support_user_operations'.
%% For example, ``[{{'password_based', redis}, emqx_authn_redis}]''
%% NOTE: Later registered provider may override earlier registered if they
%% happen to clash the same `AuthNType'.
-spec register_providers([provider_spec()]) -> ok | {error, term()}.
register_providers(Providers) ->
    call({register_providers, [normalize_provider_spec(P) || P <- Providers]}).

-spec register_provider(authn_type(), module()) -> ok.
register_provider(AuthNType, Provider) ->
    register_provider(AuthNType, Provider, #{}).

-spec register_provider(authn_type(), module(), provider_opts()) -> ok.
register_provider(AuthNType, Provider, Opts) ->
    register_providers([{AuthNType, Provider, Opts}]).

normalize_provider_spec({AuthNType, Module}) ->
    {AuthNType, Module, #{support_user_operations => false}};
normalize_provider_spec({AuthNType, Module, Opts}) ->
    SupportsUserOps = maps:get(support_user_operations, Opts, false),
    {AuthNType, Module, Opts#{support_user_operations => SupportsUserOps}}.

-spec deregister_providers([authn_type()]) -> ok.
deregister_providers(AuthNTypes) when is_list(AuthNTypes) ->
    call({deregister_providers, AuthNTypes}).

-spec deregister_provider(authn_type()) -> ok.
deregister_provider(AuthNType) ->
    deregister_providers([AuthNType]).

-spec delete_chain(chain_name()) -> ok | {error, term()}.
delete_chain(Name) ->
    call({delete_chain, Name}).

-spec lookup_chain(chain_name()) -> {ok, chain()} | {error, term()}.
lookup_chain(Name) ->
    case ets:lookup(?CHAINS_TAB, Name) of
        [] ->
            {error, {not_found, {chain, Name}}};
        [Chain] ->
            {ok, serialize_chain(Chain)}
    end.

-spec list_chains() -> {ok, [chain()]}.
list_chains() ->
    Chains = ets:tab2list(?CHAINS_TAB),
    {ok, [serialize_chain(Chain) || Chain <- Chains]}.

-spec list_chain_names() -> {ok, [atom()]}.
list_chain_names() ->
    Select = ets:fun2ms(fun(#chain{name = Name}) -> Name end),
    ChainNames = ets:select(?CHAINS_TAB, Select),
    {ok, ChainNames}.

-spec create_authenticator(chain_name(), config()) -> {ok, authenticator()} | {error, term()}.
create_authenticator(ChainName, Config) ->
    call({create_authenticator, ChainName, Config}).

-spec delete_authenticator(chain_name(), authenticator_id()) -> ok | {error, term()}.
delete_authenticator(ChainName, AuthenticatorID) ->
    call({delete_authenticator, ChainName, AuthenticatorID}).

-spec update_authenticator(chain_name(), authenticator_id(), config()) ->
    {ok, authenticator()} | {error, term()}.
update_authenticator(ChainName, AuthenticatorID, Config) ->
    call({update_authenticator, ChainName, AuthenticatorID, Config}).

-spec lookup_authenticator(chain_name(), authenticator_id()) ->
    {ok, authenticator()} | {error, term()}.
lookup_authenticator(ChainName, AuthenticatorID) ->
    case ets:lookup(?CHAINS_TAB, ChainName) of
        [] ->
            {error, {not_found, {chain, ChainName}}};
        [#chain{authenticators = Authenticators}] ->
            case lists:keyfind(AuthenticatorID, #authenticator.id, Authenticators) of
                false ->
                    {error, {not_found, {authenticator, AuthenticatorID}}};
                Authenticator ->
                    {ok, serialize_authenticator(Authenticator)}
            end
    end.

-spec list_authenticators(chain_name()) -> {ok, [authenticator()]} | {error, term()}.
list_authenticators(ChainName) ->
    case ets:lookup(?CHAINS_TAB, ChainName) of
        [] ->
            {error, {not_found, {chain, ChainName}}};
        [#chain{authenticators = Authenticators}] ->
            {ok, serialize_authenticators(Authenticators)}
    end.

-spec move_authenticator(chain_name(), authenticator_id(), position()) -> ok | {error, term()}.
move_authenticator(ChainName, AuthenticatorID, Position) ->
    call({move_authenticator, ChainName, AuthenticatorID, Position}).

-spec reorder_authenticator(chain_name(), [authenticator_id()]) -> ok.
reorder_authenticator(_ChainName, []) ->
    ok;
reorder_authenticator(ChainName, AuthenticatorIDs) ->
    call({reorder_authenticator, ChainName, AuthenticatorIDs}).

-spec import_users(
    chain_name(),
    authenticator_id(),
    {plain | hash, prepared_user_list | binary(), binary()}
) ->
    {ok, import_users_result()} | {error, term()}.
import_users(ChainName, AuthenticatorID, Filename) ->
    call(#import_users{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        filename = Filename
    }).

-spec add_user(chain_name(), authenticator_id(), user_info()) ->
    {ok, user_info()} | {error, term()}.
add_user(ChainName, AuthenticatorID, UserInfo) ->
    #{user_id := UserID} = UserInfo,
    case validate_user_id(UserID) of
        ok ->
            call(#add_user{
                chain_name = ChainName,
                authenticator_id = AuthenticatorID,
                user_info = UserInfo
            });
        Error ->
            Error
    end.

-spec delete_user(chain_name(), authenticator_id(), maybe_namespace(), binary()) ->
    ok | {error, term()}.
delete_user(ChainName, AuthenticatorID, Namespace, UserID) ->
    call(#delete_user{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        namespace = Namespace,
        user_id = UserID
    }).

-spec update_user(chain_name(), authenticator_id(), maybe_namespace(), binary(), map()) ->
    {ok, user_info()} | {error, term()}.
update_user(ChainName, AuthenticatorID, Namespace, UserID, NewUserInfo) ->
    call(#update_user{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        namespace = Namespace,
        user_id = UserID,
        user_info = NewUserInfo
    }).

-spec rotate_password(chain_name(), authenticator_id(), maybe_namespace(), binary()) ->
    {ok, user_info()} | {error, term()}.
rotate_password(ChainName, AuthenticatorID, Namespace, UserID) ->
    call(#rotate_password{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        namespace = Namespace,
        user_id = UserID
    }).

-spec lookup_user(chain_name(), authenticator_id(), maybe_namespace(), binary()) ->
    {ok, user_info()} | {error, term()}.
lookup_user(ChainName, AuthenticatorID, Namespace, UserID) ->
    call(#lookup_user{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        namespace = Namespace,
        user_id = UserID
    }).

-spec list_users(chain_name(), authenticator_id(), map()) -> {ok, [user_info()]} | {error, term()}.
list_users(ChainName, AuthenticatorID, FuzzyParams) ->
    call(#list_users{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        fuzzy_params = FuzzyParams
    }).

%%--------------------------------------------------------------------
%% gen_server callbacks
%%--------------------------------------------------------------------

init(_Opts) ->
    process_flag(trap_exit, true),
    Module = emqx_authn_config,
    ok = emqx_config_handler:add_handler([?CONF_ROOT], Module),
    ok = emqx_config_handler:add_handler([listeners, '?', '?', ?CONF_ROOT], Module),
    {ok, #{providers => #{}, init_done => false}, {continue, initialize_authentication}}.

handle_call(get_providers, _From, #{providers := Providers} = State) ->
    reply(Providers, State);
handle_call(
    {register_providers, Providers},
    _From,
    #{providers := Reg0} = State
) ->
    case lists:filter(fun({T, _, _}) -> maps:is_key(T, Reg0) end, Providers) of
        [] ->
            Reg = lists:foldl(
                fun({AuthNType, Module, Opts}, Pin) ->
                    Pin#{AuthNType => {Module, Opts}}
                end,
                Reg0,
                Providers
            ),
            reply(ok, State#{providers := Reg}, initialize_authentication);
        Clashes ->
            ClashSummary = [{T, M} || {T, M, _} <- Clashes],
            reply({error, {authentication_type_clash, ClashSummary}}, State)
    end;
handle_call({deregister_providers, AuthNTypes}, _From, #{providers := Providers} = State) ->
    reply(ok, State#{providers := maps:without(AuthNTypes, Providers)});
%% Do not handle anything else before initialization is done.
%% TODO convert gen_server to gen_statem
handle_call(_, _From, #{init_done := false, providers := Providers} = State) ->
    ProviderTypes = maps:keys(Providers),
    Chains = chain_configs(),
    ?SLOG(error, #{
        msg => "authentication_not_initialized",
        configured_provider_types => configured_provider_types(Chains),
        registered_provider_types => ProviderTypes
    }),
    reply({error, not_initialized}, State);
handle_call({delete_chain, ChainName}, _From, State) ->
    UpdateFun = fun(Chain) ->
        {_MatchedIDs, NewChain} = do_delete_authenticators(fun(_) -> true end, Chain),
        {ok, ok, NewChain}
    end,
    Reply = with_chain(ChainName, UpdateFun),
    reply(Reply, State);
handle_call({create_authenticator, ChainName, Config}, _From, #{providers := Providers} = State) ->
    UpdateFun = fun(Chain) ->
        handle_create_authenticator(Chain, Config, Providers)
    end,
    Reply = with_new_chain(ChainName, UpdateFun),
    reply(Reply, State);
handle_call({delete_authenticator, ChainName, AuthenticatorID}, _From, State) ->
    UpdateFun = fun(Chain) ->
        handle_delete_authenticator(Chain, AuthenticatorID)
    end,
    Reply = with_chain(ChainName, UpdateFun),
    reply(Reply, State);
handle_call({update_authenticator, ChainName, AuthenticatorID, Config}, _From, State) ->
    UpdateFun = fun(Chain) ->
        handle_update_authenticator(Chain, AuthenticatorID, Config)
    end,
    Reply = with_chain(ChainName, UpdateFun),
    reply(Reply, State);
handle_call({move_authenticator, ChainName, AuthenticatorID, Position}, _From, State) ->
    UpdateFun = fun(Chain) ->
        handle_move_authenticator(Chain, AuthenticatorID, Position)
    end,
    Reply = with_chain(ChainName, UpdateFun),
    reply(Reply, State);
handle_call({reorder_authenticator, ChainName, AuthenticatorIDs}, _From, State) ->
    UpdateFun = fun(Chain) ->
        handle_reorder_authenticator(Chain, AuthenticatorIDs)
    end,
    Reply = with_chain(ChainName, UpdateFun),
    reply(Reply, State);
handle_call(
    #import_users{chain_name = ChainName, authenticator_id = AuthenticatorID, filename = Filename},
    _From,
    State
) ->
    Reply = call_authenticator(ChainName, AuthenticatorID, import_users, [Filename]),
    reply(Reply, State);
handle_call(
    #add_user{chain_name = ChainName, authenticator_id = AuthenticatorID, user_info = UserInfo},
    _From,
    State
) ->
    Reply = call_authenticator(ChainName, AuthenticatorID, add_user, [UserInfo]),
    reply(Reply, State);
handle_call(
    #delete_user{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        namespace = Namespace,
        user_id = UserID
    },
    _From,
    State
) ->
    Reply = call_authenticator(ChainName, AuthenticatorID, delete_user, [Namespace, UserID]),
    reply(Reply, State);
handle_call(
    #update_user{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        namespace = Namespace,
        user_id = UserID,
        user_info = NewUserInfo
    },
    _From,
    State
) ->
    Reply = call_authenticator(ChainName, AuthenticatorID, update_user, [
        Namespace, UserID, NewUserInfo
    ]),
    reply(Reply, State);
handle_call(
    #rotate_password{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        namespace = Namespace,
        user_id = UserID
    },
    _From,
    State
) ->
    Reply = call_authenticator(ChainName, AuthenticatorID, rotate_password, [Namespace, UserID]),
    reply(Reply, State);
handle_call(
    #lookup_user{
        chain_name = ChainName,
        authenticator_id = AuthenticatorID,
        namespace = Namespace,
        user_id = UserID
    },
    _From,
    State
) ->
    Reply = call_authenticator(ChainName, AuthenticatorID, lookup_user, [Namespace, UserID]),
    reply(Reply, State);
handle_call(
    #list_users{
        chain_name = ChainName, authenticator_id = AuthenticatorID, fuzzy_params = FuzzyParams
    },
    _From,
    State
) ->
    Reply = call_authenticator(ChainName, AuthenticatorID, list_users, [FuzzyParams]),
    reply(Reply, State);
handle_call(Req, _From, State) ->
    ?SLOG(error, #{msg => "unexpected_call", call => Req}),
    {reply, ignored, State}.

handle_continue(initialize_authentication, #{init_done := true} = State) ->
    {noreply, State};
handle_continue(initialize_authentication, #{providers := Providers} = State) ->
    InitDone = initialize_authentication(Providers),
    {noreply, State#{init_done := InitDone}}.

handle_cast(Req, State) ->
    ?SLOG(error, #{msg => "unexpected_cast", cast => Req}),
    {noreply, State}.

handle_info(Info, State) ->
    ?SLOG(error, #{msg => "unexpected_info", info => Info}),
    {noreply, State}.

terminate(Reason, _State) ->
    case Reason of
        {shutdown, _} ->
            ok;
        Reason when Reason == normal; Reason == shutdown ->
            ok;
        Other ->
            ?SLOG(error, #{
                msg => "emqx_authentication_terminating",
                reason => Other
            })
    end,
    ok = unhook(),
    emqx_config_handler:remove_handler([?CONF_ROOT]),
    emqx_config_handler:remove_handler([listeners, '?', '?', ?CONF_ROOT]),
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%%------------------------------------------------------------------------------
%% Private functions
%%------------------------------------------------------------------------------

initialize_authentication(Providers) ->
    ProviderTypes = maps:keys(Providers),
    Chains = chain_configs(),
    HasProviders = has_providers_for_configs(Chains, ProviderTypes),
    do_initialize_authentication(Providers, Chains, HasProviders).

do_initialize_authentication(_Providers, _Chains, _HasProviders = false) ->
    false;
do_initialize_authentication(Providers, Chains, _HasProviders = true) ->
    ok = lists:foreach(
        fun({ChainName, ChainConfigs}) ->
            initialize_chain_authentication(Providers, ChainName, ChainConfigs)
        end,
        Chains
    ),
    ok = hook(),
    true.

initialize_chain_authentication(_Providers, _ChainName, []) ->
    ok;
initialize_chain_authentication(Providers, ChainName, AuthenticatorsConfig) ->
    lists:foreach(
        fun(AuthenticatorConfig) ->
            CreateResult = with_new_chain(ChainName, fun(Chain) ->
                handle_create_authenticator(Chain, AuthenticatorConfig, Providers)
            end),
            case CreateResult of
                {ok, _} ->
                    ok;
                {error, Reason} ->
                    ?SLOG(error, #{
                        msg => "failed_to_create_authenticator",
                        authenticator => authenticator_id(AuthenticatorConfig),
                        reason => Reason
                    })
            end
        end,
        to_list(AuthenticatorsConfig)
    ).

has_providers_for_configs(Chains, ProviderTypes) ->
    (configured_provider_types(Chains) -- ProviderTypes) =:= [].

configured_provider_types(Chains) ->
    {_, ChainConfs} = lists:unzip(Chains),
    ProviderTypes = lists:flatmap(
        fun provider_types_for_chain/1,
        ChainConfs
    ),
    lists:usort(ProviderTypes).

provider_types_for_chain(AuthConfig) ->
    Configs = to_list(AuthConfig),
    lists:map(
        fun(Config) ->
            provider_type_for_config(Config)
        end,
        Configs
    ).

provider_type_for_config(#{mechanism := Mechanism, backend := Backend}) ->
    {Mechanism, Backend};
provider_type_for_config(#{mechanism := Mechanism}) ->
    Mechanism.

handle_update_authenticator(Chain, AuthenticatorID, Config) ->
    #chain{authenticators = Authenticators} = Chain,
    case lists:keyfind(AuthenticatorID, #authenticator.id, Authenticators) of
        false ->
            {error, {not_found, {authenticator, AuthenticatorID}}};
        #authenticator{} = Authenticator ->
            case AuthenticatorID =:= authenticator_id(Config) of
                true ->
                    handle_update_authenticator2(Chain, Authenticator, Config);
                false ->
                    {error, change_of_authentication_type_is_not_allowed}
            end
    end.

handle_update_authenticator2(Chain, Authenticator, Config) ->
    #chain{authenticators = Authenticators} = Chain,
    #authenticator{id = AuthenticatorID, provider = Provider, state = ST} = Authenticator,
    NConfig = insert_user_group(Chain, Config),
    case compile_precondition(NConfig) of
        {ok, Precondition} ->
            case Provider:update(NConfig, ST) of
                {ok, NewST} ->
                    NewAuthenticator = Authenticator#authenticator{
                        state = NewST,
                        enable = maps:get(enable, NConfig),
                        precondition = Precondition
                    },
                    NewAuthenticators = replace_authenticator(
                        AuthenticatorID,
                        NewAuthenticator,
                        Authenticators
                    ),
                    NewChain = Chain#chain{authenticators = NewAuthenticators},
                    Result = {ok, serialize_authenticator(NewAuthenticator)},
                    {ok, Result, NewChain};
                {error, Reason} ->
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, #{cause => "bad_precondition_expression", reason => Reason}}
    end.

handle_delete_authenticator(Chain, AuthenticatorID) ->
    MatchFun = fun(#authenticator{id = ID}) ->
        ID =:= AuthenticatorID
    end,
    case do_delete_authenticators(MatchFun, Chain) of
        {[], NewChain} ->
            %% Idempotence intended
            {ok, ok, NewChain};
        {[AuthenticatorID], NewChain} ->
            {ok, ok, NewChain}
    end.

handle_move_authenticator(Chain, AuthenticatorID, Position) ->
    #chain{authenticators = Authenticators} = Chain,
    case do_move_authenticator(AuthenticatorID, Authenticators, Position) of
        {ok, NAuthenticators} ->
            NewChain = Chain#chain{authenticators = NAuthenticators},
            {ok, ok, NewChain};
        {error, Reason} ->
            {error, Reason}
    end.

handle_reorder_authenticator(Chain, AuthenticatorIDs) ->
    #chain{authenticators = Authenticators} = Chain,
    NAuthenticators =
        lists:filtermap(
            fun(ID) ->
                case lists:keyfind(ID, #authenticator.id, Authenticators) of
                    false ->
                        ?SLOG(error, #{msg => "authenticator_not_found", id => ID}),
                        false;
                    Authenticator ->
                        {true, Authenticator}
                end
            end,
            AuthenticatorIDs
        ),
    NewChain = Chain#chain{authenticators = NAuthenticators},
    {ok, ok, NewChain}.

handle_create_authenticator(Chain, Config, Providers) ->
    #chain{name = Name, authenticators = Authenticators} = Chain,
    AuthenticatorID = authenticator_id(Config),
    case lists:keymember(AuthenticatorID, #authenticator.id, Authenticators) of
        true ->
            {error, {already_exists, {authenticator, AuthenticatorID}}};
        false ->
            NConfig = insert_user_group(Chain, Config),
            case do_create_authenticator(AuthenticatorID, NConfig, Providers) of
                {ok, Authenticator} ->
                    NAuthenticators =
                        Authenticators ++
                            [Authenticator#authenticator{enable = maps:get(enable, Config)}],
                    ok = emqx_metrics_worker:create_metrics(
                        authn_metrics,
                        metrics_id(Name, AuthenticatorID),
                        [
                            {counter, total, [rate]},
                            {counter, success},
                            {counter, failed},
                            {counter, nomatch}
                        ]
                    ),
                    NewChain = Chain#chain{authenticators = NAuthenticators},
                    Result = {ok, serialize_authenticator(Authenticator)},
                    {ok, Result, NewChain};
                {error, Reason} ->
                    {error, Reason}
            end
    end.

do_authenticate(_ChainName, [], _) ->
    {ok, {error, not_authorized}};
do_authenticate(
    ChainName,
    [#authenticator{id = ID, provider = Module} = Authenticator | More],
    Credential
) ->
    MetricsID = metrics_id(ChainName, ID),
    %% For multi-step authentication mechanisms (SCRAM), we want to bump the total counter
    %% when handling the first packet, but not when handling further packets in the
    %% protocol.  The best we can infer with the information here is if the `auth_cache`
    %% has been tampered with by the backend, since it stores the authentication state.
    case Credential of
        #{auth_cache := AuthCache} when map_size(AuthCache) > 0 ->
            ok;
        _ ->
            emqx_metrics_worker:inc(authn_metrics, MetricsID, total)
    end,

    Result = ?EXT_TRACE_CLIENT_AUTHN_BACKEND(
        ?EXT_TRACE_ATTR(#{
            'client.clientid' => maps:get(clientid, Credential, undefined),
            'client.username' => maps:get(username, Credential, undefined),
            'authn.authenticator' => ID,
            'authn.chain' => ChainName,
            'authn.module' => Module
        }),
        fun() ->
            try authenticate_with_provider(Authenticator, Credential) of
                ignore ->
                    ok = emqx_metrics_worker:inc(authn_metrics, MetricsID, nomatch),
                    ?EXT_TRACE_ADD_ATTRS(#{'authn.result' => ignore}),
                    ignore;
                Res ->
                    %% {ok, Extra}
                    %% {ok, Extra, AuthData}
                    %% {continue, AuthCache}
                    %% {continue, AuthData, AuthCache}
                    %% {error, Reason}
                    case Res of
                        {ok, _} ->
                            emqx_metrics_worker:inc(authn_metrics, MetricsID, success),
                            ?EXT_TRACE_ADD_ATTRS(#{'authn.result' => ok});
                        {ok, _, _} ->
                            emqx_metrics_worker:inc(authn_metrics, MetricsID, success),
                            ?EXT_TRACE_ADD_ATTRS(#{'authn.result' => ok});
                        {error, ErrReason} ->
                            ?TRACE_AUTHN_THROTTLE(warning, ID, authenticator_rejection, #{
                                authenticator => ID,
                                provider => Module,
                                reason => ErrReason
                            }),
                            emqx_metrics_worker:inc(authn_metrics, MetricsID, failed),
                            ?EXT_TRACE_ADD_ATTRS(#{'authn.result' => error}),
                            ?EXT_TRACE_SET_STATUS_ERROR();
                        _ ->
                            ?EXT_TRACE_ADD_ATTRS(#{'authn.result' => ok}),
                            ok
                    end,
                    {stop, Res}
            catch
                Class:Reason:Stacktrace ->
                    ?TRACE_AUTHN(
                        warning,
                        "authenticator_error",
                        maybe_add_stacktrace(
                            Class,
                            #{
                                exception => Class,
                                reason => Reason,
                                authenticator => ID
                            },
                            Stacktrace
                        )
                    ),
                    FailureResult = emqx_authn_utils:backend_failure_result(),
                    inc_failure_metric(MetricsID, FailureResult),
                    maybe_stop_on_failure(FailureResult)
            end
        end,
        []
    ),
    case Result of
        ignore -> do_authenticate(ChainName, More, Credential);
        {stop, _} -> Result
    end.

inc_failure_metric(MetricsID, ignore) ->
    emqx_metrics_worker:inc(authn_metrics, MetricsID, nomatch);
inc_failure_metric(MetricsID, {error, _}) ->
    emqx_metrics_worker:inc(authn_metrics, MetricsID, failed).

maybe_stop_on_failure(ignore) ->
    ignore;
maybe_stop_on_failure({error, _} = Error) ->
    {stop, Error}.

maybe_add_stacktrace('throw', Data, _Stacktrace) ->
    Data;
maybe_add_stacktrace(_, Data, Stacktrace) ->
    Data#{stacktrace => Stacktrace}.

check_precondition(undefined, _) ->
    {ok, true};
check_precondition(Precondition, Credential0) ->
    Credential = emqx_auth_template:rename_client_info_vars(Credential0),
    case emqx_variform:render(Precondition, Credential) of
        {ok, <<"true">>} ->
            {ok, true};
        Other ->
            Other
    end.

authenticate_with_provider(#authenticator{precondition = Precondition} = A, Credential) ->
    case check_precondition(Precondition, Credential) of
        {ok, true} ->
            do_authenticate_with_provider(A, Credential);
        {error, _} = Error ->
            ?TRACE_AUTHN("precondition_error", #{
                authenticator => A#authenticator.id,
                expression => emqx_variform:decompile(Precondition),
                result => Error
            }),
            emqx_authn_utils:backend_failure_result();
        {ok, Other} ->
            ?TRACE_AUTHN("precondition_not_met", #{
                authenticator => A#authenticator.id,
                expression => emqx_variform:decompile(Precondition),
                result => Other
            }),
            ignore
    end.

do_authenticate_with_provider(
    #authenticator{id = ID, provider = Provider, state = State}, Credential
) ->
    AuthnResult = Provider:authenticate(Credential, State),
    ?TRACE_AUTHN("authenticator_result", #{
        authenticator => ID,
        result => emqx_utils:redact(AuthnResult)
    }),
    AuthnResult.

reply(Reply, State) ->
    {reply, Reply, State}.

reply(Reply, State, Continue) ->
    {reply, Reply, State, {continue, Continue}}.

save_chain(#chain{
    name = Name,
    authenticators = []
}) ->
    ets:delete(?CHAINS_TAB, Name);
save_chain(#chain{} = Chain) ->
    ets:insert(?CHAINS_TAB, Chain).

create_chain_table() ->
    try
        _ = ets:new(?CHAINS_TAB, [
            named_table,
            set,
            public,
            {keypos, #chain.name},
            {read_concurrency, true}
        ]),
        ok
    catch
        error:badarg -> ok
    end.

global_chain(mqtt) ->
    'mqtt:global';
global_chain('mqtt-sn') ->
    'mqtt-sn:global';
global_chain(coap) ->
    'coap:global';
global_chain(lwm2m) ->
    'lwm2m:global';
global_chain(stomp) ->
    'stomp:global';
global_chain(ocpp) ->
    'ocpp:global';
global_chain(gbt32960) ->
    'gbt32960:global';
global_chain(jt808) ->
    'jt808:global';
global_chain(nats) ->
    'nats:global';
global_chain(GwName) ->
    error({invalid_protocol_name, GwName}).

hook() ->
    ok = emqx_hooks:put('client.authenticate', {?MODULE, authenticate, []}, ?HP_AUTHN).

unhook() ->
    ok = emqx_hooks:del('client.authenticate', {?MODULE, authenticate, []}).

do_create_authenticator(AuthenticatorID, Config, Providers) ->
    Type = authn_type(Config),
    case maps:get(Type, Providers, undefined) of
        undefined ->
            {error, #{cause => "no_available_provider", type => Type}};
        {Provider, Opts} ->
            do_create_authenticator2(AuthenticatorID, Config, Provider, Opts)
    end.

%% Compile precondition and create authenticator
do_create_authenticator2(AuthenticatorID, Config, Provider, Opts) ->
    case compile_precondition(Config) of
        {ok, Precondition} ->
            do_create_authenticator3(AuthenticatorID, Config, Provider, Opts, Precondition);
        {error, Reason} ->
            {error, #{cause => "bad_precondition_expression", reason => Reason}}
    end.

%% Create authenticator with precondition
do_create_authenticator3(AuthenticatorID, Config, Provider, Opts, Precondition) ->
    #{enable := Enable} = Config,
    SupportsUserOps = maps:get(support_user_operations, Opts, false),
    try Provider:create(AuthenticatorID, Config) of
        {ok, State} ->
            Authenticator = #authenticator{
                id = AuthenticatorID,
                provider = Provider,
                enable = Enable,
                state = State,
                precondition = Precondition,
                support_user_operations = SupportsUserOps
            },
            {ok, Authenticator};
        {error, Reason} ->
            {error, Reason}
    catch
        _Class:Reason:Stacktrace ->
            ?SLOG(
                warning,
                #{
                    msg => "create_authenticator_error",
                    authenticator => AuthenticatorID,
                    reason => Reason,
                    stacktrace => Stacktrace
                }
            ),
            {error, #{cause => "create_authenticator_error", reason => Reason}}
    end.

compile_precondition(Config) ->
    Expr = maps:get(precondition, Config, undefined),
    do_compile_precondition(Expr).

do_compile_precondition(undefined) ->
    {ok, undefined};
do_compile_precondition(<<>>) ->
    {ok, undefined};
do_compile_precondition(Expr) ->
    case emqx_variform:compile(Expr) of
        {ok, Compiled} ->
            {ok, Compiled};
        {error, Reason} ->
            {error, Reason}
    end.

do_delete_authenticators(MatchFun, #chain{name = Name, authenticators = Authenticators} = Chain) ->
    {Matching, Others} = lists:partition(MatchFun, Authenticators),

    MatchingIDs = lists:map(
        fun(#authenticator{id = ID}) -> ID end,
        Matching
    ),

    ok = lists:foreach(
        fun(#authenticator{id = ID} = Authenticator) ->
            do_destroy_authenticator(Authenticator),
            emqx_metrics_worker:clear_metrics(authn_metrics, metrics_id(Name, ID))
        end,
        Matching
    ),
    {MatchingIDs, Chain#chain{authenticators = Others}}.

do_destroy_authenticator(#authenticator{provider = Provider, state = State}) ->
    _ = Provider:destroy(State),
    ok.

replace_authenticator(ID, Authenticator, Authenticators) ->
    lists:keyreplace(ID, #authenticator.id, Authenticators, Authenticator).

do_move_authenticator(ID, Authenticators, Position) ->
    case lists:keytake(ID, #authenticator.id, Authenticators) of
        false ->
            {error, {not_found, {authenticator, ID}}};
        {value, Authenticator, NAuthenticators} ->
            case Position of
                ?CMD_MOVE_FRONT ->
                    {ok, [Authenticator | NAuthenticators]};
                ?CMD_MOVE_REAR ->
                    {ok, NAuthenticators ++ [Authenticator]};
                ?CMD_MOVE_BEFORE(RelatedID) ->
                    insert(Authenticator, NAuthenticators, ?CMD_MOVE_BEFORE(RelatedID), []);
                ?CMD_MOVE_AFTER(RelatedID) ->
                    insert(Authenticator, NAuthenticators, ?CMD_MOVE_AFTER(RelatedID), [])
            end
    end.

insert(_, [], {_, RelatedID}, _) ->
    {error, {not_found, {authenticator, RelatedID}}};
insert(
    Authenticator,
    [#authenticator{id = RelatedID} = Related | Rest],
    {Relative, RelatedID},
    Acc
) ->
    case Relative of
        before ->
            {ok, lists:reverse(Acc) ++ [Authenticator, Related | Rest]};
        'after' ->
            {ok, lists:reverse(Acc) ++ [Related, Authenticator | Rest]}
    end;
insert(Authenticator, [Authenticator0 | More], {Relative, RelatedID}, Acc) ->
    insert(Authenticator, More, {Relative, RelatedID}, [Authenticator0 | Acc]).

with_new_chain(ChainName, Fun) ->
    case ets:lookup(?CHAINS_TAB, ChainName) of
        [] ->
            Chain = #chain{name = ChainName, authenticators = []},
            do_with_chain(Fun, Chain);
        [Chain] ->
            do_with_chain(Fun, Chain)
    end.

with_chain(ChainName, Fun) ->
    case ets:lookup(?CHAINS_TAB, ChainName) of
        [] ->
            {error, {not_found, {chain, ChainName}}};
        [Chain] ->
            do_with_chain(Fun, Chain)
    end.

do_with_chain(Fun, Chain) ->
    try
        case Fun(Chain) of
            {ok, Result} ->
                Result;
            {ok, Result, NewChain} ->
                save_chain(NewChain),
                Result;
            {error, _} = Error ->
                Error
        end
    catch
        Class:Reason:Stk ->
            {error, {exception, {Class, Reason, Stk}}}
    end.

call_authenticator(ChainName, AuthenticatorID, Func, Args) ->
    Fun =
        fun(#chain{authenticators = Authenticators}) ->
            case lists:keyfind(AuthenticatorID, #authenticator.id, Authenticators) of
                false ->
                    {error, {not_found, {authenticator, AuthenticatorID}}};
                #authenticator{support_user_operations = false} ->
                    {error, unsupported_operation};
                #authenticator{provider = Provider, state = State} ->
                    Arity = length(Args) + 1,
                    case erlang:function_exported(Provider, Func, Arity) of
                        true -> {ok, erlang:apply(Provider, Func, Args ++ [State])};
                        false -> {error, unsupported_operation}
                    end
            end
        end,
    with_chain(ChainName, Fun).

serialize_chain(#chain{
    name = Name,
    authenticators = Authenticators
}) ->
    #{
        name => Name,
        authenticators => serialize_authenticators(Authenticators)
    }.

serialize_authenticators(Authenticators) ->
    [serialize_authenticator(Authenticator) || Authenticator <- Authenticators].

serialize_authenticator(#authenticator{
    id = ID,
    provider = Provider,
    enable = Enable,
    state = State
}) ->
    #{
        id => ID,
        provider => Provider,
        enable => Enable,
        state => State
    }.

authn_type(#{mechanism := Mechanism, backend := Backend}) ->
    {Mechanism, Backend};
authn_type(#{mechanism := Mechanism}) ->
    Mechanism.

insert_user_group(
    Chain,
    Config = #{
        mechanism := password_based,
        backend := built_in_database
    }
) ->
    Config#{user_group => Chain#chain.name};
insert_user_group(_Chain, Config) ->
    Config.

metrics_id(ChainName, AuthenticatorId) ->
    iolist_to_binary([atom_to_binary(ChainName), <<"-">>, AuthenticatorId]).

chain_configs() ->
    [global_chain_config() | listener_chain_configs()].

global_chain_config() ->
    {?GLOBAL, emqx:get_config([?EMQX_AUTHENTICATION_CONFIG_ROOT_NAME_ATOM], [])}.

listener_chain_configs() ->
    lists:map(
        fun({ListenerID, _}) ->
            {ListenerID, emqx:get_config(auth_config_path(ListenerID), [])}
        end,
        emqx_listeners:list()
    ).

auth_config_path(ListenerID) ->
    Names = [
        binary_to_existing_atom(N, utf8)
     || N <- binary:split(atom_to_binary(ListenerID), <<":">>)
    ],
    [listeners] ++ Names ++ [?EMQX_AUTHENTICATION_CONFIG_ROOT_NAME_ATOM].

to_list(undefined) -> [];
to_list(M) when M =:= #{} -> [];
to_list(M) when is_map(M) -> [M];
to_list(L) when is_list(L) -> L.

call(Call) -> gen_server:call(?MODULE, Call, infinity).

validate_user_id(<<"">>) -> {error, invalid_user_id};
validate_user_id(_) -> ok.
