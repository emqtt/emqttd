%%--------------------------------------------------------------------
%% Copyright (c) 2025-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_ds_optimistic_tx).
-moduledoc """
This module implements a per-shard singleton process
facilitating optimistic transactions. This process is dynamically
spawned on the leader node.

Optimistic transaction leader tracks recent writes and verifies
transactions from the clients. Transactions containing reads that
may race with the recently updated topics are rejected. Valid
transactions are "cooked" and added to the buffer.

Buffer is periodically flushed in a single call to the backend.

Leader is also tasked with keeping and incrementing the transaction
serial for the pending transactions. The latest serial is committed
to the storage together with the batches.

Potential split brain situations are handled optimistically: the
backend can reject flush request.
""".

%% API:
-export([
    ls/0,
    config_change/1,
    start_link/3,

    where/2,

    dirty_append/3,
    add_generation/1,

    new_kv_tx_ctx/5,
    commit_kv_tx/4,
    tx_commit_outcome/1,

    del_batch/5,
    del_batch_outcome/1,

    get_monotonic_timestamp/0
]).

%% Internal exports
-export([
    init/4,
    is_normal_exit/1,
    terminate/1,
    code_change/2,
    loop/1
]).

%% Debugging (dangerous!)
-export([
    conflict_stats/2,
    dump_conflicts/4
]).

%% System exports
-export([
    system_continue/3,
    system_terminate/4,
    system_code_change/4
]).

-export_type([
    tx/0,
    ctx/0,
    serial/0,
    runtime_config/0,
    batch/0,
    tx_prepare_opts/0,
    del_batch_prepare_opts/0
]).

-include("emqx_ds.hrl").
-include("emqx_ds_builtin_tx.hrl").
-include("emqx_ds_optimistic_tx_internals.hrl").
-include_lib("snabbkaffe/include/snabbkaffe.hrl").
-include("../gen_src/DSBuiltinMetadata.hrl").

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

%%================================================================================
%% Type declarations
%%================================================================================

-type tx() :: #ds_tx{}.

-type serial() :: integer().

-type batch() :: [{emqx_ds:generation(), [_CookedTx]}].

%% Get the last committed transaction ID on the local replica
-callback otx_get_tx_serial(emqx_ds:db(), emqx_ds:shard()) ->
    {ok, serial()} | undefined.

-type tx_prepare_opts() :: #{max_ops := pos_integer() | infinity}.

-type del_batch_prepare_opts() :: #{batch_size := pos_integer()}.

%% Cook a raw transaction into a data structure that will be stored in
%% the buffer until flush.
-callback otx_prepare_tx(
    {emqx_ds:db(), emqx_ds:shard()},
    emqx_ds:generation(),
    _SerialBin :: binary(),
    emqx_ds:tx_ops(),
    tx_prepare_opts()
) ->
    {ok, _CookedTx} | emqx_ds:error(_).

%% Cook a raw del_batch request, the ops will be stored in the buffer
%% until flush.
-callback otx_prepare_del_batch(
    emqx_ds:db(),
    emqx_ds:ds_specific_stream(),
    {emqx_ds:topic(), emqx_ds:time(), emqx_ds:time() | infinity},
    del_batch_prepare_opts()
) ->
    {ok, boolean(), _CookedTx} | emqx_ds:error(_).

%% Commit a batch of cooked transactions to the storage.
-callback otx_commit_tx_batch(
    {emqx_ds:db(), emqx_ds:shard()},
    _OldSerial :: serial(),
    _NewSerial :: serial(),
    _NewTimestamp :: emqx_ds:time(),
    batch()
) ->
    ok | emqx_ds:error(_).

-callback otx_add_generation(emqx_ds:db(), emqx_ds:shard(), emqx_ds:time()) ->
    ok | emqx_ds:error(_).

%% Lookup a value identified by topic and timestamp. This callback is
%% executed only on the leader node.
-callback otx_lookup_ttv(
    {emqx_ds:db(), emqx_ds:shard()},
    emqx_ds:generation(),
    emqx_ds:topic(),
    emqx_ds:time()
) ->
    {ok, binary()} | undefined | emqx_ds:error(_).

%% Configuration that can be changed in the runtime.
-type runtime_config() :: #{
    flush_interval := non_neg_integer(),
    idle_flush_interval := non_neg_integer(),
    max_items := pos_integer(),
    conflict_window := pos_integer(),
    olp_max_mql := pos_integer() | infinity,
    olp_max_ops := pos_integer()
}.

%% Executed by the leader when it updates its runtime config
-callback otx_get_runtime_config(emqx_ds:db()) -> runtime_config().

%% Executed in the leader process when it attempts to step up.
-callback otx_become_leader(emqx_ds:db(), emqx_ds:shard()) ->
    {ok, serial(), emqx_ds:time()} | {error, _}.

%% Executed by the leader
-callback otx_get_latest_generation(emqx_ds:db(), emqx_ds:shard()) -> emqx_ds:generation().

%% Executed by the readers
-callback otx_get_leader(emqx_ds:db(), emqx_ds:shard()) -> pid() | undefined.

%% Executed by the leader prior to flush. `true': ok, leader can write
%% more data, `false': quota exceeded. Input parameter is the
%% `db_group' of the DB.
-callback otx_check_soft_quota(_DBGroup) -> boolean().

-type ctx() :: #kv_tx_ctx{}.
-type process_ref() :: pid() | atom() | {atom(), node()}.
-type leader() :: process_ref() | undefined.

%% Timeouts
%%   Flush pending transactions to the storage:
-define(timeout_flush, timeout_flush).
-define(timeout_quota_check, timeout_quota_check).

-record(gen_data, {
    dirty_w :: emqx_ds_tx_conflict_trie:t(),
    dirty_d :: emqx_ds_tx_conflict_trie:t(),
    buffer = [],
    pending_replies = []
}).

-type gen_data() :: #gen_data{}.

-type generations() :: #{emqx_ds:generation() => gen_data()}.

-record(d, {
    parent :: pid(),
    version :: string(),
    db :: emqx_ds:db(),
    shard :: emqx_ds:shard(),
    cbm :: module(),
    metrics :: emqx_ds_builtin_metrics:shard_metrics_id(),
    %% Timestamp when the FSM changed state from idle to pending, used
    %% to estimate latency induced by buffering:
    entered_pending_at :: integer() | undefined,
    flush_interval :: pos_integer(),
    idle_flush_interval :: pos_integer(),
    rotate_interval :: pos_integer(),
    announce_interval :: pos_integer(),
    max_items :: pos_integer(),
    last_rotate_ts,
    n_items = 0,
    serial :: non_neg_integer() | undefined,
    timestamp :: emqx_ds:time() | undefined,
    committed_serial :: non_neg_integer() | undefined,
    pending_dirty = [] :: [dirty_append()],
    gens = #{} :: generations(),
    %% `true' = writes are allowed, `false' = writes are not allowed
    is_within_quota :: boolean() | undefined,
    %% This timer activates while `is_within_quota' = `false'. This
    %% timer is used to periodacally re-check the quota:
    quota_check_timer :: reference() | undefined,
    %% Overload protection:
    olp_max_mql :: pos_integer() | infinity,
    olp_max_ops :: pos_integer()
}).
-type d() :: #d{}.

-define(ds_tx_monotonic_ts, ds_tx_monotonic_ts).

%% Entry that is stored in the process dictionary of a process that
%% initiated commit of the transaction:
-define(pending_commit_timer, emqx_ds_optimistic_tx_pending_commit).

-record(cast_dirty_append, {
    reply_to :: pid() | reference() | undefined,
    ref :: reference() | undefined,
    data :: emqx_ds:dirty_append_data(),
    reserved
}).
-type dirty_append() :: #cast_dirty_append{}.

-type del_batch() :: #ds_del_batch{}.

-record(call_add_generation, {}).
-record(call_conflict_stats, {}).
-record(call_dump_conflicts, {gen :: emqx_ds:generation(), kind :: w | d}).

%%================================================================================
%% API functions
%%================================================================================

-spec where(emqx_ds:db(), emqx_ds:shard()) -> pid() | undefined.
where(DB, Shard) ->
    gproc:where(?name(DB, Shard)).

-spec start_link(emqx_ds:db(), emqx_ds:shard(), module()) -> {ok, pid()}.
start_link(DB, Shard, CBM) ->
    case where(DB, Shard) of
        undefined ->
            proc_lib:start_link(emqx_ds_optimistic_tx_wrapper, init, [self(), DB, Shard, CBM]);
        Pid when is_pid(Pid) ->
            {error, {already_started, Pid}}
    end.

-spec ls() -> [{emqx_ds:db(), emqx_ds:shard()}].
ls() ->
    MS = {{?name('$1', '$2'), '_', '_'}, [], [{{'$1', '$2'}}]},
    gproc:select({local, names}, [MS]).

-doc """
Notify local workers that DB config has changed.

The backends can call this function from `CBM:update_db_config`.
""".
-spec config_change(emqx_ds:db()) -> ok.
config_change(DB) ->
    MS = {{?name(DB, '_'), '$1', '_'}, [], ['$1']},
    lists:foreach(
        fun(Server) ->
            cast(Server, config_change)
        end,
        gproc:select({local, names}, [MS])
    ).

-spec dirty_append(leader(), emqx_ds:dirty_append_opts(), emqx_ds:dirty_append_data()) ->
    reference() | noreply.
dirty_append(Leader, Opts, Data = [{_, ?ds_tx_ts_monotonic, _} | _]) ->
    Reply = maps:get(reply, Opts, true),
    case Leader of
        P when P =/= undefined ->
            case Reply of
                true ->
                    Alias = Result = monitor(process, Leader, [{alias, reply_demonitor}]);
                false ->
                    Alias = undefined,
                    Result = noreply
            end,
            cast(Leader, #cast_dirty_append{
                reply_to = Alias,
                ref = Alias,
                data = Data
            }),
            Result;
        undefined when Reply ->
            Ref = make_ref(),
            reply_error(self(), Ref, dirty, recoverable, leader_down),
            Ref;
        undefined ->
            noreply
    end.

-spec add_generation(leader()) -> ok | emqx_ds:error(_).
add_generation(Leader) ->
    case Leader of
        P when P =/= undefined ->
            call(Leader, #call_add_generation{}, infinity);
        undefined ->
            ?err_rec(leader_down)
    end.

-spec new_kv_tx_ctx(
    module(),
    emqx_ds:db(),
    emqx_ds:shard(),
    emqx_ds:generation() | latest,
    emqx_ds:transaction_opts()
) -> {ok, ctx()} | emqx_ds:error(_).
new_kv_tx_ctx(CBM, DB, Shard, Generation0, Opts) ->
    case Generation0 of
        latest ->
            Generation = CBM:otx_get_latest_generation(DB, Shard),
            IsLatest = true;
        Generation when is_integer(Generation) ->
            IsLatest = false
    end,
    maybe
        Leader = CBM:otx_get_leader(DB, Shard),
        true ?= is_pid(Leader),
        {ok, Serial} ?= CBM:otx_get_tx_serial(DB, Shard),
        Ctx = #kv_tx_ctx{
            shard = Shard,
            leader = Leader,
            serial = Serial,
            generation = Generation,
            latest_generation = IsLatest,
            opts = Opts
        },
        {ok, Ctx}
    else
        _ ->
            ?err_rec(leader_down)
    end.

-spec commit_kv_tx(leader(), emqx_ds:db(), ctx(), emqx_ds:tx_ops()) -> reference().
commit_kv_tx(Leader, DB, Ctx = #kv_tx_ctx{opts = #{timeout := Timeout}}, Ops) ->
    ?tp(emqx_ds_optimistic_tx_commit_begin, #{db => DB, ctx => Ctx, ops => Ops}),
    case Leader of
        P when P =/= undefined ->
            Alias = monitor(process, Leader, [{alias, reply_demonitor}]),
            %% Due to potential idempotency issues with the
            %% transactions, we should not automatically retry them.
            %% Hence error kind is `unrecoverable':
            TRef = emqx_ds_lib:send_after(Timeout, self(), tx_timeout_msg(unrecoverable, Alias)),
            put({?pending_commit_timer, Alias}, TRef),
            cast(
                Leader,
                #ds_tx{ctx = Ctx, ops = Ops, from = Alias, ref = Alias}
            ),
            Alias;
        undefined ->
            Alias = make_ref(),
            self() ! ?ds_tx_commit_error(Alias, undefined, recoverable, leader_unavailable),
            Alias
    end.

-spec tx_commit_outcome(term()) -> {ok, emqx_ds:tx_serial()} | emqx_ds:error(_).
tx_commit_outcome(Reply) ->
    case Reply of
        ?ds_tx_commit_ok(Ref, _Meta, Serial) ->
            client_post_commit_cleanup(Ref),
            {ok, Serial};
        ?ds_tx_commit_error(Ref, _Meta, Class, Info) ->
            client_post_commit_cleanup(Ref),
            {error, Class, Info};
        {'DOWN', Ref, Type, Object, Info} ->
            client_post_commit_cleanup(Ref),
            ?err_rec({Type, Object, Info})
    end.

-spec del_batch(
    pid(),
    emqx_ds:db(),
    emqx_ds:ds_specific_stream(),
    emqx_ds:topic_range(),
    emqx_ds:del_batch_opts()
) -> emqx_ds:del_batch_outcome().
del_batch(Leader, DB, Stream, TopicRange, Opts) ->
    #{timeout := Timeout, batch_size := BatchSize, sync := Sync, dirty := Dirty} = Opts,
    Alias = monitor(process, Leader, [{alias, reply_demonitor}]),
    TRef = emqx_ds_lib:send_after(Timeout, self(), tx_timeout_msg(recoverable, Alias)),
    put({?pending_commit_timer, Alias}, TRef),
    cast(
        Leader,
        #ds_del_batch{
            db = DB,
            stream = Stream,
            range = TopicRange,
            batch_size = BatchSize,
            dirty = Dirty,
            alias = Alias
        }
    ),
    case Sync of
        false ->
            {async, Alias};
        true ->
            receive
                ?ds_tx_commit_reply(Alias, Reply) ->
                    del_batch_outcome(Reply)
            end
    end.

-spec del_batch_outcome({'DOWN', reference(), _, _, _}) -> emqx_ds:del_batch_outcome().
del_batch_outcome(Reply) ->
    case Reply of
        ?ds_tx_commit_ok(Ref, _Meta, Payload) ->
            client_post_commit_cleanup(Ref),
            {ok, Payload};
        ?ds_tx_commit_error(Ref, _Meta, Class, Info) ->
            client_post_commit_cleanup(Ref),
            {error, Class, Info};
        {'DOWN', Ref, Type, Object, Info} ->
            client_post_commit_cleanup(Ref),
            ?err_rec({Type, Object, Info})
    end.

-doc """
Get shard's monotonic timestamp.

This function must be called only in the optimistic_tx process, inside
`with_time_and_generation` wrapper.
""".
-spec get_monotonic_timestamp() -> emqx_ds:time().
get_monotonic_timestamp() ->
    TS = max(get(?ds_tx_monotonic_ts) + 1, erlang:system_time(microsecond)),
    put(?ds_tx_monotonic_ts, TS),
    TS.

-doc """
Get the number of tracked conflicts per generation.

This is an operator helper for interactive debugging: the call blocks
until the shard's transaction manager replies, and the business code
must never call it.
""".
-spec conflict_stats(emqx_ds:db(), emqx_ds:shard()) ->
    #{emqx_ds:generation() => #{w := non_neg_integer(), d := non_neg_integer()}}.
conflict_stats(DB, Shard) ->
    call(
        ?via(DB, Shard),
        #call_conflict_stats{},
        infinity
    ).

-doc """
Dump conflict statistics for all generations.

WARNING: This function may be extremely expensive if the conflict tree is large.

This is an operator helper for interactive debugging: the call blocks
until the shard's transaction manager replies, and the business code
must never call it.
""".
-spec dump_conflicts(emqx_ds:db(), emqx_ds:shard(), emqx_ds:generation(), w | d) ->
    list() | undefined.
dump_conflicts(DB, Shard, Generation, Kind) when
    is_integer(Generation) andalso (Kind =:= d orelse Kind =:= w)
->
    call(
        ?via(DB, Shard),
        #call_dump_conflicts{gen = Generation, kind = Kind},
        infinity
    ).

%%================================================================================
%% Internal exports
%%================================================================================

-spec init(pid(), emqx_ds:db(), emqx_ds:shard(), module()) -> no_return().
init(Parent, DB, Shard, CBM) ->
    erlang:process_flag(trap_exit, true),
    logger:update_process_metadata(#{db => DB, shard => Shard}),
    ?tp(info, ds_otx_start, #{db => DB, shard => Shard}),
    #{
        flush_interval := FI,
        idle_flush_interval := IFI,
        conflict_window := CW,
        max_items := MaxItems,
        olp_max_mql := OLPMaxMQL,
        olp_max_ops := OLPMaxOps
    } = CBM:otx_get_runtime_config(DB),
    ok = emqx_ds_builtin_metrics:init_for_buffer(DB, Shard),
    D = #d{
        parent = Parent,
        version = version(),
        db = DB,
        shard = Shard,
        cbm = CBM,
        metrics = emqx_ds_builtin_metrics:metric_id([{db, DB}, {shard, Shard}]),
        rotate_interval = CW,
        last_rotate_ts = erlang:monotonic_time(millisecond),
        flush_interval = FI,
        idle_flush_interval = IFI,
        announce_interval = 5_000,
        max_items = MaxItems,
        olp_max_mql = OLPMaxMQL,
        olp_max_ops = OLPMaxOps
    },
    proc_lib:init_ack(Parent, {ok, self()}),
    %% Async init:
    maybe
        {ok, Serial, Timestamp} ?= CBM:otx_become_leader(DB, Shard),
        emqx_ds_leaderboard:register_leader(DB, Shard, self()),
        %% Issue a dummy transaction to trigger metadata update:
        ok ?= CBM:otx_commit_tx_batch({DB, Shard}, Serial, Serial, Timestamp + 1, []),
        ?tp(info, ds_otx_up, #{serial => Serial, db => DB, shard => Shard, ts => Timestamp}),
        loop(
            check_soft_quota(D#d{
                serial = Serial,
                timestamp = Timestamp + 1,
                committed_serial = Serial
            })
        )
    else
        InitErr ->
            exit({init_failure, InitErr})
    end.

-spec loop(d()) -> no_return().
loop(D0) ->
    #d{
        db = DB,
        shard = Shard,
        idle_flush_interval = IdleFlushInterval,
        n_items = NItems
    } = D0,
    Sleep =
        case NItems of
            0 -> infinity;
            _ -> IdleFlushInterval
        end,
    receive
        {'$gen_cast', Cast} ->
            loop(handle_cast(Cast, D0));
        {'$gen_call', From, Call} ->
            loop(handle_call(From, Call, D0));
        ?timeout_flush ->
            loop(flush(D0));
        ?timeout_quota_check ->
            D = D0#d{quota_check_timer = undefined},
            loop(check_soft_quota(D));
        {'EXIT', _From, Reason} ->
            case Reason of
                normal -> loop(D0);
                _ -> exit(Reason)
            end;
        {system, From, SysReq} ->
            Debug = [],
            sys:handle_system_msg(SysReq, From, D0#d.parent, ?MODULE, Debug, D0);
        Other ->
            ?tp(warning, emqx_ds_optimistic_tx_unknown_event, #{
                event => Other,
                db => DB,
                shard => Shard
            }),
            loop(D0)
    after Sleep ->
        loop(flush(D0))
    end.

handle_call(From, #call_add_generation{}, D0) ->
    {Reply, D} = handle_add_generation(D0),
    gen:reply(From, Reply),
    D;
handle_call(From, #call_dump_conflicts{gen = Gen, kind = Kind}, D) ->
    gen:reply(From, do_dump_conflicts(Gen, Kind, D)),
    D;
handle_call(From, #call_conflict_stats{}, D) ->
    gen:reply(From, do_conflict_stats(D)),
    D;
handle_call(From, Unknown, D) ->
    ?tp(warning, emqx_ds_optimistic_tx_unknown_call, #{
        call => Unknown,
        db => D#d.db,
        shard => D#d.shard,
        from => From
    }),
    gen:reply(From, ?err_unrec({unknown_call, Unknown})),
    D.

handle_cast(#ds_tx{} = Tx, D0) ->
    case handle_tx(check_soft_quota(D0), Tx) of
        {ok, _PresumedCommitSerial, D} ->
            finalize_add_pending(D);
        aborted ->
            D0
    end;
handle_cast(#cast_dirty_append{} = Tx, D0) ->
    D = handle_dirty_append(Tx, check_soft_quota(D0)),
    finalize_add_pending(D);
handle_cast(#ds_del_batch{} = DelBatch, D) ->
    handle_del_batch(D, DelBatch);
handle_cast(config_change, D) ->
    do_update_config(D);
handle_cast(Other, D) ->
    ?tp(warning, emqx_ds_optimistic_tx_unknown_cast, #{
        cast => Other,
        db => D#d.db,
        shard => D#d.shard
    }),
    D.

code_change(D, _Extra) ->
    D#d{version = version()}.

-spec terminate(term()) -> no_return().
terminate(Reason) ->
    %% If process terminates due to an error, wait a little to avoid
    %% hot restart loop:
    is_normal_exit(Reason) orelse timer:sleep(500),
    clean_mailbox(Reason).

-spec is_normal_exit(term()) -> boolean().
is_normal_exit(normal) ->
    true;
is_normal_exit(shutdown) ->
    true;
is_normal_exit({shutdown, _}) ->
    true;
is_normal_exit(_) ->
    false.

%%================================================================================
%% System functions
%%================================================================================

system_continue(Parent, _Debug, D0) ->
    ?MODULE:loop(D0#d{parent = Parent}).

-spec system_terminate(_, _, _, _) -> no_return().
system_terminate(Reason, _Parent, _Debug, _D) ->
    exit(Reason).

system_code_change(D, _Module, _OldVsn, Extra) ->
    {ok, ?MODULE:code_change(D, Extra)}.

%%================================================================================
%% Internal functions
%%================================================================================

-spec flush(d()) -> d().
flush(D0) ->
    %% Execute flush. After flushing the buffer it's safe to rotate
    %% the conflict tree.
    maybe_rotate(do_update_config(do_flush(D0))).

-spec handle_dirty_append(dirty_append(), d()) -> d().
handle_dirty_append(
    #cast_dirty_append{reply_to = From, ref = Ref, reserved = Reserved},
    D = #d{is_within_quota = false}
) ->
    reply_error(From, Ref, Reserved, unrecoverable, storage_quota_exceeded),
    D;
handle_dirty_append(
    DirtyAppend, D = #d{pending_dirty = Buff, n_items = NItems}
) ->
    %% Note: all dirty appends are cooked in a single `otx_prepare_tx` call during the flush:
    D#d{
        pending_dirty = [DirtyAppend | Buff],
        n_items = NItems + 1
    }.

-spec handle_add_generation(d()) -> {Reply, d()} when
    Reply :: ok | emqx_ds:error(_).
handle_add_generation(D = #d{db = DB, shard = Shard, cbm = CBM, timestamp = TS0}) ->
    put(?ds_tx_monotonic_ts, TS0),
    TS = get_monotonic_timestamp(),
    _ = erase(?ds_tx_monotonic_ts),
    Reply = CBM:otx_add_generation(DB, Shard, TS),
    %% TODO: commit an empty batch to persist down timestamp:
    {Reply, D#d{timestamp = TS}}.

-spec handle_del_batch(d(), del_batch()) -> d().
handle_del_batch(
    #d{
        db = DB,
        shard = Shard,
        cbm = CBM,
        committed_serial = SafeToReadSerial,
        timestamp = MonotonicTS,
        olp_max_mql = OLPMaxMQL,
        olp_max_ops = OLPMaxOps
    } = D0,
    Batch
) ->
    #ds_del_batch{
        db = BatchDB,
        stream = Stream,
        range = TopicRange0,
        batch_size = BatchSize,
        alias = Alias,
        dirty = DoItDirty
    } = Batch,
    maybe
        #'Stream'{shard = BatchShard, generation = Gen} ?= Stream,
        true ?= (BatchDB =:= DB andalso BatchShard =:= Shard) orelse ?err_rec(routing_error),
        {_Topic, From, To} ?= TopicRange0,
        true ?= is_integer(From) orelse ?err_unrec(bad_from),
        true ?= is_integer(To) orelse To =:= infinity orelse ?err_unrec(bad_to),
        true ?= is_integer(BatchSize) orelse ?err_unrec(bad_batch_size),
        true ?= is_boolean(DoItDirty) orelse ?err_unrec(bad_dirty),
        ok ?= check_olp(OLPMaxMQL),
        TopicRange = preprocess_topic_range(MonotonicTS, TopicRange0),
        {ok, _PresumedCommitSerial, D} = with_time_and_generation(
            Gen,
            D0,
            fun(GenData, PresumedCommitSerial) ->
                {ok,
                    tx_del_batch(
                        DB,
                        CBM,
                        Stream,
                        TopicRange,
                        BatchSize,
                        OLPMaxOps,
                        Alias,
                        DoItDirty,
                        SafeToReadSerial,
                        PresumedCommitSerial,
                        GenData
                    )}
            end
        ),
        D
    else
        {error, Class, Error} ->
            reply_error(Alias, Alias, undefined, Class, Error),
            D0;
        _ ->
            reply_error(Alias, Alias, undefined, unrecoverable, badarg),
            D0
    end.

-spec send_dirty_append_replies(ok | false | emqx_ds:error(_), serial(), [dirty_append()]) -> ok.
send_dirty_append_replies(Result, Serial, PendingReplies) ->
    case Result of
        ok ->
            lists:foreach(
                fun(#cast_dirty_append{reply_to = From, ref = Ref, reserved = Reserved}) ->
                    reply_success(From, Ref, Reserved, serial_bin(Serial))
                end,
                PendingReplies
            );
        Other ->
            case Other of
                false ->
                    %% Failed to cook:
                    ErrClass = recoverable,
                    Error = aborted;
                {error, ErrClass, Error} ->
                    ok
            end,
            lists:foreach(
                fun(#cast_dirty_append{reply_to = From, ref = Ref, reserved = Reserved}) ->
                    reply_error(From, Ref, Reserved, ErrClass, Error)
                end,
                PendingReplies
            )
    end.

-spec cook_dirty_appends(d()) -> {Success, serial() | undefined, [dirty_append()], d()} when
    Success :: boolean().
cook_dirty_appends(D = #d{pending_dirty = []}) ->
    {true, undefined, [], D};
cook_dirty_appends(D0 = #d{db = DB, shard = Shard, cbm = CBM, pending_dirty = Pending}) ->
    Gen = CBM:otx_get_latest_generation(DB, Shard),
    Result = with_time_and_generation(
        Gen,
        D0,
        fun(GenData, PresumedCommitSerial) ->
            do_cook_dirty_appends(DB, Shard, CBM, Gen, GenData, PresumedCommitSerial, Pending)
        end
    ),
    %% Optimization: here we return the original `Pending' list to be
    %% passed to `send_dirty_append_replies' function. This should
    %% prevent extra list allocations when sending replies.
    case Result of
        {ok, PresumedCommitSerial, D} ->
            {true, PresumedCommitSerial, Pending, D#d{pending_dirty = []}};
        aborted ->
            {false, undefined, Pending, D0#d{pending_dirty = []}}
    end.

do_cook_dirty_appends(DB, Shard, CBM, Gen, GenData, PresumedCommitSerial, Pending) ->
    maybe
        #gen_data{
            buffer = Buff,
            pending_replies = _Pending0
        } = GenData,
        Writes = lists:foldl(
            fun(#cast_dirty_append{data = Data}, Acc) ->
                Data ++ Acc
            end,
            [],
            Pending
        ),
        {ok, CookedDirty} ?=
            prepare_tx(
                CBM,
                {DB, Shard},
                Gen,
                serial_bin(PresumedCommitSerial),
                #{?ds_tx_write => Writes},
                #{max_ops => infinity}
            ),
        {ok, GenData#gen_data{
            buffer = [CookedDirty | Buff]
        }}
    else
        _ -> aborted
    end.

-doc """
This function must be called after adding a new item pending for commit.
It (re)schedules flushing of the data.
""".
-spec finalize_add_pending(d()) -> d().
finalize_add_pending(
    D0 = #d{
        entered_pending_at = EP, flush_interval = FlushInterval, n_items = N, max_items = MaxItems
    }
) ->
    D =
        case EP of
            _ when is_integer(EP) ->
                D0;
            undefined ->
                %% Schedule unconditional flush after FlushInterval:
                erlang:send_after(FlushInterval, self(), ?timeout_flush),
                D0#d{entered_pending_at = erlang:monotonic_time(millisecond)}
        end,
    case N >= MaxItems andalso MaxItems > 0 of
        true ->
            flush(D);
        false ->
            D
    end.

-doc """
A wrapper that sets up the environment for calling CBM:tx_prepare_tx.

If successful, it updates generation data, current monotonic time and
commit serial in the global state.
""".
-spec with_time_and_generation(emqx_ds:generation(), d(), fun(
    (gen_data(), serial()) -> {ok, gen_data()} | aborted
)) ->
    {ok, serial(), d()} | aborted.
with_time_and_generation(
    Gen,
    D = #d{
        n_items = NItems,
        serial = Serial,
        timestamp = Timestamp,
        gens = Gens
    },
    Fun
) ->
    case Gens of
        #{Gen := GenData0} ->
            ok;
        #{} ->
            GenData0 = #gen_data{
                dirty_w = emqx_ds_tx_conflict_trie:new(Serial, infinity),
                dirty_d = emqx_ds_tx_conflict_trie:new(Serial, infinity)
            }
    end,
    PresumedCommitSerial = Serial + 1,
    put(?ds_tx_monotonic_ts, Timestamp),
    case Fun(GenData0, PresumedCommitSerial) of
        {ok, GenData} ->
            {ok, PresumedCommitSerial, D#d{
                serial = PresumedCommitSerial,
                gens = Gens#{Gen => GenData},
                timestamp = erase(?ds_tx_monotonic_ts),
                n_items = NItems + 1
            }};
        aborted ->
            _ = erase(?ds_tx_monotonic_ts),
            aborted
    end.

-spec handle_tx(d(), tx()) -> {ok, serial(), d()} | aborted.
handle_tx(
    D = #d{
        db = DB,
        shard = Shard,
        cbm = CBM,
        serial = Serial,
        committed_serial = SafeToReadSerial,
        is_within_quota = WithinQuota,
        olp_max_mql = MaxMQL,
        olp_max_ops = MaxOps
    },
    Tx
) ->
    #ds_tx{
        ref = TxRef,
        ctx = #kv_tx_ctx{generation = Gen, latest_generation = IsLatest}
    } = Tx,
    with_time_and_generation(
        Gen,
        D,
        fun(GenData, PresumedCommitSerial) ->
            DBShard = {DB, Shard},
            ?tp(
                emqx_ds_optimistic_tx_commit_received,
                #{
                    shard => DBShard,
                    serial => Serial,
                    committed_serial => SafeToReadSerial,
                    ref => TxRef,
                    tx => Tx,
                    generation => {IsLatest, Gen}
                }
            ),
            try_schedule_transaction(
                DBShard,
                Gen,
                CBM,
                SafeToReadSerial,
                PresumedCommitSerial,
                WithinQuota,
                MaxMQL,
                MaxOps,
                Tx,
                GenData
            )
        end
    ).

-doc """
This function verifies that a transaction doesn't conflict with data
that was either committed or is scheduled for commit, and that
transaction preconditions are satisfied.

If all checks pass then the transaction is cooked and scheduled for
commit, and conflict tracking is updated.
""".
-spec try_schedule_transaction(
    {emqx_ds:db(), emqx_ds:shard()},
    emqx_ds:generation(),
    module(),
    serial(),
    serial(),
    boolean(),
    pos_integer() | infinity,
    pos_integer(),
    tx(),
    gen_data()
) ->
    {ok, gen_data()} | aborted.
try_schedule_transaction(
    DBShard,
    Gen,
    CBM,
    SafeToReadSerial,
    PresumedCommitSerial,
    WithinQuota,
    MaxMQL,
    MaxOps,
    Tx,
    GS = #gen_data{dirty_w = DirtyW0, dirty_d = DirtyD0, buffer = Buff, pending_replies = Pending}
) ->
    #ds_tx{
        ctx = Ctx,
        ops = Ops0,
        from = From,
        ref = Ref,
        meta = Meta
    } = Tx,
    Ops = preprocess_ops(PresumedCommitSerial, Ops0),
    #kv_tx_ctx{serial = TxStartSerial, leader = TxLeader} = Ctx,
    maybe
        ok ?= check_olp(MaxMQL),
        ok ?= check_tx_leader(TxLeader),
        ok ?= check_latest_generation(CBM, DBShard, Ctx),
        ok ?= check_quota(WithinQuota, Ops),
        ok ?= check_conflicts(DirtyW0, DirtyD0, TxStartSerial, SafeToReadSerial, Ops),
        ok ?= verify_preconditions(DBShard, CBM, Gen, Ops),
        {ok, CookedTx} ?=
            prepare_tx(
                CBM,
                DBShard,
                Gen,
                serial_bin(PresumedCommitSerial),
                Ops,
                #{max_ops => MaxOps}
            ),
        ?tp(emqx_ds_optimistic_tx_commit_pending, #{ref => Ref}),
        {ok, GS#gen_data{
            dirty_w = update_dirty_w(PresumedCommitSerial, Ops, DirtyW0),
            dirty_d = update_dirty_d(PresumedCommitSerial, Ops, DirtyD0),
            buffer = [CookedTx | Buff],
            pending_replies = [{From, Ref, Meta, serial_bin(PresumedCommitSerial)} | Pending]
        }}
    else
        {error, Class, Error} ->
            ?tp(
                debug,
                emqx_ds_optimistic_tx_commit_abort,
                #{
                    ref => Ref, ec => Class, reason => Error, stage => prepare
                }
            ),
            reply_error(From, Ref, Meta, Class, Error),
            aborted
    end.

-spec tx_del_batch(
    emqx_ds:db(),
    module(),
    emqx_ds:ds_specific_stream(),
    emqx_ds:topic_range(),
    pos_integer(),
    pos_integer(),
    reference(),
    boolean(),
    serial(),
    serial(),
    gen_data()
) -> gen_data().
tx_del_batch(
    DB,
    CBM,
    #'Stream'{} = Stream,
    TopicRange,
    BatchSize,
    OLPMaxOps,
    Alias,
    DoItDirty,
    SafeToReadSerial,
    PresumedCommitSerial,
    GenData
) ->
    #gen_data{dirty_w = DirtyW, dirty_d = DirtyD0, buffer = Buff, pending_replies = Pending} =
        GenData,
    ConflictOps = #{?ds_tx_delete_topic => [TopicRange]},
    maybe
        %% Note: we check conflicts for the entire range, even if we
        %% are going to remove a small chunk of data in this range.
        %% This is because we don't want to miss pending writes when
        %% scheduling the deletion.
        {ok, DirtyD} ?=
            case
                DoItDirty orelse
                    check_conflicts(
                        DirtyW,
                        DirtyD0,
                        SafeToReadSerial,
                        SafeToReadSerial,
                        ConflictOps
                    )
            of
                true ->
                    {ok, DirtyD0};
                ok ->
                    {ok, update_dirty_d(PresumedCommitSerial, ConflictOps, DirtyD0)};
                Err ->
                    Err
            end,
        CookOpts = #{batch_size => min(BatchSize, OLPMaxOps)},
        {ok, More, CookedTx} ?=
            prepare_del_batch(CBM, DB, Stream, TopicRange, CookOpts),
        GenData#gen_data{
            dirty_d = DirtyD,
            buffer = [CookedTx | Buff],
            pending_replies = [{Alias, Alias, undefined, More} | Pending]
        }
    else
        {error, Class, Error} ->
            ?tp(
                debug,
                emqx_ds_optimistic_tx_del_batch_abort,
                #{
                    ref => Alias, ec => Class, reason => Error, stage => prepare
                }
            ),
            reply_error(Alias, Alias, undefined, Class, Error),
            GenData
    end.

-doc """
Overload protection.
""".
-spec check_olp(pos_integer() | infinity) -> ok | emqx_ds:error(_).
check_olp(MaxMQL) when is_integer(MaxMQL), MaxMQL > 0 ->
    %% When system is overloaded, we start dropping the *earliest*
    %% transactions. The rationale is that older transactions are more
    %% likely to contain the least relevant data, and the client will
    %% retry sending more up-to-date information.
    {_, L} = process_info(self(), message_queue_len),
    case L >= MaxMQL of
        true -> ?err_rec(overloaded);
        false -> ok
    end;
check_olp(_) ->
    ok.

-doc """
Check that the transaction was created while this process was the leader.
""".
-spec check_tx_leader(pid()) -> ok | emqx_ds:error(_).
check_tx_leader(TxLeader) ->
    case self() of
        TxLeader ->
            ok;
        _ ->
            ?err_rec({leader_conflict, TxLeader, self()})
    end.

-spec check_latest_generation(module(), {emqx_ds:db(), emqx_ds:shard()}, ctx()) ->
    ok | emqx_ds:error(_).
check_latest_generation(_, _, #kv_tx_ctx{latest_generation = false}) ->
    %% This transaction was created for a constant generation that
    %% doesn't have to be the latest. This always succeeds.
    ok;
check_latest_generation(CBM, {DB, Shard}, #kv_tx_ctx{latest_generation = true, generation = Gen}) ->
    case CBM:otx_get_latest_generation(DB, Shard) of
        Gen ->
            ok;
        Latest ->
            ?err_rec({not_the_latest_generation, Gen, Latest})
    end.

check_quota(true, _) ->
    ok;
check_quota(false, Ops) ->
    case maps:get(?ds_tx_write, Ops, []) of
        [] ->
            ok;
        _ ->
            ?err_unrec(storage_quota_exceeded)
    end.

-spec update_dirty_d(serial(), emqx_ds:tx_ops(), emqx_ds_tx_conflict_trie:t()) ->
    emqx_ds_tx_conflict_trie:t().
update_dirty_d(Serial, Ops, Dirty0) ->
    %% Mark all deleted topics as dirty:
    Dirty = lists:foldl(
        fun({TF, FromTime, ToTime}, Acc) ->
            emqx_ds_tx_conflict_trie:push_topic(
                emqx_ds_tx_conflict_trie:topic_filter_to_conflict_domain(TF),
                FromTime,
                ToTime,
                Serial,
                Acc
            )
        end,
        Dirty0,
        maps:get(?ds_tx_delete_topic, Ops, [])
    ),
    %% Add d-marks:
    mark_tf_ranges_dirty(
        Serial,
        Dirty,
        maps:get(?ds_tx_dmark, Ops, [])
    ).

-spec update_dirty_w(serial(), emqx_ds:tx_ops(), emqx_ds_tx_conflict_trie:t()) ->
    emqx_ds_tx_conflict_trie:t().
update_dirty_w(Serial, Ops, Dirty0) ->
    %% Mark written topics as dirty:
    Dirty = lists:foldl(
        fun({TF, TS, _Val}, Acc) ->
            emqx_ds_tx_conflict_trie:push_topic(TF, TS, TS, Serial, Acc)
        end,
        Dirty0,
        maps:get(?ds_tx_write, Ops, [])
    ),
    %% Add w-marks:
    mark_tf_ranges_dirty(
        Serial,
        Dirty,
        maps:get(?ds_tx_wmark, Ops, [])
    ).

mark_tf_ranges_dirty(Serial, Dirty, TopicRanges) ->
    lists:foldl(
        fun({TF, From, To}, Acc) ->
            emqx_ds_tx_conflict_trie:push_topic(
                emqx_ds_tx_conflict_trie:topic_filter_to_conflict_domain(TF),
                From,
                To,
                Serial,
                Acc
            )
        end,
        Dirty,
        TopicRanges
    ).

-spec do_flush(d()) -> d().
do_flush(D = #d{n_items = 0}) ->
    D;
do_flush(D0 = #d{n_items = NItems}) ->
    %% Note: we take n_items before cooking_dirty_append to avoid
    %% off-by-one error when it adds a batch.
    {CookDirtySuccess, PresumedDirtyCommitSerial, OldDirtyAppends, D} = cook_dirty_appends(D0),
    #d{
        db = DB,
        shard = Shard,
        cbm = CBM,
        metrics = Metrics,
        entered_pending_at = EnteredPendingAt,
        committed_serial = SerCtl,
        serial = Serial,
        gens = Gens0,
        timestamp = Timestamp
    } = D,
    DBShard = {DB, Shard},
    Batch = make_batch(Gens0),
    T0 = erlang:monotonic_time(microsecond),
    Result = CBM:otx_commit_tx_batch(DBShard, SerCtl, Serial, Timestamp, Batch),
    T1 = erlang:monotonic_time(microsecond),
    emqx_ds_builtin_metrics:observe_buffer_flush_time(Metrics, T1 - T0),
    Gens = clean_buffers_and_reply(Result, Gens0),
    send_dirty_append_replies(
        CookDirtySuccess andalso Result, PresumedDirtyCommitSerial, OldDirtyAppends
    ),
    case Result of
        ok ->
            observe_latency(Metrics, EnteredPendingAt),
            emqx_ds_builtin_metrics:inc_buffer_batches(Metrics),
            emqx_ds_builtin_metrics:inc_buffer_messages(Metrics, NItems),
            D#d{
                entered_pending_at = undefined,
                committed_serial = Serial,
                gens = Gens,
                n_items = 0
            };
        _ ->
            emqx_ds_builtin_metrics:inc_buffer_batches_failed(Metrics),
            exit({flush_failed, #{db => DB, shard => Shard, result => Result}})
    end.

observe_latency(_Metrics, undefined) ->
    %% Flush without items:
    ok;
observe_latency(Metrics, EnteredPendingAt) when is_integer(EnteredPendingAt) ->
    Latency = erlang:monotonic_time(millisecond) - EnteredPendingAt,
    emqx_ds_builtin_metrics:observe_buffer_latency(Metrics, Latency).

-spec do_update_config(d()) -> d().
do_update_config(D = #d{db = DB, cbm = CBM}) ->
    #{
        flush_interval := FI,
        idle_flush_interval := IFI,
        max_items := MaxItems,
        conflict_window := CW,
        olp_max_mql := OLPMaxMQL,
        olp_max_ops := OLPMaxOps
    } = CBM:otx_get_runtime_config(DB),
    D#d{
        flush_interval = FI,
        idle_flush_interval = IFI,
        max_items = MaxItems,
        rotate_interval = CW,
        olp_max_mql = OLPMaxMQL,
        olp_max_ops = OLPMaxOps
    }.

-spec make_batch(generations()) -> batch().
make_batch(Generations) ->
    maps:fold(
        fun(Generation, #gen_data{buffer = Buf}, Acc) ->
            case Buf of
                [] ->
                    %% Avoid touching generations that don't have
                    %% data. They could be deleted. TODO: drop deleted
                    %% generations from the state record.
                    Acc;
                _ ->
                    [{Generation, Buf} | Acc]
            end
        end,
        [],
        Generations
    ).

-spec clean_buffers_and_reply(ok | emqx_ds:error(_), generations()) -> generations().
clean_buffers_and_reply(Reply, Generations) ->
    maps:map(
        fun(_, GenData = #gen_data{pending_replies = Waiting}) ->
            _ =
                case Reply of
                    ok ->
                        [
                            reply_success(From, Ref, Meta, ReplySuccess)
                         || {From, Ref, Meta, ReplySuccess} <- Waiting
                        ];
                    {error, Class, Err} ->
                        [
                            reply_error(From, Ref, Meta, Class, Err)
                         || {From, Ref, Meta, _CommitSerial} <- Waiting
                        ]
                end,
            GenData#gen_data{
                buffer = [],
                pending_replies = []
            }
        end,
        Generations
    ).

-spec serial_bin(serial()) -> binary().
serial_bin(A) when is_integer(A), A >= 0 ->
    <<A:128>>.

-spec maybe_rotate(d()) -> d().
maybe_rotate(D = #d{rotate_interval = RI, last_rotate_ts = LastRotTS}) ->
    case erlang:monotonic_time(millisecond) - LastRotTS > RI of
        true ->
            rotate(D);
        false ->
            D
    end.

-spec rotate(d()) -> d().
rotate(D = #d{gens = Gens0}) ->
    Gens = maps:map(
        fun(_, GS = #gen_data{dirty_w = DirtyW, dirty_d = DirtyD}) ->
            GS#gen_data{
                dirty_w = emqx_ds_tx_conflict_trie:rotate(DirtyW),
                dirty_d = emqx_ds_tx_conflict_trie:rotate(DirtyD)
            }
        end,
        Gens0
    ),
    D#d{
        gens = Gens,
        last_rotate_ts = erlang:monotonic_time(millisecond)
    }.

-spec preprocess_ops(serial(), emqx_ds:tx_ops()) -> emqx_ds:tx_ops().
preprocess_ops(_PresumedCommitSerial, Tx) ->
    MonotonicTS = get_monotonic_timestamp(),
    maps:map(
        fun
            (K, Ops) when
                K =:= ?ds_tx_delete_topic;
                K =:= ?ds_tx_wmark;
                K =:= ?ds_tx_dmark
            ->
                [preprocess_topic_range(MonotonicTS, I) || I <- Ops];
            (_K, Ops) ->
                Ops
        end,
        Tx
    ).

-spec preprocess_topic_range(emqx_ds:time(), emqx_ds:topic_range()) ->
    {emqx_ds:topic(), emqx_ds:time(), emqx_ds:time() | infinity}.
preprocess_topic_range(MonotonicTS, {TopicFilter, From, ?ds_tx_ts_monotonic}) ->
    {TopicFilter, From, MonotonicTS};
preprocess_topic_range(_MonotonicTS, A) ->
    A.

-spec check_conflicts(
    emqx_ds_tx_conflict_trie:t(), emqx_ds_tx_conflict_trie:t(), serial(), serial(), emqx_ds:tx_ops()
) ->
    ok | emqx_ds:error(_).
check_conflicts(DirtyW, DirtyD, TxStartSerial, SafeToReadSerial, Ops) ->
    maybe
        %% Check reads against writes and deletions:
        Reads = maps:get(?ds_tx_read, Ops, []),
        ok ?= do_check_conflicts(DirtyW, TxStartSerial, Reads),
        ok ?= do_check_conflicts(DirtyD, TxStartSerial, Reads),
        %% Deletion of topics involves scanning of the storage. We
        %% can't do it when there is potentially buffered data, so
        %% check deletions against writes:
        ok ?=
            case Ops of
                #{?ds_tx_delete_topic := Deletions} ->
                    do_check_conflicts(DirtyW, SafeToReadSerial, Deletions);
                #{} ->
                    ok
            end,
        %% Verifying precondition requires reading from the storage
        %% too. Make sure we don't ignore the cache:
        ExpectedTopics = [{Topic, TS, TS} || {Topic, TS, _} <- maps:get(?ds_tx_expected, Ops, [])],
        ok ?= do_check_conflicts(DirtyW, SafeToReadSerial, ExpectedTopics),
        ok ?= do_check_conflicts(DirtyD, SafeToReadSerial, ExpectedTopics),
        UnexpectedTopics = [{Topic, TS, TS} || {Topic, TS} <- maps:get(?ds_tx_unexpected, Ops, [])],
        ok ?= do_check_conflicts(DirtyW, SafeToReadSerial, UnexpectedTopics)
    end.

-spec do_check_conflicts(emqx_ds_tx_conflict_trie:t(), serial(), [
    {emqx_ds:topic(), emqx_ds:time(), emqx_ds:time() | infinity}
]) -> ok | ?err_rec(_).
do_check_conflicts(Dirty, Serial, Topics) ->
    Errors = lists:filtermap(
        fun({ReadTF, FromTime, ToTime}) ->
            emqx_ds_tx_conflict_trie:is_dirty_topic(
                emqx_ds_tx_conflict_trie:topic_filter_to_conflict_domain(ReadTF),
                FromTime,
                ToTime,
                Serial,
                Dirty
            ) andalso
                {true, {ReadTF, {FromTime, ToTime}, Serial}}
        end,
        Topics
    ),
    case Errors of
        [] ->
            ok;
        _ ->
            ?err_rec({read_conflict, Errors})
    end.

-spec verify_preconditions(
    {emqx_ds:db(), emqx_ds:shard()}, module(), emqx_ds:generation(), emqx_ds:tx_ops()
) ->
    ok | ?err_unrec(_).
verify_preconditions(DBShard, CBM, GenId, Ops) ->
    %% Verify expected values:
    Unrecoverable0 = lists:foldl(
        fun({Topic, Time, ExpectedValue}, Acc) ->
            case CBM:otx_lookup_ttv(DBShard, GenId, Topic, Time) of
                {ok, Value} when
                    ExpectedValue =:= '_';
                    ExpectedValue =:= Value
                ->
                    Acc;
                {ok, Value} ->
                    [#{topic => Topic, expected => ExpectedValue, ts => Time, got => Value} | Acc];
                undefined ->
                    [
                        #{topic => Topic, expected => ExpectedValue, ts => Time, got => undefined}
                        | Acc
                    ]
            end
        end,
        [],
        maps:get(?ds_tx_expected, Ops, [])
    ),
    %% Verify unexpected values:
    Unrecoverable = lists:foldl(
        fun({Topic, Time}, Acc) ->
            case CBM:otx_lookup_ttv(DBShard, GenId, Topic, Time) of
                undefined ->
                    Acc;
                {ok, Value} ->
                    [#{topic => Topic, ts => Time, unexpected => Value} | Acc]
            end
        end,
        Unrecoverable0,
        maps:get(?ds_tx_unexpected, Ops, [])
    ),
    case Unrecoverable of
        [] ->
            ok;
        _ ->
            ?err_unrec({precondition_failed, Unrecoverable})
    end.

-spec tx_timeout_msg(recoverable | unrecoverable, reference()) -> term().
tx_timeout_msg(Kind, Ref) ->
    ?ds_tx_commit_error(Ref, undefined, Kind, commit_timeout).

reply_success(From, Ref, Meta, Reply) ->
    ?tp(
        emqx_ds_optimistic_tx_commit_success,
        #{client => From, ref => Ref, meta => Meta, reply => Reply}
    ),
    case From of
        _ when is_pid(From) orelse is_reference(From) ->
            From ! ?ds_tx_commit_ok(Ref, Meta, Reply),
            ok;
        undefined ->
            ok
    end.

reply_error(From, Ref, Meta, Class, Error) ->
    ?tp(
        debug,
        emqx_ds_optimistic_tx_commit_abort,
        #{client => From, ref => Ref, meta => Meta, ec => Class, reason => Error, stage => final}
    ),
    case From of
        _ when is_pid(From) orelse is_reference(From) ->
            From ! ?ds_tx_commit_error(Ref, Meta, Class, Error),
            ok;
        undefined ->
            ok
    end.

-spec client_post_commit_cleanup(reference()) -> ok.
client_post_commit_cleanup(Alias) ->
    %% This cleanup procedure leaves a slight chance that timeout
    %% message will still arrive. However, trying to flush it is a bad
    %% idea! Erlang cannot use ref trick here to optimize selective
    %% receive, so flush will lead to a full mailbox scan.
    demonitor(Alias),
    case erase({?pending_commit_timer, Alias}) of
        TRef when is_reference(TRef) ->
            _ = erlang:cancel_timer(TRef),
            ok;
        _ ->
            ok
    end.

-spec prepare_tx(
    module(),
    {emqx_ds:db(), emqx_ds:shard()},
    emqx_ds:generation(),
    binary(),
    emqx_ds:tx_ops(),
    tx_prepare_opts()
) -> {ok, _CookedTx} | emqx_ds:error(_).
prepare_tx(CBM, DBShard, Gen, SerialBin, Ops, CookOpts) ->
    try
        CBM:otx_prepare_tx(DBShard, Gen, SerialBin, Ops, CookOpts)
    catch
        EC:Err:Stack ->
            ?tp(
                warning,
                otx_prepare_fail,
                #{
                    dbshard => DBShard,
                    EC => Err,
                    stack => Stack,
                    generation => Gen
                }
            ),
            {error, recoverable, otx_backend_error}
    end.

prepare_del_batch(CBM, DB, Stream, TopicRange, CookOpts) ->
    try
        CBM:otx_prepare_del_batch(DB, Stream, TopicRange, CookOpts)
    catch
        EC:Err:Stack ->
            ?tp(
                warning,
                otx_prepare_del_batch_fail,
                #{
                    db => DB,
                    stream => Stream,
                    EC => Err,
                    stack => Stack
                }
            ),
            {error, recoverable, otx_backend_error}
    end.

-spec do_dump_conflicts(emqx_ds:generation(), w | d, d()) -> list() | undefined.
do_dump_conflicts(Gen, Kind, #d{gens = Gens}) ->
    maybe
        #{Gen := #gen_data{dirty_w = DirtyW, dirty_d = DirtyD}} ?= Gens,
        case Kind of
            w -> emqx_ds_tx_conflict_trie:print(DirtyW);
            d -> emqx_ds_tx_conflict_trie:print(DirtyD)
        end
    else
        _ -> undefined
    end.

-spec do_conflict_stats(d()) -> map().
do_conflict_stats(#d{gens = Gens}) ->
    maps:map(
        fun(_, #gen_data{dirty_w = DirtyW, dirty_d = DirtyD}) ->
            #{
                w => emqx_ds_tx_conflict_trie:get_size(DirtyW),
                d => emqx_ds_tx_conflict_trie:get_size(DirtyD)
            }
        end,
        Gens
    ).

cast(Server, Message) ->
    try erlang:send(Server, {'$gen_cast', Message}) of
        _ -> ok
    catch
        _:_ -> ok
    end.

call(Server, Request, Timeout) ->
    try gen:call(Server, '$gen_call', Request, Timeout) of
        {ok, Reply} ->
            Reply
    catch
        exit:noproc ->
            ?err_rec(otx_leader_stopped);
        exit:Reason when Reason =:= normal orelse Reason =:= shutdown ->
            ?err_rec(otx_leader_terminated);
        Class:Err:Stack ->
            erlang:raise(
                Class,
                {Err, {?MODULE, call, [Server, Request, Timeout]}},
                Stack
            )
    end.

version() ->
    {ok, Version} = application:get_key(emqx_durable_storage, vsn),
    Version.

check_soft_quota(
    D = #d{cbm = CBM, db = DB, is_within_quota = OldQuotaState, quota_check_timer = undefined}
) ->
    maybe
        #{runtime := RT} ?= emqx_dsch:get_db_runtime(DB),
        #{db_group := GroupName} ?= RT,
        {ok, Group} ?= emqx_ds:lookup_db_group(GroupName),
        NewQuotaState = CBM:otx_check_soft_quota(Group),
        %% Handle alarms and events:
        case NewQuotaState of
            OldQuotaState ->
                ok;
            false ->
                ?tp(emqx_ds_storage_quota, #{db => DB, exceeded => true}),
                emqx_alarm:safe_activate(
                    quota_alarm(DB),
                    #{},
                    <<"Storage quota has been exceeded for database ", (atom_to_binary(DB))/binary>>
                );
            true ->
                ?tp(emqx_ds_storage_quota, #{db => DB, exceeded => false}),
                emqx_alarm:safe_deactivate(quota_alarm(DB))
        end,
        D#d{
            is_within_quota = NewQuotaState,
            quota_check_timer = maybe_start_quota_check_timer(NewQuotaState)
        }
    else
        Other ->
            ?tp(warning, "invalid_soft_quota_result", #{cbm => CBM, db => DB, result => Other}),
            D
    end;
check_soft_quota(D) ->
    D.

quota_alarm(DB) ->
    <<"db_storage_quota_exceeded:", (atom_to_binary(DB))/binary>>.

maybe_start_quota_check_timer(true) ->
    undefined;
maybe_start_quota_check_timer(false) ->
    Interval = 1000,
    erlang:send_after(Interval, self(), ?timeout_quota_check).

%% This process is created via `proc_lib', which is rather inflexible
%% when it comes to exit report formatting. It'll always dump all
%% messages. To avoid flooding the logs, we'll try to flush and count
%% all *expected* payload-like requests.
-spec clean_mailbox(term()) -> no_return().
clean_mailbox(Reason) ->
    clean_mailbox(Reason, 0, 0, 0, 0).

-spec clean_mailbox(
    term(),
    non_neg_integer(),
    non_neg_integer(),
    non_neg_integer(),
    non_neg_integer()
) -> no_return().
clean_mailbox(Reason, Total, NTrans, NApp, NDel) ->
    %% Theoretically, the system can be under such pressure that
    %% messages arrive faster than we can dump it here:
    Continue = Total < 1000,
    receive
        {'$gen_cast', #ds_tx{}} when Continue ->
            clean_mailbox(Reason, Total + 1, NTrans + 1, NApp, NDel);
        {'$gen_cast', #cast_dirty_append{}} when Continue ->
            clean_mailbox(Reason, Total + 1, NTrans, NApp + 1, NDel);
        {'$gen_cast', #ds_del_batch{}} when Continue ->
            clean_mailbox(Reason, Total + 1, NTrans, NApp, NDel + 1)
    after 0 ->
        case is_normal_exit(Reason) of
            true ->
                LogLevel = info,
                LogInfo = #{};
            false ->
                LogLevel = error,
                case Continue of
                    true -> LogInfo = #{};
                    false -> LogInfo = #{reason => Reason}
                end
        end,
        ?tp(
            LogLevel,
            ds_otx_terminate,
            LogInfo#{
                n_tx => NTrans,
                n_app => NApp,
                n_del => NDel
            }
        ),
        case Continue of
            true ->
                exit(Reason);
            false ->
                exit(self(), kill)
        end
    end.

%%================================================================================
%% Tests
%%================================================================================
