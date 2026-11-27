%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_redis_backend).
-behaviour(emqx_omp_backend).
-include("emqx_omp.hrl").
-moduledoc """
Redis storage of the offline message backend, for single, Sentinel and Cluster deployments.

All keys of one topic share the hash tag `{base62(Namespace).base62(Topic)}`, so every topic
operation is one script in one Redis Cluster slot:

- `meta`: hash with the topic ID, the next offset and the `indexed` flag,
- `log`: stream with one entry per message, entry ID `<offset>-0`,
- `subs`: hash from client ID to subscription ID,
- `acks`: sorted set from subscription ID to acknowledged offset.

Two more keys live in other slots: the client index `{base62(Namespace).base62(ClientId)}:client`
for restore, and the topic index `{base62(Namespace)}:topics` for cleanup.
A failed command, including a cluster redirection, fails the operation.

Each pool worker opens its own connection: one `eredis` client for a single server or Sentinel,
or a private `eredis_cluster` pool with one connection per master.
""".

-on_load(init_scripts/0).

-export([
    child_specs/1,
    connect/1,
    close/1,
    install/1,
    health/1,
    append/4,
    subscribe/6,
    subscription_cursor/4,
    restore/3,
    unsubscribe/4,
    checkpoint/4,
    page/4,
    topics/4,
    drop_topic/2,
    age_cutoff/4,
    consumed_cutoff/3,
    trim/4,
    max_client_id_length/0,
    query/2
]).

%% Persistent term with a script and its SHA-1 hash.
-define(SCRIPT_KEY(Name), {?MODULE, script, Name}).
%% Seconds before a cluster node pool reconnects.
-define(RECONNECT_INTERVAL, 2).
%% Entries that one age cutoff call reads at most.
-define(AGE_SCAN_LIMIT, 1000).

%% Creates the topic when missing and appends the messages at consecutive offsets.
%% KEYS: meta, log. ARGV: new topic ID, message count, then 8 fields per message.
-define(APPEND,
    ~"""
local id = redis.call('HGET', KEYS[1], 'id')
if not id then
  id = ARGV[1]
  redis.call('HSET', KEYS[1], 'id', id, 'next', 1)
end
local n = tonumber(ARGV[2])
local first = redis.call('HINCRBY', KEYS[1], 'next', n) - n
for i = 0, n - 1 do
  local b = 3 + i * 8
  redis.call('XADD', KEYS[2], string.format('%d-0', first + i),
    'mid', ARGV[b], 'snd', ARGV[b + 1], 'qos', ARGV[b + 2], 'ret', ARGV[b + 3],
    'pay', ARGV[b + 4], 'prp', ARGV[b + 5], 'pub', ARGV[b + 6], 'exp', ARGV[b + 7])
end
return {id, first, redis.call('HEXISTS', KEYS[1], 'indexed')}
"""
).

%% Creates the topic when missing, then the subscription when missing.
%% KEYS: meta, subs, acks. ARGV: new topic ID, client ID, new subscription ID, start.
-define(SUBSCRIBE,
    ~"""
local id = redis.call('HGET', KEYS[1], 'id')
if not id then
  id = ARGV[1]
  redis.call('HSET', KEYS[1], 'id', id, 'next', 1)
end
local sub = redis.call('HGET', KEYS[2], ARGV[2])
local cursor
if sub then
  cursor = redis.call('ZSCORE', KEYS[3], sub)
else
  sub = ARGV[3]
  cursor = 0
  if ARGV[4] == 'latest' then
    cursor = redis.call('HGET', KEYS[1], 'next') - 1
  end
  redis.call('HSET', KEYS[2], ARGV[2], sub)
  redis.call('ZADD', KEYS[3], cursor, sub)
end
return {id, sub, cursor, redis.call('HEXISTS', KEYS[1], 'indexed')}
"""
).

%% KEYS: meta, subs, acks. ARGV: client ID.
-define(SUBSCRIPTION_CURSOR,
    ~"""
local id = redis.call('HGET', KEYS[1], 'id')
local sub = redis.call('HGET', KEYS[2], ARGV[1])
if not id or not sub then
  return false
end
return {id, sub, redis.call('ZSCORE', KEYS[3], sub)}
"""
).

%% KEYS: subs, acks. ARGV: client ID.
-define(UNSUBSCRIBE,
    ~"""
local sub = redis.call('HGET', KEYS[1], ARGV[1])
if not sub then
  return 0
end
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], sub)
return 1
"""
).

%% Returns the tip and the entries after the cursor, or nothing when the topic ID changed.
%% KEYS: meta, log. ARGV: topic ID, cursor, count.
-define(PAGE,
    ~"""
local meta = redis.call('HMGET', KEYS[1], 'id', 'next')
if meta[1] ~= ARGV[1] then
  return {}
end
return {meta[2] - 1, redis.call('XRANGE', KEYS[2], '(' .. ARGV[2] .. '-0', '+', 'COUNT', ARGV[3])}
"""
).

%% Returns the offset of the first entry not older than ARGV[1], or false when all of the
%% first ARGV[2] entries are older, with the offset of the last of them.
%% KEYS: log. ARGV: oldest published_at, scan limit.
-define(AGE_CUTOFF,
    ~"""
local rows = redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', ARGV[2])
for _, row in ipairs(rows) do
  if tonumber(row[2][14]) >= tonumber(ARGV[1]) then
    return {1, row[1]}
  end
end
if #rows == 0 then
  return {0, false}
end
return {0, rows[#rows][1]}
"""
).

%% Deletes an unused topic. A used topic loses its `indexed` flag, so that the next append or
%% subscribe adds it to the topic index again.
%% KEYS: meta, log, subs, acks.
-define(DROP_TOPIC,
    ~"""
if redis.call('HLEN', KEYS[3]) == 0 and redis.call('XLEN', KEYS[2]) == 0 then
  redis.call('DEL', KEYS[1], KEYS[2], KEYS[3], KEYS[4])
  return 1
end
redis.call('HDEL', KEYS[1], 'indexed')
return 0
"""
).

%% KEYS: meta.
-define(MARK_INDEXED,
    ~"""
if redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('HSET', KEYS[1], 'indexed', 1)
end
return 0
"""
).

-type config() :: emqx_omp_backend:config().
-type connection() :: pid() | {cluster, term()}.
-type namespace() :: emqx_omp_backend:namespace().
-type topic_id() :: emqx_omp_backend:topic_id().
-type topic_ref() :: emqx_omp_backend:topic_ref().
-type offset() :: emqx_omp_backend:offset().
-type subscription_id() :: emqx_omp_backend:subscription_id().
-type subscription() :: emqx_omp_backend:subscription().

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-doc "Return the process that stops the Sentinel manager of the backend when it stops.".
-spec child_specs(config()) -> [supervisor:child_spec()].
child_specs(#{connection := #{type := sentinel}} = Config) ->
    [#{id => redis_sentinel, start => {emqx_omp_redis_sentinel, start_link, [Config]}}];
child_specs(_Config) ->
    [].

-doc """
Open a connection of a pool worker or of the cleanup worker.
A cluster pool of a pool worker is named after the worker, so that a reconnect replaces it.
""".
-spec connect(config()) ->
    {ok, pid()} | {ok, {cluster, term()}, #{supervisees := []}} | {error, term()}.
connect(#{connection := #{type := cluster} = Connection, backend_id := BackendId} = Config) ->
    Name =
        case Config of
            #{pool_worker := Worker} -> {?MODULE, Worker};
            #{} -> {?MODULE, BackendId, make_ref()}
        end,
    _ = eredis_cluster:stop_pool(Name),
    #{servers := Servers, username := Username, password := Password, options := Options} =
        Connection,
    Args = [
        {servers, Servers},
        {username, Username},
        {password, Password},
        {pool_size, 1},
        {auto_reconnect, ?RECONNECT_INTERVAL},
        {options, Options}
    ],
    case eredis_cluster:start_pool(Name, Args) of
        {ok, _} -> {ok, {cluster, Name}, #{supervisees => []}};
        {ok, _, _} -> {ok, {cluster, Name}, #{supervisees => []}};
        {error, Reason} -> {error, Reason}
    end;
connect(#{connection := Connection} = Config) ->
    #{
        servers := Servers,
        database := Database,
        username := Username,
        password := Password,
        connect_timeout := Timeout,
        options := Options
    } = Connection,
    Args = [
        {servers, Servers},
        {database, Database},
        {username, Username},
        {password, Password},
        {connect_timeout, Timeout},
        %% The pool worker reconnects when the client exits.
        {reconnect_sleep, no_reconnect}
    ],
    eredis:start_link(Args ++ sentinel_args(Connection, Options, Config)).

-doc "Close a connection.".
-spec close(connection()) -> ok.
close({cluster, Name}) ->
    _ = eredis_cluster:stop_pool(Name),
    ok;
close(Pid) ->
    unlink(Pid),
    eredis:stop(Pid).

-doc "Do nothing, because Redis needs no schema.".
-spec install(config()) -> ok.
install(_Config) -> ok.

-doc "Check that the server, or every cluster master, answers.".
-spec health(connection()) -> ok.
health({cluster, Name}) ->
    true = eredis_cluster:ping_all(Name),
    ok;
health(Pid) ->
    {ok, <<"PONG">>} = eredis:q(Pid, [<<"PING">>]),
    ok.

-doc "Append encoded messages at consecutive offsets and return the topic ID and first offset.".
-spec append(connection(), namespace(), emqx_types:topic(), [
    emqx_omp_backend:encoded_message(), ...
]) ->
    {ok, {topic_id(), offset()}}.
append(Conn, Namespace, Topic, [_ | _] = Messages) ->
    Keys = [topic_key(Namespace, Topic, meta), topic_key(Namespace, Topic, log)],
    %% An invalid message fails here, before anything is written.
    Args = [new_id(), length(Messages) | lists:flatmap(fun message_fields/1, Messages)],
    [Id, First, Indexed] = eval(Conn, append, Keys, Args),
    ok = ensure_indexed(Conn, Namespace, Topic, Indexed),
    {ok, {to_int(Id), to_int(First)}}.

-doc "Create a subscription, or keep the progress of an existing one, and return its cursor.".
-spec subscribe(
    connection(),
    namespace(),
    emqx_types:clientid(),
    emqx_types:topic(),
    emqx_types:subopts(),
    emqx_omp_backend:start_position()
) -> {ok, subscription()}.
subscribe(Conn, Namespace, ClientId, Topic, SubOpts, Start) ->
    Keys = [topic_key(Namespace, Topic, Suffix) || Suffix <- [meta, subs, acks]],
    Args = [new_id(), ClientId, new_id(), atom_to_binary(Start)],
    [Id, SubscriptionId, Cursor, Indexed] = eval(Conn, subscribe, Keys, Args),
    ok = ensure_indexed(Conn, Namespace, Topic, Indexed),
    Options = emqx_utils_json:encode(SubOpts),
    {ok, _} = query(Conn, [<<"HSET">>, client_key(Namespace, ClientId), Topic, Options]),
    {ok, #{
        subscription_id => to_int(SubscriptionId), topic_id => to_int(Id), cursor => to_int(Cursor)
    }}.

-doc "Read the stored replay cursor without changing the subscription.".
-spec subscription_cursor(connection(), namespace(), emqx_types:clientid(), emqx_types:topic()) ->
    {ok, subscription() | not_found}.
subscription_cursor(Conn, Namespace, ClientId, Topic) ->
    Keys = [topic_key(Namespace, Topic, Suffix) || Suffix <- [meta, subs, acks]],
    case eval(Conn, subscription_cursor, Keys, [ClientId]) of
        [Id, SubscriptionId, Cursor] ->
            {ok, #{
                subscription_id => to_int(SubscriptionId),
                topic_id => to_int(Id),
                cursor => to_int(Cursor)
            }};
        undefined ->
            {ok, not_found}
    end.

-doc "Return the client's subscriptions with their topics and options.".
-spec restore(connection(), namespace(), emqx_types:clientid()) ->
    {ok, [emqx_omp_backend:subscription_row()]}.
restore(Conn, Namespace, ClientId) ->
    {ok, Fields} = query(Conn, [<<"HGETALL">>, client_key(Namespace, ClientId)]),
    {ok, pairs(Fields)}.

-doc "Delete the subscription of a client to a topic, first from the client index.".
-spec unsubscribe(connection(), namespace(), emqx_types:clientid(), emqx_types:topic()) ->
    {ok, non_neg_integer()}.
unsubscribe(Conn, Namespace, ClientId, Topic) ->
    {ok, _} = query(Conn, [<<"HDEL">>, client_key(Namespace, ClientId), Topic]),
    Keys = [topic_key(Namespace, Topic, subs), topic_key(Namespace, Topic, acks)],
    {ok, to_int(eval(Conn, unsubscribe, Keys, [ClientId]))}.

-doc "Save progress of an existing subscription without moving it backwards.".
-spec checkpoint(connection(), topic_ref(), subscription_id(), offset()) ->
    {ok, non_neg_integer()}.
checkpoint(Conn, {Namespace, Topic, _Id}, SubscriptionId, Offset) ->
    Key = topic_key(Namespace, Topic, acks),
    {ok, Changed} = query(Conn, [
        <<"ZADD">>, Key, <<"XX">>, <<"GT">>, <<"CH">>, Offset, SubscriptionId
    ]),
    {ok, to_int(Changed)}.

-doc """
Return up to `Count` rows after `Cursor` with the topic tip in every row.
When no rows follow, return one row with null message fields. Return no rows when the
topic was dropped or created again with another ID.
""".
-spec page(connection(), topic_ref(), offset(), pos_integer()) ->
    {ok, [emqx_omp_backend:page_row()]}.
page(Conn, {Namespace, Topic, Id}, Cursor, Count) ->
    Keys = [topic_key(Namespace, Topic, meta), topic_key(Namespace, Topic, log)],
    case eval(Conn, page, Keys, [Id, Cursor, Count]) of
        [] ->
            {ok, []};
        [Tip0, []] ->
            {ok, [{to_int(Tip0), null, null, null, null, null, null, null, null, null}]};
        [Tip0, Entries] ->
            Tip = to_int(Tip0),
            {ok, [page_row(Tip, Entry) || Entry <- Entries]}
    end.

-doc """
Return up to `Limit` topics of a namespace after `After` in byte order of the topic names.
Every topic may be dropped: the drop script checks that it is unused.
Index members without topic keys are removed from the index instead.
""".
-spec topics(connection(), namespace(), topic_ref() | undefined, pos_integer()) ->
    {ok, [{topic_ref(), offset(), true}]}.
topics(Conn, Namespace, After, Limit) ->
    Min =
        case After of
            undefined -> <<"-">>;
            {_, AfterTopic, _} -> <<"(", AfterTopic/binary>>
        end,
    {ok, Topics} = query(Conn, [
        <<"ZRANGEBYLEX">>, index_key(Namespace), Min, <<"+">>, <<"LIMIT">>, 0, Limit
    ]),
    {ok, lists:filtermap(fun(Topic) -> topic(Conn, Namespace, Topic) end, Topics)}.

-doc """
Delete the topic keys when the topic has no messages and no subscriptions.
The topic leaves the index first. A topic that is still used goes back to the index, and loses
its `indexed` flag, so that the next append or subscribe repairs a missed return.
""".
-spec drop_topic(connection(), topic_ref()) -> {ok, non_neg_integer()}.
drop_topic(Conn, {Namespace, Topic, _Id}) ->
    do_drop_topic(Conn, Namespace, Topic).

-doc """
Return the first offset that is not older than `Oldest`, or `Next` when all are older.
One call reads a bounded number of entries. When all of them are older, return the offset
after the last one, and the next cleanup cycle continues from there.
""".
-spec age_cutoff(connection(), topic_ref(), offset(), integer()) -> {ok, offset()}.
age_cutoff(Conn, {Namespace, Topic, _Id}, Next, Oldest) ->
    Key = topic_key(Namespace, Topic, log),
    case eval(Conn, age_cutoff, [Key], [Oldest, ?AGE_SCAN_LIMIT]) of
        [<<"1">>, EntryId] -> {ok, entry_offset(EntryId)};
        [<<"0">>, undefined] -> {ok, Next};
        [<<"0">>, EntryId] -> {ok, entry_offset(EntryId) + 1}
    end.

-doc "Return the first offset that some subscription has not acknowledged.".
-spec consumed_cutoff(connection(), topic_ref(), offset()) -> {ok, offset()}.
consumed_cutoff(Conn, {Namespace, Topic, _Id}, Next) ->
    Key = topic_key(Namespace, Topic, acks),
    case query(Conn, [<<"ZRANGE">>, Key, 0, 0, <<"WITHSCORES">>]) of
        {ok, []} -> {ok, Next};
        {ok, [_Member, Acked]} -> {ok, to_int(Acked) + 1}
    end.

-doc "Delete the messages below `Cutoff`.".
-spec trim(connection(), topic_ref(), offset(), pos_integer()) -> {ok, non_neg_integer()}.
trim(Conn, {Namespace, Topic, _Id}, Cutoff, _Batch) ->
    Key = topic_key(Namespace, Topic, log),
    {ok, Removed} = query(Conn, [<<"XTRIM">>, Key, <<"MINID">>, entry_id(Cutoff)]),
    {ok, to_int(Removed)}.

-doc "Return `infinity`, because Redis keys have no practical length limit.".
-spec max_client_id_length() -> infinity.
max_client_id_length() -> infinity.

-doc "Run one Redis command and raise an error when it fails.".
-spec query(connection(), [iodata() | integer()]) -> {ok, term()}.
query(Conn, Command) ->
    case command(Conn, Command) of
        {ok, Value} -> {ok, Value};
        {error, Reason} -> error({redis, Reason})
    end.

%%------------------------------------------------------------------------------
%% Private
%%------------------------------------------------------------------------------

-doc """
Return the Sentinel arguments. All connections of a backend share one Sentinel manager, which
`emqx_omp_redis_sentinel` stops with the backend.
""".
sentinel_args(#{type := sentinel} = Connection, Options, #{backend_id := BackendId}) ->
    #{sentinel := Sentinel, sentinel_username := Username, sentinel_password := Password} =
        Connection,
    [
        {sentinel_username, Username},
        {sentinel_password, Password},
        {options, [
            {sentinel, Sentinel},
            {sentinel_manager_ref, emqx_omp_redis_sentinel:manager_ref(BackendId)}
            | Options
        ]}
    ];
sentinel_args(_Connection, Options, _Config) ->
    [{options, Options}].

-doc "Store every script with its hash when the module is loaded.".
init_scripts() ->
    lists:foreach(
        fun({Name, Script}) ->
            Hash = binary:encode_hex(crypto:hash(sha, Script), lowercase),
            persistent_term:put(?SCRIPT_KEY(Name), {Script, Hash})
        end,
        scripts()
    ).

scripts() ->
    [
        {append, ?APPEND},
        {subscribe, ?SUBSCRIBE},
        {subscription_cursor, ?SUBSCRIPTION_CURSOR},
        {unsubscribe, ?UNSUBSCRIBE},
        {page, ?PAGE},
        {age_cutoff, ?AGE_CUTOFF},
        {drop_topic, ?DROP_TOPIC},
        {mark_indexed, ?MARK_INDEXED}
    ].

command({cluster, Name}, Command) -> eredis_cluster:q(Name, Command);
command(Pid, Command) -> eredis:q(Pid, Command).

-doc """
Run a script by its SHA-1 hash. When the Redis node does not have the script, for example after
a restart or a failover, send the script itself, which also adds it to the node's cache.
""".
eval(Conn, Name, Keys, Args) ->
    {Script, Hash} = persistent_term:get(?SCRIPT_KEY(Name)),
    Tail = [length(Keys) | Keys ++ Args],
    case command(Conn, [<<"EVALSHA">>, Hash | Tail]) of
        {ok, Result} ->
            Result;
        {error, <<"NOSCRIPT", _/binary>>} ->
            {ok, Result} = query(Conn, [<<"EVAL">>, Script | Tail]),
            Result;
        {error, Reason} ->
            error({redis, Reason})
    end.

-doc "Add a new topic to the namespace index and mark it, unless it is already marked.".
ensure_indexed(_Conn, _Namespace, _Topic, <<"1">>) ->
    ok;
ensure_indexed(Conn, Namespace, Topic, <<"0">>) ->
    {ok, _} = query(Conn, [<<"ZADD">>, index_key(Namespace), 0, Topic]),
    _ = eval(Conn, mark_indexed, [topic_key(Namespace, Topic, meta)], []),
    ok.

do_drop_topic(Conn, Namespace, Topic) ->
    {ok, _} = query(Conn, [<<"ZREM">>, index_key(Namespace), Topic]),
    Keys = [topic_key(Namespace, Topic, Suffix) || Suffix <- [meta, log, subs, acks]],
    case to_int(eval(Conn, drop_topic, Keys, [])) of
        1 ->
            {ok, 1};
        0 ->
            ok = ensure_indexed(Conn, Namespace, Topic, <<"0">>),
            {ok, 0}
    end.

-doc "Return the topic reference and next offset, or drop an index member without keys.".
topic(Conn, Namespace, Topic) ->
    case query(Conn, [<<"HMGET">>, topic_key(Namespace, Topic, meta), <<"id">>, <<"next">>]) of
        {ok, [Id, Next]} when is_binary(Id), is_binary(Next) ->
            {true, {{Namespace, Topic, to_int(Id)}, to_int(Next), true}};
        {ok, _} ->
            {ok, _} = do_drop_topic(Conn, Namespace, Topic),
            false
    end.

message_fields(#{
    message_id := MessageId,
    sender := Sender,
    qos := QoS,
    retain := Retain,
    payload := Payload,
    properties := Properties,
    published_at := Published,
    expires_at := Expiry
}) when QoS >= 0, QoS =< 2 ->
    [
        base64:decode(MessageId),
        Sender,
        QoS,
        atom_to_binary(Retain),
        base64:decode(Payload),
        emqx_utils_json:encode(Properties),
        Published,
        case Expiry of
            null -> <<>>;
            _ -> integer_to_binary(Expiry)
        end
    ].

page_row(Tip, [EntryId, Fields]) ->
    [
        <<"mid">>,
        MessageId,
        <<"snd">>,
        Sender,
        <<"qos">>,
        QoS,
        <<"ret">>,
        Retain,
        <<"pay">>,
        Payload,
        <<"prp">>,
        Properties,
        <<"pub">>,
        Published,
        <<"exp">>,
        Expiry
    ] = Fields,
    {
        Tip,
        entry_offset(EntryId),
        MessageId,
        Sender,
        to_int(QoS),
        Retain =:= <<"true">>,
        Payload,
        Properties,
        to_int(Published),
        case Expiry of
            <<>> -> null;
            _ -> to_int(Expiry)
        end
    }.

entry_id(Offset) -> <<(integer_to_binary(Offset))/binary, "-0">>.

entry_offset(EntryId) ->
    [Offset, <<"0">>] = binary:split(EntryId, <<"-">>),
    binary_to_integer(Offset).

pairs([Key, Value | Rest]) -> [{Key, Value} | pairs(Rest)];
pairs([]) -> [].

-doc "Parse an integer reply, or a sorted set score of an integer.".
to_int(Value) when is_integer(Value) ->
    Value;
to_int(Value) when is_binary(Value) ->
    try
        binary_to_integer(Value)
    catch
        error:badarg -> trunc(binary_to_float(Value))
    end.

-doc "Return a random 62-bit ID for a new topic stream or subscription.".
new_id() ->
    <<_:2, Id:62>> = crypto:strong_rand_bytes(8),
    max(1, Id).

topic_key(Namespace, Topic, Suffix) ->
    key([emqx_base62:encode(Namespace), $., emqx_base62:encode(Topic)], atom_to_binary(Suffix)).

client_key(Namespace, ClientId) ->
    key([emqx_base62:encode(Namespace), $., emqx_base62:encode(ClientId)], <<"client">>).

index_key(Namespace) ->
    key(emqx_base62:encode(Namespace), <<"topics">>).

-doc "Build a key with a hash tag. The base62 alphabet has no braces, colons or dots.".
key(Tag, Suffix) ->
    iolist_to_binary([<<"omp:{">>, Tag, <<"}:">>, Suffix]).
