%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_redis_backend).
-behaviour(emqx_omp_backend).
-include("emqx_omp.hrl").
-moduledoc """
Redis storage of the offline message backend, for single, Sentinel and Cluster deployments.

Each topic belongs to a slab of its namespace. In Redis Cluster a namespace has `CLUSTER_SLABS`
slabs, so that its topics spread over the masters, and a topic's slab is chosen by a CRC32 of the
namespace and topic. A single server or a Sentinel master has one slab per namespace. All keys of
a slab share the hash tag `{base62(Namespace).Slab}`, so every topic operation is one script in
one Redis Cluster slot:

- `meta`: hash per slab with the fields `id:<topic>` (topic ID) and `next:<topic>` (next offset)
  of each topic, which cleanup walks to find the topics,
- `log:<topic>`: stream with one entry per message, entry ID `<offset>-0`,
- `subs:<topic>`: hash from client ID to subscription ID,
- `opts:<topic>`: hash from client ID to subscription options,
- `acks:<topic>`: sorted set from subscription ID to acknowledged offset.

The client hash `{base62(Namespace).base62(ClientId)}:client` maps topics to subscription options
for restore. Outside Redis Cluster, the subscribe and unsubscribe scripts update it together with
the slab. In Redis Cluster it lives in another slot and is written after the slab, so a failure
between the two writes can leave a subscription that restore does not return. The slab keys hold
everything needed to rebuild the client hashes by hand.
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
%% Number of slabs of a namespace in Redis Cluster. Changing it moves topics to other slabs.
-define(CLUSTER_SLABS, 64).
%% Entries that one age cutoff call reads at most.
-define(AGE_SCAN_LIMIT, 1000).

%% Creates the topic when missing and appends the messages with consecutive offsets.
%% Returns the topic ID and the offset of the first message.
%% KEYS: meta, log. ARGV: topic, new topic ID, message count, then 8 fields per message.
-define(APPEND,
    ~"""
local meta_key, log_key = KEYS[1], KEYS[2]
local topic, new_id, count = ARGV[1], ARGV[2], tonumber(ARGV[3])
local id_field, next_field = 'id:' .. topic, 'next:' .. topic
local id = redis.call('HGET', meta_key, id_field)
if not id then
  id = new_id
  redis.call('HSET', meta_key, id_field, id, next_field, 1)
end
-- Reserve the offsets, then add one entry per message with the entry ID <offset>-0.
local first = redis.call('HINCRBY', meta_key, next_field, count) - count
for i = 0, count - 1 do
  local f = 4 + i * 8
  redis.call('XADD', log_key, string.format('%d-0', first + i),
    'mid', ARGV[f], 'snd', ARGV[f + 1], 'qos', ARGV[f + 2], 'ret', ARGV[f + 3],
    'pay', ARGV[f + 4], 'prp', ARGV[f + 5], 'pub', ARGV[f + 6], 'exp', ARGV[f + 7])
end
return {id, first}
"""
).

%% Creates the topic and the subscription when missing, and stores the subscription options.
%% Returns the topic ID, the subscription ID and the acknowledged offset.
%% KEYS: meta, subs, opts, acks, and the client hash outside Redis Cluster.
%% ARGV: topic, new topic ID, client ID, new subscription ID, start, options.
-define(SUBSCRIBE,
    ~"""
local meta_key, subs_key = KEYS[1], KEYS[2]
local opts_key, acks_key, client_key = KEYS[3], KEYS[4], KEYS[5]
local topic, new_id, client_id = ARGV[1], ARGV[2], ARGV[3]
local new_sub, start, options = ARGV[4], ARGV[5], ARGV[6]
local id_field, next_field = 'id:' .. topic, 'next:' .. topic
local id = redis.call('HGET', meta_key, id_field)
if not id then
  id = new_id
  redis.call('HSET', meta_key, id_field, id, next_field, 1)
end
-- An existing subscription keeps its progress. A new one starts before the first message,
-- or with 'latest' after the last stored one.
local sub = redis.call('HGET', subs_key, client_id)
local acked
if sub then
  acked = redis.call('ZSCORE', acks_key, sub)
else
  sub = new_sub
  acked = 0
  if start == 'latest' then
    acked = redis.call('HGET', meta_key, next_field) - 1
  end
  redis.call('HSET', subs_key, client_id, sub)
  redis.call('ZADD', acks_key, acked, sub)
end
redis.call('HSET', opts_key, client_id, options)
if client_key then
  redis.call('HSET', client_key, topic, options)
end
return {id, sub, acked}
"""
).

%% Returns the topic ID, the subscription ID and the acknowledged offset, or false when the
%% topic or the subscription does not exist.
%% KEYS: meta, subs, acks. ARGV: topic, client ID.
-define(SUBSCRIPTION_CURSOR,
    ~"""
local meta_key, subs_key, acks_key = KEYS[1], KEYS[2], KEYS[3]
local topic, client_id = ARGV[1], ARGV[2]
local id = redis.call('HGET', meta_key, 'id:' .. topic)
local sub = redis.call('HGET', subs_key, client_id)
if not id or not sub then
  return false
end
return {id, sub, redis.call('ZSCORE', acks_key, sub)}
"""
).

%% Deletes the subscription of a client. Returns 1 when it existed, 0 otherwise.
%% KEYS: subs, opts, acks, and the client hash outside Redis Cluster. ARGV: client ID, topic.
-define(UNSUBSCRIBE,
    ~"""
local subs_key, opts_key, acks_key, client_key = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local client_id, topic = ARGV[1], ARGV[2]
if client_key then
  redis.call('HDEL', client_key, topic)
end
local sub = redis.call('HGET', subs_key, client_id)
if not sub then
  return 0
end
redis.call('HDEL', subs_key, client_id)
redis.call('HDEL', opts_key, client_id)
redis.call('ZREM', acks_key, sub)
return 1
"""
).

%% Returns the tip and the entries after the cursor, or nothing when the topic ID changed.
%% KEYS: meta, log. ARGV: topic, topic ID, cursor, count.
-define(PAGE,
    ~"""
local meta_key, log_key = KEYS[1], KEYS[2]
local topic, id, cursor, count = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
local current = redis.call('HMGET', meta_key, 'id:' .. topic, 'next:' .. topic)
-- Another ID means that the topic was deleted, and possibly created again.
if current[1] ~= id then
  return {}
end
-- The tip is the last assigned offset. '(' starts after the cursor.
return {current[2] - 1, redis.call('XRANGE', log_key, '(' .. cursor .. '-0', '+', 'COUNT', count)}
"""
).

%% Returns the offset of the first entry not older than ARGV[1], or false when all of the
%% first ARGV[2] entries are older, with the offset of the last of them.
%% KEYS: log. ARGV: oldest published_at, scan limit.
-define(AGE_CUTOFF,
    ~"""
local log_key = KEYS[1]
local oldest, limit = tonumber(ARGV[1]), ARGV[2]
local entries = redis.call('XRANGE', log_key, '-', '+', 'COUNT', limit)
for _, entry in ipairs(entries) do
  local id, fields = entry[1], entry[2]
  -- fields[14] is the value of 'pub', the publication time.
  if tonumber(fields[14]) >= oldest then
    return {1, id}
  end
end
if #entries == 0 then
  return {0, false}
end
return {0, entries[#entries][1]}
"""
).

%% Deletes the keys and the slab fields of a topic without messages and subscriptions.
%% Returns 1 when the topic was deleted, 0 when it is still used.
%% KEYS: meta, log, subs, opts, acks. ARGV: topic.
-define(DROP_TOPIC,
    ~"""
local meta_key, log_key = KEYS[1], KEYS[2]
local subs_key, opts_key, acks_key = KEYS[3], KEYS[4], KEYS[5]
local topic = ARGV[1]
if redis.call('HLEN', subs_key) > 0 or redis.call('XLEN', log_key) > 0 then
  return 0
end
redis.call('DEL', log_key, subs_key, opts_key, acks_key)
redis.call('HDEL', meta_key, 'id:' .. topic, 'next:' .. topic)
return 1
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
    Keys = [meta_key(Conn, Namespace, Topic), topic_key(Conn, Namespace, Topic, log)],
    %% An invalid message fails here, before anything is written.
    Fields = lists:flatmap(fun message_fields/1, Messages),
    [Id, First] = eval(Conn, append, Keys, [Topic, new_id(), length(Messages) | Fields]),
    {ok, {to_int(Id), to_int(First)}}.

-doc """
Create a subscription, or keep the progress of an existing one, and return its cursor.
Outside Redis Cluster one script writes the slab and the client hash. In Redis Cluster the
client hash is in another slot, so it is written after the slab.
""".
-spec subscribe(
    connection(),
    namespace(),
    emqx_types:clientid(),
    emqx_types:topic(),
    emqx_types:subopts(),
    emqx_omp_backend:start_position()
) -> {ok, subscription()}.
subscribe(Conn, Namespace, ClientId, Topic, SubOpts, Start) ->
    Options = emqx_utils_json:encode(SubOpts),
    ClientKey = client_key(Namespace, ClientId),
    Keys =
        [meta_key(Conn, Namespace, Topic)] ++
            [topic_key(Conn, Namespace, Topic, S) || S <- [subs, opts, acks]] ++
            [ClientKey || not is_cluster(Conn)],
    Args = [Topic, new_id(), ClientId, new_id(), atom_to_binary(Start), Options],
    [Id, SubscriptionId, Cursor] = eval(Conn, subscribe, Keys, Args),
    ok = update_cluster_client_hash(Conn, [<<"HSET">>, ClientKey, Topic, Options]),
    {ok, #{
        subscription_id => to_int(SubscriptionId), topic_id => to_int(Id), cursor => to_int(Cursor)
    }}.

-doc "Read the stored replay cursor without changing the subscription.".
-spec subscription_cursor(connection(), namespace(), emqx_types:clientid(), emqx_types:topic()) ->
    {ok, subscription() | not_found}.
subscription_cursor(Conn, Namespace, ClientId, Topic) ->
    Keys = [
        meta_key(Conn, Namespace, Topic)
        | [topic_key(Conn, Namespace, Topic, S) || S <- [subs, acks]]
    ],
    case eval(Conn, subscription_cursor, Keys, [Topic, ClientId]) of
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

-doc """
Delete the subscription of a client to a topic. Outside Redis Cluster one script updates the
slab and the client hash. In Redis Cluster the client hash is updated after the slab.
""".
-spec unsubscribe(connection(), namespace(), emqx_types:clientid(), emqx_types:topic()) ->
    {ok, non_neg_integer()}.
unsubscribe(Conn, Namespace, ClientId, Topic) ->
    ClientKey = client_key(Namespace, ClientId),
    Keys =
        [topic_key(Conn, Namespace, Topic, S) || S <- [subs, opts, acks]] ++
            [ClientKey || not is_cluster(Conn)],
    Removed = to_int(eval(Conn, unsubscribe, Keys, [ClientId, Topic])),
    ok = update_cluster_client_hash(Conn, [<<"HDEL">>, ClientKey, Topic]),
    {ok, Removed}.

-doc "Save progress of an existing subscription without moving it backwards.".
-spec checkpoint(connection(), topic_ref(), subscription_id(), offset()) ->
    {ok, non_neg_integer()}.
checkpoint(Conn, {Namespace, Topic, _Id}, SubscriptionId, Offset) ->
    Key = topic_key(Conn, Namespace, Topic, acks),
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
    Keys = [meta_key(Conn, Namespace, Topic), topic_key(Conn, Namespace, Topic, log)],
    case eval(Conn, page, Keys, [Topic, Id, Cursor, Count]) of
        [] ->
            {ok, []};
        [Tip0, []] ->
            {ok, [{to_int(Tip0), null, null, null, null, null, null, null, null, null}]};
        [Tip0, Entries] ->
            Tip = to_int(Tip0),
            {ok, [page_row(Tip, Entry) || Entry <- Entries]}
    end.

-doc """
Return the topics of the namespace from the cursor `{Slab, ScanCursor}` on, about `Limit` at a
time, and the next cursor. Cleanup walks the slabs one after another.
Every topic may be dropped: the drop script checks that it is unused.
""".
-spec topics(connection(), namespace(), {non_neg_integer(), binary()} | undefined, pos_integer()) ->
    {ok, {[{topic_ref(), offset(), true}], {non_neg_integer(), binary()} | done}}.
topics(Conn, Namespace, undefined, Limit) ->
    topics(Conn, Namespace, {0, <<"0">>}, Limit);
topics(Conn, Namespace, {Slab, ScanCursor}, Limit) ->
    Slabs = slabs(Conn),
    Key = slab_key(Namespace, Slab, <<"meta">>),
    {ok, [NextScan, Fields]} = query(Conn, [
        <<"HSCAN">>, Key, ScanCursor, <<"MATCH">>, <<"id:*">>, <<"COUNT">>, Limit
    ]),
    Ids = [{Topic, Id} || {<<"id:", Topic/binary>>, Id} <- pairs(Fields)],
    Topics =
        case Ids of
            [] ->
                [];
            _ ->
                NextFields = [<<"next:", Topic/binary>> || {Topic, _} <- Ids],
                {ok, Nexts} = query(Conn, [<<"HMGET">>, Key | NextFields]),
                [
                    {{Namespace, Topic, to_int(Id)}, to_int(Next), true}
                 || {{Topic, Id}, Next} <- lists:zip(Ids, Nexts), is_binary(Next)
                ]
        end,
    Next =
        case NextScan of
            <<"0">> when Slab + 1 >= Slabs -> done;
            <<"0">> -> {Slab + 1, <<"0">>};
            _ -> {Slab, NextScan}
        end,
    {ok, {Topics, Next}}.

-doc "Delete the keys and slab fields of a topic that has no messages and no subscriptions.".
-spec drop_topic(connection(), topic_ref()) -> {ok, non_neg_integer()}.
drop_topic(Conn, {Namespace, Topic, _Id}) ->
    Keys = [
        meta_key(Conn, Namespace, Topic)
        | [topic_key(Conn, Namespace, Topic, S) || S <- [log, subs, opts, acks]]
    ],
    {ok, to_int(eval(Conn, drop_topic, Keys, [Topic]))}.

-doc """
Return the first offset that is not older than `Oldest`, or `Next` when all are older.
One call reads a bounded number of entries. When all of them are older, return the offset
after the last one, and the next cleanup cycle continues from there.
""".
-spec age_cutoff(connection(), topic_ref(), offset(), integer()) -> {ok, offset()}.
age_cutoff(Conn, {Namespace, Topic, _Id}, Next, Oldest) ->
    Key = topic_key(Conn, Namespace, Topic, log),
    case eval(Conn, age_cutoff, [Key], [Oldest, ?AGE_SCAN_LIMIT]) of
        [<<"1">>, EntryId] -> {ok, entry_offset(EntryId)};
        [<<"0">>, undefined] -> {ok, Next};
        [<<"0">>, EntryId] -> {ok, entry_offset(EntryId) + 1}
    end.

-doc "Return the first offset that some subscription has not acknowledged.".
-spec consumed_cutoff(connection(), topic_ref(), offset()) -> {ok, offset()}.
consumed_cutoff(Conn, {Namespace, Topic, _Id}, Next) ->
    Key = topic_key(Conn, Namespace, Topic, acks),
    case query(Conn, [<<"ZRANGE">>, Key, 0, 0, <<"WITHSCORES">>]) of
        {ok, []} -> {ok, Next};
        {ok, [_Member, Acked]} -> {ok, to_int(Acked) + 1}
    end.

-doc "Delete the messages below `Cutoff`.".
-spec trim(connection(), topic_ref(), offset(), pos_integer()) -> {ok, non_neg_integer()}.
trim(Conn, {Namespace, Topic, _Id}, Cutoff, _Batch) ->
    Key = topic_key(Conn, Namespace, Topic, log),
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
        {drop_topic, ?DROP_TOPIC}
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

-doc "Return a key of a topic in its slab, such as `omp:{Tag}:log:<topic>`.".
topic_key(Conn, Namespace, Topic, Suffix) ->
    slab_key(Namespace, slab(Conn, Namespace, Topic), [atom_to_binary(Suffix), $:, Topic]).

meta_key(Conn, Namespace, Topic) ->
    slab_key(Namespace, slab(Conn, Namespace, Topic), <<"meta">>).

slab(Conn, Namespace, Topic) ->
    case slabs(Conn) of
        1 -> 0;
        Slabs -> erlang:crc32([Namespace, 0, Topic]) rem Slabs
    end.

-doc "Return the number of slabs of a namespace: several in Redis Cluster, one otherwise.".
slabs(Conn) ->
    case is_cluster(Conn) of
        true -> ?CLUSTER_SLABS;
        false -> 1
    end.

-doc "Run a client hash command in Redis Cluster, where the scripts cannot update the hash.".
update_cluster_client_hash(Conn, Command) ->
    case is_cluster(Conn) of
        true ->
            {ok, _} = query(Conn, Command),
            ok;
        false ->
            ok
    end.

is_cluster({cluster, _Pool}) -> true;
is_cluster(_Client) -> false.

-doc """
Build a key with the hash tag of a slab. The base62 alphabet has no braces, colons or dots, and
the topic follows the tag, so a topic cannot change the slot of its keys.
""".
slab_key(Namespace, Slab, Suffix) ->
    Tag = [emqx_base62:encode(Namespace), $., integer_to_binary(Slab)],
    iolist_to_binary([<<"omp:{">>, Tag, <<"}:">>, Suffix]).

client_key(Namespace, ClientId) ->
    Tag = [emqx_base62:encode(Namespace), $., emqx_base62:encode(ClientId)],
    iolist_to_binary([<<"omp:{">>, Tag, <<"}:client">>]).
