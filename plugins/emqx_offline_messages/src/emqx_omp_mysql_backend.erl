%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_mysql_backend).
-moduledoc "Fixed MySQL statements for ordered offline message storage.".
-behaviour(emqx_omp_backend).
-include("emqx_omp.hrl").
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
    query/3
]).

%% Size of the `client_id` column.
-define(MAX_CLIENT_ID_LENGTH, 2048).

-type config() :: emqx_omp_backend:config().
-type namespace() :: emqx_omp_backend:namespace().
-type topic_id() :: emqx_omp_backend:topic_id().
-type topic_ref() :: emqx_omp_backend:topic_ref().
-type subscription_id() :: emqx_omp_backend:subscription_id().
-type subscription() :: emqx_omp_backend:subscription().
-type offset() :: emqx_omp_backend:offset().
-type connection() :: mysql:connection().

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-doc "Return no processes; each pool worker opens its own connection.".
-spec child_specs(config()) -> [].
child_specs(_Config) -> [].

-doc "Open a MySQL connection in read-committed isolation.".
-spec connect(config()) -> {ok, connection()} | {error, term()}.
connect(#{connection := Options}) -> mysql:start_link(Options).

-doc "Close a MySQL connection.".
-spec close(connection()) -> ok.
close(Conn) ->
    unlink(Conn),
    mysql:stop(Conn).

-doc """
Install the packaged schema unless it is already complete.
Concurrent installations are safe, because every statement is idempotent.
A complete schema is never changed.
""".
-spec install(config()) -> ok.
install(Config) ->
    {ok, Conn} = connect(Config),
    try
        case is_installed(Conn) of
            true ->
                ok;
            false ->
                {ok, SQL} = file:read_file(
                    filename:join(code:priv_dir(emqx_offline_messages), "mysql.sql")
                ),
                {ok, _} = query(Conn, SQL, []),
                health(Conn)
        end
    after
        close(Conn)
    end.

-doc "Check the schema version.".
-spec health(connection()) -> ok.
health(Conn) ->
    {ok, [{1}]} = query(Conn, "SELECT version FROM mqtt_omp_schema", []),
    ok.

-doc """
Commit a batch at consecutive offsets.
The transaction is sent as one multi-statement query, so the topic row lock is held for one
round trip. The lock makes other appends to the topic wait until commit. A rollback releases
the reserved offsets.
""".
-spec append(connection(), namespace(), emqx_types:topic(), [
    emqx_omp_backend:encoded_message(), ...
]) ->
    {ok, {topic_id(), offset()}}.
append(Conn, Namespace, Topic, [_ | _] = Messages) ->
    {TopicId, _Next} = ensure_topic(Conn, Namespace, Topic),
    %% Values enter the text only through `sql_int/1` and `sql_bin/1`.
    Id = sql_int(TopicId),
    Rows = [
        append_row(Id, Index, Message)
     || {Index, Message} <- lists:enumerate(0, Messages)
    ],
    %% The reset makes a missing topic row fail the insert instead of reusing an old offset.
    Head = io_lib:format(
        """
        SET @omp_first = NULL;
        START TRANSACTION;
        SELECT next_offset INTO @omp_first FROM mqtt_omp_topic WHERE topic_id = ~s FOR UPDATE;
        UPDATE mqtt_omp_topic SET next_offset = next_offset + ~s WHERE topic_id = ~s;
        INSERT INTO mqtt_omp_message
        (topic_id, msg_offset, message_id, sender, qos, retain, payload, properties,
         published_at, expires_at) VALUES~n
        """,
        [Id, sql_int(length(Messages)), Id]
    ),
    %% The rows hold the payloads, so they stay iodata instead of formatted text.
    SQL = [Head, lists:join(",\n", Rows), ";\nCOMMIT;\nSELECT @omp_first"],
    {ok, First} = call_append(Conn, SQL),
    {ok, {TopicId, First}}.

-doc "Create a subscription, or keep the progress of an existing one, and return its cursor.".
-spec subscribe(
    connection(),
    namespace(),
    emqx_types:clientid(),
    emqx_types:topic(),
    emqx_types:subopts(),
    emqx_omp_backend:start_position()
) ->
    {ok, subscription()}.
subscribe(Conn, Namespace, ClientId, Topic, SubOpts, Start) ->
    {Id, Next} = ensure_topic(Conn, Namespace, Topic),
    Ack =
        case Start of
            earliest -> 0;
            latest -> Next - 1
        end,
    Options = emqx_utils_json:encode(SubOpts),
    {ok, _} = query(Conn, """
    INSERT INTO mqtt_omp_subscription
      (namespace, client_id, topic_id, subopts, ack_offset)
    VALUES (?, ?, ?, ?, ?)
    ON DUPLICATE KEY UPDATE subopts = ?
    """, [Namespace, ClientId, Id, Options, Ack, Options]),
    {ok, [{SubscriptionId, Cursor}]} = query(Conn, """
    SELECT subscription_id, ack_offset FROM mqtt_omp_subscription
    WHERE namespace = ? AND client_id = ? AND topic_id = ?
    """, [Namespace, ClientId, Id]),
    {ok, #{subscription_id => SubscriptionId, topic_id => Id, cursor => Cursor}}.

-doc "Read the stored replay cursor without changing the subscription.".
-spec subscription_cursor(connection(), namespace(), emqx_types:clientid(), emqx_types:topic()) ->
    {ok, subscription() | not_found}.
subscription_cursor(Conn, Namespace, ClientId, Topic) ->
    Result = query(Conn, """
    SELECT s.subscription_id, t.topic_id, s.ack_offset FROM mqtt_omp_subscription s
    JOIN mqtt_omp_topic t USING (topic_id)
    WHERE s.namespace = ? AND s.client_id = ? AND t.namespace = ? AND t.topic = ?
    """, [Namespace, ClientId, Namespace, Topic]),
    case Result of
        {ok, [{SubscriptionId, Id, Cursor}]} ->
            {ok, #{subscription_id => SubscriptionId, topic_id => Id, cursor => Cursor}};
        {ok, []} ->
            {ok, not_found}
    end.

-doc "Return a client's subscriptions with their topics and options.".
-spec restore(connection(), namespace(), emqx_types:clientid()) ->
    {ok, [emqx_omp_backend:subscription_row()]}.
restore(Conn, Namespace, ClientId) ->
    query(Conn, """
    SELECT t.topic, s.subopts FROM mqtt_omp_subscription s
    JOIN mqtt_omp_topic t USING (topic_id) WHERE s.namespace = ? AND s.client_id = ?
    """, [Namespace, ClientId]).

-doc "Remove an explicitly unsubscribed topic.".
-spec unsubscribe(connection(), namespace(), emqx_types:clientid(), emqx_types:topic()) ->
    {ok, non_neg_integer()}.
unsubscribe(Conn, Namespace, ClientId, Topic) ->
    query(Conn, """
    DELETE s FROM mqtt_omp_subscription s JOIN mqtt_omp_topic t USING (topic_id)
    WHERE s.namespace = ? AND s.client_id = ? AND t.namespace = ? AND t.topic = ?
    """, [Namespace, ClientId, Namespace, Topic]).

-doc "Save progress of a subscription without moving it backwards.".
-spec checkpoint(connection(), topic_ref(), subscription_id(), offset()) ->
    {ok, non_neg_integer()}.
checkpoint(Conn, _TopicRef, SubscriptionId, Offset) ->
    query(Conn, """
    UPDATE mqtt_omp_subscription SET ack_offset = GREATEST(ack_offset, ?)
    WHERE subscription_id = ?
    """, [Offset, SubscriptionId]).

-doc "Read an ordered page and its tip from one statement snapshot.".
-spec page(connection(), topic_ref(), offset(), pos_integer()) ->
    {ok, [emqx_omp_backend:page_row()]}.
page(Conn, {_Namespace, _Topic, TopicId}, Cursor, Count) ->
    {ok, Rows} = query(Conn, """
    SELECT t.next_offset - 1, m.msg_offset, m.message_id, m.sender, m.qos, m.retain,
           m.payload, m.properties, m.published_at, m.expires_at
    FROM mqtt_omp_topic t LEFT JOIN (
      SELECT * FROM mqtt_omp_message WHERE topic_id = ? AND msg_offset > ?
      ORDER BY msg_offset LIMIT ?
    ) m ON m.topic_id = t.topic_id WHERE t.topic_id = ? ORDER BY m.msg_offset
    """, [TopicId, Cursor, Count, TopicId]),
    {ok, [normalize_row(Row) || Row <- Rows]}.

-doc "Enumerate the namespace's topics in topic ID order and tell whether their lease ended.".
-spec topics(connection(), namespace(), topic_id() | undefined, pos_integer()) ->
    {ok, {[{topic_ref(), offset(), boolean()}], topic_id() | done}}.
topics(Conn, Namespace, Cursor, Limit) ->
    {ok, Rows} = query(Conn, """
    SELECT topic, topic_id, next_offset, deadline < UNIX_TIMESTAMP() FROM mqtt_omp_topic
    WHERE namespace = ? AND topic_id > ? ORDER BY topic_id LIMIT ?
    """, [Namespace, after_id(Cursor), Limit]),
    Topics = [
        {{Namespace, Topic, Id}, Next, IsExpired =:= 1}
     || {Topic, Id, Next, IsExpired} <- Rows
    ],
    {ok, {Topics, next_cursor(Rows, Limit)}}.

-doc "Delete the topic row if its lease ended and it has no messages and no subscriptions.".
-spec drop_topic(connection(), topic_ref()) -> {ok, non_neg_integer()}.
drop_topic(Conn, {_Namespace, _Topic, TopicId}) ->
    query(Conn, """
    DELETE FROM mqtt_omp_topic WHERE topic_id = ? AND deadline < UNIX_TIMESTAMP()
    AND NOT EXISTS (SELECT 1 FROM mqtt_omp_message WHERE topic_id = ?)
    AND NOT EXISTS (SELECT 1 FROM mqtt_omp_subscription WHERE topic_id = ?)
    """, [TopicId, TopicId, TopicId]).

-doc "Find the first offset outside the expired prefix.".
-spec age_cutoff(connection(), topic_ref(), offset(), integer()) -> {ok, offset()}.
age_cutoff(Conn, {_Namespace, _Topic, TopicId}, Next, Oldest) ->
    Result = query(Conn, """
    SELECT msg_offset FROM mqtt_omp_message
    WHERE topic_id = ? AND published_at >= ? ORDER BY msg_offset LIMIT 1
    """, [TopicId, Oldest]),
    case Result of
        {ok, [{Offset}]} -> {ok, Offset};
        {ok, []} -> {ok, Next}
    end.

-doc "Find the first offset that some subscription has not acknowledged.".
-spec consumed_cutoff(connection(), topic_ref(), offset()) -> {ok, offset()}.
consumed_cutoff(Conn, {_Namespace, _Topic, TopicId}, Next) ->
    SQL = "SELECT min(ack_offset) FROM mqtt_omp_subscription WHERE topic_id = ?",
    case query(Conn, SQL, [TopicId]) of
        {ok, [{null}]} -> {ok, Next};
        {ok, [{Ack}]} -> {ok, Ack + 1}
    end.

-doc "Delete the retained prefix in bounded batches.".
-spec trim(connection(), topic_ref(), offset(), pos_integer()) -> {ok, non_neg_integer()}.
trim(Conn, {_Namespace, _Topic, TopicId}, Cutoff, Batch) -> trim(Conn, TopicId, Cutoff, Batch, 0).

-doc "Return the largest client ID, in bytes, that the subscription table can store.".
-spec max_client_id_length() -> pos_integer().
max_client_id_length() -> ?MAX_CLIENT_ID_LENGTH.

-doc "Run a fixed statement and normalize driver results.".
-spec query(connection(), mysql:query(), [mysql:query_param()]) ->
    {ok, [tuple()] | non_neg_integer()}.
query(Conn, SQL, Params) ->
    Result =
        case Params of
            [] -> mysql:query(Conn, SQL);
            _ -> mysql:query(Conn, SQL, Params)
        end,
    case Result of
        {ok, _Columns, Rows} -> {ok, [list_to_tuple(Row) || Row <- Rows]};
        ok -> {ok, mysql:affected_rows(Conn)};
        {error, Reason} -> error({mysql, Reason})
    end.

%%------------------------------------------------------------------------------
%% Private
%%------------------------------------------------------------------------------

-doc """
Return the topic ID and next offset. Create the topic row or renew its lease when the lease
ends within the margin, so cleanup keeps the row while the caller uses the ID.
The read takes no lock, so it does not wait for appends to the topic.
""".
ensure_topic(Conn, Namespace, Topic) ->
    case select_topic(Conn, Namespace, Topic) of
        {ok, [{Id, Next, 1}]} ->
            {Id, Next};
        {ok, _} ->
            {ok, _} = query(Conn, """
            INSERT INTO mqtt_omp_topic(namespace, topic, deadline)
            VALUES (?, ?, UNIX_TIMESTAMP() + ?)
            ON DUPLICATE KEY UPDATE deadline = GREATEST(deadline, UNIX_TIMESTAMP() + ?)
            """, [Namespace, Topic, ?TOPIC_LEASE, ?TOPIC_LEASE]),
            {ok, [{Id, Next, 1}]} = select_topic(Conn, Namespace, Topic),
            {Id, Next}
    end.

-doc "Read the topic ID, the next offset and whether the lease lasts longer than the margin.".
select_topic(Conn, Namespace, Topic) ->
    query(Conn, """
    SELECT topic_id, next_offset, deadline >= UNIX_TIMESTAMP() + ? FROM mqtt_omp_topic
    WHERE namespace = ? AND topic = ?
    """, [?TOPIC_LEASE_MARGIN, Namespace, Topic]).

-doc """
Run the append transaction and return the first offset.
A failed statement stops the query and can leave the transaction open, so it is rolled back.
""".
call_append(Conn, SQL) ->
    case mysql:query(Conn, SQL) of
        {ok, _Columns, [[First]]} when is_integer(First) ->
            {ok, First};
        {error, Reason} ->
            ok = mysql:query(Conn, <<"ROLLBACK">>),
            error({mysql, Reason})
    end.

-doc "Format an encoded message as a row of the append insert at offset `@omp_first + Index`.".
append_row(Id, Index, #{
    message_id := MessageId,
    sender := Sender,
    qos := QoS,
    retain := Retain,
    payload := Payload,
    properties := Properties,
    published_at := Published,
    expires_at := Expiry
}) ->
    Values = [
        Id,
        ["@omp_first + ", sql_int(Index)],
        sql_bin(base64:decode(MessageId)),
        sql_bin(Sender),
        sql_int(QoS),
        sql_int(retain_value(Retain)),
        sql_bin(base64:decode(Payload)),
        sql_bin(emqx_utils_json:encode(Properties)),
        sql_int(Published),
        case Expiry of
            null -> <<"NULL">>;
            _ -> sql_int(Expiry)
        end
    ],
    ["(", lists:join(", ", Values), ")"].

-doc "Return an integer as an SQL literal. Any other term fails.".
sql_int(Int) when is_integer(Int) -> integer_to_binary(Int).

-doc """
Return bytes as an SQL expression. The base64 alphabet has no quote or backslash, so the
literal needs no escaping in any `sql_mode` or connection character set.
""".
sql_bin(Bin) when is_binary(Bin) -> ["FROM_BASE64('", base64:encode(Bin), "')"].

after_id(undefined) -> 0;
after_id(Id) when is_integer(Id) -> Id.

-doc "Return the topic ID to continue after, or `done` after a short batch.".
next_cursor(Rows, Limit) when length(Rows) < Limit -> done;
next_cursor(Rows, _Limit) -> element(2, lists:last(Rows)).

retain_value(true) -> 1;
retain_value(false) -> 0.

-doc "Return `true` when the schema version is present.".
is_installed(Conn) ->
    try health(Conn) of
        ok -> true
    catch
        error:_ -> false
    end.

normalize_row(Row) when ?IS_EMPTY_PAGE_ROW(Row) ->
    Row;
normalize_row({Tip, Offset, Id, Sender, QoS, Retain, Payload, Properties, Published, Expiry}) ->
    {Tip, Offset, Id, Sender, QoS, Retain =:= 1, Payload, Properties, Published, Expiry}.

trim(Conn, TopicId, Cutoff, Batch, Removed) ->
    {ok, Count} = query(Conn, """
    DELETE FROM mqtt_omp_message WHERE topic_id = ? AND msg_offset < ?
    ORDER BY msg_offset LIMIT ?
    """, [TopicId, Cutoff, Batch]),
    case Count < Batch of
        true -> {ok, Removed + Count};
        false -> trim(Conn, TopicId, Cutoff, Batch, Removed + Count)
    end.
