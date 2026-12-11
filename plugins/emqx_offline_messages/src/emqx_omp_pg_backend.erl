%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_pg_backend).
-behaviour(emqx_omp_backend).
-include("emqx_omp.hrl").
-moduledoc """
Fixed PostgreSQL statements of the offline message backend.
Each function runs on the given connection and raises an error when a statement fails.
""".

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

%% Inserts the JSON array `$4` of `$3` messages at consecutive offsets in array order and
%% renews the topic lease to `$5` seconds. Returns no row when the topic row does not exist.
-define(APPEND, """
WITH t AS (
  UPDATE mqtt_omp_topic SET next_offset = next_offset + $3,
    deadline = GREATEST(deadline, extract(epoch FROM now())::bigint + $5::bigint)
  WHERE namespace = $1 AND topic = $2
  RETURNING topic_id, next_offset - $3 AS first_offset
), m AS (
  INSERT INTO mqtt_omp_message
    (topic_id, msg_offset, message_id, sender, qos, retain, payload, properties, published_at,
     expires_at)
  SELECT t.topic_id, t.first_offset + a.ord - 1, decode(a.m->>'message_id', 'base64'),
         a.m->>'sender', (a.m->>'qos')::smallint, (a.m->>'retain')::boolean,
         decode(a.m->>'payload', 'base64'), a.m->'properties',
         (a.m->>'published_at')::bigint, (a.m->>'expires_at')::bigint
  FROM t, jsonb_array_elements($4::jsonb) WITH ORDINALITY AS a(m, ord)
)
SELECT topic_id, first_offset FROM t
""").

-type namespace() :: emqx_omp_backend:namespace().
-type topic_id() :: emqx_omp_backend:topic_id().
-type topic_ref() :: emqx_omp_backend:topic_ref().
-type subscription_id() :: emqx_omp_backend:subscription_id().
-type subscription() :: emqx_omp_backend:subscription().
-type offset() :: emqx_omp_backend:offset().
-type start_position() :: emqx_omp_backend:start_position().
-type timestamp_ms() :: integer().
-type encoded_message() :: emqx_omp_backend:encoded_message().
-type page_row() :: emqx_omp_backend:page_row().
-type subscription_row() :: emqx_omp_backend:subscription_row().

%%------------------------------------------------------------------------------
%% API
%%------------------------------------------------------------------------------

-doc "Return no processes; each pool worker opens its own connection.".
-spec child_specs(emqx_omp_backend:config()) -> [].
child_specs(_Config) -> [].

-doc "Open a PostgreSQL connection with the configured statement timeout.".
-spec connect(emqx_omp_backend:config()) -> {ok, epgsql:connection()} | {error, term()}.
connect(#{connection := Options} = Config) ->
    case epgsql:connect(Options) of
        {ok, Conn} ->
            case Config of
                #{set_statement_timeout := true, query_timeout := Timeout} ->
                    {ok, _, _} = epgsql:equery(
                        Conn, "SELECT set_config('statement_timeout', $1, false)", [
                            integer_to_binary(Timeout)
                        ]
                    );
                #{set_statement_timeout := false} ->
                    ok
            end,
            {ok, Conn};
        Error ->
            Error
    end.

-doc "Close a PostgreSQL connection.".
-spec close(epgsql:connection()) -> ok.
close(Conn) ->
    unlink(Conn),
    epgsql:close(Conn).

-doc "Install the packaged PostgreSQL schema.".
-spec install(emqx_omp_backend:config()) -> ok.
install(Config) ->
    {ok, Conn} = connect(Config),
    try
        {ok, SQL} = file:read_file(
            filename:join(code:priv_dir(emqx_offline_messages), "postgresql.sql")
        ),
        Results = epgsql:squery(Conn, SQL),
        [] = [Error || {error, _} = Error <- Results],
        ok
    after
        close(Conn)
    end.

-doc "Check that the schema version table exists and contains version 1.".
-spec health(epgsql:connection()) -> ok.
health(Conn) ->
    {ok, [{1}]} = query(Conn, "SELECT version FROM mqtt_omp_schema", []),
    ok.

-doc """
Append encoded messages with consecutive offsets and return the topic ID and first offset.
The statement locks the topic row to reserve the offsets, so other appends to the topic wait
until it commits. A failed statement releases the reservation.
""".
-spec append(epgsql:connection(), namespace(), emqx_types:topic(), [encoded_message(), ...]) ->
    {ok, {topic_id(), offset()}}.
append(Conn, Namespace, Topic, [_ | _] = Messages) ->
    Params = [Namespace, Topic, length(Messages), emqx_utils_json:encode(Messages), ?TOPIC_LEASE],
    case query(Conn, ?APPEND, Params) of
        {ok, [{Id, First}]} ->
            {ok, {Id, First}};
        {ok, []} ->
            %% The topic row does not exist yet.
            _ = ensure_topic(Conn, Namespace, Topic),
            {ok, [{Id, First}]} = query(Conn, ?APPEND, Params),
            {ok, {Id, First}}
    end.

-doc "Create a subscription, or keep the progress of an existing one, and return its cursor.".
-spec subscribe(
    epgsql:connection(),
    namespace(),
    emqx_types:clientid(),
    emqx_types:topic(),
    emqx_types:subopts(),
    start_position()
) -> {ok, subscription()}.
subscribe(Conn, Namespace, ClientId, Topic, SubOpts, Start) ->
    {Id, Next} = ensure_topic(Conn, Namespace, Topic),
    Ack =
        case Start of
            earliest -> 0;
            latest -> Next - 1
        end,
    {ok, [{SubscriptionId, Cursor}]} = query(Conn, """
    INSERT INTO mqtt_omp_subscription(namespace, client_id, topic_id, subopts, ack_offset)
    VALUES ($1, $2, $3, $4::jsonb, $5)
    ON CONFLICT (namespace, client_id, topic_id) DO UPDATE
    SET subopts = EXCLUDED.subopts
    RETURNING subscription_id, ack_offset
    """, [Namespace, ClientId, Id, emqx_utils_json:encode(SubOpts), Ack]),
    {ok, #{subscription_id => SubscriptionId, topic_id => Id, cursor => Cursor}}.

-doc "Read the stored replay cursor without changing the subscription.".
-spec subscription_cursor(
    epgsql:connection(), namespace(), emqx_types:clientid(), emqx_types:topic()
) ->
    {ok, subscription() | not_found}.
subscription_cursor(Conn, Namespace, ClientId, Topic) ->
    Result = query(Conn, """
    SELECT s.subscription_id, t.topic_id, s.ack_offset FROM mqtt_omp_subscription s
    JOIN mqtt_omp_topic t USING (topic_id)
    WHERE s.namespace = $1 AND s.client_id = $2 AND t.namespace = $1 AND t.topic = $3
    """, [Namespace, ClientId, Topic]),
    case Result of
        {ok, [{SubscriptionId, Id, Cursor}]} ->
            {ok, #{subscription_id => SubscriptionId, topic_id => Id, cursor => Cursor}};
        {ok, []} ->
            {ok, not_found}
    end.

-doc "Return the client's subscriptions with their topics and options.".
-spec restore(epgsql:connection(), namespace(), emqx_types:clientid()) ->
    {ok, [subscription_row()]}.
restore(Conn, Namespace, ClientId) ->
    query(Conn, """
    SELECT t.topic, s.subopts FROM mqtt_omp_subscription s JOIN mqtt_omp_topic t USING (topic_id)
    WHERE s.namespace = $1 AND s.client_id = $2
    """, [Namespace, ClientId]).

-doc "Delete the subscription of a client to a topic.".
-spec unsubscribe(epgsql:connection(), namespace(), emqx_types:clientid(), emqx_types:topic()) ->
    {ok, non_neg_integer()}.
unsubscribe(Conn, Namespace, ClientId, Topic) ->
    query(Conn, """
    DELETE FROM mqtt_omp_subscription s USING mqtt_omp_topic t
    WHERE s.topic_id = t.topic_id AND s.namespace = $1 AND s.client_id = $2
      AND t.namespace = $1 AND t.topic = $3
    """, [Namespace, ClientId, Topic]).

-doc "Save acknowledged progress of a subscription. Progress never moves backwards.".
-spec checkpoint(epgsql:connection(), topic_ref(), subscription_id(), offset()) ->
    {ok, non_neg_integer()}.
checkpoint(Conn, _TopicRef, SubscriptionId, Offset) ->
    query(Conn, """
    UPDATE mqtt_omp_subscription SET ack_offset = GREATEST(ack_offset, $2)
    WHERE subscription_id = $1
    """, [SubscriptionId, Offset]).

-doc """
Return up to `Count` rows after `Cursor` with the topic tip in every row.
When no rows follow, return one row with null message fields.
""".
-spec page(epgsql:connection(), topic_ref(), offset(), pos_integer()) -> {ok, [page_row()]}.
page(Conn, {_Namespace, _Topic, TopicId}, Cursor, Count) ->
    query(Conn, """
    SELECT t.next_offset - 1, m.msg_offset, m.message_id, m.sender, m.qos, m.retain,
           m.payload, m.properties, m.published_at, m.expires_at
    FROM mqtt_omp_topic t LEFT JOIN LATERAL (
      SELECT * FROM mqtt_omp_message
      WHERE topic_id = t.topic_id AND msg_offset > $2 ORDER BY msg_offset LIMIT $3
    ) m ON true
    WHERE t.topic_id = $1 ORDER BY m.msg_offset
    """, [TopicId, Cursor, Count]).

-doc """
Return up to `Limit` topics of a namespace after the topic ID `Cursor`, in topic ID order, with
their next offsets and whether their lease ended, and the topic ID to continue after.
""".
-spec topics(epgsql:connection(), namespace(), topic_id() | undefined, pos_integer()) ->
    {ok, {[{topic_ref(), Next :: offset(), IsExpired :: boolean()}], topic_id() | done}}.
topics(Conn, Namespace, Cursor, Limit) ->
    {ok, Rows} = query(Conn, """
    SELECT topic, topic_id, next_offset, deadline < extract(epoch FROM now())::bigint
    FROM mqtt_omp_topic
    WHERE namespace = $1 AND topic_id > $2 ORDER BY topic_id LIMIT $3
    """, [Namespace, after_id(Cursor), Limit]),
    Topics = [{{Namespace, Topic, Id}, Next, IsExpired} || {Topic, Id, Next, IsExpired} <- Rows],
    {ok, {Topics, next_cursor(Rows, Limit)}}.

-doc "Delete the topic row if its lease ended and it has no messages and no subscriptions.".
-spec drop_topic(epgsql:connection(), topic_ref()) -> {ok, non_neg_integer()}.
drop_topic(Conn, {_Namespace, _Topic, TopicId}) ->
    query(Conn, """
    DELETE FROM mqtt_omp_topic
    WHERE topic_id = $1 AND deadline < extract(epoch FROM now())::bigint
    AND NOT EXISTS (SELECT 1 FROM mqtt_omp_message WHERE topic_id = $1)
    AND NOT EXISTS (SELECT 1 FROM mqtt_omp_subscription WHERE topic_id = $1)
    """, [TopicId]).

-doc "Return the first offset that is not older than `Oldest`, or `Next` when all are older.".
-spec age_cutoff(epgsql:connection(), topic_ref(), offset(), timestamp_ms()) -> {ok, offset()}.
age_cutoff(Conn, {_Namespace, _Topic, TopicId}, Next, Oldest) ->
    %% The scan stops at the end of the expired prefix.
    Result = query(Conn, """
    SELECT msg_offset FROM mqtt_omp_message
    WHERE topic_id = $1 AND published_at >= $2 ORDER BY msg_offset LIMIT 1
    """, [TopicId, Oldest]),
    case Result of
        {ok, [{Offset}]} -> {ok, Offset};
        {ok, []} -> {ok, Next}
    end.

-doc "Return the first offset that some subscription has not acknowledged.".
-spec consumed_cutoff(epgsql:connection(), topic_ref(), offset()) -> {ok, offset()}.
consumed_cutoff(Conn, {_Namespace, _Topic, TopicId}, Next) ->
    SQL = "SELECT min(ack_offset) FROM mqtt_omp_subscription WHERE topic_id = $1",
    case query(Conn, SQL, [TopicId]) of
        {ok, [{null}]} -> {ok, Next};
        {ok, [{Acked}]} -> {ok, Acked + 1}
    end.

-doc "Delete messages below `Cutoff` in primary key ranges of at most `Batch` offsets.".
-spec trim(epgsql:connection(), topic_ref(), offset(), pos_integer()) ->
    {ok, Removed :: non_neg_integer()}.
trim(Conn, {_Namespace, _Topic, TopicId}, Cutoff, Batch) ->
    Result = query(Conn, """
    SELECT min(msg_offset), max(msg_offset) FROM mqtt_omp_message
    WHERE topic_id = $1 AND msg_offset < $2
    """, [TopicId, Cutoff]),
    case Result of
        {ok, [{null, null}]} -> {ok, 0};
        {ok, [{Min, Max}]} -> trim_range(Conn, TopicId, Min, Max, Batch, 0)
    end.

-doc "Return `infinity`, because the `text` client ID column has no length limit.".
-spec max_client_id_length() -> infinity.
max_client_id_length() -> infinity.

-doc "Run a parameterized statement and raise an error when it fails.".
-spec query(epgsql:connection(), epgsql:sql_query(), [epgsql:bind_param()]) ->
    {ok, [tuple()] | non_neg_integer()}.
query(Conn, SQL, Params) ->
    case epgsql:equery(Conn, SQL, Params) of
        {ok, _Columns, Rows} -> {ok, Rows};
        {ok, Count} -> {ok, Count};
        {ok, _Count, _Columns, Rows} -> {ok, Rows};
        {error, Error} -> error({postgresql, Error})
    end.

%%------------------------------------------------------------------------------
%% Private
%%------------------------------------------------------------------------------

-doc """
Return the topic ID and next offset. Create the topic row or renew its lease when the lease
ends within the margin, so cleanup keeps the row while the caller uses the ID.
""".
ensure_topic(Conn, Namespace, Topic) ->
    Result = query(Conn, """
    SELECT topic_id, next_offset FROM mqtt_omp_topic
    WHERE namespace = $1 AND topic = $2
      AND deadline >= extract(epoch FROM now())::bigint + $3::bigint
    """, [Namespace, Topic, ?TOPIC_LEASE_MARGIN]),
    case Result of
        {ok, [Row]} ->
            Row;
        {ok, []} ->
            {ok, [Row]} = query(Conn, """
            INSERT INTO mqtt_omp_topic(namespace, topic, deadline)
            VALUES ($1, $2, extract(epoch FROM now())::bigint + $3)
            ON CONFLICT (namespace, topic) DO UPDATE
            SET deadline = GREATEST(mqtt_omp_topic.deadline, EXCLUDED.deadline)
            RETURNING topic_id, next_offset
            """, [Namespace, Topic, ?TOPIC_LEASE]),
            Row
    end.

after_id(undefined) -> 0;
after_id(Id) when is_integer(Id) -> Id.

-doc "Return the topic ID to continue after, or `done` after a short batch.".
next_cursor(Rows, Limit) when length(Rows) < Limit -> done;
next_cursor(Rows, _Limit) -> element(2, lists:last(Rows)).

-doc "Delete a retained prefix in bounded offset ranges and count the removed rows.".
trim_range(_Conn, _TopicId, Min, Max, _Batch, Removed) when Min > Max ->
    {ok, Removed};
trim_range(Conn, TopicId, Min, Max, Batch, Removed0) ->
    Last = min(Max, Min + Batch - 1),
    {ok, Count} = query(Conn, """
    DELETE FROM mqtt_omp_message WHERE topic_id = $1 AND msg_offset BETWEEN $2 AND $3
    """, [TopicId, Min, Last]),
    trim_range(Conn, TopicId, Last + 1, Max, Batch, Removed0 + Count).
