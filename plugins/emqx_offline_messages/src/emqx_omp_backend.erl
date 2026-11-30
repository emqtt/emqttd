%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-module(emqx_omp_backend).
-moduledoc "Storage contract for ordered offline messages and independent subscriber progress.".

-export_type([
    config/0,
    namespace/0,
    topic_id/0,
    topic_ref/0,
    subscription_id/0,
    subscription/0,
    offset/0,
    start_position/0,
    encoded_message/0,
    page_row/0,
    subscription_row/0
]).

-type writer_config() :: #{
    pool_size := pos_integer(),
    min_flush_timeout := pos_integer(),
    max_flush_timeout := pos_integer(),
    flush_max_messages := pos_integer(),
    flush_max_bytes := pos_integer(),
    call_timeout := pos_integer()
}.
-type read_config() :: #{
    page_max_messages := pos_integer(),
    reorder_max_distance := pos_integer(),
    reorder_max_messages := pos_integer(),
    reorder_timeout := pos_integer(),
    idle_poll_interval := pos_integer()
}.
-type checkpoint_config() :: #{interval := pos_integer(), max_pending := pos_integer()}.
-type retention_config() :: #{
    max_age := pos_integer(), max_messages := pos_integer(), interval := pos_integer()
}.
%% Validated configuration of a backend. `instance` changes on every parse and identifies
%% the running backend.
-type config() :: #{
    enable := boolean(),
    ssl := map(),
    namespace := namespace(),
    topics := [emqx_types:topic()],
    init_default_schema := boolean(),
    async_batched := boolean(),
    max_topic_length := pos_integer(),
    new_subscription_start := start_position(),
    query_timeout := pos_integer(),
    %% How long the client waits for a statement reply.
    request_timeout := pos_integer(),
    message_publish_pool_size := pos_integer(),
    message_read_pool_size := pos_integer(),
    subscription_meta_pool_size := pos_integer(),
    writer := writer_config(),
    read := read_config(),
    checkpoint := checkpoint_config(),
    retention := retention_config(),
    %% Driver connection options.
    connection := term(),
    backend := module(),
    backend_id := postgresql | mysql | redis,
    instance := reference(),
    %% Set for the connection of a pool worker: the pool and the worker index.
    pool_worker => {binary(), pos_integer()},
    %% Fields of the selected backend, such as `host` and `port`.
    _ => _
}.
-type namespace() :: binary().
-type topic_id() :: pos_integer().
%% A topic with the ID of its current stream. SQL backends address the topic by the ID, other
%% backends by the namespace and topic.
-type topic_ref() :: {namespace(), emqx_types:topic(), topic_id()}.
%% Identifies one subscription. Subscribing again after an unsubscribe creates a new ID.
-type subscription_id() :: pos_integer().
-type subscription() :: #{
    subscription_id := subscription_id(), topic_id := topic_id(), cursor := offset()
}.
-type offset() :: non_neg_integer().
-type start_position() :: earliest | latest.
-type encoded_message() :: #{
    message_id := binary(),
    sender := binary(),
    qos := emqx_types:qos(),
    retain := boolean(),
    payload := binary(),
    properties := map(),
    published_at := integer(),
    expires_at := integer() | null
}.
%% An empty page has the current tip and null message fields.
-type page_row() :: {
    _Tip :: offset(),
    _Offset :: offset() | null,
    _MessageId :: binary() | null,
    _Sender :: binary() | null,
    _QoS :: emqx_types:qos() | null,
    _Retain :: boolean() | null,
    _Payload :: binary() | null,
    _Properties :: binary() | null,
    _PublishedAt :: integer() | null,
    _ExpiresAt :: integer() | null
}.
-type subscription_row() :: {emqx_types:topic(), binary()}.
-type connection() :: term().
-type result(T) :: {ok, T} | {error, term()}.

%% Processes the backend needs before the pools connect, such as a shared client.
-callback child_specs(config()) -> [supervisor:child_spec()].
%% Returns a connection process, or a client term with the processes to link to the pool worker.
-callback connect(config()) ->
    result(connection()) | {ok, connection(), #{supervisees := [pid()]}}.
-callback close(connection()) -> term().
-callback install(config()) -> ok.
-callback health(connection()) -> ok.
%% Appends commit atomically and allocate consecutive offsets. Rollbacks do not consume offsets.
-callback append(connection(), namespace(), emqx_types:topic(), [encoded_message(), ...]) ->
    result({topic_id(), offset()}).
%% Subscription creation does not wait for appends. With a `latest` start, consumed cleanup can
%% remove messages appended while the subscription is being created.
-callback subscribe(
    connection(),
    namespace(),
    emqx_types:clientid(),
    emqx_types:topic(),
    emqx_types:subopts(),
    start_position()
) -> result(subscription()).
-callback subscription_cursor(connection(), namespace(), emqx_types:clientid(), emqx_types:topic()) ->
    result(subscription() | not_found).
-callback restore(connection(), namespace(), emqx_types:clientid()) -> result([subscription_row()]).
-callback unsubscribe(connection(), namespace(), emqx_types:clientid(), emqx_types:topic()) ->
    result(non_neg_integer()).
%% Checkpoints never move progress backwards, and change nothing after the subscription is gone.
-callback checkpoint(connection(), topic_ref(), subscription_id(), offset()) ->
    result(non_neg_integer()).
-callback page(connection(), topic_ref(), offset(), pos_integer()) -> result([page_row()]).
%% Returns up to about `Limit` topics from `Cursor` on, with their next offsets and whether they
%% may be dropped, and the cursor of the next call or `done`. The first call passes `undefined`.
-callback topics(connection(), namespace(), Cursor :: term() | undefined, Limit :: pos_integer()) ->
    result({[{topic_ref(), offset(), IsExpired :: boolean()}], Next :: term() | done}).
%% Deletes the topic if it may be dropped and has no messages and no subscriptions.
-callback drop_topic(connection(), topic_ref()) -> result(non_neg_integer()).
-callback age_cutoff(connection(), topic_ref(), offset(), integer()) -> result(offset()).
-callback consumed_cutoff(connection(), topic_ref(), offset()) -> result(offset()).
-callback trim(connection(), topic_ref(), offset(), pos_integer()) -> result(non_neg_integer()).
%% The largest client ID, in bytes, that the backend can store.
-callback max_client_id_length() -> pos_integer() | infinity.
