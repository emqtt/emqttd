%%--------------------------------------------------------------------
%% Copyright (c) 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------
-ifndef(EMQX_OMP_HRL).
-define(EMQX_OMP_HRL, true).

-record(config_change, {
    id :: emqx_omp:backend_id(),
    module :: module(),
    old :: map(),
    new :: map()
}).

%% Message header with the position of a message that a reader passes to ExtSub, as
%% `{{BackendId, Namespace}, TopicId, Offset}`. The reader reads it back when the client
%% acknowledges the message, to find the acknowledged offset.
-define(OMP_POSITION, omp_position).

%% Fields of `emqx_omp_backend:page_row()`.
-define(PAGE_ROW_TIP(Row), element(1, Row)).
-define(PAGE_ROW_OFFSET(Row), element(2, Row)).
-define(PAGE_ROW_MESSAGE_ID(Row), element(3, Row)).
-define(PAGE_ROW_SENDER(Row), element(4, Row)).
-define(PAGE_ROW_QOS(Row), element(5, Row)).
-define(PAGE_ROW_RETAIN(Row), element(6, Row)).
-define(PAGE_ROW_PAYLOAD(Row), element(7, Row)).
-define(PAGE_ROW_PROPERTIES(Row), element(8, Row)).
-define(PAGE_ROW_PUBLISHED_AT(Row), element(9, Row)).
-define(PAGE_ROW_EXPIRES_AT(Row), element(10, Row)).
%% The row of an empty page carries only the tip.
-define(IS_EMPTY_PAGE_ROW(Row), (?PAGE_ROW_OFFSET(Row) =:= null)).

%% A topic row lives at least this many seconds after the plugin last renewed it.
-define(TOPIC_LEASE, 86400).
%% A topic lookup renews a lease that ends within this many seconds, so a topic ID stays valid
%% for at least this long after the lookup. Cleanup deletes only rows whose lease has ended.
-define(TOPIC_LEASE_MARGIN, 3600).

%% Committed messages with consecutive offsets, sent with `emqx_broker:dispatch_info/2`.
-record(omp_live, {
    namespace :: {emqx_omp:backend_id(), emqx_omp_backend:namespace()},
    topic_id :: emqx_omp_backend:topic_id(),
    %% Offset of the first message.
    offset :: emqx_omp_backend:offset(),
    count :: pos_integer(),
    messages :: [emqx_types:message(), ...]
}).

-endif.
