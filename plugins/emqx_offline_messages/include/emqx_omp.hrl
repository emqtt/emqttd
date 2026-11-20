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

%% `{{BackendId, Namespace}, TopicId, Offset}` of a message returned to ExtSub.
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

%% Committed messages with consecutive offsets, sent with `emqx_broker:dispatch_info/2`.
-record(omp_live, {
    namespace :: {emqx_omp:backend_id(), emqx_omp_backend:namespace()},
    topic_id :: emqx_omp_backend:topic_id(),
    offset :: emqx_omp_backend:offset(),
    messages :: [emqx_types:message()]
}).

-endif.
