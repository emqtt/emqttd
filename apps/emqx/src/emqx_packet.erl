%%--------------------------------------------------------------------
%% Copyright (c) 2017-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_packet).

-elvis([{elvis_style, no_spec_with_records, disable}]).

-include("emqx.hrl").
-include("emqx_mqtt.hrl").
-include("emqx_trace.hrl").

%% Header APIs
-export([
    type/1,
    type_name/1,
    dup/1,
    qos/1,
    retain/1
]).

%% Field APIs
-export([
    proto_name/1,
    proto_ver/1,
    info/2,
    set_props/2
]).

%% Check API
-export([
    check/1,
    check/2,
    check_subscribe/3
]).

-export([
    to_message/2,
    to_message/3,
    will_msg/1
]).

-export([
    format/2
]).

-export([format_payload/2]).

-export([format_input_bytes/1]).

-define(TYPE_NAMES,
    {'CONNECT', 'CONNACK', 'PUBLISH', 'PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP', 'SUBSCRIBE',
        'SUBACK', 'UNSUBSCRIBE', 'UNSUBACK', 'PINGREQ', 'PINGRESP', 'DISCONNECT', 'AUTH'}
).

-type connect() :: #mqtt_packet_connect{}.
-type publish() :: #mqtt_packet_publish{}.
-type subscribe() :: #mqtt_packet_subscribe{}.
-type unsubscribe() :: #mqtt_packet_unsubscribe{}.
-type payload_encode() :: hex | text | hidden.
-type payload_format_opts() :: #{
    %% required option
    payload_encode := payload_encode(),
    %% Truncate if over this limit, default is ?MAX_PAYLOAD_FORMAT_SIZE
    truncate_above => non_neg_integer() | infinity,
    %% Truncate to this number of bytes, default is ?TRUNCATED_PAYLOAD_SIZE
    truncate_to => non_neg_integer()
}.

%%--------------------------------------------------------------------
%% MQTT Packet Type and Flags.
%%--------------------------------------------------------------------

%% @doc MQTT packet type.
-spec type(emqx_types:packet()) -> emqx_types:packet_type().
type(#mqtt_packet{header = #mqtt_packet_header{type = Type}}) ->
    Type.

%% @doc Name of MQTT packet type.
-spec type_name(emqx_types:packet() | non_neg_integer()) -> atom() | string().
type_name(#mqtt_packet{} = Packet) ->
    type_name(type(Packet));
type_name(0) ->
    'FORBIDDEN';
type_name(Type) when Type > 0 andalso Type =< tuple_size(?TYPE_NAMES) ->
    element(Type, ?TYPE_NAMES);
type_name(Type) ->
    "UNKNOWN(" ++ integer_to_list(Type) ++ ")".

%% @doc Dup flag of MQTT packet.
-spec dup(emqx_types:packet()) -> boolean().
dup(#mqtt_packet{header = #mqtt_packet_header{dup = Dup}}) ->
    Dup.

%% @doc QoS of MQTT packet type.
-spec qos(emqx_types:packet()) -> emqx_types:qos().
qos(#mqtt_packet{header = #mqtt_packet_header{qos = QoS}}) ->
    QoS.

%% @doc Retain flag of MQTT packet.
-spec retain(emqx_types:packet()) -> boolean().
retain(#mqtt_packet{header = #mqtt_packet_header{retain = Retain}}) ->
    Retain.

%%--------------------------------------------------------------------
%% Protocol name and version of MQTT CONNECT Packet.
%%--------------------------------------------------------------------

%% @doc Protocol name of the CONNECT Packet.
-spec proto_name(emqx_types:packet() | connect()) -> binary().
proto_name(?CONNECT_PACKET(ConnPkt)) ->
    proto_name(ConnPkt);
proto_name(#mqtt_packet_connect{proto_name = Name}) ->
    Name.

%% @doc Protocol version of the CONNECT Packet.
-spec proto_ver(emqx_types:packet() | connect()) -> emqx_types:proto_ver().
proto_ver(?CONNECT_PACKET(ConnPkt)) ->
    proto_ver(ConnPkt);
proto_ver(#mqtt_packet_connect{proto_ver = Ver}) ->
    Ver.

%%--------------------------------------------------------------------
%% Field Info
%%--------------------------------------------------------------------

info(proto_name, #mqtt_packet_connect{proto_name = Name}) ->
    Name;
info(proto_ver, #mqtt_packet_connect{proto_ver = Ver}) ->
    Ver;
info(is_bridge, #mqtt_packet_connect{is_bridge = IsBridge}) ->
    IsBridge;
info(clean_start, #mqtt_packet_connect{clean_start = CleanStart}) ->
    CleanStart;
info(will_flag, #mqtt_packet_connect{will_flag = WillFlag}) ->
    WillFlag;
info(will_qos, #mqtt_packet_connect{will_qos = WillQoS}) ->
    WillQoS;
info(will_retain, #mqtt_packet_connect{will_retain = WillRetain}) ->
    WillRetain;
info(keepalive, #mqtt_packet_connect{keepalive = KeepAlive}) ->
    KeepAlive;
info(properties, #mqtt_packet_connect{properties = Props}) ->
    Props;
info(clientid, #mqtt_packet_connect{clientid = ClientId}) ->
    ClientId;
info(will_props, #mqtt_packet_connect{will_props = WillProps}) ->
    WillProps;
info(will_topic, #mqtt_packet_connect{will_topic = WillTopic}) ->
    WillTopic;
info(will_payload, #mqtt_packet_connect{will_payload = Payload}) ->
    Payload;
info(username, #mqtt_packet_connect{username = Username}) ->
    Username;
info(password, #mqtt_packet_connect{password = Password}) ->
    Password;
info(ack_flags, #mqtt_packet_connack{ack_flags = Flags}) ->
    Flags;
info(reason_code, #mqtt_packet_connack{reason_code = RC}) ->
    RC;
info(properties, #mqtt_packet_connack{properties = Props}) ->
    Props;
info(topic_name, #mqtt_packet_publish{topic_name = Topic}) ->
    Topic;
info(packet_id, #mqtt_packet_publish{packet_id = PacketId}) ->
    PacketId;
info(properties, #mqtt_packet_publish{properties = Props}) ->
    Props;
info(packet_id, #mqtt_packet_puback{packet_id = PacketId}) ->
    PacketId;
info(reason_code, #mqtt_packet_puback{reason_code = RC}) ->
    RC;
info(properties, #mqtt_packet_puback{properties = Props}) ->
    Props;
info(packet_id, #mqtt_packet_subscribe{packet_id = PacketId}) ->
    PacketId;
info(properties, #mqtt_packet_subscribe{properties = Props}) ->
    Props;
info(topic_filters, #mqtt_packet_subscribe{topic_filters = Topics}) ->
    Topics;
info(packet_id, #mqtt_packet_suback{packet_id = PacketId}) ->
    PacketId;
info(properties, #mqtt_packet_suback{properties = Props}) ->
    Props;
info(reason_codes, #mqtt_packet_suback{reason_codes = RCs}) ->
    RCs;
info(packet_id, #mqtt_packet_unsubscribe{packet_id = PacketId}) ->
    PacketId;
info(properties, #mqtt_packet_unsubscribe{properties = Props}) ->
    Props;
info(topic_filters, #mqtt_packet_unsubscribe{topic_filters = Topics}) ->
    Topics;
info(packet_id, #mqtt_packet_unsuback{packet_id = PacketId}) ->
    PacketId;
info(properties, #mqtt_packet_unsuback{properties = Props}) ->
    Props;
info(reason_codes, #mqtt_packet_unsuback{reason_codes = RCs}) ->
    RCs;
info(reason_code, #mqtt_packet_disconnect{reason_code = RC}) ->
    RC;
info(properties, #mqtt_packet_disconnect{properties = Props}) ->
    Props;
info(reason_code, #mqtt_packet_auth{reason_code = RC}) ->
    RC;
info(properties, #mqtt_packet_auth{properties = Props}) ->
    Props.

set_props(Props, #mqtt_packet_connect{} = Pkt) ->
    Pkt#mqtt_packet_connect{properties = Props};
set_props(Props, #mqtt_packet_connack{} = Pkt) ->
    Pkt#mqtt_packet_connack{properties = Props};
set_props(Props, #mqtt_packet_publish{} = Pkt) ->
    Pkt#mqtt_packet_publish{properties = Props};
set_props(Props, #mqtt_packet_puback{} = Pkt) ->
    Pkt#mqtt_packet_puback{properties = Props};
set_props(Props, #mqtt_packet_subscribe{} = Pkt) ->
    Pkt#mqtt_packet_subscribe{properties = Props};
set_props(Props, #mqtt_packet_suback{} = Pkt) ->
    Pkt#mqtt_packet_suback{properties = Props};
set_props(Props, #mqtt_packet_unsubscribe{} = Pkt) ->
    Pkt#mqtt_packet_unsubscribe{properties = Props};
set_props(Props, #mqtt_packet_unsuback{} = Pkt) ->
    Pkt#mqtt_packet_unsuback{properties = Props};
set_props(Props, #mqtt_packet_disconnect{} = Pkt) ->
    Pkt#mqtt_packet_disconnect{properties = Props};
set_props(Props, #mqtt_packet_auth{} = Pkt) ->
    Pkt#mqtt_packet_auth{properties = Props}.

%%--------------------------------------------------------------------
%% Check MQTT Packet
%%--------------------------------------------------------------------

%% @doc Check PubSub Packet.
-spec check(emqx_types:packet() | publish() | subscribe() | unsubscribe()) ->
    ok | {error, emqx_types:reason_code()}.
check(#mqtt_packet{
    header = #mqtt_packet_header{type = ?PUBLISH},
    variable = PubPkt
}) when not is_tuple(PubPkt) ->
    %% publish without any data
    %% disconnect instead of crash
    {error, ?RC_PROTOCOL_ERROR};
check(#mqtt_packet{variable = #mqtt_packet_publish{} = PubPkt}) ->
    check(PubPkt);
check(#mqtt_packet{variable = #mqtt_packet_subscribe{} = SubPkt}) ->
    check(SubPkt, #{});
check(#mqtt_packet{variable = #mqtt_packet_unsubscribe{} = UnsubPkt}) ->
    check(UnsubPkt, #{});
%% A Topic Alias of 0 is not permitted.
check(#mqtt_packet_publish{topic_name = <<>>, properties = #{'Topic-Alias' := 0}}) ->
    {error, ?RC_PROTOCOL_ERROR};
check(#mqtt_packet_publish{topic_name = <<>>, properties = #{'Topic-Alias' := _Alias} = Props}) ->
    check_pub_props(Props);
check(#mqtt_packet_publish{topic_name = <<>>, properties = #{}}) ->
    {error, ?RC_PROTOCOL_ERROR};
check(#mqtt_packet_publish{topic_name = TopicName, properties = Props}) ->
    try emqx_topic:validate(name, TopicName) of
        true -> check_pub_props(Props)
    catch
        error:_Error ->
            {error, ?RC_TOPIC_NAME_INVALID}
    end;
check(#mqtt_packet_subscribe{} = SubPkt) ->
    check(SubPkt, #{});
check(#mqtt_packet_unsubscribe{} = UnsubPkt) ->
    check(UnsubPkt, #{}).

%% @doc Check Packet with extra options.
-spec check(emqx_types:packet() | connect() | subscribe() | unsubscribe(), map()) ->
    ok | {error, emqx_types:reason_code()}.
check(
    #mqtt_packet{
        header = #mqtt_packet_header{type = ?PUBLISH},
        variable = PubPkt
    },
    _Opts
) when not is_tuple(PubPkt) ->
    {error, ?RC_PROTOCOL_ERROR};
check(#mqtt_packet{variable = #mqtt_packet_publish{} = PubPkt}, _Opts) ->
    check(PubPkt);
check(#mqtt_packet{variable = #mqtt_packet_subscribe{} = SubPkt}, Opts) ->
    check(SubPkt, Opts);
check(#mqtt_packet{variable = #mqtt_packet_unsubscribe{} = UnsubPkt}, Opts) ->
    check(UnsubPkt, Opts);
check(#mqtt_packet_subscribe{properties = Properties, topic_filters = TopicFilters}, Opts) ->
    check_subscribe(Properties, TopicFilters, Opts);
check(#mqtt_packet_unsubscribe{topic_filters = []}, _Opts) ->
    {error, ?RC_TOPIC_FILTER_INVALID};
check(#mqtt_packet_unsubscribe{topic_filters = TopicFilters}, Opts) ->
    try
        validate_unsubscribe_topic_filters(TopicFilters, Opts)
    catch
        error:_Error ->
            {error, ?RC_TOPIC_FILTER_INVALID}
    end;
check(?CONNECT_PACKET(ConnPkt), Opts) ->
    check(ConnPkt, Opts);
check(ConnPkt, Opts) when is_record(ConnPkt, mqtt_packet_connect) ->
    run_checks(
        [
            fun check_proto_ver/2,
            fun check_client_id/2,
            fun check_conn_props/2,
            fun check_will_msg/2
        ],
        ConnPkt,
        Opts
    ).

-spec check_subscribe(
    emqx_types:properties(),
    [{emqx_types:topic() | emqx_types:share(), emqx_types:subopts()}],
    map()
) ->
    ok | {error, emqx_types:reason_code()}.
check_subscribe(#{'Subscription-Identifier' := I}, _TopicFilters, _Opts) when
    I =< 0; I > 16#FFFFFFF
->
    {error, ?RC_SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED};
check_subscribe(_Properties, [], _Opts) ->
    {error, ?RC_TOPIC_FILTER_INVALID};
check_subscribe(_Properties, TopicFilters, Opts) ->
    try
        validate_subscribe_topic_filters(TopicFilters, Opts)
    catch
        error:{error, RC} ->
            {error, RC};
        error:_Error ->
            {error, ?RC_TOPIC_FILTER_INVALID}
    end.

check_pub_props(Props) ->
    check_props(fun check_pub_prop/2, Props).

check_pub_prop('Topic-Alias', 0) ->
    {error, ?RC_TOPIC_ALIAS_INVALID};
check_pub_prop('Subscription-Identifier', _) ->
    {error, ?RC_PROTOCOL_ERROR};
check_pub_prop('Payload-Format-Indicator', _) ->
    %% Any value is allowed on purpose. MQTT 5.0 defines only 0 and 1, but
    %% EMQX has always passed the value to subscribers unchanged, and
    %% publishers and subscribers may depend on other values.
    ok;
check_pub_prop('Response-Topic', ResponseTopic) ->
    check_response_topic(ResponseTopic);
check_pub_prop(_Name, _Val) ->
    ok.

check_response_topic(ResponseTopic) ->
    try emqx_topic:validate(name, ResponseTopic) of
        true -> ok
    catch
        error:_Error ->
            {error, ?RC_PROTOCOL_ERROR}
    end.

%% Run `CheckFun(Name, Value)` on each property in the map.
%% Return the first error, or `ok` when every property passes.
check_props(_CheckFun, undefined) ->
    ok;
check_props(_CheckFun, Props) when map_size(Props) =:= 0 ->
    ok;
check_props(CheckFun, Props) when is_map(Props) ->
    check_props_iter(CheckFun, maps:next(maps:iterator(Props))).

check_props_iter(_CheckFun, none) ->
    ok;
check_props_iter(CheckFun, {Name, Val, Iter}) ->
    case CheckFun(Name, Val) of
        ok -> check_props_iter(CheckFun, maps:next(Iter));
        {error, _} = Error -> Error
    end.

check_proto_ver(
    #mqtt_packet_connect{
        proto_ver = Ver,
        proto_name = Name
    },
    _Opts
) ->
    case proplists:get_value(Ver, ?PROTOCOL_NAMES) of
        Name -> ok;
        _Other -> {error, ?RC_UNSUPPORTED_PROTOCOL_VERSION}
    end.

%% MQTT3.1 does not allow null clientId
check_client_id(
    #mqtt_packet_connect{
        proto_ver = ?MQTT_PROTO_V3,
        clientid = <<>>
    },
    _Opts
) ->
    {error, ?RC_CLIENT_IDENTIFIER_NOT_VALID};
%% Issue#599: Null clientId and clean_start = false
check_client_id(
    #mqtt_packet_connect{
        clientid = <<>>,
        clean_start = false
    },
    _Opts
) ->
    {error, ?RC_CLIENT_IDENTIFIER_NOT_VALID};
check_client_id(
    #mqtt_packet_connect{
        clientid = <<>>,
        clean_start = true
    },
    _Opts
) ->
    ok;
%% Client ID length is checked against `max_clientid_len` for every MQTT version.
%% The MQTT 3.1 rule of 1..23 bytes (MQTT-3.1.3-5) is a "MAY reject", so EMQX does
%% not enforce 23 separately for v3 clients; set `max_clientid_len` to 23 to enforce
%% it. `strict_mode` does not affect this check. See emqx/emqx#17914 and emqx/emqx#18674.
check_client_id(
    #mqtt_packet_connect{clientid = ClientId},
    #{max_clientid_len := MaxLen} = _Opts
) ->
    Len = byte_size(ClientId),
    case (1 =< Len) andalso (Len =< MaxLen) of
        true -> ok;
        false -> {error, ?RC_CLIENT_IDENTIFIER_NOT_VALID}
    end.

check_conn_props(#mqtt_packet_connect{properties = Props}, _Opts) ->
    check_props(fun check_conn_prop/2, Props).

check_conn_prop('Receive-Maximum', 0) ->
    {error, ?RC_PROTOCOL_ERROR};
check_conn_prop('Maximum-Packet-Size', 0) ->
    {error, ?RC_PROTOCOL_ERROR};
check_conn_prop('Request-Response-Information', Val) when Val =/= 0, Val =/= 1 ->
    {error, ?RC_PROTOCOL_ERROR};
check_conn_prop('Request-Problem-Information', Val) when Val =/= 0, Val =/= 1 ->
    {error, ?RC_PROTOCOL_ERROR};
check_conn_prop(_Name, _Val) ->
    ok.

check_will_msg(#mqtt_packet_connect{will_flag = false}, _Caps) ->
    ok;
check_will_msg(
    #mqtt_packet_connect{will_retain = true},
    _Opts = #{retain_available := false}
) ->
    {error, ?RC_RETAIN_NOT_SUPPORTED};
check_will_msg(
    #mqtt_packet_connect{will_qos = WillQoS},
    _Opts = #{max_qos_allowed := MaxQoS}
) when WillQoS > MaxQoS ->
    {error, ?RC_QOS_NOT_SUPPORTED};
check_will_msg(#mqtt_packet_connect{will_topic = WillTopic, will_props = WillProps}, _Opts) ->
    try emqx_topic:validate(name, WillTopic) of
        true -> check_props(fun check_will_prop/2, WillProps)
    catch
        error:_Error ->
            {error, ?RC_TOPIC_NAME_INVALID}
    end.

check_will_prop('Payload-Format-Indicator', _) ->
    %% Any value is allowed on purpose, as in check_pub_prop/2.
    ok;
check_will_prop('Response-Topic', ResponseTopic) ->
    check_response_topic(ResponseTopic);
check_will_prop(_Name, _Val) ->
    ok.

run_checks([], _Packet, _Options) ->
    ok;
run_checks([Check | More], Packet, Options) ->
    case Check(Packet, Options) of
        ok -> run_checks(More, Packet, Options);
        Error = {error, _Reason} -> Error
    end.

%% @doc Validate MQTT Packet
%% @private
validate_subscribe_topic_filters(TopicFilters, Opts) ->
    lists:foreach(
        fun
            ({#share{}, #{nl := 1}}) ->
                error({error, ?RC_PROTOCOL_ERROR});
            %% Protocol Error and Should Disconnect
            %% MQTT-5.0 [MQTT-3.8.3-4] and [MQTT-4.13.1-1]
            ({TopicFilter, #{nl := 1}}) ->
                BaseTopic = normalize_topic_filter(
                    TopicFilter, is_subscription_message_filter_enabled(Opts)
                ),
                case BaseTopic of
                    <<?SHARE, "/", _/binary>> ->
                        error({error, ?RC_PROTOCOL_ERROR});
                    _ ->
                        validate_subscribe_topic_filter(TopicFilter, Opts)
                end;
            ({TopicFilter, _SubOpts}) ->
                validate_subscribe_topic_filter(TopicFilter, Opts);
            (TopicFilter) ->
                validate_subscribe_topic_filter(TopicFilter, Opts)
        end,
        TopicFilters
    ).

validate_unsubscribe_topic_filters(TopicFilters, Opts) ->
    lists:foreach(
        fun
            ({TopicFilter, _SubOpts}) ->
                validate_unsubscribe_topic_filter(TopicFilter, Opts);
            (TopicFilter) ->
                validate_unsubscribe_topic_filter(TopicFilter, Opts)
        end,
        TopicFilters
    ).

validate_subscribe_topic_filter(TopicFilter, Opts) ->
    case is_subscription_message_filter_enabled(Opts) of
        false ->
            emqx_topic:validate(TopicFilter);
        true ->
            case emqx_subscription_filter:validate_subscription(TopicFilter) of
                {ok, no_filter} ->
                    emqx_topic:validate(TopicFilter);
                {ok, #{base_topic := BaseTopic}} ->
                    ensure_filtered_topic_supported(BaseTopic);
                {error, malformed_filter} ->
                    error({error, ?RC_TOPIC_FILTER_INVALID})
            end
    end.

ensure_filtered_topic_supported(BaseTopic) ->
    case is_restricted_filtered_topic(BaseTopic) of
        true ->
            error({error, ?RC_TOPIC_FILTER_INVALID});
        false ->
            emqx_topic:validate(BaseTopic)
    end.

validate_unsubscribe_topic_filter(TopicFilter, Opts) ->
    emqx_topic:validate(
        normalize_topic_filter(TopicFilter, is_subscription_message_filter_enabled(Opts))
    ).

normalize_topic_filter(TopicFilter, false) ->
    TopicFilter;
normalize_topic_filter(TopicFilter, true) ->
    emqx_subscription_filter:normalize_topic_filter(TopicFilter).

is_subscription_message_filter_enabled(Opts) ->
    maps:get(subscription_message_filter, Opts, disable) =:= enable.

%% Do not allow filter of $queue and $stream topic because otherwise
%% the dispatcher will not be able to make progress without puback.
%% NOTE: making queue and stream prefix aware here is ugly but most straightforward.
is_restricted_filtered_topic(<<"$q/", _/binary>>) ->
    true;
is_restricted_filtered_topic(<<"$queue/", _/binary>>) ->
    true;
is_restricted_filtered_topic(<<"$s/", _/binary>>) ->
    true;
is_restricted_filtered_topic(<<"$stream/", _/binary>>) ->
    true;
is_restricted_filtered_topic(_) ->
    false.

-spec to_message(emqx_types:packet(), emqx_types:clientid()) -> emqx_types:message().
to_message(Packet, ClientId) ->
    to_message(Packet, ClientId, #{}).

%% @doc Transform Publish Packet to Message.
-spec to_message(emqx_types:packet(), emqx_types:clientid(), map()) -> emqx_types:message().
to_message(
    #mqtt_packet{
        header = #mqtt_packet_header{
            type = ?PUBLISH,
            retain = Retain,
            qos = QoS,
            dup = Dup
        },
        variable = #mqtt_packet_publish{
            topic_name = Topic,
            properties = Props
        },
        payload = Payload
    },
    ClientId,
    Headers
) ->
    Msg = emqx_message:make(ClientId, QoS, Topic, Payload),
    {Extra, Props1} =
        case maps:take(?MQTT_INTERNAL_EXTRA, Props) of
            error -> {#{}, Props};
            ExtraProps -> ExtraProps
        end,
    Msg#message{
        flags = #{dup => Dup, retain => Retain},
        headers = Headers#{properties => Props1},
        extra = Extra
    }.

-spec will_msg(#mqtt_packet_connect{}) -> emqx_types:message().
will_msg(#mqtt_packet_connect{will_flag = false}) ->
    undefined;
will_msg(#mqtt_packet_connect{
    clientid = ClientId,
    username = Username,
    will_retain = Retain,
    will_qos = QoS,
    will_topic = Topic,
    will_props = Props,
    will_payload = Payload
}) ->
    Msg = emqx_message:make(ClientId, QoS, Topic, Payload),
    Msg#message{
        flags = #{dup => false, retain => Retain},
        headers = #{username => Username, properties => Props}
    }.

%% @doc Format packet
-spec format(emqx_types:packet(), payload_encode() | payload_format_opts()) -> iolist().
format(Packet, PayloadEncode) when is_atom(PayloadEncode) ->
    format(Packet, #{payload_encode => PayloadEncode});
format(#mqtt_packet{header = Header, variable = Variable, payload = Payload}, PayloadFormatOpts) ->
    HeaderIO = format_header(Header),
    case format_variable(Variable, Payload, PayloadFormatOpts) of
        "" -> [HeaderIO, ")"];
        VarIO -> [HeaderIO, ", ", VarIO, ")"]
    end;
%% receive a frame error packet, such as {frame_error,#{cause := frame_too_large}} or
%% {frame_error,#{expected => <<"'MQTT' or 'MQIsdp'">>,cause => invalid_proto_name,received => <<"bad_name">>}}
format(FrameError, _PayloadFormatOpts) ->
    lists:flatten(io_lib:format("~tp", [FrameError])).

format_header(#mqtt_packet_header{
    type = Type,
    dup = Dup,
    qos = QoS,
    retain = Retain
}) ->
    io_lib:format("~ts(Q~p, R~p, D~p", [type_name(Type), QoS, i(Retain), i(Dup)]).

format_variable(undefined, _, _) ->
    "";
format_variable(Variable, undefined, PayloadFormatOpts) ->
    format_variable(Variable, PayloadFormatOpts);
format_variable(Variable, Payload, PayloadFormatOpts) ->
    [
        format_variable(Variable, PayloadFormatOpts),
        ", ",
        format_payload_label(Payload, PayloadFormatOpts)
    ].

format_variable(
    #mqtt_packet_connect{
        proto_ver = ProtoVer,
        proto_name = ProtoName,
        will_retain = WillRetain,
        will_qos = WillQoS,
        will_flag = WillFlag,
        clean_start = CleanStart,
        keepalive = KeepAlive,
        clientid = ClientId,
        will_topic = WillTopic,
        will_payload = WillPayload,
        username = Username,
        password = Password
    },
    PayloadFormatOpts
) ->
    Base = io_lib:format(
        "ClientId=~ts, ProtoName=~ts, ProtoVsn=~p, CleanStart=~ts, KeepAlive=~p, Username=~ts, Password=~ts",
        [ClientId, ProtoName, ProtoVer, CleanStart, KeepAlive, Username, format_password(Password)]
    ),
    case WillFlag of
        true ->
            [
                Base,
                io_lib:format(
                    ", Will(Q~p, R~p, Topic=~ts ",
                    [WillQoS, i(WillRetain), WillTopic]
                ),
                format_payload_label(WillPayload, PayloadFormatOpts),
                ")"
            ];
        false ->
            Base
    end;
format_variable(
    #mqtt_packet_disconnect{
        reason_code = ReasonCode
    },
    _
) ->
    io_lib:format("ReasonCode=~p", [ReasonCode]);
format_variable(
    #mqtt_packet_connack{
        ack_flags = AckFlags,
        reason_code = ReasonCode
    },
    _
) ->
    io_lib:format("AckFlags=~p, ReasonCode=~p", [AckFlags, ReasonCode]);
format_variable(
    #mqtt_packet_publish{
        topic_name = TopicName,
        packet_id = PacketId
    },
    _
) ->
    io_lib:format("Topic=~ts, PacketId=~p", [TopicName, PacketId]);
format_variable(
    #mqtt_packet_puback{
        packet_id = PacketId,
        reason_code = ReasonCode
    },
    _
) ->
    io_lib:format("PacketId=~p, ReasonCode=~p", [PacketId, ReasonCode]);
format_variable(
    #mqtt_packet_subscribe{
        packet_id = PacketId,
        topic_filters = TopicFilters
    },
    _
) ->
    [
        io_lib:format("PacketId=~p ", [PacketId]),
        "TopicFilters=",
        format_topic_filters(TopicFilters)
    ];
format_variable(
    #mqtt_packet_unsubscribe{
        packet_id = PacketId,
        topic_filters = Topics
    },
    _
) ->
    [
        io_lib:format("PacketId=~p ", [PacketId]),
        "TopicFilters=",
        format_topic_filters(Topics)
    ];
format_variable(
    #mqtt_packet_suback{
        packet_id = PacketId,
        reason_codes = ReasonCodes
    },
    _
) ->
    io_lib:format("PacketId=~p, ReasonCodes=~p", [PacketId, ReasonCodes]);
format_variable(#mqtt_packet_unsuback{packet_id = PacketId}, _) ->
    io_lib:format("PacketId=~p", [PacketId]);
format_variable(#mqtt_packet_auth{reason_code = ReasonCode}, _) ->
    io_lib:format("ReasonCode=~p", [ReasonCode]);
format_variable(PacketId, _) when is_integer(PacketId) ->
    io_lib:format("PacketId=~p", [PacketId]).

format_password(undefined) -> "undefined";
format_password(<<>>) -> "";
format_password(_Password) -> "******".

format_payload_label(Payload, PayloadFormatOpts) ->
    {FPayload, Type1} = format_payload(Payload, PayloadFormatOpts),
    [io_lib:format("Payload(~s)=", [Type1]), FPayload].

-spec format_payload(binary(), payload_encode() | payload_format_opts()) ->
    {iolist(), payload_encode()}.
format_payload(Payload, Type) when is_atom(Type) ->
    format_payload(Payload, #{payload_encode => Type});
format_payload(_, #{payload_encode := hidden}) ->
    {"******", hidden};
format_payload(<<>>, #{payload_encode := Type}) ->
    {"", Type};
format_payload(Payload, PayloadFormatOpts) when is_map(PayloadFormatOpts) ->
    Type = maps:get(payload_encode, PayloadFormatOpts),
    Limit = maps:get(truncate_above, PayloadFormatOpts, ?MAX_PAYLOAD_FORMAT_SIZE),
    TruncateTo = maps:get(truncate_to, PayloadFormatOpts, ?TRUNCATED_PAYLOAD_SIZE),
    PayloadSize = byte_size(Payload),
    case PayloadSize =< Limit of
        true ->
            format_truncated_payload(Type, Payload, PayloadSize);
        false ->
            format_truncated_payload(Type, Payload, TruncateTo)
    end.

format_truncated_payload(Type0, Payload, TruncateTo) when byte_size(Payload) > TruncateTo ->
    {Type, Part, TruncatedBytes} = truncate_payload(Type0, TruncateTo, Payload),
    case TruncatedBytes > 0 of
        true ->
            {
                ?TRUNCATED_IOLIST(do_format_payload(Type, Part), TruncatedBytes),
                Type
            };
        false ->
            {do_format_payload(Type, Payload), Type}
    end;
format_truncated_payload(text, Payload, _TruncateTo) ->
    case is_utf8(Payload) of
        true ->
            {do_format_payload(text, Payload), text};
        false ->
            {do_format_payload(hex, Payload), hex}
    end;
format_truncated_payload(hex, Payload, _TruncateTo) ->
    {do_format_payload(hex, Payload), hex}.

do_format_payload(text, Bytes) ->
    %% utf8 ensured
    Bytes;
do_format_payload(hex, Bytes) ->
    binary:encode_hex(Bytes).

is_utf8(Bytes) ->
    case emqx_utils_fmt:trim_utf8(byte_size(Bytes), Bytes) of
        {ok, 0} ->
            true;
        _ ->
            false
    end.

truncate_payload(hex, Limit, Payload) ->
    <<Part:Limit/binary, Rest/binary>> = Payload,
    {hex, Part, byte_size(Rest)};
truncate_payload(text, Limit, Payload) ->
    case emqx_utils_fmt:find_complete_utf8_len(Limit, Payload) of
        {ok, Len} ->
            <<Part:Len/binary, Rest/binary>> = Payload,
            {text, Part, byte_size(Rest)};
        error ->
            %% not a valid utf8 string, force hex
            <<Part:Limit/binary, Rest/binary>> = Payload,
            {hex, Part, byte_size(Rest)}
    end.

-doc """
Format raw bytes received from a client for a log or trace report.

Bytes that fail to parse can be as large as the configured maximum packet size,
so only a leading window is kept; when bytes are dropped the result also carries
the original size.
""".
-spec format_input_bytes(binary()) -> binary() | #{bytes := binary(), total_size := pos_integer()}.
format_input_bytes(Bytes) when byte_size(Bytes) =< ?TRUNCATED_PAYLOAD_SIZE ->
    Bytes;
format_input_bytes(Bytes) ->
    <<Part:?TRUNCATED_PAYLOAD_SIZE/binary, _/binary>> = Bytes,
    #{bytes => Part, total_size => byte_size(Bytes)}.

i(true) -> 1;
i(false) -> 0;
i(I) when is_integer(I) -> I.

format_topic_filters(Filters) ->
    [
        "[",
        lists:join(
            ",",
            lists:map(
                fun
                    ({TopicFilter, SubOpts}) ->
                        io_lib:format("~ts(~p)", [TopicFilter, SubOpts]);
                    (TopicFilter) ->
                        io_lib:format("~ts", [TopicFilter])
                end,
                Filters
            )
        ),
        "]"
    ].
