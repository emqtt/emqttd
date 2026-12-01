%%--------------------------------------------------------------------
%% Copyright (c) 2018-2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%--------------------------------------------------------------------

-module(emqx_frame).

-compile({inline, [validate_connect_first/2, validate_packet_size/3, parse_properties/3]}).

-include("emqx_mqtt.hrl").
-include("emqx_instr.hrl").

%% Parse state builders. Each one derives a state from options and a
%% protocol version alone, never from a live connection, so
%% `emqx_connection_conf' caches their results per zone.
-export([
    initial_parse_state/0,
    initial_parse_state/1,
    post_connect_parse_state/2
]).

-export([
    parse/1,
    parse/2,
    parse_complete/2,
    guess_first_packet_protocol/1,
    transport_packet_size/1,
    serialize_fun/0,
    serialize_fun/1,
    initial_serialize_opts/1,
    serialize_opts/1,
    serialize_opts/2,
    serialize_pkt/2,
    serialize_iovec/2,
    serialize/1,
    serialize/2,
    serialize/3
]).

-export([describe_state/1, update_opts/2]).

-export_type([
    options/0,
    parse_state/0,
    parse_state_initial/0,
    parse_result/0,
    serialize_opts/0
]).

%% The size of the largest packet MQTT can encode: a 5-byte fixed header and the
%% largest Remaining Length. The default limit, so that no packet is refused for
%% its size when no limit is given.
-define(MAX_WHOLE_PACKET_SIZE, (?MAX_PACKET_SIZE + 5)).

-type options() :: #{
    strict_mode => boolean(),
    max_size => 1..?MAX_WHOLE_PACKET_SIZE,
    max_connect_size => 1..?MAX_WHOLE_PACKET_SIZE,
    max_connect_user_properties => non_neg_integer() | infinity,
    version => emqx_types:proto_ver(),
    expect_connect => boolean()
}.

-record(options, {
    strict_mode :: boolean(),
    max_size :: 1..?MAX_WHOLE_PACKET_SIZE,
    %% Size limit for a CONNECT packet, on top of `max_size'.
    max_connect_size :: 1..?MAX_WHOLE_PACKET_SIZE,
    %% Limit on the number of 'User-Property' pairs in a CONNECT packet.
    %% Applies to the CONNECT properties and the will properties separately.
    max_connect_user_properties :: non_neg_integer() | infinity,
    version :: emqx_types:proto_ver(),
    %% When true, the next packet must be a CONNECT.
    expect_connect :: boolean()
}).

-record(remlen, {hdr, len, mult, opts :: #options{}}).
-record(body, {hdr, need, acc :: iodata(), opts :: #options{}}).
%% Options to apply once the frame being parsed is complete.
-record(update, {inner :: #remlen{} | #body{}, opts :: options()}).

-type parse_state() :: #remlen{} | #body{} | #update{} | parse_state_initial().
-type parse_state_initial() :: #options{}.

-type parse_result() ::
    %% Need more bytes out of stream.
    {some_more | _NBytesMore :: pos_integer(), parse_state()}
    %% There's a full packet.
    | {emqx_types:packet(), binary(), parse_state_initial()}.

%% The serializer reads only these options.
-type serialize_opts() :: #{
    version := emqx_types:proto_ver(),
    max_size := 1..?MAX_PACKET_SIZE
}.

-define(DEFAULT_OPTIONS, #{
    strict_mode => true,
    max_size => ?MAX_WHOLE_PACKET_SIZE,
    max_connect_size => ?MAX_WHOLE_PACKET_SIZE,
    max_connect_user_properties => infinity,
    version => ?MQTT_PROTO_V4,
    expect_connect => false
}).

%% Never strict mode for serializer.
-define(NON_STRICT, false).

-define(PARSE_ERR(Reason), ?THROW_FRAME_ERROR(Reason)).
-define(SERIALIZE_ERR(Reason), ?THROW_SERIALIZE_ERROR(Reason)).

-define(MULTIPLIER_MAX, 16#200000).
-define(SMALL_BINARY, 64).

%% @doc Describe state for logging.
describe_state({frame, Options = #options{}}) ->
    #{
        state => frame,
        proto_ver => Options#options.version,
        expect_connect => Options#options.expect_connect
    };
describe_state(Options = #options{}) ->
    #{
        state => clean,
        proto_ver => Options#options.version,
        expect_connect => Options#options.expect_connect
    };
describe_state(#remlen{opts = Options}) ->
    #{
        state => parsing_varint_length,
        proto_ver => Options#options.version,
        expect_connect => Options#options.expect_connect
    };
describe_state(#body{hdr = Hdr, need = Need, acc = Acc, opts = Options}) ->
    #{
        state => parsing_body,
        proto_ver => Options#options.version,
        expect_connect => Options#options.expect_connect,
        parsed_header => Hdr,
        expected_bytes_remain => Need,
        received_bytes => iolist_size(Acc)
    };
describe_state(#update{inner = Inner}) ->
    (describe_state(Inner))#{pending_opts_update => true}.

-doc """
Apply new configuration options to a parse state and its serializer.

Only the options an operator can change at runtime are taken from `NewOpts';
everything the parser owns is kept, in particular the negotiated protocol
version and whether a CONNECT is still expected. Callers holding a parse state
across a config change use this instead of building a fresh state, which would
drop that.

A frame being parsed keeps the options it started under. If one is in flight,
the new options are held and applied as soon as it completes, so they take
effect from the next frame rather than being dropped.
""".
-spec update_opts(parse_state(), options()) -> {ok, parse_state(), serialize_opts()}.
update_opts(ParseState, NewOpts) ->
    %% The serializer has no frame in flight, so it always takes them now.
    SerializeOpts = initial_serialize_opts(NewOpts#{version => version(ParseState)}),
    {ok, do_update_opts(ParseState, NewOpts), SerializeOpts}.

%% `{frame, _}' is the whole-frame parser, which only ever sees complete frames.
do_update_opts({frame, Options}, NewOpts) ->
    {frame, merge_opts(Options, NewOpts)};
do_update_opts(Options = #options{}, NewOpts) ->
    merge_opts(Options, NewOpts);
do_update_opts(#update{inner = Inner}, NewOpts) ->
    %% A second change before the frame completes: the last one wins.
    #update{inner = Inner, opts = NewOpts};
do_update_opts(Inner, NewOpts) ->
    #update{inner = Inner, opts = NewOpts}.

version({frame, #options{version = Version}}) -> Version;
version(#options{version = Version}) -> Version;
version(#remlen{opts = #options{version = Version}}) -> Version;
version(#body{opts = #options{version = Version}}) -> Version;
version(#update{inner = Inner}) -> version(Inner).

merge_opts(Options, NewOpts) ->
    Options#options{
        strict_mode = maps:get(strict_mode, NewOpts, Options#options.strict_mode),
        max_size = maps:get(max_size, NewOpts, Options#options.max_size),
        max_connect_size = maps:get(
            max_connect_size, NewOpts, Options#options.max_connect_size
        ),
        max_connect_user_properties = maps:get(
            max_connect_user_properties, NewOpts, Options#options.max_connect_user_properties
        )
    }.

%%--------------------------------------------------------------------
%% Init Parse State
%%--------------------------------------------------------------------

-spec initial_parse_state() -> parse_state_initial().
initial_parse_state() ->
    initial_parse_state(#{}).

-spec initial_parse_state(options()) -> parse_state_initial().
initial_parse_state(Options) when is_map(Options) ->
    Effective = maps:merge(?DEFAULT_OPTIONS, Options),
    #options{
        strict_mode = maps:get(strict_mode, Effective),
        max_size = maps:get(max_size, Effective),
        max_connect_size = maps:get(max_connect_size, Effective),
        max_connect_user_properties = maps:get(max_connect_user_properties, Effective),
        version = maps:get(version, Effective),
        expect_connect = maps:get(expect_connect, Effective)
    }.

%%--------------------------------------------------------------------
%% Parse MQTT Frame
%%--------------------------------------------------------------------

-spec parse(iodata()) -> parse_result().
parse(Bin) ->
    parse(Bin, initial_parse_state()).

-spec parse(iodata(), parse_state()) -> parse_result().
parse(
    <<Type:4, Dup:1, QoS:2, Retain:1, Rest/binary>>,
    Options = #options{strict_mode = StrictMode}
) ->
    ok = validate_connect_first(Type, Options),
    %% Validate header if strict mode.
    StrictMode andalso validate_header(Type, Dup, QoS, Retain),
    Header = #mqtt_packet_header{
        type = Type,
        dup = bool(Dup),
        qos = fixqos(Type, QoS),
        retain = bool(Retain)
    },
    parse_remaining_len(Rest, Header, 1, 0, Options);
parse(
    Bin,
    #remlen{hdr = Header, len = Length, mult = Mult, opts = Options}
) ->
    parse_remaining_len(Bin, Header, Mult, Length, Options);
parse(
    Bin,
    #body{hdr = Header, need = Need, acc = Body, opts = Options}
) ->
    parse_body_frame(Bin, Header, Need, Body, Options);
parse(Bin, #update{inner = Inner, opts = NewOpts}) ->
    case parse(Bin, Inner) of
        {Packet, Rest, Options} ->
            %% The frame is complete, so the held options take effect now.
            {Packet, Rest, merge_opts(Options, NewOpts)};
        {More, NInner} ->
            {More, #update{inner = NInner, opts = NewOpts}}
    end;
parse(<<>>, State) ->
    {some_more, State}.

%% @doc Parses _complete_ binary frame into a single `#mqtt_packet{}`.
-spec parse_complete(iodata(), parse_state_initial()) ->
    emqx_types:packet() | [emqx_types:packet() | parse_state_initial()].
parse_complete(
    <<Type:4, Dup:1, QoS:2, Retain:1, Rest1/binary>>,
    Options = #options{strict_mode = StrictMode}
) ->
    ok = validate_connect_first(Type, Options),
    %% Validate header if strict mode.
    StrictMode andalso validate_header(Type, Dup, QoS, Retain),
    Header = #mqtt_packet_header{
        type = Type,
        dup = bool(Dup),
        qos = fixqos(Type, QoS),
        retain = bool(Retain)
    },
    case Rest1 of
        <<0:8>> ->
            parse_bodyless_packet(Header);
        _ ->
            {RemLen, Rest2} = parse_variable_byte_integer(Rest1),
            HeaderSize = 1 + byte_size(Rest1) - byte_size(Rest2),
            ok = validate_packet_size(HeaderSize + RemLen, Header, Options),
            parse_packet_complete(Rest2, Header, Options)
    end.

%% Reject any packet received before CONNECT, while only the fixed header is
%% read, so that no body byte is buffered for an unauthenticated connection.
validate_connect_first(?CONNECT, _Options) ->
    ok;
validate_connect_first(_Type, #options{expect_connect = false}) ->
    ok;
validate_connect_first(Type, _Options) ->
    ?PARSE_ERR(#{
        cause => unexpected_packet_before_connect,
        header_type => emqx_packet:type_name(Type)
    }).

-doc """
The `packet_size' socket option for a `{packet, mqtt}' socket, for a limit on
the whole packet size.

The transport compares `packet_size' with the Remaining Length, not with the
whole packet. The fixed header is at least 2 bytes, so `Limit - 2' refuses
only packets that are surely over `Limit'. The parser then checks the exact
size of the packets that pass. The result is never 0, because `packet_size'
0 means no limit.
""".
-spec transport_packet_size(pos_integer()) -> pos_integer().
transport_packet_size(Limit) ->
    max(1, Limit - 2).

-spec guess_first_packet_protocol(binary()) -> map().
guess_first_packet_protocol(<<Type:4, _Flags:4, _/binary>> = Data) ->
    {Preview, PreviewEncoding} = format_data_prefix(Data, 32),
    #{
        packet_type => emqx_packet:type_name(Type),
        resemble_protocol => guess_plaintext_protocol(Data),
        received_prefix => Preview,
        received_prefix_encoding => PreviewEncoding
    };
guess_first_packet_protocol(_Data) ->
    #{}.

guess_plaintext_protocol(Data) ->
    Prefix = binary:part(Data, 0, min(byte_size(Data), 16)),
    case Prefix of
        <<"GET ", _/binary>> ->
            http;
        <<"POST ", _/binary>> ->
            http;
        <<"PUT ", _/binary>> ->
            http;
        <<"HEAD ", _/binary>> ->
            http;
        <<"DELETE ", _/binary>> ->
            http;
        <<"OPTIONS ", _/binary>> ->
            http;
        <<"CONNECT ", _/binary>> ->
            http;
        <<"TRACE ", _/binary>> ->
            http;
        <<"PATCH ", _/binary>> ->
            http;
        <<"PRI * HTTP/2.0", _/binary>> ->
            http2_preface;
        <<"PROXY ", _/binary>> ->
            proxy_protocol_v1;
        <<16#0D, 16#0A, 16#0D, 16#0A, 16#00, 16#0D, 16#0A, 16#51, 16#55, 16#49, 16#54, 16#0A,
            _/binary>> ->
            proxy_protocol_v2;
        <<"SSH-", _/binary>> ->
            ssh;
        <<"EHLO ", _/binary>> ->
            smtp;
        <<"HELO ", _/binary>> ->
            smtp;
        <<"*1\r\n", _/binary>> ->
            redis_resp;
        <<"*2\r\n", _/binary>> ->
            redis_resp;
        <<"*3\r\n", _/binary>> ->
            redis_resp;
        <<C, _/binary>> when C >= 32 andalso C =< 126 -> plain_text;
        _ ->
            unknown
    end.

format_data_prefix(Data, Limit) ->
    Prefix = binary:part(Data, 0, min(byte_size(Data), Limit)),
    case is_printable_ascii(Prefix) of
        true -> {Prefix, printable};
        false -> {binary:encode_hex(Prefix), hex}
    end.

is_printable_ascii(Bin) ->
    lists:all(
        fun(C) ->
            C =:= $\r orelse
                C =:= $\n orelse
                C =:= $\t orelse
                (C >= 32 andalso C =< 126)
        end,
        binary:bin_to_list(Bin)
    ).

parse_remaining_len(<<>>, Header, Mult, Length, Options) ->
    {some_more, #remlen{hdr = Header, len = Length, mult = Mult, opts = Options}};
parse_remaining_len(<<0:8, Rest/binary>>, Header, 1, 0, Options) ->
    Packet = parse_bodyless_packet(Header),
    {Packet, Rest, Options};
%% Match PUBACK, PUBREC, PUBREL, PUBCOMP, UNSUBACK...
parse_remaining_len(<<0:1, 2:7, Rest/binary>>, Header, 1, 0, Options) ->
    parse_body_frame(Rest, Header, 2, <<>>, Options);
parse_remaining_len(<<1:1, _Len:7, _Rest/binary>>, _Header, Multiplier, _Value, _Options) when
    Multiplier >= ?MULTIPLIER_MAX
->
    ?PARSE_ERR(malformed_variable_byte_integer);
parse_remaining_len(<<1:1, Len:7, Rest/binary>>, Header, Multiplier, Value, Options) ->
    parse_remaining_len(Rest, Header, Multiplier * ?HIGHBIT, Value + Len * Multiplier, Options);
parse_remaining_len(
    <<0:1, Len:7, Rest/binary>>,
    Header,
    Multiplier,
    Value,
    Options
) ->
    FrameLen = Value + Len * Multiplier,
    ok = validate_packet_size(fixed_header_size(Multiplier) + FrameLen, Header, Options),
    parse_body_frame(Rest, Header, FrameLen, <<>>, Options).

%% The size of the fixed header: one byte for the packet type and flags, and
%% one to four bytes for the Remaining Length. `Multiplier' is the multiplier
%% of the last Remaining Length byte.
fixed_header_size(1) -> 2;
fixed_header_size(16#80) -> 3;
fixed_header_size(16#4000) -> 4;
fixed_header_size(16#200000) -> 5.

%% `PacketSize' is the size of the whole packet, fixed header included, as
%% MQTT 5.0 defines it for Maximum Packet Size. A packet of exactly the limit
%% is allowed. A CONNECT packet is held to `max_connect_size' as well as
%% `max_size'.
%% A packet with a Remaining Length of 0 (2 bytes), and a 4-byte packet on the
%% stream fast path in `parse_remaining_len/5', skip this check.
validate_packet_size(
    PacketSize,
    #mqtt_packet_header{type = ?CONNECT},
    #options{max_connect_size = MaxConnectSize}
) when PacketSize > MaxConnectSize ->
    ?PARSE_ERR(#{
        cause => connect_packet_too_large, limit => MaxConnectSize, received => PacketSize
    });
validate_packet_size(PacketSize, _Header, #options{max_size = MaxSize}) when
    PacketSize > MaxSize
->
    ?PARSE_ERR(#{cause => frame_too_large, limit => MaxSize, received => PacketSize});
validate_packet_size(_PacketSize, _Header, _Options) ->
    ok.

-compile({inline, [parse_bodyless_packet/1]}).

%% Match DISCONNECT without payload
parse_bodyless_packet(Header = #mqtt_packet_header{type = ?DISCONNECT}) ->
    packet(Header, #mqtt_packet_disconnect{reason_code = ?RC_SUCCESS});
%% Match PINGREQ.
parse_bodyless_packet(Header = #mqtt_packet_header{type = ?PINGREQ}) ->
    packet(Header);
parse_bodyless_packet(#mqtt_packet_header{type = ?PINGRESP}) ->
    ?PARSE_ERR(#{cause => unexpected_packet, header_type => 'PINGRESP'});
%% All other types of messages should not have a zero remaining length.
parse_bodyless_packet(#mqtt_packet_header{type = Type}) ->
    ?PARSE_ERR(#{cause => zero_remaining_len, header_type => Type}).

-compile({inline, [append_body/2]}).
-dialyzer({no_improper_lists, [append_body/2]}).
-spec append_body(iodata(), binary()) -> iodata().
append_body(Acc, <<>>) ->
    Acc;
append_body(<<>>, Bytes) ->
    Bytes;
append_body(Acc, Bytes) when is_binary(Acc) andalso byte_size(Acc) < 1024 ->
    ?BROKER_INSTR_SOCKPACKET(?BROKER_INSTR_INC(socket_packets, body_binary_append_total)),
    <<Acc/binary, Bytes/binary>>;
append_body(Acc, Bytes) ->
    ?BROKER_INSTR_SOCKPACKET(?BROKER_INSTR_INC(socket_packets, body_list_append_total)),
    [Acc | Bytes].

parse_body_frame(Bin, Header, Need, Body, Options) ->
    case Need - byte_size(Bin) of
        More when More > 0 ->
            NewBody = append_body(Body, Bin),
            {More, #body{hdr = Header, need = More, acc = NewBody, opts = Options}};
        _ ->
            <<LastPart:Need/bytes, Rest/bytes>> = Bin,
            Frame = iolist_to_binary(append_body(Body, LastPart)),
            parse_packet(Frame, Header, Options, Rest)
    end.

-compile({inline, [packet/1, packet/2, packet/3]}).
packet(Header) ->
    #mqtt_packet{header = Header}.
packet(Header, Variable) ->
    #mqtt_packet{header = Header, variable = Variable}.
packet(Header, Variable, Payload) ->
    #mqtt_packet{header = Header, variable = Variable, payload = Payload}.

-compile({inline, [parse_packet_complete/3]}).
parse_packet_complete(Frame, Header = #mqtt_packet_header{type = ?CONNECT}, Options) ->
    Variable = parse_connect(Frame, Options),
    Packet = packet(Header, Variable),
    NOptions = post_connect_parse_state(Variable#mqtt_packet_connect.proto_ver, Options),
    [Packet, NOptions];
parse_packet_complete(Frame, Header, Options) ->
    parse_packet(Frame, Header, Options).

-compile({inline, [parse_packet/4]}).
parse_packet(Frame, Header = #mqtt_packet_header{type = ?CONNECT}, Options, Rest) ->
    Variable = parse_connect(Frame, Options),
    Packet = packet(Header, Variable),
    {Packet, Rest, post_connect_parse_state(Variable#mqtt_packet_connect.proto_ver, Options)};
parse_packet(Frame, Header, Options, Rest) ->
    Packet = parse_packet(Frame, Header, Options),
    {Packet, Rest, Options}.

parse_connect(Frame, Options = #options{strict_mode = StrictMode}) ->
    {ProtoName, Rest0} = parse_utf8_string(Frame, StrictMode, invalid_proto_name),
    %% No need to parse and check proto_ver if proto_name is invalid, check it first
    %% And the matching check of `proto_name` and `proto_ver` fields will be done in `emqx_packet:check_proto_ver/2`
    _ = validate_proto_name(ProtoName),
    {IsBridge, ProtoVer, Rest2} = parse_connect_proto_ver(Rest0),
    try
        do_parse_connect(ProtoName, IsBridge, ProtoVer, Rest2, Options)
    catch
        throw:{?FRAME_PARSE_ERROR, ReasonM} when is_map(ReasonM) ->
            ?PARSE_ERR(ReasonM#{proto_ver => ProtoVer, proto_name => ProtoName});
        throw:{?FRAME_PARSE_ERROR, Reason} ->
            ?PARSE_ERR(#{cause => Reason, proto_ver => ProtoVer, proto_name => ProtoName})
    end.

-doc """
Return the parse state the parser moves to once it has parsed a CONNECT packet
of the given protocol version.

The state records the protocol version and no longer requires a CONNECT. It is
a function of the initial state and the version only, not of any connection,
so the same term serves every connection of a zone. The parser returns this
state together with the CONNECT packet; `emqx_connection_conf` builds it ahead
of time.
""".
-spec post_connect_parse_state(emqx_types:proto_ver(), parse_state_initial()) ->
    parse_state_initial().
post_connect_parse_state(ProtoVer, Options) ->
    Options#options{version = ProtoVer, expect_connect = false}.

do_parse_connect(
    ProtoName,
    IsBridge,
    ProtoVer,
    <<
        UsernameFlagB:1,
        PasswordFlagB:1,
        WillRetainB:1,
        WillQoS:2,
        WillFlagB:1,
        CleanStart:1,
        Reserved:1,
        KeepAlive:16/big,
        Rest/binary
    >>,
    Options = #options{strict_mode = StrictMode, max_connect_user_properties = MaxUserProps}
) ->
    WillFlag = bool(WillFlagB),
    WillRetain = bool(WillRetainB),
    _ = validate_connect_reserved(Reserved),
    _ = validate_connect_will(
        WillFlag,
        WillRetain,
        WillQoS
    ),
    UsernameFlag = bool(UsernameFlagB),
    PasswordFlag = bool(PasswordFlagB),
    _ = validate_connect_password_flag(
        StrictMode,
        ProtoVer,
        UsernameFlag,
        PasswordFlag
    ),
    {Properties, Rest3} = parse_properties(Rest, ProtoVer, StrictMode, MaxUserProps),
    %% `strict_mode` here only rejects an invalid UTF-8 client ID. The length limit is
    %% applied later by emqx_packet:check_client_id/2 against `max_clientid_len`, for all
    %% MQTT versions alike (no separate MQTT 3.1 23-byte check). See emqx/emqx#18674.
    {ClientId, Rest4} = parse_utf8_string(Rest3, StrictMode, invalid_clientid),
    ConnPacket = #mqtt_packet_connect{
        proto_name = ProtoName,
        proto_ver = ProtoVer,
        %% For bridge mode, non-standard implementation
        %% Invented by mosquitto, named 'try_private': https://mosquitto.org/man/mosquitto-conf-5.html
        is_bridge = IsBridge,
        clean_start = bool(CleanStart),
        will_flag = WillFlag,
        will_qos = WillQoS,
        will_retain = WillRetain,
        keepalive = KeepAlive,
        properties = Properties,
        clientid = ClientId
    },
    {ConnPacket1, Rest5} = parse_will_message(ConnPacket, Rest4, Options),
    {Username, Rest6} = parse_optional(
        Rest5,
        fun(Bin) ->
            parse_utf8_string(Bin, StrictMode, invalid_username)
        end,
        UsernameFlag
    ),
    {Password, Rest7} = parse_optional(
        Rest6,
        fun(Bin) ->
            parse_utf8_string(Bin, StrictMode, invalid_password)
        end,
        PasswordFlag
    ),
    case Rest7 of
        <<>> ->
            ConnPacket1#mqtt_packet_connect{username = Username, password = Password};
        _ ->
            ?PARSE_ERR(#{
                cause => malformed_connect,
                unexpected_trailing_bytes => byte_size(Rest7)
            })
    end;
do_parse_connect(_ProtoName, _IsBridge, _ProtoVer, Bin, _Options) ->
    %% sent less than 24 bytes
    ?PARSE_ERR(#{cause => malformed_connect, header_bytes => Bin}).

parse_packet(
    <<AckFlags:8, ReasonCode:8, Rest/binary>>,
    Header = #mqtt_packet_header{type = ?CONNACK},
    #options{version = Ver, strict_mode = StrictMode}
) ->
    %% Not possible for broker to receive!
    case parse_properties(Rest, Ver, StrictMode) of
        {Properties, <<>>} ->
            packet(Header, #mqtt_packet_connack{
                ack_flags = AckFlags,
                reason_code = ReasonCode,
                properties = Properties
            });
        _ ->
            ?PARSE_ERR(malformed_properties)
    end;
parse_packet(
    Bin,
    Header = #mqtt_packet_header{type = ?PUBLISH, qos = QoS},
    #options{strict_mode = StrictMode, version = Ver}
) ->
    {TopicName, Rest} = parse_utf8_string(Bin, StrictMode, _Cause = invalid_topic, publish_topic),
    {PacketId, Rest1} =
        case QoS of
            ?QOS_0 -> {undefined, Rest};
            _ -> parse_packet_id(Rest)
        end,
    (PacketId =/= undefined) andalso
        StrictMode andalso validate_packet_id(PacketId),
    {Properties, Payload} = parse_properties(Rest1, Ver, StrictMode),
    packet(
        Header,
        #mqtt_packet_publish{
            topic_name = TopicName,
            packet_id = PacketId,
            properties = Properties
        },
        Payload
    );
parse_packet(
    <<PacketId:16/big>>,
    Header = #mqtt_packet_header{type = PubAck},
    #options{strict_mode = StrictMode}
) when ?PUBACK =< PubAck, PubAck =< ?PUBCOMP ->
    StrictMode andalso validate_packet_id(PacketId),
    packet(Header, #mqtt_packet_puback{packet_id = PacketId, reason_code = 0});
parse_packet(
    <<PacketId:16/big, ReasonCode, Rest/binary>>,
    Header = #mqtt_packet_header{type = PubAck},
    #options{strict_mode = StrictMode, version = Ver = ?MQTT_PROTO_V5}
) when ?PUBACK =< PubAck, PubAck =< ?PUBCOMP ->
    StrictMode andalso validate_packet_id(PacketId),
    {Properties, <<>>} = parse_properties(Rest, Ver, StrictMode),
    packet(Header, #mqtt_packet_puback{
        packet_id = PacketId,
        reason_code = ReasonCode,
        properties = Properties
    });
parse_packet(
    <<PacketId:16/big, Rest/binary>>,
    Header = #mqtt_packet_header{type = ?SUBSCRIBE},
    #options{strict_mode = StrictMode, version = Ver}
) ->
    StrictMode andalso validate_packet_id(PacketId),
    {Properties, Rest1} = parse_properties(Rest, Ver, StrictMode),
    TopicFilters = parse_topic_filters(subscribe, Rest1),
    ok = validate_subqos([QoS || {_, #{qos := QoS}} <- TopicFilters]),
    packet(Header, #mqtt_packet_subscribe{
        packet_id = PacketId,
        properties = Properties,
        topic_filters = TopicFilters
    });
parse_packet(
    <<PacketId:16/big, Rest/binary>>,
    Header = #mqtt_packet_header{type = ?SUBACK},
    #options{strict_mode = StrictMode, version = Ver}
) ->
    StrictMode andalso validate_packet_id(PacketId),
    {Properties, Rest1} = parse_properties(Rest, Ver, StrictMode),
    ReasonCodes = parse_reason_codes(Rest1),
    packet(Header, #mqtt_packet_suback{
        packet_id = PacketId,
        properties = Properties,
        reason_codes = ReasonCodes
    });
parse_packet(
    <<PacketId:16/big, Rest/binary>>,
    Header = #mqtt_packet_header{type = ?UNSUBSCRIBE},
    #options{strict_mode = StrictMode, version = Ver}
) ->
    StrictMode andalso validate_packet_id(PacketId),
    {Properties, Rest1} = parse_properties(Rest, Ver, StrictMode),
    TopicFilters = parse_topic_filters(unsubscribe, Rest1),
    packet(Header, #mqtt_packet_unsubscribe{
        packet_id = PacketId,
        properties = Properties,
        topic_filters = TopicFilters
    });
parse_packet(
    <<PacketId:16/big>>,
    Header = #mqtt_packet_header{type = ?UNSUBACK},
    #options{strict_mode = StrictMode}
) ->
    StrictMode andalso validate_packet_id(PacketId),
    packet(Header, #mqtt_packet_unsuback{packet_id = PacketId});
parse_packet(
    <<PacketId:16/big, Rest/binary>>,
    Header = #mqtt_packet_header{type = ?UNSUBACK},
    #options{strict_mode = StrictMode, version = Ver}
) ->
    StrictMode andalso validate_packet_id(PacketId),
    {Properties, Rest1} = parse_properties(Rest, Ver, StrictMode),
    ReasonCodes = parse_reason_codes(Rest1),
    packet(Header, #mqtt_packet_unsuback{
        packet_id = PacketId,
        properties = Properties,
        reason_codes = ReasonCodes
    });
parse_packet(
    <<ReasonCode, Rest/binary>>,
    Header = #mqtt_packet_header{type = ?DISCONNECT},
    #options{strict_mode = StrictMode, version = ?MQTT_PROTO_V5}
) ->
    {Properties, <<>>} = parse_properties(Rest, ?MQTT_PROTO_V5, StrictMode),
    packet(Header, #mqtt_packet_disconnect{
        reason_code = ReasonCode,
        properties = Properties
    });
parse_packet(
    <<ReasonCode, Rest/binary>>,
    Header = #mqtt_packet_header{type = ?AUTH},
    #options{strict_mode = StrictMode, version = ?MQTT_PROTO_V5}
) ->
    {Properties, <<>>} = parse_properties(Rest, ?MQTT_PROTO_V5, StrictMode),
    packet(Header, #mqtt_packet_auth{
        reason_code = ReasonCode,
        properties = Properties
    });
parse_packet(_Frame, Header, _Options) ->
    ?PARSE_ERR(#{cause => malformed_packet, header_type => Header#mqtt_packet_header.type}).

parse_will_message(
    Packet = #mqtt_packet_connect{
        will_flag = true,
        proto_ver = Ver
    },
    Bin,
    #options{strict_mode = StrictMode, max_connect_user_properties = MaxUserProps}
) ->
    {Props, Rest} = parse_properties(Bin, Ver, StrictMode, MaxUserProps),
    {Topic, Rest1} = parse_utf8_string(Rest, StrictMode, _Cause = invalid_topic),
    {Payload, Rest2} = parse_will_payload(Rest1),
    {
        Packet#mqtt_packet_connect{
            will_props = Props,
            will_topic = Topic,
            will_payload = Payload
        },
        Rest2
    };
parse_will_message(Packet, Bin, _Options) ->
    {Packet, Bin}.

-compile({inline, [parse_packet_id/1]}).
parse_packet_id(<<PacketId:16/big, Rest/binary>>) ->
    {PacketId, Rest};
parse_packet_id(_) ->
    ?PARSE_ERR(invalid_packet_id).

parse_connect_proto_ver(<<BridgeTag:4, ProtoVer:4, Rest/binary>>) ->
    {_IsBridge = (BridgeTag =:= 8), ProtoVer, Rest};
parse_connect_proto_ver(Bin) ->
    %% sent less than 1 bytes or empty
    ?PARSE_ERR(#{cause => malformed_connect, header_bytes => Bin}).

parse_properties(Bin, Ver, StrictMode) ->
    parse_properties(Bin, Ver, StrictMode, infinity).

%% `MaxUserProps' caps the number of 'User-Property' pairs in this properties
%% block. Only the CONNECT and will properties pass a limit; every other packet
%% type parses with `infinity'.
parse_properties(Bin, Ver, _StrictMode, _MaxUserProps) when Ver =/= ?MQTT_PROTO_V5 ->
    {#{}, Bin};
%% TODO: version mess?
parse_properties(<<>>, ?MQTT_PROTO_V5, _StrictMode, _MaxUserProps) ->
    {#{}, <<>>};
parse_properties(<<0, Rest/binary>>, ?MQTT_PROTO_V5, _StrictMode, _MaxUserProps) ->
    {#{}, Rest};
parse_properties(Bin, ?MQTT_PROTO_V5, StrictMode, MaxUserProps) ->
    {Len, Rest} = parse_variable_byte_integer(Bin),
    case Rest of
        <<PropsBin:Len/binary, Rest1/binary>> ->
            Props = parse_property(PropsBin, #{}, StrictMode, MaxUserProps, 0),
            {finalize_user_property(Props), Rest1};
        _ ->
            ?PARSE_ERR(#{
                cause => user_property_not_enough_bytes,
                parsed_key_length => Len,
                remaining_bytes_length => byte_size(Rest)
            })
    end.

parse_property(<<>>, Props, _StrictMode, _MaxUserProps, _NUserProps) ->
    Props;
parse_property(<<16#01, Val, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Payload-Format-Indicator', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#02, Val:32/big, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Message-Expiry-Interval', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#03, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    {Val, Rest} = parse_utf8_string(Bin, StrictMode, _Cause = invalid_content_type),
    parse_property(
        Rest, put_prop('Content-Type', Val, Props, StrictMode), StrictMode, MaxUserProps, NUserProps
    );
parse_property(<<16#08, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    {Val, Rest} = parse_utf8_string(Bin, StrictMode, _Cause = invalid_response_topic),
    parse_property(
        Rest,
        put_prop('Response-Topic', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(
    <<16#09, Len:16/big, Val:Len/binary, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps
) ->
    parse_property(
        Bin,
        put_prop('Correlation-Data', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#0B, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    {Val, Rest} = parse_variable_byte_integer(Bin),
    parse_property(
        Rest,
        put_prop('Subscription-Identifier', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#11, Val:32/big, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Session-Expiry-Interval', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#12, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    {Val, Rest} = parse_utf8_string(Bin, StrictMode, _Cause = invalid_assigned_client_id),
    parse_property(
        Rest,
        put_prop('Assigned-Client-Identifier', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#13, Val:16, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Server-Keep-Alive', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#15, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    {Val, Rest} = parse_utf8_string(Bin, StrictMode, _Cause = invalid_authn_method),
    parse_property(
        Rest,
        put_prop('Authentication-Method', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(
    <<16#16, Len:16/big, Val:Len/binary, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps
) ->
    parse_property(
        Bin,
        put_prop('Authentication-Data', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#17, Val, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Request-Problem-Information', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#18, Val:32, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Will-Delay-Interval', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#19, Val, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Request-Response-Information', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#1A, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    {Val, Rest} = parse_utf8_string(Bin, StrictMode, _Cause = invalid_response_info),
    parse_property(
        Rest,
        put_prop('Response-Information', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#1C, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    {Val, Rest} = parse_utf8_string(Bin, StrictMode, _Cause = invalid_server_reference),
    parse_property(
        Rest,
        put_prop('Server-Reference', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#1F, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    {Val, Rest} = parse_utf8_string(Bin, StrictMode, _Cause = invalid_reason_string),
    parse_property(
        Rest,
        put_prop('Reason-String', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#21, Val:16/big, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Receive-Maximum', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#22, Val:16/big, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Topic-Alias-Maximum', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#23, Val:16/big, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin, put_prop('Topic-Alias', Val, Props, StrictMode), StrictMode, MaxUserProps, NUserProps
    );
parse_property(<<16#24, Val, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin, put_prop('Maximum-QoS', Val, Props, StrictMode), StrictMode, MaxUserProps, NUserProps
    );
parse_property(<<16#25, Val, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Retain-Available', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#26, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    ok = validate_user_property_count(NUserProps, MaxUserProps),
    {Pair, Rest} = parse_utf8_pair(Bin, StrictMode),
    N = NUserProps + 1,
    %% Accumulate in reverse order to keep this O(1) per entry; the list is
    %% reversed back to wire order in parse_properties/4 once parsing finishes.
    case Props of
        #{'User-Property' := UserProps} ->
            NProps = Props#{'User-Property' := [Pair | UserProps]},
            parse_property(Rest, NProps, StrictMode, MaxUserProps, N);
        #{} ->
            parse_property(Rest, Props#{'User-Property' => [Pair]}, StrictMode, MaxUserProps, N)
    end;
parse_property(<<16#27, Val:32, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Maximum-Packet-Size', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#28, Val, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Wildcard-Subscription-Available', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#29, Val, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Subscription-Identifier-Available', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<16#2A, Val, Bin/binary>>, Props, StrictMode, MaxUserProps, NUserProps) ->
    parse_property(
        Bin,
        put_prop('Shared-Subscription-Available', Val, Props, StrictMode),
        StrictMode,
        MaxUserProps,
        NUserProps
    );
parse_property(<<Property:8, _Rest/binary>>, _Props, _StrictMode, _MaxUserProps, _NUserProps) ->
    ?PARSE_ERR(#{cause => invalid_property_code, property_code => Property}).
%% TODO: invalid property in specific packet.

%% Reject the pair before it is parsed, so that an oversized properties block
%% cannot be turned into a list of terms first and rejected afterwards.
validate_user_property_count(_N, infinity) ->
    ok;
validate_user_property_count(N, Max) when N < Max ->
    ok;
validate_user_property_count(_N, Max) ->
    ?PARSE_ERR(#{cause => too_many_user_properties, limit => Max}).

-doc """
Insert a non-repeatable property into the properties map.

Only 'User-Property' may appear more than once in a packet [MQTT-2.2.2-2];
in strict mode a duplicate of any other property is a Protocol Error.
In non-strict mode the last occurrence wins.
""".
put_prop(Key, _Val, Props, _StrictMode = true) when is_map_key(Key, Props) ->
    ?PARSE_ERR(#{cause => duplicate_property, property => Key});
put_prop(Key, Val, Props, _StrictMode) ->
    Props#{Key => Val}.

-doc """
Restore wire order for the 'User-Property' list, which parse_property/5
accumulates in reverse to keep per-entry cost constant.
""".
finalize_user_property(#{'User-Property' := UserProps} = Props) ->
    Props#{'User-Property' := lists:reverse(UserProps)};
finalize_user_property(Props) ->
    Props.

parse_variable_byte_integer(<<1:1, D1:7, 1:1, D2:7, 1:1, D3:7, 0:1, D4:7, Rest/binary>>) ->
    {((D4 bsl 7 + D3) bsl 7 + D2) bsl 7 + D1, Rest};
parse_variable_byte_integer(<<1:1, D1:7, 1:1, D2:7, 0:1, D3:7, Rest/binary>>) ->
    {(D3 bsl 7 + D2) bsl 7 + D1, Rest};
parse_variable_byte_integer(<<1:1, D1:7, 0:1, D2:7, Rest/binary>>) ->
    {D2 bsl 7 + D1, Rest};
parse_variable_byte_integer(<<0:1, D1:7, Rest/binary>>) ->
    {D1, Rest};
parse_variable_byte_integer(_) ->
    ?PARSE_ERR(malformed_variable_byte_integer).

parse_topic_filters(subscribe, Bin) ->
    [
        {Topic, #{rh => Rh, rap => Rap, nl => Nl, qos => QoS}}
     || <<Len:16/big, Topic:Len/binary, Reserved:2, Rh:2, Rap:1, Nl:1, QoS:2>> <= Bin,
        validate_subopts_reserved(Reserved)
    ];
parse_topic_filters(unsubscribe, Bin) ->
    [Topic || <<Len:16/big, Topic:Len/binary>> <= Bin].

parse_reason_codes(Bin) ->
    [Code || <<Code>> <= Bin].

parse_utf8_pair(
    <<Len1:16/big, Key:Len1/binary, Len2:16/big, Val:Len2/binary, Rest/binary>>,
    true
) ->
    {{validate_utf8(Key), validate_utf8(Val)}, Rest};
parse_utf8_pair(
    <<Len1:16/big, Key:Len1/binary, Len2:16/big, Val:Len2/binary, Rest/binary>>,
    false
) ->
    {{Key, Val}, Rest};
parse_utf8_pair(<<LenK:16/big, Rest/binary>>, _StrictMode) when
    LenK > byte_size(Rest)
->
    ?PARSE_ERR(#{
        cause => user_property_not_enough_bytes,
        parsed_key_length => LenK,
        remaining_bytes_length => byte_size(Rest)
    });
%% key maybe malformed
parse_utf8_pair(<<LenK:16/big, _Key:LenK/binary, LenV:16/big, Rest/binary>>, _StrictMode) when
    LenV > byte_size(Rest)
->
    ?PARSE_ERR(#{
        cause => malformed_user_property_value,
        parsed_key_length => LenK,
        parsed_value_length => LenV,
        remaining_bytes_length => byte_size(Rest)
    });
parse_utf8_pair(<<LenK:16/big, Key:LenK/binary, Rest/binary>>, _StrictMode) ->
    ?PARSE_ERR(#{
        cause => malformed_user_property_missing_value,
        parsed_key_length => LenK,
        parsed_key => Key,
        remaining_bytes_length => byte_size(Rest)
    });
parse_utf8_pair(Bin, _StrictMode) ->
    ?PARSE_ERR(#{
        cause => malformated_user_property,
        total_bytes => byte_size(Bin)
    }).

parse_optional(Bin, F, true) ->
    F(Bin);
parse_optional(Bin, _F, false) ->
    {undefined, Bin}.

parse_utf8_string(Bin, StrictMode, Cause) ->
    parse_utf8_string(Bin, StrictMode, Cause, always_copy).

parse_utf8_string(Bin, StrictMode, Cause, Copy) ->
    {Str, Rest} = do_parse_utf8_string(Bin, StrictMode, Cause),
    %% Micro-optimization:
    %% It does not worth copying if topic size is greather than rest (payload).
    %% Benchmark for 1KB topic vs 1B payload shows about 3~5% increase in CPU use if always copy.
    case Copy =:= publish_topic andalso byte_size(Str) > byte_size(Rest) of
        true ->
            {Str, Rest};
        false ->
            {maybe_binary_copy(Str), Rest}
    end.

do_parse_utf8_string(<<Len:16/big, Str:Len/binary, Rest/binary>>, true, _Cause) ->
    {validate_utf8(Str), Rest};
do_parse_utf8_string(<<Len:16/big, Str:Len/binary, Rest/binary>>, false, _Cause) ->
    {Str, Rest};
do_parse_utf8_string(<<Len:16/big, Rest/binary>>, _, Cause) when Len > byte_size(Rest) ->
    ?PARSE_ERR(#{
        cause => Cause,
        parsed_length => Len,
        remaining_bytes_length => byte_size(Rest)
    });
do_parse_utf8_string(Bin, _, Cause) when 2 > byte_size(Bin) ->
    ?PARSE_ERR(#{
        cause => Cause,
        reason => malformed_utf8_string_length
    }).

parse_will_payload(<<Len:16/big, Data:Len/binary, Rest/binary>>) ->
    %% So the will message payload is not a sub binary into the CONNECT packet binary.
    %% which can be large if client ID + Username + Password is long.
    {maybe_binary_copy(Data), Rest};
parse_will_payload(<<Len:16/big, Rest/binary>>) when
    Len > byte_size(Rest)
->
    ?PARSE_ERR(#{
        cause => malformed_will_payload,
        parsed_length => Len,
        remaining_bytes => byte_size(Rest)
    });
parse_will_payload(Bin) when
    2 > byte_size(Bin)
->
    ?PARSE_ERR(#{
        cause => malformed_will_payload,
        length_bytes => byte_size(Bin),
        expected_bytes => 2
    }).

-compile({inline, [maybe_binary_copy/1]}).
maybe_binary_copy(Bin) when byte_size(Bin) =< ?SMALL_BINARY ->
    Bin;
maybe_binary_copy(Bin) ->
    binary:copy(Bin).

%%--------------------------------------------------------------------
%% Serialize MQTT Packet
%%--------------------------------------------------------------------

serialize_fun() -> serialize_fun(?DEFAULT_OPTIONS).

serialize_fun(#mqtt_packet_connect{proto_ver = ProtoVer, properties = ConnProps}) ->
    MaxSize = get_property('Maximum-Packet-Size', ConnProps, ?MAX_PACKET_SIZE),
    serialize_fun(#{version => ProtoVer, max_size => MaxSize});
serialize_fun(#{version := Ver, max_size := MaxSize}) ->
    fun(Packet) ->
        IoData = serialize(Packet, Ver, ?NON_STRICT),
        case is_too_large(IoData, MaxSize) of
            true -> <<>>;
            false -> IoData
        end
    end.

-doc "Return the serializer options of a connection that starts under the given parser options.".
-spec initial_serialize_opts(options()) -> serialize_opts().
initial_serialize_opts(Opts) ->
    #{version := Ver, max_size := MaxSize} = maps:merge(?DEFAULT_OPTIONS, Opts),
    #{version => Ver, max_size => MaxSize}.

serialize_opts(ProtoVer, MaxSize) ->
    #{version => ProtoVer, max_size => MaxSize}.

serialize_opts(#mqtt_packet_connect{proto_ver = ProtoVer, properties = ConnProps}) ->
    MaxSize = get_property('Maximum-Packet-Size', ConnProps, ?MAX_PACKET_SIZE),
    #{version => ProtoVer, max_size => MaxSize}.

serialize_pkt(Packet, #{version := Ver, max_size := MaxSize}) ->
    IoData = serialize(Packet, Ver, ?NON_STRICT),
    case is_too_large(IoData, MaxSize) of
        true -> <<>>;
        false -> IoData
    end.

serialize_iovec(Packet, #{version := Ver, max_size := MaxSize}) ->
    IoVec = serialize_iovec(Packet, Ver, ?NON_STRICT),
    case is_too_large(IoVec, MaxSize) of
        true -> [];
        false -> IoVec
    end.

-spec serialize(emqx_types:packet()) -> iodata().
serialize(Packet) ->
    serialize(Packet, ?MQTT_PROTO_V4, ?NON_STRICT).

serialize(Packet, Ver) ->
    serialize(Packet, Ver, ?NON_STRICT).

-spec serialize(emqx_types:packet(), emqx_types:proto_ver(), boolean()) -> iodata().
serialize(
    #mqtt_packet{
        header = Header,
        variable = Variable,
        payload = Payload
    },
    Ver,
    StrictMode
) ->
    HeaderByte = serialize_header(Header),
    VariableIoData = serialize_variable(Variable, Ver, StrictMode),
    PayloadLen =
        case Payload of
            undefined -> 0;
            _IoData -> iolist_size(Payload)
        end,
    RemLen = iolist_size(VariableIoData) + PayloadLen,
    HeaderBin = serialize_remaining_len(HeaderByte, RemLen),
    case Payload of
        undefined ->
            [HeaderBin, VariableIoData];
        IoData ->
            [HeaderBin, VariableIoData, IoData]
    end.

-doc "Serialize MQTT packet into an IO vector, i.e. plain list of binaries".
-spec serialize_iovec(emqx_types:packet(), emqx_types:proto_ver(), boolean()) -> erlang:iovec().
serialize_iovec(
    #mqtt_packet{
        header = Header,
        variable = Variable,
        payload = Payload
    },
    Ver,
    StrictMode
) ->
    HeaderByte = serialize_header(Header),
    VariableIoData = serialize_variable(Variable, Ver, StrictMode),
    PayloadLen =
        case Payload of
            undefined -> 0;
            _IoData -> iolist_size(Payload)
        end,
    RemLen = iolist_size(VariableIoData) + PayloadLen,
    HeaderBin = serialize_remaining_len(HeaderByte, RemLen),
    PreludeBin =
        case VariableIoData of
            L when is_list(L) ->
                iolist_to_binary([HeaderBin | VariableIoData]);
            _Binary ->
                <<HeaderBin/binary, VariableIoData/binary>>
        end,
    case Payload of
        undefined ->
            [PreludeBin];
        <<>> ->
            [PreludeBin];
        Binary when is_binary(Binary) ->
            [PreludeBin, Binary];
        IoList ->
            [PreludeBin, iolist_to_binary(IoList)]
    end.

-compile(
    {inline, [
        serialize_header/1,
        serialize_remaining_len/2,
        serialize_variable_byte_integer/1,
        serialize_variable_byte_integer/2
    ]}
).

%% erlfmt-ignore
-define(bool(B), (case B of true -> 1; false -> 0; undefined -> 0 end)).

%% erlfmt-ignore
-define(utf8string(X, STRICT),
    (begin
        true = (case STRICT of
            true -> byte_size(unicode:characters_to_binary(X));
            false -> byte_size(X)
        end =< 16#ffff),
        byte_size(X)
    end):16/big-unsigned-integer, X/bytes
).

%% erlfmt-ignore
serialize_header(
    #mqtt_packet_header{type = Type, dup = Dup, qos = QoS, retain = Retain}
) when ?CONNECT =< Type andalso Type =< ?AUTH ->
    %% MQTT fixed header byte 1, per MQTT 3.1.1/5.0 "Fixed header":
    %% | Control Packet type | DUP | QoS | RETAIN |
    %% |        4 bits       |  1  |  2  |   1    |
    ((Type band 2#1111) bsl 4) bor
    (?bool(Dup)         bsl 3) bor
    ((QoS band 2#11)    bsl 1) bor
    (?bool(Retain)).

serialize_variable(
    #mqtt_packet_connect{
        proto_name = ProtoName,
        proto_ver = ProtoVer,
        %% For bridge mode, non-standard implementation
        %% Invented by mosquitto, named 'try_private': https://mosquitto.org/man/mosquitto-conf-5.html
        is_bridge = IsBridge,
        clean_start = CleanStart,
        will_flag = WillFlag,
        will_qos = WillQoS,
        will_retain = WillRetain,
        keepalive = KeepAlive,
        properties = Properties,
        clientid = ClientId,
        will_props = WillProps,
        will_topic = WillTopic,
        will_payload = WillPayload,
        username = Username,
        password = Password
    },
    _Ver,
    StrictMode
) ->
    [
        serialize_binary_data(ProtoName),
        <<
            (case IsBridge of
                true -> 16#80 + ProtoVer;
                false -> ProtoVer
            end):8,
            (flag(Username)):1,
            (flag(Password)):1,
            (flag(WillRetain)):1,
            WillQoS:2,
            (flag(WillFlag)):1,
            (flag(CleanStart)):1,
            0:1,
            KeepAlive:16/big-unsigned-integer
        >>,
        serialize_properties(Properties, ProtoVer, StrictMode),
        <<?utf8string(ClientId, StrictMode)>>,
        case WillFlag of
            true ->
                [
                    serialize_properties(WillProps, ProtoVer, StrictMode),
                    <<?utf8string(WillTopic, StrictMode)>>,
                    serialize_binary_data(WillPayload)
                ];
            false ->
                <<>>
        end,
        case Username of
            undefined -> <<>>;
            _ -> <<?utf8string(Username, StrictMode)>>
        end,
        case Password of
            undefined -> <<>>;
            _ -> <<?utf8string(Password, StrictMode)>>
        end
    ];
serialize_variable(
    #mqtt_packet_connack{
        ack_flags = AckFlags,
        reason_code = ReasonCode,
        properties = Properties
    },
    Ver,
    StrictMode
) ->
    [AckFlags, ReasonCode, serialize_properties(Properties, Ver, StrictMode)];
serialize_variable(
    #mqtt_packet_publish{
        topic_name = TopicName,
        packet_id = PacketId,
        properties = Properties
    },
    Ver,
    StrictMode
) ->
    [
        <<?utf8string(TopicName, StrictMode)>>,
        case PacketId of
            undefined -> <<>>;
            _ -> <<PacketId:16/big-unsigned-integer>>
        end,
        serialize_properties(?PUBLISH, Properties, Ver, StrictMode)
    ];
serialize_variable(#mqtt_packet_puback{packet_id = PacketId}, Ver, _StrictMode) when
    Ver == ?MQTT_PROTO_V3; Ver == ?MQTT_PROTO_V4
->
    <<PacketId:16/big-unsigned-integer>>;
serialize_variable(
    #mqtt_packet_puback{
        packet_id = PacketId,
        reason_code = ReasonCode,
        properties = Properties
    },
    Ver = ?MQTT_PROTO_V5,
    StrictMode
) ->
    [
        <<PacketId:16/big-unsigned-integer>>,
        ReasonCode,
        serialize_properties(Properties, Ver, StrictMode)
    ];
serialize_variable(
    #mqtt_packet_subscribe{
        packet_id = PacketId,
        properties = Properties,
        topic_filters = TopicFilters
    },
    Ver,
    StrictMode
) ->
    [
        <<PacketId:16/big-unsigned-integer>>,
        serialize_properties(Properties, Ver, StrictMode),
        serialize_topic_filters(subscribe, TopicFilters, Ver, StrictMode)
    ];
serialize_variable(
    #mqtt_packet_suback{
        packet_id = PacketId,
        properties = Properties,
        reason_codes = ReasonCodes
    },
    Ver,
    StrictMode
) ->
    [
        <<PacketId:16/big-unsigned-integer>>,
        serialize_properties(Properties, Ver, StrictMode),
        serialize_reason_codes(ReasonCodes)
    ];
serialize_variable(
    #mqtt_packet_unsubscribe{
        packet_id = PacketId,
        properties = Properties,
        topic_filters = TopicFilters
    },
    Ver,
    StrictMode
) ->
    [
        <<PacketId:16/big-unsigned-integer>>,
        serialize_properties(Properties, Ver, StrictMode),
        serialize_topic_filters(unsubscribe, TopicFilters, Ver, StrictMode)
    ];
serialize_variable(
    #mqtt_packet_unsuback{
        packet_id = PacketId,
        properties = Properties,
        reason_codes = ReasonCodes
    },
    Ver,
    StrictMode
) ->
    [
        <<PacketId:16/big-unsigned-integer>>,
        serialize_properties(Properties, Ver, StrictMode),
        serialize_reason_codes(ReasonCodes)
    ];
serialize_variable(#mqtt_packet_disconnect{}, Ver, _StrictMode) when
    Ver == ?MQTT_PROTO_V3; Ver == ?MQTT_PROTO_V4
->
    <<>>;
serialize_variable(
    #mqtt_packet_disconnect{
        reason_code = ReasonCode,
        properties = Properties
    },
    Ver = ?MQTT_PROTO_V5,
    StrictMode
) ->
    [ReasonCode, serialize_properties(Properties, Ver, StrictMode)];
serialize_variable(#mqtt_packet_disconnect{}, _Ver, _StrictMode) ->
    <<>>;
serialize_variable(
    #mqtt_packet_auth{
        reason_code = ReasonCode,
        properties = Properties
    },
    Ver = ?MQTT_PROTO_V5,
    StrictMode
) ->
    [ReasonCode, serialize_properties(Properties, Ver, StrictMode)];
serialize_variable(PacketId, ?MQTT_PROTO_V3, _StrictMode) when is_integer(PacketId) ->
    <<PacketId:16/big-unsigned-integer>>;
serialize_variable(PacketId, ?MQTT_PROTO_V4, _StrictMode) when is_integer(PacketId) ->
    <<PacketId:16/big-unsigned-integer>>;
serialize_variable(undefined, _Ver, _StrictMode) ->
    <<>>.

serialize_properties(Props, Ver, StrictMode) ->
    serialize_properties(any, Props, Ver, StrictMode).

serialize_properties(_PacketType, _Props, Ver, _StrictMode) when Ver =/= ?MQTT_PROTO_V5 ->
    <<>>;
serialize_properties(_PacketType, undefined, ?MQTT_PROTO_V5, _StrictMode) ->
    <<0>>;
serialize_properties(_PacketType, Props, ?MQTT_PROTO_V5, _StrictMode) when map_size(Props) == 0 ->
    <<0>>;
serialize_properties(PacketType, Props, ?MQTT_PROTO_V5, StrictMode) when is_map(Props) ->
    Bin = <<
        <<(serialize_property(Prop, Val, StrictMode))/binary>>
     || Prop := Val <- Props, allow_property(PacketType, Prop)
    >>,
    [serialize_variable_byte_integer(byte_size(Bin)), Bin].

allow_property(?PUBLISH, 'Payload-Format-Indicator') ->
    true;
allow_property(?PUBLISH, 'Message-Expiry-Interval') ->
    true;
allow_property(?PUBLISH, 'Content-Type') ->
    true;
allow_property(?PUBLISH, 'Response-Topic') ->
    true;
allow_property(?PUBLISH, 'Correlation-Data') ->
    true;
allow_property(?PUBLISH, 'Subscription-Identifier') ->
    true;
allow_property(?PUBLISH, 'Topic-Alias') ->
    true;
allow_property(?PUBLISH, 'User-Property') ->
    true;
allow_property(?PUBLISH, _Prop) ->
    false;
allow_property(any, _Prop) ->
    true.

serialize_property(_, Disabled, _StrictMode) when
    Disabled =:= disabled;
    Disabled =:= undefined
->
    <<>>;
serialize_property(?MQTT_INTERNAL_EXTRA, _, _StrictMode) ->
    <<>>;
serialize_property('Payload-Format-Indicator', Val, _StrictMode) ->
    <<16#01, Val>>;
serialize_property('Message-Expiry-Interval', Val, _StrictMode) ->
    <<16#02, Val:32/big>>;
serialize_property('Content-Type', Val, StrictMode) ->
    <<16#03, ?utf8string(Val, StrictMode)>>;
serialize_property('Response-Topic', Val, StrictMode) ->
    <<16#08, ?utf8string(Val, StrictMode)>>;
serialize_property('Correlation-Data', Val, _StrictMode) ->
    <<16#09, (byte_size(Val)):16, Val/binary>>;
serialize_property('Subscription-Identifier', Val, _StrictMode) ->
    serialize_variable_byte_integer(<<16#0B>>, Val);
serialize_property('Session-Expiry-Interval', Val, _StrictMode) ->
    <<16#11, Val:32/big>>;
serialize_property('Assigned-Client-Identifier', Val, StrictMode) ->
    <<16#12, ?utf8string(Val, StrictMode)>>;
serialize_property('Server-Keep-Alive', Val, _StrictMode) ->
    <<16#13, Val:16/big>>;
serialize_property('Authentication-Method', Val, StrictMode) ->
    <<16#15, ?utf8string(Val, StrictMode)>>;
serialize_property('Authentication-Data', Val, _StrictMode) ->
    <<16#16, (iolist_size(Val)):16, Val/binary>>;
serialize_property('Request-Problem-Information', Val, _StrictMode) ->
    <<16#17, Val>>;
serialize_property('Will-Delay-Interval', Val, _StrictMode) ->
    <<16#18, Val:32/big>>;
serialize_property('Request-Response-Information', Val, _StrictMode) ->
    <<16#19, Val>>;
serialize_property('Response-Information', Val, StrictMode) ->
    <<16#1A, ?utf8string(Val, StrictMode)>>;
serialize_property('Server-Reference', Val, StrictMode) ->
    <<16#1C, ?utf8string(Val, StrictMode)>>;
serialize_property('Reason-String', Val, StrictMode) ->
    <<16#1F, ?utf8string(Val, StrictMode)>>;
serialize_property('Receive-Maximum', Val, _StrictMode) ->
    <<16#21, Val:16/big>>;
serialize_property('Topic-Alias-Maximum', Val, _StrictMode) ->
    <<16#22, Val:16/big>>;
serialize_property('Topic-Alias', Val, _StrictMode) ->
    <<16#23, Val:16/big>>;
serialize_property('Maximum-QoS', Val, _StrictMode) ->
    <<16#24, Val>>;
serialize_property('Retain-Available', Val, _StrictMode) ->
    <<16#25, Val>>;
serialize_property('User-Property', {Key, Val}, StrictMode) ->
    <<16#26, (serialize_utf8_pair(Key, Val, StrictMode))/binary>>;
serialize_property('User-Property', Props, StrictMode) when is_list(Props) ->
    <<
        <<(serialize_property('User-Property', {Key, Val}, StrictMode))/binary>>
     || {Key, Val} <- Props
    >>;
serialize_property('Maximum-Packet-Size', Val, _StrictMode) ->
    <<16#27, Val:32/big>>;
serialize_property('Wildcard-Subscription-Available', Val, _StrictMode) ->
    <<16#28, Val>>;
serialize_property('Subscription-Identifier-Available', Val, _StrictMode) ->
    <<16#29, Val>>;
serialize_property('Shared-Subscription-Available', Val, _StrictMode) ->
    <<16#2A, Val>>.

serialize_topic_filters(subscribe, TopicFilters, ?MQTT_PROTO_V5, StrictMode) ->
    <<
        <<
            ?utf8string(Topic, StrictMode),
            ?RESERVED:2,
            Rh:2,
            (flag(Rap)):1,
            (flag(Nl)):1,
            QoS:2
        >>
     || {Topic, #{rh := Rh, rap := Rap, nl := Nl, qos := QoS}} <- TopicFilters
    >>;
serialize_topic_filters(subscribe, TopicFilters, _Ver, StrictMode) ->
    <<
        <<?utf8string(Topic, StrictMode), ?RESERVED:6, QoS:2>>
     || {Topic, #{qos := QoS}} <- TopicFilters
    >>;
serialize_topic_filters(unsubscribe, TopicFilters, _Ver, StrictMode) ->
    <<<<?utf8string(Topic, StrictMode)>> || Topic <- TopicFilters>>.

serialize_reason_codes(undefined) ->
    <<>>;
serialize_reason_codes(ReasonCodes) when is_list(ReasonCodes) ->
    <<<<Code>> || Code <- ReasonCodes>>.

serialize_utf8_pair(Name, Value, StrictMode) ->
    <<?utf8string(Name, StrictMode), ?utf8string(Value, StrictMode)>>.

serialize_binary_data(Bin) ->
    [<<(byte_size(Bin)):16/big-unsigned-integer>>, Bin].

serialize_remaining_len(HeaderByte, N) ->
    serialize_variable_byte_integer(<<HeaderByte>>, N).

serialize_variable_byte_integer(N) ->
    serialize_variable_byte_integer(<<>>, N).

serialize_variable_byte_integer(Acc, N) when N < (1 bsl 7) ->
    <<Acc/binary, 0:1, N:7>>;
serialize_variable_byte_integer(Acc, N) when N < (1 bsl 14) ->
    <<Acc/binary, 1:1, (N band 2#1111111):7, (N bsr 7):8>>;
serialize_variable_byte_integer(Acc, N) when N < (1 bsl 21) ->
    <<
        Acc/binary,
        1:1,
        (N band 2#1111111):7,
        1:1,
        ((N bsr 7) band 2#1111111):7,
        (N bsr 14):8
    >>;
serialize_variable_byte_integer(Acc, N) when N < (1 bsl 28) ->
    <<
        Acc/binary,
        1:1,
        (N band 2#1111111):7,
        1:1,
        ((N bsr 7) band 2#1111111):7,
        1:1,
        ((N bsr 14) band 2#1111111):7,
        (N bsr 21):8
    >>.

%% Is the frame too large?
%% A packet whose size equals the limit is allowed: MQTT-3.1.2-24 forbids only
%% packets *exceeding* Maximum Packet Size. This matches the parser, which also
%% rejects on `PacketSize > MaxSize'.
-spec is_too_large(iodata(), pos_integer()) -> boolean().
is_too_large(IoData, MaxSize) ->
    iolist_size(IoData) > MaxSize.

get_property(_Key, undefined, Default) ->
    Default;
get_property(Key, Props, Default) ->
    maps:get(Key, Props, Default).

%% Validate header if sctrict mode. See: mqtt-v5.0: 2.1.3 Flags
validate_header(?CONNECT, 0, 0, 0) -> ok;
validate_header(?CONNACK, 0, 0, 0) -> ok;
validate_header(?PUBLISH, 0, ?QOS_0, _) -> ok;
validate_header(?PUBLISH, _, ?QOS_1, _) -> ok;
validate_header(?PUBLISH, _, ?QOS_2, _) -> ok;
validate_header(?PUBACK, 0, 0, 0) -> ok;
validate_header(?PUBREC, 0, 0, 0) -> ok;
validate_header(?PUBREL, 0, 1, 0) -> ok;
validate_header(?PUBCOMP, 0, 0, 0) -> ok;
validate_header(?SUBSCRIBE, 0, 1, 0) -> ok;
validate_header(?SUBACK, 0, 0, 0) -> ok;
validate_header(?UNSUBSCRIBE, 0, 1, 0) -> ok;
validate_header(?UNSUBACK, 0, 0, 0) -> ok;
validate_header(?PINGREQ, 0, 0, 0) -> ok;
validate_header(?PINGRESP, 0, 0, 0) -> ok;
validate_header(?DISCONNECT, 0, 0, 0) -> ok;
validate_header(?AUTH, 0, 0, 0) -> ok;
validate_header(_Type, _Dup, _QoS, _Rt) -> ?PARSE_ERR(bad_frame_header).

-compile({inline, [validate_packet_id/1]}).
validate_packet_id(0) -> ?PARSE_ERR(bad_packet_id);
validate_packet_id(_) -> ok.

validate_subqos([3 | _]) -> ?PARSE_ERR(bad_subqos);
validate_subqos([_ | T]) -> validate_subqos(T);
validate_subqos([]) -> ok.

%% MQTT-v5.0-[MQTT-3.8.3-5]: bits 6 and 7 of the Subscription Options byte are reserved
validate_subopts_reserved(0) -> true;
validate_subopts_reserved(_) -> ?PARSE_ERR(reserved_subopts).

%% from spec: the server MAY send disconnect with reason code 0x84
%% we chose to close socket because the client is likely not talking MQTT anyway
validate_proto_name(<<"MQTT">>) ->
    ok;
validate_proto_name(<<"MQIsdp">>) ->
    ok;
validate_proto_name(ProtoName) ->
    ?PARSE_ERR(#{
        cause => invalid_proto_name,
        expected => <<"'MQTT' or 'MQIsdp'">>,
        received => ProtoName
    }).

%% MQTT-v3.1.1-[MQTT-3.1.2-3], MQTT-v5.0-[MQTT-3.1.2-3]
-compile({inline, [validate_connect_reserved/1]}).
validate_connect_reserved(0) -> ok;
validate_connect_reserved(1) -> ?PARSE_ERR(reserved_connect_flag).

-compile({inline, [validate_connect_will/3]}).
%% MQTT-v3.1.1-[MQTT-3.1.2-13], MQTT-v5.0-[MQTT-3.1.2-11]
validate_connect_will(false, _, WillQoS) when WillQoS > 0 -> ?PARSE_ERR(invalid_will_qos);
%% MQTT-v3.1.1-[MQTT-3.1.2-14], MQTT-v5.0-[MQTT-3.1.2-12]
validate_connect_will(true, _, WillQoS) when WillQoS > 2 -> ?PARSE_ERR(invalid_will_qos);
%% MQTT-v3.1.1-[MQTT-3.1.2-15], MQTT-v5.0-[MQTT-3.1.2-13]
validate_connect_will(false, WillRetain, _) when WillRetain -> ?PARSE_ERR(invalid_will_retain);
validate_connect_will(_, _, _) -> ok.

-compile({inline, [validate_connect_password_flag/4]}).
%% MQTT-v3.1: "It is not valid to supply a password without supplying a user name."
%% https://public.dhe.ibm.com/software/dw/webservices/ws-mqtt/mqtt-v3r1.html#connect
%% MQTT-v3.1.1: [MQTT-3.1.2-22]
%% MQTT-v5 allows password without username.
%% Only check when `strict-mode` (BUG-FOR-BUG compatible otherwise).
validate_connect_password_flag(true, Ver, UsernameFlag, PasswordFlag) when
    Ver =:= ?MQTT_PROTO_V3 orelse Ver =:= ?MQTT_PROTO_V4
->
    UsernameFlag orelse PasswordFlag andalso ?PARSE_ERR(invalid_password_flag);
validate_connect_password_flag(_, _, _, _) ->
    ok.

-compile({inline, [bool/1]}).
bool(0) -> false;
bool(1) -> true.

flag(undefined) -> ?RESERVED;
flag(false) -> 0;
flag(true) -> 1;
flag(X) when is_integer(X) -> X;
flag(B) when is_binary(B) -> 1.

fixqos(?PUBREL, 0) -> 1;
fixqos(?SUBSCRIBE, 0) -> 1;
fixqos(?UNSUBSCRIBE, 0) -> 1;
fixqos(_Type, QoS) -> QoS.

%% True when each of the 7 bytes of the 56-bit integer W is in 16#20..16#7E.
%% A 56-bit integer is a small integer, so the guard needs no bignum arithmetic.
%% 1. No byte has the high bit set (each byte is below 16#80).
%% 2. No byte borrows when 16#20 is subtracted from it (each byte is 16#20 or more).
%% 3. No byte is zero after XOR with 16#7F (no byte is 16#7F).
%% A borrow starts only at a byte that fails check 2 or 3, so the guard never accepts
%% a word with an invalid byte. A word that fails goes to the byte-by-byte clauses.
-define(SWAR_M80, 16#80808080808080).
-define(SWAR_M01, 16#01010101010101).
-define(SWAR_M20, 16#20202020202020).
-define(SWAR_M7F, 16#7F7F7F7F7F7F7F).
-define(IS_PRINTABLE_ASCII7(W),
    ((W) band ?SWAR_M80 =:= 0 andalso
        ((W) - ?SWAR_M20) band ?SWAR_M80 =:= 0 andalso
        (((W) bxor ?SWAR_M7F) - ?SWAR_M01) band ?SWAR_M80 =:= 0)
).

validate_utf8(Bin) ->
    case validate_mqtt_utf8_char(Bin) of
        true -> Bin;
        false -> ?PARSE_ERR(utf8_string_invalid)
    end.

%% Is the utf8 string respecting UTF-8 characters defined by MQTT Spec?
%% i.e. does the string contains control characters?
%% Note: this is under the assumption that the string is already validated by `unicode:characters_to_binary/1`
%% hence there is no need to validate utf8 byte sequence integrity
%% Printable ASCII bytes are checked 7 bytes at a time, then one byte at a time,
%% without UTF-8 decoding.
validate_mqtt_utf8_char(<<W:56, Rest/binary>>) when ?IS_PRINTABLE_ASCII7(W) ->
    validate_mqtt_utf8_char(Rest);
validate_mqtt_utf8_char(<<C, Rest/binary>>) when C >= 16#20, C < 16#7F ->
    validate_mqtt_utf8_char(Rest);
validate_mqtt_utf8_char(<<>>) ->
    true;
validate_mqtt_utf8_char(<<H/utf8, _Rest/binary>>) when
    H >= 16#00, H =< 16#1F;
    H >= 16#7F, H =< 16#9F
->
    false;
validate_mqtt_utf8_char(<<_H/utf8, Rest/binary>>) ->
    validate_mqtt_utf8_char(Rest);
validate_mqtt_utf8_char(<<_BadUtf8, _Rest/binary>>) ->
    false.
