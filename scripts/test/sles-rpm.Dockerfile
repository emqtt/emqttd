# syntax=docker/dockerfile:1
FROM registry.suse.com/bci/bci-base:16.1
ARG TARGETARCH
COPY *-el10-${TARGETARCH}.rpm /tmp/emqx.rpm
# The RPM is not signed.
RUN zypper --non-interactive install --allow-unsigned-rpm --no-recommends /tmp/emqx.rpm

RUN <<'SH'
set -eu
emqx start
# 'emqx start' returns before the node accepts MQTT connections, so wait for that first.
emqx eval '
    WaitReady = fun
        Wait(0) -> error(node_not_ready);
        Wait(N) ->
            case emqx_node_readiness:is_ready() of
                true -> ok;
                false -> timer:sleep(100), Wait(N - 1)
            end
    end,
    ok = WaitReady(600),
    Topic = atom_to_binary(rpm_test),
    Payload = crypto:strong_rand_bytes(16),
    Options = [{host, {127, 0, 0, 1}}, {proto_ver, v5}],
    {ok, Sub} = emqtt:start_link(Options),
    {ok, _} = emqtt:connect(Sub),
    {ok, _, [1]} = emqtt:subscribe(Sub, Topic, 1),
    {ok, Pub} = emqtt:start_link(Options),
    {ok, _} = emqtt:connect(Pub),
    {ok, #{reason_code := 0}} = emqtt:publish(Pub, Topic, Payload, 1),
    receive
        {publish, #{topic := Topic, payload := Payload, qos := 1}} -> ok
    after 10000 -> error(mqtt_delivery_timeout)
    end,
    ok = emqtt:disconnect(Pub),
    ok = emqtt:disconnect(Sub).'
emqx stop
rpm -e "$(rpm -qp --queryformat '%{NAME}' /tmp/emqx.rpm)"
test ! -L /usr/bin/emqx
SH
