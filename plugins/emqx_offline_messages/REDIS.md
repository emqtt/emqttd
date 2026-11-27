# Redis backend

The Redis backend uses the same delivery runtime as PostgreSQL and MySQL.
It stores QoS 1/2 publishes and delivers them at QoS 1 in per-topic offset order.
Each subscriber has independent progress. An acknowledgement does not delete another subscriber's messages.
See [PostgreSQL](POSTGRESQL.md) for the shared subscription, replay, batching and retention semantics.

## Requirements

- EMQX 7.0 or later on every node.
- Redis 6.2 or later, as a single server, with Sentinel, or as a Redis Cluster.
- The same plugin version, namespace and topic configuration on all nodes serving those topics.
- Topic names of at most 2048 bytes.

## Setup

Redis needs no schema. `init_default_schema` has no effect.

```hocon
redis {
    enable = true
    redis_type = single
    servers = "redis.example.net:6379"
    password = "secret"
    namespace = "production"
    topics = ["redis-offline/#"]
    ssl { enable = true, verify = verify_peer, cacertfile = "/certs/ca.pem" }
}
```

Connection settings are `redis_type`, `servers`, `database`, `username`, `password`, `ssl` and
`query_timeout`.

- `redis_type = single`: `servers` is one `host:port`.
- `redis_type = sentinel`: `servers` lists the Sentinel servers, and `sentinel` names the master.
  `sentinel_username` and `sentinel_password` authenticate to the Sentinel servers.
- `redis_type = cluster`: `servers` lists some of the cluster nodes. `database` is not used.

Delivery settings match PostgreSQL: `namespace`, `topics`, `async_batched`, `max_topic_length`,
`new_subscription_start`, `writer`, `read`, `checkpoint` and `retention`.

Every worker of the three connection pools (`message_publish_pool_size`, `message_read_pool_size`
and `subscription_meta_pool_size`) and the cleanup job opens its own connection. With Redis
Cluster, each of them opens one connection to every master.

TLS verifies the server certificate by default: `verify = verify_peer`.
With `server_name_indication = auto`, each connection verifies the host name it connects to.
Set `cacertfile`, or configure `node.trusted_certs`.

## Storage

All keys of one topic share the hash tag `{<namespace>.<topic>}`, where both names are encoded in
base62. Every operation on a topic runs as one Lua script on one Redis Cluster slot.

| Key | Type | Content |
| --- | --- | --- |
| `omp:{<namespace>.<topic>}:meta` | Hash | Topic ID and next offset |
| `omp:{<namespace>.<topic>}:log` | Stream | One entry per message, with the entry ID `<offset>-0` |
| `omp:{<namespace>.<topic>}:subs` | Hash | Subscription ID of each client |
| `omp:{<namespace>.<topic>}:acks` | Sorted set | Acknowledged offset of each subscription |
| `omp:{<namespace>.<client ID>}:client` | Hash | Subscribed topics and options of a client |
| `omp:{<namespace>}:topics` | Sorted set | Topics of the namespace, for cleanup |

Subscribe and unsubscribe write the topic keys and the client key in two steps. Cleanup lists
the topics of the namespace, trims their streams and deletes topics without messages and
subscriptions. A topic that is created again gets a new topic ID and starts at offset 1.

## Failures

Redis acknowledges a write when it reaches the memory of the primary. Replication is
asynchronous, so a failover can lose acknowledged messages, also with `async_batched = false`.
Configure Redis persistence and replication for the durability that you need.

A failed command fails the operation. This includes the redirections and errors of a Redis
Cluster during resharding or failover, for example `ASK`, `TRYAGAIN` and `CLUSTERDOWN`.
The publisher receives an error acknowledgement, and readers retry their reads.
A batch that fails in the middle, for example when Redis runs out of memory, keeps the messages
that it wrote. The offsets of the missing messages stay unused, and readers skip them.

## Upgrade from plugin versions before 3.0.0

Version 3.0.0 is a major upgrade. Stop the old plugin version on all nodes before you start
version 3.0.0. Do not run both versions in one cluster.

The new backend uses new `omp:*` keys. It does not read the `mqtt:msg:*` and `mqtt:sub:*` keys
of earlier versions, and it does not delete them. There is no conversion.
Version 3.0.0 starts with its default configuration. Configure it again.
The `pool_size`, `message_key_prefix`, `subscription_key_prefix`, `message_ttl`, `batch_size`
and `batch_time` settings no longer exist. Use the connection pool, `writer` and `retention`
settings instead.

Subscription behavior changes for Redis-managed topics as for MySQL. See [MySQL](MYSQL.md).
