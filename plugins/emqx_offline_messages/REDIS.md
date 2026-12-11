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
With `server_name_indication = auto`, a single server is verified by its host name in `servers`.
Sentinel masters and cluster nodes are reached at the addresses that Redis reports, so `auto`
verifies those addresses. Set `server_name_indication` to the name in their certificates, or
include the addresses in the certificates.
Without `cacertfile`, the plugin trusts the CA certificates of the EMQX setting
`node.trusted_certs`, which are the system CA bundle by default.

## Storage

Each topic belongs to a slab of its namespace. In Redis Cluster a namespace has 64 slabs, so that
its topics spread over the masters, and a topic's slab is chosen by the CRC32 of the namespace, a
zero byte and the topic. A single server or a Sentinel master has one slab per namespace, slab
`0`. All keys of a slab share the hash tag `{<namespace>.<slab>}`, with the namespace encoded in
base62. Because the slabs differ, data copied between a Redis Cluster and a single
server or Sentinel deployment is not found by the plugin. Every operation on a topic runs as one Lua script on one
Redis Cluster slot. Scripts are run by their SHA-1 hash and sent again when a node does not
have them.

| Key | Type | Content |
| --- | --- | --- |
| `omp:{<namespace>.<slab>}:meta` | Hash | `id:<topic>` (topic ID) and `next:<topic>` (next offset) of each topic in the slab |
| `omp:{<namespace>.<slab>}:log:<topic>` | Stream | One entry per message, with the entry ID `<offset>-0` |
| `omp:{<namespace>.<slab>}:subs:<topic>` | Hash | Subscription ID of each client |
| `omp:{<namespace>.<slab>}:opts:<topic>` | Hash | Subscription options of each client |
| `omp:{<namespace>.<slab>}:acks:<topic>` | Sorted set | Acknowledged offset of each subscription |
| `omp:{<namespace>.<client ID>}:client` | Hash | Subscription options of each topic of a client, for restore on connect |

Cleanup walks the `meta` hashes of the slabs of the configured namespace, trims the streams and
deletes topics without messages and subscriptions. A topic that is created again gets a new topic
ID and starts at offset 1. Keys of other namespaces are left alone: each deployment cleans its own
namespace, and nothing cleans a namespace that no deployment is configured with any more. Delete
the keys of such a namespace by hand, for example with `SCAN` and the pattern `omp:{<namespace>.*`.

On a single server or a Sentinel master, one script updates the slab and the client hash of a
subscribe or unsubscribe. In Redis Cluster the client hash is in another slot, so subscribe and
unsubscribe write the slab first and the client hash second. A failure between the two writes
leaves a subscription in the slab that restore does not return, and that keeps the topic from
being deleted until the client unsubscribes from it again.

### Rebuilding the client hashes

The slabs hold every subscription with its options. To rebuild the client hashes of a namespace
after a data loss or, in Redis Cluster, a failed write, for each slab of the namespace (`0..63` in Redis Cluster,
`0` otherwise):

1. List the topics of the slab: `HSCAN omp:{<namespace>.<slab>}:meta 0 MATCH id:*`, until the
   cursor returns to `0`. Each field `id:<topic>` names a topic.
2. Read the options of the topic's subscriptions: `HGETALL omp:{<namespace>.<slab>}:opts:<topic>`.
3. For each client ID and options, write
   `HSET omp:{<namespace>.<base62(client ID)>}:client <topic> <options>`.

The plugin does not run this procedure.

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
