## 3.0.0

- Add PostgreSQL storage. It stores QoS 1/2 publishes, delivers them at QoS 1 in per-topic order,
  and tracks independent progress for each subscriber. QoS 0 uses regular broker dispatch.
- Use the same storage and delivery model for MySQL and Redis: independent subscriber progress,
  ordered replay, optional asynchronous batching and retention.
- Redis supports single servers, Sentinel and Redis Cluster with the new model.
- Replace custom MySQL queries with a fixed schema. Provide schema installation and legacy conversion SQL files.
- Allow PostgreSQL, MySQL and Redis to run simultaneously. Reject a configuration in which the
  topic filters of two backends overlap.
- Accept wildcard subscriptions over managed topics at any QoS. They are stored and restored
  on connect, and they receive live messages without replay.
- Replace MySQL `pool_size`, `batch_size` and `batch_time` with separate connection pool and writer settings.
- Add counters that show how messages reach subscribers: live copies delivered, buffered and
  dropped, and page reads from storage.

Breaking changes:

- Upgrade from earlier versions requires a full stop. Stop the old version on all nodes, then
  configure and start 3.0.0. The old configuration is not used.
- MySQL uses new `mqtt_omp_*` tables. Run `priv/mysql-convert-legacy.sql` to convert data from
  the default `mqtt_msg` and `mqtt_sub` tables.
- MySQL replaces `server` with separate `host` and `port` settings.
- MySQL no longer accepts custom SQL settings.
- A MySQL acknowledgement advances the progress of one subscriber instead of deleting the message.
- Authorization denies exact-topic subscriptions to MySQL-managed topics with QoS other than 1,
  and subscriptions with client IDs longer than 2048 bytes. With a durable session, a message
  counts as acknowledged when it is sent to the client. Exact-topic
  subscriptions receive messages at QoS 1. Wildcard subscriptions receive live messages only.
- MySQL requires MySQL 8.0 or MariaDB 10.6 or later.
- MySQL TLS verifies the server certificate and host name by default. Without `cacertfile`, it
  trusts the CA certificates of `node.trusted_certs`, which are the system CA bundle by default.
- Redis uses new `omp:*` keys and does not read the `mqtt:msg:*` and `mqtt:sub:*` keys of earlier
  versions. There is no conversion.
- Redis replaces `pool_size`, `message_key_prefix`, `subscription_key_prefix`, `message_ttl`,
  `batch_size` and `batch_time` with the connection pool, writer and retention settings.
- A Redis acknowledgement advances the progress of one subscriber instead of deleting the message.
  Authorization applies the same subscription rules as for MySQL, without the client ID limit.
- Redis requires Redis 6.2 or later. Redis TLS verifies the server certificate by default, with
  the same CA certificates as MySQL.

## 2.0.0

- Add the `emqx_offline_messages` plugin to the monorepo.
