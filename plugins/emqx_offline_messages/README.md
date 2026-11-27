# Offline Messages

This plugin stores messages in an external database and replays them to subscribers.
All backends store matching QoS 1/2 publishes, deliver them in per-topic order, and track
independent progress for each client.

Supported backends:

- [MySQL](MYSQL.md)
- [PostgreSQL](POSTGRESQL.md)
- [Redis](REDIS.md), as a single server, with Sentinel, or as a Redis Cluster

## Configuration

The plugin is configured through the standard EMQX plugin configuration API:

`PUT /api/v5/plugins/<name-vsn>/config`

The defaults are in `priv/config.hocon`. The plugin configuration schema is `priv/config_schema.avsc`.

The backends only persist messages when:

- the publish QoS is greater than `0`
- the topic matches one of the configured `topics` filters

MySQL, PostgreSQL and Redis can run simultaneously.
The plugin rejects a configuration in which the topic filters of two backends overlap.

## Build And Test

Build the plugin from the repository root:

```bash
make
```

Run this plugin's Common Test suite:

```bash
./scripts/ct/run.sh --app plugins/emqx_offline_messages
```

## Database Schema

### MySQL

Use `priv/mysql.sql` or enable `mysql.init_default_schema` to provision the tables at startup.
See [MySQL](MYSQL.md) for requirements and conversion from the legacy tables.

### Redis

Redis needs no schema. The keys are under `omp:*`. See [Redis](REDIS.md).
