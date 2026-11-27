-- PostgreSQL offline message storage, version 1. Run as the schema owner.
BEGIN;
-- Serialize concurrent installs from several nodes. The key is 'ompp' in ASCII.
SELECT pg_advisory_xact_lock(1869443184);

-- Schema version, checked by the plugin at startup.
CREATE TABLE IF NOT EXISTS mqtt_omp_schema (
    version integer PRIMARY KEY CHECK (version = 1)
);
INSERT INTO mqtt_omp_schema VALUES (1) ON CONFLICT DO NOTHING;

-- One row per exact topic with the next offset to allocate.
-- Cleanup deletes the row after its lease deadline when the topic has no messages and no
-- subscriptions. A topic created again gets a new topic ID.
CREATE TABLE IF NOT EXISTS mqtt_omp_topic (
    topic_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace text NOT NULL CHECK (octet_length(namespace) <= 256),
    topic text NOT NULL CHECK (octet_length(topic) BETWEEN 1 AND 2048),
    next_offset bigint NOT NULL DEFAULT 1,
    -- End of the lease, in Unix seconds of the database clock.
    deadline bigint NOT NULL,
    UNIQUE (namespace, topic)
);

-- Stored messages, ordered by msg_offset within a topic.
-- Cleanup reads and deletes primary key ranges only.
CREATE TABLE IF NOT EXISTS mqtt_omp_message (
    topic_id bigint NOT NULL REFERENCES mqtt_omp_topic,
    msg_offset bigint NOT NULL,
    message_id bytea NOT NULL,
    sender text NOT NULL,
    -- Publish QoS, kept for diagnostics. Delivery uses QoS 1.
    qos smallint NOT NULL CHECK (qos BETWEEN 0 AND 2),
    retain boolean NOT NULL,
    payload bytea NOT NULL,
    properties jsonb NOT NULL,
    -- Unix milliseconds
    published_at bigint NOT NULL,
    expires_at bigint,
    PRIMARY KEY (topic_id, msg_offset)
);

-- One row per client and topic with the last acknowledged offset.
-- A subscription created again after an unsubscribe gets a new subscription_id, so a late
-- checkpoint of the old subscription changes nothing.
-- Checkpoints change only unindexed columns, so the free page space lets them run as HOT updates.
CREATE TABLE IF NOT EXISTS mqtt_omp_subscription (
    subscription_id bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    namespace text NOT NULL,
    client_id text NOT NULL,
    topic_id bigint NOT NULL REFERENCES mqtt_omp_topic,
    subopts jsonb NOT NULL,
    ack_offset bigint NOT NULL,
    PRIMARY KEY (namespace, client_id, topic_id)
) WITH (fillfactor = 80);
-- Used by cleanup to find the lowest acknowledged offset of a topic.
CREATE INDEX IF NOT EXISTS mqtt_omp_subscription_topic ON mqtt_omp_subscription (topic_id);

COMMIT;
