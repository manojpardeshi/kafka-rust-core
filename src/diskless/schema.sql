CREATE SCHEMA IF NOT EXISTS kafka_diskless;

CREATE TABLE IF NOT EXISTS kafka_diskless.cluster (
    singleton boolean PRIMARY KEY CHECK (singleton),
    version smallint NOT NULL,
    cluster_id uuid NOT NULL,
    store_identity text NOT NULL
);

-- Each topic in this slice has one partition. Its row is the partition lock.
CREATE TABLE IF NOT EXISTS kafka_diskless.topics (
    id uuid PRIMARY KEY,
    name text NOT NULL UNIQUE,
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0)
);

CREATE TABLE IF NOT EXISTS kafka_diskless.producers (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    epoch smallint NOT NULL DEFAULT 0 CHECK (epoch >= 0)
);

CREATE TABLE IF NOT EXISTS kafka_diskless.batches (
    topic_id uuid NOT NULL REFERENCES kafka_diskless.topics(id),
    base_offset bigint NOT NULL CHECK (base_offset >= 0),
    record_count integer NOT NULL CHECK (record_count > 0),
    object_key text NOT NULL,
    digest bytea NOT NULL CHECK (octet_length(digest) = 32),
    size_bytes integer NOT NULL CHECK (size_bytes > 0),
    producer_id bigint REFERENCES kafka_diskless.producers(id),
    producer_epoch smallint,
    base_sequence integer,
    PRIMARY KEY (topic_id, base_offset),
    CHECK ((producer_id IS NULL AND producer_epoch IS NULL AND base_sequence IS NULL)
        OR (producer_id IS NOT NULL AND producer_epoch IS NOT NULL AND producer_epoch >= 0
            AND base_sequence IS NOT NULL AND base_sequence >= 0))
);

-- The newest five batches per producer and partition are its durable retry window.
CREATE INDEX IF NOT EXISTS batches_producer_history
    ON kafka_diskless.batches (topic_id, producer_id, producer_epoch, base_offset DESC)
    WHERE producer_id IS NOT NULL;

-- One writable topic per child. The immutable parent topic ID pins the root
-- generation. Its partition lock makes fork_offset an exclusive batch boundary.
CREATE TABLE IF NOT EXISTS kafka_diskless.branches (
    name text PRIMARY KEY CHECK (name <> 'prod'),
    cluster_id uuid NOT NULL UNIQUE,
    topic_id uuid NOT NULL UNIQUE,
    parent_topic_id uuid NOT NULL REFERENCES kafka_diskless.topics(id),
    fork_offset bigint NOT NULL CHECK (fork_offset >= 0),
    next_offset bigint NOT NULL CHECK (next_offset >= fork_offset)
);

-- Share the ID allocator with prod, but only the issuing branch accepts a session.
CREATE TABLE IF NOT EXISTS kafka_diskless.branch_producers (
    id bigint PRIMARY KEY DEFAULT nextval(pg_get_serial_sequence('kafka_diskless.producers', 'id')),
    cluster_id uuid NOT NULL REFERENCES kafka_diskless.branches(cluster_id),
    epoch smallint NOT NULL DEFAULT 0 CHECK (epoch >= 0)
);

-- Same immutable manifest and retry indexes as prod. LIKE copies definitions only.
CREATE TABLE IF NOT EXISTS kafka_diskless.branch_batches (
    LIKE kafka_diskless.batches INCLUDING ALL,
    FOREIGN KEY (topic_id) REFERENCES kafka_diskless.branches(topic_id),
    FOREIGN KEY (producer_id) REFERENCES kafka_diskless.branch_producers(id)
);
