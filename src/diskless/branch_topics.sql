-- Capture every legacy head under the same partition lock used by writers.
-- Keep the original cluster table so producer sessions retain their owner.
LOCK TABLE kafka_diskless.branches IN ACCESS EXCLUSIVE MODE;

CREATE TABLE kafka_diskless.branch_topics (
    cluster_id uuid NOT NULL REFERENCES kafka_diskless.branches(cluster_id),
    topic_id uuid PRIMARY KEY,
    parent_topic_id uuid NOT NULL REFERENCES kafka_diskless.topics(id),
    fork_offset bigint NOT NULL CHECK (fork_offset >= 0),
    next_offset bigint NOT NULL CHECK (next_offset >= fork_offset),
    UNIQUE (cluster_id, parent_topic_id)
);

INSERT INTO kafka_diskless.branch_topics
    (cluster_id, topic_id, parent_topic_id, fork_offset, next_offset)
SELECT cluster_id, topic_id, parent_topic_id, fork_offset, next_offset
FROM kafka_diskless.branches;

ALTER TABLE kafka_diskless.branch_batches
    DROP CONSTRAINT branch_batches_topic_id_fkey,
    ADD FOREIGN KEY (topic_id) REFERENCES kafka_diskless.branch_topics(topic_id);

ALTER TABLE kafka_diskless.branches
    DROP COLUMN topic_id,
    DROP COLUMN parent_topic_id,
    DROP COLUMN fork_offset,
    DROP COLUMN next_offset;
