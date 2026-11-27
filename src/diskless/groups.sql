-- The immutable branch cluster UUID scopes identical user-facing group names.
CREATE TABLE kafka_diskless.group_membership (
    cluster_id uuid NOT NULL,
    group_id text NOT NULL,
    state text NOT NULL,
    PRIMARY KEY (cluster_id, group_id)
);

CREATE TABLE kafka_diskless.group_offsets (
    cluster_id uuid NOT NULL,
    group_id text NOT NULL,
    partition_id uuid NOT NULL,
    committed_offset bigint NOT NULL CHECK (committed_offset >= 0),
    leader_epoch integer NOT NULL,
    metadata text,
    PRIMARY KEY (cluster_id, group_id, partition_id)
);
-- A current-head fork copies positions for its selected parent partitions.
CREATE INDEX group_offsets_by_partition ON kafka_diskless.group_offsets (partition_id);
