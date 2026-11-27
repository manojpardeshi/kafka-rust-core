-- NULL means an older writer published this batch without record timestamps.
-- Keep the lookup usable while mixed-version writers and lazy backfills coexist.
ALTER TABLE kafka_diskless.batches ADD COLUMN max_timestamp bigint;
ALTER TABLE kafka_diskless.branch_batches ADD COLUMN max_timestamp bigint;
CREATE INDEX batches_timestamp ON kafka_diskless.batches
    (partition_id, max_timestamp, base_offset) WHERE max_timestamp IS NOT NULL;
CREATE INDEX branch_batches_timestamp ON kafka_diskless.branch_batches
    (partition_id, max_timestamp, base_offset) WHERE max_timestamp IS NOT NULL;
CREATE INDEX batches_missing_timestamp ON kafka_diskless.batches
    (partition_id, base_offset) WHERE max_timestamp IS NULL;
CREATE INDEX branch_batches_missing_timestamp ON kafka_diskless.branch_batches
    (partition_id, base_offset) WHERE max_timestamp IS NULL;
