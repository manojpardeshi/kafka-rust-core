-- Logical starts always lie at whole-batch boundaries. Keep historical manifest
-- metadata for idempotent retries even after its payload becomes unreachable.
ALTER TABLE kafka_diskless.root_partitions
    ADD COLUMN start_offset bigint NOT NULL DEFAULT 0 CHECK (start_offset BETWEEN 0 AND next_offset);
ALTER TABLE kafka_diskless.branch_partitions
    ADD COLUMN start_offset bigint NOT NULL DEFAULT 0 CHECK (start_offset BETWEEN 0 AND next_offset);
ALTER TABLE kafka_diskless.batches
    ADD COLUMN object_offset bigint NOT NULL DEFAULT 0 CHECK (object_offset >= 0);
ALTER TABLE kafka_diskless.branch_batches
    ADD COLUMN object_offset bigint NOT NULL DEFAULT 0 CHECK (object_offset >= 0);
CREATE INDEX batches_by_object ON kafka_diskless.batches(object_key);
CREATE INDEX branch_batches_by_object ON kafka_diskless.branch_batches(object_key);
CREATE INDEX branches_by_parent ON kafka_diskless.branch_partitions(parent_partition_id);

-- Persist ownership after branch deletion so legacy orphan discovery remains
-- confined to known UUID prefixes in a potentially shared container.
CREATE TABLE kafka_diskless.object_owners (id uuid PRIMARY KEY);
INSERT INTO kafka_diskless.object_owners SELECT cluster_id FROM kafka_diskless.cluster
    UNION SELECT cluster_id FROM kafka_diskless.branches;
CREATE FUNCTION kafka_diskless.register_object_owner() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO kafka_diskless.object_owners VALUES (NEW.cluster_id);
    RETURN NEW;
END
$$;
CREATE TRIGGER register_root_owner AFTER INSERT ON kafka_diskless.cluster
    FOR EACH ROW EXECUTE FUNCTION kafka_diskless.register_object_owner();
CREATE TRIGGER register_branch_owner AFTER INSERT ON kafka_diskless.branches
    FOR EACH ROW EXECUTE FUNCTION kafka_diskless.register_object_owner();

CREATE TABLE kafka_diskless.object_inventory (
    object_key text PRIMARY KEY,
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    deleted boolean NOT NULL DEFAULT false
);
INSERT INTO kafka_diskless.object_inventory(object_key)
    SELECT object_key FROM kafka_diskless.batches UNION SELECT object_key FROM kafka_diskless.branch_batches;
-- A deletion tombstone fences a publisher whose PostgreSQL lock session was
-- lost while Azure was still servicing its PUT, including older clients.
CREATE FUNCTION kafka_diskless.check_object_publication() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO kafka_diskless.object_inventory(object_key) VALUES (NEW.object_key)
        ON CONFLICT DO NOTHING;
    IF (SELECT deleted FROM kafka_diskless.object_inventory WHERE object_key=NEW.object_key FOR SHARE) THEN
        RAISE EXCEPTION 'object was collected';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER check_root_object BEFORE INSERT ON kafka_diskless.batches
    FOR EACH ROW EXECUTE FUNCTION kafka_diskless.check_object_publication();
CREATE TRIGGER check_child_object BEFORE INSERT ON kafka_diskless.branch_batches
    FOR EACH ROW EXECUTE FUNCTION kafka_diskless.check_object_publication();
CREATE VIEW kafka_diskless.reachable_objects AS
    SELECT b.object_key FROM kafka_diskless.batches b
    JOIN kafka_diskless.root_partitions p ON p.id=b.partition_id
    WHERE b.base_offset >= p.start_offset OR EXISTS (
        SELECT FROM kafka_diskless.branch_partitions child WHERE child.parent_partition_id=p.id
          AND b.base_offset >= child.start_offset AND b.base_offset < child.fork_offset)
    UNION ALL
    SELECT b.object_key FROM kafka_diskless.branch_batches b
    JOIN kafka_diskless.branch_partitions p ON p.id=b.partition_id
    WHERE b.base_offset >= p.start_offset;
