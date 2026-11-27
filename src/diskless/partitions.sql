-- Serialize the transfer of live heads with legacy root and child writers.
LOCK TABLE kafka_diskless.topics, kafka_diskless.branch_topics IN ACCESS EXCLUSIVE MODE;
DROP TRIGGER root_checkpoint ON kafka_diskless.topics;

CREATE TABLE kafka_diskless.root_partitions (
    id uuid PRIMARY KEY,
    topic_id uuid NOT NULL REFERENCES kafka_diskless.topics(id),
    partition_index integer NOT NULL CHECK (partition_index >= 0),
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    UNIQUE (topic_id, partition_index)
);

CREATE TABLE kafka_diskless.branch_partitions (
    id uuid PRIMARY KEY,
    topic_id uuid NOT NULL REFERENCES kafka_diskless.branch_topics(topic_id),
    parent_partition_id uuid NOT NULL REFERENCES kafka_diskless.root_partitions(id),
    partition_index integer NOT NULL CHECK (partition_index >= 0),
    fork_offset bigint NOT NULL CHECK (fork_offset >= 0),
    next_offset bigint NOT NULL CHECK (next_offset >= fork_offset),
    UNIQUE (topic_id, partition_index)
);

-- Released topics each had one log. Preserve its UUID so manifests, retry
-- windows and checkpoint rows (including unresolved publication xids) stay in place.
INSERT INTO kafka_diskless.root_partitions (id, topic_id, partition_index, next_offset)
SELECT id, id, 0, next_offset FROM kafka_diskless.topics;
INSERT INTO kafka_diskless.branch_partitions
    (id, topic_id, parent_partition_id, partition_index, fork_offset, next_offset)
SELECT topic_id, topic_id, parent_topic_id, 0, fork_offset, next_offset
FROM kafka_diskless.branch_topics;

ALTER TABLE kafka_diskless.batches RENAME COLUMN topic_id TO partition_id;
ALTER TABLE kafka_diskless.batches
    DROP CONSTRAINT batches_topic_id_fkey,
    ADD FOREIGN KEY (partition_id) REFERENCES kafka_diskless.root_partitions(id);
ALTER TABLE kafka_diskless.root_checkpoints RENAME COLUMN topic_id TO partition_id;
ALTER TABLE kafka_diskless.root_checkpoints
    DROP CONSTRAINT root_checkpoints_topic_id_fkey,
    ADD FOREIGN KEY (partition_id) REFERENCES kafka_diskless.root_partitions(id);
ALTER TABLE kafka_diskless.branch_batches RENAME COLUMN topic_id TO partition_id;
ALTER TABLE kafka_diskless.branch_batches
    DROP CONSTRAINT branch_batches_topic_id_fkey,
    ADD FOREIGN KEY (partition_id) REFERENCES kafka_diskless.branch_partitions(id);

ALTER TABLE kafka_diskless.topics DROP COLUMN next_offset;
ALTER TABLE kafka_diskless.branch_topics DROP COLUMN next_offset, DROP COLUMN fork_offset;

CREATE OR REPLACE FUNCTION kafka_diskless.enqueue_root_checkpoint() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    tracked boolean := current_setting('track_commit_timestamp') = 'on';
BEGIN
    IF TG_OP = 'INSERT' OR NEW.next_offset <> OLD.next_offset THEN
        INSERT INTO kafka_diskless.root_checkpoints
            (partition_id, end_offset, publication_xid, starts_history)
        VALUES (NEW.id, NEW.next_offset, CASE WHEN tracked THEN pg_current_xact_id() END,
                TG_OP = 'INSERT' OR NOT tracked);
    END IF;
    RETURN NULL;
END
$$;
CREATE TRIGGER root_checkpoint AFTER INSERT OR UPDATE OF next_offset ON kafka_diskless.root_partitions
    FOR EACH ROW EXECUTE FUNCTION kafka_diskless.enqueue_root_checkpoint();

-- PostgreSQL only knows the actual publication time *after* the publishing
-- transaction commits. The durable pending row survives a crash in between.
CREATE OR REPLACE FUNCTION kafka_diskless.seal_root_checkpoints(topic uuid, recover_floor boolean)
RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    head bigint;
    previous_time timestamptz;
    pending record;
    observed timestamptz;
    next_xid numeric;
BEGIN
    IF current_setting('track_commit_timestamp') <> 'on' THEN
        RETURN false;
    END IF;
    SELECT next_offset INTO STRICT head FROM kafka_diskless.root_partitions WHERE id = $1 FOR UPDATE;
    SELECT committed_at INTO previous_time FROM kafka_diskless.root_checkpoints
        WHERE partition_id = $1 AND committed_at IS NOT NULL
        ORDER BY committed_at DESC, end_offset DESC LIMIT 1;
    next_xid := pg_snapshot_xmax(pg_current_snapshot())::text::numeric;
    FOR pending IN SELECT end_offset, publication_xid FROM kafka_diskless.root_checkpoints
        WHERE partition_id = $1 AND publication_xid IS NOT NULL ORDER BY end_offset
    LOOP
        IF pending.publication_xid = pg_current_xact_id_if_assigned() THEN
            RAISE EXCEPTION 'cannot seal an uncommitted root publication';
        END IF;
        -- Commit timestamp lookup takes a 32-bit xid. Never mistake a reused
        -- xid from a later epoch for the transaction that published this end.
        observed := CASE WHEN next_xid - pending.publication_xid::text::numeric
                              BETWEEN 1 AND 2147483647
                         THEN pg_xact_commit_timestamp(pending.publication_xid::xid) END;
        UPDATE kafka_diskless.root_checkpoints
           SET committed_at = observed, publication_xid = NULL,
               starts_history = starts_history OR observed IS NULL,
               clock_regressed = coalesce(observed < previous_time, false)
         WHERE partition_id = $1 AND end_offset = pending.end_offset;
        previous_time := greatest(previous_time, observed);
    END LOOP;
    IF recover_floor THEN
        -- Establish a new lower bound for an idle partition after enabling tracking
        -- or losing an unresolved xid. The caller seals this transaction too.
        UPDATE kafka_diskless.root_checkpoints
           SET publication_xid = pg_current_xact_id(), starts_history = true
         WHERE partition_id = $1 AND end_offset = head
           AND publication_xid IS NULL AND committed_at IS NULL;
        RETURN FOUND;
    END IF;
    RETURN false;
END
$$;
