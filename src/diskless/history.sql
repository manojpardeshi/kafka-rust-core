-- Installed once under the schema advisory lock. CREATE TRIGGER excludes writers
-- until the legacy heads and this migration commit together.
CREATE TABLE kafka_diskless.root_checkpoints (
    topic_id uuid NOT NULL REFERENCES kafka_diskless.topics(id),
    end_offset bigint NOT NULL CHECK (end_offset >= 0),
    publication_xid xid8,
    committed_at timestamptz,
    starts_history boolean NOT NULL DEFAULT false,
    clock_regressed boolean NOT NULL DEFAULT false,
    PRIMARY KEY (topic_id, end_offset),
    CHECK (publication_xid IS NULL OR committed_at IS NULL)
);
CREATE INDEX root_checkpoints_by_time ON kafka_diskless.root_checkpoints
    (topic_id, committed_at DESC, end_offset DESC) WHERE committed_at IS NOT NULL;
CREATE INDEX root_checkpoints_pending ON kafka_diskless.root_checkpoints
    (topic_id, end_offset) WHERE publication_xid IS NOT NULL;
CREATE INDEX root_checkpoints_floors ON kafka_diskless.root_checkpoints
    (topic_id, end_offset DESC) WHERE starts_history;
CREATE INDEX root_checkpoints_regressions ON kafka_diskless.root_checkpoints
    (topic_id) WHERE clock_regressed;
CREATE INDEX root_checkpoints_missing ON kafka_diskless.root_checkpoints
    (topic_id, end_offset) WHERE publication_xid IS NULL AND committed_at IS NULL;

CREATE FUNCTION kafka_diskless.enqueue_root_checkpoint() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    tracked boolean := current_setting('track_commit_timestamp') = 'on';
BEGIN
    IF TG_OP = 'INSERT' OR NEW.next_offset <> OLD.next_offset THEN
        INSERT INTO kafka_diskless.root_checkpoints
            (topic_id, end_offset, publication_xid, starts_history)
        VALUES (NEW.id, NEW.next_offset, CASE WHEN tracked THEN pg_current_xact_id() END,
                TG_OP = 'INSERT' OR NOT tracked);
    END IF;
    RETURN NULL;
END
$$;
CREATE TRIGGER root_checkpoint AFTER INSERT OR UPDATE OF next_offset ON kafka_diskless.topics
    FOR EACH ROW EXECUTE FUNCTION kafka_diskless.enqueue_root_checkpoint();

INSERT INTO kafka_diskless.root_checkpoints (topic_id, end_offset, publication_xid, starts_history)
SELECT id, next_offset,
       CASE WHEN current_setting('track_commit_timestamp') = 'on' THEN pg_current_xact_id() END,
       true
FROM kafka_diskless.topics;

-- PostgreSQL only knows the actual publication time *after* the publishing
-- transaction commits. The durable pending row survives a crash in between.
CREATE FUNCTION kafka_diskless.seal_root_checkpoints(topic uuid, recover_floor boolean)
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
    SELECT next_offset INTO STRICT head FROM kafka_diskless.topics WHERE id = topic FOR UPDATE;
    SELECT committed_at INTO previous_time FROM kafka_diskless.root_checkpoints
        WHERE topic_id = topic AND committed_at IS NOT NULL
        ORDER BY committed_at DESC, end_offset DESC LIMIT 1;
    next_xid := pg_snapshot_xmax(pg_current_snapshot())::text::numeric;
    FOR pending IN SELECT end_offset, publication_xid FROM kafka_diskless.root_checkpoints
        WHERE topic_id = topic AND publication_xid IS NOT NULL ORDER BY end_offset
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
         WHERE topic_id = topic AND end_offset = pending.end_offset;
        previous_time := greatest(previous_time, observed);
    END LOOP;
    IF recover_floor THEN
        -- Establish a new lower bound for an idle topic after enabling tracking
        -- or losing an unresolved xid. The caller seals this transaction too.
        UPDATE kafka_diskless.root_checkpoints
           SET publication_xid = pg_current_xact_id(), starts_history = true
         WHERE topic_id = topic AND end_offset = head
           AND publication_xid IS NULL AND committed_at IS NULL;
        RETURN FOUND;
    END IF;
    RETURN false;
END
$$;
