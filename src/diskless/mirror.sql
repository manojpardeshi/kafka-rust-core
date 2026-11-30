-- Source identity is installed in the same transaction as the root partitions.
-- A pre-existing ordinary topic is never converted into a mirror.
ALTER TABLE kafka_diskless.topics
    ADD COLUMN source_cluster_id text,
    ADD COLUMN source_topic_id uuid,
    ADD CHECK ((source_cluster_id IS NULL) = (source_topic_id IS NULL));

-- Source producer IDs live in the raw batch. They do not identify producer
-- sessions on this broker. The source leader epoch survives even payload GC.
ALTER TABLE kafka_diskless.batches ADD COLUMN source_leader_epoch integer
    CHECK (source_leader_epoch IS NULL OR (source_leader_epoch >= 0 AND producer_id IS NULL));

-- Also fence ordinary Produce from an already-running pre-mirror broker.
CREATE FUNCTION kafka_diskless.check_mirror_writer() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    mirrored boolean;
BEGIN
    SELECT t.source_topic_id IS NOT NULL INTO STRICT mirrored
        FROM kafka_diskless.root_partitions p JOIN kafka_diskless.topics t ON t.id=p.topic_id
        WHERE p.id=NEW.partition_id;
    IF mirrored <> (NEW.source_leader_epoch IS NOT NULL) THEN
        RAISE EXCEPTION 'writer does not own this root partition';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER check_mirror_writer BEFORE INSERT ON kafka_diskless.batches
    FOR EACH ROW EXECUTE FUNCTION kafka_diskless.check_mirror_writer();
