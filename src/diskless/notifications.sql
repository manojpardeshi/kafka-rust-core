-- NOTIFY is delivered on commit, so awakened consumers can immediately see the new head.
CREATE FUNCTION kafka_diskless.notify_fetchers() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE
    owner uuid;
    topic text;
BEGIN
    IF TG_TABLE_NAME='root_partitions' THEN
        SELECT cluster_id INTO owner FROM kafka_diskless.cluster WHERE singleton;
        SELECT name INTO topic FROM kafka_diskless.topics WHERE id=NEW.topic_id;
    ELSE
        SELECT bt.cluster_id,t.name INTO owner,topic FROM kafka_diskless.branch_topics bt
        JOIN kafka_diskless.topics t ON t.id=bt.parent_topic_id WHERE bt.topic_id=NEW.topic_id;
    END IF;
    PERFORM pg_notify('kbr_' || replace(owner::text,'-',''), json_build_array(topic, NEW.partition_index)::text);
    RETURN NULL;
END
$$;
CREATE TRIGGER fetch_change AFTER UPDATE OF next_offset, start_offset ON kafka_diskless.root_partitions
FOR EACH ROW EXECUTE FUNCTION kafka_diskless.notify_fetchers();
CREATE TRIGGER fetch_change AFTER UPDATE OF next_offset, start_offset ON kafka_diskless.branch_partitions
FOR EACH ROW EXECUTE FUNCTION kafka_diskless.notify_fetchers();
CREATE FUNCTION kafka_diskless.notify_deleted_branch() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    PERFORM pg_notify('kbr_' || replace(OLD.cluster_id::text,'-',''),'null');
    RETURN NULL;
END
$$;
CREATE TRIGGER branch_deleted AFTER DELETE ON kafka_diskless.branches
FOR EACH ROW EXECUTE FUNCTION kafka_diskless.notify_deleted_branch();
