-- Include the committed watermarks so each listener can maintain its idle Fetch view.
-- Channels still identify an immutable branch generation. Older listeners treat this
-- payload as a broadcast invalidation.
CREATE OR REPLACE FUNCTION kafka_diskless.notify_fetchers() RETURNS trigger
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
    PERFORM pg_notify('kbr_' || replace(owner::text,'-',''),
        json_build_array(topic, NEW.partition_index, NEW.start_offset, NEW.next_offset)::text);
    RETURN NULL;
END
$$;
