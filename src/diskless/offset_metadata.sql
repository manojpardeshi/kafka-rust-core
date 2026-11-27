-- Kafka offset metadata is nullable UTF-8 and can contain zero bytes.
ALTER TABLE kafka_diskless.group_offsets
    ALTER COLUMN metadata TYPE bytea USING convert_to(metadata, 'UTF8');
