package interop;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import static interop.KafkaInterop.require;

final class CompressionInterop {
    private static final List<String> CODECS = List.of("gzip", "snappy", "lz4", "zstd");
    private static final long TIME = 1_700_000_000_000L;
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final int BATCHES = 75;
    private static final int RECORDS_PER_BATCH = 3;

    static void run(String phase, String bootstrap, String topic) throws Exception {
        var partition = new TopicPartition(topic, 0);
        switch (phase) {
            case "codec-write" -> write(bootstrap, partition);
            case "codec-lookup" -> lookup(bootstrap, partition);
            case "codec-audit" -> audit(bootstrap, partition);
            default -> throw new IllegalArgumentException(phase);
        }
    }

    private static void write(String bootstrap, TopicPartition partition) throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(partition.topic(), 1, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
        long offset = 0;
        for (var codec : CODECS) {
            try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", bootstrap,
                    "acks", "all", "enable.idempotence", true, "compression.type", codec,
                    "linger.ms", 10_000), new StringSerializer(), new ByteArraySerializer())) {
                producer.partitionsFor(partition.topic());
                for (int batch = 0; batch < BATCHES; batch++) {
                    var pending = new ArrayList<Future<RecordMetadata>>();
                    for (int i = 0; i < RECORDS_PER_BATCH; i++) {
                        pending.add(producer.send(record(partition, offset + i)));
                    }
                    producer.flush();
                    for (var ack : pending) {
                        KafkaInterop.checkAcknowledgment(ack.get(30, TimeUnit.SECONDS), partition, offset++);
                    }
                }
            }
            System.out.printf("%s acknowledged through offset %d%n", codec, offset - 1);
        }
    }

    private static ProducerRecord<String, byte[]> record(TopicPartition partition, long offset) {
        long batch = offset / RECORDS_PER_BATCH;
        // Even batches beat the immediately following batch. The matching record
        // may also be in the middle of a batch.
        long high = TIME + (batch - 2 * (batch % 2)) * 10;
        long timestamp = high + switch ((int) (offset % RECORDS_PER_BATCH)) {
            case 0 -> -2;
            case 1 -> 0;
            default -> -1;
        };
        return new ProducerRecord<>(partition.topic(), partition.partition(), timestamp,
                "k" + offset, new byte[]{(byte) offset, (byte) (offset >>> 8)});
    }

    private static void lookup(String bootstrap, TopicPartition partition) {
        try (var consumer = KafkaInterop.consumer(bootstrap, "read_uncommitted")) {
            // Hit the middle of batch 230 of 300. A later batch has a lower event time.
            var hit = consumer.offsetsForTimes(Map.of(partition, TIME + 2300), TIMEOUT).get(partition);
            require(hit != null && hit.offset() == 691 && hit.timestamp() == TIME + 2300,
                    "Wrong timestamp hit: " + hit);
            var miss = consumer.offsetsForTimes(Map.of(partition, TIME + 3000), TIMEOUT).get(partition);
            require(miss == null, "Expected a missing timestamp");
            System.out.println("Verified earliest timestamp match at offset 691 and a miss");
        }
    }

    private static void audit(String bootstrap, TopicPartition partition) {
        try (var consumer = KafkaInterop.consumer(bootstrap, "read_uncommitted")) {
            var partitions = List.of(partition);
            consumer.assign(partitions);
            var end = Map.of(partition, (long) CODECS.size() * BATCHES * RECORDS_PER_BATCH);
            KafkaInterop.consumeExpected(consumer, partitions, Map.of(partition, 0L), end,
                    CompressionInterop::record, record -> {});
            System.out.println("Verified all 900 compressed records with stock consumer CRC checks");
        }
    }
}
