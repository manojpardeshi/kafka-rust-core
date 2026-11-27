package interop;

import static interop.KafkaInterop.checkAcknowledgment;
import static interop.KafkaInterop.checkOffsets;
import static interop.KafkaInterop.consumeExpected;
import static interop.KafkaInterop.require;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;

final class PitInterop {
    private static final int READY_COUNT = 4;
    private static final int TIMEOUT_SECONDS = 30;
    private static final Duration WRITER_LIMIT = Duration.ofMinutes(2);

    private PitInterop() {}

    static void run(String phase, String bootstrap, TopicPartition partition, Path checkpoint) throws Exception {
        String[] endpoints = bootstrap.split(",", -1);
        switch (phase) {
            case "pit-write" -> {
                require(endpoints.length == 1 && !endpoints[0].isBlank(), "Specify the root endpoint for pit-write");
                write(endpoints[0], partition, checkpoint);
            }
            case "pit-audit" -> {
                require(endpoints.length == 2 && !endpoints[0].isBlank() && !endpoints[1].isBlank()
                                && !endpoints[0].equals(endpoints[1]),
                        "Specify separate root and child endpoints in that order");
                audit(endpoints[0], endpoints[1], partition, checkpoint);
            }
            default -> throw new IllegalArgumentException("Unknown phase " + phase);
        }
    }

    private static void write(String root, TopicPartition partition, Path checkpoint) throws Exception {
        Path ready = sibling(checkpoint, ".ready");
        Path stop = sibling(checkpoint, ".stop");
        require(!Files.exists(checkpoint) && !Files.exists(ready) && !Files.exists(stop),
                "Use a fresh historical fork checkpoint path: " + checkpoint);
        try (var admin = Admin.create(Map.of("bootstrap.servers", root))) {
            admin.createTopics(List.of(new NewTopic(partition.topic(), 1, (short) 1)))
                    .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }

        long end = 0;
        long deadline = System.nanoTime() + WRITER_LIMIT.toNanos();
        var producer = KafkaInterop.producer(root, true);
        try {
            while (!Files.isRegularFile(stop)) {
                require(System.nanoTime() < deadline, "Timed out waiting for writer stop signal " + stop);
                var next = record(partition, end, "root");
                var ack = producer.send(next).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                checkAcknowledgment(ack, partition, end);
                end++;
                System.out.printf("PIT_WRITE_ACKED offset=%d end=%d timestamp=%d%n", ack.offset(), end, next.timestamp());
                if (end == READY_COUNT) {
                    signalReady(ready, end + "\n");
                    System.out.printf("PIT_WRITER_READY end=%d%n", end);
                }
                Thread.sleep(40);
            }
        } finally {
            producer.close(Duration.ZERO);
        }
        require(end >= READY_COUNT, "Writer stopped before the first " + READY_COUNT + " acknowledgments");

        Properties state = new Properties();
        state.setProperty("root", root);
        state.setProperty("topic", partition.topic());
        state.setProperty("end", Long.toString(end));
        try (var output = Files.newOutputStream(checkpoint, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            state.store(output, "Historical fork writer checkpoint");
        }
        System.out.printf("PIT_WRITER_STOPPED end=%d%n", end);
    }

    private static void audit(String root, String child, TopicPartition partition, Path checkpoint) throws Exception {
        Properties state = new Properties();
        try (var input = Files.newInputStream(checkpoint)) {
            state.load(input);
        }
        require(root.equals(state.getProperty("root")), "Root endpoint differs from the writer checkpoint");
        require(partition.topic().equals(state.getProperty("topic")), "Topic differs from the writer checkpoint");
        long rootEnd = Long.parseLong(state.getProperty("end"));
        long cutoff = Long.parseLong(Files.readString(sibling(checkpoint, ".expected")).trim());
        require(cutoff >= READY_COUNT && cutoff < rootEnd,
                "Expected historical cutoff of at least " + READY_COUNT + " and below root end " + rootEnd + ", got " + cutoff);

        verifyRecords(child, partition, cutoff, PitInterop::rootRecord);
        System.out.printf("PIT_CHILD_PREFIX beginning=0 end=%d%n", cutoff);

        try (var producer = KafkaInterop.producer(child, true)) {
            var ack = producer.send(record(partition, cutoff, "child")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            checkAcknowledgment(ack, partition, cutoff);
        }
        verifyRecords(child, partition, cutoff + 1, (topicPartition, offset) ->
                record(topicPartition, offset, offset == cutoff ? "child" : "root"));
        System.out.printf("PIT_CHILD_DIVERGED offset=%d end=%d%n", cutoff, cutoff + 1);

        verifyRecords(root, partition, rootEnd, PitInterop::rootRecord);
        System.out.printf("PIT_ROOT_AUDITED beginning=0 end=%d first_excluded_offset=%d%n", rootEnd, cutoff);
        System.out.println("PASS historical writable fork interoperability");
    }

    private static ProducerRecord<String, byte[]> rootRecord(TopicPartition partition, long offset) {
        return record(partition, offset, "root");
    }

    static ProducerRecord<String, byte[]> record(TopicPartition partition, long offset, String branch) {
        return record(partition, offset, branch, 0);
    }

    static ProducerRecord<String, byte[]> record(TopicPartition partition, long offset, String branch,
                                                 long timestampDelta) {
        // Kafka CreateTime alternates between two past dates, independent of append order and fork time.
        long timestamp = 1_700_000_000_000L - (offset % 2) * TimeUnit.DAYS.toMillis(1) + timestampDelta;
        return new ProducerRecord<>(partition.topic(), partition.partition(), timestamp, "κ-" + branch + "-" + offset,
                ("order-" + branch + "-" + offset).getBytes(StandardCharsets.UTF_8),
                List.of(new RecordHeader("tag", branch.getBytes(StandardCharsets.UTF_8)),
                        new RecordHeader("tag", new byte[] {0, (byte) 0xff}), new RecordHeader("nullable", null)));
    }

    private static void verifyRecords(String endpoint, TopicPartition partition, long end,
                                      BiFunction<TopicPartition, Long, ProducerRecord<String, byte[]>> expected) {
        var partitions = List.of(partition);
        var beginning = Map.of(partition, 0L);
        var expectedEnd = Map.of(partition, end);
        try (var consumer = KafkaInterop.consumer(endpoint, "read_uncommitted")) {
            consumer.assign(partitions);
            checkOffsets(consumer, partitions, beginning, expectedEnd);
            consumeExpected(consumer, partitions, beginning, expectedEnd, expected, record -> {});
            require(consumer.poll(Duration.ofSeconds(1)).isEmpty(),
                    "Fetch at " + endpoint + " returned records past end offset " + end);
        }
    }

    static Path sibling(Path checkpoint, String suffix) {
        return checkpoint.resolveSibling(checkpoint.getFileName() + suffix);
    }

    static void signalReady(Path ready, String contents) throws IOException {
        Path update = Files.createTempFile(ready.getParent(), "pit-ready-", ".tmp");
        try {
            Files.writeString(update, contents);
            Files.move(update, ready, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(update);
        }
    }
}
