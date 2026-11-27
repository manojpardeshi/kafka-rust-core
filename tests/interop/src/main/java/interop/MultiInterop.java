package interop;

import static interop.KafkaInterop.checkAcknowledgment;
import static interop.KafkaInterop.checkOffsets;
import static interop.KafkaInterop.consumeExpected;
import static interop.KafkaInterop.require;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;

final class MultiInterop {
    private static final int READY_COUNT = 4;
    private static final int TIMEOUT_SECONDS = 30;
    private static final Duration WRITER_LIMIT = Duration.ofMinutes(2);

    private MultiInterop() {}

    static void run(String phase, String bootstrap, String prefix, Path checkpoint) throws Exception {
        String[] endpoints = bootstrap.split(",", -1);
        String purpose = phase.equals("multi-write") ? "two separate root endpoints" : "separate root and child endpoints in that order";
        require(endpoints.length == 2 && !endpoints[0].isBlank() && !endpoints[1].isBlank()
                        && !endpoints[0].equals(endpoints[1]), "Specify " + purpose);
        var a = new TopicPartition(prefix + "-a", 0);
        var b = new TopicPartition(prefix + "-b", 0);
        var empty = new TopicPartition(prefix + "-empty", 0);
        var control = new TopicPartition(prefix + "-control", 0);
        switch (phase) {
            case "multi-write" -> write(endpoints[0], endpoints[1], prefix, checkpoint, a, b, empty, control);
            case "multi-audit" -> audit(endpoints[0], endpoints[1], prefix, checkpoint, a, b, empty, control);
            default -> throw new IllegalArgumentException("Unknown phase " + phase);
        }
    }

    private static void write(String rootA, String rootB, String prefix, Path checkpoint,
                              TopicPartition a, TopicPartition b, TopicPartition empty, TopicPartition control) throws Exception {
        Path ready = sibling(checkpoint, ".ready");
        Path stop = sibling(checkpoint, ".stop");
        require(!Files.exists(checkpoint) && !Files.exists(ready) && !Files.exists(stop),
                "Use a fresh checkpoint path: " + checkpoint);
        var topics = List.of(a, b, empty, control).stream().map(p -> new NewTopic(p.topic(), 1, (short) 1)).toList();
        try (var admin = Admin.create(Map.of("bootstrap.servers", rootA))) {
            admin.createTopics(topics).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }

        try (var producer = KafkaInterop.producer(rootA, true)) {
            var ack = producer.send(record(control, 0, "root")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            checkAcknowledgment(ack, control, 0);
        }

        long deadline = System.nanoTime() + WRITER_LIMIT.toNanos();
        long endA;
        long endB;
        var executor = Executors.newFixedThreadPool(2);
        try {
            var readyA = new CompletableFuture<Long>();
            var readyB = new CompletableFuture<Long>();
            var writerA = executor.submit(() -> writeTopic(rootA, a, stop, deadline, 40, readyA));
            var writerB = executor.submit(() -> writeTopic(rootB, b, stop, deadline, 95, readyB));
            long acknowledgedA = readyA.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            long acknowledgedB = readyB.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            signalReady(ready, a.topic() + "\t" + acknowledgedA + "\n" + b.topic() + "\t" + acknowledgedB
                    + "\n" + empty.topic() + "\t0\n");
            System.out.printf("MULTI_WRITER_READY %s=%d %s=%d %s=0%n",
                    a.topic(), acknowledgedA, b.topic(), acknowledgedB, empty.topic());
            endA = writerA.get();
            endB = writerB.get();
        } finally {
            executor.shutdownNow();
        }

        Properties state = new Properties();
        state.setProperty("root", rootA);
        state.setProperty("prefix", prefix);
        Map.of(a, endA, b, endB, empty, 0L, control, 1L).forEach((partition, end) -> {
            state.setProperty("end." + partition.topic(), Long.toString(end));
            System.out.printf("MULTI_WRITER_STOPPED topic=%s end=%d%n", partition.topic(), end);
        });
        try (var output = Files.newOutputStream(checkpoint, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            state.store(output, "Historical multi-topic fork writer checkpoint");
        }
    }

    private static long writeTopic(String root, TopicPartition partition, Path stop, long deadline, long pauseMillis,
                                   CompletableFuture<Long> ready) throws Exception {
        long end = 0;
        var producer = KafkaInterop.producer(root, true);
        try {
            while (!Files.isRegularFile(stop)) {
                require(System.nanoTime() < deadline, "Timed out waiting for writer stop signal " + stop);
                var next = record(partition, end, "root");
                var ack = producer.send(next).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                checkAcknowledgment(ack, partition, end);
                end++;
                System.out.printf("MULTI_WRITE_ACKED topic=%s offset=%d end=%d timestamp=%d%n",
                        partition.topic(), ack.offset(), end, next.timestamp());
                if (end == READY_COUNT) {
                    ready.complete(end);
                }
                Thread.sleep(pauseMillis);
            }
            require(end >= READY_COUNT, "Writer stopped before sending " + READY_COUNT + " records on " + partition);
            return end;
        } catch (Exception | AssertionError failure) {
            ready.completeExceptionally(failure);
            throw failure;
        } finally {
            producer.close(Duration.ZERO);
        }
    }

    private static void audit(String root, String child, String prefix, Path checkpoint, TopicPartition a,
                              TopicPartition b, TopicPartition empty, TopicPartition control) throws Exception {
        var selected = List.of(a, b, empty);
        var rootPartitions = List.of(a, b, empty, control);
        Properties state = new Properties();
        try (var input = Files.newInputStream(checkpoint)) {
            state.load(input);
        }
        require(root.equals(state.getProperty("root")), "Root endpoint differs from the writer checkpoint");
        require(prefix.equals(state.getProperty("prefix")), "Topic prefix differs from the writer checkpoint");
        var rootEnds = new HashMap<TopicPartition, Long>();
        for (var partition : rootPartitions) {
            rootEnds.put(partition, Long.parseLong(state.getProperty("end." + partition.topic())));
        }
        var cutoffs = readCutoffs(sibling(checkpoint, ".expected"), selected);
        require(cutoffs.get(empty) == 0 && rootEnds.get(empty) == 0, "The empty topic must have end 0 at fork and stop");
        require(rootEnds.get(control) == 1, "The unselected topic must have end 1 at stop");
        for (var partition : List.of(a, b)) {
            long cutoff = cutoffs.get(partition);
            long rootEnd = rootEnds.get(partition);
            require(cutoff >= READY_COUNT && cutoff < rootEnd,
                    "Expected at least " + READY_COUNT + " inherited records and root progress on " + partition
                            + ", got cutoff " + cutoff + " and root end " + rootEnd);
        }

        verifyTopics(child, selected);
        verifyRecords(child, selected, cutoffs, Map.of());
        verifyRecords(root, rootPartitions, rootEnds, Map.of());
        for (var partition : selected) {
            System.out.printf("MULTI_CHILD_PREFIX topic=%s beginning=0 end=%d%n", partition.topic(), cutoffs.get(partition));
        }

        var childEnds = new HashMap<TopicPartition, Long>();
        try (var producer = KafkaInterop.producer(child, true)) {
            for (var partition : selected) {
                long cutoff = cutoffs.get(partition);
                var ack = producer.send(record(partition, cutoff, "child")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                checkAcknowledgment(ack, partition, cutoff);
                childEnds.put(partition, cutoff + 1);
            }
        }
        verifyRecords(child, selected, childEnds, cutoffs);
        verifyRecords(root, rootPartitions, rootEnds, Map.of());
        for (var partition : selected) {
            System.out.printf("MULTI_CHILD_DIVERGED topic=%s offset=%d end=%d%n",
                    partition.topic(), cutoffs.get(partition), childEnds.get(partition));
        }
        for (var partition : rootPartitions) {
            System.out.printf("MULTI_ROOT_AUDITED topic=%s beginning=0 end=%d%n", partition.topic(), rootEnds.get(partition));
        }
        System.out.println("PASS historical multi-topic writable fork interoperability");
    }

    private static Map<TopicPartition, Long> readCutoffs(Path path, List<TopicPartition> partitions) throws Exception {
        var cutoffs = new HashMap<TopicPartition, Long>();
        for (String line : Files.readAllLines(path)) {
            String[] fields = line.split("\t", -1);
            require(fields.length == 2, "Expected a tab-separated topic and exclusive end in " + path + ": " + line);
            var partition = new TopicPartition(fields[0], 0);
            require(partitions.contains(partition), "Unexpected topic in " + path + ": " + fields[0]);
            require(cutoffs.putIfAbsent(partition, Long.parseLong(fields[1])) == null,
                    "Duplicate topic in " + path + ": " + fields[0]);
        }
        require(cutoffs.size() == partitions.size(), "Expected one cutoff per selected topic in " + path);
        return cutoffs;
    }

    private static void verifyTopics(String endpoint, List<TopicPartition> partitions) throws Exception {
        var expected = partitions.stream().map(TopicPartition::topic).collect(Collectors.toSet());
        try (var admin = Admin.create(Map.of("bootstrap.servers", endpoint))) {
            Set<String> actual = admin.listTopics(new ListTopicsOptions().listInternal(true)).names()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            require(expected.equals(actual), "Expected child topics " + expected + ", got " + actual);
            var topics = admin.describeTopics(expected).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            for (var topic : topics.values()) {
                var ids = topic.partitions().stream().map(info -> info.partition()).toList();
                require(ids.equals(List.of(0)), "Expected only partition 0 for " + topic.name() + ", got " + ids);
            }
        }
    }

    private static void verifyRecords(String endpoint, List<TopicPartition> partitions, Map<TopicPartition, Long> ends,
                                      Map<TopicPartition, Long> childRecords) {
        var beginning = partitions.stream().collect(Collectors.toMap(p -> p, p -> 0L));
        try (var consumer = KafkaInterop.consumer(endpoint, "read_uncommitted")) {
            consumer.assign(partitions);
            checkOffsets(consumer, partitions, beginning, ends);
            consumeExpected(consumer, partitions, beginning, ends, (partition, offset) ->
                    record(partition, offset, offset.equals(childRecords.get(partition)) ? "child" : "root"), record -> {});
            require(consumer.poll(Duration.ofSeconds(1)).isEmpty(),
                    "Fetch at " + endpoint + " returned records past expected ends " + ends);
        }
    }

    private static ProducerRecord<String, byte[]> record(TopicPartition partition, long offset, String branch) {
        return PitInterop.record(partition, offset, branch + "-" + partition.topic());
    }

    private static Path sibling(Path checkpoint, String suffix) {
        return checkpoint.resolveSibling(checkpoint.getFileName() + suffix);
    }

    private static void signalReady(Path ready, String counts) throws Exception {
        Path update = Files.createTempFile(ready.getParent(), "multi-ready-", ".tmp");
        try {
            Files.writeString(update, counts);
            Files.move(update, ready, StandardCopyOption.ATOMIC_MOVE);
        } finally {
            Files.deleteIfExists(update);
        }
    }
}
