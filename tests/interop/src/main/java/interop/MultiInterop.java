package interop;

import static interop.KafkaInterop.checkAcknowledgment;
import static interop.KafkaInterop.checkOffsets;
import static interop.KafkaInterop.consumeExpected;
import static interop.KafkaInterop.require;
import static interop.PitInterop.sibling;
import static interop.PitInterop.signalReady;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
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

    private record Fixture(boolean partitioned, TopicPartition writerA, TopicPartition writerB,
                           List<TopicPartition> selected, Map<TopicPartition, Long> fixedEnds,
                           TopicPartition control) {
        static Fixture create(String prefix, boolean partitioned) {
            var a = new TopicPartition(prefix + "-a", 0);
            var b = new TopicPartition(prefix + "-b", 0);
            var control = new TopicPartition(prefix + "-control", 0);
            if (partitioned) {
                var a1 = new TopicPartition(a.topic(), 1);
                var a2 = new TopicPartition(a.topic(), 2);
                var b1 = new TopicPartition(b.topic(), 1);
                return new Fixture(true, a, a1, List.of(a, a1, a2, b, b1),
                        Map.of(a2, 0L, b, 0L, b1, 1L, control, 1L), control);
            }
            var empty = new TopicPartition(prefix + "-empty", 0);
            return new Fixture(false, a, b, List.of(a, b, empty), Map.of(empty, 0L, control, 1L), control);
        }

        List<TopicPartition> rootPartitions() {
            var partitions = new ArrayList<>(selected);
            partitions.add(control);
            return partitions;
        }

        String logPrefix() {
            return partitioned ? "PARTITIONS" : "MULTI";
        }

        String logPartition(TopicPartition partition) {
            return "topic=" + partition.topic() + (partitioned ? " partition=" + partition.partition() : "");
        }

        String checkpointKey(TopicPartition partition) {
            return "end." + partition.topic() + (partitioned ? "." + partition.partition() : "");
        }

        String cutoffLine(TopicPartition partition, long end) {
            return partition.topic() + (partitioned ? "\t" + partition.partition() : "") + "\t" + end + "\n";
        }

        ProducerRecord<String, byte[]> record(TopicPartition partition, long offset, String branch) {
            if (partitioned) {
                // Reserve separate timestamp ranges for the three topics in this fixture.
                long topicMillis = partition.topic().equals(writerA.topic()) ? 0 : 10;
                if (partition.equals(control)) {
                    topicMillis = 20;
                }
                long timestampDelta = topicMillis + 2L * partition.partition() + (branch.equals("child") ? 1 : 0);
                return PitInterop.record(partition, offset, branch + "-" + partition, timestampDelta);
            }
            return PitInterop.record(partition, offset, branch + "-" + partition.topic());
        }
    }

    static void run(String phase, String bootstrap, String prefix, Path checkpoint) throws Exception {
        String[] endpoints = bootstrap.split(",", -1);
        String purpose = phase.endsWith("-write") ? "two separate root endpoints"
                : "separate root and child endpoints in that order";
        require(endpoints.length == 2 && !endpoints[0].isBlank() && !endpoints[1].isBlank()
                        && !endpoints[0].equals(endpoints[1]), "Specify " + purpose);
        var fixture = Fixture.create(prefix, phase.startsWith("partitions-"));
        switch (phase) {
            case "multi-write", "partitions-write" -> write(endpoints[0], endpoints[1], prefix, checkpoint, fixture);
            case "multi-audit", "partitions-audit" -> audit(endpoints[0], endpoints[1], prefix, checkpoint, fixture);
            default -> throw new IllegalArgumentException("Unknown phase " + phase);
        }
    }

    private static void write(String rootA, String rootB, String prefix, Path checkpoint, Fixture fixture) throws Exception {
        Path ready = sibling(checkpoint, ".ready");
        Path stop = sibling(checkpoint, ".stop");
        require(!Files.exists(checkpoint) && !Files.exists(ready) && !Files.exists(stop),
                "Use a fresh checkpoint path: " + checkpoint);
        var rootPartitions = fixture.rootPartitions();
        var topics = partitionIds(rootPartitions).entrySet().stream()
                .map(topic -> new NewTopic(topic.getKey(), topic.getValue().size(), (short) 1))
                .toList();
        try (var admin = Admin.create(Map.of("bootstrap.servers", rootA))) {
            admin.createTopics(topics).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }

        try (var producer = KafkaInterop.producer(rootA, true)) {
            for (var partition : rootPartitions) {
                long end = fixture.fixedEnds().getOrDefault(partition, 0L);
                for (long offset = 0; offset < end; offset++) {
                    var next = fixture.record(partition, offset, "root");
                    var ack = producer.send(next).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    checkAcknowledgment(ack, partition, offset);
                    if (fixture.partitioned()) {
                        logAcknowledgment(fixture, partition, offset, next.timestamp());
                    }
                }
            }
        }

        var a = fixture.writerA();
        var b = fixture.writerB();
        long deadline = System.nanoTime() + WRITER_LIMIT.toNanos();
        long endA;
        long endB;
        var executor = Executors.newFixedThreadPool(2);
        try {
            var readyA = new CompletableFuture<Long>();
            var readyB = new CompletableFuture<Long>();
            var writerA = executor.submit(() -> writePartition(rootA, a, stop, deadline, 40, readyA, fixture));
            var writerB = executor.submit(() -> writePartition(rootB, b, stop, deadline, 95, readyB, fixture));
            long acknowledgedA = readyA.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            long acknowledgedB = readyB.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            var readyEnds = new HashMap<>(fixture.fixedEnds());
            readyEnds.put(a, acknowledgedA);
            readyEnds.put(b, acknowledgedB);
            var readyContents = new StringBuilder();
            var readySummary = new ArrayList<String>();
            for (var partition : fixture.selected()) {
                long end = readyEnds.get(partition);
                readyContents.append(fixture.cutoffLine(partition, end));
                readySummary.add((fixture.partitioned() ? partition.toString() : partition.topic()) + "=" + end);
            }
            signalReady(ready, readyContents.toString());
            System.out.printf("%s_WRITER_READY %s%n", fixture.logPrefix(), String.join(" ", readySummary));
            endA = writerA.get();
            endB = writerB.get();
        } finally {
            executor.shutdownNow();
        }

        Properties state = new Properties();
        state.setProperty("root", rootA);
        state.setProperty("prefix", prefix);
        var rootEnds = new HashMap<>(fixture.fixedEnds());
        rootEnds.put(a, endA);
        rootEnds.put(b, endB);
        for (var partition : rootPartitions) {
            long end = rootEnds.get(partition);
            state.setProperty(fixture.checkpointKey(partition), Long.toString(end));
            System.out.printf("%s_WRITER_STOPPED %s end=%d%n",
                    fixture.logPrefix(), fixture.logPartition(partition), end);
        }
        try (var output = Files.newOutputStream(checkpoint, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            state.store(output, fixture.partitioned() ? "Historical partition fork writer checkpoint"
                    : "Historical multi-topic fork writer checkpoint");
        }
    }

    private static void logAcknowledgment(Fixture fixture, TopicPartition partition, long offset, long timestamp) {
        System.out.printf("%s_WRITE_ACKED %s offset=%d end=%d timestamp=%d%n",
                fixture.logPrefix(), fixture.logPartition(partition), offset, offset + 1, timestamp);
    }

    private static long writePartition(String root, TopicPartition partition, Path stop, long deadline, long pauseMillis,
                                       CompletableFuture<Long> ready, Fixture fixture) throws Exception {
        long end = 0;
        var producer = KafkaInterop.producer(root, true);
        try {
            while (!Files.isRegularFile(stop)) {
                require(System.nanoTime() < deadline, "Timed out waiting for writer stop signal " + stop);
                var next = fixture.record(partition, end, "root");
                var ack = producer.send(next).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                checkAcknowledgment(ack, partition, end);
                logAcknowledgment(fixture, partition, end, next.timestamp());
                end++;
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

    private static void audit(String root, String child, String prefix, Path checkpoint, Fixture fixture) throws Exception {
        var selected = fixture.selected();
        var rootPartitions = fixture.rootPartitions();
        Properties state = new Properties();
        try (var input = Files.newInputStream(checkpoint)) {
            state.load(input);
        }
        require(root.equals(state.getProperty("root")), "Root endpoint differs from the writer checkpoint");
        require(prefix.equals(state.getProperty("prefix")), "Topic prefix differs from the writer checkpoint");
        var rootEnds = new HashMap<TopicPartition, Long>();
        for (var partition : rootPartitions) {
            rootEnds.put(partition, Long.parseLong(state.getProperty(fixture.checkpointKey(partition))));
        }
        var cutoffs = readCutoffs(sibling(checkpoint, ".expected"), fixture);
        fixture.fixedEnds().forEach((partition, end) -> {
            require(end.equals(rootEnds.get(partition)), "Expected end " + end + " at stop for " + partition);
            if (selected.contains(partition)) {
                require(end.equals(cutoffs.get(partition)), "Expected cutoff " + end + " for " + partition);
            }
        });
        for (var partition : List.of(fixture.writerA(), fixture.writerB())) {
            long cutoff = cutoffs.get(partition);
            long rootEnd = rootEnds.get(partition);
            require(cutoff >= READY_COUNT && cutoff < rootEnd,
                    "Expected at least " + READY_COUNT + " inherited records and root progress on " + partition
                            + ", got cutoff " + cutoff + " and root end " + rootEnd);
        }

        verifyTopics(child, selected, true);
        if (fixture.partitioned()) {
            verifyTopics(root, rootPartitions, false);
        }
        verifyRecords(child, selected, cutoffs, Map.of(), fixture);
        verifyRecords(root, rootPartitions, rootEnds, Map.of(), fixture);
        for (var partition : selected) {
            System.out.printf("%s_CHILD_PREFIX %s beginning=0 end=%d%n",
                    fixture.logPrefix(), fixture.logPartition(partition), cutoffs.get(partition));
        }

        var childEnds = new HashMap<TopicPartition, Long>();
        try (var producer = KafkaInterop.producer(child, true)) {
            for (var partition : selected) {
                long cutoff = cutoffs.get(partition);
                var ack = producer.send(fixture.record(partition, cutoff, "child")).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                checkAcknowledgment(ack, partition, cutoff);
                childEnds.put(partition, cutoff + 1);
            }
        }
        verifyRecords(child, selected, childEnds, cutoffs, fixture);
        verifyRecords(root, rootPartitions, rootEnds, Map.of(), fixture);
        for (var partition : selected) {
            System.out.printf("%s_CHILD_DIVERGED %s offset=%d end=%d%n",
                    fixture.logPrefix(), fixture.logPartition(partition), cutoffs.get(partition), childEnds.get(partition));
        }
        for (var partition : rootPartitions) {
            System.out.printf("%s_ROOT_AUDITED %s beginning=0 end=%d%n",
                    fixture.logPrefix(), fixture.logPartition(partition), rootEnds.get(partition));
        }
        System.out.println(fixture.partitioned() ? "PASS historical multi-partition writable fork interoperability"
                : "PASS historical multi-topic writable fork interoperability");
    }

    private static Map<TopicPartition, Long> readCutoffs(Path path, Fixture fixture) throws Exception {
        var cutoffs = new HashMap<TopicPartition, Long>();
        for (String line : Files.readAllLines(path)) {
            String[] fields = line.split("\t", -1);
            require(fields.length == (fixture.partitioned() ? 3 : 2), "Invalid tab-separated cutoff in " + path + ": " + line);
            var partition = new TopicPartition(fields[0], fixture.partitioned() ? Integer.parseInt(fields[1]) : 0);
            require(fixture.selected().contains(partition), "Unexpected topic partition in " + path + ": " + partition);
            require(cutoffs.putIfAbsent(partition, Long.parseLong(fields[fields.length - 1])) == null,
                    "Duplicate topic partition in " + path + ": " + partition);
        }
        require(cutoffs.size() == fixture.selected().size(), "Expected one cutoff per selected topic partition in " + path);
        return cutoffs;
    }

    private static void verifyTopics(String endpoint, List<TopicPartition> partitions, boolean exactTopics) throws Exception {
        var expected = partitionIds(partitions);
        try (var admin = Admin.create(Map.of("bootstrap.servers", endpoint))) {
            if (exactTopics) {
                var actual = admin.listTopics(new ListTopicsOptions().listInternal(true)).names()
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                require(expected.keySet().equals(actual), "Expected child topics " + expected.keySet() + ", got " + actual);
            }
            var topics = admin.describeTopics(expected.keySet()).allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            require(expected.keySet().equals(topics.keySet()), "Expected descriptions for " + expected.keySet());
            for (var topic : topics.values()) {
                var ids = topic.partitions().stream().map(info -> info.partition()).collect(Collectors.toSet());
                var expectedIds = expected.get(topic.name());
                require(ids.equals(expectedIds) && topic.partitions().size() == expectedIds.size(),
                        "Expected partitions " + expectedIds + " for " + topic.name() + ", got " + topic.partitions());
            }
        }
    }

    private static Map<String, Set<Integer>> partitionIds(List<TopicPartition> partitions) {
        return partitions.stream().collect(Collectors.groupingBy(TopicPartition::topic,
                Collectors.mapping(TopicPartition::partition, Collectors.toSet())));
    }

    private static void verifyRecords(String endpoint, List<TopicPartition> partitions, Map<TopicPartition, Long> ends,
                                      Map<TopicPartition, Long> childRecords, Fixture fixture) {
        var beginning = partitions.stream().collect(Collectors.toMap(p -> p, p -> 0L));
        try (var consumer = KafkaInterop.consumer(endpoint, "read_uncommitted")) {
            consumer.assign(partitions);
            checkOffsets(consumer, partitions, beginning, ends);
            consumeExpected(consumer, partitions, beginning, ends, (partition, offset) ->
                    fixture.record(partition, offset, offset.equals(childRecords.get(partition)) ? "child" : "root"),
                    record -> {});
            require(consumer.poll(Duration.ofSeconds(1)).isEmpty(),
                    "Fetch at " + endpoint + " returned records past expected ends " + ends);
        }
    }
}
