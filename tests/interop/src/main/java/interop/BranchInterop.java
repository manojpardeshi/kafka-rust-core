package interop;

import static interop.KafkaInterop.append;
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

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.utils.Utils;

final class BranchInterop {
    private static final long FORK_END = 42;
    private static final long DIVERGED_END = FORK_END + 1;
    private static final int TIMEOUT_SECONDS = 30;

    private BranchInterop() {}

    static void run(String phase, String bootstrap, TopicPartition partition, Path checkpoint) throws Exception {
        String[] endpoints = bootstrap.split(",", -1);
        if (phase.equals("branch-seed")) {
            require(endpoints.length == 1 && !endpoints[0].isBlank(), "Specify the root endpoint for branch-seed");
            seed(endpoints[0], partition, checkpoint);
            return;
        }
        require(endpoints.length == 2 && !endpoints[0].isBlank() && !endpoints[1].isBlank()
                        && !endpoints[0].equals(endpoints[1]),
                "Specify separate root and child endpoints in that order");
        Properties state = new Properties();
        try (var input = Files.newInputStream(checkpoint)) {
            state.load(input);
        }
        require(partition.topic().equals(state.getProperty("topic")), "Topic differs from the branch checkpoint");
        switch (phase) {
            case "branch-diverge" -> diverge(endpoints[0], endpoints[1], partition, checkpoint, state);
            case "branch-audit" -> audit(endpoints[0], endpoints[1], partition, state);
            default -> throw new IllegalArgumentException("Unknown phase " + phase);
        }
    }

    private static void seed(String root, TopicPartition partition, Path checkpoint) throws Exception {
        require(!Files.exists(checkpoint), "Use a fresh branch checkpoint path: " + checkpoint);
        try (var admin = admin(root)) {
            admin.createTopics(List.of(new NewTopic(partition.topic(), 1, (short) 1)))
                    .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        var identity = metadata(root, partition);
        try (var producer = KafkaInterop.producer(root, true)) {
            for (long offset = 0; offset < FORK_END; offset++) {
                append(producer, partition, offset);
            }
        }
        verifyRecords(root, partition, FORK_END, "root");

        Properties state = new Properties();
        state.setProperty("phase", "seeded");
        state.setProperty("topic", partition.topic());
        identity.writeTo(state, "root");
        try (var output = Files.newOutputStream(checkpoint, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            state.store(output, "Kafka branch interoperability checkpoint");
        }
        log("BRANCH_SEEDED", "root", identity, partition, FORK_END);
    }

    private static void diverge(String root, String child, TopicPartition partition, Path checkpoint, Properties state)
            throws Exception {
        require("seeded".equals(state.getProperty("phase")), "Expected the branch-seed checkpoint");
        var rootIdentity = verifyIdentity(root, partition, state, "root");
        var childIdentity = metadata(child, partition);
        require(!rootIdentity.clusterId().equals(childIdentity.clusterId()), "Root and child share a cluster ID");
        require(!rootIdentity.topicId().equals(childIdentity.topicId()), "Root and child share a topic ID");

        verifyRecords(child, partition, FORK_END, "child");
        log("BRANCH_INHERITED", "child", childIdentity, partition, FORK_END);
        appendDivergentRecord(root, partition, "root");
        try (var consumer = KafkaInterop.consumer(child, "read_uncommitted")) {
            checkOffsets(consumer, List.of(partition), Map.of(partition, 0L), Map.of(partition, FORK_END));
        }
        appendDivergentRecord(child, partition, "child");
        verifyRecords(root, partition, DIVERGED_END, "root");
        verifyRecords(child, partition, DIVERGED_END, "child");

        state.setProperty("phase", "diverged");
        childIdentity.writeTo(state, "child");
        Path update = Files.createTempFile(checkpoint.toAbsolutePath().getParent(), "branch-checkpoint-", ".properties");
        try {
            try (var output = Files.newOutputStream(update)) {
                state.store(output, "Kafka branch interoperability checkpoint");
            }
            Files.move(update, checkpoint, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(update);
        }
        log("BRANCH_DIVERGED", "root", rootIdentity, partition, DIVERGED_END);
        log("BRANCH_DIVERGED", "child", childIdentity, partition, DIVERGED_END);
    }

    private static void audit(String root, String child, TopicPartition partition, Properties state) throws Exception {
        require("diverged".equals(state.getProperty("phase")), "Expected the branch-diverge checkpoint");
        var rootIdentity = verifyIdentity(root, partition, state, "root");
        var childIdentity = verifyIdentity(child, partition, state, "child");
        verifyRecords(root, partition, DIVERGED_END, "root");
        verifyRecords(child, partition, DIVERGED_END, "child");
        log("BRANCH_AUDITED", "root", rootIdentity, partition, DIVERGED_END);
        log("BRANCH_AUDITED", "child", childIdentity, partition, DIVERGED_END);
        System.out.println("PASS writable branch interoperability");
    }

    private static void appendDivergentRecord(String endpoint, TopicPartition partition, String branch)
            throws Exception {
        try (var producer = KafkaInterop.producer(endpoint, true)) {
            var acknowledgment = producer.send(divergentRecord(partition, branch)).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            checkAcknowledgment(acknowledgment, partition, FORK_END);
        }
    }

    private static ProducerRecord<String, byte[]> divergentRecord(TopicPartition partition, String branch) {
        var key = "κ-" + branch + "-" + FORK_END;
        return new ProducerRecord<>(partition.topic(), partition.partition(), key,
                ("order-" + branch).getBytes(StandardCharsets.UTF_8),
                List.of(new RecordHeader("tag", branch.getBytes(StandardCharsets.UTF_8)),
                        new RecordHeader("tag", new byte[] {0, (byte) 0xff}), new RecordHeader("nullable", null)));
    }

    private static void verifyRecords(String endpoint, TopicPartition partition, long end, String branch) {
        var partitions = List.of(partition);
        var beginning = Map.of(partition, 0L);
        var expectedEnd = Map.of(partition, end);
        try (var consumer = KafkaInterop.consumer(endpoint, "read_uncommitted")) {
            consumer.assign(partitions);
            checkOffsets(consumer, partitions, beginning, expectedEnd);
            consumeExpected(consumer, partitions, beginning, expectedEnd,
                    (topicPartition, offset) -> offset == FORK_END ? divergentRecord(topicPartition, branch)
                            : KafkaInterop.record(topicPartition, offset), record -> {
                        if (record.offset() == FORK_END) {
                            System.out.printf("BRANCH_RECORD %s %s[%d] offset %d = %s%n", branch,
                                    record.topic(), record.partition(), record.offset(),
                                    new String(record.value(), StandardCharsets.UTF_8));
                        }
                    });
            require(consumer.poll(Duration.ofSeconds(1)).isEmpty(),
                    "Fetch at " + endpoint + " returned records past end offset " + end);
        }
    }

    private static Identity verifyIdentity(String endpoint, TopicPartition partition, Properties state, String branch)
            throws Exception {
        var expected = new Identity(state.getProperty(branch + ".endpoint"),
                state.getProperty(branch + ".cluster.id"), Uuid.fromString(state.getProperty(branch + ".topic.id")));
        require(endpoint.equals(expected.endpoint()), "Checkpoint endpoint for " + branch + " is " + expected.endpoint());
        var actual = metadata(endpoint, partition);
        require(expected.equals(actual), "Expected " + expected + ", got " + actual);
        return actual;
    }

    private static Identity metadata(String endpoint, TopicPartition partition) throws Exception {
        try (var admin = admin(endpoint)) {
            var cluster = admin.describeCluster();
            var actualEndpoints = cluster.nodes().get(TIMEOUT_SECONDS, TimeUnit.SECONDS).stream()
                    .map(BranchInterop::address).toList();
            require(actualEndpoints.equals(List.of(endpoint)),
                    "Expected Metadata from " + endpoint + " to advertise only itself, got " + actualEndpoints);
            String clusterId = cluster.clusterId().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            require(clusterId != null && !clusterId.isBlank(), "Missing cluster ID at " + endpoint);

            String topic = partition.topic();
            var description = admin.describeTopics(List.of(topic)).topicNameValues().get(topic)
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            require(description.partitions().size() == 1 && description.partitions().getFirst().partition() == 0,
                    "Expected only partition 0 for " + topic + " at " + endpoint);
            Node leader = description.partitions().getFirst().leader();
            require(leader != null && address(leader).equals(endpoint), "Unexpected leader for " + topic + " at " + endpoint);
            require(!Uuid.ZERO_UUID.equals(description.topicId()), "Missing topic ID for " + topic + " at " + endpoint);
            return new Identity(endpoint, clusterId, description.topicId());
        }
    }

    private static String address(Node node) {
        return Utils.formatAddress(node.host(), node.port());
    }

    private static Admin admin(String endpoint) {
        return Admin.create(Map.of("bootstrap.servers", endpoint, "default.api.timeout.ms", TIMEOUT_SECONDS * 1000));
    }

    private static void log(String phase, String branch, Identity identity, TopicPartition partition, long end) {
        System.out.printf("%s branch=%s endpoint=%s cluster_id=%s topic=%s topic_id=%s beginning=0 end=%d last_offset=%d%n",
                phase, branch, identity.endpoint(), identity.clusterId(), partition.topic(), identity.topicId(), end, end - 1);
    }

    private record Identity(String endpoint, String clusterId, Uuid topicId) {
        void writeTo(Properties state, String branch) {
            state.setProperty(branch + ".endpoint", endpoint);
            state.setProperty(branch + ".cluster.id", clusterId);
            state.setProperty(branch + ".topic.id", topicId.toString());
        }
    }
}
