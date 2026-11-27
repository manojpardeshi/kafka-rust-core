package interop;

import static interop.KafkaInterop.checkAcknowledgment;
import static interop.KafkaInterop.require;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.RangeAssignor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

final class BranchGroupInterop {
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Duration POLL = Duration.ofMillis(100);
    private static final long FORK_END = 3;
    private static final long DIVERGED_END = 9;

    private final String topic;
    private final List<TopicPartition> partitions;
    private final Set<TopicPartition> allPartitions;
    private final String snapshotGroup;

    private BranchGroupInterop(String topic) {
        this.topic = topic;
        partitions = List.of(new TopicPartition(topic, 0), new TopicPartition(topic, 1));
        allPartitions = Set.copyOf(partitions);
        snapshotGroup = topic + "-snapshot";
    }

    static void run(String phase, String bootstrap, String topic, Path checkpoint) throws Exception {
        var fixture = new BranchGroupInterop(topic);
        String[] endpoints = bootstrap.split(",", -1);
        if (phase.equals("groups-seed")) {
            require(endpoints.length == 1 && !endpoints[0].isBlank(), "Specify only the root endpoint for groups-seed");
            require(!Files.exists(checkpoint), "Use a fresh group checkpoint path: " + checkpoint);
            fixture.seed(endpoints[0]);
            Files.writeString(checkpoint, topic + "\n", StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            return;
        }

        require(endpoints.length == 2 && !endpoints[0].isBlank() && !endpoints[1].isBlank()
                        && !endpoints[0].equals(endpoints[1]), "Specify distinct root and child endpoints in that order");
        String[] phaseParts = phase.split("-");
        String protocol = phaseParts[1];
        String root = endpoints[0];
        String child = endpoints[1];
        switch (phaseParts[2]) {
            case "commit" -> {
                require(Files.readAllLines(checkpoint).equals(List.of(topic)), "Expected the groups-seed checkpoint");
                fixture.commit(root, child, protocol, checkpoint);
            }
            case "audit" -> {
                require(Files.readAllLines(checkpoint).equals(List.of(topic, protocol)),
                        "Expected the committed checkpoint for " + protocol);
                fixture.audit(root, child, protocol);
            }
            default -> throw new IllegalArgumentException("Unknown phase " + phase);
        }
    }

    private void seed(String root) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", root))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions.size(), (short) 1)))
                    .all().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        }
        append(root, "shared", 0, FORK_END);
        // Kafka allows committing a position beyond the current end. The fork caps it at its own end.
        var offsets = offsets(1, 8, "fork-snapshot");
        commitSnapshot(root, offsets);
        System.out.printf("GROUP_FORK_SEED endpoint=%s group=%s offsets=%s%n", root, snapshotGroup, offsets);
    }

    private void commit(String root, String child, String protocol, Path checkpoint) throws Exception {
        append(root, "root", FORK_END, DIVERGED_END);
        append(child, "child", FORK_END, DIVERGED_END);
        commitSnapshot(root, offsets(4, 5, "root-after-fork"));
        checkSnapshot(root, child);

        String group = groupId(protocol);
        checkUncommitted(root, group);
        checkUncommitted(child, group);
        System.out.printf("GROUP_FRESH protocol=%s group=%s endpoints=%s,%s%n", protocol, group, root, child);
        var rootOffsets = offsets(4, 5, protocol + "-root");
        var childOffsets = offsets(6, 7, protocol + "-child");
        var childRebalances = new Rebalances();
        try (var rootMember = groupConsumer(root, group, protocol, "earliest");
                var childMember = groupConsumer(child, group, protocol, "earliest")) {
            rootMember.subscribe(List.of(topic));
            childMember.subscribe(List.of(topic), childRebalances);
            var members = List.of(rootMember, childMember);
            await("each branch to assign both partitions", members, TIMEOUT,
                    () -> allPartitions.equals(rootMember.assignment()) && allPartitions.equals(childMember.assignment()));

            // Closing this member exercises LeaveGroup (classic) or the leave heartbeat (consumer).
            var leavingMember = groupConsumer(root, group, protocol, "earliest");
            long afterLeave;
            try {
                leavingMember.subscribe(List.of(topic));
                await("the two root members to split the partitions", List.of(rootMember, leavingMember, childMember),
                        TIMEOUT, () -> splitAssignment(rootMember.assignment(), leavingMember.assignment()));
                System.out.printf("GROUP_REBALANCED protocol=%s group=%s root_first=%s root_second=%s child=%s%n",
                        protocol, group, rootMember.assignment(), leavingMember.assignment(), childMember.assignment());
            } finally {
                afterLeave = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                leavingMember.close(Duration.ofSeconds(2));
            }
            await("the root to reassign both partitions after leave", members,
                    Duration.ofNanos(afterLeave - System.nanoTime()), () -> allPartitions.equals(rootMember.assignment()));
            require(allPartitions.equals(childMember.assignment()) && childRebalances.revocations.isEmpty(),
                    "Root membership changes disrupted the child group: " + childRebalances.revocations);
            System.out.printf("GROUP_LEAVE_REASSIGNED protocol=%s group=%s root=%s child=%s%n",
                    protocol, group, rootMember.assignment(), childMember.assignment());

            rootMember.commitSync(rootOffsets, TIMEOUT);
            childMember.commitSync(childOffsets, TIMEOUT);
            checkCommits(rootMember, rootOffsets, "root");
            checkCommits(childMember, childOffsets, "child");
            Files.writeString(checkpoint, topic + "\n" + protocol + "\n");
            System.out.printf("GROUP_COMMITTED protocol=%s group=%s root=%s child=%s%n",
                    protocol, group, rootOffsets, childOffsets);
            System.out.flush();
            // End the client JVM before it can send a graceful leave for either committed member.
            Runtime.getRuntime().halt(0);
        }
    }

    private void audit(String root, String child, String protocol) {
        String group = groupId(protocol);
        try (var rootMember = groupConsumer(root, group, protocol, "none");
                var childMember = groupConsumer(child, group, protocol, "none")) {
            rootMember.subscribe(List.of(topic));
            childMember.subscribe(List.of(topic));
            var rootOffsets = offsets(4, 5, protocol + "-root");
            var childOffsets = offsets(6, 7, protocol + "-child");
            Set<TopicPartition> rootFirst = new HashSet<>();
            Set<TopicPartition> childFirst = new HashSet<>();
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (System.nanoTime() < deadline && !(rootFirst.equals(allPartitions) && childFirst.equals(allPartitions))) {
                readFirstRecords(rootMember, "root", rootOffsets, rootFirst);
                readFirstRecords(childMember, "child", childOffsets, childFirst);
            }
            require(rootFirst.equals(allPartitions) && childFirst.equals(allPartitions),
                    "Timed out resuming group " + group + " on root " + rootFirst + " and child " + childFirst);
            checkCommits(rootMember, rootOffsets, "restarted root");
            checkCommits(childMember, childOffsets, "restarted child");
            System.out.printf("GROUP_RECOVERED protocol=%s group=%s root=%s child=%s%n",
                    protocol, group, rootOffsets, childOffsets);
        }
        checkSnapshot(root, child);
        System.out.printf("PASS %s branch consumer group interoperability%n", protocol);
    }

    private String groupId(String protocol) {
        return topic + "-live-" + protocol;
    }

    private void commitSnapshot(String endpoint, Map<TopicPartition, OffsetAndMetadata> offsets) {
        try (var consumer = groupConsumer(endpoint, snapshotGroup, "classic", "none")) {
            consumer.assign(partitions);
            consumer.commitSync(offsets, TIMEOUT);
            checkCommits(consumer, offsets, endpoint);
        }
    }

    private void checkSnapshot(String root, String child) {
        var rootOffsets = offsets(4, 5, "root-after-fork");
        var childOffsets = offsets(1, FORK_END, "fork-snapshot");
        try (var rootCommit = groupConsumer(root, snapshotGroup, "classic", "none");
                var childCommit = groupConsumer(child, snapshotGroup, "classic", "none")) {
            checkCommits(rootCommit, rootOffsets, "root snapshot");
            checkCommits(childCommit, childOffsets, "child snapshot");
        }
        System.out.printf("GROUP_FORK_SNAPSHOT group=%s root=%s child=%s%n", snapshotGroup, rootOffsets, childOffsets);
    }

    private void checkUncommitted(String endpoint, String group) {
        try (var observer = groupConsumer(endpoint, group, "classic", "none")) {
            var fetched = observer.committed(allPartitions, TIMEOUT);
            for (var partition : partitions) {
                require(fetched.get(partition) == null,
                        "New group " + group + " has a committed position for " + partition + " at " + endpoint);
            }
        }
    }

    private void checkCommits(KafkaConsumer<String, byte[]> consumer,
                              Map<TopicPartition, OffsetAndMetadata> expected, String branch) {
        var actual = consumer.committed(allPartitions, TIMEOUT);
        expected.forEach((partition, offset) -> {
            var fetched = actual.get(partition);
            require(fetched != null && offset.offset() == fetched.offset() && offset.metadata().equals(fetched.metadata()),
                    branch + " committed " + partition + " expected " + offset + ", got " + fetched);
        });
    }

    private Map<TopicPartition, OffsetAndMetadata> offsets(long first, long second, String metadataPrefix) {
        return Map.of(partitions.get(0), new OffsetAndMetadata(first, metadataPrefix + ":p0"),
                partitions.get(1), new OffsetAndMetadata(second, metadataPrefix + ":p1"));
    }

    private void append(String endpoint, String branch, long from, long end) throws Exception {
        try (var producer = KafkaInterop.producer(endpoint)) {
            for (TopicPartition partition : partitions) {
                for (long offset = from; offset < end; offset++) {
                    var metadata = producer.send(record(partition, offset, branch)).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
                    checkAcknowledgment(metadata, partition, offset);
                }
            }
        }
    }

    private static ProducerRecord<String, byte[]> record(TopicPartition partition, long offset, String branch) {
        String suffix = branch + "-p" + partition.partition() + "-offset-" + offset;
        return new ProducerRecord<>(partition.topic(), partition.partition(), "κ-" + suffix,
                ("record-" + suffix).getBytes(StandardCharsets.UTF_8));
    }

    private void readFirstRecords(KafkaConsumer<String, byte[]> consumer, String branch,
                                  Map<TopicPartition, OffsetAndMetadata> commits, Set<TopicPartition> seen) {
        for (var record : consumer.poll(POLL)) {
            var partition = new TopicPartition(record.topic(), record.partition());
            require(allPartitions.contains(partition), "Unexpected partition on " + branch + ": " + partition);
            if (seen.add(partition)) {
                long offset = commits.get(partition).offset();
                var expected = record(partition, offset, branch);
                require(record.offset() == offset && expected.key().equals(record.key())
                                && Arrays.equals(expected.value(), record.value()),
                        branch + " first record for " + partition + " expected " + offset + " key " + expected.key()
                                + ", got " + record.offset() + " key " + record.key());
                System.out.printf("GROUP_RESUMED branch=%s partition=%d offset=%d key=%s value=%s%n",
                        branch, partition.partition(), offset, record.key(), new String(record.value(), StandardCharsets.UTF_8));
            }
        }
    }

    private boolean splitAssignment(Set<TopicPartition> first, Set<TopicPartition> second) {
        return first.size() == 1 && second.size() == 1 && Collections.disjoint(first, second)
                && allPartitions.containsAll(first) && allPartitions.containsAll(second);
    }

    private static void await(String condition, List<KafkaConsumer<String, byte[]>> consumers, Duration timeout,
                              BooleanSupplier ready) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            consumers.forEach(consumer -> consumer.poll(POLL));
            if (ready.getAsBoolean()) {
                return;
            }
        }
        throw new IllegalStateException("Timed out waiting for " + condition + ": "
                + consumers.stream().map(KafkaConsumer::assignment).toList());
    }

    private static KafkaConsumer<String, byte[]> groupConsumer(String endpoint, String group, String protocol, String reset) {
        Map<String, Object> config = new HashMap<>(Map.of(
                "bootstrap.servers", endpoint, "group.id", group, "group.protocol", protocol,
                "enable.auto.commit", false, "auto.offset.reset", reset,
                "default.api.timeout.ms", Math.toIntExact(TIMEOUT.toMillis()), "max.poll.interval.ms", 45000));
        if (protocol.equals("classic")) {
            config.put("partition.assignment.strategy", RangeAssignor.class.getName());
            config.put("session.timeout.ms", 6500);
            config.put("heartbeat.interval.ms", 1000);
        } else {
            config.put("group.remote.assignor", "range");
        }
        return new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer());
    }

    private static final class Rebalances implements ConsumerRebalanceListener {
        private final List<TopicPartition> revocations = new ArrayList<>();

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> revoked) {
            revocations.addAll(revoked);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> assigned) {}
    }
}
