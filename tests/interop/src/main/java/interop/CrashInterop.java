package interop;

import static interop.KafkaInterop.append;
import static interop.KafkaInterop.checkAcknowledgment;
import static interop.KafkaInterop.checkOffsets;
import static interop.KafkaInterop.consume;
import static interop.KafkaInterop.require;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class CrashInterop {
    private static final int ADMIN_TIMEOUT_SECONDS = 30;
    private static final int CRASH_TIMEOUT_SECONDS = 300;

    private CrashInterop() {}

    static void run(String phase, String bootstrap, TopicPartition partition, Path checkpoint) throws Exception {
        switch (phase) {
            case "crash-producer" -> produce(bootstrap, partition, checkpoint);
            case "crash-probe-upload" -> probe(bootstrap, partition, checkpoint, "after-upload", 1);
            case "crash-probe-commit" -> probe(bootstrap, partition, checkpoint, "after-commit", 2);
            default -> throw new IllegalArgumentException("Unknown phase " + phase);
        }
    }

    private static void produce(String bootstrap, TopicPartition partition, Path checkpoint) throws Exception {
        Path send = sibling(checkpoint, ".send");
        Path observed = sibling(checkpoint, ".probe");
        require(!Files.exists(checkpoint) && !Files.exists(send) && !Files.exists(observed),
                "Use a fresh crash checkpoint path: " + checkpoint);

        String topic = partition.topic();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                    .all().get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        Uuid topicId = topicId(bootstrap, partition);

        var producer = new KafkaProducer<String, byte[]>(Map.of(
                "bootstrap.servers", bootstrap,
                "client.id", "crash-interop-" + topic,
                "acks", "all",
                "enable.idempotence", true,
                "compression.type", "none",
                "linger.ms", 0,
                "max.in.flight.requests.per.connection", 1,
                "request.timeout.ms", 5000,
                "delivery.timeout.ms", Math.toIntExact(TimeUnit.SECONDS.toMillis(CRASH_TIMEOUT_SECONDS))),
                new StringSerializer(), new ByteArraySerializer());
        try {
            append(producer, partition, 0);
            Properties state = new Properties();
            state.setProperty("bootstrap", bootstrap);
            state.setProperty("topic", topic);
            state.setProperty("topic.id", topicId.toString());
            save(checkpoint, state);
            System.out.printf("CRASH_SEED_ACKED topic=%s topic_id=%s offset=0 pid=%d%n",
                    topic, topicId, ProcessHandle.current().pid());

            awaitSignal(send);
            var pending = new CompletableFuture<RecordMetadata>();
            producer.send(KafkaInterop.record(partition, 1), (metadata, error) -> {
                if (error != null) {
                    pending.completeExceptionally(error);
                } else if (!Files.isRegularFile(observed)) {
                    pending.completeExceptionally(new AssertionError("Produce acknowledged before the pre-retry probe completed"));
                } else {
                    pending.complete(metadata);
                }
            });
            System.out.println("CRASH_SEND_PENDING offset=1");
            var acknowledgment = pending.get(CRASH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            checkAcknowledgment(acknowledgment, partition, 1);
            Properties observation = load(observed);
            require(topicId.toString().equals(observation.getProperty("topic.id")), "Probe observed a different topic ID");
            String window = observation.getProperty("window");
            System.out.printf("CRASH_RETRY_ACKED window=%s offset=1 pid=%d%n", window, ProcessHandle.current().pid());

            require(topicId.equals(topicId(bootstrap, partition)), "Topic ID changed on the primary listener");
            verifyRecords(bootstrap, partition, 2);
            System.out.println("CRASH_RETRY_READ beginning=0 end=2 offsets=0,1");
            append(producer, partition, 2);
            verifyRecords(bootstrap, partition, 3);
            System.out.println("CRASH_APPEND_ACKED offset=2 end=3 offsets=0,1,2");
            System.out.printf("PASS crash %s%n", window);
        } finally {
            producer.close(Duration.ZERO);
        }
    }

    private static void probe(String bootstrap, TopicPartition partition, Path checkpoint, String window, long end)
            throws Exception {
        Properties state = load(checkpoint);
        require(partition.topic().equals(state.getProperty("topic")), "Wrong topic in crash checkpoint");
        require(!bootstrap.equals(state.getProperty("bootstrap")), "Use an isolated probe listener");
        require(Files.isRegularFile(sibling(checkpoint, ".send")), "Signal the producer before starting the probe");
        Uuid topicId = topicId(bootstrap, partition);
        require(topicId.toString().equals(state.getProperty("topic.id")), "Topic ID changed on the probe listener");
        verifyRecords(bootstrap, partition, end);
        Properties observation = new Properties();
        observation.setProperty("topic.id", topicId.toString());
        observation.setProperty("window", window);
        save(sibling(checkpoint, ".probe"), observation);
        System.out.printf("CRASH_PRE_RETRY window=%s topic_id=%s beginning=0 end=%d offsets=%s%n",
                window, topicId, end, end == 1 ? "0" : "0,1");
    }

    private static void verifyRecords(String bootstrap, TopicPartition partition, long end) {
        var partitions = List.of(partition);
        var beginning = Map.of(partition, 0L);
        var expectedEnd = Map.of(partition, end);
        try (var consumer = KafkaInterop.consumer(bootstrap, "read_uncommitted")) {
            consumer.assign(partitions);
            checkOffsets(consumer, partitions, beginning, expectedEnd);
            consume(consumer, partitions, beginning, expectedEnd, record -> {});
            require(consumer.poll(Duration.ofSeconds(1)).isEmpty(), "Fetch returned records past end offset " + end);
        }
    }

    private static Uuid topicId(String bootstrap, TopicPartition partition) throws Exception {
        String topic = partition.topic();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            var description = admin.describeTopics(List.of(topic)).topicNameValues().get(topic)
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            require(description.partitions().size() == 1 && description.partitions().getFirst().partition() == 0,
                    "Expected only partition 0 for " + topic);
            require(!Uuid.ZERO_UUID.equals(description.topicId()), "Broker returned a zero topic ID for " + topic);
            return description.topicId();
        }
    }

    private static void awaitSignal(Path signal) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(CRASH_TIMEOUT_SECONDS);
        while (!Files.isRegularFile(signal) && System.nanoTime() < deadline) {
            Thread.sleep(100);
        }
        require(Files.isRegularFile(signal), "Timed out waiting for " + signal);
    }

    private static Path sibling(Path checkpoint, String suffix) {
        return checkpoint.resolveSibling(checkpoint.getFileName() + suffix);
    }

    private static Properties load(Path file) throws IOException {
        Properties properties = new Properties();
        try (var input = Files.newInputStream(file)) {
            properties.load(input);
        }
        return properties;
    }

    private static void save(Path file, Properties properties) throws IOException {
        try (var output = Files.newOutputStream(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            properties.store(output, "Kafka crash interoperability checkpoint");
        }
    }
}
