package interop;

import static interop.KafkaInterop.append;
import static interop.KafkaInterop.checkOffsets;
import static interop.KafkaInterop.consume;
import static interop.KafkaInterop.require;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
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
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.errors.NotEnoughReplicasException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataRequestData.MetadataRequestTopic;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.message.ProduceRequestData.PartitionProduceData;
import org.apache.kafka.common.message.ProduceRequestData.TopicProduceData;
import org.apache.kafka.common.message.ProduceRequestData.TopicProduceDataCollection;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.RequestUtils;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Utils;

final class ClusterInterop {
    private static final int SEED_RECORDS = 12;
    private static final Duration ELECTION_TIMEOUT = Duration.ofSeconds(45);
    private static final int SOCKET_TIMEOUT_MS = 1500;
    private static final int PROBE_REQUEST_TIMEOUT_MS = 2500;
    private static final String PROBE_KEY = "minority-probe";
    private static final byte[] PROBE_VALUE = {0, (byte) 0xff, 42};

    private ClusterInterop() {}

    static void run(String phase, String bootstrap, TopicPartition partition, Path checkpoint) throws Exception {
        if (phase.equals("cluster-seed")) {
            seed(bootstrap, partition, checkpoint);
            return;
        }

        Properties state = new Properties();
        try (var input = Files.newInputStream(checkpoint)) {
            state.load(input);
        }
        require(partition.topic().equals(state.getProperty("topic")), "Wrong topic in checkpoint");
        String expectedPhase = switch (phase) {
            case "cluster-failover" -> "seed";
            case "cluster-minority" -> "failover";
            case "cluster-rejoin" -> "minority";
            case "cluster-audit" -> "rejoin";
            default -> throw new IllegalArgumentException("Unknown phase " + phase);
        };
        require(expectedPhase.equals(state.getProperty("phase")), "Expected " + expectedPhase + " checkpoint");
        switch (phase) {
            case "cluster-failover" -> failover(bootstrap, partition, state);
            case "cluster-minority" -> minority(bootstrap, partition, state);
            case "cluster-rejoin" -> rejoin(bootstrap, partition, state);
            case "cluster-audit" -> audit(bootstrap, partition, state);
            default -> throw new IllegalArgumentException("Unknown phase " + phase);
        }
        if (!phase.equals("cluster-audit")) {
            save(checkpoint, state, phase.substring("cluster-".length()), false);
        }
        if (phase.equals("cluster-rejoin")) {
            System.out.println("PASS cluster failover");
        }
    }

    private static void seed(String bootstrap, TopicPartition partition, Path checkpoint) throws Exception {
        require(!Files.exists(checkpoint), "Checkpoint already exists at " + checkpoint);
        List<String> endpoints = List.of(bootstrap.split(","));
        require(Set.copyOf(endpoints).size() == 3, "Seed needs three distinct broker endpoints");
        View cluster = awaitView(endpoints, null, view -> view.brokers().size() == 3
                && view.brokers().containsKey(view.controller()));
        require(Set.copyOf(endpoints).equals(Set.copyOf(cluster.brokers().values())),
                "Bootstrap endpoints must match advertised broker endpoints: " + cluster.brokers());

        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap, "default.api.timeout.ms", 30000))) {
            admin.createTopics(List.of(new NewTopic(partition.topic(), 1, (short) 3)))
                    .all().get(30, TimeUnit.SECONDS);
        }
        View full = awaitView(endpoints, partition.topic(), view -> view.ready(cluster.brokers().keySet(),
                cluster.brokers().keySet()));
        logView("SEED", full);
        long end = 0;
        try (var producer = KafkaInterop.producer(bootstrap)) {
            while (end < SEED_RECORDS) {
                end = append(producer, partition, end);
            }
        }
        Properties state = new Properties();
        state.setProperty("topic", partition.topic());
        state.setProperty("topic.id", full.topicId());
        state.setProperty("initial.controller", Integer.toString(full.controller()));
        state.setProperty("initial.leader", Integer.toString(full.leader()));
        state.setProperty("initial.epoch", Integer.toString(full.epoch()));
        state.setProperty("end", Long.toString(end));
        for (var broker : cluster.brokers().entrySet()) {
            state.setProperty("broker." + broker.getKey(), broker.getValue());
        }
        verify(bootstrap, partition, state);
        save(checkpoint, state, "seed", true);
        System.out.printf("SEED_ACKED offsets=[0,%d) epoch=%d acks=all; verified records%n", end, full.epoch());
        System.out.printf("INITIAL_LEADER id=%d controller=%d%n", full.leader(), full.controller());
    }

    private static void failover(String bootstrap, TopicPartition partition, Properties state) throws Exception {
        Map<Integer, String> brokers = brokers(state);
        int killed = number(state, "initial.leader");
        int oldController = number(state, "initial.controller");
        int oldEpoch = number(state, "initial.epoch");
        Set<Integer> live = new TreeSet<>(brokers.keySet());
        require(live.remove(killed), "Initial leader missing from checkpoint brokers");
        List<String> endpoints = live.stream().map(brokers::get).toList();
        require(Set.copyOf(List.of(bootstrap.split(","))).containsAll(endpoints),
                "Bootstrap must include both surviving brokers: " + endpoints);
        View elected = awaitView(endpoints, partition.topic(), view -> view.ready(brokers.keySet(), live)
                && view.leader() != killed && view.epoch() > oldEpoch
                && (oldController != killed || view.controller() != oldController)
                && view.topicId().equals(state.getProperty("topic.id")));
        logView("FAILOVER", elected);
        String survivors = String.join(",", endpoints);
        long end = Long.parseLong(state.getProperty("end"));
        verify(survivors, partition, state);
        System.out.printf("FAILOVER_RECOVERED offsets=[0,%d) epoch=%d; verified records%n", end, oldEpoch);
        try (var producer = KafkaInterop.producer(survivors)) {
            end = append(producer, partition, end);
        }
        int follower = live.stream().filter(id -> id != elected.leader()).findFirst().orElseThrow();
        state.setProperty("failover.leader", Integer.toString(elected.leader()));
        state.setProperty("failover.epoch", Integer.toString(elected.epoch()));
        state.setProperty("remaining.follower", Integer.toString(follower));
        state.setProperty("end", Long.toString(end));
        verify(survivors, partition, state);
        System.out.printf("FAILOVER_ACKED offset=%d end=%d epoch=%d acks=all%n", end - 1, end, elected.epoch());
        System.out.printf("FAILOVER_LEADER id=%d remaining_follower=%d controller=%d%n",
                elected.leader(), follower, elected.controller());
    }

    private static void minority(String endpoint, TopicPartition partition, Properties state) throws Exception {
        int survivor = number(state, "failover.leader");
        require(endpoint.equals(brokers(state).get(survivor)),
                "Minority phase requires the survivor at " + brokers(state).get(survivor));
        int correlationId = 44009;
        MemoryRecords records = MemoryRecords.withRecords(Compression.NONE,
                new SimpleRecord(PROBE_KEY.getBytes(StandardCharsets.UTF_8), PROBE_VALUE));
        var data = new ProduceRequestData().setAcks((short) -1).setTimeoutMs(PROBE_REQUEST_TIMEOUT_MS)
                .setTopicData(new TopicProduceDataCollection(List.of(new TopicProduceData().setName(partition.topic())
                        .setPartitionData(List.of(new PartitionProduceData().setIndex(partition.partition())
                                .setRecords(records))))));

        try {
            var response = (ProduceResponse) exchange(endpoint, ApiKeys.PRODUCE, (short) 9, data,
                    correlationId, 6000);
            require(response.data().responses().size() == 1,
                    "Unexpected direct Produce response: " + response.data());
            var topic = response.data().responses().iterator().next();
            require(topic.name().equals(partition.topic()) && topic.partitionResponses().size() == 1,
                    "Unexpected direct Produce topic response: " + topic);
            var result = topic.partitionResponses().getFirst();
            require(result.index() == partition.partition(),
                    "Unexpected direct Produce response: " + response.data());
            Errors error = Errors.forCode(result.errorCode());
            require((error == Errors.NOT_ENOUGH_REPLICAS || error == Errors.NOT_LEADER_OR_FOLLOWER
                            || error == Errors.REQUEST_TIMED_OUT) && result.baseOffset() == -1,
                    "Expected direct Produce rejection, got " + result);
            System.out.printf("MINORITY_DIRECT_REJECTED id=%d endpoint=%s correlation=%d error=%s offset=%d%n",
                    survivor, endpoint, correlationId, error, result.baseOffset());
        } catch (ResponseTimeout timeout) {
            System.out.printf("MINORITY_DIRECT_TIMEOUT id=%d endpoint=%s correlation=%d%n",
                    survivor, endpoint, correlationId);
        }

        Map<String, Object> settings = Map.of("bootstrap.servers", endpoint, "acks", "all", "enable.idempotence", false,
                "max.block.ms", 5000, "linger.ms", 0, "retries", 0, "request.timeout.ms", PROBE_REQUEST_TIMEOUT_MS,
                "delivery.timeout.ms", 5000);
        var producer = new KafkaProducer<>(settings, new StringSerializer(), new ByteArraySerializer());
        try {
            var record = new ProducerRecord<>(partition.topic(), partition.partition(), PROBE_KEY, PROBE_VALUE);
            var acknowledged = producer.send(record).get(10, TimeUnit.SECONDS);
            throw new AssertionError("Stock producer got a minority acknowledgment: " + acknowledged);
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            require(cause instanceof NotEnoughReplicasException || cause instanceof NotLeaderOrFollowerException
                            || cause instanceof TimeoutException,
                    "Unexpected stock producer failure: " + cause);
            System.out.printf("MINORITY_PRODUCER_REJECTED id=%d error=%s%n", survivor,
                    cause.getClass().getSimpleName());
        } finally {
            producer.close(Duration.ZERO);
        }
    }

    private static void rejoin(String bootstrap, TopicPartition partition, Properties state) throws Exception {
        View restored = fullView(bootstrap, partition, state, number(state, "failover.epoch"));
        logView("REJOIN", restored);
        long end = Long.parseLong(state.getProperty("end"));
        verify(bootstrap, partition, state);
        System.out.printf("REJOIN_RECOVERED offsets=[0,%d); verified records and original epochs, minority probe absent%n",
                end);
        try (var producer = KafkaInterop.producer(bootstrap)) {
            end = append(producer, partition, end);
        }
        state.setProperty("rejoin.epoch", Integer.toString(restored.epoch()));
        state.setProperty("end", Long.toString(end));
        verify(bootstrap, partition, state);
        System.out.printf("REJOIN_ACKED offset=%d end=%d epoch=%d acks=all%n", end - 1, end, restored.epoch());
    }

    private static void audit(String bootstrap, TopicPartition partition, Properties state) throws Exception {
        View restored = fullView(bootstrap, partition, state, number(state, "rejoin.epoch") + 1);
        logView("AUDIT", restored);
        verify(bootstrap, partition, state);
        System.out.printf("AUDIT_RECOVERED offsets=[0,%s); verified records and original epochs%n",
                state.getProperty("end"));
        System.out.println("PASS cluster cold restart audit");
    }

    private static View fullView(String bootstrap, TopicPartition partition, Properties state, int minEpoch)
            throws Exception {
        Map<Integer, String> brokers = brokers(state);
        require(Set.copyOf(List.of(bootstrap.split(","))).equals(Set.copyOf(brokers.values())),
                "Expected all original broker endpoints: " + brokers);
        return awaitView(List.copyOf(brokers.values()), partition.topic(),
                view -> view.ready(brokers.keySet(), brokers.keySet()) && view.epoch() >= minEpoch
                        && view.topicId().equals(state.getProperty("topic.id")));
    }

    private static void verify(String bootstrap, TopicPartition partition, Properties state) {
        long end = Long.parseLong(state.getProperty("end"));
        try (var consumer = KafkaInterop.consumer(bootstrap, "read_committed")) {
            List<TopicPartition> partitions = List.of(partition);
            Map<TopicPartition, Long> beginning = Map.of(partition, 0L);
            Map<TopicPartition, Long> expected = Map.of(partition, end);
            consumer.assign(partitions);
            checkOffsets(consumer, partitions, beginning, expected);
            consume(consumer, partitions, beginning, expected, record -> {
                long offset = record.offset();
                String stage = offset < SEED_RECORDS ? "initial" : offset == SEED_RECORDS ? "failover" : "rejoin";
                int epoch = number(state, stage + ".epoch");
                require(record.leaderEpoch().orElse(-1) == epoch,
                        "Expected record " + partition + "@" + offset + " at epoch " + epoch
                                + ", got " + record.leaderEpoch());
            });
        }
    }

    private static Map<Integer, String> brokers(Properties state) {
        Map<Integer, String> brokers = new HashMap<>();
        for (String key : state.stringPropertyNames()) {
            if (key.startsWith("broker.")) {
                brokers.put(Integer.parseInt(key.substring("broker.".length())), state.getProperty(key));
            }
        }
        require(brokers.size() == 3, "Checkpoint must list three brokers");
        return brokers;
    }

    private static int number(Properties state, String key) {
        return Integer.parseInt(state.getProperty(key));
    }

    private static void save(Path checkpoint, Properties state, String phase, boolean create) throws IOException {
        state.setProperty("phase", phase);
        if (create) {
            try (var output = Files.newOutputStream(checkpoint, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                state.store(output, "Kafka cluster interoperability checkpoint");
            }
            return;
        }
        Path update = Files.createTempFile(checkpoint.getParent(), "cluster-checkpoint-", ".properties");
        try {
            try (var output = Files.newOutputStream(update)) {
                state.store(output, "Kafka cluster interoperability checkpoint");
            }
            Files.move(update, checkpoint, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(update);
        }
    }

    private static View awaitView(List<String> endpoints, String topic, Predicate<View> ready) throws Exception {
        long deadline = System.nanoTime() + ELECTION_TIMEOUT.toNanos();
        Map<String, Object> last = new HashMap<>();
        while (System.nanoTime() < deadline) {
            View agreed = null;
            boolean matching = true;
            for (String endpoint : endpoints) {
                try {
                    View view = metadata(endpoint, topic);
                    last.put(endpoint, view);
                    matching &= ready.test(view) && (agreed == null || agreed.equals(view));
                    agreed = view;
                } catch (IOException failure) {
                    last.put(endpoint, failure);
                    matching = false;
                }
            }
            if (matching && agreed != null) {
                return agreed;
            }
            Thread.sleep(150);
        }
        throw new AssertionError("Timed out waiting for Metadata convergence; last responses " + last);
    }

    private static View metadata(String endpoint, String topic) throws IOException {
        var request = new MetadataRequestData().setAllowAutoTopicCreation(false)
                .setTopics(topic == null ? List.of() : List.of(new MetadataRequestTopic().setName(topic)));
        var response = (MetadataResponse) exchange(endpoint, ApiKeys.METADATA, (short) 12, request,
                44012, SOCKET_TIMEOUT_MS);
        var data = response.data();
        Map<Integer, String> brokers = new HashMap<>();
        data.brokers().forEach(broker -> brokers.put(broker.nodeId(),
                Utils.formatAddress(broker.host(), broker.port())));
        if (topic == null) {
            return new View(data.controllerId(), brokers, "", -1, -1, Set.of(), Set.of());
        }
        var result = data.topics().find(topic);
        if (result == null || result.errorCode() != Errors.NONE.code()) {
            throw new IOException("Topic not ready: " + data.topics());
        }
        require(result.partitions().size() == 1 && result.partitions().getFirst().partitionIndex() == 0,
                "Expected exactly partition 0: " + result.partitions());
        var partition = result.partitions().getFirst();
        if (partition.errorCode() != Errors.NONE.code()) {
            throw new IOException("Partition not ready: " + partition);
        }
        Set<Integer> replicas = Set.copyOf(partition.replicaNodes());
        Set<Integer> isr = Set.copyOf(partition.isrNodes());
        require(replicas.size() == partition.replicaNodes().size() && isr.size() == partition.isrNodes().size(),
                "Duplicate broker ID in partition Metadata: " + partition);
        return new View(data.controllerId(), brokers, result.topicId().toString(), partition.leaderId(),
                partition.leaderEpoch(), replicas, isr);
    }

    private static AbstractResponse exchange(String endpoint, ApiKeys api, short version, Message data,
                                             int correlation, int timeoutMs) throws IOException {
        var header = new RequestHeader(api, version, "cluster-interop", correlation);
        ByteBuffer request = RequestUtils.serialize(header.data(), header.headerVersion(), data, version);
        var address = new InetSocketAddress(Utils.getHost(endpoint), Utils.getPort(endpoint));
        try (var socket = new Socket()) {
            socket.connect(address, SOCKET_TIMEOUT_MS);
            socket.setSoTimeout(timeoutMs);
            var output = new DataOutputStream(socket.getOutputStream());
            int bytes = request.remaining();
            output.writeInt(bytes);
            output.write(request.array(), request.arrayOffset() + request.position(), bytes);
            output.flush();
            if (api == ApiKeys.PRODUCE) {
                System.out.printf("MINORITY_DIRECT_SENT endpoint=%s api=Produce v=%d correlation=%d acks=all bytes=%d%n",
                        endpoint, version, correlation, bytes);
            }
            var input = new DataInputStream(socket.getInputStream());
            try {
                int length = input.readInt();
                require(length >= 4 && length <= 1024 * 1024, "Unexpected response size " + length);
                byte[] response = input.readNBytes(length);
                if (response.length != length) {
                    throw new EOFException("Incomplete " + api + " response from " + endpoint);
                }
                return AbstractResponse.parseResponse(ByteBuffer.wrap(response), header);
            } catch (SocketTimeoutException timeout) {
                throw new ResponseTimeout(timeout);
            }
        }
    }

    private static void logView(String phase, View view) {
        System.out.printf("%s_METADATA controller=%d leader=%d epoch=%d replicas=%s isr=%s%n",
                phase, view.controller(), view.leader(), view.epoch(),
                new TreeSet<>(view.replicas()), new TreeSet<>(view.isr()));
    }

    private record View(int controller, Map<Integer, String> brokers, String topicId, int leader, int epoch,
                        Set<Integer> replicas, Set<Integer> isr) {
        boolean ready(Set<Integer> assigned, Set<Integer> live) {
            return live.contains(controller) && live.contains(leader) && brokers.keySet().containsAll(live)
                    && replicas.equals(assigned) && isr.equals(live);
        }
    }

    private static final class ResponseTimeout extends IOException {
        ResponseTimeout(SocketTimeoutException cause) {
            super(cause);
        }
    }
}
