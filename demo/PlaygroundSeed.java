package interop;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;

final class PlaygroundSeed {
    private static final int SAMPLE_RECORDS = 42;
    private static final int TIMEOUT_SECONDS = 30;

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        String topic = args[1];
        var partition = new TopicPartition(topic, 0);
        long end;
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap,
                "default.api.timeout.ms", TIMEOUT_SECONDS * 1000))) {
            try {
                admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
                        .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (ExecutionException error) {
                if (!(error.getCause() instanceof TopicExistsException)) {
                    throw error;
                }
            }
            end = admin.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition)
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
        }
        if (end < SAMPLE_RECORDS) {
            // Resume from the durable offset if the initial population was interrupted.
            try (var producer = KafkaInterop.producer(bootstrap, true)) {
                for (long offset = end; offset < SAMPLE_RECORDS; offset++) {
                    byte[] value = ("order-" + (offset + 1)).getBytes(StandardCharsets.UTF_8);
                    var acknowledgment = producer.send(new ProducerRecord<String, byte[]>(topic, 0, null, value))
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    KafkaInterop.checkAcknowledgment(acknowledgment, partition, offset);
                }
            }
        }
    }
}
