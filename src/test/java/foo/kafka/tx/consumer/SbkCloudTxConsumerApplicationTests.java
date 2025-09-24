package foo.kafka.tx.consumer;

import foo.avro.birth.BirthEvent;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.test.annotation.DirtiesContext;
import java.time.LocalDate;
import org.springframework.messaging.Message;
import org.awaitility.Awaitility;
import java.util.concurrent.TimeUnit;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"birth-events"})
@DirtiesContext
class SbkCloudTxConsumerApplicationTests {
    @Autowired
    private KafkaTemplate<String, BirthEvent> kafkaTemplate;

    private static volatile BirthEvent receivedEvent;

    @KafkaListener(groupId = "dummy", topics = "birth-events")
    public void listen(Message<BirthEvent> message) {
        receivedEvent = message.getPayload();
    }

    @Test
    void contextLoads() {
    }

    @Test
    void testConsumeAvroBirthEvent() {
        BirthEvent event = new BirthEvent(1L, "John Doe", LocalDate.of(1990, 1, 1), "Springfield");
        kafkaTemplate.send("birth-events", event);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
            assertThat(receivedEvent).isNotNull()
        );
        assertThat(receivedEvent.getName()).isEqualTo("John Doe");
        assertThat(receivedEvent.getTown()).isEqualTo("Springfield");
    }
}
