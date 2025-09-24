package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthStats;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.test.annotation.DirtiesContext;
import org.awaitility.Awaitility;

import java.time.LocalDate;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"birth.register"})
@DirtiesContext
@Transactional
class ApplicationIT {
    public static final LocalDate TEST_DT = LocalDate.parse("2025-05-20");
    public static final long TEST_ID = 123L;
//    @Autowired
//    private Processor processor;
    @Autowired
    private EntityManager entityManager;
//    @Autowired
//    private EventMapper eventMapper;
    @Autowired
    private KafkaTemplate<String, BirthEvent> kafkaTemplate;
    @Value("${spring.cloud.stream.bindings.processBirthEvent-in-0.destination}")
    private String topic;

//    @Test
//    void testProcessPersistsEntity() {
//        BirthEvent event = BirthEvent.newBuilder()
//            .setId(TEST_ID)
//            .setName("Jane Doe")
//            .setDob(TEST_DT)
//            .setTown("Athens")
//            .build();
//        var message = MessageBuilder.withPayload(event)
//            .copyHeaders(Map.of(
//                KafkaHeaders.RECEIVED_TOPIC, "birth-events",
//                KafkaHeaders.RECEIVED_PARTITION, 0,
//                KafkaHeaders.OFFSET, 1L
//            ))
//            .build();
//        processor.process(message);
//        var result = entityManager.createQuery("SELECT b FROM BirthStats b WHERE b.id = :id", BirthStats.class)
//            .setParameter("id", TEST_ID)
//            .getSingleResult();
//        assertThat(result).isNotNull();
//        assertThat(result.getDob()).isEqualTo(TEST_DT);
//        assertThat(result.getTown()).isEqualTo("Athens");
//    }

    @Test
    void testProcessPersistsEntityViaKafka() {
        BirthEvent event = BirthEvent.newBuilder()
            .setId(TEST_ID)
            .setName("Jane Doe")
            .setDob(TEST_DT)
            .setTown("Athens")
            .build();
        kafkaTemplate.send(topic, event);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            var result = entityManager.createQuery("SELECT b FROM BirthStats b WHERE b.id = :id", BirthStats.class)
                .setParameter("id", TEST_ID)
                .getSingleResult();
            assertThat(result).isNotNull();
            assertThat(result.getDob()).isEqualTo(TEST_DT);
            assertThat(result.getTown()).isEqualTo("Athens");
        });
    }
}
