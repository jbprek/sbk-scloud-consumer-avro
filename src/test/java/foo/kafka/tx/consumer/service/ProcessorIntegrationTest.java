package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthRegistration;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Transactional
class ProcessorIntegrationTest {
    public static final LocalDate TEST_DT = LocalDate.parse("2025-05-20");
    public static final String TEST_ID = "123";
    public static final long TEST_PK = 123L;
    @Autowired
    private Processor processor;
    @Autowired
    private EntityManager entityManager;
    @Autowired
    private EventMapper eventMapper;

    @Test
    void testProcessPersistsEntity() {
        BirthEvent event = BirthEvent.newBuilder()
            .setId(TEST_ID)
            .setName("Jane Doe")
            .setDob(TEST_DT)
            .setTown("Athens")
            .build();
        var message = MessageBuilder.withPayload(event)
            .copyHeaders(Map.of(
                KafkaHeaders.RECEIVED_TOPIC, "birth-events",
                KafkaHeaders.RECEIVED_PARTITION, 0,
                KafkaHeaders.OFFSET, 1L
            ))
            .build();
        processor.process(message);
        var result = entityManager.createQuery("SELECT b FROM BirthRegistration b WHERE b.id = :id", BirthRegistration.class)
            .setParameter("id", TEST_ID)
            .getSingleResult();
        assertThat(result).isNotNull();
        assertThat(result.getDob()).isEqualTo(TEST_DT);
        assertThat(result.getTown()).isEqualTo("Athens");
    }
}


