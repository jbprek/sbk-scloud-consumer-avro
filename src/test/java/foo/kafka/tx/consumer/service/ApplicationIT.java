package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthRegistrationRepository;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"birth.register.dummy"})
@DirtiesContext
@Transactional
class ApplicationIT {
    public static final LocalDate TEST_DT = LocalDate.parse("2025-05-20");
    public static final String TEST_ID = "123";
    public static final Long TEST_PK = 123L;

    @Autowired
    private BirthRegistrationRepository repository;

    @Autowired
    private KafkaTemplate<String, BirthEvent> kafkaTemplate;

    private String topic = "birth.register.dummy";

    @MockitoSpyBean
    private BirthRegistrationRepository mockRepository;

    @AfterEach
    void resetSchemaRegistry() {
        MockSchemaRegistry.dropScope("test-scope");
    }

    @Test
    void testProcessPersistsEntityViaKafka()  {
        BirthEvent event = BirthEvent.newBuilder()
                .setId(TEST_ID)
                .setName("Jane Doe")
                .setDob(TEST_DT)
                .setTown("Athens")
                .build();
        kafkaTemplate.send(topic, event);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            var result = repository.findById(TEST_PK).orElse(null);
            assertThat(result).isNotNull();
            assertThat(result.getDob()).isEqualTo(TEST_DT);
            assertThat(result.getTown()).isEqualTo("Athens");
        });
    }

    @Test
    void testTransactionRollbackOnDbError()  {
        BirthEvent event = BirthEvent.newBuilder()
                .setId(TEST_ID)
                .setName("Jane Doe")
                .setDob(TEST_DT)
                .setTown("Athens")
                .build();
        doThrow(new RuntimeException("Simulated DB error")).when(mockRepository).save(org.mockito.ArgumentMatchers.any());
        kafkaTemplate.send(topic, event);

        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            var result = mockRepository.findById(TEST_PK).orElse(null);
            assertThat(result).isNull(); // Entity should NOT be persisted
        });
    }

    @Test
    void testValidationErrorPreventsPersistence()  {
        BirthEvent event = BirthEvent.newBuilder()
                .setId(null)
                .setName("George") // Invalid: blank name
                .setDob(TEST_DT)
                .setTown("Athens")
                .build();
        kafkaTemplate.send(topic, event);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            var result = repository.findById(TEST_PK).orElse(null);
            assertThat(result).isNull(); // Entity should NOT be persisted due to validation error
        });
    }
}
