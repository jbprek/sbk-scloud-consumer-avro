package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthRegistrationRepository;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import lombok.extern.slf4j.Slf4j;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.LocalDate;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;

@Slf4j
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"birth.register.dummy"})
@DirtiesContext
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
        repository.deleteAll();
    }

    @BeforeEach
    void cleanUpTestRows() {
        repository.deleteAll();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> repository.count() == 0);
        log.info("DB Count after cleanup {}", repository.count());
    }

    @Test
    void testProcessPersistsEntityViaKafka()  {
        log.info("DB Count before test {}",repository.count());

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
        log.info("DB Count before test {}",repository.count());
        BirthEvent event = BirthEvent.newBuilder()
                .setId(TEST_ID)
                .setName("Jane Doe")
                .setDob(TEST_DT)
                .setTown("Athens")
                .build();
        doThrow(new RuntimeException("Simulated DB error")).when(mockRepository).save(org.mockito.ArgumentMatchers.any());
        kafkaTemplate.send(topic, event);

        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(repository.count()).isEqualTo(0);
//
//            var result = mockRepository.findById(TEST_PK).orElse(null);
//            assertThat(result).isNull(); // Entity should NOT be persisted
        });

    }

    @Test
    void testValidationErrorPreventsPersistence()  {
        log.info("DB Count before test {}",repository.count());

        BirthEvent event = BirthEvent.newBuilder()
                .setId(null)
                .setName("George") // Invalid: blank name
                .setDob(TEST_DT)
                .setTown("Athens")
                .build();
        kafkaTemplate.send(topic, event);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(repository.count()).isEqualTo(0);

        });

    }
}
