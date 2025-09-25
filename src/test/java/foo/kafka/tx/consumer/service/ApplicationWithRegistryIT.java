package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthRegistrationRepository;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.annotation.Transactional;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDate;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;

// Works Only if registry is running (schema-registry:8081)
@ActiveProfiles("test")
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"birth.register.dummy"})
@DirtiesContext
@Transactional
class ApplicationWithRegistryIT {
    private static final Logger log = LoggerFactory.getLogger(ApplicationWithRegistryIT.class);
    public static final LocalDate TEST_DT = LocalDate.parse("2025-05-20");
    public static final long TEST_ID = 123L;
//    @Autowired
//    private Processor processor;
    @Autowired
    private BirthRegistrationRepository repository;
//    @Autowired
//    private EventMapper eventMapper;
    @Autowired
    private KafkaTemplate<String, BirthEvent> kafkaTemplate;
//    @Value("${spring.cloud.stream.bindings.processBirthEvent-in-0.destination}")
    private String topic = "birth.register.dummy";

    @MockitoSpyBean
    private BirthRegistrationRepository mockRepository;

    @Autowired
    private Environment environment;



    @Test
    void testProcessPersistsEntityViaKafka() {
        // Verify active profiles and schema registry URL
        String[] activeProfiles = environment.getActiveProfiles();
        String registryUrl = environment.getProperty("spring.kafka.properties.schema.registry.url");
        log.info("Active profiles: {}", (Object) activeProfiles);
        log.info("Schema Registry URL: {}", registryUrl);
        assertThat(activeProfiles).contains("test");
        assertThat(registryUrl).isEqualTo("http://localhost:8081");

        BirthEvent event = BirthEvent.newBuilder()
            .setId(TEST_ID)
            .setName("Jane Doe")
            .setDob(TEST_DT)
            .setTown("Athens")
            .build();
        kafkaTemplate.send(topic, event);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            var result = repository.findById(TEST_ID).orElse(null);
            assertThat(result).isNotNull();
            assertThat(result.getDob()).isEqualTo(TEST_DT);
            assertThat(result.getTown()).isEqualTo("Athens");
        });
    }

    @Test
    void testTransactionRollbackOnDbError() {
        BirthEvent event = BirthEvent.newBuilder()
            .setId(TEST_ID)
            .setName("Jane Doe")
            .setDob(TEST_DT)
            .setTown("Athens")
            .build();
        doThrow(new RuntimeException("Simulated DB error")).when(mockRepository).save(org.mockito.ArgumentMatchers.any());
        kafkaTemplate.send(topic, event);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            var result = mockRepository.findById(TEST_ID).orElse(null);
            assertThat(result).isNull(); // Entity should NOT be persisted
        });
    }
}
