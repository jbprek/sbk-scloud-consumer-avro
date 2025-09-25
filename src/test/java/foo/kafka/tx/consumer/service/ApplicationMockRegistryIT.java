package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthRegistrationRepository;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.annotation.Transactional;

import java.io.ByteArrayOutputStream;
import java.time.LocalDate;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;

@ActiveProfiles("mock-registry")
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"birth.register.dummy"})
@DirtiesContext
@Transactional
class ApplicationMockRegistryIT {
    public static final LocalDate TEST_DT = LocalDate.parse("2025-05-20");
    public static final long TEST_ID = 123L;
//    @Autowired
//    private Processor processor;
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
//
//    private byte[] serializeAvro(BirthEvent event) throws Exception {
//        SpecificDatumWriter<BirthEvent> writer = new SpecificDatumWriter<>(BirthEvent.class);
//        ByteArrayOutputStream out = new ByteArrayOutputStream();
//        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
//        writer.write(event, encoder);
//        encoder.flush();
//        return out.toByteArray();
//    }
//
//    @TestConfiguration
//    static class KafkaByteArrayProducerConfig {
//        @Bean
//        public KafkaTemplate<String, byte[]> kafkaTemplate(@Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrapServers) {
//            Map<String, Object> props = new HashMap<>();
//            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
//            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
//            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
//            return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
//        }
//    }



    @Test
    void testProcessPersistsEntityViaKafka() throws Exception {
        BirthEvent event = BirthEvent.newBuilder()
            .setId(TEST_ID)
            .setName("Jane Doe")
            .setDob(TEST_DT)
            .setTown("Athens")
            .build();
//        byte[] avroBytes = serializeAvro(event);
        kafkaTemplate.send(topic, event);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            var result = repository.findById(TEST_ID).orElse(null);
            assertThat(result).isNotNull();
            assertThat(result.getDob()).isEqualTo(TEST_DT);
            assertThat(result.getTown()).isEqualTo("Athens");
        });
    }

    @Test
    void testTransactionRollbackOnDbError() throws Exception {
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
