package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthRegistrationRepository;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import java.util.Set;

@Slf4j
@RequiredArgsConstructor
@Service
public class Processor {
    private final BirthRegistrationRepository repository;
    private final EventMapper eventMapper;
    private final Validator validator;
    private final PlatformTransactionManager transactionManager;

    public void process(Message<BirthEvent> event) {
        String topic = (String) event.getHeaders().get(KafkaHeaders.RECEIVED_TOPIC);
        Integer partition = (Integer) event.getHeaders().get(KafkaHeaders.RECEIVED_PARTITION);
        Long offset = (Long) event.getHeaders().get(KafkaHeaders.OFFSET);
        log.debug("[TX] Starting transaction for event: {} (topic={}, partition={}, offset={})", event, topic, partition, offset);

        var entity = eventMapper.eventToEntity(event.getPayload());
        log.debug("[TX] Mapped event to entity: {}", entity);

        TransactionStatus status = transactionManager.getTransaction(new DefaultTransactionDefinition());
        try {
            // Validate entity before saving
            log.debug("[TX] Validating entity before save");
            Set<ConstraintViolation<Object>> violations = validator.validate(entity);
            if (!violations.isEmpty()) {
                violations.forEach(v -> log.error("[TX] Validation error: {} {}", v.getPropertyPath(), v.getMessage()));
                log.error("[TX] Throwing IllegalArgumentException due to validation errors");
                throw new IllegalArgumentException("Validation failed for BirthRegistration");
            }
            log.debug("[TX] Validation passed, saving entity");
            repository.save(entity);
            log.debug("[TX] Entity saved successfully");
            transactionManager.commit(status);
            log.info("[TX] Transaction committed for event: {} stored as {} (topic={}, partition={}, offset={})", event, entity, topic, partition, offset);
        } catch (Exception e) {
            transactionManager.rollback(status);
            log.error("[TX] Transaction rolled back for event: {} (topic={}, partition={}, offset={}) due to: {}", event, topic, partition, offset, e.getMessage());
            throw e;
        }
    }
}
