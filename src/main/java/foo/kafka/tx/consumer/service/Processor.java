package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthRegistrationRepository;
import jakarta.persistence.EntityManager;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Set;

@Slf4j
@RequiredArgsConstructor
@Service
public class Processor {
    private final BirthRegistrationRepository repository;
    private final EventMapper eventMapper;
    @Autowired
    private Validator validator;

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void process(Message<BirthEvent> event) {
        String topic = (String) event.getHeaders().get(KafkaHeaders.RECEIVED_TOPIC);
        Integer partition = (Integer) event.getHeaders().get(KafkaHeaders.RECEIVED_PARTITION);
        Long offset = (Long) event.getHeaders().get(KafkaHeaders.OFFSET);
        log.debug("[TX] Starting transaction for event: {} (topic={}, partition={}, offset={})", event, topic, partition, offset);
        var entity = eventMapper.eventToEntity(event.getPayload());

        // Validate entity before saving
        Set<ConstraintViolation<Object>> violations = validator.validate(entity);
        if (!violations.isEmpty()) {
            violations.forEach(v -> log.error("[TX] Validation error: {} {}", v.getPropertyPath(), v.getMessage()));
            throw new IllegalArgumentException("Validation failed for BirthRegistration");
        }

        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCompletion(int status) {
                switch (status) {
                    case STATUS_COMMITTED -> log.info("[TX] Transaction committed for event: {} stored as {} (topic={}, partition={}, offset={})", event, entity, topic, partition, offset);
                    case STATUS_ROLLED_BACK -> log.error("[TX] Transaction rolled back for event: {} (topic={}, partition={}, offset={})", event, topic, partition, offset);
                    default -> log.warn("[TX] Transaction status unknown for event: {} (topic={}, partition={}, offset={})", event, topic, partition, offset);
                }
            }
        });

        repository.save(entity);

    }
}
