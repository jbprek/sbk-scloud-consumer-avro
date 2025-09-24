package foo.kafka.tx.consumer.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

public interface BirthRegistrationRepository extends JpaRepository<BirthRegistration, Long> {
}