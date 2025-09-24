package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthStats;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;

import static org.junit.jupiter.api.Assertions.*;

class EventMapperTest {
    @Test
    void testBirthEventToBirthOccurrence() {
        EventMapper mapper = new EventMapper();
        BirthEvent birthEvent = new BirthEvent(1L, "John Doe", LocalDate.of(1990, 1, 1), "Springfield");

        BirthStats occurrence = mapper.eventToEntity(birthEvent);

        assertNotNull(occurrence);
        assertEquals(birthEvent.getId(), occurrence.getId());
        assertEquals(birthEvent.getDob(), occurrence.getDob());
        assertEquals(birthEvent.getTown(), occurrence.getTown());
    }
}