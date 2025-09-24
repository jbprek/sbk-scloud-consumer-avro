package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthStats;
import org.springframework.stereotype.Component;

@Component
public class EventMapper {

    public BirthStats eventToEntity(BirthEvent event) {
        if ( event == null ) {
            return null;
        }

        BirthStats birthStats = new BirthStats();

        birthStats.setId( event.getId() );
        birthStats.setDob( event.getDob() );
        birthStats.setTown( event.getTown() );

        return birthStats;
    }
}
