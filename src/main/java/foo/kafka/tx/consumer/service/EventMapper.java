package foo.kafka.tx.consumer.service;

import foo.avro.birth.BirthEvent;
import foo.kafka.tx.consumer.persistence.BirthRegistration;
import org.springframework.stereotype.Component;

@Component
public class EventMapper {

    public BirthRegistration eventToEntity(BirthEvent event) {
        if ( event == null ) {
            return null;
        }

        BirthRegistration birthRegistration = new BirthRegistration();

        birthRegistration.setId( event.getId() == null ? null : Long.parseLong(event.getId()) );
        birthRegistration.setDob( event.getDob() );
        birthRegistration.setTown( event.getTown() );

        return birthRegistration;
    }
}
