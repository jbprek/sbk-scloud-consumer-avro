package foo.kafka.tx.consumer.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Past;
import jakarta.validation.constraints.Size;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

import java.time.LocalDate;

@Getter
@Setter
@ToString
@Entity
@Table(name = "birth_stats")
public class BirthRegistration {
    @Id
    @NotNull
    @Column(name = "reg_id", nullable = false)
    private Long id;

    @Column(name = "dob")
    @NotNull(message = "The date must not be null")
    @Past(message = "The date must be in the past")
    private LocalDate dob;

    @Size(max = 50)
    @NotNull(message = "The town must not be null")
    @Column(name = "town", length = 50)
    private String town;

}