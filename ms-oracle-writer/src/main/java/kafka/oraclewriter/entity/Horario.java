package kafka.oraclewriter.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Entity
@Table(name = "HORARIOS")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Horario {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false, unique = true, length = 64)
    private String eventId;

    @Column(name = "vehiculo_id", nullable = false, length = 32)
    private String vehiculoId;

    @Column(name = "evento", nullable = false, length = 32)
    private String evento;

    @Column(name = "lugar", nullable = false, length = 128)
    private String lugar;

    @Column(name = "timestamp_evt", nullable = false)
    private LocalDateTime timestampEvt;

    @Column(name = "detalle", length = 512)
    private String detalle;

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    @PrePersist
    public void prePersist() {
        if (createdAt == null) {
            createdAt = LocalDateTime.now();
        }
    }
}
