package kafka.oraclewriter.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Entity
@Table(name = "UBICACIONES")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Ubicacion {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false, unique = true, length = 64)
    private String eventId;

    @Column(name = "vehiculo_id", nullable = false, length = 32)
    private String vehiculoId;

    @Column(name = "lat", nullable = false, precision = 10)
    private Double lat;

    @Column(name = "lon", nullable = false, precision = 10)
    private Double lon;

    @Column(name = "timestamp_evt", nullable = false)
    private LocalDateTime timestampEvt;

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    @PrePersist
    public void prePersist() {
        if (createdAt == null) {
            createdAt = LocalDateTime.now();
        }
    }
}
