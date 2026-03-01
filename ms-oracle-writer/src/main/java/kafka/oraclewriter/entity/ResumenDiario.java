package kafka.oraclewriter.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDate;
import java.time.LocalDateTime;

@Entity
@Table(name = "RESUMEN_DIARIO")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ResumenDiario {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "fecha", nullable = false)
    private LocalDate fecha;

    @Column(name = "vehiculo_id", nullable = false, length = 32)
    private String vehiculoId;

    @Lob
    @Column(name = "resumen_texto")
    private String resumenTexto;

    @Column(name = "generado_al")
    private LocalDateTime generadoAl;

    @PrePersist
    public void prePersist() {
        if (generadoAl == null) {
            generadoAl = LocalDateTime.now();
        }
    }
}
