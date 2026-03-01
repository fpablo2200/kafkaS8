package kafka.procesador.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class HorarioEvent {

    /** Identificador único del evento (UUID) para idempotencia */
    private String eventId;

    /** Identificador del vehículo */
    private String vehiculoId;

    /** Tipo de evento: LLEGADA, SALIDA, CAMBIO_ZONA */
    private String evento;

    /** Nombre del lugar/zona */
    private String lugar;

    /** Timestamp del evento */
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime timestamp;

    /** Detalle adicional */
    private String detalle;
}
