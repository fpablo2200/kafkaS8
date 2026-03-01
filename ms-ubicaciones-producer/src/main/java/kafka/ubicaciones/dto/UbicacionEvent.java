package kafka.ubicaciones.dto;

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
public class UbicacionEvent {

    /** Identificador único del evento (UUID) para idempotencia */
    private String eventId;

    /** Identificador del vehículo */
    private String vehiculoId;

    /** Latitud */
    private Double lat;

    /** Longitud */
    private Double lon;

    /** Timestamp del evento */
    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private LocalDateTime timestamp;
}
