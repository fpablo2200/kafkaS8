package kafka.oraclewriter.consumer;

import kafka.oraclewriter.dto.UbicacionEvent;
import kafka.oraclewriter.service.PersistenciaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumer que escucha ubicaciones_vehiculos y las persiste en Oracle.
 * Usa consumer group: group-ubicaciones-oracle (independiente del procesador).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class UbicacionesConsumer {

    private final PersistenciaService persistenciaService;

    @KafkaListener(
            topics = "ubicaciones_vehiculos",
            groupId = "group-ubicaciones-oracle",
            containerFactory = "ubicacionListenerFactory"
    )
    public void consumirUbicacion(ConsumerRecord<String, UbicacionEvent> record) {
        UbicacionEvent event = record.value();
        log.info("[ORACLE-CONSUMER] Recibida ubicación: eventId={}, vehiculoId={}, partition={}, offset={}",
                event.getEventId(), event.getVehiculoId(),
                record.partition(), record.offset());

        try {
            persistenciaService.guardarUbicacion(event);
        } catch (Exception e) {
            log.error("[ORACLE-CONSUMER] Error guardando ubicación eventId={}: {}",
                    event.getEventId(), e.getMessage(), e);
        }
    }
}
