package kafka.procesador.consumer;

import kafka.procesador.dto.UbicacionEvent;
import kafka.procesador.service.GeofenceService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumer que escucha el tópico ubicaciones_vehiculos
 * y delega el procesamiento al GeofenceService.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class UbicacionesConsumer {

    private final GeofenceService geofenceService;

    @KafkaListener(
            topics = "ubicaciones_vehiculos",
            groupId = "group-ubicaciones-procesador",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumirUbicacion(ConsumerRecord<String, UbicacionEvent> record) {
        UbicacionEvent event = record.value();
        log.info("[CONSUMER] Recibida ubicación: vehiculoId={}, lat={}, lon={}, eventId={}, partition={}, offset={}",
                event.getVehiculoId(), event.getLat(), event.getLon(), event.getEventId(),
                record.partition(), record.offset());

        try {
            geofenceService.procesarUbicacion(event);
        } catch (Exception e) {
            log.error("[CONSUMER] Error procesando ubicación eventId={}: {}",
                    event.getEventId(), e.getMessage(), e);
            // En un escenario real, aquí se enviaría a un DLQ (Dead Letter Queue)
        }
    }
}
