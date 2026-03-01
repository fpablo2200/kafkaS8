package kafka.ubicaciones.service;

import kafka.ubicaciones.dto.UbicacionEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class UbicacionesProducerService {

    private static final String TOPIC = "ubicaciones_vehiculos";

    private final KafkaTemplate<String, UbicacionEvent> kafkaTemplate;

    /**
     * Publica un evento de ubicación en Kafka.
     * Key = vehiculoId para garantizar orden por vehículo.
     */
    public void publicarUbicacion(UbicacionEvent event) {
        if (event.getEventId() == null) {
            event.setEventId(UUID.randomUUID().toString());
        }
        if (event.getTimestamp() == null) {
            event.setTimestamp(LocalDateTime.now());
        }

        String key = event.getVehiculoId();

        log.info("[PRODUCER] Publicando ubicación: vehiculoId={}, lat={}, lon={}, eventId={}",
                key, event.getLat(), event.getLon(), event.getEventId());

        CompletableFuture<SendResult<String, UbicacionEvent>> future =
                kafkaTemplate.send(TOPIC, key, event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[PRODUCER] Error al publicar evento {}: {}", event.getEventId(), ex.getMessage(), ex);
            } else {
                log.info("[PRODUCER] Evento publicado exitosamente: eventId={}, topic={}, partition={}, offset={}",
                        event.getEventId(),
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
