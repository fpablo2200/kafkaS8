package kafka.oraclewriter.consumer;

import kafka.oraclewriter.dto.HorarioEvent;
import kafka.oraclewriter.service.PersistenciaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumer que escucha horarios y los persiste en Oracle.
 * Usa consumer group: group-horarios-oracle.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class HorariosConsumer {

    private final PersistenciaService persistenciaService;

    @KafkaListener(
            topics = "horarios",
            groupId = "group-horarios-oracle",
            containerFactory = "horarioListenerFactory"
    )
    public void consumirHorario(ConsumerRecord<String, HorarioEvent> record) {
        HorarioEvent event = record.value();
        log.info("[ORACLE-CONSUMER] Recibido horario: eventId={}, vehiculoId={}, evento={}, lugar={}, partition={}, offset={}",
                event.getEventId(), event.getVehiculoId(), event.getEvento(), event.getLugar(),
                record.partition(), record.offset());

        try {
            persistenciaService.guardarHorario(event);
        } catch (Exception e) {
            log.error("[ORACLE-CONSUMER] Error guardando horario eventId={}: {}",
                    event.getEventId(), e.getMessage(), e);
        }
    }
}
