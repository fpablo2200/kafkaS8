package kafka.oraclewriter.service;

import kafka.oraclewriter.dto.HorarioEvent;
import kafka.oraclewriter.dto.UbicacionEvent;
import kafka.oraclewriter.entity.Horario;
import kafka.oraclewriter.entity.Ubicacion;
import kafka.oraclewriter.repository.HorarioRepository;
import kafka.oraclewriter.repository.UbicacionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
@Slf4j
public class PersistenciaService {

    private final UbicacionRepository ubicacionRepository;
    private final HorarioRepository horarioRepository;

    /**
     * Persiste un evento de ubicación en Oracle.
     * Verifica idempotencia por eventId (unique constraint).
     */
    @Transactional
    public void guardarUbicacion(UbicacionEvent event) {
        if (event.getEventId() != null && ubicacionRepository.existsByEventId(event.getEventId())) {
            log.warn("[PERSIST] Ubicación duplicada ignorada: eventId={}", event.getEventId());
            return;
        }

        Ubicacion entity = Ubicacion.builder()
                .eventId(event.getEventId())
                .vehiculoId(event.getVehiculoId())
                .lat(event.getLat())
                .lon(event.getLon())
                .timestampEvt(event.getTimestamp())
                .build();

        ubicacionRepository.save(entity);
        log.info("[PERSIST] Ubicación guardada: eventId={}, vehiculoId={}, lat={}, lon={}",
                event.getEventId(), event.getVehiculoId(), event.getLat(), event.getLon());
    }

    /**
     * Persiste un evento de horario en Oracle.
     * Verifica idempotencia por eventId (unique constraint).
     */
    @Transactional
    public void guardarHorario(HorarioEvent event) {
        if (event.getEventId() != null && horarioRepository.existsByEventId(event.getEventId())) {
            log.warn("[PERSIST] Horario duplicado ignorado: eventId={}", event.getEventId());
            return;
        }

        Horario entity = Horario.builder()
                .eventId(event.getEventId())
                .vehiculoId(event.getVehiculoId())
                .evento(event.getEvento())
                .lugar(event.getLugar())
                .timestampEvt(event.getTimestamp())
                .detalle(event.getDetalle())
                .build();

        horarioRepository.save(entity);
        log.info("[PERSIST] Horario guardado: eventId={}, vehiculoId={}, evento={}, lugar={}",
                event.getEventId(), event.getVehiculoId(), event.getEvento(), event.getLugar());
    }
}
