package kafka.procesador.service;

import kafka.procesador.dto.HorarioEvent;
import kafka.procesador.dto.UbicacionEvent;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Servicio que mantiene estado en memoria por vehículo y detecta
 * cambios de zona (geofence simple) para generar eventos de horario.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class GeofenceService {

    private static final String TOPIC_HORARIOS = "horarios";

    private final KafkaTemplate<String, HorarioEvent> kafkaTemplate;

    /** Estado en memoria: vehiculoId → última zona conocida */
    private final Map<String, String> vehiculoZonaActual = new ConcurrentHashMap<>();

    /** Estado en memoria: vehiculoId → última ubicación */
    private final Map<String, double[]> vehiculoUltimaUbicacion = new ConcurrentHashMap<>();

    /**
     * Definición de geofences simples (zonas de Santiago de Chile).
     * Cada zona tiene: nombre, latMin, latMax, lonMin, lonMax
     */
    private static final List<Zona> ZONAS = List.of(
            new Zona("Terminal Norte",    -33.420, -33.400, -70.660, -70.640),
            new Zona("Estación Central",  -33.470, -33.450, -70.690, -70.670),
            new Zona("Terminal Sur",      -33.520, -33.500, -70.720, -70.700),
            new Zona("Providencia",       -33.445, -33.425, -70.645, -70.625),
            new Zona("San Miguel",        -33.500, -33.480, -70.670, -70.650)
    );

    /**
     * Procesa un evento de ubicación:
     * 1. Determina en qué zona está el vehículo
     * 2. Si cambió de zona → genera evento LLEGADA (y SALIDA de la anterior)
     * 3. Si no está en ninguna zona → marca como "En tránsito"
     */
    public void procesarUbicacion(UbicacionEvent ubicacion) {
        String vehiculoId = ubicacion.getVehiculoId();
        double lat = ubicacion.getLat();
        double lon = ubicacion.getLon();

        // Determinar zona actual
        String zonaDetectada = detectarZona(lat, lon);
        String zonaAnterior = vehiculoZonaActual.get(vehiculoId);

        log.debug("[GEOFENCE] Vehículo {} en ({}, {}) → zona: {} (anterior: {})",
                vehiculoId, lat, lon, zonaDetectada, zonaAnterior);

        // Detectar cambio de zona
        if (zonaDetectada != null && !zonaDetectada.equals(zonaAnterior)) {
            // LLEGADA a nueva zona
            HorarioEvent llegada = HorarioEvent.builder()
                    .eventId(UUID.randomUUID().toString())
                    .vehiculoId(vehiculoId)
                    .evento("LLEGADA")
                    .lugar(zonaDetectada)
                    .timestamp(ubicacion.getTimestamp() != null ? ubicacion.getTimestamp() : LocalDateTime.now())
                    .detalle(String.format("Vehículo %s llegó a %s (lat=%.6f, lon=%.6f)",
                            vehiculoId, zonaDetectada, lat, lon))
                    .build();

            publicarHorario(llegada);

            // SALIDA de zona anterior (si había una)
            if (zonaAnterior != null && !zonaAnterior.equals("En tránsito")) {
                HorarioEvent salida = HorarioEvent.builder()
                        .eventId(UUID.randomUUID().toString())
                        .vehiculoId(vehiculoId)
                        .evento("SALIDA")
                        .lugar(zonaAnterior)
                        .timestamp(ubicacion.getTimestamp() != null ? ubicacion.getTimestamp() : LocalDateTime.now())
                        .detalle(String.format("Vehículo %s salió de %s hacia %s",
                                vehiculoId, zonaAnterior, zonaDetectada))
                        .build();

                publicarHorario(salida);
            }

            vehiculoZonaActual.put(vehiculoId, zonaDetectada);

        } else if (zonaDetectada == null && zonaAnterior != null && !zonaAnterior.equals("En tránsito")) {
            // Salió de zona, ahora en tránsito
            HorarioEvent salida = HorarioEvent.builder()
                    .eventId(UUID.randomUUID().toString())
                    .vehiculoId(vehiculoId)
                    .evento("SALIDA")
                    .lugar(zonaAnterior)
                    .timestamp(ubicacion.getTimestamp() != null ? ubicacion.getTimestamp() : LocalDateTime.now())
                    .detalle(String.format("Vehículo %s salió de %s, ahora en tránsito",
                            vehiculoId, zonaAnterior))
                    .build();

            publicarHorario(salida);
            vehiculoZonaActual.put(vehiculoId, "En tránsito");

        } else if (zonaDetectada == null && zonaAnterior == null) {
            vehiculoZonaActual.put(vehiculoId, "En tránsito");
        }

        // Guardar última ubicación
        vehiculoUltimaUbicacion.put(vehiculoId, new double[]{lat, lon});
    }

    /**
     * Detecta en qué zona se encuentra una coordenada.
     * Retorna null si no está en ninguna zona definida.
     */
    private String detectarZona(double lat, double lon) {
        for (Zona zona : ZONAS) {
            if (lat >= zona.latMin && lat <= zona.latMax
                    && lon >= zona.lonMin && lon <= zona.lonMax) {
                return zona.nombre;
            }
        }
        return null;
    }

    private void publicarHorario(HorarioEvent event) {
        log.info("[GEOFENCE] Publicando horario: vehiculoId={}, evento={}, lugar={}, eventId={}",
                event.getVehiculoId(), event.getEvento(), event.getLugar(), event.getEventId());

        CompletableFuture<SendResult<String, HorarioEvent>> future =
                kafkaTemplate.send(TOPIC_HORARIOS, event.getVehiculoId(), event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[GEOFENCE] Error al publicar horario {}: {}", event.getEventId(), ex.getMessage(), ex);
            } else {
                log.info("[GEOFENCE] Horario publicado: eventId={}, partition={}, offset={}",
                        event.getEventId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }

    @Data
    @AllArgsConstructor
    private static class Zona {
        private String nombre;
        private double latMin;
        private double latMax;
        private double lonMin;
        private double lonMax;
    }
}
