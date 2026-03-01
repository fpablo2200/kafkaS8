package kafka.ubicaciones.controller;

import kafka.ubicaciones.dto.UbicacionEvent;
import kafka.ubicaciones.service.UbicacionesProducerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/ubicaciones")
@RequiredArgsConstructor
@Slf4j
public class UbicacionesController {

    private final UbicacionesProducerService producerService;

    /**
     * POST /ubicaciones
     * Recibe una ubicación de vehículo y la publica en Kafka.
     *
     * Body: {"vehiculoId": "VH-001", "lat": -33.45, "lon": -70.66, "timestamp": "2026-02-25T10:00:00"}
     */
    @PostMapping
    public ResponseEntity<Map<String, String>> publicarUbicacion(@RequestBody UbicacionEvent event) {
        log.info("[CONTROLLER] Recibida solicitud POST /ubicaciones: vehiculoId={}", event.getVehiculoId());

        if (event.getVehiculoId() == null || event.getLat() == null || event.getLon() == null) {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Campos obligatorios: vehiculoId, lat, lon"
            ));
        }

        if (event.getEventId() == null) {
            event.setEventId(UUID.randomUUID().toString());
        }
        if (event.getTimestamp() == null) {
            event.setTimestamp(LocalDateTime.now());
        }

        producerService.publicarUbicacion(event);

        return ResponseEntity.ok(Map.of(
                "status", "PUBLICADO",
                "eventId", event.getEventId(),
                "vehiculoId", event.getVehiculoId()
        ));
    }

    /**
     * POST /ubicaciones/mock
     * Genera y publica una ubicación simulada para un vehículo dado.
     */
    @PostMapping("/mock")
    public ResponseEntity<Map<String, String>> publicarMock(
            @RequestParam(defaultValue = "VH-TEST") String vehiculoId) {

        UbicacionEvent event = UbicacionEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .vehiculoId(vehiculoId)
                .lat(-33.45 + Math.random() * 0.1)
                .lon(-70.66 + Math.random() * 0.1)
                .timestamp(LocalDateTime.now())
                .build();

        log.info("[CONTROLLER] Generando mock para vehículo: {}", vehiculoId);
        producerService.publicarUbicacion(event);

        return ResponseEntity.ok(Map.of(
                "status", "MOCK_PUBLICADO",
                "eventId", event.getEventId(),
                "vehiculoId", vehiculoId
        ));
    }

    /**
     * GET /ubicaciones/health
     * Endpoint de salud simple.
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of("status", "UP", "service", "ms-ubicaciones-producer"));
    }
}
