package kafka.ubicaciones.service;

import kafka.ubicaciones.dto.UbicacionEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Random;
import java.util.UUID;

/**
 * Scheduler que simula el envío periódico de ubicaciones de vehículos.
 * Genera coordenadas aleatorias dentro de zonas predefinidas de Santiago de Chile.
 * Se activa/desactiva con la propiedad mock.scheduler.enabled
 */
@Component
@RequiredArgsConstructor
@Slf4j
@ConditionalOnProperty(name = "mock.scheduler.enabled", havingValue = "true", matchIfMissing = true)
public class MockScheduler {

    private final UbicacionesProducerService producerService;
    private final Random random = new Random();

    /** Vehículos simulados */
    private static final List<String> VEHICULOS = List.of("VH-001", "VH-002", "VH-003", "VH-004", "VH-005");

    /** Zonas de Santiago de Chile para simulación */
    private static final double[][] ZONAS = {
            {-33.410, -70.650},  // Terminal Norte
            {-33.460, -70.680},  // Estación Central
            {-33.510, -70.710},  // Terminal Sur
            {-33.435, -70.635},  // Providencia
            {-33.490, -70.660},  // San Miguel
    };

    @Scheduled(fixedDelayString = "${mock.scheduler.interval-ms:5000}")
    public void generarUbicacionesMock() {
        String vehiculoId = VEHICULOS.get(random.nextInt(VEHICULOS.size()));
        double[] zona = ZONAS[random.nextInt(ZONAS.length)];

        // Agregar variación aleatoria pequeña (simula movimiento)
        double lat = zona[0] + (random.nextDouble() - 0.5) * 0.02;
        double lon = zona[1] + (random.nextDouble() - 0.5) * 0.02;

        UbicacionEvent event = UbicacionEvent.builder()
                .eventId(UUID.randomUUID().toString())
                .vehiculoId(vehiculoId)
                .lat(Math.round(lat * 1_000_000.0) / 1_000_000.0)
                .lon(Math.round(lon * 1_000_000.0) / 1_000_000.0)
                .timestamp(LocalDateTime.now())
                .build();

        log.debug("[MOCK] Generando ubicación simulada para vehículo {}", vehiculoId);
        producerService.publicarUbicacion(event);
    }
}
