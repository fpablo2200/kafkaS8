package kafka.oraclewriter.service;

import kafka.oraclewriter.entity.Horario;
import kafka.oraclewriter.entity.ResumenDiario;
import kafka.oraclewriter.entity.Ubicacion;
import kafka.oraclewriter.repository.HorarioRepository;
import kafka.oraclewriter.repository.ResumenDiarioRepository;
import kafka.oraclewriter.repository.UbicacionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Optional;

/**
 * Servicio que genera resúmenes diarios por vehículo.
 * - Consulta las ubicaciones y horarios del día.
 * - Genera un texto resumen agregado por vehículo, ordenado por hora.
 * - Guarda en tabla RESUMEN_DIARIO.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ResumenService {

    private final UbicacionRepository ubicacionRepository;
    private final HorarioRepository horarioRepository;
    private final ResumenDiarioRepository resumenDiarioRepository;

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("HH:mm:ss");

    /**
     * Genera resumen diario automáticamente a las 23:00 (configurable vía resumen.cron).
     * Procesa el día actual.
     */
    @Scheduled(cron = "${resumen.cron:0 0 23 * * ?}")
    public void generarResumenDiarioScheduled() {
        LocalDate hoy = LocalDate.now();
        log.info("[RESUMEN] Ejecutando generación automática de resumen para fecha: {}", hoy);
        generarResumen(hoy);
    }

    /**
     * Genera el resumen para una fecha específica.
     * Puede invocarse vía endpoint o vía scheduler.
     */
    @Transactional
    public List<ResumenDiario> generarResumen(LocalDate fecha) {
        LocalDateTime inicio = fecha.atStartOfDay();
        LocalDateTime fin = fecha.atTime(LocalTime.MAX);

        log.info("[RESUMEN] Generando resumen para fecha: {} (desde {} hasta {})", fecha, inicio, fin);

        // Obtener vehículos activos en esa fecha
        List<String> vehiculos = ubicacionRepository.findVehiculosActivosEnFecha(inicio, fin);

        if (vehiculos.isEmpty()) {
            log.info("[RESUMEN] No se encontraron vehículos activos para la fecha: {}", fecha);
            return List.of();
        }

        log.info("[RESUMEN] Vehículos activos encontrados: {}", vehiculos);

        List<ResumenDiario> resumenes = vehiculos.stream().map(vehiculoId -> {
            // Consultar datos del día para este vehículo
            List<Ubicacion> ubicaciones = ubicacionRepository.findByVehiculoIdAndFecha(vehiculoId, inicio, fin);
            List<Horario> horarios = horarioRepository.findByVehiculoIdAndFecha(vehiculoId, inicio, fin);

            // Construir texto resumen
            StringBuilder sb = new StringBuilder();
            sb.append("=== RESUMEN DIARIO ===\n");
            sb.append(String.format("Vehículo: %s\n", vehiculoId));
            sb.append(String.format("Fecha: %s\n", fecha));
            sb.append(String.format("Total ubicaciones registradas: %d\n", ubicaciones.size()));
            sb.append(String.format("Total eventos de horario: %d\n\n", horarios.size()));

            // Lista de horarios/eventos ordenados por hora
            if (!horarios.isEmpty()) {
                sb.append("--- EVENTOS DE HORARIO ---\n");
                horarios.forEach(h -> {
                    sb.append(String.format("  [%s] %s en '%s' - %s\n",
                            h.getTimestampEvt().format(FMT),
                            h.getEvento(),
                            h.getLugar(),
                            h.getDetalle() != null ? h.getDetalle() : ""));
                });
                sb.append("\n");
            }

            // Lugares visitados (únicos)
            List<String> lugaresVisitados = horarios.stream()
                    .filter(h -> "LLEGADA".equals(h.getEvento()))
                    .map(Horario::getLugar)
                    .distinct()
                    .toList();

            if (!lugaresVisitados.isEmpty()) {
                sb.append("--- LUGARES VISITADOS ---\n");
                lugaresVisitados.forEach(lugar ->
                        sb.append(String.format("  - %s\n", lugar)));
                sb.append("\n");
            }

            // Resumen de rango de coordenadas
            if (!ubicaciones.isEmpty()) {
                double minLat = ubicaciones.stream().mapToDouble(Ubicacion::getLat).min().orElse(0);
                double maxLat = ubicaciones.stream().mapToDouble(Ubicacion::getLat).max().orElse(0);
                double minLon = ubicaciones.stream().mapToDouble(Ubicacion::getLon).min().orElse(0);
                double maxLon = ubicaciones.stream().mapToDouble(Ubicacion::getLon).max().orElse(0);
                sb.append(String.format("--- RANGO DE COORDENADAS ---\n"));
                sb.append(String.format("  Lat: [%.6f, %.6f]\n", minLat, maxLat));
                sb.append(String.format("  Lon: [%.6f, %.6f]\n", minLon, maxLon));
            }

            String resumenTexto = sb.toString();
            log.debug("[RESUMEN] Resumen generado para {}: {} caracteres", vehiculoId, resumenTexto.length());

            // Guardar o actualizar resumen (upsert por fecha+vehiculoId)
            Optional<ResumenDiario> existente = resumenDiarioRepository
                    .findByFechaAndVehiculoId(fecha, vehiculoId);

            ResumenDiario resumen;
            if (existente.isPresent()) {
                resumen = existente.get();
                resumen.setResumenTexto(resumenTexto);
                resumen.setGeneradoAl(LocalDateTime.now());
                log.info("[RESUMEN] Actualizado resumen existente para {} en fecha {}", vehiculoId, fecha);
            } else {
                resumen = ResumenDiario.builder()
                        .fecha(fecha)
                        .vehiculoId(vehiculoId)
                        .resumenTexto(resumenTexto)
                        .build();
                log.info("[RESUMEN] Creado nuevo resumen para {} en fecha {}", vehiculoId, fecha);
            }

            return resumenDiarioRepository.save(resumen);
        }).toList();

        log.info("[RESUMEN] Generación completada: {} resúmenes para fecha {}", resumenes.size(), fecha);
        return resumenes;
    }

    /**
     * Consulta resúmenes ya generados para una fecha.
     */
    public List<ResumenDiario> consultarResumenes(LocalDate fecha) {
        return resumenDiarioRepository.findByFechaOrderByVehiculoIdAsc(fecha);
    }
}
