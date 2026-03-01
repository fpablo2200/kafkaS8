package kafka.oraclewriter.controller;

import kafka.oraclewriter.entity.ResumenDiario;
import kafka.oraclewriter.service.ResumenService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/resumen")
@RequiredArgsConstructor
@Slf4j
public class ResumenController {

    private final ResumenService resumenService;

    /**
     * POST /resumen/generar?fecha=2026-02-25
     * Genera el resumen diario para la fecha indicada.
     * Si no se indica fecha, usa la fecha actual.
     */
    @PostMapping("/generar")
    public ResponseEntity<Map<String, Object>> generarResumen(
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate fecha) {

        if (fecha == null) {
            fecha = LocalDate.now();
        }

        log.info("[CONTROLLER] Solicitud de generación de resumen para fecha: {}", fecha);

        List<ResumenDiario> resumenes = resumenService.generarResumen(fecha);

        return ResponseEntity.ok(Map.of(
                "status", "GENERADO",
                "fecha", fecha.toString(),
                "totalVehiculos", resumenes.size(),
                "resumenes", resumenes.stream().map(r -> Map.of(
                        "vehiculoId", r.getVehiculoId(),
                        "generadoAl", r.getGeneradoAl().toString(),
                        "resumenTexto", r.getResumenTexto()
                )).toList()
        ));
    }

    /**
     * GET /resumen/consultar?fecha=2026-02-25
     * Consulta resúmenes ya generados para una fecha.
     */
    @GetMapping("/consultar")
    public ResponseEntity<Map<String, Object>> consultarResumen(
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate fecha) {

        log.info("[CONTROLLER] Consulta de resumen para fecha: {}", fecha);

        List<ResumenDiario> resumenes = resumenService.consultarResumenes(fecha);

        if (resumenes.isEmpty()) {
            return ResponseEntity.ok(Map.of(
                    "status", "SIN_DATOS",
                    "fecha", fecha.toString(),
                    "mensaje", "No hay resúmenes generados para esta fecha. Use POST /resumen/generar"
            ));
        }

        return ResponseEntity.ok(Map.of(
                "status", "OK",
                "fecha", fecha.toString(),
                "totalVehiculos", resumenes.size(),
                "resumenes", resumenes.stream().map(r -> Map.of(
                        "vehiculoId", r.getVehiculoId(),
                        "generadoAl", r.getGeneradoAl().toString(),
                        "resumenTexto", r.getResumenTexto()
                )).toList()
        ));
    }

    /**
     * GET /resumen/health
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of("status", "UP", "service", "ms-oracle-writer"));
    }
}
