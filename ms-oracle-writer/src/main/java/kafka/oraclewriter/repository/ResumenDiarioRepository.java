package kafka.oraclewriter.repository;

import kafka.oraclewriter.entity.ResumenDiario;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

@Repository
public interface ResumenDiarioRepository extends JpaRepository<ResumenDiario, Long> {

    Optional<ResumenDiario> findByFechaAndVehiculoId(LocalDate fecha, String vehiculoId);

    List<ResumenDiario> findByFechaOrderByVehiculoIdAsc(LocalDate fecha);

    boolean existsByFechaAndVehiculoId(LocalDate fecha, String vehiculoId);
}
