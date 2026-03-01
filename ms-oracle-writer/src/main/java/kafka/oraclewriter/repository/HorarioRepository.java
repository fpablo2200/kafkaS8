package kafka.oraclewriter.repository;

import kafka.oraclewriter.entity.Horario;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public interface HorarioRepository extends JpaRepository<Horario, Long> {

    Optional<Horario> findByEventId(String eventId);

    boolean existsByEventId(String eventId);

    List<Horario> findByVehiculoIdOrderByTimestampEvtAsc(String vehiculoId);

    @Query("SELECT h FROM Horario h WHERE h.vehiculoId = :vehiculoId " +
           "AND h.timestampEvt BETWEEN :inicio AND :fin ORDER BY h.timestampEvt ASC")
    List<Horario> findByVehiculoIdAndFecha(
            @Param("vehiculoId") String vehiculoId,
            @Param("inicio") LocalDateTime inicio,
            @Param("fin") LocalDateTime fin);
}
