package kafka.oraclewriter.repository;

import kafka.oraclewriter.entity.Ubicacion;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public interface UbicacionRepository extends JpaRepository<Ubicacion, Long> {

    Optional<Ubicacion> findByEventId(String eventId);

    boolean existsByEventId(String eventId);

    List<Ubicacion> findByVehiculoIdOrderByTimestampEvtAsc(String vehiculoId);

    @Query("SELECT u FROM Ubicacion u WHERE u.vehiculoId = :vehiculoId " +
           "AND u.timestampEvt BETWEEN :inicio AND :fin ORDER BY u.timestampEvt ASC")
    List<Ubicacion> findByVehiculoIdAndFecha(
            @Param("vehiculoId") String vehiculoId,
            @Param("inicio") LocalDateTime inicio,
            @Param("fin") LocalDateTime fin);

    @Query("SELECT DISTINCT u.vehiculoId FROM Ubicacion u " +
           "WHERE u.timestampEvt BETWEEN :inicio AND :fin")
    List<String> findVehiculosActivosEnFecha(
            @Param("inicio") LocalDateTime inicio,
            @Param("fin") LocalDateTime fin);
}
