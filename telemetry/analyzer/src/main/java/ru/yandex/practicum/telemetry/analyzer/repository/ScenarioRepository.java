package ru.yandex.practicum.telemetry.analyzer.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;

import java.util.List;
import java.util.Optional;

public interface ScenarioRepository extends JpaRepository<Scenario, Long> {

    @Query("SELECT DISTINCT s FROM Scenario s "
            + "LEFT JOIN FETCH s.conditions "
            + "LEFT JOIN FETCH s.actions "
            + "WHERE s.hubId = :hubId")
    List<Scenario> findByHubId(@Param("hubId") String hubId);

    Optional<Scenario> findByHubIdAndName(String hubId, String name);

    @Modifying
    @Transactional
    @Query(value = "DELETE FROM scenario_conditions WHERE sensor_id = :sensorId", nativeQuery = true)
    void deleteConditionsBySensorId(@Param("sensorId") String sensorId);

    @Modifying
    @Transactional
    @Query(value = "DELETE FROM scenario_actions WHERE sensor_id = :sensorId", nativeQuery = true)
    void deleteActionsBySensorId(@Param("sensorId") String sensorId);
}
