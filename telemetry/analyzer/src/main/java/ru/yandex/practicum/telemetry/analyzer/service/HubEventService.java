package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;
import ru.yandex.practicum.telemetry.analyzer.model.Sensor;
import ru.yandex.practicum.telemetry.analyzer.model.enums.ActionType;
import ru.yandex.practicum.telemetry.analyzer.model.enums.ConditionOperation;
import ru.yandex.practicum.telemetry.analyzer.model.enums.ConditionType;
import ru.yandex.practicum.telemetry.analyzer.repository.ActionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class HubEventService {

    private final SensorRepository sensorRepository;
    private final ScenarioRepository scenarioRepository;
    private final ConditionRepository conditionRepository;
    private final ActionRepository actionRepository;

    @Transactional
    public void processEvent(HubEventAvro event) {
        if (event.getPayload() instanceof DeviceAddedEventAvro added) {
            handleDeviceAdded(event.getHubId(), added);
        } else if (event.getPayload() instanceof DeviceRemovedEventAvro removed) {
            handleDeviceRemoved(removed);
        } else if (event.getPayload() instanceof ScenarioAddedEventAvro added) {
            handleScenarioAdded(event.getHubId(), added);
        } else if (event.getPayload() instanceof ScenarioRemovedEventAvro removed) {
            handleScenarioRemoved(event.getHubId(), removed);
        } else {
            log.warn("Неизвестное событие хаба {}", event.getHubId());
        }
    }

    private void handleDeviceAdded(String hubId, DeviceAddedEventAvro added) {
        String sensorId = added.getId();
        Optional<Sensor> existing = sensorRepository.findById(sensorId);
        if (existing.isEmpty()) {
            Sensor sensor = new Sensor();
            sensor.setId(sensorId);
            sensor.setHubId(hubId);
            sensorRepository.save(sensor);
            log.info("Добавлен датчик {} хаба {}", sensorId, hubId);
            return;
        }

        Sensor sensor = existing.get();
        if (Objects.equals(sensor.getHubId(), hubId)) {
            log.debug("Датчик {} уже есть в хабе {}", sensorId, hubId);
            return;
        }

        String oldHubId = sensor.getHubId();
        scenarioRepository.deleteConditionsBySensorId(sensorId);
        scenarioRepository.deleteActionsBySensorId(sensorId);
        sensor.setHubId(hubId);
        sensorRepository.save(sensor);
        log.warn("Датчик {} перенесён из хаба {} в хаб {}", sensorId, oldHubId, hubId);
    }

    private void handleDeviceRemoved(DeviceRemovedEventAvro removed) {
        String sensorId = removed.getId();
        if (!sensorRepository.existsById(sensorId)) {
            log.debug("Датчик {} уже отсутствует в БД", sensorId);
            return;
        }

        scenarioRepository.deleteConditionsBySensorId(sensorId);
        scenarioRepository.deleteActionsBySensorId(sensorId);
        sensorRepository.deleteById(sensorId);
        log.info("Удалён датчик {}", sensorId);
    }

    private void handleScenarioAdded(String hubId, ScenarioAddedEventAvro added) {
        if (added.getConditions().isEmpty() || added.getActions().isEmpty()) {
            log.warn("Сценарий '{}' хаба {} пропущен: пустые условия или действия", added.getName(), hubId);
            return;
        }

        Set<String> sensorIds = new HashSet<>();
        added.getConditions().forEach(condition -> sensorIds.add(condition.getSensorId()));
        added.getActions().forEach(action -> sensorIds.add(action.getSensorId()));

        Map<String, Sensor> sensors = sensorRepository.findAllById(sensorIds).stream()
                .collect(Collectors.toMap(Sensor::getId, sensor -> sensor));

        if (sensors.size() != sensorIds.size()
                || sensors.values().stream().anyMatch(sensor -> !hubId.equals(sensor.getHubId()))) {
            log.warn("Сценарий '{}' хаба {} пропущен: не все датчики найдены в хабе", added.getName(), hubId);
            return;
        }

        Scenario scenario = scenarioRepository.findByHubIdAndName(hubId, added.getName())
                .orElseGet(Scenario::new);
        scenario.setHubId(hubId);
        scenario.setName(added.getName());

        List<Condition> oldConditions = new ArrayList<>(scenario.getConditions().keySet());
        List<Action> oldActions = new ArrayList<>(scenario.getActions().keySet());
        scenario.getConditions().clear();
        scenario.getActions().clear();

        for (ScenarioConditionAvro conditionAvro : added.getConditions()) {
            Condition condition = new Condition();
            condition.setType(ConditionType.valueOf(conditionAvro.getType().name()));
            condition.setOperation(ConditionOperation.valueOf(conditionAvro.getOperation().name()));
            condition.setValue(toConditionValue(conditionAvro.getValue()));
            condition = conditionRepository.save(condition);

            scenario.getConditions().put(condition, sensors.get(conditionAvro.getSensorId()));
        }

        for (DeviceActionAvro actionAvro : added.getActions()) {
            Action action = new Action();
            action.setType(ActionType.valueOf(actionAvro.getType().name()));
            action.setValue(actionAvro.getValue());
            action = actionRepository.save(action);

            scenario.getActions().put(action, sensors.get(actionAvro.getSensorId()));
        }

        scenarioRepository.save(scenario);
        conditionRepository.deleteAll(oldConditions);
        actionRepository.deleteAll(oldActions);
        log.info("Сохранён сценарий '{}' хаба {}", added.getName(), hubId);
    }

    private void handleScenarioRemoved(String hubId, ScenarioRemovedEventAvro removed) {
        Optional<Scenario> found = scenarioRepository.findByHubIdAndName(hubId, removed.getName());
        if (found.isEmpty()) {
            log.debug("Сценарий '{}' хаба {} уже отсутствует", removed.getName(), hubId);
            return;
        }

        Scenario scenario = found.get();
        List<Condition> conditions = new ArrayList<>(scenario.getConditions().keySet());
        List<Action> actions = new ArrayList<>(scenario.getActions().keySet());
        scenarioRepository.delete(scenario);
        conditionRepository.deleteAll(conditions);
        actionRepository.deleteAll(actions);
        log.info("Удалён сценарий '{}' хаба {}", removed.getName(), hubId);
    }

    private Integer toConditionValue(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Boolean bool) {
            return bool ? 1 : 0;
        }
        if (value instanceof Number number) {
            return number.intValue();
        }
        throw new IllegalArgumentException("Неподдерживаемый тип значения условия: " + value.getClass());
    }
}
