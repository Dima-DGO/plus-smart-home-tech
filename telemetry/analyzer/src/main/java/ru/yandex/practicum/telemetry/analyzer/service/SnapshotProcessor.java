package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerKafkaProperties;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;
import ru.yandex.practicum.telemetry.analyzer.model.Sensor;
import ru.yandex.practicum.telemetry.analyzer.model.enums.ConditionOperation;
import ru.yandex.practicum.telemetry.analyzer.model.enums.ConditionType;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Slf4j
@Component
@RequiredArgsConstructor
public class SnapshotProcessor {

    private final KafkaConsumer<String, SensorsSnapshotAvro> snapshotConsumer;
    private final ScenarioRepository scenarioRepository;
    private final HubRouterActionSender actionSender;
    private final AnalyzerKafkaProperties properties;

    public void start() {
        String snapshotsTopic = properties.getTopics().getSnapshots();
        Duration pollTimeout = Duration.ofMillis(properties.getSnapshotConsumer().getPollTimeoutMs());
        Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();

        Runtime.getRuntime().addShutdownHook(new Thread(snapshotConsumer::wakeup));

        try {
            snapshotConsumer.subscribe(List.of(snapshotsTopic));

            while (true) {
                ConsumerRecords<String, SensorsSnapshotAvro> records = snapshotConsumer.poll(pollTimeout);

                for (ConsumerRecord<String, SensorsSnapshotAvro> record : records) {
                    try {
                        processSnapshot(record.value());
                    } catch (Exception e) {
                        log.error("Ошибка при обработке снапшота хаба {}",
                                record.value() == null ? null : record.value().getHubId(), e);
                    }
                    currentOffsets.put(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)
                    );
                }

                if (!records.isEmpty()) {
                    snapshotConsumer.commitSync(currentOffsets);
                }
            }
        } catch (WakeupException ignored) {
            // закрываем консьюмер в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки снапшотов", e);
        } finally {
            try {
                if (!currentOffsets.isEmpty()) {
                    snapshotConsumer.commitSync(currentOffsets);
                }
            } finally {
                log.info("Закрываем консьюмер снапшотов");
                snapshotConsumer.close();
            }
        }
    }

    private void processSnapshot(SensorsSnapshotAvro snapshot) {
        String hubId = snapshot.getHubId();
        List<Scenario> scenarios = scenarioRepository.findByHubId(hubId);
        if (scenarios.isEmpty()) {
            return;
        }

        Map<String, SensorStateAvro> states = snapshot.getSensorsState() == null
                ? Map.of()
                : snapshot.getSensorsState();

        for (Scenario scenario : scenarios) {
            if (isScenarioMatched(scenario, states)) {
                scenario.getActions().forEach((sensor, action) ->
                        actionSender.send(hubId, scenario.getName(), sensor.getId(), action));
            }
        }
    }

    private boolean isScenarioMatched(Scenario scenario, Map<String, SensorStateAvro> states) {
        if (scenario.getConditions().isEmpty()) {
            return false;
        }
        return scenario.getConditions().entrySet().stream()
                .allMatch(entry -> isConditionMatched(entry.getValue(), entry.getKey(), states));
    }

    private boolean isConditionMatched(Condition condition, Sensor sensor, Map<String, SensorStateAvro> states) {
        SensorStateAvro state = states.get(sensor.getId());
        if (state == null || state.getData() == null) {
            return false;
        }

        Object actual = extractValue(condition.getType(), state.getData());
        if (actual == null) {
            return false;
        }

        double expected = condition.getValue() == null ? 0 : condition.getValue();
        double actualNumber = toNumber(actual);
        ConditionOperation operation = condition.getOperation();
        if (operation == null) {
            return false;
        }

        return switch (operation) {
            case EQUALS -> Double.compare(actualNumber, expected) == 0;
            case GREATER_THAN -> actualNumber > expected;
            case LOWER_THAN -> actualNumber < expected;
        };
    }

    private Object extractValue(ConditionType type, Object data) {
        if (type == null) {
            return null;
        }
        return switch (type) {
            case MOTION -> data instanceof MotionSensorAvro motion ? motion.getMotion() : null;
            case LUMINOSITY -> data instanceof LightSensorAvro light ? light.getLuminosity() : null;
            case SWITCH -> data instanceof SwitchSensorAvro sw ? sw.getState() : null;
            case TEMPERATURE -> switch (data) {
                case ClimateSensorAvro climate -> climate.getTemperatureC();
                case TemperatureSensorAvro temperature -> temperature.getTemperatureC();
                default -> null;
            };
            case CO2LEVEL -> data instanceof ClimateSensorAvro climate ? climate.getCo2Level() : null;
            case HUMIDITY -> data instanceof ClimateSensorAvro climate ? climate.getHumidity() : null;
        };
    }

    private double toNumber(Object value) {
        if (value instanceof Boolean bool) {
            return bool ? 1 : 0;
        }
        return ((Number) value).doubleValue();
    }
}
