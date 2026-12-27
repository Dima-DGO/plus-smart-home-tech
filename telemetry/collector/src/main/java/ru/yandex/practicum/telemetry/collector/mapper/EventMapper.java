package ru.yandex.practicum.telemetry.collector.mapper;

import com.google.protobuf.Timestamp;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.ClimateSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceRemovedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.LightSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.MotionSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioRemovedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SwitchSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.TemperatureSensorProto;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;

import java.time.Instant;

@Component
public class EventMapper {

    public SensorEventAvro toAvro(SensorEventProto event) {
        SensorEventAvro avro = new SensorEventAvro();
        avro.setId(event.getId());
        avro.setHubId(event.getHubId());
        avro.setTimestamp(toInstant(event.getTimestamp()));
        avro.setPayload(toSensorPayload(event));
        return avro;
    }

    public HubEventAvro toAvro(HubEventProto event) {
        HubEventAvro avro = new HubEventAvro();
        avro.setHubId(event.getHubId());
        avro.setTimestamp(toInstant(event.getTimestamp()));
        avro.setPayload(toHubPayload(event));
        return avro;
    }

    private Instant toInstant(Timestamp timestamp) {
        if (timestamp == null || (timestamp.getSeconds() == 0 && timestamp.getNanos() == 0)) {
            return Instant.now();
        }
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    private Object toSensorPayload(SensorEventProto event) {
        return switch (event.getPayloadCase()) {
            case MOTION_SENSOR -> toMotion(event.getMotionSensor());
            case TEMPERATURE_SENSOR -> toTemperature(event.getTemperatureSensor());
            case LIGHT_SENSOR -> toLight(event.getLightSensor());
            case CLIMATE_SENSOR -> toClimate(event.getClimateSensor());
            case SWITCH_SENSOR -> toSwitch(event.getSwitchSensor());
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Не задан payload события датчика");
        };
    }

    private Object toHubPayload(HubEventProto event) {
        return switch (event.getPayloadCase()) {
            case DEVICE_ADDED -> toDeviceAdded(event.getDeviceAdded());
            case DEVICE_REMOVED -> toDeviceRemoved(event.getDeviceRemoved());
            case SCENARIO_ADDED -> toScenarioAdded(event.getScenarioAdded());
            case SCENARIO_REMOVED -> toScenarioRemoved(event.getScenarioRemoved());
            case PAYLOAD_NOT_SET -> throw new IllegalArgumentException("Не задан payload события хаба");
        };
    }

    private MotionSensorAvro toMotion(MotionSensorProto event) {
        MotionSensorAvro avro = new MotionSensorAvro();
        avro.setLinkQuality(event.getLinkQuality());
        avro.setMotion(event.getMotion());
        avro.setVoltage(event.getVoltage());
        return avro;
    }

    private TemperatureSensorAvro toTemperature(TemperatureSensorProto event) {
        TemperatureSensorAvro avro = new TemperatureSensorAvro();
        avro.setTemperatureC(event.getTemperatureC());
        avro.setTemperatureF(event.getTemperatureF());
        return avro;
    }

    private LightSensorAvro toLight(LightSensorProto event) {
        LightSensorAvro avro = new LightSensorAvro();
        avro.setLinkQuality(event.getLinkQuality());
        avro.setLuminosity(event.getLuminosity());
        return avro;
    }

    private ClimateSensorAvro toClimate(ClimateSensorProto event) {
        ClimateSensorAvro avro = new ClimateSensorAvro();
        avro.setTemperatureC(event.getTemperatureC());
        avro.setHumidity(event.getHumidity());
        avro.setCo2Level(event.getCo2Level());
        return avro;
    }

    private SwitchSensorAvro toSwitch(SwitchSensorProto event) {
        SwitchSensorAvro avro = new SwitchSensorAvro();
        avro.setState(event.getState());
        return avro;
    }

    private DeviceAddedEventAvro toDeviceAdded(DeviceAddedEventProto event) {
        DeviceAddedEventAvro avro = new DeviceAddedEventAvro();
        avro.setId(event.getId());
        avro.setType(DeviceTypeAvro.valueOf(event.getType().name()));
        return avro;
    }

    private DeviceRemovedEventAvro toDeviceRemoved(DeviceRemovedEventProto event) {
        DeviceRemovedEventAvro avro = new DeviceRemovedEventAvro();
        avro.setId(event.getId());
        return avro;
    }

    private ScenarioAddedEventAvro toScenarioAdded(ScenarioAddedEventProto event) {
        ScenarioAddedEventAvro avro = new ScenarioAddedEventAvro();
        avro.setName(event.getName());
        avro.setConditions(event.getConditionList().stream()
                .map(this::toScenarioCondition)
                .toList());
        avro.setActions(event.getActionList().stream()
                .map(this::toDeviceAction)
                .toList());
        return avro;
    }

    private ScenarioRemovedEventAvro toScenarioRemoved(ScenarioRemovedEventProto event) {
        ScenarioRemovedEventAvro avro = new ScenarioRemovedEventAvro();
        avro.setName(event.getName());
        return avro;
    }

    private ScenarioConditionAvro toScenarioCondition(ScenarioConditionProto condition) {
        ScenarioConditionAvro avro = new ScenarioConditionAvro();
        avro.setSensorId(condition.getSensorId());
        avro.setType(ConditionTypeAvro.valueOf(condition.getType().name()));
        avro.setOperation(ConditionOperationAvro.valueOf(condition.getOperation().name()));
        avro.setValue(switch (condition.getValueCase()) {
            case BOOL_VALUE -> condition.getBoolValue();
            case INT_VALUE -> condition.getIntValue();
            case VALUE_NOT_SET -> null;
        });
        return avro;
    }

    private DeviceActionAvro toDeviceAction(DeviceActionProto action) {
        DeviceActionAvro avro = new DeviceActionAvro();
        avro.setSensorId(action.getSensorId());
        avro.setType(ActionTypeAvro.valueOf(action.getType().name()));
        avro.setValue(action.hasValue() ? action.getValue() : null);
        return avro;
    }
}
