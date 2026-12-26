package ru.yandex.practicum.telemetry.collector.mapper;

import org.springframework.stereotype.Component;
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
import ru.yandex.practicum.telemetry.collector.dto.HubEvent;
import ru.yandex.practicum.telemetry.collector.dto.SensorEvent;
import ru.yandex.practicum.telemetry.collector.dto.hub.DeviceAction;
import ru.yandex.practicum.telemetry.collector.dto.hub.DeviceAddedEvent;
import ru.yandex.practicum.telemetry.collector.dto.hub.DeviceRemovedEvent;
import ru.yandex.practicum.telemetry.collector.dto.hub.ScenarioAddedEvent;
import ru.yandex.practicum.telemetry.collector.dto.hub.ScenarioCondition;
import ru.yandex.practicum.telemetry.collector.dto.hub.ScenarioRemovedEvent;
import ru.yandex.practicum.telemetry.collector.dto.sensor.ClimateSensorEvent;
import ru.yandex.practicum.telemetry.collector.dto.sensor.LightSensorEvent;
import ru.yandex.practicum.telemetry.collector.dto.sensor.MotionSensorEvent;
import ru.yandex.practicum.telemetry.collector.dto.sensor.SwitchSensorEvent;
import ru.yandex.practicum.telemetry.collector.dto.sensor.TemperatureSensorEvent;

import java.time.Instant;

@Component
public class EventMapper {

    public SensorEventAvro toAvro(SensorEvent event) {
        SensorEventAvro avro = new SensorEventAvro();
        avro.setId(event.getId());
        avro.setHubId(event.getHubId());
        avro.setTimestamp(resolveTimestamp(event.getTimestamp()));
        avro.setPayload(toSensorPayload(event));
        return avro;
    }

    public HubEventAvro toAvro(HubEvent event) {
        HubEventAvro avro = new HubEventAvro();
        avro.setHubId(event.getHubId());
        avro.setTimestamp(resolveTimestamp(event.getTimestamp()));
        avro.setPayload(toHubPayload(event));
        return avro;
    }

    private Instant resolveTimestamp(Instant timestamp) {
        return timestamp != null ? timestamp : Instant.now();
    }

    private Object toSensorPayload(SensorEvent event) {
        if (event instanceof MotionSensorEvent motion) {
            MotionSensorAvro avro = new MotionSensorAvro();
            avro.setLinkQuality(motion.getLinkQuality());
            avro.setMotion(motion.getMotion());
            avro.setVoltage(motion.getVoltage());
            return avro;
        }
        if (event instanceof TemperatureSensorEvent temperature) {
            TemperatureSensorAvro avro = new TemperatureSensorAvro();
            avro.setTemperatureC(temperature.getTemperatureC());
            avro.setTemperatureF(temperature.getTemperatureF());
            return avro;
        }
        if (event instanceof LightSensorEvent light) {
            LightSensorAvro avro = new LightSensorAvro();
            avro.setLinkQuality(light.getLinkQuality() != null ? light.getLinkQuality() : 0);
            avro.setLuminosity(light.getLuminosity() != null ? light.getLuminosity() : 0);
            return avro;
        }
        if (event instanceof ClimateSensorEvent climate) {
            ClimateSensorAvro avro = new ClimateSensorAvro();
            avro.setTemperatureC(climate.getTemperatureC());
            avro.setHumidity(climate.getHumidity());
            avro.setCo2Level(climate.getCo2Level());
            return avro;
        }
        if (event instanceof SwitchSensorEvent switchEvent) {
            SwitchSensorAvro avro = new SwitchSensorAvro();
            avro.setState(switchEvent.getState());
            return avro;
        }
        throw new IllegalArgumentException("Неизвестный тип события датчика: " + event.getClass().getName());
    }

    private Object toHubPayload(HubEvent event) {
        if (event instanceof DeviceAddedEvent added) {
            DeviceAddedEventAvro avro = new DeviceAddedEventAvro();
            avro.setId(added.getId());
            avro.setType(DeviceTypeAvro.valueOf(added.getDeviceType().name()));
            return avro;
        }
        if (event instanceof DeviceRemovedEvent removed) {
            DeviceRemovedEventAvro avro = new DeviceRemovedEventAvro();
            avro.setId(removed.getId());
            return avro;
        }
        if (event instanceof ScenarioAddedEvent added) {
            ScenarioAddedEventAvro avro = new ScenarioAddedEventAvro();
            avro.setName(added.getName());
            avro.setConditions(added.getConditions().stream()
                    .map(this::toScenarioCondition)
                    .toList());
            avro.setActions(added.getActions().stream()
                    .map(this::toDeviceAction)
                    .toList());
            return avro;
        }
        if (event instanceof ScenarioRemovedEvent removed) {
            ScenarioRemovedEventAvro avro = new ScenarioRemovedEventAvro();
            avro.setName(removed.getName());
            return avro;
        }
        throw new IllegalArgumentException("Неизвестный тип события хаба: " + event.getClass().getName());
    }

    private ScenarioConditionAvro toScenarioCondition(ScenarioCondition condition) {
        ScenarioConditionAvro avro = new ScenarioConditionAvro();
        avro.setSensorId(condition.getSensorId());
        avro.setType(ConditionTypeAvro.valueOf(condition.getType().name()));
        avro.setOperation(ConditionOperationAvro.valueOf(condition.getOperation().name()));
        avro.setValue(condition.getValue());
        return avro;
    }

    private DeviceActionAvro toDeviceAction(DeviceAction action) {
        DeviceActionAvro avro = new DeviceActionAvro();
        avro.setSensorId(action.getSensorId());
        avro.setType(ActionTypeAvro.valueOf(action.getType().name()));
        avro.setValue(action.getValue());
        return avro;
    }
}
