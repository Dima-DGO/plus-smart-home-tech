package ru.yandex.practicum.telemetry.analyzer.service;

import com.google.protobuf.Timestamp;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc.HubRouterControllerBlockingStub;
import ru.yandex.practicum.telemetry.analyzer.model.Action;

import java.time.Instant;

@Slf4j
@Service
public class HubRouterActionSender {

    private final HubRouterControllerBlockingStub hubRouterClient;

    public HubRouterActionSender(@GrpcClient("hub-router") HubRouterControllerBlockingStub hubRouterClient) {
        this.hubRouterClient = hubRouterClient;
    }

    public void send(String hubId, String scenarioName, String sensorId, Action action) {
        DeviceActionProto.Builder actionBuilder = DeviceActionProto.newBuilder()
                .setSensorId(sensorId)
                .setType(ActionTypeProto.valueOf(action.getType().name()));
        if (action.getValue() != null) {
            actionBuilder.setValue(action.getValue());
        }

        Instant now = Instant.now();
        DeviceActionRequest request = DeviceActionRequest.newBuilder()
                .setHubId(hubId)
                .setScenarioName(scenarioName)
                .setAction(actionBuilder)
                .setTimestamp(Timestamp.newBuilder()
                        .setSeconds(now.getEpochSecond())
                        .setNanos(now.getNano()))
                .build();

        try {
            hubRouterClient.handleDeviceAction(request);
            log.info("Отправлена команда {} устройству {} по сценарию '{}' хаба {}",
                    action.getType(), sensorId, scenarioName, hubId);
        } catch (Exception e) {
            log.error("Не удалось отправить команду {} устройству {} по сценарию '{}' хаба {}",
                    action.getType(), sensorId, scenarioName, hubId, e);
        }
    }
}
