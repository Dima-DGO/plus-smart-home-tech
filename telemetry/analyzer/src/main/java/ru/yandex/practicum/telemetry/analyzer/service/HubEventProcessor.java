package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerKafkaProperties;
import ru.yandex.practicum.telemetry.analyzer.model.Sensor;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

@Slf4j
@Component
@RequiredArgsConstructor
public class HubEventProcessor implements Runnable {

    private final KafkaConsumer<String, HubEventAvro> hubEventConsumer;
    private final SensorRepository sensorRepository;
    private final AnalyzerKafkaProperties properties;

    @Override
    public void run() {
        String hubsTopic = properties.getTopics().getHubs();
        Duration pollTimeout = Duration.ofMillis(properties.getHubEventConsumer().getPollTimeoutMs());

        Runtime.getRuntime().addShutdownHook(new Thread(hubEventConsumer::wakeup));

        try {
            hubEventConsumer.subscribe(List.of(hubsTopic));

            while (true) {
                ConsumerRecords<String, HubEventAvro> records = hubEventConsumer.poll(pollTimeout);
                for (ConsumerRecord<String, HubEventAvro> record : records) {
                    processEvent(record.value());
                }
            }
        } catch (WakeupException ignored) {
            // закрываем консьюмер в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки событий от хаба", e);
        } finally {
            log.info("Закрываем консьюмер событий хабов");
            hubEventConsumer.close();
        }
    }

    private void processEvent(HubEventAvro event) {
        if (event.getPayload() instanceof DeviceAddedEventAvro added) {
            log.info("Добавлено устройство {} хаба {}", added.getId(), event.getHubId());
        } else if (event.getPayload() instanceof DeviceRemovedEventAvro removed) {
            log.info("Удалено устройство {} хаба {}", removed.getId(), event.getHubId());
        } else {
            log.debug("Событие хаба {} не является изменением устройства, будет обработано позже", event.getHubId());
        }
    }
}
