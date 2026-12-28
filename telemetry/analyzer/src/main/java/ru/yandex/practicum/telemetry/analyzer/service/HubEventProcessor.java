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
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.telemetry.analyzer.config.AnalyzerKafkaProperties;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class HubEventProcessor implements Runnable {

    private final KafkaConsumer<String, HubEventAvro> hubEventConsumer;
    private final HubEventService hubEventService;
    private final AnalyzerKafkaProperties properties;

    @Override
    public void run() {
        String hubsTopic = properties.getTopics().getHubs();
        Duration pollTimeout = Duration.ofMillis(properties.getHubEventConsumer().getPollTimeoutMs());
        Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();

        Runtime.getRuntime().addShutdownHook(new Thread(hubEventConsumer::wakeup));

        try {
            hubEventConsumer.subscribe(List.of(hubsTopic));

            while (true) {
                ConsumerRecords<String, HubEventAvro> records = hubEventConsumer.poll(pollTimeout);

                for (ConsumerRecord<String, HubEventAvro> record : records) {
                    try {
                        hubEventService.processEvent(record.value());
                    } catch (Exception e) {
                        log.error("Ошибка во время обработки события от хаба {}",
                                record.value() == null ? null : record.value().getHubId(), e);
                    }
                    currentOffsets.put(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)
                    );
                }

                if (!records.isEmpty()) {
                    hubEventConsumer.commitSync(currentOffsets);
                }
            }
        } catch (WakeupException ignored) {
            // закрываем консьюмер в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки событий от хаба", e);
        } finally {
            try {
                if (!currentOffsets.isEmpty()) {
                    hubEventConsumer.commitSync(currentOffsets);
                }
            } finally {
                log.info("Закрываем консьюмер событий хабов");
                hubEventConsumer.close();
            }
        }
    }
}
