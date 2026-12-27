package ru.yandex.practicum.telemetry.aggregator.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.aggregator.config.AggregatorKafkaProperties;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Slf4j
@Component
@RequiredArgsConstructor
public class AggregationStarter {

    private final KafkaConsumer<String, SensorEventAvro> consumer;
    private final KafkaProducer<String, SpecificRecordBase> producer;
    private final SnapshotAggregator snapshotAggregator;
    private final AggregatorKafkaProperties properties;

    public void start() {
        String sensorsTopic = properties.getTopics().getSensors();
        String snapshotsTopic = properties.getTopics().getSnapshots();
        Duration pollTimeout = Duration.ofMillis(properties.getConsumer().getPollTimeoutMs());
        Map<TopicPartition, OffsetAndMetadata> currentOffsets = new HashMap<>();

        Runtime.getRuntime().addShutdownHook(new Thread(consumer::wakeup));

        try {
            consumer.subscribe(List.of(sensorsTopic));

            while (true) {
                ConsumerRecords<String, SensorEventAvro> records = consumer.poll(pollTimeout);

                for (ConsumerRecord<String, SensorEventAvro> record : records) {
                    processEvent(record, snapshotsTopic);
                    currentOffsets.put(
                            new TopicPartition(record.topic(), record.partition()),
                            new OffsetAndMetadata(record.offset() + 1)
                    );
                }

                if (!records.isEmpty()) {
                    consumer.commitSync(currentOffsets);
                }
            }
        } catch (WakeupException ignored) {
            // закрываем консьюмер и продюсер в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки событий от датчиков", e);
        } finally {
            try {
                producer.flush();
                if (!currentOffsets.isEmpty()) {
                    consumer.commitSync(currentOffsets);
                }
            } finally {
                log.info("Закрываем консьюмер");
                consumer.close();
                log.info("Закрываем продюсер");
                producer.close();
            }
        }
    }

    private void processEvent(ConsumerRecord<String, SensorEventAvro> record, String snapshotsTopic) {
        Optional<SensorsSnapshotAvro> updatedSnapshot = snapshotAggregator.updateState(record.value());
        updatedSnapshot.ifPresent(snapshot -> {
            ProducerRecord<String, SpecificRecordBase> message =
                    new ProducerRecord<>(snapshotsTopic, snapshot.getHubId(), snapshot);
            producer.send(message, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Не удалось отправить снапшот хаба {} в топик {}",
                            snapshot.getHubId(), snapshotsTopic, exception);
                }
            });
            log.info("Обновлён снапшот хаба {}", snapshot.getHubId());
        });
    }
}
