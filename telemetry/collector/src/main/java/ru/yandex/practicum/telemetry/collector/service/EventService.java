package ru.yandex.practicum.telemetry.collector.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.telemetry.collector.mapper.EventMapper;

import java.time.Instant;
import java.util.concurrent.ExecutionException;

@Slf4j
@Service
public class EventService {

    private final EventMapper mapper;
    private final KafkaProducer<String, SpecificRecordBase> producer;
    private final String sensorsTopic;
    private final String hubsTopic;

    public EventService(EventMapper mapper,
                        KafkaProducer<String, SpecificRecordBase> producer,
                        @Value("${collector.kafka.topics.sensors}") String sensorsTopic,
                        @Value("${collector.kafka.topics.hubs}") String hubsTopic) {
        this.mapper = mapper;
        this.producer = producer;
        this.sensorsTopic = sensorsTopic;
        this.hubsTopic = hubsTopic;
    }

    public void sendSensorEvent(SensorEventProto event, Object payload) {
        SensorEventAvro avro = mapper.toAvro(event, payload);
        send(sensorsTopic, avro.getHubId(), avro.getTimestamp(), avro);
    }

    public void sendHubEvent(HubEventProto event, Object payload) {
        HubEventAvro avro = mapper.toAvro(event, payload);
        send(hubsTopic, avro.getHubId(), avro.getTimestamp(), avro);
    }

    private void send(String topic, String key, Instant timestamp, SpecificRecordBase message) {
        ProducerRecord<String, SpecificRecordBase> record = new ProducerRecord<>(
                topic,
                null,
                timestamp.toEpochMilli(),
                key,
                message
        );
        try {
            RecordMetadata metadata = producer.send(record).get();
            log.info("Сообщение отправлено в топик {}, partition {}, offset {}",
                    metadata.topic(), metadata.partition(), metadata.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Отправка сообщения в топик " + topic + " прервана", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException(
                    "Не удалось отправить сообщение в топик " + topic, e);
        }
    }
}

