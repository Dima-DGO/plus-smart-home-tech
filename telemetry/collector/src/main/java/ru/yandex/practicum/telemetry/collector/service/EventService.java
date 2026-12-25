package ru.yandex.practicum.telemetry.collector.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.telemetry.collector.dto.HubEvent;
import ru.yandex.practicum.telemetry.collector.dto.SensorEvent;
import ru.yandex.practicum.telemetry.collector.mapper.EventMapper;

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

    public void sendSensorEvent(SensorEvent event) {
        send(sensorsTopic, mapper.toAvro(event));
    }

    public void sendHubEvent(HubEvent event) {
        send(hubsTopic, mapper.toAvro(event));
    }

    private void send(String topic, SpecificRecordBase message) {
        try {
            RecordMetadata metadata = producer.send(new ProducerRecord<>(topic, message)).get();
            log.info("Сообщение отправлено в топик {}, partition {}, offset {}",
                    metadata.topic(), metadata.partition(), metadata.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Отправка сообщения в топик " + topic + " прервана", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Не удалось отправить сообщение в топик " + topic, e);
        }
    }
}
