package ru.yandex.practicum.telemetry.analyzer.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "analyzer.kafka")
public class AnalyzerKafkaProperties {

    private String bootstrapServers;
    private Consumer snapshotConsumer = new Consumer();
    private Consumer hubEventConsumer = new Consumer();
    private Topics topics = new Topics();

    @Getter
    @Setter
    public static class Consumer {
        private String groupId;
        private String keyDeserializer;
        private String valueDeserializer;
        private String autoOffsetReset;
        private Boolean enableAutoCommit;
        private Integer maxPollRecords;
        private Long pollTimeoutMs;
    }

    @Getter
    @Setter
    public static class Topics {
        private String snapshots;
        private String hubs;
    }
}
