package com.ammar.aisingestservice.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app")
@Data
public class AppProperties {

    private Csv csv = new Csv();
    private Throttle throttle = new Throttle();
    private Kafka kafka = new Kafka();

    @Data
    public static class Csv {
        private String path;
        private boolean hasHeader = true;
        private String nmeaColumn = "nmea_message";
    }

    @Data
    public static class Throttle {
        private long delayMs = 50;
    }

    @Data
    public static class Kafka {
        private String bootstrapServers;
        private Topics topics = new Topics();
        private Producer producer = new Producer();

        @Data
        public static class Topics {
            private String position;
            private String staticTopic;
        }

        @Data
        public static class Producer {
            private String acks = "all";
            private int retries = 10;
            private int lingerMs = 5;
            private int batchSize = 32768;
            private String compressionType = "lz4";
        }
    }
}
