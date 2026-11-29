package dev.flashguard.flashsale.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicsConfig {

    /** Partitioned by order id: events for one order stay ordered, different orders process in parallel. */
    @Bean
    NewTopic orderEventsTopic(FlashSaleProperties props) {
        return TopicBuilder.name(props.kafkaTopic()).partitions(6).replicas(1).build();
    }
}
