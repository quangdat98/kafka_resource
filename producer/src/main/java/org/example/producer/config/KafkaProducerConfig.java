package org.example.producer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.transaction.KafkaTransactionManager;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    @Bean
    public NewTopic ordersTopic() {
        // Cấu hình Topic orders với 3 partitions, replication factor = 1 (vì chạy local single broker demo, 
        // nhưng thực tế production sẽ cấu hình >= 3 và min.insync.replicas = 2)
        return TopicBuilder.name("orders")
                .partitions(3)
                .replicas(1)
                .config("min.insync.replicas", "1") // production sẽ là 2
                .build();
    }

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        
        // --- CẤU HÌNH PHÒNG THỦ CHỐNG MẤT MESSAGE & TRÙNG LẶP ---
        configProps.put(ProducerConfig.ACKS_CONFIG, "all"); // Đảm bảo tất cả ISR nhận được ack
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true"); // Exactly-once delivery từ Producer -> Broker
        configProps.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE); // Retry vô hạn khi gặp lỗi mạng tạm thời
        configProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5); // Đảm bảo thứ tự khi retry
        configProps.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000); // Timeout tổng cộng là 2 phút
        
        // Kích hoạt Transaction
        // Bắt buộc phải có transactional.id để sử dụng Kafka Transactions
        configProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "tx-order-prod-");

        return new DefaultKafkaProducerFactory<>(configProps);
    }

    @Bean
    public KafkaTransactionManager<String, Object> transactionManager(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTransactionManager<>(producerFactory);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}
