package org.example.consumer.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.transaction.KafkaTransactionManager;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    @Bean
    public ObjectMapper objectMapper() {
        return new ObjectMapper();
    }

    // --- CẤU HÌNH KAFKA CONSUMER FACTORY (READ COMMITTED) ---
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        
        // CHỐNG MẤT MESSAGE: Tắt tự động commit offset
        configProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        // EXACTLY-ONCE: Chỉ đọc các tin nhắn đã được commit
        configProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        return new DefaultKafkaConsumerFactory<>(configProps, new StringDeserializer(), 
                new JsonDeserializer<>(Object.class, false));
    }

    // --- CẤU HÌNH PRODUCER FACTORY DÀNH CHO TRANSACTION & REPLAY/RETRY ---
    // Để commit offset theo transaction và gửi lại tin nhắn (replay/retry), Consumer cũng cần có Producer
    @Bean
    public ProducerFactory<String, Object> consumerProducerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        configProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "tx-order-cons-"); // Transaction ID của Consumer

        return new DefaultKafkaProducerFactory<>(configProps);
    }

    @Bean
    public KafkaTransactionManager<String, Object> kafkaTransactionManager(ProducerFactory<String, Object> consumerProducerFactory) {
        return new KafkaTransactionManager<>(consumerProducerFactory);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> consumerProducerFactory) {
        return new KafkaTemplate<>(consumerProducerFactory);
    }

    // --- CẤU HÌNH KAFKA LISTENER CONTAINER FACTORY ---
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            KafkaTransactionManager<String, Object> kafkaTransactionManager) {
        
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        
        // CHỐNG MẤT MESSAGE: Chuyển sang commit offset thủ công lập tức (hoặc theo transaction)
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        
        // EXACTLY-ONCE: Gắn kết Transaction Manager với Listener Container
        // Khi cấu hình này hoạt động, Spring tự động quản lý transaction cho Listener:
        // - Tạo transaction mới trước khi gọi listener.
        // - Commit transaction (và commit offset lên Kafka thông qua producer transaction) nếu listener chạy thành công.
        // - Rollback transaction nếu listener ném exception.
        factory.getContainerProperties().setTransactionManager(kafkaTransactionManager);
        
        // Hỗ trợ xử lý concurrency nếu cần (chia partition cho các thread xử lý song song)
        factory.setConcurrency(3);

        return factory;
    }
}
