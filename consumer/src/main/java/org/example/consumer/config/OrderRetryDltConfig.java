package org.example.consumer.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class OrderRetryDltConfig {

    /**
     * Cấu hình Non-blocking Retry & DLT cho topic "orders".
     * Khi xử lý gặp lỗi:
     * - Thử lại tối đa 3 lần (1 lần chạy chính + 2 lần retry).
     * - Khoảng trễ (Backoff) cố định 5000ms (5 giây) giữa các lần thử.
     * - Nếu vẫn thất bại, tin nhắn được đẩy tự động sang "orders-dlt".
     */
    @Bean
    public RetryTopicConfiguration orderRetryConfiguration(KafkaTemplate<String, Object> template) {
        return RetryTopicConfigurationBuilder
                .newInstance()
                .fixedBackOff(5000) // Khoảng trễ 5 giây
                .maxAttempts(3) // Thử lại tối đa 3 lần
                .includeTopic("orders") // Chỉ áp dụng cho topic orders
                .autoCreateTopics(true, 3, (short) 1) // Tự động tạo retry topics với 3 partitions
                .create(template);
    }
}
