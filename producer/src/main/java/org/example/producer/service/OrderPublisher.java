package org.example.producer.service;

import org.example.producer.model.OrderEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.CompletableFuture;

@Service
public class OrderPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderPublisher.class);
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public OrderPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Gửi OrderEvent sang Kafka trong phạm vi Transaction.
     * Sử dụng customerId làm message key để đảm bảo gom nhóm và duy trì thứ tự xử lý của từng khách hàng.
     */
    @Transactional
    public void sendOrder(OrderEvent order) {
        String topic = "orders";
        String key = order.getCustomerId();

        log.info("Preparing to send order {} for customer {} under transaction...", order.getOrderId(), key);

        // Gửi tin nhắn đi kèm key
        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, key, order);

        // Đăng ký callback để giám sát trạng thái
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Successfully sent message to topic [{}], partition [{}], offset [{}] for key [{}]",
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset(),
                        key);
            } else {
                log.error("Failed to send message for key [{}] due to error: {}", key, ex.getMessage(), ex);
                // Tại đây, trong dự án thực tế, bạn có thể ghi nhận lại vào local DB/fallback log để gửi lại sau.
            }
        });
    }
}
