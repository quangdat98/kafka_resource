package org.example.consumer.service;

import org.example.consumer.model.OrderEvent;
import org.example.consumer.model.ProcessedMessage;
import org.example.consumer.repository.ProcessedMessageRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class OrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);
    
    private final ProcessedMessageRepository processedMessageRepository;

    public OrderConsumer(ProcessedMessageRepository processedMessageRepository) {
        this.processedMessageRepository = processedMessageRepository;
    }

    /**
     * Tiêu thụ OrderEvent từ topic "orders"
     * Bọc trong @Transactional để đồng bộ hóa DB transaction và Kafka transaction (Exactly-Once Semantics)
     */
    @KafkaListener(topics = "orders", groupId = "order-group", containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    public void consumeOrder(
            @Payload OrderEvent order,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.info(">>> Received order: {} with key: {} on partition: {} and offset: {}", 
                order.getOrderId(), key, partition, offset);

        // 1. KIỂM TRA TRÙNG LẶP (IDEMPOTENT CONSUMER)
        if (processedMessageRepository.existsById(order.getOrderId())) {
            log.warn("!!! Duplicate message detected for orderId: {}. Skipping business logic processing.", order.getOrderId());
            // Trả về bình thường để commit offset, không xử lý lại
            return;
        }

        // 2. GIẢ LẬP LỖI NGHIỆP VỤ ĐỂ KIỂM THỬ RETRY & DLT
        if (order.isFailSimulation()) {
            log.error("xxx Simulated failure triggered for orderId: {}", order.getOrderId());
            throw new RuntimeException("Simulated processing error for order: " + order.getOrderId());
        }

        // 3. XỬ LÝ NGHIỆP VỤ (Happy Path)
        log.info("Processing business logic for order: {} (Customer: {}, Amount: {})", 
                order.getOrderId(), order.getCustomerId(), order.getAmount());
        
        // Giả lập lưu trữ kết quả xử lý và đánh dấu đã xử lý
        ProcessedMessage processedMessage = new ProcessedMessage(order.getOrderId(), order.getCustomerId());
        processedMessageRepository.save(processedMessage);

        log.info("<<< Finished processing order: {} successfully. Transaction will commit.", order.getOrderId());
    }
}
