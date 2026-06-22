package org.example.consumer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.consumer.model.FailedMessage;
import org.example.consumer.model.OrderEvent;
import org.example.consumer.repository.FailedMessageRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class DltConsumer {

    private static final Logger log = LoggerFactory.getLogger(DltConsumer.class);

    private final FailedMessageRepository failedMessageRepository;
    private final ObjectMapper objectMapper;

    public DltConsumer(FailedMessageRepository failedMessageRepository, ObjectMapper objectMapper) {
        this.failedMessageRepository = failedMessageRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Lắng nghe các tin nhắn lỗi từ topic orders-dlt.
     * Lưu thông tin lỗi và payload gốc vào Database để gom nhóm và hỗ trợ Replay.
     */
    @KafkaListener(topics = "orders-dlt", groupId = "dlt-group")
    @Transactional
    public void consumeDlt(
            @Payload OrderEvent order,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(value = "x-exception-message", required = false) byte[] exceptionMessageBytes) {

        String exceptionMessage = "Unknown error";
        if (exceptionMessageBytes != null) {
            exceptionMessage = new String(exceptionMessageBytes);
        }

        log.error("!!! DLT Consumer received failed message: {} | Key: {} | Error: {}", 
                order.getOrderId(), key, exceptionMessage);

        try {
            // Chuyển payload sang JSON string để lưu trữ
            String payloadJson = objectMapper.writeValueAsString(order);

            // Ghi nhận tin nhắn lỗi vào DB để gom nhóm
            FailedMessage failedMessage = new FailedMessage(
                    order.getOrderId(),
                    key,
                    payloadJson,
                    exceptionMessage
            );

            failedMessageRepository.save(failedMessage);
            log.info("Saved failed message {} to Database for future replay", order.getOrderId());

        } catch (JsonProcessingException e) {
            log.error("Failed to serialize failed message payload to JSON: {}", e.getMessage());
        }
    }
}
