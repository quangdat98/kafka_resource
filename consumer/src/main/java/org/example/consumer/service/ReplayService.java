package org.example.consumer.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.consumer.model.FailedMessage;
import org.example.consumer.model.OrderEvent;
import org.example.consumer.repository.FailedMessageRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class ReplayService {

    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);

    private final FailedMessageRepository failedMessageRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public ReplayService(FailedMessageRepository failedMessageRepository, 
                         KafkaTemplate<String, Object> kafkaTemplate, 
                         ObjectMapper objectMapper) {
        this.failedMessageRepository = failedMessageRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * Lấy danh sách tất cả các tin nhắn lỗi đang chờ xử lý
     */
    public List<FailedMessage> getPendingFailedMessages() {
        return failedMessageRepository.findByStatus("PENDING");
    }

    /**
     * Lấy danh sách tin nhắn lỗi gom nhóm theo customerId
     */
    public List<FailedMessage> getPendingFailedMessagesByGroup(String customerId) {
        return failedMessageRepository.findByMessageKeyAndStatus(customerId, "PENDING");
    }

    /**
     * Replay các tin nhắn lỗi:
     * - Parse JSON payload trở lại OrderEvent.
     * - Tắt thuộc tính failSimulation để tin nhắn có thể xử lý thành công.
     * - Gửi lại vào topic chính "orders" bằng KafkaTemplate (sẽ tự động chạy trong transactional context nếu cần).
     * - Cập nhật trạng thái tin nhắn thành REPLAYED.
     */
    @Transactional
    public void replayMessages(List<FailedMessage> failedMessages) {
        if (failedMessages.isEmpty()) {
            log.warn("No failed messages provided for replay.");
            return;
        }

        log.info("Replaying {} failed messages...", failedMessages.size());

        for (FailedMessage failedMsg : failedMessages) {
            try {
                // Phục hồi OrderEvent từ JSON
                OrderEvent order = objectMapper.readValue(failedMsg.getPayload(), OrderEvent.class);
                
                // Tắt giả lập lỗi để đảm bảo lần xử lý lại này sẽ thành công!
                order.setFailSimulation(false);
                order.setStatus("REPLAYED_ATTEMPT");

                log.info("Re-sending order {} (Key: {}) to main topic 'orders'...", 
                        order.getOrderId(), failedMsg.getMessageKey());

                // Gửi lại sang Kafka topic chính
                kafkaTemplate.send("orders", failedMsg.getMessageKey(), order);

                // Cập nhật trạng thái trong database
                failedMsg.setStatus("REPLAYED");
                failedMessageRepository.save(failedMsg);

            } catch (JsonProcessingException e) {
                log.error("Failed to parse JSON payload for message ID {}: {}", failedMsg.getMessageId(), e.getMessage());
            }
        }
    }
}
