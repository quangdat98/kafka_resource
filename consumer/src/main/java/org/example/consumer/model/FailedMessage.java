package org.example.consumer.model;

import jakarta.persistence.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "failed_messages")
public class FailedMessage {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String messageId; // orderId gốc
    private String messageKey; // customerId gốc (dùng để gom nhóm)
    
    @Lob
    private String payload; // JSON payload gốc của OrderEvent
    
    private String errorReason;
    private LocalDateTime failedAt;
    
    private String status; // PENDING, REPLAYED

    public FailedMessage() {
    }

    public FailedMessage(String messageId, String messageKey, String payload, String errorReason) {
        this.messageId = messageId;
        this.messageKey = messageKey;
        this.payload = payload;
        this.errorReason = errorReason;
        this.failedAt = LocalDateTime.now();
        this.status = "PENDING";
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getMessageKey() {
        return messageKey;
    }

    public void setMessageKey(String messageKey) {
        this.messageKey = messageKey;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public String getErrorReason() {
        return errorReason;
    }

    public void setErrorReason(String errorReason) {
        this.errorReason = errorReason;
    }

    public LocalDateTime getFailedAt() {
        return failedAt;
    }

    public void setFailedAt(LocalDateTime failedAt) {
        this.failedAt = failedAt;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }
}
