package org.example.producer.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;

public class OrderEvent implements Serializable {
    private String orderId;
    private String customerId;
    private BigDecimal amount;
    private String status;
    private boolean failSimulation;
    private String timestamp;

    public OrderEvent() {
    }

    public OrderEvent(String orderId, String customerId, BigDecimal amount, String status, boolean failSimulation) {
        this.orderId = orderId;
        this.customerId = customerId;
        this.amount = amount;
        this.status = status;
        this.failSimulation = failSimulation;
        this.timestamp = LocalDateTime.now().toString();
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public void setAmount(BigDecimal amount) {
        this.amount = amount;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public boolean isFailSimulation() {
        return failSimulation;
    }

    public void setFailSimulation(boolean failSimulation) {
        this.failSimulation = failSimulation;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "OrderEvent{" +
                "orderId='" + orderId + '\'' +
                ", customerId='" + customerId + '\'' +
                ", amount=" + amount +
                ", status='" + status + '\'' +
                ", failSimulation=" + failSimulation +
                ", timestamp='" + timestamp + '\'' +
                '}';
    }
}
