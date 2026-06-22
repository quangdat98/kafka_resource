package org.example.producer.controller;

import org.example.producer.model.OrderEvent;
import org.example.producer.service.OrderPublisher;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderPublisher orderPublisher;

    public OrderController(OrderPublisher orderPublisher) {
        this.orderPublisher = orderPublisher;
    }

    /**
     * Tạo một Order ngẫu nhiên dựa trên tham số truyền vào
     * customerId: Nhóm của tin nhắn
     * amount: Số tiền giao dịch
     * failSimulation: Nếu là true, Consumer khi nhận được sẽ tự động throw Exception để kiểm thử Retry & DLT
     */
    @PostMapping
    public ResponseEntity<OrderEvent> createOrder(
            @RequestParam String customerId,
            @RequestParam BigDecimal amount,
            @RequestParam(defaultValue = "false") boolean failSimulation) {

        String orderId = UUID.randomUUID().toString();
        OrderEvent order = new OrderEvent(orderId, customerId, amount, "PENDING", failSimulation);

        // Gửi qua Publisher sử dụng Transactional Kafka
        orderPublisher.sendOrder(order);

        return ResponseEntity.ok(order);
    }
}
