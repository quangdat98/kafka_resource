package org.example.consumer.controller;

import org.example.consumer.model.FailedMessage;
import org.example.consumer.service.ReplayService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/replay")
public class ReplayController {

    private final ReplayService replayService;

    public ReplayController(ReplayService replayService) {
        this.replayService = replayService;
    }

    /**
     * Lấy tất cả tin nhắn lỗi đang ở trạng thái PENDING
     */
    @GetMapping("/failed")
    public ResponseEntity<List<FailedMessage>> getFailedMessages() {
        return ResponseEntity.ok(replayService.getPendingFailedMessages());
    }

    /**
     * Lấy các tin nhắn lỗi gom nhóm theo customerId
     */
    @GetMapping("/failed/group/{customerId}")
    public ResponseEntity<List<FailedMessage>> getFailedMessagesByGroup(@PathVariable String customerId) {
        return ResponseEntity.ok(replayService.getPendingFailedMessagesByGroup(customerId));
    }

    /**
     * Kích hoạt Replay toàn bộ tin nhắn lỗi đang chờ
     */
    @PostMapping("/failed/replay-all")
    public ResponseEntity<String> replayAll() {
        List<FailedMessage> failedMessages = replayService.getPendingFailedMessages();
        if (failedMessages.isEmpty()) {
            return ResponseEntity.ok("No pending failed messages to replay.");
        }
        replayService.replayMessages(failedMessages);
        return ResponseEntity.ok("Successfully triggered replay for " + failedMessages.size() + " messages.");
    }

    /**
     * Kích hoạt Replay tin nhắn lỗi của riêng 1 nhóm khách hàng (customerId)
     */
    @PostMapping("/failed/replay-group/{customerId}")
    public ResponseEntity<String> replayGroup(@PathVariable String customerId) {
        List<FailedMessage> failedMessages = replayService.getPendingFailedMessagesByGroup(customerId);
        if (failedMessages.isEmpty()) {
            return ResponseEntity.ok("No pending failed messages to replay for customer: " + customerId);
        }
        replayService.replayMessages(failedMessages);
        return ResponseEntity.ok("Successfully triggered replay for " + failedMessages.size() + " messages of customer " + customerId);
    }
}
