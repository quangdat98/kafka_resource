package org.example.consumer.repository;

import org.example.consumer.model.FailedMessage;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface FailedMessageRepository extends JpaRepository<FailedMessage, Long> {
    List<FailedMessage> findByStatus(String status);
    List<FailedMessage> findByMessageKeyAndStatus(String messageKey, String status);
    Optional<FailedMessage> findByMessageId(String messageId);
}
