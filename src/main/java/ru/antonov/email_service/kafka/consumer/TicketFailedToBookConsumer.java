package ru.antonov.email_service.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import ru.antonov.email_service.kafka.event.TicketFailedEvent;
import ru.antonov.email_service.service.EmailService;

@Component
@Slf4j
@RequiredArgsConstructor
public class TicketFailedToBookConsumer {
    private final ObjectMapper objectMapper;
    private final EmailService emailService;

    @KafkaListener(
            topics = "ticket-failed-to-book-topic",
            groupId = "email-service",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleTicketFailedToBookEvent(
            @Payload String payload,
            @Header(KafkaHeaders.OFFSET) Long offset,
            @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition
    ) throws Exception {
        TicketFailedEvent event = objectMapper.readValue(payload, TicketFailedEvent.class);
        emailService.sendTicketFailedToBookNotification(event);
    }
}
