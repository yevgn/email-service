package ru.antonov.email_service.kafka.consumer;


import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import ru.antonov.email_service.kafka.event.TicketCancelledEvent;
import ru.antonov.email_service.service.EmailService;

@Component
@Slf4j
@RequiredArgsConstructor
public class TicketCancelledConsumer {
    private final ObjectMapper objectMapper;
    private final EmailService emailService;

    @KafkaListener(
            topics = "ticket-cancelled-topic",
            groupId = "email-service",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleTicketBookedEvent(
            @Payload String payload,
            @Header(KafkaHeaders.OFFSET) Long offset,
            @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition
    ) throws Exception {
        TicketCancelledEvent event = objectMapper.readValue(payload, TicketCancelledEvent.class);
        emailService.sendTicketCancelledNotification(event);
    }
}

