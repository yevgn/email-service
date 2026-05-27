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
import ru.antonov.email_service.kafka.event.TicketFailedToCancelEvent;
import ru.antonov.email_service.service.EmailService;

@Component
@Slf4j
@RequiredArgsConstructor
public class TicketFailedToCancelConsumer {
    private final ObjectMapper objectMapper;
    private final EmailService emailService;

    /**
     * Обрабатывает Kafka-сообщение о неудачном возврате билета и запускает отправку уведомления.
     *
     * @param payload JSON-представление события неудачного возврата
     * @param offset смещение сообщения в Kafka
     * @param partition номер раздела Kafka, из которого получено сообщение
     * @throws Exception если сообщение не удалось преобразовать в событие
     */
    @KafkaListener(
            topics = "ticket-failed-to-cancel-topic",
            groupId = "email-service",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleTicketFailedToCancelEvent(
            @Payload String payload,
            @Header(KafkaHeaders.OFFSET) Long offset,
            @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition
    ) throws Exception {
        TicketFailedToCancelEvent event = objectMapper.readValue(payload, TicketFailedToCancelEvent.class);
        emailService.sendTicketFailedToCancelNotification(event);
    }
}

