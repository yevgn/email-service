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

    /**
     * Обрабатывает Kafka-сообщение о неудачном бронировании билета и запускает отправку уведомления.
     *
     * @param payload JSON-представление события неудачного бронирования
     * @param offset смещение сообщения в Kafka
     * @param partition номер раздела Kafka, из которого получено сообщение
     * @throws Exception если сообщение не удалось преобразовать в событие
     */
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
