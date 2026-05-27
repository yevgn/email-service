package ru.antonov.email_service.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import ru.antonov.email_service.kafka.event.TicketBookedEvent;
import ru.antonov.email_service.service.EmailService;

@Component
@Slf4j
@RequiredArgsConstructor
public class TicketBookedConsumer {
    private final ObjectMapper objectMapper;
    private final EmailService emailService;

    /**
     * Обрабатывает Kafka-сообщение об успешном бронировании билета и запускает отправку уведомления.
     *
     * @param payload JSON-представление события бронирования
     * @param offset смещение сообщения в Kafka
     * @param partition номер раздела Kafka, из которого получено сообщение
     * @throws Exception если сообщение не удалось преобразовать в событие
     */
    @KafkaListener(
            topics = "ticket-booked-topic",
            groupId = "email-service",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handleTicketBookedEvent(
            @Payload String payload,
            @Header(KafkaHeaders.OFFSET) Long offset,
            @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition
    ) throws Exception {
        TicketBookedEvent event = objectMapper.readValue(payload, TicketBookedEvent.class);
        emailService.sendTicketBookedNotification(event);
    }
}
