package ru.antonov.email_service.message_consumer.ticket_purchased;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import ru.antonov.kafka.events.TicketPurchased;
import ru.antonov.email_service.service.EmailService;

@Service
@Slf4j
@RequiredArgsConstructor
public class TicketPurchasedConsumer {
    private final EmailService emailService;

    @KafkaListener(
            topics = "ticket-purchase-topic",
            groupId = "email-service",
            containerFactory = "ticketPurchasedKafkaListenerContainerFactory"
    )
    public void handleTicketPurchasedEvent(
            @Payload TicketPurchased event,
            @Header(KafkaHeaders.OFFSET) Long offset,
            @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition,
            Acknowledgment acknowledgment
    ){
        try{
            log.info("Получено событие ticket_purchased: ticket_id = {}, offset {}, partition = {}",
                    event.getTicketId(), offset, partition);

            emailService.sendTicketPurchasedNotification(event);

            acknowledgment.acknowledge();
        } catch (Exception e){
            log.error("Ошибка при обработке события ticket_purchased: {}", e.getMessage(), e);
        }
    }
}
