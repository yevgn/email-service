package ru.antonov.email_service.message_consumer.cruise_updated;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;
import ru.antonov.kafka.events.CruiseUpdated;

import ru.antonov.email_service.service.EmailService;

@Service
@Slf4j
@RequiredArgsConstructor
public class CruiseUpdatedConsumer {
    private final EmailService emailService;

    @KafkaListener(
            topics = "cruise-update-topic",
            groupId = "email-service",
            containerFactory = "cruiseUpdatedKafkaListenerContainerFactory"
    )
    public void handleCruiseUpdatedEvent(
            @Payload CruiseUpdated event,
            @Header(KafkaHeaders.OFFSET) Long offset,
            @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition,
            Acknowledgment acknowledgment
    ){
        try{
            log.info("Получено событие cruise_updated: cruise_id = {},  offset {}, partition = {}",
                    event.getCruise().getId(), offset, partition);

            if(!event.getTargetUsers().isEmpty())
                emailService.sendCruiseUpdatedNotification(event);

            acknowledgment.acknowledge();
        } catch (Exception e){
            log.error("Ошибка при обработке события cruise_updated: {}", e.getMessage(), e);
        }
    }
}
