package ru.antonov.email_service.kafka.event;

import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.UUID;

@Data
@Builder
public class TicketFailedToCancelEvent {
    private UUID aggregateId;

    private UUID ownerId;
    private String ownerEmail;
    private String ownerFullName;

    private String cruiseNumber;

    private String fromLocation;
    private String toLocation;
    private String fromStation;
    private String toStation;

    private LocalDateTime plannedDeparture;
    private String seatNumber;
    private Float amount;
    private LocalDateTime failedAt;
    private String errorMessage;
}
