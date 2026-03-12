package ru.antonov.kafka;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Cruise {
    private UUID id;
    private String number;
    private String startLocation;
    private String startStation;
    private String endLocation;
    private String endStation;
    private String status;
}
