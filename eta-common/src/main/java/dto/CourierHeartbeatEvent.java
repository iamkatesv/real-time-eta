package dto;

import java.time.Instant;

public record CourierHeartbeatEvent(
    int schemaVersion,
    String courierId,
    double lng,
    double lat,
    double speedKmh,
    Instant ts
) {}