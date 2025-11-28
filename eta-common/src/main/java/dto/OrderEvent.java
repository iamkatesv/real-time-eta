package dto;

import java.time.Instant;

public record OrderEvent(
    int schemaVersion,
    String orderId,
    String courierId,
    Location restaurant,
    double prepMin,
    Instant ts
) {
  public record Location(double lng, double lat) {}
}