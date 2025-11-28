package dto;

import java.time.Instant;

public record EtaUpdateEvent(
    int schemaVersion,
    String orderId,
    double etaMin,
    Instant calcTs,
    Inputs inputs
) {

  public record Inputs(
      double prepMin,
      double speedKmh,
      double distanceKm
  ) {

  }
}