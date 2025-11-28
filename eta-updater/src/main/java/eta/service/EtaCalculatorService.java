package eta.service;

import dto.CourierHeartbeatEvent;
import dto.EtaUpdateEvent;
import dto.OrderEvent;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Service;

@Service
public class EtaCalculatorService {

  private static final double MIN_SPEED_KMH = 5.0;

  private final Map<String, OrderEvent> ordersById = new ConcurrentHashMap<>();
  private final Map<String, CourierHeartbeatEvent> couriersById = new ConcurrentHashMap<>();

  public void handleOrder(OrderEvent event) {
    ordersById.put(event.orderId(), event);
  }

  public void handleHeartbeat(CourierHeartbeatEvent event) {
    couriersById.put(event.courierId(), event);
  }

  public Optional<EtaUpdateEvent> tryComputeEta(String orderId) {
    OrderEvent order = ordersById.get(orderId);
    if (order == null) return Optional.empty();

    CourierHeartbeatEvent courier = couriersById.get(order.courierId());
    if (courier == null) return Optional.empty();

    double distanceKm = haversineKm(
        order.restaurant().lat(), order.restaurant().lng(),
        courier.lat(), courier.lng()
    );
    double speed = Math.max(MIN_SPEED_KMH, courier.speedKmh());
    double travelMin = (distanceKm / speed) * 60.0;
    double etaMin = order.prepMin() + travelMin;

    EtaUpdateEvent.Inputs inputs = new EtaUpdateEvent.Inputs(
        order.prepMin(), courier.speedKmh(), distanceKm
    );

    return Optional.of(new EtaUpdateEvent(
        1,
        order.orderId(),
        etaMin,
        Instant.now(),
        inputs
    ));
  }

  public static double haversineKm(double lat1, double lon1, double lat2, double lon2) {
    double R = 6371.0;
    double dLat = Math.toRadians(lat2 - lat1);
    double dLon = Math.toRadians(lon2 - lon1);
    double a = Math.sin(dLat / 2) * Math.sin(dLat / 2) +
               Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2)) *
               Math.sin(dLon / 2) * Math.sin(dLon / 2);
    double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
    return R * c;
  }
}
