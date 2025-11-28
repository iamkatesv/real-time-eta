package simulator;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dto.CourierHeartbeatEvent;
import dto.OrderEvent;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class Simulator {

  private final KafkaTemplate<String, String> template;
  private final ObjectMapper mapper;
  private final List<OrderEvent.Location> restaurants;
  private final List<String> couriers;
  private final Random random = new Random();

  @Value("${topics.orders:orders}")
  private String ordersTopic;

  @Value("${topics.courier-heartbeats:courier-heartbeats}")
  private String heartbeatsTopic;

  @Value("${ORDERS_RPS:1}")
  private int ordersRps;

  @Value("${HEARTBEATS_RPS:5}")
  private int heartbeatsRps;

  public Simulator(KafkaTemplate<String, String> template, ObjectMapper mapper) {
    this.template = template;
    this.mapper = mapper;
    this.restaurants = List.of(
        new OrderEvent.Location(-3.701, 40.414),
        new OrderEvent.Location(-3.703, 40.412),
        new OrderEvent.Location(-3.705, 40.417)
    );
    this.couriers = List.of("c-1", "c-2", "c-3", "c-4");
  }

  @Scheduled(fixedRate = 1000)
  public void generateOrders() throws JsonProcessingException {
    for (int i = 0; i < ordersRps; i++) {
      String orderId = "o-" + UUID.randomUUID();
      String courierId = couriers.get(random.nextInt(couriers.size()));
      OrderEvent.Location restaurant = restaurants.get(random.nextInt(restaurants.size()));
      double prepMin = 5 + random.nextInt(10);

      OrderEvent event = new OrderEvent(
          1,
          orderId,
          courierId,
          restaurant,
          prepMin,
          Instant.now()
      );

      String payload = mapper.writeValueAsString(event);
      String eventId = UUID.randomUUID().toString();

      ProducerRecord<String, String> record =
          new ProducerRecord<>(ordersTopic, orderId, payload);
      record.headers().add("eventId", eventId.getBytes(StandardCharsets.UTF_8));

      template.send(record);
    }
  }

  @Scheduled(fixedRate = 1000)
  public void generateHeartbeats() throws JsonProcessingException {
    for (int i = 0; i < heartbeatsRps; i++) {
      String courierId = couriers.get(random.nextInt(couriers.size()));

      // jitter around Madrid-ish center
      double baseLng = -3.703;
      double baseLat = 40.416;
      double lng = baseLng + (random.nextDouble() - 0.5) * 0.01;
      double lat = baseLat + (random.nextDouble() - 0.5) * 0.01;
      double speedKmh = 10 + random.nextDouble() * 15;

      CourierHeartbeatEvent event = new CourierHeartbeatEvent(
          1,
          courierId,
          lng, lat,
          speedKmh,
          Instant.now()
      );

      String payload = mapper.writeValueAsString(event);
      String eventId = UUID.randomUUID().toString();

      ProducerRecord<String, String> record =
          new ProducerRecord<>(heartbeatsTopic, courierId, payload);
      record.headers().add("eventId", eventId.getBytes(StandardCharsets.UTF_8));

      template.send(record);
    }
  }
}
