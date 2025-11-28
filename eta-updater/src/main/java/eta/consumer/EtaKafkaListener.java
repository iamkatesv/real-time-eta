package eta.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import dto.CourierHeartbeatEvent;
import dto.OrderEvent;
import eta.cache.EventDedupeCache;
import eta.handler.RetryHandler;
import eta.producer.EtaProducer;
import eta.service.EtaCalculatorService;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class EtaKafkaListener {

  private static final Logger log = LoggerFactory.getLogger(EtaKafkaListener.class);

  private final ObjectMapper mapper;
  private final EventDedupeCache dedupeCache;
  private final EtaCalculatorService calculator;
  private final EtaProducer producer;
  private final RetryHandler retryHandler;

  private final Counter processedCounter;
  private final Counter errorCounter;
  private final Counter updatesCounter;
  private final Timer etaLatencyTimer;

  public EtaKafkaListener(ObjectMapper mapper,
      EventDedupeCache dedupeCache,
      EtaCalculatorService calculator,
      EtaProducer producer,
      RetryHandler retryHandler,
      MeterRegistry registry) {
    this.mapper = mapper;
    this.dedupeCache = dedupeCache;
    this.calculator = calculator;
    this.producer = producer;
    this.retryHandler = retryHandler;

    this.processedCounter = registry.counter("eta.processed");
    this.errorCounter = registry.counter("eta.errors");
    this.updatesCounter = registry.counter("eta.updates.produced");
    this.etaLatencyTimer = registry.timer("eta.compute.latency");
  }

  @KafkaListener(
      topics = "${topics.orders:orders}",
      containerFactory = "kafkaListenerContainerFactory"
  )
  public void onOrder(String payload,
      @Header(KafkaHeaders.RECEIVED_KEY) String key,
      @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
      @Header(KafkaHeaders.OFFSET) long offset,
      @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
      ConsumerRecord<String, String> record,
      Acknowledgment ack) {
    handleEvent(payload, key, partition, offset, topic, record.headers(), EventType.ORDER);
    ack.acknowledge();
  }

  @KafkaListener(
      topics = "${topics.courier-heartbeats:courier-heartbeats}",
      containerFactory = "kafkaListenerContainerFactory"
  )
  public void onHeartbeat(String payload,
      @Header(KafkaHeaders.RECEIVED_KEY) String key,
      @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
      @Header(KafkaHeaders.OFFSET) long offset,
      @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
      ConsumerRecord<String, String> record,
      Acknowledgment ack) {
    handleEvent(payload, key, partition, offset, topic, record.headers(), EventType.HEARTBEAT);
    ack.acknowledge();
  }

  private enum EventType { ORDER, HEARTBEAT }

  private void handleEvent(String payload,
      String key,
      int partition,
      long offset,
      String topic,
      Headers headers,
      EventType type) {
    String eventId = Optional.ofNullable(headers.lastHeader("eventId"))
        .map(h -> new String(h.value(), StandardCharsets.UTF_8))
        .orElse(UUID.randomUUID().toString());

    int retryCount = retryHandler.extractRetryCount(headers);

    if (dedupeCache.seen(eventId)) {
      log.debug("Deduped eventId={} from topic={}, partition={}, offset={}",
          eventId, topic, partition, offset);
      return;
    }

    log.info("Processing {} eventId={} key={} topic={} partition={} offset={}",
        type, eventId, key, topic, partition, offset);

    long start = System.nanoTime();
    try {
      switch (type) {
        case ORDER -> {
          OrderEvent order = mapper.readValue(payload, OrderEvent.class);
          calculator.handleOrder(order);
          calculator.tryComputeEta(order.orderId())
              .ifPresent(update -> {
                producer.sendEtaUpdate(update, eventId);
                updatesCounter.increment();
              });
        }
        case HEARTBEAT -> {
          CourierHeartbeatEvent hb = mapper.readValue(payload, CourierHeartbeatEvent.class);
          calculator.handleHeartbeat(hb);
          // We need orderId -> try for all orders of this courier could be more complex;
          // for demo we assume each courier has 1 active order and use the key if orderId,
          // or you can keep index courierId->orderIds in EtaCalculatorService.
        }
      }
      processedCounter.increment();
    } catch (Exception e) {
      errorCounter.increment();
      log.error("Error processing eventId={} topic={} partition={} offset={}",
          eventId, topic, partition, offset, e);
      if (retryHandler.shouldRetry(retryCount)) {
        retryHandler.sleepBeforeRetry(retryCount);
        // rethrow to let container retry OR explicitly send to the same topic
        // with incremented retryCount header; here we'll DLQ ourselves:
        Headers newHeaders = new RecordHeaders(headers);
        newHeaders.remove("retryCount");
        newHeaders.add("retryCount",
            String.valueOf(retryCount + 1).getBytes(StandardCharsets.UTF_8));
      } else {
        producer.sendToDlq(topic, partition, offset, payload, e.getMessage(), eventId, retryCount);
      }
    } finally {
      long end = System.nanoTime();
      etaLatencyTimer.record(end - start, TimeUnit.NANOSECONDS);
    }
  }
}
