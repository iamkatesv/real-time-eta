package eta.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dto.EtaUpdateEvent;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class EtaProducer {

  private static final Logger log = LoggerFactory.getLogger(EtaProducer.class);

  private final KafkaTemplate<String, String> template;
  private final ObjectMapper mapper;

  @Value("${topics.eta-updates:eta-updates}")
  private String etaUpdatesTopic;

  @Value("${topics.eta-dead-letter:eta-dead-letter}")
  private String dlqTopic;

  public EtaProducer(KafkaTemplate<String, String> template, ObjectMapper mapper) {
    this.template = template;
    this.mapper = mapper;
  }

  public void sendEtaUpdate(EtaUpdateEvent event, String eventId) {
    try {
      String payload = mapper.writeValueAsString(event);
      ProducerRecord<String, String> record =
          new ProducerRecord<>(etaUpdatesTopic, event.orderId(), payload);
      record.headers().add("eventId", eventId.getBytes(StandardCharsets.UTF_8));
      record.headers().add("schemaVersion", "1".getBytes(StandardCharsets.UTF_8));
      template.send(record);
    } catch (JsonProcessingException e) {
      log.error("Failed to serialize eta-update", e);
    }
  }

  public void sendToDlq(String topic, int partition, long offset,
      String rawPayload, String error, String eventId, int retryCount) {
    ObjectNode node = mapper.createObjectNode();
    node.put("sourceTopic", topic);
    node.put("sourcePartition", partition);
    node.put("sourceOffset", offset);
    node.put("rawPayload", rawPayload);
    node.put("error", error);
    node.put("retryCount", retryCount);
    node.put("deadLetterTs", Instant.now().toString());
    try {
      String json = mapper.writeValueAsString(node);
      ProducerRecord<String, String> record =
          new ProducerRecord<>(dlqTopic, eventId, json);
      record.headers().add("schemaVersion", "1".getBytes(StandardCharsets.UTF_8));
      template.send(record);
    } catch (JsonProcessingException e) {
      log.error("Failed to serialize DLQ payload", e);
    }
  }
}
