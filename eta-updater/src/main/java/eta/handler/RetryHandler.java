package eta.handler;

import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class RetryHandler {

  @Value("${MAX_RETRY_ATTEMPTS:3}")
  private int maxAttempts;

  public int extractRetryCount(Headers headers) {
    Header h = headers.lastHeader("retryCount");
    if (h == null) return 0;
    try {
      return Integer.parseInt(new String(h.value(), StandardCharsets.UTF_8));
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  public void sleepBeforeRetry(int retryCount) {
    long backoffMs = (long) Math.min(1000L * Math.pow(2, retryCount), 10_000L);
    try {
      Thread.sleep(backoffMs);
    } catch (InterruptedException ignored) {
      Thread.currentThread().interrupt();
    }
  }

  public boolean shouldRetry(int retryCount) {
    return retryCount < maxAttempts;
  }
}
