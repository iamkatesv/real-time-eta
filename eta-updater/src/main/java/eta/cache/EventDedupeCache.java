package eta.cache;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class EventDedupeCache {

  private final Set<String> seenIds;

  public EventDedupeCache(
      @Value("${dedupe.size:10_000}") int maxSize
  ) {
    this.seenIds = Collections.newSetFromMap(
        new LinkedHashMap<>(16, 0.75f, true) {
          @Override
          protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > maxSize;
          }
        }
    );
  }

  public synchronized boolean seen(String eventId) {
    if (seenIds.contains(eventId)) {
      return true;
    }
    seenIds.add(eventId);
    return false;
  }
}
