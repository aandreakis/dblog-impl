package io.github.aandreakis.dblog.tap;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Test-only helper for draining emitted JSON events from an {@link ActiveTap} across packages. */
public final class TapTestSupport {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private TapTestSupport() {}

  public static List<JsonNode> drainEvents(ActiveTap tap)
      throws InterruptedException, IOException {
    List<JsonNode> events = new ArrayList<>();
    byte[] line;
    while ((line = tap.queue().poll(1L, TimeUnit.MILLISECONDS)) != null) {
      events.add(MAPPER.readTree(line));
    }
    return events;
  }
}
