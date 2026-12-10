package dev.conductor.server.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.server.json.ConductorJacksonModule;
import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

/**
 * Converts history events (and other stored values such as activity options) to/from JSON.
 *
 * <p>Uses its own ObjectMapper rather than the application's: the stored format is a durable contract
 * (old histories must stay readable forever) and must not change because someone tweaks
 * {@code spring.jackson.*} settings for the web API. Durations are written as ISO-8601 ("PT10S").
 *
 * <p>The type registry is derived from the sealed interface's permitted subclasses, so a new event type is
 * serializable automatically. The type name is the simple class name; renaming an event class would orphan
 * stored history, so once real data exists renames need a migration (or an alias here).
 */
@Component
public class EventCodec {

    private static final Map<String, Class<? extends HistoryEvent>> TYPES =
            Arrays.stream(HistoryEvent.class.getPermittedSubclasses())
                    .map(EventCodec::asEventClass)
                    .collect(Collectors.toUnmodifiableMap(Class::getSimpleName, c -> c));

    private final ObjectMapper mapper = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .addModule(new ConductorJacksonModule())
            .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    public String toJson(HistoryEvent event) {
        return write(event);
    }

    public HistoryEvent fromJson(String eventType, String json) {
        Class<? extends HistoryEvent> type = TYPES.get(eventType);
        if (type == null) {
            throw new IllegalArgumentException("unknown event type '" + eventType + "'");
        }
        return read(json, type);
    }

    public String write(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot serialize " + value.getClass().getSimpleName(), e);
        }
    }

    public <T> T read(String json, Class<T> type) {
        try {
            return mapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("cannot deserialize " + type.getSimpleName() + ": " + json, e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Class<? extends HistoryEvent> asEventClass(Class<?> c) {
        return (Class<? extends HistoryEvent>) c;
    }
}
